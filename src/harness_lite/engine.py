"""HarnessEngine: pure async facade composing all subsystems with zero terminal I/O."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from harness_lite.config import (
    AgentsMdLoader,
    HarnessSettings,
    ModelCatalog,
    ModelSpec,
    format_cost_summary,
)
from harness_lite.context import CompactionResult, ContextManager, IncrementalCompactor
from harness_lite.domain import (
    AgentRecord,
    AgentState,
    CheckpointPhase,
    CheckpointRecord,
    EventEnvelope,
    EventType,
    PermissionMode,
    PricingStatus,
    SessionRecord,
    TelemetryEvent,
    TelemetryEventType,
    deterministic_request_id,
    new_id,
)
from harness_lite.domain.models import session_name_from_prompt
from harness_lite.domain.states import ACTIVE_STATES
from harness_lite.hitl import HITLOrchestrator, UiActorQueue
from harness_lite.memory import MemoryManager
from harness_lite.observability import (
    SessionInspector,
    SessionLogHandle,
    configure_session_logging,
    export_debug_bundle,
)
from harness_lite.orchestrator import (
    AgentOrchestrator,
    LifecycleManager,
    Scheduler,
    WorktreeManager,
)
from harness_lite.permissions import PermissionManager
from harness_lite.queue import (
    PRIORITY_ROOT,
    AgentRunQueue,
    DurableQueueAdapter,
    EventBus,
    OutboxRelay,
    create_durable_queue,
)
from harness_lite.runtime import (
    AgentRuntime,
    AgentStateMachine,
    ReentrantTimeoutClock,
    RuntimeStepOutcome,
)
from harness_lite.runtime.hooks import HookManager
from harness_lite.runtime.providers import LLMProvider, ProviderRegistry
from harness_lite.storage import (
    InMemoryPageTableWAL,
    PageTableWAL,
    RecoveryReport,
    SqliteStateStore,
    StartupRecoveryManager,
)
from harness_lite.tools import MCPManager, ToolExecutor, ToolRegistry, register_builtin_tools
from harness_lite.tools.sandboxes import SandboxBackend, SandboxHealth, create_sandbox


CANCELLED_TASK_NOTE = "(The user cancelled this task. I will not continue it unless asked.)"


def close_unfinished_tool_calls(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Give every unanswered tool call a result, so the model does not pick stopped work back up."""
    closed: list[dict[str, Any]] = []
    unanswered: dict[str, str] = {}

    def close_open_calls() -> None:
        for call_id, name in unanswered.items():
            closed.append(
                {
                    "role": "tool",
                    "tool_call_id": call_id,
                    "tool_name": name,
                    "content": f"{name} did not finish because the task was stopped.",
                    "is_error": True,
                }
            )

    for message in messages:
        if message.get("role") == "tool":
            unanswered.pop(str(message.get("tool_call_id")), None)
        else:
            close_open_calls()
            unanswered = {str(c["tool_call_id"]): str(c["name"]) for c in message.get("tool_calls") or []}
        closed.append(message)
    close_open_calls()
    return closed


class HarnessEngine:
    """Complete event-driven, checkpoint-resumable agent harness engine (decoupled from UI)."""

    def __init__(
        self,
        settings: HarnessSettings,
        *,
        env: dict[str, str] | None = None,
        provider_registry: ProviderRegistry | None = None,
        model_catalog: ModelCatalog | None = None,
        interactive_mode: bool = True,
    ) -> None:
        self.settings = settings
        self._env = env
        self.interactive_mode = interactive_mode

        self.store = SqliteStateStore(
            settings.sqlite_db_path, strict_durability=settings.strict_durability
        )
        self.global_store = SqliteStateStore(settings.global_memory_db_path)
        self.event_bus = EventBus()
        self.ui_queue = UiActorQueue()
        self.run_queue = AgentRunQueue()
        self.timeout_clock = ReentrantTimeoutClock(settings.timeout_s)
        self.hooks = HookManager(settings.hooks)
        self.agents_md = AgentsMdLoader(
            harness_home=settings.harness_home, workspace_root=settings.workspace_root
        )
        self.catalog = model_catalog or ModelCatalog(settings, env=env)
        self.providers = provider_registry or ProviderRegistry.default(env=env)
        self.sandbox: SandboxBackend = create_sandbox(
            settings.sandbox,
            workspace_root=settings.workspace_root,
            microvm_provider=settings.microvm_provider,
            microvm_custom_command=settings.microvm_custom_command,
        )
        self.mcp = MCPManager(
            harness_home=settings.harness_home,
            workspace_root=settings.workspace_root,
            extra_config=settings.mcp_config,
            env=env,
        )

        # Initialized during start()
        self.wal: PageTableWAL | None = None
        self.durable_queue: DurableQueueAdapter | None = None
        self.outbox: OutboxRelay | None = None
        self.state_machine: AgentStateMachine | None = None
        self.memory: MemoryManager | None = None
        self.compactor: IncrementalCompactor | None = None
        self.context_manager: ContextManager | None = None
        self.permissions: PermissionManager | None = None
        self.registry: ToolRegistry | None = None
        self.tool_executor: ToolExecutor | None = None
        self.worktrees: WorktreeManager | None = None
        self.lifecycle: LifecycleManager | None = None
        self.scheduler: Scheduler | None = None
        self.hitl: HITLOrchestrator | None = None
        self.orchestrator: AgentOrchestrator | None = None

        self.session: SessionRecord | None = None
        self.root_agent: AgentRecord | None = None
        self.active_model: ModelSpec | None = None
        self.sandbox_health: SandboxHealth | None = None
        self.recovery_report: RecoveryReport | None = None
        self.log_handle: SessionLogHandle | None = None
        self._started = False

    def new_session_engine(self) -> HarnessEngine:
        """Reuse discovery and provider configuration, never session queues or workers."""
        return HarnessEngine(
            self.settings,
            env=self._env,
            provider_registry=self.providers,
            model_catalog=self.catalog,
            interactive_mode=self.interactive_mode,
        )

    async def start(
        self,
        *,
        resume_session_id: str | None = None,
        skip_model_discovery: bool = False,
    ) -> SessionRecord:
        if self._started:
            assert self.session is not None
            return self.session

        # 1. Discover models & fail fast BEFORE opening DBs/WAL if no valid credentials/models exist
        if not skip_model_discovery:
            await self.catalog.discover()
        self.active_model = self.catalog.resolve_initial_model()

        # 2. Check sandbox health
        self.sandbox_health = await self.sandbox.health_check()

        try:
            await self.store.open()
            await self.global_store.open()
            return await self._start_subsystems(resume_session_id=resume_session_id)
        except BaseException:
            await self._close_resources()
            self.session = None
            self.root_agent = None
            raise

    async def _start_subsystems(self, *, resume_session_id: str | None) -> SessionRecord:
        # 3. Create or resume session
        session = await self._open_or_create_session(resume_session_id)
        self.session = session

        # 4. Open Page-Table WAL (in-memory for --in-memory, on-disk otherwise) & structured session logger
        if self.settings.in_memory:
            self.wal = InMemoryPageTableWAL()
            artifacts_dir: Path | None = None
            log_dir: Path | None = None
        else:
            sess_dir = self.settings.sessions_dir / session.session_id
            self.wal = PageTableWAL(sess_dir / "wal")
            artifacts_dir = sess_dir / "artifacts"
            log_dir = sess_dir

        self.log_handle = configure_session_logging(
            session_id=session.session_id,
            log_dir=log_dir,
            level=self.settings.log_level,
            in_memory=self.settings.in_memory,
        )

        # 5. Run deterministic crash recovery (WAL -> SQLite replay + orphaned RUNNING recovery)
        recovery = StartupRecoveryManager(self.wal, self.store)
        self.recovery_report = await recovery.recover(session.session_id)

        # 6. Wire pluggable DurableQueueAdapter + OutboxRelay + StateMachine
        q_backend = self.settings.queue.backend
        if q_backend == "sqlite":
            self.durable_queue = create_durable_queue(
                "sqlite",
                store=self.store,
                lease_ms=self.settings.queue.lease_ms,
                max_attempts=self.settings.queue.max_attempts,
            )
        elif q_backend == "redis":
            self.durable_queue = create_durable_queue(
                "redis",
                redis_url=self.settings.queue.redis_url,
                max_attempts=self.settings.queue.max_attempts,
            )
        elif q_backend == "memory":
            self.durable_queue = create_durable_queue(
                "memory",
                lease_ms=self.settings.queue.lease_ms,
                max_attempts=self.settings.queue.max_attempts,
            )
        else:
            self.durable_queue = create_durable_queue(q_backend)
        await self.durable_queue.start()

        self.outbox = OutboxRelay(wal=self.wal, store=self.store, queue=self.durable_queue)
        self.state_machine = AgentStateMachine(self.store, self.outbox)

        # 7. Wire MemoryManager (3-tier) + IncrementalCompactor (4-tier) + ContextManager
        self.memory = MemoryManager(
            session_store=self.store,
            global_store=self.global_store,
            outbox=self.outbox,
            in_memory=self.settings.in_memory,
        )
        await self.memory.index_workspace(self.settings.workspace_id, self.settings.workspace_root)

        self.compactor = IncrementalCompactor(
            store=self.store,
            settings=self.settings.compaction,
            outbox=self.outbox,
            event_bus=self.event_bus,
            hooks=self.hooks,
        )
        self.context_manager = ContextManager(
            workspace_id=self.settings.workspace_id,
            compactor=self.compactor,
            memory_manager=self.memory,
            agents_md=self.agents_md,
            compaction_settings=self.settings.compaction,
        )

        # 8. Wire PermissionManager, ToolRegistry, ToolExecutor, MCP
        self.permissions = PermissionManager(store=self.store, hooks=self.hooks)
        self.registry = ToolRegistry()
        self.tool_executor = ToolExecutor(
            registry=self.registry,
            store=self.store,
            hooks=self.hooks,
            artifacts_dir=artifacts_dir,
            in_memory=self.settings.in_memory,
            max_chars=self.settings.tool_output_max_chars,
            max_lines=self.settings.tool_output_max_lines,
        )

        # 9. Wire WorktreeManager, LifecycleManager, Scheduler, HITLOrchestrator, AgentOrchestrator
        self.worktrees = WorktreeManager(
            repo_root=self.settings.workspace_root, store=self.store, outbox=self.outbox
        )
        self.lifecycle = LifecycleManager(
            settings=self.settings,
            store=self.store,
            outbox=self.outbox,
            state_machine=self.state_machine,
            run_queue=self.run_queue,
            worktree_manager=self.worktrees,
            hooks=self.hooks,
        )
        self.scheduler = Scheduler(
            session_id=session.session_id,
            store=self.store,
            durable_queue=self.durable_queue,
            run_queue=self.run_queue,
            outbox=self.outbox,
        )
        self.hitl = HITLOrchestrator(
            store=self.store,
            state_machine=self.state_machine,
            run_queue=self.run_queue,
            ui_queue=self.ui_queue,
            timeout_clock=self.timeout_clock,
            memory_manager=self.memory,
        )

        def _resolve_model(ref: str) -> ModelSpec:
            if ref in self.catalog.models:
                return self.catalog.models[ref]
            assert self.active_model is not None
            return self.active_model

        def _make_runtime(spec: ModelSpec) -> AgentRuntime:
            provider: LLMProvider = self.providers.get(spec.provider)
            assert self.outbox and self.state_machine and self.permissions and self.tool_executor and self.hitl
            return AgentRuntime(
                store=self.store,
                outbox=self.outbox,
                state_machine=self.state_machine,
                event_bus=self.event_bus,
                provider=provider,
                permission_evaluator=self.permissions,
                tool_runner=self.tool_executor,
                hitl_bridge=self.hitl,
                context_preparer=self.context_manager,
                memory_hook=self.memory,
                interactive_mode=self.interactive_mode,
            )

        self.orchestrator = AgentOrchestrator(
            settings=self.settings,
            session_id=session.session_id,
            store=self.store,
            run_queue=self.run_queue,
            scheduler=self.scheduler,
            lifecycle=self.lifecycle,
            worktree_manager=self.worktrees,
            runtime_factory=_make_runtime,
            model_resolver=_resolve_model,
            event_bus=self.event_bus,
            memory_manager=self.memory,
            hooks=self.hooks,
            timeout_clock=self.timeout_clock,
        )

        extra_dirs = [Path(d) for d in self.settings.permissions.extra_allowed_dirs]
        register_builtin_tools(
            self.registry,
            sandbox=self.sandbox,
            agents_md=self.agents_md,
            orchestrator_bridge=self.orchestrator,
            extra_allowed_dirs=extra_dirs,
        )
        await self.mcp.start_and_register(self.registry)

        # 10. Ensure root agent exists for this session
        agents = await self.store.list_agents(session.session_id)
        roots = [a for a in agents if a.parent_agent_id is None]
        if roots:
            self.root_agent = roots[0]
            self.active_model = _resolve_model(self.root_agent.model_ref)
        else:
            self.root_agent = await self.store.create_agent(
                AgentRecord(
                    session_id=session.session_id,
                    name="root",
                    profile="root",
                    state=AgentState.CREATED,
                    depth=0,
                    model_ref=self.active_model.ref,
                    context_window=self.active_model.context_window,
                    working_directory=str(self.settings.workspace_root),
                    tool_permissions=self.settings.permissions,
                    pricing_status=self.active_model.pricing_status,
                )
            )

        # 11. Start orchestrator background supervisor & re-emit any pending HITL requests from before restart!
        await self.orchestrator.start()
        await self.hitl.reemit_pending_requests(session.session_id)
        self._started = True
        return session

    async def resolve_session(self, selector: str) -> SessionRecord:
        if self.settings.in_memory:
            raise ValueError("Stored sessions are unavailable in --in-memory mode.")
        if selector == "latest":
            existing = await self.store.get_latest_session(
                workspace_id=self.settings.workspace_id,
                exclude_session_id=self.session.session_id if self.session else None,
            )
        else:
            existing = await self.store.get_session(selector)
        if existing is None or existing.workspace_id != self.settings.workspace_id:
            raise ValueError(f"Session {selector!r} not found in this workspace.")
        return existing

    async def has_active_work(self) -> bool:
        """True while the main agent or any subagent is working or waiting on the user."""
        assert self.session and self.orchestrator
        if self.orchestrator.active_worker_count:
            return True
        agents = await self.store.list_agents(self.session.session_id)
        return any(agent.state in ACTIVE_STATES for agent in agents)

    async def wait_until_idle(self) -> None:
        while await self.has_active_work():
            await asyncio.sleep(0.1)
        await self.ui_queue.dismiss_cancel_confirm()

    async def check_session_idle(self) -> None:
        if not self._started or self.session is None or self.orchestrator is None:
            raise RuntimeError("No active session.")
        if self.ui_queue.active_request is not None or self.ui_queue.pending_count:
            raise RuntimeError("Resolve the pending question or approval before switching sessions.")
        if await self.has_active_work():
            raise RuntimeError("Finish or cancel active work before switching sessions.")

    async def _open_or_create_session(self, resume_session_id: str | None) -> SessionRecord:
        if resume_session_id is not None:
            return await self.resolve_session(resume_session_id)
        assert self.active_model is not None
        return await self.store.create_session(
            SessionRecord(
                workspace_root=str(self.settings.workspace_root),
                workspace_id=self.settings.workspace_id,
                permission_mode=self.settings.permissions.mode,
                sandbox_backend=self.settings.sandbox,
                default_model_ref=self.active_model.ref,
            )
        )

    async def submit_user_prompt(self, prompt: str) -> str:
        """Wait for earlier work to stop, then append the user turn and schedule the root agent."""
        assert self.session and self.root_agent and self.outbox and self.state_machine and self.orchestrator
        await self.wait_until_idle()
        root = await self.store.get_agent(self.root_agent.agent_id)
        assert root is not None
        self.root_agent = root

        # Reset run timeout clock for new turn
        self.timeout_clock.set_budget(self.settings.timeout_s)
        self.orchestrator.reset_completion_event(root.agent_id)

        cp = await self.store.get_latest_checkpoint(root.agent_id)
        messages = close_unfinished_tool_calls(cp.messages_ref) if cp else []
        if messages and root.state == AgentState.CANCELLED:
            messages.append({"role": "assistant", "content": CANCELLED_TASK_NOTE})
        messages.append({"role": "user", "content": prompt})
        next_step = (cp.step_index + 1) if cp else 0

        req_id = new_id("req")
        task_res = await self.outbox.append_durable(
            EventEnvelope(
                event_type=EventType.TASK_CREATED,
                session_id=self.session.session_id,
                agent_id=root.agent_id,
                request_id=req_id,
                correlation_id=self.session.session_id,
                payload={"prompt": prompt, "model_ref": root.model_ref},
            ),
            publish_immediately=True,
        )
        if self.session.name is None:
            self.session.name = session_name_from_prompt(prompt)
        if self.memory is not None:
            await self.memory.on_landmark_event(task_res.envelope)

        new_cp = await self.store.save_checkpoint(
            CheckpointRecord(
                session_id=self.session.session_id,
                agent_id=root.agent_id,
                step_index=next_step,
                phase=CheckpointPhase.BEFORE_LLM,
                agent_state=AgentState.READY,
                wal_lsn=task_res.lsn,
                request_id=deterministic_request_id("cp_turn", root.agent_id, next_step),
                messages_ref=messages,
                compaction_state=cp.compaction_state if cp else None,
            )
        )

        # Transition root agent to READY (re-arming cleanly if previous turn COMPLETED/CANCELLED/FAILED)
        if root.state != AgentState.READY:
            root = await self.store.transition_agent_state(
                agent_id=root.agent_id,
                expected_state=root.state,
                expected_version=root.version,
                next_state=AgentState.READY,
                clear_execution_id=True,
                last_checkpoint_id=new_cp.checkpoint_id,
                allow_rearm_terminal=True,
            )
            self.root_agent = root

        await self.run_queue.enqueue(
            agent_id=root.agent_id,
            session_id=self.session.session_id,
            priority=PRIORITY_ROOT,
            expected_version=root.version,
            reason="user_prompt",
        )
        return req_id

    async def wait_for_root_terminal(self, *, timeout_s: float | None = None) -> RuntimeStepOutcome:
        assert self.root_agent and self.orchestrator
        outcome = await self.orchestrator.wait_for_agent_terminal(
            self.root_agent.agent_id, timeout_s=timeout_s
        )
        # Auto-dismiss any stale Ctrl+C cancel confirmation modal when task finishes naturally!
        await self.ui_queue.dismiss_cancel_confirm()
        return outcome or RuntimeStepOutcome(final_state=AgentState.COMPLETED)

    async def resume_paused_root(self, *, extend_seconds: float | None = None) -> None:
        """Resume a PAUSED root agent (e.g., after interactive timeout extension)."""
        assert self.root_agent and self.state_machine and self.orchestrator
        if extend_seconds is not None:
            self.timeout_clock.extend(extend_seconds)
        root = await self.store.get_agent(self.root_agent.agent_id)
        if root is None or root.state != AgentState.PAUSED:
            return
        self.orchestrator.reset_completion_event(root.agent_id)
        ready_ag, _ = await self.state_machine.transition(
            agent=root,
            next_state=AgentState.READY,
            event_type=EventType.AGENT_RESUMED,
            clear_execution_id=True,
            payload={"extended_timeout_s": extend_seconds},
            publish_event=True,
        )
        self.root_agent = ready_ag
        await self.run_queue.enqueue(
            agent_id=ready_ag.agent_id,
            session_id=ready_ag.session_id,
            priority=0,
            expected_version=ready_ag.version,
            reason="resumed_after_pause",
        )

    async def cancel_active_turn(self) -> list[str]:
        """Gracefully cancel root agent and cascade cancellation to all running/suspended subagents."""
        assert self.root_agent
        return await self.cancel_agents(self.root_agent.agent_id)

    async def cancel_agents(self, target: str) -> list[str]:
        """Cancel one agent and its descendants, or every subagent when target is 'all'."""
        assert self.session and self.lifecycle and self.orchestrator
        cancelled = await self.lifecycle.cancel_agent_tree(
            session_id=self.session.session_id, target_agent_id=target
        )
        self.orchestrator.mark_cancelled(cancelled)
        for aid in cancelled:
            await self.ui_queue.dismiss_for_agent(aid)
        return cancelled

    async def manual_compact(self) -> CompactionResult:
        assert self.session and self.root_agent and self.context_manager
        cp = await self.store.get_latest_checkpoint(self.root_agent.agent_id)
        messages = list(cp.messages_ref) if cp else []
        res = await self.context_manager.manual_compact(
            session_id=self.session.session_id,
            agent_id=self.root_agent.agent_id,
            messages=messages,
            existing_ledger=cp.compaction_state if cp else None,
            checkpoint_id=cp.checkpoint_id if cp else None,
        )
        if res.compacted and cp is not None:
            await self.store.save_checkpoint(
                CheckpointRecord(
                    session_id=self.session.session_id,
                    agent_id=self.root_agent.agent_id,
                    step_index=cp.step_index + 1,
                    phase=CheckpointPhase.BEFORE_LLM,
                    agent_state=cp.agent_state,
                    wal_lsn=await self.store.get_last_projected_lsn(self.session.session_id),
                    request_id=new_id("req"),
                    messages_ref=res.remaining_messages,
                    compaction_state=res.ledger,
                )
            )
        return res

    async def switch_model(self, selector: str) -> ModelSpec:
        """Switch active model by exact ref, model_id, or 1-based index."""
        models = list(self.catalog.models.values())
        chosen: ModelSpec | None = None
        if selector.isdigit():
            idx = int(selector) - 1
            if 0 <= idx < len(models):
                chosen = models[idx]
        if chosen is None:
            chosen = self.catalog.models.get(selector)
        if chosen is None:
            for m in models:
                if m.model_id == selector:
                    chosen = m
                    break
        if chosen is None:
            raise ValueError(f"Model {selector!r} not found in catalog.")
        self.active_model = chosen
        if self.root_agent is not None:
            await self.store.update_agent_metrics(
                self.root_agent.agent_id,
                model_ref=chosen.ref,
                context_window=chosen.context_window,
                pricing_status=chosen.pricing_status,
            )
            self.root_agent = await self.store.get_agent(self.root_agent.agent_id)
        return chosen

    async def set_permission_mode(self, mode: PermissionMode) -> None:
        self.settings.permissions.mode = mode
        if self.root_agent is not None:
            ag = await self.store.get_agent(self.root_agent.agent_id)
            if ag is not None:
                ag.tool_permissions.mode = mode
                async with self.store.transaction() as conn:
                    await conn.execute(
                        "UPDATE agents SET tool_permissions_json = ? WHERE agent_id = ?",
                        (ag.tool_permissions.model_dump_json(), ag.agent_id),
                    )
                self.root_agent = await self.store.get_agent(ag.agent_id)

    def set_timeout(self, seconds: float | None) -> None:
        self.settings.timeout_s = seconds
        self.timeout_clock.set_budget(seconds)

    async def get_cost_summary(self) -> dict[str, Any]:
        assert self.session is not None
        agents = await self.store.list_agents(self.session.session_id)
        priced_total = 0.0
        has_priced = False
        has_free = False
        has_unknown = False
        total_in = 0
        total_out = 0
        rows: list[dict[str, Any]] = []
        for a in agents:
            total_in += a.total_input_tokens
            total_out += a.total_output_tokens
            if a.pricing_status == PricingStatus.PRICED:
                has_priced = True
                priced_total += a.total_cost_usd or 0.0
                cost_str = f"${(a.total_cost_usd or 0.0):.5f}"
            elif a.pricing_status == PricingStatus.FREE:
                has_free = True
                cost_str = "free"
            else:
                has_unknown = True
                cost_str = "unknown"
            rows.append(
                {
                    "agent_id": a.agent_id,
                    "name": a.name,
                    "model_ref": a.model_ref,
                    "input_tokens": a.total_input_tokens,
                    "output_tokens": a.total_output_tokens,
                    "pricing_status": a.pricing_status.value,
                    "cost_display": cost_str,
                }
            )
        return {
            "agents": rows,
            "total_input_tokens": total_in,
            "total_output_tokens": total_out,
            "total_cost_display": format_cost_summary(
                priced_total, has_priced=has_priced, has_free=has_free, has_unknown=has_unknown
            ),
        }

    async def inspect_debug(self) -> dict[str, Any]:
        """Return a complete, redacted live diagnostic snapshot of the current session."""
        assert self.session is not None
        return await SessionInspector.inspect(
            self.store,
            self.session.session_id,
            wal=self.wal,
            log_ring=self.log_handle.ring_handler if self.log_handle else None,
            log_path=self.log_handle.log_path if self.log_handle else None,
        )

    async def export_debug_bundle(self, output_path: Path | None = None) -> Path:
        """Export a self-contained redacted JSON debug bundle for offline post-mortem analysis."""
        assert self.session is not None
        snapshot = await self.inspect_debug()
        if output_path is None:
            if self.settings.in_memory:
                output_path = self.settings.workspace_root / f"debug_{self.session.session_id}.json"
            else:
                output_path = (
                    self.settings.sessions_dir / self.session.session_id / "debug_bundle.json"
                )
        return export_debug_bundle(snapshot, output_path)

    async def delete_session(self, session_id: str) -> tuple[bool, str]:
        if self.session is not None and session_id == self.session.session_id:
            return False, "Cannot delete the currently active session while it is open."
        deleted = await self.store.delete_session(session_id)
        if not deleted:
            return False, f"Session {session_id!r} not found."
        return True, f"Deleted session {session_id}."

    async def close(self) -> None:
        if not self._started:
            return
        self._started = False
        await self._close_resources()

    async def _close_resources(self) -> None:
        await self.ui_queue.close()
        if self.hitl is not None:
            await self.hitl.close()
        if self.orchestrator is not None:
            await self.orchestrator.stop()
        if self.memory is not None:
            await self.memory.wait_background_tasks()
        await self.mcp.close()
        await self.sandbox.teardown()
        if self.durable_queue is not None:
            await self.durable_queue.close()
        if self.wal is not None:
            if self.session is not None and self.recovery_report is not None:
                try:
                    await self.store.sync_wal_page_table(
                        self.session.session_id, self.wal.page_table_entries()
                    )
                except Exception:
                    pass
            self.wal.close()
            self.wal = None
        await self.store.close()
        await self.global_store.close()
        if self.log_handle is not None:
            self.log_handle.close()
            self.log_handle = None
