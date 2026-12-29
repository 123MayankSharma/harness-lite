"""Idempotent WAL -> SQLite EventProjector and startup crash-recovery coordinator."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from harness_lite.domain.errors import InvalidStateTransitionError, StaleStateTransitionError
from harness_lite.domain.events import EventEnvelope, EventType
from harness_lite.observability.logging import get_logger, log_event

_logger = get_logger("storage.projections")
from harness_lite.domain.models import (
    AgentRecord,
    PendingRequestStatus,
    PermissionScope,
    PolicyDecision,
    ToolExecutionStatus,
    ToolOutputRecord,
    ToolOutputStatus,
)
from harness_lite.domain.states import AgentState
from harness_lite.storage.idempotency import IdempotencyLedger
from harness_lite.storage.sqlite_store import SqliteStateStore
from harness_lite.storage.wal import PageTableWAL

IDEMPOTENT_READ_ONLY_TOOLS: frozenset[str] = frozenset(
    {"read_file", "glob", "grep", "list_agents"}
)


@dataclass
class RecoveryReport:
    replayed_events: int = 0
    truncated_wal_records: int = 0
    recovered_agents: list[str] = field(default_factory=list)
    interrupted_non_idempotent_tools: list[str] = field(default_factory=list)
    auto_retried_read_only_tools: list[str] = field(default_factory=list)
    pending_hitl_request_ids: list[str] = field(default_factory=list)
    unpublished_outbox_events: int = 0


class EventProjector:
    """Projects WAL events idempotently into SQLite materialized state."""

    def __init__(self, store: SqliteStateStore) -> None:
        self._store = store

    async def project_event(
        self,
        envelope: EventEnvelope,
        *,
        wal_page_id: int = 0,
        wal_byte_offset: int = 0,
        published_to_queue: bool = False,
    ) -> bool:
        """Apply one WAL event idempotently. Returns True if newly projected."""
        inserted = await self._store.record_event(
            envelope,
            wal_page_id=wal_page_id,
            wal_byte_offset=wal_byte_offset,
            published_to_queue=published_to_queue,
        )
        if not inserted:
            return False

        await self._apply_state_effects(envelope)
        return True

    async def _apply_state_effects(self, env: EventEnvelope) -> None:
        et = env.event_type
        agent = await self._store.get_agent(env.agent_id)
        if agent is None:
            # Materialize missing agent row if replaying AGENT_SPAWNED from WAL
            if et == EventType.AGENT_SPAWNED and env.payload.get("working_directory"):
                perms = PermissionScope.model_validate(
                    env.payload.get("tool_permissions", {})
                )
                agent = await self._store.create_agent(
                    AgentRecord(
                        agent_id=env.agent_id,
                        session_id=env.session_id,
                        parent_agent_id=env.payload.get("parent_agent_id"),
                        name=str(env.payload.get("name", env.agent_id)),
                        profile=str(env.payload.get("profile", "coder")),
                        state=AgentState.READY,
                        depth=int(env.payload.get("depth", 1)),
                        model_ref=str(env.payload.get("model_ref", "unconfigured")),
                        context_window=int(env.payload.get("context_window", 128_000)),
                        working_directory=str(env.payload["working_directory"]),
                        worktree_id=env.payload.get("worktree_id"),
                        tool_permissions=perms,
                    )
                )
                return
            return

        target_state: AgentState | None = None
        clear_exec = False
        new_exec_id: str | None = None
        allow_rearm = False
        error_code: str | None = None
        error_msg: str | None = None

        if et == EventType.TASK_CREATED:
            if agent.state != AgentState.READY:
                target_state = AgentState.READY
                allow_rearm = True
        elif et == EventType.AGENT_STARTED:
            target_state = AgentState.RUNNING
            new_exec_id = env.execution_id
        elif et == EventType.TOOL_REQUESTED:
            if env.payload.get("policy_decision") == "ASK":
                target_state = AgentState.WAITING_FOR_APPROVAL
                clear_exec = True
        elif et in (EventType.TOOL_APPROVED, EventType.TOOL_DENIED):
            if agent.state == AgentState.WAITING_FOR_APPROVAL:
                target_state = AgentState.READY
                clear_exec = True
            preq_id = env.payload.get("pending_request_id")
            if preq_id:
                await self._store.resolve_pending_request(
                    preq_id,
                    new_status=(
                        PendingRequestStatus.APPROVED
                        if et == EventType.TOOL_APPROVED
                        else PendingRequestStatus.DENIED
                    ),
                    resolution=env.payload,
                )
        elif et == EventType.USER_INPUT_REQUIRED:
            target_state = AgentState.WAITING_FOR_INPUT
            clear_exec = True
        elif et == EventType.USER_INPUT_RECEIVED:
            if agent.state == AgentState.WAITING_FOR_INPUT:
                target_state = AgentState.READY
                clear_exec = True
            preq_id = env.payload.get("pending_request_id")
            if preq_id:
                await self._store.resolve_pending_request(
                    preq_id,
                    new_status=PendingRequestStatus.ANSWERED,
                    resolution=env.payload,
                )
        elif et == EventType.AGENT_PAUSED:
            target_state = AgentState.PAUSED
            clear_exec = True
        elif et == EventType.AGENT_RESUMED:
            if agent.state == AgentState.PAUSED:
                target_state = AgentState.READY
                clear_exec = True
        elif et == EventType.AGENT_BLOCKED:
            target_state = AgentState.BLOCKED
            clear_exec = True
        elif et == EventType.AGENT_COMPLETED:
            target_state = AgentState.COMPLETED
            clear_exec = True
        elif et == EventType.AGENT_FAILED:
            target_state = AgentState.FAILED
            clear_exec = True
            error_code = str(env.payload.get("error_code", "RUNTIME_ERROR"))
            error_msg = str(env.payload.get("error_message", ""))
        elif et == EventType.AGENT_CANCELLED:
            target_state = AgentState.CANCELLED
            clear_exec = True
        elif et == EventType.TOOL_COMPLETED:
            texec_id = env.payload.get("tool_execution_id")
            tout_id = env.payload.get("tool_output_id")
            if texec_id:
                status_str = str(env.payload.get("status", "OK"))
                if tout_id and await self._store.get_tool_output(tout_id) is None:
                    # Reconstruct minimal tool_output on WAL replay if SQLite lost pre-commit row
                    await self._store.save_tool_output(
                        ToolOutputRecord(
                            tool_output_id=tout_id,
                            session_id=env.session_id,
                            agent_id=env.agent_id,
                            tool_name=str(env.payload.get("tool_name", "unknown")),
                            status=ToolOutputStatus(status_str),
                            summary_text=str(env.payload.get("summary_text", "")),
                            truncated=bool(env.payload.get("truncated", False)),
                            duration_ms=int(env.payload.get("duration_ms", 0)),
                        )
                    )
                await self._store.update_tool_execution_status(
                    texec_id,
                    status=(
                        ToolExecutionStatus.COMPLETED
                        if status_str == "OK"
                        else ToolExecutionStatus.FAILED
                    ),
                    tool_output_id=tout_id,
                )

        if target_state is not None and target_state != agent.state:
            try:
                await self._store.transition_agent_state(
                    agent_id=agent.agent_id,
                    expected_state=agent.state,
                    expected_version=agent.version,
                    next_state=target_state,
                    active_execution_id=new_exec_id,
                    clear_execution_id=clear_exec,
                    last_checkpoint_id=env.checkpoint_id,
                    error_code=error_code,
                    error_message=error_msg,
                    allow_rearm_terminal=allow_rearm,
                )
            except (InvalidStateTransitionError, StaleStateTransitionError):
                # State was already advanced transactionally before WAL replay; safe no-op
                pass

        # Wake any BLOCKED parent waiters when a child enters a terminal state
        if et in (EventType.AGENT_COMPLETED, EventType.AGENT_FAILED, EventType.AGENT_CANCELLED):
            unblocked_waiters = await self._store.mark_dependency_satisfied(env.agent_id)
            for waiter_id in unblocked_waiters:
                waiter = await self._store.get_agent(waiter_id)
                if waiter is not None and waiter.state == AgentState.BLOCKED:
                    try:
                        await self._store.transition_agent_state(
                            agent_id=waiter.agent_id,
                            expected_state=AgentState.BLOCKED,
                            expected_version=waiter.version,
                            next_state=AgentState.READY,
                            clear_execution_id=True,
                        )
                    except (InvalidStateTransitionError, StaleStateTransitionError):
                        pass


class StartupRecoveryManager:
    """Executes deterministic crash recovery from Page-Table WAL into SQLite."""

    def __init__(self, wal: PageTableWAL, store: SqliteStateStore) -> None:
        self._wal = wal
        self._store = store
        self._ledger = IdempotencyLedger(store)
        self._projector = EventProjector(store)

    async def recover(self, session_id: str) -> RecoveryReport:
        report = RecoveryReport(truncated_wal_records=self._wal.recovered_truncated_records)

        # 1. Sync Page Table mirror to SQLite
        await self._store.sync_wal_page_table(session_id, self._wal.page_table_entries())

        # 2. Replay any WAL events newer than SQLite's last projected LSN
        last_lsn = await self._store.get_last_projected_lsn(session_id)
        for env in self._wal.iter_from_lsn(last_lsn + 1):
            if env.session_id != session_id:
                continue
            projected = await self._projector.project_event(env)
            if projected:
                report.replayed_events += 1

        # 3. Scan orphaned RUNNING agents (from dead previous process)
        running_agents = await self._store.list_agents(session_id, state=AgentState.RUNNING)
        for agent in running_agents:
            in_flight = await self._store.list_tool_executions(
                agent.agent_id, status=ToolExecutionStatus.EXECUTING
            )
            for texec in in_flight:
                # A used approval cannot be replayed, so only policy-allowed reads retry silently.
                if (
                    texec.tool_name in IDEMPOTENT_READ_ONLY_TOOLS
                    and texec.policy_decision == PolicyDecision.ALLOW
                ):
                    await self._ledger.fail(scope="tool_exec", request_id=texec.request_id)
                    await self._store.update_tool_execution_status(
                        texec.tool_execution_id, status=ToolExecutionStatus.APPROVED
                    )
                    report.auto_retried_read_only_tools.append(texec.tool_execution_id)
                else:
                    # The runtime reports this to the agent instead of running the call again.
                    await self._store.update_tool_execution_status(
                        texec.tool_execution_id,
                        status=ToolExecutionStatus.INTERRUPTED_UNKNOWN,
                    )
                    report.interrupted_non_idempotent_tools.append(texec.tool_execution_id)

            await self._store.transition_agent_state(
                agent_id=agent.agent_id,
                expected_state=AgentState.RUNNING,
                expected_version=agent.version,
                next_state=AgentState.READY,
                clear_execution_id=True,
            )
            report.recovered_agents.append(agent.agent_id)

        # 4. Collect pending HITL requests & unpublished outbox events for re-dispatch
        pending = await self._store.list_pending_requests(
            session_id, status=PendingRequestStatus.PENDING
        )
        report.pending_hitl_request_ids = [p.pending_request_id for p in pending]
        report.unpublished_outbox_events = await self._store.count_unpublished_events(session_id)
        log_event(
            _logger,
            logging.INFO,
            "startup_recovery_completed",
            f"Recovery completed for {session_id}: replayed={report.replayed_events}, truncated_wal={report.truncated_wal_records}",
            session_id=session_id,
            replayed_events=report.replayed_events,
            truncated_wal_records=report.truncated_wal_records,
            recovered_agents=report.recovered_agents,
            interrupted_non_idempotent_tools=report.interrupted_non_idempotent_tools,
            pending_hitl_count=len(report.pending_hitl_request_ids),
            unpublished_outbox_events=report.unpublished_outbox_events,
        )
        return report
