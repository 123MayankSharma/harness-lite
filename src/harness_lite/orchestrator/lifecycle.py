"""Agent LifecycleManager, built-in & custom subagent profiles, and recursive cancellation."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Literal

import anyio
import yaml
from pydantic import BaseModel, Field

from harness_lite.config.settings import HarnessSettings
from harness_lite.domain.errors import PermissionDeniedError
from harness_lite.domain.events import EventEnvelope, EventType, new_id
from harness_lite.observability.logging import get_logger, log_event

_logger = get_logger("orchestrator.lifecycle")
from harness_lite.domain.models import (
    AgentRecord,
    CheckpointRecord,
    PendingRequestStatus,
    PermissionScope,
    SubagentSpec,
    deterministic_request_id,
)
from harness_lite.domain.states import TERMINAL_STATES, AgentState, CheckpointPhase
from harness_lite.orchestrator.worktree import WorktreeManager
from harness_lite.queue.outbox import OutboxRelay
from harness_lite.queue.run_queue import (
    PRIORITY_ASYNC_SUBAGENT,
    PRIORITY_SYNC_SUBAGENT,
    AgentRunQueue,
)
from harness_lite.runtime.hooks import HookManager
from harness_lite.runtime.state_machine import AgentStateMachine
from harness_lite.storage.sqlite_store import SqliteStateStore


class SubagentProfile(BaseModel):
    name: str
    description: str = ""
    system_prompt: str = ""
    model: str | None = None
    allowed_tools: list[str] | None = None
    denied_tools: list[str] = Field(default_factory=list)
    requires_worktree: bool = False


BUILTIN_PROFILES: dict[str, SubagentProfile] = {
    "explorer": SubagentProfile(
        name="explorer",
        description="Fast read-only codebase research and Q&A subagent.",
        system_prompt="You are a read-only codebase explorer. Inspect files accurately and report concise evidence.",
        allowed_tools=["read_file", "glob", "grep", "list_agents", "ask_user"],
        denied_tools=["write_file", "edit_file", "shell", "merge_worktree"],
        requires_worktree=False,
    ),
    "coder": SubagentProfile(
        name="coder",
        description="Code implementation subagent running inside an isolated Git worktree.",
        system_prompt="You are a focused coding subagent working in an isolated Git worktree. Implement the task cleanly and verify tests.",
        allowed_tools=["read_file", "write_file", "edit_file", "glob", "grep", "shell", "ask_user"],
        denied_tools=["merge_worktree"],
        requires_worktree=True,
    ),
    "reviewer": SubagentProfile(
        name="reviewer",
        description="Read-only code reviewer inspecting diffs, architecture, and bugs.",
        system_prompt="You are a rigorous code reviewer. Identify bugs, edge cases, and regressions with concrete line citations.",
        allowed_tools=["read_file", "glob", "grep", "shell", "ask_user"],
        denied_tools=["write_file", "edit_file", "merge_worktree"],
        requires_worktree=False,
    ),
}


def load_subagent_profiles(*, harness_home: Path, workspace_root: Path) -> dict[str, SubagentProfile]:
    """Merge built-in + ~/.harness-lite/agents/*.md + <workspace>/.harness-lite/agents/*.md profiles."""
    profiles = dict(BUILTIN_PROFILES)
    for folder in (harness_home / "agents", workspace_root / ".harness-lite" / "agents"):
        if not folder.exists() or not folder.is_dir():
            continue
        for md in sorted(folder.glob("*.md")):
            text = md.read_text(encoding="utf-8", errors="replace")
            meta: dict[str, Any] = {}
            body = text.strip()
            if text.startswith("---"):
                parts = text.split("---", 2)
                if len(parts) == 3:
                    meta = yaml.safe_load(parts[1]) or {}
                    body = parts[2].strip()
            pname = str(meta.get("name") or md.stem)
            allowed = meta.get("allowed_tools")
            denied = list(meta.get("denied_tools") or [])
            req_wt = bool(
                meta.get(
                    "requires_worktree",
                    allowed is None or any(t in (allowed or []) for t in ("write_file", "edit_file")),
                )
            )
            profiles[pname] = SubagentProfile(
                name=pname,
                description=str(meta.get("description", f"Custom profile {pname}")),
                system_prompt=body,
                model=meta.get("model"),
                allowed_tools=list(allowed) if allowed is not None else None,
                denied_tools=denied,
                requires_worktree=req_wt,
            )
    return profiles


def attenuate_permissions(parent_scope: PermissionScope, profile: SubagentProfile) -> PermissionScope:
    """Strictly attenuate permissions so a subagent can NEVER escalate beyond parent or profile."""
    combined_denied = sorted(set(parent_scope.denied_tools) | set(profile.denied_tools))
    if parent_scope.allowed_tools is not None and profile.allowed_tools is not None:
        effective_allowed: list[str] | None = sorted(
            set(parent_scope.allowed_tools) & set(profile.allowed_tools)
        )
    elif profile.allowed_tools is not None:
        effective_allowed = list(profile.allowed_tools)
    else:
        effective_allowed = list(parent_scope.allowed_tools) if parent_scope.allowed_tools is not None else None

    return PermissionScope(
        mode=parent_scope.mode,
        allowed_tools=effective_allowed,
        denied_tools=combined_denied,
        allow_rules=list(parent_scope.allow_rules),
        deny_rules=list(parent_scope.deny_rules),  # Always inherit global deny rules!
        extra_allowed_dirs=[],  # Subagents stay strictly locked inside their own working_directory / worktree!
    )


class LifecycleManager:
    """Manages agent creation, subagent spawning, worktree allocation, profiles & cancellation cascades."""

    def __init__(
        self,
        *,
        settings: HarnessSettings,
        store: SqliteStateStore,
        outbox: OutboxRelay,
        state_machine: AgentStateMachine,
        run_queue: AgentRunQueue,
        worktree_manager: WorktreeManager,
        hooks: HookManager | None = None,
    ) -> None:
        self._settings = settings
        self._store = store
        self._outbox = outbox
        self._sm = state_machine
        self._run_queue = run_queue
        self._wt = worktree_manager
        self._hooks = hooks or HookManager()
        self.profiles = load_subagent_profiles(
            harness_home=settings.harness_home,
            workspace_root=settings.workspace_root,
        )
        self._active_scopes: dict[str, anyio.CancelScope] = {}

    def register_cancel_scope(self, agent_id: str, scope: anyio.CancelScope) -> None:
        self._active_scopes[agent_id] = scope

    def unregister_cancel_scope(self, agent_id: str) -> None:
        self._active_scopes.pop(agent_id, None)

    async def spawn_subagent(
        self,
        *,
        parent_agent_id: str,
        session_id: str,
        name: str,
        task: str,
        profile_name: str = "coder",
        mode: Literal["sync", "async"] = "sync",
        model_ref_override: str | None = None,
        context_window: int | None = None,
        spawn_request_id: str | None = None,
    ) -> SubagentSpec:
        """Spawn an isolated subagent with its own context, attenuated permissions & optional Git worktree."""
        parent = await self._store.get_agent(parent_agent_id)
        if parent is None:
            raise ValueError(f"Parent agent {parent_agent_id!r} not found")

        next_depth = parent.depth + 1
        if next_depth > self._settings.subagents.max_depth:
            raise PermissionDeniedError(
                f"Subagent nesting depth {next_depth} exceeds max_depth={self._settings.subagents.max_depth}"
            )

        profile = self.profiles.get(profile_name)
        if profile is None:
            raise ValueError(
                f"Unknown subagent profile {profile_name!r}. Available: {', '.join(sorted(self.profiles))}"
            )

        # SubagentStart lifecycle hook (exit code 2 or allow=False blocks spawn)
        hook_res = await self._hooks.run(
            "SubagentStart",
            {
                "session_id": session_id,
                "parent_agent_id": parent_agent_id,
                "name": name,
                "profile": profile_name,
                "mode": mode,
                "depth": next_depth,
                "task": task,
            },
        )
        if not hook_res.allowed:
            raise PermissionDeniedError(hook_res.reason or "Subagent spawn blocked by SubagentStart hook")

        subagent_id = new_id("ag")
        sub_perms = attenuate_permissions(parent.tool_permissions, profile)
        working_dir = str(self._settings.workspace_root)
        worktree_id: str | None = None

        # Code-modifying subagents get an isolated Git worktree!
        if (
            profile.requires_worktree
            and self._settings.subagents.use_git_worktrees
            and not self._settings.in_memory
            and await self._wt.is_git_repo()
        ):
            wt = await self._wt.provision_worktree(session_id=session_id, agent_id=subagent_id)
            working_dir = wt.worktree_path
            worktree_id = wt.worktree_id

        eff_model = model_ref_override or profile.model or parent.model_ref
        eff_ctx = context_window or parent.context_window

        agent_rec = await self._store.create_agent(
            AgentRecord(
                agent_id=subagent_id,
                session_id=session_id,
                parent_agent_id=parent_agent_id,
                name=name,
                profile=profile_name,
                state=AgentState.CREATED,
                depth=next_depth,
                model_ref=eff_model,
                context_window=eff_ctx,
                working_directory=working_dir,
                worktree_id=worktree_id,
                tool_permissions=sub_perms,
            )
        )

        # Emit AGENT_SPAWNED landmark event to WAL
        spawn_res = await self._outbox.append_durable(
            EventEnvelope(
                event_type=EventType.AGENT_SPAWNED,
                session_id=session_id,
                agent_id=subagent_id,
                request_id=spawn_request_id or new_id("req"),
                correlation_id=session_id,
                payload={
                    "subagent_id": subagent_id,
                    "parent_agent_id": parent_agent_id,
                    "name": name,
                    "profile": profile_name,
                    "mode": mode,
                    "depth": next_depth,
                    "model_ref": eff_model,
                    "context_window": eff_ctx,
                    "working_directory": working_dir,
                    "worktree_id": worktree_id,
                    "tool_permissions": sub_perms.model_dump(),
                },
            ),
            publish_immediately=True,
        )

        # Isolated initial conversation history (strictly task + profile prompt; never parent's history!)
        initial_prompt = (
            f"[Profile: {profile.name}]\n{profile.system_prompt}\n\nTask:\n{task}"
            if profile.system_prompt
            else task
        )
        init_cp = await self._store.save_checkpoint(
            CheckpointRecord(
                session_id=session_id,
                agent_id=subagent_id,
                step_index=0,
                phase=CheckpointPhase.BEFORE_LLM,
                agent_state=AgentState.READY,
                wal_lsn=spawn_res.lsn,
                request_id=deterministic_request_id("cp_spawn", subagent_id),
                messages_ref=[{"role": "user", "content": initial_prompt}],
            )
        )

        # Transition CREATED -> READY and schedule on AgentRunQueue
        ready_agent = await self._store.transition_agent_state(
            agent_id=subagent_id,
            expected_state=AgentState.CREATED,
            expected_version=agent_rec.version,
            next_state=AgentState.READY,
            last_checkpoint_id=init_cp.checkpoint_id,
        )
        await self._run_queue.enqueue(
            agent_id=subagent_id,
            session_id=session_id,
            priority=PRIORITY_SYNC_SUBAGENT if mode == "sync" else PRIORITY_ASYNC_SUBAGENT,
            expected_version=ready_agent.version,
            reason=f"spawn:{mode}",
        )

        return SubagentSpec(
            subagent_id=subagent_id,
            parent_agent_id=parent_agent_id,
            session_id=session_id,
            name=name,
            profile=profile_name,
            context_window=eff_ctx,
            conversation_history_ref=init_cp.checkpoint_id,
            tool_permissions=sub_perms,
            execution_state=AgentState.READY,
            working_directory=working_dir,
            checkpoint_id=init_cp.checkpoint_id,
            worktree_id=worktree_id,
            depth=next_depth,
            mode=mode,
        )

    async def cancel_agent_tree(self, *, session_id: str, target_agent_id: str) -> list[str]:
        """Cascade cancellation to `target_agent_id` (or 'all' subagents) and all descendants."""
        if target_agent_id == "all":
            all_agents = await self._store.list_agents(session_id)
            targets = [
                a.agent_id
                for a in all_agents
                if a.parent_agent_id is not None and a.state not in TERMINAL_STATES
            ]
        else:
            targets = [target_agent_id]

        cancelled_ids: list[str] = []
        for aid in targets:
            # 1. Cancel active CancelScope immediately (aborts HTTP streams + kills subprocess trees)
            scope = self._active_scopes.get(aid)
            if scope is not None:
                scope.cancel()

            # 2. Cancel any PENDING HITL requests belonging to this agent
            pending = await self._store.list_pending_requests(
                session_id, status=PendingRequestStatus.PENDING, agent_id=aid
            )
            for preq in pending:
                await self._store.resolve_pending_request(
                    preq.pending_request_id,
                    new_status=PendingRequestStatus.CANCELLED,
                    resolution={"reason": "agent_cancelled"},
                    resolved_by="system",
                )

            # 3. Transition non-terminal agent to CANCELLED
            ag = await self._store.get_agent(aid)
            if ag is not None and ag.state not in TERMINAL_STATES:
                try:
                    await self._sm.transition(
                        agent=ag,
                        next_state=AgentState.CANCELLED,
                        event_type=EventType.AGENT_CANCELLED,
                        clear_execution_id=True,
                        payload={"reason": "cancelled_by_cascade"},
                    )
                except Exception as exc:
                    log_event(
                        _logger,
                        logging.WARNING,
                        "cancel_cascade_transition_skipped",
                        f"Agent {aid} transition to CANCELLED skipped during cascade: {exc}",
                        agent_id=aid,
                    )
                cancelled_ids.append(aid)
                await self._hooks.run(
                    "SubagentStop",
                    {"session_id": session_id, "agent_id": aid, "final_state": "CANCELLED"},
                )

            # Listed only once this agent has stopped, so a child it was still spawning is caught too.
            descendants = await self._store.list_descendant_agent_ids(aid)
            targets.extend(d for d in descendants if d not in targets)

        return cancelled_ids

    async def format_agents_summary(self, session_id: str, *, active_only: bool = False) -> dict[str, Any]:
        agents = await self._store.list_agents(session_id)
        if active_only:
            agents = [a for a in agents if a.state not in TERMINAL_STATES]
        lines = []
        for idx, ag in enumerate(agents, 1):
            indent = "  " * ag.depth
            wt_info = ""
            if ag.worktree_id:
                wt = await self._store.get_worktree(ag.worktree_id)
                if wt:
                    wt_info = f" · wt={wt.worktree_id[-6:]}({wt.status.value})"
            lines.append(
                f"{indent}#{idx} {ag.name} ({ag.agent_id[-8:]}) [{ag.profile}] "
                f"state={ag.state.value} turns={ag.turn_count} tools={ag.tool_call_count}{wt_info}"
            )
        summary = "\n".join(lines) if lines else "No agents in session."
        summary += f"\nAvailable profiles: {', '.join(sorted(self.profiles))}"
        return {
            "summary": summary,
            "agents": [a.model_dump() for a in agents],
            "available_profiles": sorted(self.profiles.keys()),
        }
