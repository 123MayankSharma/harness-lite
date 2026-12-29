"""AgentOrchestrator: bounded worker pool releasing workers on every suspension + OrchestratorToolBridge."""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Callable, Literal

import anyio

from harness_lite.config.models_catalog import ModelSpec
from harness_lite.config.settings import HarnessSettings
from harness_lite.domain.events import TelemetryEvent, TelemetryEventType
from harness_lite.domain.states import TERMINAL_STATES, AgentState
from harness_lite.memory.manager import MemoryManager
from harness_lite.observability.logging import get_logger, log_event

_logger = get_logger("orchestrator.orchestrator")
from harness_lite.orchestrator.lifecycle import LifecycleManager
from harness_lite.orchestrator.scheduler import Scheduler
from harness_lite.orchestrator.worktree import WorktreeManager
from harness_lite.queue.event_bus import EventBus
from harness_lite.queue.run_queue import AgentRunQueue
from harness_lite.runtime.agent_runtime import (
    AgentRuntime,
    ReentrantTimeoutClock,
    RuntimeStepOutcome,
)
from harness_lite.runtime.hooks import HookManager
from harness_lite.storage.sqlite_store import SqliteStateStore


class AgentOrchestrator:
    """Coordinates Scheduler, LifecycleManager, bounded async workers, worktrees & AgentRuntime.

    CRITICAL INVARIANT (Zero Held Workers):
    When an agent transitions to WAITING_FOR_APPROVAL, WAITING_FOR_INPUT, BLOCKED, or PAUSED,
    the worker coroutine returns immediately and decrements `active_worker_count` back to 0.
    """

    def __init__(
        self,
        *,
        settings: HarnessSettings,
        session_id: str,
        store: SqliteStateStore,
        run_queue: AgentRunQueue,
        scheduler: Scheduler,
        lifecycle: LifecycleManager,
        worktree_manager: WorktreeManager,
        runtime_factory: Callable[[ModelSpec], AgentRuntime],
        model_resolver: Callable[[str], ModelSpec],
        event_bus: EventBus,
        memory_manager: MemoryManager | None = None,
        hooks: HookManager | None = None,
        timeout_clock: ReentrantTimeoutClock | None = None,
    ) -> None:
        self._settings = settings
        self._session_id = session_id
        self._store = store
        self._rq = run_queue
        self._scheduler = scheduler
        self._lifecycle = lifecycle
        self._wt = worktree_manager
        self._runtime_factory = runtime_factory
        self._model_resolver = model_resolver
        self._bus = event_bus
        self._memory = memory_manager
        self._hooks = hooks or HookManager()
        self._timeout_clock = timeout_clock or ReentrantTimeoutClock(settings.timeout_s)

        self._active_workers: set[str] = set()
        self._completion_events: dict[str, asyncio.Event] = {}
        self._outcomes: dict[str, RuntimeStepOutcome] = {}
        self._stop_event = asyncio.Event()
        self._bg_task: asyncio.Task[None] | None = None

    @property
    def active_worker_count(self) -> int:
        return len(self._active_workers)

    @property
    def active_agent_ids(self) -> set[str]:
        return set(self._active_workers)

    async def start(self) -> None:
        if self._bg_task is not None:
            return
        self._stop_event.clear()
        await self._scheduler.rehydrate()
        self._bg_task = asyncio.create_task(self._run_supervisor())

    async def stop(self) -> None:
        self._stop_event.set()
        for scope in list(self._lifecycle._active_scopes.values()):
            scope.cancel()
        await self._rq.close()
        if self._bg_task is not None:
            try:
                await asyncio.wait_for(self._bg_task, timeout=5.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self._bg_task.cancel()
            self._bg_task = None

    async def _run_supervisor(self) -> None:
        max_workers = max(1, self._settings.subagents.max_concurrent)
        async with anyio.create_task_group() as tg:
            tg.start_soon(self._scheduler.run_forever, self._stop_event)
            for idx in range(max_workers):
                tg.start_soon(self._worker_loop, f"worker-{idx + 1}")

    async def _worker_loop(self, worker_name: str) -> None:
        while not self._stop_event.is_set():
            ticket = await self._rq.dequeue(timeout_s=0.1)
            if ticket is None:
                continue
            agent_id = ticket.agent_id
            try:
                ag = await self._store.get_agent(agent_id)
                if ag is None or ag.state != AgentState.READY:
                    continue

                self._active_workers.add(agent_id)
                scope = anyio.CancelScope()
                self._lifecycle.register_cancel_scope(agent_id, scope)
                try:
                    spec = self._model_resolver(ag.model_ref)
                    runtime = self._runtime_factory(spec)
                    outcome = await runtime.run_agent(
                        agent=ag,
                        model_spec=spec,
                        timeout_clock=self._timeout_clock,
                        cancel_scope=scope,
                        is_shutting_down=self._stop_event.is_set,
                    )
                    self._outcomes[agent_id] = outcome
                    await self._post_worker_step(agent_id, outcome)
                finally:
                    self._lifecycle.unregister_cancel_scope(agent_id)
                    self._active_workers.discard(agent_id)
            finally:
                await self._rq.mark_done(agent_id)

    async def _post_worker_step(self, agent_id: str, outcome: RuntimeStepOutcome) -> None:
        ag = await self._store.get_agent(agent_id)
        if ag is None:
            return

        if outcome.final_state in TERMINAL_STATES:
            # Finalize isolated Git worktree if this was a coding subagent (NEVER auto-merge!)
            wt_summary = ""
            if ag.worktree_id:
                try:
                    wt = await self._wt.finalize_on_complete(ag.worktree_id)
                    stats = wt.diff_stats
                    wt_summary = (
                        f" | worktree {wt.worktree_id[-6:]} ({wt.status.value}): "
                        f"+{stats.get('insertions', 0)} -{stats.get('deletions', 0)} "
                        f"across {stats.get('file_count', 0)} file(s)"
                    )
                except Exception as exc:
                    log_event(
                        _logger,
                        logging.ERROR,
                        "worktree_finalize_failed",
                        f"Failed to finalize worktree {ag.worktree_id} for {ag.agent_id}: {exc}",
                        exc_info=True,
                        worktree_id=ag.worktree_id,
                        agent_id=ag.agent_id,
                    )
                    wt_summary = f" | worktree finalize error: {exc}"

            if ag.parent_agent_id is not None:
                await self._hooks.run(
                    "SubagentStop",
                    {
                        "session_id": ag.session_id,
                        "agent_id": ag.agent_id,
                        "final_state": outcome.final_state.value,
                    },
                )
                # Dimmed 2-3 line completion preview for UI observability
                preview_lines = (outcome.final_text or outcome.error or "").splitlines()[:3]
                self._bus.publish(
                    TelemetryEvent(
                        event_type=TelemetryEventType.DOMAIN_EVENT_NOTIFICATION,
                        session_id=ag.session_id,
                        agent_id=ag.agent_id,
                        agent_label=f"{ag.name} ({ag.agent_id[-6:]})",
                        payload={
                            "kind": "subagent_completed",
                            "state": outcome.final_state.value,
                            "preview": "\n".join(preview_lines),
                            "worktree_summary": wt_summary,
                            "inspect_hint": f"/agents {ag.agent_id}",
                        },
                    )
                )

            # Immediately satisfy dependencies so BLOCKED parents wake promptly
            unblocked = await self._store.mark_dependency_satisfied(ag.agent_id)
            for wid in unblocked:
                waiter = await self._store.get_agent(wid)
                if waiter is not None and waiter.state == AgentState.BLOCKED:
                    try:
                        ready_w = await self._store.transition_agent_state(
                            agent_id=waiter.agent_id,
                            expected_state=AgentState.BLOCKED,
                            expected_version=waiter.version,
                            next_state=AgentState.READY,
                            clear_execution_id=True,
                        )
                        await self._rq.enqueue(
                            agent_id=ready_w.agent_id,
                            session_id=ready_w.session_id,
                            expected_version=ready_w.version,
                            reason=f"unblocked_by:{ag.agent_id}",
                        )
                    except Exception as exc:
                        log_event(
                            _logger,
                            logging.WARNING,
                            "parent_unblock_transition_skipped",
                            f"Could not transition waiter {waiter.agent_id} BLOCKED->READY: {exc}",
                            agent_id=waiter.agent_id,
                            child_agent_id=ag.agent_id,
                        )

            # Fire-and-forget asynchronous memory consolidation
            if self._memory is not None:
                self._memory.schedule_async_consolidation(
                    session_id=ag.session_id,
                    workspace_id=self._settings.workspace_id,
                )

            ev = self._completion_events.get(agent_id)
            if ev is not None:
                ev.set()

    async def wait_for_agent_terminal(
        self, agent_id: str, *, timeout_s: float | None = 30.0
    ) -> RuntimeStepOutcome | None:
        ag = await self._store.get_agent(agent_id)
        if ag is not None and ag.state in TERMINAL_STATES:
            return self._outcomes.get(agent_id) or RuntimeStepOutcome(final_state=ag.state)
        ev = self._completion_events.setdefault(agent_id, asyncio.Event())
        ag2 = await self._store.get_agent(agent_id)
        if ag2 is not None and ag2.state in TERMINAL_STATES:
            return self._outcomes.get(agent_id) or RuntimeStepOutcome(final_state=ag2.state)
        await asyncio.wait_for(ev.wait(), timeout=timeout_s)
        return self._outcomes.get(agent_id)

    def reset_completion_event(self, agent_id: str) -> None:
        self._completion_events[agent_id] = asyncio.Event()

    def mark_cancelled(self, agent_ids: list[str]) -> None:
        """Release waiters on cancelled agents that had no running worker to report it."""
        for agent_id in agent_ids:
            if agent_id in self._active_workers:
                continue
            self._outcomes[agent_id] = RuntimeStepOutcome(final_state=AgentState.CANCELLED)
            self._completion_events.setdefault(agent_id, asyncio.Event()).set()

    # ------------------------------------------------------------------
    # OrchestratorToolBridge implementation (for built-in subagent/worktree tools)
    # ------------------------------------------------------------------

    async def spawn_agent(
        self,
        *,
        parent_agent_id: str,
        session_id: str,
        name: str,
        profile: str,
        task: str,
        mode: Literal["sync", "async"],
        model: str | None = None,
    ) -> dict[str, Any]:
        spec = await self._lifecycle.spawn_subagent(
            parent_agent_id=parent_agent_id,
            session_id=session_id,
            name=name,
            task=task,
            profile_name=profile,
            mode=mode,
            model_ref_override=model,
        )
        return spec.model_dump()

    async def wait_agent(
        self, *, parent_agent_id: str, agent_ids: list[str], wait_mode: str = "ALL"
    ) -> dict[str, Any]:
        pending_ids: list[str] = []
        done_lines: list[str] = []
        for aid in agent_ids:
            ag = await self._store.get_agent(aid)
            if ag is None:
                done_lines.append(f"- {aid}: not found")
            elif ag.state in TERMINAL_STATES:
                wt = await self._store.get_worktree_by_agent(aid)
                wt_s = f" worktree={wt.worktree_id}({wt.status.value})" if wt else ""
                done_lines.append(f"- {ag.name} ({aid}): {ag.state.value}{wt_s}")
            else:
                pending_ids.append(aid)

        if wait_mode == "ANY" and len(pending_ids) < len(agent_ids):
            pending_ids = []
        return {
            "pending_ids": pending_ids,
            "summary": "\n".join(done_lines) or "All awaited subagents already finished.",
        }

    async def cancel_agent(self, *, session_id: str, agent_id: str) -> dict[str, Any]:
        cancelled = await self._lifecycle.cancel_agent_tree(
            session_id=session_id, target_agent_id=agent_id
        )
        return {
            "cancelled_ids": cancelled,
            "summary": f"Cancelled {len(cancelled)} agent(s): {', '.join(cancelled) or 'none'}",
        }

    async def list_agents(self, *, session_id: str) -> dict[str, Any]:
        return await self._lifecycle.format_agents_summary(session_id)

    async def merge_worktree(
        self,
        *,
        session_id: str,
        worktree_id: str,
        action: Literal["merge", "discard", "diff", "selective"],
        files: list[str] | None = None,
    ) -> dict[str, Any]:
        return await self._wt.apply_decision(
            worktree_id=worktree_id, action=action, files=files
        )
