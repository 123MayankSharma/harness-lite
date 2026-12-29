"""HITLOrchestrator: indefinite checkpointed waits, worker release, restart recovery & single-call approvals."""

from __future__ import annotations

import asyncio
from typing import Any

from harness_lite.domain.events import EventEnvelope, EventType, new_id
from harness_lite.domain.models import (
    AgentRecord,
    CheckpointRecord,
    PendingRequestRecord,
    PendingRequestStatus,
    PendingRequestType,
    ToolCallBinding,
    ToolExecutionRecord,
    deterministic_request_id,
)
from harness_lite.domain.states import AgentState
from harness_lite.hitl.protocol import UiActorQueue, UiRequest, UiRequestKind, UiResponse
from harness_lite.memory.manager import MemoryManager
from harness_lite.queue.run_queue import PRIORITY_HITL_RESUME, AgentRunQueue
from harness_lite.runtime.agent_runtime import ReentrantTimeoutClock
from harness_lite.runtime.providers.base import ToolCallIntent
from harness_lite.runtime.state_machine import AgentStateMachine
from harness_lite.storage.sqlite_store import SqliteStateStore


class HITLOrchestrator:
    """Suspends agents cleanly on approvals / human input, releases workers, and resumes on response."""

    def __init__(
        self,
        *,
        store: SqliteStateStore,
        state_machine: AgentStateMachine,
        run_queue: AgentRunQueue,
        ui_queue: UiActorQueue,
        timeout_clock: ReentrantTimeoutClock,
        memory_manager: MemoryManager | None = None,
    ) -> None:
        self._store = store
        self._sm = state_machine
        self._rq = run_queue
        self._ui = ui_queue
        self._clock = timeout_clock
        self._memory = memory_manager
        self._watcher_tasks: set[asyncio.Task[Any]] = set()

    @staticmethod
    def _agent_label(agent: AgentRecord) -> str:
        if agent.parent_agent_id is None:
            return "root"
        return f"subagent: {agent.name} ({agent.agent_id[-6:]})"

    def _spawn_watcher(self, coro: Any) -> None:
        task = asyncio.create_task(coro)
        self._watcher_tasks.add(task)
        task.add_done_callback(self._watcher_tasks.discard)

    async def suspend_for_approval(
        self,
        *,
        agent: AgentRecord,
        binding: ToolCallBinding,
        tool_exec: ToolExecutionRecord,
        checkpoint: CheckpointRecord,
        diff_preview: str | None,
    ) -> str:
        """Persist single-use bound approval request, move RUNNING -> WAITING_FOR_APPROVAL, release worker."""
        preq = await self._store.create_pending_request(
            PendingRequestRecord(
                request_id=binding.request_id,
                session_id=agent.session_id,
                agent_id=agent.agent_id,
                checkpoint_id=checkpoint.checkpoint_id,
                request_type=PendingRequestType.TOOL_APPROVAL,
                tool_execution_id=tool_exec.tool_execution_id,
                bound_tool_name=binding.tool_name,
                bound_args_sha256=binding.args_sha256,
                bound_working_dir=binding.working_directory,
                binding_fingerprint=binding.binding_fingerprint(),
                payload={
                    "tool_name": binding.tool_name,
                    "arguments": binding.arguments,
                    "working_directory": binding.working_directory,
                    "diff_preview": diff_preview,
                    "request_id": binding.request_id,
                    "checkpoint_id": checkpoint.checkpoint_id,
                    "tool_execution_id": tool_exec.tool_execution_id,
                },
            )
        )
        await self._sm.transition(
            agent=agent,
            next_state=AgentState.WAITING_FOR_APPROVAL,
            event_type=EventType.TOOL_REQUESTED,
            request_id=binding.request_id,
            expected_execution_id=agent.active_execution_id,
            clear_execution_id=True,
            checkpoint_id=checkpoint.checkpoint_id,
            payload={
                "policy_decision": "ASK",
                "pending_request_id": preq.pending_request_id,
                "tool_execution_id": tool_exec.tool_execution_id,
                "tool_name": binding.tool_name,
                "args_hash": binding.args_sha256,
                "working_dir": binding.working_directory,
                "diff_preview": diff_preview,
            },
            publish_event=False,
        )

        # Dispatch asynchronously to central UI Actor Queue without holding the agent worker!
        ui_req = await self._ui.submit(
            kind=UiRequestKind.TOOL_APPROVAL,
            pending_request_id=preq.pending_request_id,
            agent_id=agent.agent_id,
            agent_label=self._agent_label(agent),
            payload=preq.payload,
        )
        self._spawn_watcher(self._await_and_resolve_approval(preq.pending_request_id, ui_req))
        return preq.pending_request_id

    async def suspend_for_user_input(
        self,
        *,
        agent: AgentRecord,
        tool_call: ToolCallIntent,
        checkpoint: CheckpointRecord,
    ) -> str:
        """Persist question, emit USER_INPUT_REQUIRED, move RUNNING -> WAITING_FOR_INPUT, release worker."""
        req_id = deterministic_request_id("user_input", agent.agent_id, checkpoint.checkpoint_id, tool_call.tool_call_id)
        question = str(tool_call.arguments.get("question", "Input required:"))
        choices = tool_call.arguments.get("choices")
        default = tool_call.arguments.get("default")
        payload = {
            "question": question,
            "choices": choices if isinstance(choices, list) else None,
            "default": str(default) if default is not None else None,
            "tool_call_id": tool_call.tool_call_id,
        }
        preq = await self._store.create_pending_request(
            PendingRequestRecord(
                request_id=req_id,
                session_id=agent.session_id,
                agent_id=agent.agent_id,
                checkpoint_id=checkpoint.checkpoint_id,
                request_type=PendingRequestType.USER_INPUT,
                payload=payload,
            )
        )
        await self._sm.transition(
            agent=agent,
            next_state=AgentState.WAITING_FOR_INPUT,
            event_type=EventType.USER_INPUT_REQUIRED,
            request_id=req_id,
            expected_execution_id=agent.active_execution_id,
            clear_execution_id=True,
            checkpoint_id=checkpoint.checkpoint_id,
            payload={
                "pending_request_id": preq.pending_request_id,
                **payload,
            },
            publish_event=False,
        )

        ui_req = await self._ui.submit(
            kind=UiRequestKind.USER_INPUT,
            pending_request_id=preq.pending_request_id,
            agent_id=agent.agent_id,
            agent_label=self._agent_label(agent),
            payload=payload,
        )
        self._spawn_watcher(self._await_and_resolve_user_input(preq.pending_request_id, ui_req))
        return preq.pending_request_id

    async def _await_and_resolve_approval(self, pending_request_id: str, ui_req: UiRequest) -> None:
        try:
            resp = await ui_req.response_future
        except asyncio.CancelledError:
            return
        approved = resp.action == "approve"
        await self.resolve_approval(
            pending_request_id,
            approved=approved,
            reason=resp.reason or ("" if approved else "Denied by user"),
        )

    async def _await_and_resolve_user_input(self, pending_request_id: str, ui_req: UiRequest) -> None:
        try:
            resp = await ui_req.response_future
        except asyncio.CancelledError:
            return
        answer = resp.value if resp.action == "answer" else f"[User input error: {resp.reason or resp.action}]"
        await self.resolve_user_input(pending_request_id, answer=answer)

    async def resolve_approval(
        self,
        pending_request_id: str,
        *,
        approved: bool,
        reason: str = "",
        approver: str = "user",
    ) -> bool:
        """Persist TOOL_APPROVED / TOOL_DENIED, transition WAITING_FOR_APPROVAL -> READY, reschedule."""
        new_status = PendingRequestStatus.APPROVED if approved else PendingRequestStatus.DENIED
        resolved = await self._store.resolve_pending_request(
            pending_request_id,
            new_status=new_status,
            resolution={
                "approved": approved,
                "reason": reason,
                "approver": approver,
            },
            resolved_by=approver,
        )
        if resolved is None:
            return False  # Already resolved idempotently

        ag = await self._store.get_agent(resolved.agent_id)
        if ag is None or ag.state != AgentState.WAITING_FOR_APPROVAL:
            return False

        ready_ag, _ = await self._sm.transition(
            agent=ag,
            next_state=AgentState.READY,
            event_type=EventType.TOOL_APPROVED if approved else EventType.TOOL_DENIED,
            request_id=new_id("req"),
            clear_execution_id=True,
            checkpoint_id=resolved.checkpoint_id,
            payload={
                "pending_request_id": pending_request_id,
                "tool_execution_id": resolved.tool_execution_id,
                "args_hash": resolved.bound_args_sha256,
                "approver": approver,
                "reason": reason,
            },
            publish_event=True,
        )
        await self._rq.enqueue(
            agent_id=ready_ag.agent_id,
            session_id=ready_ag.session_id,
            priority=PRIORITY_HITL_RESUME,
            expected_version=ready_ag.version,
            reason="hitl_approval_resolved",
        )
        return True

    async def resolve_user_input(
        self,
        pending_request_id: str,
        *,
        answer: str,
        responder: str = "user",
    ) -> bool:
        """Persist USER_INPUT_RECEIVED + STM landmark, move WAITING_FOR_INPUT -> READY, reschedule."""
        resolved = await self._store.resolve_pending_request(
            pending_request_id,
            new_status=PendingRequestStatus.ANSWERED,
            resolution={"answer": answer, "responder": responder},
            resolved_by=responder,
        )
        if resolved is None:
            return False

        ag = await self._store.get_agent(resolved.agent_id)
        if ag is None or ag.state != AgentState.WAITING_FOR_INPUT:
            return False

        question = str(resolved.payload.get("question", ""))
        ready_ag, lsn = await self._sm.transition(
            agent=ag,
            next_state=AgentState.READY,
            event_type=EventType.USER_INPUT_RECEIVED,
            request_id=new_id("req"),
            clear_execution_id=True,
            checkpoint_id=resolved.checkpoint_id,
            payload={
                "pending_request_id": pending_request_id,
                "question": question,
                "answer": answer,
            },
            publish_event=True,
        )
        if self._memory is not None:
            await self._memory.on_landmark_event(
                EventEnvelope(
                    event_type=EventType.USER_INPUT_RECEIVED,
                    session_id=ready_ag.session_id,
                    agent_id=ready_ag.agent_id,
                    request_id=pending_request_id,
                    correlation_id=ready_ag.session_id,
                    wal_lsn=lsn,
                    payload={"question": question, "answer": answer},
                )
            )
        await self._rq.enqueue(
            agent_id=ready_ag.agent_id,
            session_id=ready_ag.session_id,
            priority=PRIORITY_HITL_RESUME,
            expected_version=ready_ag.version,
            reason="hitl_user_input_received",
        )
        return True

    async def reemit_pending_requests(self, session_id: str) -> int:
        """Re-surface persisted PENDING requests into UiActorQueue after a CLI restart (`--resume`)."""
        pending = await self._store.list_pending_requests(
            session_id, status=PendingRequestStatus.PENDING
        )
        count = 0
        for preq in pending:
            ag = await self._store.get_agent(preq.agent_id)
            if ag is None:
                continue
            if preq.request_type == PendingRequestType.TOOL_APPROVAL:
                ui_req = await self._ui.submit(
                    kind=UiRequestKind.TOOL_APPROVAL,
                    pending_request_id=preq.pending_request_id,
                    agent_id=ag.agent_id,
                    agent_label=self._agent_label(ag),
                    payload=preq.payload,
                )
                self._spawn_watcher(self._await_and_resolve_approval(preq.pending_request_id, ui_req))
                count += 1
            elif preq.request_type == PendingRequestType.USER_INPUT:
                ui_req = await self._ui.submit(
                    kind=UiRequestKind.USER_INPUT,
                    pending_request_id=preq.pending_request_id,
                    agent_id=ag.agent_id,
                    agent_label=self._agent_label(ag),
                    payload=preq.payload,
                )
                self._spawn_watcher(self._await_and_resolve_user_input(preq.pending_request_id, ui_req))
                count += 1
        return count

    async def close(self) -> None:
        for t in list(self._watcher_tasks):
            t.cancel()
        if self._watcher_tasks:
            await asyncio.gather(*list(self._watcher_tasks), return_exceptions=True)
        self._watcher_tasks.clear()
