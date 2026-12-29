"""Single central UI Actor Queue protocol replacing multi-lock HITL coordination."""

from __future__ import annotations

import asyncio
import heapq
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from harness_lite.domain.events import new_id


class UiRequestKind(str, Enum):
    TOOL_APPROVAL = "tool_approval"
    USER_INPUT = "user_input"
    CANCEL_CONFIRM = "cancel_confirm"
    TIMEOUT_EXTEND = "timeout_extend"
    CRASH_RECOVERY = "crash_recovery"


@dataclass(frozen=True)
class UiResponse:
    action: str  # approve | deny | answer | cancel | continue | extend | retry | fail
    value: str = ""
    reason: str = ""
    extend_seconds: float | None = None


@dataclass(order=True)
class UiRequest:
    priority: int
    seq: int
    ui_request_id: str = field(compare=False, default_factory=lambda: new_id("uireq"))
    kind: UiRequestKind = field(compare=False, default=UiRequestKind.USER_INPUT)
    pending_request_id: str | None = field(compare=False, default=None)
    agent_id: str = field(compare=False, default="root")
    agent_label: str = field(compare=False, default="root")
    payload: dict[str, Any] = field(compare=False, default_factory=dict)
    response_future: asyncio.Future[UiResponse] = field(compare=False, default=None)  # type: ignore[assignment]
    cancellation_event: asyncio.Event = field(compare=False, default_factory=asyncio.Event)


class UiActorQueue:
    """Single central priority queue owned exclusively by the active UI / Headless client.

    Guarantees:
    - Strict 1-at-a-time HITL prompt presentation with zero lock-ordering deadlocks.
    - Deduplicates repeated `CANCEL_CONFIRM` presses while a cancel modal is already active.
    - Supports instant auto-dismissal of stale modals via `cancellation_event`.
    """

    def __init__(self) -> None:
        self._cond = asyncio.Condition()
        self._heap: list[UiRequest] = []
        self._seq = 0
        self._active_request: UiRequest | None = None
        self._queued_pending_ids: set[str] = set()
        self._closed = False

    @property
    def active_request(self) -> UiRequest | None:
        return self._active_request

    @property
    def pending_count(self) -> int:
        return len(self._heap)

    async def submit(
        self,
        *,
        kind: UiRequestKind,
        agent_id: str,
        agent_label: str,
        payload: dict[str, Any],
        pending_request_id: str | None = None,
        priority: int | None = None,
    ) -> UiRequest:
        """Enqueue a typed UiRequest and return it (callers can await `req.response_future`)."""
        loop = asyncio.get_running_loop()
        eff_priority = priority
        if eff_priority is None:
            if kind == UiRequestKind.CANCEL_CONFIRM:
                eff_priority = 0
            elif kind == UiRequestKind.TIMEOUT_EXTEND:
                eff_priority = 1
            else:
                eff_priority = 2

        async with self._cond:
            # Idempotent Ctrl+C: if a CANCEL_CONFIRM modal is already open or queued, reuse it!
            if kind == UiRequestKind.CANCEL_CONFIRM:
                if (
                    self._active_request is not None
                    and self._active_request.kind == UiRequestKind.CANCEL_CONFIRM
                    and not self._active_request.response_future.done()
                ):
                    return self._active_request
                for existing in self._heap:
                    if (
                        existing.kind == UiRequestKind.CANCEL_CONFIRM
                        and not existing.response_future.done()
                    ):
                        return existing

            # Deduplicate re-emitted durable pending_request_ids
            if pending_request_id and pending_request_id in self._queued_pending_ids:
                for existing in self._heap:
                    if existing.pending_request_id == pending_request_id:
                        return existing
                if (
                    self._active_request is not None
                    and self._active_request.pending_request_id == pending_request_id
                ):
                    return self._active_request

            self._seq += 1
            req = UiRequest(
                priority=eff_priority,
                seq=self._seq,
                kind=kind,
                pending_request_id=pending_request_id,
                agent_id=agent_id,
                agent_label=agent_label,
                payload=payload,
                response_future=loop.create_future(),
            )
            if pending_request_id:
                self._queued_pending_ids.add(pending_request_id)
            heapq.heappush(self._heap, req)
            self._cond.notify()
            return req

    async def next_request(self, *, timeout_s: float | None = None) -> UiRequest | None:
        """Pop the next highest-priority UiRequest for the UI actor (1-at-a-time)."""
        async with self._cond:
            while not self._heap:
                if self._closed:
                    return None
                if timeout_s is None:
                    await self._cond.wait()
                else:
                    try:
                        await asyncio.wait_for(self._cond.wait(), timeout=timeout_s)
                    except asyncio.TimeoutError:
                        return None
            req = heapq.heappop(self._heap)
            self._active_request = req
            return req

    async def complete_request(self, req: UiRequest, response: UiResponse) -> None:
        async with self._cond:
            if req.pending_request_id:
                self._queued_pending_ids.discard(req.pending_request_id)
            if self._active_request is req:
                self._active_request = None
            if not req.response_future.done():
                req.response_future.set_result(response)
            self._cond.notify_all()

    async def dismiss_cancel_confirm(self) -> bool:
        """Auto-dismiss stale `Cancel task? (y/n)` modal if task completes naturally."""
        async with self._cond:
            dismissed = False
            if (
                self._active_request is not None
                and self._active_request.kind == UiRequestKind.CANCEL_CONFIRM
            ):
                self._active_request.cancellation_event.set()
                if not self._active_request.response_future.done():
                    self._active_request.response_future.set_result(
                        UiResponse(action="continue", reason="task_completed_naturally")
                    )
                dismissed = True
            remaining: list[UiRequest] = []
            for req in self._heap:
                if req.kind == UiRequestKind.CANCEL_CONFIRM:
                    req.cancellation_event.set()
                    if not req.response_future.done():
                        req.response_future.set_result(
                            UiResponse(action="continue", reason="task_completed_naturally")
                        )
                    dismissed = True
                else:
                    remaining.append(req)
            if len(remaining) != len(self._heap):
                heapq.heapify(remaining)
                self._heap = remaining
            return dismissed

    async def dismiss_for_agent(self, agent_id: str) -> None:
        """Auto-dismiss open or queued requests for a cancelled agent."""
        async with self._cond:
            if self._active_request is not None and self._active_request.agent_id == agent_id:
                self._active_request.cancellation_event.set()
                if not self._active_request.response_future.done():
                    self._active_request.response_future.set_result(
                        UiResponse(action="deny", reason="agent_cancelled")
                    )
            remaining: list[UiRequest] = []
            for req in self._heap:
                if req.agent_id == agent_id:
                    if req.pending_request_id:
                        self._queued_pending_ids.discard(req.pending_request_id)
                    req.cancellation_event.set()
                    if not req.response_future.done():
                        req.response_future.set_result(
                            UiResponse(action="deny", reason="agent_cancelled")
                        )
                else:
                    remaining.append(req)
            heapq.heapify(remaining)
            self._heap = remaining

    async def close(self) -> None:
        async with self._cond:
            self._closed = True
            if self._active_request is not None:
                self._active_request.cancellation_event.set()
                if not self._active_request.response_future.done():
                    self._active_request.response_future.cancel()
            for req in self._heap:
                req.cancellation_event.set()
                if not req.response_future.done():
                    req.response_future.cancel()
            self._heap.clear()
            self._queued_pending_ids.clear()
            self._cond.notify_all()
