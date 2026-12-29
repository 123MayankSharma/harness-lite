"""In-memory async priority scheduler queue (`AgentRunQueue`) for READY agents."""

from __future__ import annotations

import asyncio
import heapq
import time
from dataclasses import dataclass, field

from harness_lite.storage.sqlite_store import SqliteStateStore

PRIORITY_HITL_RESUME = 0
PRIORITY_ROOT = 10
PRIORITY_SYNC_SUBAGENT = 20
PRIORITY_ASYNC_SUBAGENT = 30


@dataclass(order=True)
class RunnableAgentTicket:
    priority: int
    enqueued_monotonic: float
    seq: int
    agent_id: str = field(compare=False)
    session_id: str = field(compare=False)
    expected_version: int = field(compare=False, default=0)
    reason: str = field(compare=False, default="ready")


class AgentRunQueue:
    """In-memory async priority queue with agent deduplication, priority upgrade, and in-flight tracking."""

    def __init__(self) -> None:
        self._cond = asyncio.Condition()
        self._heap: list[RunnableAgentTicket] = []
        self._queued: dict[str, RunnableAgentTicket] = {}
        self._in_flight: set[str] = set()
        self._requeue_pending: dict[str, RunnableAgentTicket] = {}
        self._seq = 0
        self._closed = False

    async def enqueue(
        self,
        *,
        agent_id: str,
        session_id: str,
        priority: int = PRIORITY_ROOT,
        expected_version: int = 0,
        reason: str = "ready",
    ) -> bool:
        """Enqueue a READY agent. Coalesces duplicates and upgrades priority if higher."""
        async with self._cond:
            if self._closed:
                return False
            self._seq += 1
            ticket = RunnableAgentTicket(
                priority=priority,
                enqueued_monotonic=time.monotonic(),
                seq=self._seq,
                agent_id=agent_id,
                session_id=session_id,
                expected_version=expected_version,
                reason=reason,
            )

            # If agent is actively running right now, buffer a single follow-up ticket
            if agent_id in self._in_flight:
                prev = self._requeue_pending.get(agent_id)
                if prev is None or priority < prev.priority or expected_version > prev.expected_version:
                    self._requeue_pending[agent_id] = ticket
                return False

            existing = self._queued.get(agent_id)
            if existing is not None:
                if priority < existing.priority:
                    upgraded = RunnableAgentTicket(
                        priority=priority,
                        enqueued_monotonic=existing.enqueued_monotonic,
                        seq=self._seq,
                        agent_id=agent_id,
                        session_id=session_id,
                        expected_version=max(expected_version, existing.expected_version),
                        reason=reason,
                    )
                    self._queued[agent_id] = upgraded
                    heapq.heappush(self._heap, upgraded)
                    self._cond.notify()
                elif expected_version > existing.expected_version:
                    existing.expected_version = expected_version
                    existing.reason = reason
                return False

            self._queued[agent_id] = ticket
            heapq.heappush(self._heap, ticket)
            self._cond.notify()
            return True

    async def dequeue(self, *, timeout_s: float | None = None) -> RunnableAgentTicket | None:
        """Pop highest-priority READY agent and mark it in-flight."""
        async with self._cond:
            while True:
                while self._heap:
                    top = heapq.heappop(self._heap)
                    current = self._queued.get(top.agent_id)
                    # Skip superseded stale heap entries from priority upgrades
                    if current is None or current.seq != top.seq:
                        continue
                    del self._queued[top.agent_id]
                    self._in_flight.add(top.agent_id)
                    return top

                if self._closed:
                    return None

                if timeout_s is None:
                    await self._cond.wait()
                else:
                    try:
                        await asyncio.wait_for(self._cond.wait(), timeout=timeout_s)
                    except asyncio.TimeoutError:
                        return None

    async def mark_done(self, agent_id: str) -> None:
        """Release in-flight tracking and surface any buffered re-enqueue ticket."""
        async with self._cond:
            self._in_flight.discard(agent_id)
            pending = self._requeue_pending.pop(agent_id, None)
            if pending is not None and not self._closed:
                self._queued[agent_id] = pending
                heapq.heappush(self._heap, pending)
                self._cond.notify()

    async def rehydrate_from_store(
        self, store: SqliteStateStore, *, session_id: str | None = None
    ) -> int:
        """Populate in-memory queue from durable SQLite READY agents after restart."""
        ready_agents = await store.list_ready_agents(session_id)
        count = 0
        for ag in ready_agents:
            prio = PRIORITY_ROOT if ag.parent_agent_id is None else PRIORITY_SYNC_SUBAGENT
            added = await self.enqueue(
                agent_id=ag.agent_id,
                session_id=ag.session_id,
                priority=prio,
                expected_version=ag.version,
                reason="rehydrated",
            )
            if added:
                count += 1
        return count

    async def close(self) -> None:
        async with self._cond:
            self._closed = True
            self._cond.notify_all()

    @property
    def pending_count(self) -> int:
        return len(self._queued)

    @property
    def in_flight_count(self) -> int:
        return len(self._in_flight)
