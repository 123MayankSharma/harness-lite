"""Scheduler: consumes DurableQueue events, projects state idempotently, and feeds AgentRunQueue."""

from __future__ import annotations

import asyncio
import logging

from harness_lite.domain.events import EventEnvelope, EventType
from harness_lite.domain.states import AgentState
from harness_lite.observability.logging import get_logger, log_event
from harness_lite.queue.base import DurableQueueAdapter

_logger = get_logger("orchestrator.scheduler")
from harness_lite.queue.outbox import OutboxRelay
from harness_lite.queue.run_queue import (
    PRIORITY_ASYNC_SUBAGENT,
    PRIORITY_HITL_RESUME,
    PRIORITY_ROOT,
    PRIORITY_SYNC_SUBAGENT,
    AgentRunQueue,
)
from harness_lite.storage.projections import EventProjector
from harness_lite.storage.sqlite_store import SqliteStateStore

HITL_WAKE_EVENTS: frozenset[EventType] = frozenset(
    {EventType.TOOL_APPROVED, EventType.TOOL_DENIED, EventType.USER_INPUT_RECEIVED, EventType.AGENT_RESUMED}
)


class Scheduler:
    """Bridges Tier-1 DurableQueue -> SQLite projections -> Tier-2 in-memory AgentRunQueue."""

    def __init__(
        self,
        *,
        session_id: str,
        store: SqliteStateStore,
        durable_queue: DurableQueueAdapter,
        run_queue: AgentRunQueue,
        outbox: OutboxRelay,
        consumer_group: str = "scheduler",
        consumer_name: str = "scheduler-1",
    ) -> None:
        self._session_id = session_id
        self._store = store
        self._dq = durable_queue
        self._rq = run_queue
        self._outbox = outbox
        self._group = consumer_group
        self._consumer = consumer_name
        self._topic = outbox.topic_for_session(session_id)
        self._projector = EventProjector(store)
        self._running = False

    async def rehydrate(self) -> int:
        """Relay unpublished events and enqueue READY agents for this session after restart."""
        await self._outbox.relay_pending(session_id=self._session_id)
        return await self._rq.rehydrate_from_store(self._store, session_id=self._session_id)

    async def process_one_batch(self, *, block_ms: int = 100) -> int:
        """Consume and process one batch from DurableQueue (deterministic helper for loops & tests)."""
        messages = await self._dq.consume(
            self._topic, self._group, self._consumer, batch_size=16, block_ms=block_ms
        )
        processed = 0
        for msg in messages:
            try:
                await self._handle_envelope(msg.envelope)
                await self._dq.ack(self._topic, self._group, msg.delivery_id)
                processed += 1
            except Exception as exc:
                log_event(
                    _logger,
                    logging.ERROR,
                    "scheduler_message_nacked",
                    f"Scheduler nacked delivery {msg.delivery_id} ({msg.envelope.event_type.value}): {exc}",
                    exc_info=True,
                    delivery_id=msg.delivery_id,
                    event_id=msg.envelope.event_id,
                    attempt=msg.attempt,
                )
                await self._dq.nack(
                    self._topic,
                    self._group,
                    msg.delivery_id,
                    requeue=True,
                    delay_ms=250,
                    error=str(exc),
                )
        return processed

    async def _handle_envelope(self, env: EventEnvelope) -> None:
        # 1. Idempotent projection into SQLite (safe no-op if already projected by writer)
        await self._projector.project_event(env, published_to_queue=True)

        # 2. If a child agent finished, wake any BLOCKED parent waiters!
        if env.event_type in (
            EventType.AGENT_COMPLETED,
            EventType.AGENT_FAILED,
            EventType.AGENT_CANCELLED,
        ):
            unblocked_waiters = await self._store.mark_dependency_satisfied(env.agent_id)
            for wid in unblocked_waiters:
                waiter = await self._store.get_agent(wid)
                if waiter is None:
                    continue
                if waiter.state == AgentState.BLOCKED:
                    try:
                        waiter = await self._store.transition_agent_state(
                            agent_id=waiter.agent_id,
                            expected_state=AgentState.BLOCKED,
                            expected_version=waiter.version,
                            next_state=AgentState.READY,
                            clear_execution_id=True,
                        )
                    except Exception as exc:
                        log_event(
                            _logger,
                            logging.WARNING,
                            "scheduler_unblock_race",
                            f"Concurrent transition while unblocking waiter {waiter.agent_id}: {exc}",
                            agent_id=waiter.agent_id,
                        )
                        waiter = await self._store.get_agent(wid)
                if waiter is not None and waiter.state == AgentState.READY:
                    await self._rq.enqueue(
                        agent_id=waiter.agent_id,
                        session_id=waiter.session_id,
                        priority=PRIORITY_ROOT if waiter.parent_agent_id is None else PRIORITY_SYNC_SUBAGENT,
                        expected_version=waiter.version,
                        reason=f"unblocked_by:{env.agent_id}",
                    )

        # 3. Enqueue target agent onto AgentRunQueue if it is currently READY
        if env.event_type in (
            EventType.TASK_CREATED,
            EventType.AGENT_SPAWNED,
            *HITL_WAKE_EVENTS,
        ):
            ag = await self._store.get_agent(env.agent_id)
            if ag is not None and ag.state == AgentState.READY:
                if env.event_type in HITL_WAKE_EVENTS:
                    prio = PRIORITY_HITL_RESUME
                elif ag.parent_agent_id is None:
                    prio = PRIORITY_ROOT
                elif env.payload.get("mode") == "async":
                    prio = PRIORITY_ASYNC_SUBAGENT
                else:
                    prio = PRIORITY_SYNC_SUBAGENT
                await self._rq.enqueue(
                    agent_id=ag.agent_id,
                    session_id=ag.session_id,
                    priority=prio,
                    expected_version=ag.version,
                    reason=env.event_type.value,
                )

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        self._running = True
        reclaim_tick = 0
        try:
            while not stop_event.is_set():
                await self.process_one_batch(block_ms=100)
                reclaim_tick += 1
                if reclaim_tick >= 50:
                    reclaim_tick = 0
                    reclaimed = await self._dq.reclaim_stale(
                        self._topic, self._group, self._consumer
                    )
                    for msg in reclaimed:
                        try:
                            await self._handle_envelope(msg.envelope)
                            await self._dq.ack(self._topic, self._group, msg.delivery_id)
                        except Exception as exc:
                            await self._dq.nack(
                                self._topic, self._group, msg.delivery_id, error=str(exc)
                            )
        finally:
            self._running = False
