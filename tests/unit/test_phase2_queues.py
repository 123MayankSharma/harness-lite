"""Phase 2 tests: Pluggable durable queue adapters, outbox relay, EventBus, and AgentRunQueue.

Includes adversarial attack tests for deduplication, crash gaps, stale leases, DLQ, and slow UI subscribers.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest

from harness_lite.domain import (
    AgentRecord,
    AgentState,
    ConfigurationError,
    EventEnvelope,
    EventType,
    SessionRecord,
    TelemetryEvent,
    TelemetryEventType,
    new_id,
)
from harness_lite.queue import (
    PRIORITY_ASYNC_SUBAGENT,
    PRIORITY_HITL_RESUME,
    PRIORITY_ROOT,
    PRIORITY_SYNC_SUBAGENT,
    AgentRunQueue,
    EventBus,
    InMemoryQueueAdapter,
    OutboxRelay,
    RedisStreamsQueueAdapter,
    SqliteDurableQueueAdapter,
    create_durable_queue,
)
from harness_lite.storage import InMemoryPageTableWAL, SqliteStateStore


def _env(session_id: str = "sess_q", event_type: EventType = EventType.TASK_CREATED) -> EventEnvelope:
    return EventEnvelope(
        event_type=event_type,
        session_id=session_id,
        agent_id="ag_root",
        request_id=new_id("req"),
        correlation_id="corr_q",
        payload={"ok": True},
    )


class _FakeAsyncRedis:
    """Faithful async Redis Streams double supporting fault injection for adversarial tests."""

    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
        self.groups: dict[tuple[str, str], int] = {}  # last read index
        self.pending: dict[tuple[str, str], dict[str, tuple[str, float, dict[str, str]]]] = {}
        self.seq = 0
        self.fail_next_xadd = False

    async def set(self, key: str, value: str, *, nx: bool = False, ex: int | None = None) -> bool:
        if nx and key in self.kv:
            return False
        self.kv[key] = value
        return True

    async def get(self, key: str) -> str | None:
        return self.kv.get(key)

    async def delete(self, key: str) -> int:
        return 1 if self.kv.pop(key, None) is not None else 0

    async def xgroup_create(self, topic: str, group: str, id: str = "0", mkstream: bool = True) -> None:
        if (topic, group) in self.groups:
            raise RuntimeError("BUSYGROUP Consumer Group name already exists")
        self.streams.setdefault(topic, [])
        self.groups[(topic, group)] = 0
        self.pending[(topic, group)] = {}

    async def xadd(self, topic: str, fields: dict[str, str]) -> str:
        if self.fail_next_xadd:
            self.fail_next_xadd = False
            raise ConnectionError("Simulated Redis crash during XADD")
        self.seq += 1
        sid = f"{int(time.time() * 1000)}-{self.seq}"
        self.streams.setdefault(topic, []).append((sid, dict(fields)))
        return sid

    async def xreadgroup(
        self, group: str, consumer: str, streams: dict[str, str], count: int = 16, block: int | None = None
    ) -> list[tuple[str, list[tuple[str, dict[str, str]]]]]:
        out = []
        for topic in streams:
            entries = self.streams.get(topic, [])
            cursor = self.groups[(topic, group)]
            batch = entries[cursor : cursor + count]
            self.groups[(topic, group)] = cursor + len(batch)
            for sid, fields in batch:
                self.pending[(topic, group)][sid] = (consumer, time.monotonic(), fields)
            if batch:
                out.append((topic, batch))
        return out

    async def xack(self, topic: str, group: str, delivery_id: str) -> int:
        return 1 if self.pending[(topic, group)].pop(delivery_id, None) is not None else 0

    async def xrange(self, topic: str, min: str, max: str, count: int = 1) -> list[tuple[str, dict[str, str]]]:
        return [(sid, f) for sid, f in self.streams.get(topic, []) if sid == min][:count]

    async def xautoclaim(
        self, topic: str, group: str, consumer: str, min_idle_time: int, start_id: str = "0-0", count: int = 32
    ) -> tuple[str, list[tuple[str, dict[str, str]]], list[str]]:
        now = time.monotonic()
        claimed: list[tuple[str, dict[str, str]]] = []
        for sid, (old_c, ts, fields) in list(self.pending[(topic, group)].items()):
            if (now - ts) * 1000.0 >= min_idle_time and len(claimed) < count:
                self.pending[(topic, group)][sid] = (consumer, now, fields)
                claimed.append((sid, fields))
        return ("0-0", claimed, [])

    async def xlen(self, topic: str) -> int:
        return len(self.streams.get(topic, []))


class TestDurableQueueAdapters:
    @pytest.mark.parametrize("backend", ["memory", "sqlite"])
    async def test_dedup_delayed_nack_reclaim_and_dlq(self, backend: str) -> None:
        store = SqliteStateStore(":memory:")
        await store.open()
        try:
            if backend == "sqlite":
                q = create_durable_queue("sqlite", store=store, lease_ms=30, max_attempts=3)
            else:
                q = create_durable_queue("memory", lease_ms=30, max_attempts=3)
            await q.start()

            ev = _env()
            # Duplicate publishes with identical dedup_key MUST coalesce
            id1 = await q.publish("t1", ev, dedup_key=ev.event_id)
            id2 = await q.publish("t1", ev, dedup_key=ev.event_id)
            assert id1 == id2

            # Attempt 1: consume and nack with short 25ms backoff
            batch1 = await q.consume("t1", "scheduler", "c1", block_ms=50)
            assert len(batch1) == 1
            assert batch1[0].attempt == 1
            await q.nack("t1", "scheduler", batch1[0].delivery_id, requeue=True, delay_ms=25, error="transient")

            # Delayed retry wakes promptly when delay elapses (not blocked for full 500ms)
            t0 = time.monotonic()
            batch2 = await q.consume("t1", "scheduler", "c1", block_ms=500)
            elapsed = time.monotonic() - t0
            assert len(batch2) == 1
            assert batch2[0].attempt == 2
            assert elapsed < 0.35

            # Simulate consumer c1 crashes without acking; c2 reclaims after lease expires
            await asyncio.sleep(0.05)
            reclaimed = await q.reclaim_stale("t1", "scheduler", "c2", min_idle_ms=30)
            assert len(reclaimed) == 1
            assert reclaimed[0].attempt == 3

            # Exceeding max_attempts=3 on nack routes cleanly to DLQ
            await q.nack("t1", "scheduler", reclaimed[0].delivery_id, requeue=True, error="fatal")
            assert await q.dlq_count("t1", "scheduler") == 1
            # Duplicate nack on already dead-lettered message is a safe no-op
            await q.nack("t1", "scheduler", reclaimed[0].delivery_id, requeue=True, error="again")
            assert await q.dlq_count("t1", "scheduler") == 1
            await q.close()
        finally:
            await store.close()

    async def test_adversarial_redis_streams_xadd_crash_does_not_lose_event(self) -> None:
        fake_redis = _FakeAsyncRedis()
        q = create_durable_queue("redis", client=fake_redis, max_attempts=2)
        assert isinstance(q, RedisStreamsQueueAdapter)
        await q.start()

        ev = _env()
        # Adversarial fault injection: Redis crashes mid-publish AFTER SET NX, DURING XADD
        fake_redis.fail_next_xadd = True
        with pytest.raises(ConnectionError, match="Simulated Redis crash"):
            await q.publish("harness.events.s1", ev, dedup_key=ev.event_id)

        # Critical assertion: retry MUST succeed (dedup lock was released on XADD failure!)
        sid1 = await q.publish("harness.events.s1", ev, dedup_key=ev.event_id)
        sid2 = await q.publish("harness.events.s1", ev, dedup_key=ev.event_id)
        assert sid1 == sid2

        msgs = await q.consume("harness.events.s1", "scheduler", "c1", block_ms=10)
        assert len(msgs) == 1
        assert msgs[0].envelope.event_id == ev.event_id

        # Simulate idle crash + XAUTOCLAIM + DLQ on max attempts
        await asyncio.sleep(0.02)
        reclaimed = await q.reclaim_stale("harness.events.s1", "scheduler", "c2", min_idle_ms=10)
        assert len(reclaimed) == 1
        await q.nack("harness.events.s1", "scheduler", reclaimed[0].delivery_id, requeue=True, error="boom")
        assert await q.dlq_count("harness.events.s1", "scheduler") == 1
        await q.close()

    def test_custom_pluggable_queue_factory(self) -> None:
        q = create_durable_queue("custom:harness_lite.queue.memory_adapter:InMemoryQueueAdapter")
        assert isinstance(q, InMemoryQueueAdapter)
        with pytest.raises(ConfigurationError):
            create_durable_queue("unknown_broker")
        with pytest.raises(ConfigurationError):
            create_durable_queue("custom:bad_format_no_colon")


class TestOutboxEventBusAndRunQueue:
    async def test_adversarial_outbox_crash_gap_recovery(self) -> None:
        store = SqliteStateStore(":memory:")
        await store.open()
        wal = InMemoryPageTableWAL()
        q = SqliteDurableQueueAdapter(store)
        try:
            sess = await store.create_session(SessionRecord(workspace_root="/repo", workspace_id="ws"))
            outbox = OutboxRelay(wal=wal, store=store, queue=q)

            # Simulate crash AFTER WAL + SQLite outbox write, BEFORE queue publish
            ev = _env(session_id=sess.session_id)
            res = await outbox.append_durable(ev, publish_immediately=False)
            assert res.lsn == 1
            assert len(await store.list_unpublished_events()) == 1

            # Startup outbox relay catches up and delivers cleanly
            relayed = await outbox.relay_pending()
            assert relayed == 1
            assert len(await store.list_unpublished_events()) == 0
            # Re-running relay is a safe no-op
            assert await outbox.relay_pending() == 0

            topic = outbox.topic_for_session(sess.session_id)
            msgs = await q.consume(topic, "scheduler", "c1", block_ms=10)
            assert len(msgs) == 1
            assert msgs[0].envelope.event_id == ev.event_id
            await q.ack(topic, "scheduler", msgs[0].delivery_id)
        finally:
            wal.close()
            await store.close()

    async def test_adversarial_event_bus_slow_subscriber_never_blocks(self) -> None:
        bus = EventBus(default_maxsize=8)
        slow_sub = bus.subscribe(maxsize=4)
        fast_sub = bus.subscribe(maxsize=500)

        for i in range(200):
            bus.publish(
                TelemetryEvent(
                    event_type=TelemetryEventType.STREAM_TEXT_DELTA,
                    session_id="s1",
                    agent_id="root",
                    payload={"chunk": i},
                )
            )

        assert slow_sub.queue.qsize() == 4
        assert slow_sub.dropped_count == 196
        # Oldest dropped, freshest 4 chunks preserved for UI responsiveness
        remaining = [slow_sub.queue.get_nowait().payload["chunk"] for _ in range(4)]
        assert remaining == [196, 197, 198, 199]
        assert fast_sub.queue.qsize() == 200
        assert fast_sub.dropped_count == 0
        slow_sub.close()
        fast_sub.close()

    async def test_adversarial_run_queue_priority_upgrade_in_flight_requeue_and_rehydrate(
        self,
    ) -> None:
        rq = AgentRunQueue()

        # Enqueue async subagent, root, sync subagent; then upgrade subagent to HITL resume priority!
        await rq.enqueue(agent_id="ag_async", session_id="s1", priority=PRIORITY_ASYNC_SUBAGENT)
        await rq.enqueue(agent_id="ag_root", session_id="s1", priority=PRIORITY_ROOT)
        await rq.enqueue(agent_id="ag_sync", session_id="s1", priority=PRIORITY_SYNC_SUBAGENT)
        # Duplicate enqueue at same priority coalesces
        assert await rq.enqueue(agent_id="ag_root", session_id="s1", priority=PRIORITY_ROOT) is False
        # Upgrade ag_async to PRIORITY_HITL_RESUME -> MUST jump ahead of root!
        await rq.enqueue(agent_id="ag_async", session_id="s1", priority=PRIORITY_HITL_RESUME, reason="hitl_resume")

        t1 = await rq.dequeue(timeout_s=0.1)
        assert t1 is not None and t1.agent_id == "ag_async"
        assert rq.in_flight_count == 1

        # While ag_async is in-flight, another wake-up arrives -> buffered cleanly until mark_done!
        await rq.enqueue(agent_id="ag_async", session_id="s1", priority=PRIORITY_HITL_RESUME, expected_version=9)
        t2 = await rq.dequeue(timeout_s=0.1)
        assert t2 is not None and t2.agent_id == "ag_root"
        await rq.mark_done("ag_async")
        t3 = await rq.dequeue(timeout_s=0.1)
        assert t3 is not None and t3.agent_id == "ag_async" and t3.expected_version == 9
        t4 = await rq.dequeue(timeout_s=0.1)
        assert t4 is not None and t4.agent_id == "ag_sync"
        await rq.mark_done("ag_root")
        await rq.mark_done("ag_async")
        await rq.mark_done("ag_sync")

        # Rehydration from SQLite READY agents after restart
        store = SqliteStateStore(":memory:")
        await store.open()
        try:
            sess = await store.create_session(SessionRecord(workspace_root="/r", workspace_id="w"))
            await store.create_agent(
                AgentRecord(
                    agent_id="ag_ready_1",
                    session_id=sess.session_id,
                    model_ref="mock:m",
                    working_directory="/r",
                    state=AgentState.READY,
                )
            )
            await store.create_agent(
                AgentRecord(
                    agent_id="ag_waiting",
                    session_id=sess.session_id,
                    model_ref="mock:m",
                    working_directory="/r",
                    state=AgentState.WAITING_FOR_INPUT,
                )
            )
            rehydrated = await rq.rehydrate_from_store(store, session_id=sess.session_id)
            assert rehydrated == 1
            t_reh = await rq.dequeue(timeout_s=0.1)
            assert t_reh is not None and t_reh.agent_id == "ag_ready_1"
        finally:
            await store.close()
