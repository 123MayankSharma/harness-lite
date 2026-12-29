"""In-memory DurableQueueAdapter for `--in-memory` ephemeral sessions and tests."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from harness_lite.domain.events import EventEnvelope
from harness_lite.queue.base import QueueMessage


@dataclass
class _MemRecord:
    delivery_id: str
    topic: str
    group: str
    dedup_key: str
    envelope: EventEnvelope
    status: str = "PENDING"  # PENDING | CLAIMED | ACKED | DEAD_LETTER
    claimed_by: str | None = None
    lease_until: datetime | None = None
    available_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    attempt: int = 0
    last_error: str | None = None
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class InMemoryQueueAdapter:
    """In-memory queue adapter with full lease, dedup, backoff, reclaim, and DLQ parity."""

    def __init__(
        self,
        *,
        consumer_groups: list[str] | None = None,
        lease_ms: int = 30_000,
        max_attempts: int = 5,
    ) -> None:
        self._groups = consumer_groups or ["scheduler"]
        self._lease_ms = lease_ms
        self._max_attempts = max_attempts
        self._seq = 0
        self._lock = asyncio.Lock()
        self._records: dict[str, _MemRecord] = {}
        self._dedup: dict[tuple[str, str, str], str] = {}
        self._wake_events: dict[tuple[str, str], asyncio.Event] = {}

    async def start(self) -> None:
        return None

    async def close(self) -> None:
        for ev in self._wake_events.values():
            ev.set()

    def _wake_event(self, topic: str, group: str) -> asyncio.Event:
        key = (topic, group)
        ev = self._wake_events.get(key)
        if ev is None:
            ev = asyncio.Event()
            self._wake_events[key] = ev
        return ev

    async def publish(
        self,
        topic: str,
        envelope: EventEnvelope,
        *,
        dedup_key: str | None = None,
    ) -> str:
        dkey = dedup_key or envelope.event_id
        first_id = ""
        async with self._lock:
            for group in self._groups:
                key = (topic, group, dkey)
                if key in self._dedup:
                    did = self._dedup[key]
                else:
                    self._seq += 1
                    did = str(self._seq)
                    self._dedup[key] = did
                    self._records[did] = _MemRecord(
                        delivery_id=did,
                        topic=topic,
                        group=group,
                        dedup_key=dkey,
                        envelope=envelope,
                    )
                if not first_id:
                    first_id = did
        for group in self._groups:
            self._wake_event(topic, group).set()
        return first_id

    async def _claim_batch(
        self, topic: str, group: str, consumer: str, batch_size: int
    ) -> list[QueueMessage]:
        now = datetime.now(timezone.utc)
        lease = now + timedelta(milliseconds=self._lease_ms)
        claimed: list[QueueMessage] = []
        async with self._lock:
            for rec in self._records.values():
                if len(claimed) >= batch_size:
                    break
                if (
                    rec.topic == topic
                    and rec.group == group
                    and rec.status == "PENDING"
                    and rec.available_at <= now
                ):
                    rec.status = "CLAIMED"
                    rec.claimed_by = consumer
                    rec.lease_until = lease
                    rec.attempt += 1
                    claimed.append(
                        QueueMessage(
                            delivery_id=rec.delivery_id,
                            topic=topic,
                            envelope=rec.envelope,
                            attempt=rec.attempt,
                            enqueued_at=rec.created_at,
                        )
                    )
        return claimed

    async def consume(
        self,
        topic: str,
        group: str,
        consumer: str,
        *,
        batch_size: int = 16,
        block_ms: int = 1000,
    ) -> list[QueueMessage]:
        batch = await self._claim_batch(topic, group, consumer, batch_size)
        if batch or block_ms <= 0:
            return batch
        ev = self._wake_event(topic, group)
        ev.clear()
        batch = await self._claim_batch(topic, group, consumer, batch_size)
        if batch:
            return batch
        wait_s = block_ms / 1000.0
        now = datetime.now(timezone.utc)
        next_delays = [
            (r.available_at - now).total_seconds()
            for r in self._records.values()
            if r.topic == topic and r.group == group and r.status == "PENDING"
        ]
        if next_delays:
            wait_s = max(0.001, min(wait_s, min(next_delays)))
        try:
            await asyncio.wait_for(ev.wait(), timeout=wait_s)
        except asyncio.TimeoutError:
            pass
        return await self._claim_batch(topic, group, consumer, batch_size)

    async def ack(self, topic: str, group: str, delivery_id: str) -> None:
        async with self._lock:
            rec = self._records.get(delivery_id)
            if rec and rec.topic == topic and rec.group == group:
                rec.status = "ACKED"
                rec.claimed_by = None
                rec.lease_until = None

    async def nack(
        self,
        topic: str,
        group: str,
        delivery_id: str,
        *,
        requeue: bool = True,
        delay_ms: int = 0,
        error: str | None = None,
    ) -> None:
        async with self._lock:
            rec = self._records.get(delivery_id)
            if rec is None or rec.topic != topic or rec.group != group or rec.status in ("ACKED", "DEAD_LETTER"):
                return
            rec.claimed_by = None
            rec.lease_until = None
            rec.last_error = error
            if not requeue or rec.attempt >= self._max_attempts:
                rec.status = "DEAD_LETTER"
            else:
                rec.status = "PENDING"
                rec.available_at = datetime.now(timezone.utc) + timedelta(
                    milliseconds=max(0, delay_ms)
                )
        if requeue and delay_ms == 0:
            self._wake_event(topic, group).set()

    async def reclaim_stale(
        self,
        topic: str,
        group: str,
        consumer: str,
        *,
        min_idle_ms: int = 30_000,
        count: int = 32,
    ) -> list[QueueMessage]:
        now = datetime.now(timezone.utc)
        new_lease = now + timedelta(milliseconds=max(self._lease_ms, min_idle_ms))
        reclaimed: list[QueueMessage] = []
        async with self._lock:
            for rec in self._records.values():
                if len(reclaimed) >= count:
                    break
                if (
                    rec.topic == topic
                    and rec.group == group
                    and rec.status == "CLAIMED"
                    and rec.lease_until is not None
                    and rec.lease_until <= now
                ):
                    if rec.attempt >= self._max_attempts:
                        rec.status = "DEAD_LETTER"
                        rec.claimed_by = None
                        rec.lease_until = None
                        rec.last_error = "stale_lease_max_attempts_exceeded"
                        continue
                    rec.claimed_by = consumer
                    rec.lease_until = new_lease
                    rec.attempt += 1
                    reclaimed.append(
                        QueueMessage(
                            delivery_id=rec.delivery_id,
                            topic=topic,
                            envelope=rec.envelope,
                            attempt=rec.attempt,
                            enqueued_at=rec.created_at,
                        )
                    )
        return reclaimed

    async def dlq_count(self, topic: str, group: str) -> int:
        async with self._lock:
            return sum(
                1
                for r in self._records.values()
                if r.topic == topic and r.group == group and r.status == "DEAD_LETTER"
            )
