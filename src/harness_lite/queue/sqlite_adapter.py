"""Zero-dependency SQLite durable queue adapter (default CLI durable transport)."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

from harness_lite.domain.events import EventEnvelope
from harness_lite.queue.base import QueueMessage
from harness_lite.storage.sqlite_store import SqliteStateStore


class SqliteDurableQueueAdapter:
    """Transactional durable queue backed by SQLite `durable_queue_messages` table."""

    def __init__(
        self,
        store: SqliteStateStore,
        *,
        consumer_groups: list[str] | None = None,
        lease_ms: int = 30_000,
        max_attempts: int = 5,
    ) -> None:
        self._store = store
        self._groups = consumer_groups or ["scheduler"]
        self._lease_ms = lease_ms
        self._max_attempts = max_attempts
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
        now_iso = datetime.now(timezone.utc).isoformat()
        dkey = dedup_key or envelope.event_id
        payload_json = envelope.model_dump_json()
        first_delivery_id = ""

        async with self._store.transaction() as conn:
            for group in self._groups:
                cur = await conn.execute(
                    """
                    SELECT delivery_id FROM durable_queue_messages
                    WHERE topic = ? AND consumer_group = ? AND dedup_key = ?
                    """,
                    (topic, group, dkey),
                )
                existing = await cur.fetchone()
                if existing is not None:
                    did = str(existing["delivery_id"])
                else:
                    ins = await conn.execute(
                        """
                        INSERT INTO durable_queue_messages (
                            topic, consumer_group, dedup_key, envelope_json,
                            status, claimed_by, lease_until, available_at,
                            attempt, last_error, created_at
                        ) VALUES (?, ?, ?, ?, 'PENDING', NULL, NULL, ?, 0, NULL, ?)
                        """,
                        (topic, group, dkey, payload_json, now_iso, now_iso),
                    )
                    did = str(ins.lastrowid)
                if not first_delivery_id:
                    first_delivery_id = did

        for group in self._groups:
            self._wake_event(topic, group).set()
        return first_delivery_id

    async def _claim_batch(
        self, topic: str, group: str, consumer: str, batch_size: int
    ) -> list[QueueMessage]:
        now = datetime.now(timezone.utc)
        now_iso = now.isoformat()
        lease_iso = (now + timedelta(milliseconds=self._lease_ms)).isoformat()
        claimed: list[QueueMessage] = []

        async with self._store.transaction() as conn:
            cur = await conn.execute(
                """
                SELECT delivery_id, envelope_json, attempt, created_at
                FROM durable_queue_messages
                WHERE topic = ? AND consumer_group = ?
                  AND status = 'PENDING' AND available_at <= ?
                ORDER BY delivery_id ASC
                LIMIT ?
                """,
                (topic, group, now_iso, batch_size),
            )
            rows = await cur.fetchall()
            for r in rows:
                did = r["delivery_id"]
                new_attempt = int(r["attempt"]) + 1
                await conn.execute(
                    """
                    UPDATE durable_queue_messages
                    SET status = 'CLAIMED', claimed_by = ?, lease_until = ?, attempt = ?
                    WHERE delivery_id = ? AND status = 'PENDING'
                    """,
                    (consumer, lease_iso, new_attempt, did),
                )
                claimed.append(
                    QueueMessage(
                        delivery_id=str(did),
                        topic=topic,
                        envelope=EventEnvelope.model_validate_json(r["envelope_json"]),
                        attempt=new_attempt,
                        enqueued_at=datetime.fromisoformat(r["created_at"]),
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
        # Re-check after clear to avoid missed wake-up race
        batch = await self._claim_batch(topic, group, consumer, batch_size)
        if batch:
            return batch

        # Cap wait to next scheduled delayed retry so delayed messages are never starved
        wait_s = block_ms / 1000.0
        cur = await self._store.conn.execute(
            """
            SELECT MIN(available_at) AS next_avail
            FROM durable_queue_messages
            WHERE topic = ? AND consumer_group = ? AND status = 'PENDING'
            """,
            (topic, group),
        )
        row = await cur.fetchone()
        if row and row["next_avail"]:
            next_dt = datetime.fromisoformat(row["next_avail"])
            delta = (next_dt - datetime.now(timezone.utc)).total_seconds()
            wait_s = max(0.001, min(wait_s, delta))

        try:
            await asyncio.wait_for(ev.wait(), timeout=wait_s)
        except asyncio.TimeoutError:
            pass
        return await self._claim_batch(topic, group, consumer, batch_size)

    async def ack(self, topic: str, group: str, delivery_id: str) -> None:
        async with self._store.transaction() as conn:
            await conn.execute(
                """
                UPDATE durable_queue_messages
                SET status = 'ACKED', claimed_by = NULL, lease_until = NULL
                WHERE delivery_id = ? AND topic = ? AND consumer_group = ?
                  AND status IN ('CLAIMED', 'PENDING')
                """,
                (int(delivery_id), topic, group),
            )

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
        now = datetime.now(timezone.utc)
        avail_iso = (now + timedelta(milliseconds=max(0, delay_ms))).isoformat()
        async with self._store.transaction() as conn:
            cur = await conn.execute(
                """
                SELECT attempt, status FROM durable_queue_messages
                WHERE delivery_id = ? AND topic = ? AND consumer_group = ?
                """,
                (int(delivery_id), topic, group),
            )
            row = await cur.fetchone()
            if row is None or row["status"] in ("ACKED", "DEAD_LETTER"):
                return
            attempt = int(row["attempt"])
            if not requeue or attempt >= self._max_attempts:
                await conn.execute(
                    """
                    UPDATE durable_queue_messages
                    SET status = 'DEAD_LETTER', claimed_by = NULL, lease_until = NULL,
                        last_error = ?
                    WHERE delivery_id = ?
                    """,
                    (error or "max_attempts_exceeded", int(delivery_id)),
                )
            else:
                await conn.execute(
                    """
                    UPDATE durable_queue_messages
                    SET status = 'PENDING', claimed_by = NULL, lease_until = NULL,
                        available_at = ?, last_error = ?
                    WHERE delivery_id = ?
                    """,
                    (avail_iso, error, int(delivery_id)),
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
        now_iso = now.isoformat()
        lease_iso = (now + timedelta(milliseconds=max(self._lease_ms, min_idle_ms))).isoformat()
        reclaimed: list[QueueMessage] = []

        async with self._store.transaction() as conn:
            cur = await conn.execute(
                """
                SELECT delivery_id, envelope_json, attempt, created_at
                FROM durable_queue_messages
                WHERE topic = ? AND consumer_group = ?
                  AND status = 'CLAIMED' AND lease_until <= ?
                ORDER BY delivery_id ASC
                LIMIT ?
                """,
                (topic, group, now_iso, count),
            )
            rows = await cur.fetchall()
            for r in rows:
                did = r["delivery_id"]
                attempt = int(r["attempt"])
                if attempt >= self._max_attempts:
                    await conn.execute(
                        """
                        UPDATE durable_queue_messages
                        SET status = 'DEAD_LETTER', claimed_by = NULL, lease_until = NULL,
                            last_error = 'stale_lease_max_attempts_exceeded'
                        WHERE delivery_id = ?
                        """,
                        (did,),
                    )
                    continue
                new_attempt = attempt + 1
                await conn.execute(
                    """
                    UPDATE durable_queue_messages
                    SET claimed_by = ?, lease_until = ?, attempt = ?
                    WHERE delivery_id = ? AND status = 'CLAIMED'
                    """,
                    (consumer, lease_iso, new_attempt, did),
                )
                reclaimed.append(
                    QueueMessage(
                        delivery_id=str(did),
                        topic=topic,
                        envelope=EventEnvelope.model_validate_json(r["envelope_json"]),
                        attempt=new_attempt,
                        enqueued_at=datetime.fromisoformat(r["created_at"]),
                    )
                )
        return reclaimed

    async def dlq_count(self, topic: str, group: str) -> int:
        cur = await self._store.conn.execute(
            """
            SELECT COUNT(*) AS c FROM durable_queue_messages
            WHERE topic = ? AND consumer_group = ? AND status = 'DEAD_LETTER'
            """,
            (topic, group),
        )
        row = await cur.fetchone()
        return int(row["c"]) if row else 0
