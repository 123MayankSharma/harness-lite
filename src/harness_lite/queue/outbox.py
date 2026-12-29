"""Transactional WAL-first Outbox Relay bridging PageTableWAL -> SQLite -> DurableQueue."""

from __future__ import annotations

from harness_lite.domain.events import EventEnvelope
from harness_lite.queue.base import DurableQueueAdapter
from harness_lite.storage.sqlite_store import SqliteStateStore
from harness_lite.storage.wal import AppendResult, PageTableWAL


class OutboxRelay:
    """Guarantees zero lost events across the WAL <-> DurableQueue dual-write boundary.

    Write path:
    1. Append synchronously to PageTableWAL (source of truth; fsync if landmark).
    2. Index in SQLite `events` table with `published_to_queue = 0`.
    3. Publish to `DurableQueueAdapter(dedup_key=event_id)` and flip `published_to_queue = 1`.
    On crash before step 3, calling `relay_pending()` on startup recovers all unpublished events.
    """

    def __init__(
        self,
        *,
        wal: PageTableWAL,
        store: SqliteStateStore,
        queue: DurableQueueAdapter,
        topic_prefix: str = "harness.events",
    ) -> None:
        self._wal = wal
        self._store = store
        self._queue = queue
        self._topic_prefix = topic_prefix

    def topic_for_session(self, session_id: str) -> str:
        return f"{self._topic_prefix}.{session_id}"

    async def append_durable(
        self,
        envelope: EventEnvelope,
        *,
        publish_immediately: bool = True,
    ) -> AppendResult:
        """Append to WAL, persist outbox row in SQLite, and optionally relay immediately."""
        res = self._wal.append(envelope)
        await self._store.record_event(
            res.envelope,
            wal_page_id=res.page_id,
            wal_byte_offset=res.byte_offset,
            published_to_queue=False,
        )
        if publish_immediately:
            await self._publish_one(res.envelope)
        return res

    async def _publish_one(self, envelope: EventEnvelope) -> None:
        topic = self.topic_for_session(envelope.session_id)
        await self._queue.publish(topic, envelope, dedup_key=envelope.event_id)
        await self._store.mark_event_published(envelope.event_id)

    async def relay_pending(self, *, batch_size: int = 100, session_id: str | None = None) -> int:
        """Relay unpublished rows, optionally limited to one session."""
        relayed = 0
        while True:
            pending = await self._store.list_unpublished_events(limit=batch_size, session_id=session_id)
            if not pending:
                break
            for env in pending:
                await self._publish_one(env)
                relayed += 1
            if len(pending) < batch_size:
                break
        return relayed
