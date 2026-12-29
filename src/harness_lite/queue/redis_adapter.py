"""Redis Streams durable queue adapter (XADD / XGROUP / XREADGROUP / XACK / XAUTOCLAIM)."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any

from harness_lite.domain.errors import ConfigurationError
from harness_lite.domain.events import EventEnvelope
from harness_lite.queue.base import QueueMessage


class RedisStreamsQueueAdapter:
    """DurableQueueAdapter backed by Redis Streams with consumer groups and DLQ stream."""

    def __init__(
        self,
        redis_url: str = "redis://localhost:6379/0",
        *,
        max_attempts: int = 5,
        dlq_suffix: str = ":dlq",
        dedup_ttl_s: int = 86_400,
        client: Any | None = None,
    ) -> None:
        self._redis_url = redis_url
        self._max_attempts = max_attempts
        self._dlq_suffix = dlq_suffix
        self._dedup_ttl_s = dedup_ttl_s
        self._client: Any | None = client
        self._owns_client = client is None
        self._ensured_groups: set[tuple[str, str]] = set()
        self._attempts: dict[tuple[str, str, str], int] = {}

    async def start(self) -> None:
        if self._client is not None:
            return
        try:
            import redis.asyncio as aioredis  # type: ignore[import-not-found]
        except ImportError as exc:
            raise ConfigurationError(
                "RedisStreamsQueueAdapter requires the optional 'redis' package. "
                "Install it with: pip install 'harness-lite[redis]'"
            ) from exc
        self._client = aioredis.from_url(self._redis_url, decode_responses=True)

    async def close(self) -> None:
        if self._client is not None and self._owns_client:
            close_fn = getattr(self._client, "aclose", None) or getattr(self._client, "close")
            res = close_fn()
            if asyncio.iscoroutine(res):
                await res
            self._client = None

    def _require_client(self) -> Any:
        if self._client is None:
            raise RuntimeError("RedisStreamsQueueAdapter is not started; call await start() first")
        return self._client

    async def _ensure_group(self, topic: str, group: str) -> None:
        key = (topic, group)
        if key in self._ensured_groups:
            return
        client = self._require_client()
        try:
            await client.xgroup_create(topic, group, id="0", mkstream=True)
        except Exception as exc:
            if "BUSYGROUP" not in str(exc):
                raise
        self._ensured_groups.add(key)

    async def publish(
        self,
        topic: str,
        envelope: EventEnvelope,
        *,
        dedup_key: str | None = None,
    ) -> str:
        client = self._require_client()
        dkey = dedup_key or envelope.event_id
        dedup_redis_key = f"{topic}:dedup:{dkey}"
        # Acquire short-lived IN_FLIGHT guard so a crash before XADD never drops the event permanently
        acquired = await client.set(dedup_redis_key, "__IN_FLIGHT__", nx=True, ex=30)
        if not acquired:
            existing_val = await client.get(dedup_redis_key)
            existing_str = existing_val.decode() if isinstance(existing_val, bytes) else str(existing_val or "")
            if existing_str and existing_str != "__IN_FLIGHT__":
                return existing_str
            # Previous writer crashed mid-flight or lock just expired; safe to re-check/raise
            raise RuntimeError(f"Concurrent or incomplete publish in progress for dedup_key={dkey!r}")

        try:
            stream_id = await client.xadd(
                topic,
                {
                    "event_id": envelope.event_id,
                    "envelope": envelope.model_dump_json(),
                    "enqueued_at": datetime.now(timezone.utc).isoformat(),
                },
            )
        except BaseException:
            # Release dedup lock immediately so retry can succeed cleanly
            await client.delete(dedup_redis_key)
            raise

        stream_id_str = stream_id.decode() if isinstance(stream_id, bytes) else str(stream_id)
        await client.set(dedup_redis_key, stream_id_str, ex=self._dedup_ttl_s)
        return stream_id_str

    async def consume(
        self,
        topic: str,
        group: str,
        consumer: str,
        *,
        batch_size: int = 16,
        block_ms: int = 1000,
    ) -> list[QueueMessage]:
        await self._ensure_group(topic, group)
        client = self._require_client()
        raw = await client.xreadgroup(
            group,
            consumer,
            streams={topic: ">"},
            count=batch_size,
            block=block_ms if block_ms > 0 else None,
        )
        return self._parse_stream_entries(topic, group, raw)

    async def ack(self, topic: str, group: str, delivery_id: str) -> None:
        client = self._require_client()
        await client.xack(topic, group, delivery_id)
        self._attempts.pop((topic, group, delivery_id), None)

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
        client = self._require_client()
        key = (topic, group, delivery_id)
        attempt = self._attempts.get(key, 1)

        # Fetch original message payload for DLQ or re-enqueue
        entries = await client.xrange(topic, min=delivery_id, max=delivery_id, count=1)
        if not entries:
            return
        _, fields = entries[0]
        decoded = self._decode_fields(fields)

        if not requeue or attempt >= self._max_attempts:
            await client.xadd(
                f"{topic}{self._dlq_suffix}",
                {
                    **decoded,
                    "original_delivery_id": delivery_id,
                    "group": group,
                    "attempts": str(attempt),
                    "error": error or "max_attempts_exceeded",
                },
            )
            await client.xack(topic, group, delivery_id)
            self._attempts.pop(key, None)
            return

        if delay_ms > 0:
            await asyncio.sleep(delay_ms / 1000.0)
        new_id = await client.xadd(
            topic,
            {
                **decoded,
                "attempt": str(attempt + 1),
                "last_error": error or "",
            },
        )
        new_id_str = new_id.decode() if isinstance(new_id, bytes) else str(new_id)
        self._attempts[(topic, group, new_id_str)] = attempt + 1
        await client.xack(topic, group, delivery_id)
        self._attempts.pop(key, None)

    async def reclaim_stale(
        self,
        topic: str,
        group: str,
        consumer: str,
        *,
        min_idle_ms: int = 30_000,
        count: int = 32,
    ) -> list[QueueMessage]:
        await self._ensure_group(topic, group)
        client = self._require_client()
        res = await client.xautoclaim(
            topic, group, consumer, min_idle_time=min_idle_ms, start_id="0-0", count=count
        )
        # redis-py xautoclaim returns (next_start_id, [(msg_id, fields), ...], deleted_ids)
        claimed_entries = res[1] if len(res) >= 2 else []
        messages: list[QueueMessage] = []
        for msg_id, fields in claimed_entries:
            did = msg_id.decode() if isinstance(msg_id, bytes) else str(msg_id)
            decoded = self._decode_fields(fields)
            key = (topic, group, did)
            attempt = self._attempts.get(key, int(decoded.get("attempt", "1"))) + 1
            self._attempts[key] = attempt
            if attempt > self._max_attempts:
                await self.nack(
                    topic,
                    group,
                    did,
                    requeue=False,
                    error="stale_lease_max_attempts_exceeded",
                )
                continue
            messages.append(
                QueueMessage(
                    delivery_id=did,
                    topic=topic,
                    envelope=EventEnvelope.model_validate_json(decoded["envelope"]),
                    attempt=attempt,
                    enqueued_at=datetime.fromisoformat(decoded["enqueued_at"]),
                )
            )
        return messages

    async def dlq_count(self, topic: str, group: str) -> int:
        client = self._require_client()
        return int(await client.xlen(f"{topic}{self._dlq_suffix}"))

    def _parse_stream_entries(
        self, topic: str, group: str, raw: Any
    ) -> list[QueueMessage]:
        if not raw:
            return []
        messages: list[QueueMessage] = []
        for _stream_name, entries in raw:
            for msg_id, fields in entries:
                did = msg_id.decode() if isinstance(msg_id, bytes) else str(msg_id)
                decoded = self._decode_fields(fields)
                attempt = int(decoded.get("attempt", "1"))
                self._attempts[(topic, group, did)] = attempt
                messages.append(
                    QueueMessage(
                        delivery_id=did,
                        topic=topic,
                        envelope=EventEnvelope.model_validate_json(decoded["envelope"]),
                        attempt=attempt,
                        enqueued_at=datetime.fromisoformat(decoded["enqueued_at"]),
                    )
                )
        return messages

    @staticmethod
    def _decode_fields(fields: dict[Any, Any]) -> dict[str, str]:
        out: dict[str, str] = {}
        for k, v in fields.items():
            ks = k.decode() if isinstance(k, bytes) else str(k)
            vs = v.decode() if isinstance(v, bytes) else str(v)
            out[ks] = vs
        return out
