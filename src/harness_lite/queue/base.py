"""Pluggable DurableQueueAdapter protocol and dynamic adapter factory."""

from __future__ import annotations

import importlib
from datetime import datetime, timezone
from typing import Any, Protocol, runtime_checkable

from pydantic import BaseModel, Field

from harness_lite.domain.errors import ConfigurationError
from harness_lite.domain.events import EventEnvelope


class QueueMessage(BaseModel):
    delivery_id: str
    topic: str
    envelope: EventEnvelope
    attempt: int = 1
    enqueued_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


@runtime_checkable
class DurableQueueAdapter(Protocol):
    async def start(self) -> None: ...
    async def close(self) -> None: ...

    async def publish(
        self,
        topic: str,
        envelope: EventEnvelope,
        *,
        dedup_key: str | None = None,
    ) -> str:
        """Persist event to durable queue and return broker delivery_id."""
        ...

    async def consume(
        self,
        topic: str,
        group: str,
        consumer: str,
        *,
        batch_size: int = 16,
        block_ms: int = 1000,
    ) -> list[QueueMessage]:
        """Fetch next batch of unacknowledged messages for consumer group."""
        ...

    async def ack(self, topic: str, group: str, delivery_id: str) -> None:
        """Mark message as durably processed."""
        ...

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
        """Reject message; optionally schedule retry with backoff or move to DLQ."""
        ...

    async def reclaim_stale(
        self,
        topic: str,
        group: str,
        consumer: str,
        *,
        min_idle_ms: int = 30_000,
        count: int = 32,
    ) -> list[QueueMessage]:
        """Reclaim orphaned messages from crashed consumers."""
        ...

    async def dlq_count(self, topic: str, group: str) -> int:
        """Return number of dead-lettered messages for observability."""
        ...


def create_durable_queue(backend: str, **kwargs: Any) -> DurableQueueAdapter:
    """Plug-and-play queue adapter factory.

    Supports:
    - 'sqlite' (requires store=SqliteStateStore)
    - 'redis'  (redis_url=... or client=...)
    - 'memory' (--in-memory / tests)
    - 'custom:package.module:ClassName'
    """
    normalized = backend.strip()
    if normalized == "sqlite":
        from harness_lite.queue.sqlite_adapter import SqliteDurableQueueAdapter

        return SqliteDurableQueueAdapter(**kwargs)
    if normalized == "redis":
        from harness_lite.queue.redis_adapter import RedisStreamsQueueAdapter

        return RedisStreamsQueueAdapter(**kwargs)
    if normalized == "memory":
        from harness_lite.queue.memory_adapter import InMemoryQueueAdapter

        return InMemoryQueueAdapter(**kwargs)
    if normalized.startswith("custom:"):
        target = normalized[len("custom:") :]
        if ":" not in target:
            raise ConfigurationError(
                f"Invalid custom queue spec {backend!r}; expected 'custom:module.path:ClassName'"
            )
        mod_path, cls_name = target.rsplit(":", 1)
        try:
            mod = importlib.import_module(mod_path)
            cls = getattr(mod, cls_name)
        except Exception as exc:
            raise ConfigurationError(
                f"Failed to load custom queue adapter {backend!r}: {exc}"
            ) from exc
        instance = cls(**kwargs)
        if not isinstance(instance, DurableQueueAdapter):
            raise ConfigurationError(
                f"Custom queue adapter {cls_name!r} does not satisfy DurableQueueAdapter protocol"
            )
        return instance

    raise ConfigurationError(
        f"Unsupported durable queue backend {backend!r}. "
        "Choose 'sqlite', 'redis', 'memory', or 'custom:module:Class'."
    )
