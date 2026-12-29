"""Ephemeral per-subscriber bounded EventBus (non-blocking UI & telemetry fan-out)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

from harness_lite.domain.events import TelemetryEvent


@dataclass
class EventSubscription:
    subscription_id: str
    queue: asyncio.Queue[TelemetryEvent]
    dropped_count: int = 0
    _bus: EventBus = field(repr=False, default=None)  # type: ignore[assignment]

    def close(self) -> None:
        if self._bus is not None:
            self._bus.unsubscribe(self.subscription_id)


class EventBus:
    """In-memory pub/sub isolating slow subscribers so streaming & engine never block."""

    def __init__(self, *, default_maxsize: int = 512) -> None:
        self._default_maxsize = default_maxsize
        self._subs: dict[str, EventSubscription] = {}
        self._seq = 0

    def subscribe(self, *, maxsize: int | None = None) -> EventSubscription:
        self._seq += 1
        sub_id = f"sub_{self._seq}"
        sub = EventSubscription(
            subscription_id=sub_id,
            queue=asyncio.Queue(maxsize=maxsize or self._default_maxsize),
            _bus=self,
        )
        self._subs[sub_id] = sub
        return sub

    def unsubscribe(self, subscription_id: str) -> None:
        self._subs.pop(subscription_id, None)

    def publish(self, event: TelemetryEvent) -> None:
        """Non-blocking fan-out: drops oldest item on full subscriber queues."""
        for sub in list(self._subs.values()):
            try:
                sub.queue.put_nowait(event)
            except asyncio.QueueFull:
                try:
                    sub.queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
                sub.dropped_count += 1
                try:
                    sub.queue.put_nowait(event)
                except asyncio.QueueFull:
                    sub.dropped_count += 1

    @property
    def subscriber_count(self) -> int:
        return len(self._subs)
