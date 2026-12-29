"""Durable domain events and ephemeral UI telemetry events."""

from __future__ import annotations

import os
import time
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


def new_id(prefix: str = "") -> str:
    """Generate a lexicographically time-sortable UUIDv7-style identifier."""
    ts_ms = int(time.time() * 1000) & ((1 << 48) - 1)
    rand_bytes = os.urandom(10)
    rand_a = int.from_bytes(rand_bytes[:2], "big") & 0x0FFF
    rand_b = int.from_bytes(rand_bytes[2:], "big") & ((1 << 62) - 1)
    # RFC 9562 UUIDv7 bit layout
    val = (ts_ms << 80) | (0x7 << 76) | (rand_a << 64) | (0x2 << 62) | rand_b
    hex_str = f"{val:032x}"
    uuid_str = f"{hex_str[0:8]}-{hex_str[8:12]}-{hex_str[12:16]}-{hex_str[16:20]}-{hex_str[20:32]}"
    return f"{prefix}_{uuid_str}" if prefix else uuid_str


class EventType(str, Enum):
    # 16 Core Domain Events
    TASK_CREATED = "TASK_CREATED"
    AGENT_SPAWNED = "AGENT_SPAWNED"
    AGENT_STARTED = "AGENT_STARTED"
    AGENT_FAILED = "AGENT_FAILED"
    AGENT_COMPLETED = "AGENT_COMPLETED"
    AGENT_PAUSED = "AGENT_PAUSED"
    AGENT_RESUMED = "AGENT_RESUMED"
    CONTEXT_COMPACTED = "CONTEXT_COMPACTED"
    MEMORY_UPDATED = "MEMORY_UPDATED"
    USER_INPUT_REQUIRED = "USER_INPUT_REQUIRED"
    USER_INPUT_RECEIVED = "USER_INPUT_RECEIVED"
    MODEL_RESPONSE = "MODEL_RESPONSE"
    TOOL_REQUESTED = "TOOL_REQUESTED"
    TOOL_APPROVED = "TOOL_APPROVED"
    TOOL_DENIED = "TOOL_DENIED"
    TOOL_COMPLETED = "TOOL_COMPLETED"

    # Supporting Lifecycle & Worktree Events
    AGENT_BLOCKED = "AGENT_BLOCKED"
    AGENT_CANCELLED = "AGENT_CANCELLED"
    CHECKPOINT_SAVED = "CHECKPOINT_SAVED"
    WORKTREE_MERGED = "WORKTREE_MERGED"
    WORKTREE_DISCARDED = "WORKTREE_DISCARDED"


LANDMARK_EVENT_TYPES: frozenset[EventType] = frozenset(
    {
        EventType.TASK_CREATED,
        EventType.AGENT_SPAWNED,
        EventType.AGENT_FAILED,
        EventType.AGENT_COMPLETED,
        EventType.AGENT_PAUSED,
        EventType.AGENT_RESUMED,
        EventType.CONTEXT_COMPACTED,
        EventType.USER_INPUT_REQUIRED,
        EventType.USER_INPUT_RECEIVED,
        EventType.MODEL_RESPONSE,
        EventType.TOOL_REQUESTED,
        EventType.TOOL_APPROVED,
        EventType.TOOL_DENIED,
        EventType.TOOL_COMPLETED,
        EventType.AGENT_BLOCKED,
        EventType.AGENT_CANCELLED,
        EventType.CHECKPOINT_SAVED,
        EventType.WORKTREE_MERGED,
        EventType.WORKTREE_DISCARDED,
    }
)


class EventEnvelope(BaseModel):
    """Canonical durable domain event persisted in WAL and delivered via DurableQueue."""

    event_id: str = Field(default_factory=lambda: new_id("evt"))
    event_type: EventType
    schema_version: int = 1
    session_id: str
    agent_id: str
    request_id: str
    execution_id: str | None = None
    checkpoint_id: str | None = None
    wal_lsn: int | None = None
    causation_id: str | None = None
    correlation_id: str
    is_landmark: bool = False
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    payload: dict[str, Any] = Field(default_factory=dict)

    def model_post_init(self, __context: Any) -> None:
        if self.event_type in LANDMARK_EVENT_TYPES:
            object.__setattr__(self, "is_landmark", True)


class TelemetryEventType(str, Enum):
    STREAM_TEXT_DELTA = "STREAM_TEXT_DELTA"
    STREAM_REASONING_DELTA = "STREAM_REASONING_DELTA"
    STREAM_TOOL_ARGS_DELTA = "STREAM_TOOL_ARGS_DELTA"
    SPINNER_STATE_CHANGED = "SPINNER_STATE_CHANGED"
    SUBAGENT_METRICS_TICK = "SUBAGENT_METRICS_TICK"
    COMPACTION_BACKGROUND_STARTED = "COMPACTION_BACKGROUND_STARTED"
    COMPACTION_BACKGROUND_READY = "COMPACTION_BACKGROUND_READY"
    DOMAIN_EVENT_NOTIFICATION = "DOMAIN_EVENT_NOTIFICATION"
    WARNING = "WARNING"
    INFO = "INFO"


class TelemetryEvent(BaseModel):
    """Ephemeral UI telemetry event delivered over memory-only EventBus (never written to WAL)."""

    event_type: TelemetryEventType
    session_id: str
    agent_id: str
    agent_label: str = "root"
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    payload: dict[str, Any] = Field(default_factory=dict)
