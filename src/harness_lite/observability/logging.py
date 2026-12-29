"""Structured JSONL diagnostics logger with async ContextVar correlation & automatic secret redaction.

Key production invariants:
1. Every log line automatically includes active correlation IDs (`session_id`, `agent_id`,
   `execution_id`, `request_id`, `checkpoint_id`, `step_index`) propagated across async tasks.
2. Never writes raw logs to stdout/stderr (preserves Textual single-owner TUI & clean headless JSON/NDJSON).
3. Writes to `~/.harness-lite/sessions/<session_id>/debug.jsonl` in persistent mode AND mirrors
   the last N records into an in-memory ring buffer (zero disk writes in `--in-memory` mode).
4. Automatically redacts API keys, bearer tokens, and secret fields before serialization.
"""

from __future__ import annotations

import contextvars
import json
import logging
import re
import traceback
from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

_LOG_CONTEXT: contextvars.ContextVar[dict[str, Any]] = contextvars.ContextVar(
    "harness_log_context", default={}
)

_SENSITIVE_KEY_PARTS: tuple[str, ...] = (
    "api_key",
    "apikey",
    "authorization",
    "x-api-key",
    "secret",
    "password",
    "passwd",
    "token",
    "credential",
)

_SECRET_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(Bearer\s+)[A-Za-z0-9._\-]{8,}", re.IGNORECASE),
    re.compile(r"\b(sk-(?:ant-|proj-)?)[A-Za-z0-9_\-]{12,}\b"),
    re.compile(r"\b(gh[pousr]_)[A-Za-z0-9]{16,}\b"),
)


def redact_secrets(value: Any, *, _key_hint: str = "") -> Any:
    """Recursively redact sensitive keys and credential-shaped strings."""
    low_key = _key_hint.lower()
    if low_key and any(part in low_key for part in _SENSITIVE_KEY_PARTS):
        # Preserve token count fields (e.g. input_tokens, output_tokens) which are numeric metrics!
        if not low_key.endswith("_tokens") and low_key != "tokens" and isinstance(value, str):
            return "[REDACTED]"

    if isinstance(value, dict):
        return {str(k): redact_secrets(v, _key_hint=str(k)) for k, v in value.items()}
    if isinstance(value, list):
        return [redact_secrets(v, _key_hint=_key_hint) for v in value]
    if isinstance(value, tuple):
        return [redact_secrets(v, _key_hint=_key_hint) for v in value]
    if isinstance(value, str):
        redacted = value
        for pat in _SECRET_PATTERNS:
            redacted = pat.sub(r"\1[REDACTED]", redacted)
        return redacted
    return value


@contextmanager
def bind_log_context(**fields: Any) -> Iterator[None]:
    """Bind correlation fields (`session_id`, `agent_id`, `execution_id`, ...) for this async task."""
    current = dict(_LOG_CONTEXT.get())
    for k, v in fields.items():
        if v is not None:
            current[k] = v
    token = _LOG_CONTEXT.set(current)
    try:
        yield
    finally:
        _LOG_CONTEXT.reset(token)


def current_log_context() -> dict[str, Any]:
    return dict(_LOG_CONTEXT.get())


def _record_to_dict(record: logging.LogRecord) -> dict[str, Any]:
    ctx = _LOG_CONTEXT.get()
    extra_fields = getattr(record, "harness_fields", None)
    event_name = getattr(record, "harness_event", None)
    payload: dict[str, Any] = {
        "ts": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
        "level": record.levelname,
        "logger": record.name,
        "event": event_name or "log",
        "message": record.getMessage(),
    }
    if ctx:
        payload["ctx"] = redact_secrets(ctx)
    if isinstance(extra_fields, dict) and extra_fields:
        payload["fields"] = redact_secrets(extra_fields)
    if record.exc_info and record.exc_info[0] is not None:
        tb = "".join(traceback.format_exception(*record.exc_info))
        payload["traceback"] = redact_secrets(tb)
    return payload


class RingBufferHandler(logging.Handler):
    """Bounded in-memory structured log buffer (always available, including `--in-memory`)."""

    def __init__(self, *, capacity: int = 500) -> None:
        super().__init__()
        self._buf: deque[dict[str, Any]] = deque(maxlen=capacity)

    def emit(self, record: logging.LogRecord) -> None:
        try:
            self._buf.append(_record_to_dict(record))
        except Exception:
            self.handleError(record)

    def snapshot(self, *, limit: int = 100) -> list[dict[str, Any]]:
        items = list(self._buf)
        return items[-limit:] if limit > 0 else items


class JsonlFileHandler(logging.Handler):
    """Append-only structured JSONL file handler with size-capped single rollover."""

    def __init__(self, path: Path, *, max_bytes: int = 10 * 1024 * 1024) -> None:
        super().__init__()
        self.path = path
        self._max_bytes = max_bytes
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = open(self.path, "a", encoding="utf-8")

    def emit(self, record: logging.LogRecord) -> None:
        try:
            if self.path.exists() and self.path.stat().st_size >= self._max_bytes:
                self._rollover()
            doc = _record_to_dict(record)
            self._fh.write(json.dumps(doc, default=str, ensure_ascii=False) + "\n")
            self._fh.flush()
        except Exception:
            self.handleError(record)

    def _rollover(self) -> None:
        try:
            self._fh.close()
            rotated = self.path.with_suffix(".jsonl.1")
            if rotated.exists():
                rotated.unlink()
            self.path.replace(rotated)
        finally:
            self._fh = open(self.path, "a", encoding="utf-8")

    def close(self) -> None:
        try:
            self._fh.close()
        finally:
            super().close()


@dataclass
class SessionLogHandle:
    logger: logging.Logger
    ring_handler: RingBufferHandler
    file_handler: JsonlFileHandler | None = None
    log_path: Path | None = None

    def close(self) -> None:
        self.logger.removeHandler(self.ring_handler)
        self.ring_handler.close()
        if self.file_handler is not None:
            self.logger.removeHandler(self.file_handler)
            self.file_handler.close()
            self.file_handler = None


def get_logger(name: str) -> logging.Logger:
    if not name.startswith("harness_lite"):
        name = f"harness_lite.{name}"
    return logging.getLogger(name)


def log_event(
    logger: logging.Logger,
    level: int,
    event: str,
    message: str,
    /,
    *,
    exc_info: Any = None,
    **fields: Any,
) -> None:
    """Emit a structured log record with explicit event name and typed key-value fields."""
    if not logger.isEnabledFor(level):
        return
    logger.log(
        level,
        message,
        exc_info=exc_info,
        extra={"harness_event": event, "harness_fields": fields},
    )


def configure_session_logging(
    *,
    session_id: str,
    log_dir: Path | None = None,
    level: str = "INFO",
    in_memory: bool = False,
) -> SessionLogHandle:
    """Attach structured ring-buffer + optional JSONL file handler to the `harness_lite` logger tree."""
    root_logger = logging.getLogger("harness_lite")
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    root_logger.setLevel(numeric_level)
    root_logger.propagate = False  # Never leak raw log lines onto Textual / headless stdout!

    ring = RingBufferHandler(capacity=500)
    ring.setLevel(numeric_level)
    root_logger.addHandler(ring)

    file_handler: JsonlFileHandler | None = None
    log_path: Path | None = None
    if not in_memory and log_dir is not None:
        log_path = log_dir / "debug.jsonl"
        file_handler = JsonlFileHandler(log_path)
        file_handler.setLevel(numeric_level)
        root_logger.addHandler(file_handler)

    log_event(
        root_logger,
        logging.INFO,
        "logging_initialized",
        f"Structured logging attached for session {session_id}",
        session_id=session_id,
        log_level=level.upper(),
        log_path=str(log_path) if log_path else None,
        in_memory=in_memory,
    )
    return SessionLogHandle(
        logger=root_logger,
        ring_handler=ring,
        file_handler=file_handler,
        log_path=log_path,
    )
