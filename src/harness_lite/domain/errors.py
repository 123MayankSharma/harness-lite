"""Structured error hierarchy and deterministic CLI exit codes."""

from __future__ import annotations

from enum import IntEnum


class ExitCode(IntEnum):
    OK = 0
    ERROR = 1
    USAGE = 2
    TIMEOUT = 124
    CANCELLED = 130


class HarnessError(Exception):
    """Base error for all harness-lite domain and runtime failures."""

    exit_code: ExitCode = ExitCode.ERROR

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.code = code or self.__class__.__name__


class InvalidStateTransitionError(HarnessError):
    """Raised when an illegal agent state transition is attempted."""


class StaleStateTransitionError(HarnessError):
    """Raised when an optimistic version/state guard detects a concurrent mutation."""


class FencingViolationError(HarnessError):
    """Raised when a stale worker execution_id attempts to commit state."""


class WALCorruptionError(HarnessError):
    """Raised when the Page-Table WAL detects unrecoverable corruption."""


class WALReadError(HarnessError):
    """Raised when reading a WAL page or LSN fails."""


class IdempotencyConflictError(HarnessError):
    """Raised when an in-progress idempotency lease is owned by another live worker."""


class PermissionDeniedError(HarnessError):
    """Raised when PermissionManager denies a tool invocation."""


class ApprovalBindingMismatchError(PermissionDeniedError):
    """Raised when a single-use approval receipt does not match a ToolCallBinding."""


class PathBoundaryError(PermissionDeniedError):
    """Raised when a path escapes the allowed workspace/worktree boundary."""


class ToolValidationError(HarnessError):
    """Raised when tool arguments fail Pydantic schema validation."""


class ConfigurationError(HarnessError):
    """Raised when startup/config/model-catalog invariants fail."""


class ProviderError(HarnessError):
    """Raised when an LLM provider call fails."""


class ContextOverflowError(ProviderError):
    """Raised when context exceeds the model's window even after compaction."""


class WorktreeError(HarnessError):
    """Raised when a Git worktree operation fails."""
