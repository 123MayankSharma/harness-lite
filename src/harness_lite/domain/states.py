"""Canonical checkpointable Agent State Machine states and transition guards."""

from __future__ import annotations

from enum import Enum

from harness_lite.domain.errors import InvalidStateTransitionError


class AgentState(str, Enum):
    CREATED = "CREATED"
    READY = "READY"
    RUNNING = "RUNNING"
    WAITING_FOR_APPROVAL = "WAITING_FOR_APPROVAL"
    WAITING_FOR_INPUT = "WAITING_FOR_INPUT"
    PAUSED = "PAUSED"
    BLOCKED = "BLOCKED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class CheckpointPhase(str, Enum):
    BEFORE_LLM = "BEFORE_LLM"
    PENDING_TOOL_APPROVAL = "PENDING_TOOL_APPROVAL"
    READY_TO_EXECUTE_TOOL = "READY_TO_EXECUTE_TOOL"
    WAITING_FOR_USER_INPUT = "WAITING_FOR_USER_INPUT"
    WAITING_FOR_DEPENDENCIES = "WAITING_FOR_DEPENDENCIES"
    AFTER_TOOL = "AFTER_TOOL"
    TERMINAL = "TERMINAL"


TERMINAL_STATES: frozenset[AgentState] = frozenset(
    {AgentState.COMPLETED, AgentState.FAILED, AgentState.CANCELLED}
)

ACTIVE_STATES: frozenset[AgentState] = frozenset(
    {
        AgentState.READY,
        AgentState.RUNNING,
        AgentState.BLOCKED,
        AgentState.WAITING_FOR_APPROVAL,
        AgentState.WAITING_FOR_INPUT,
    }
)

SUSPENDED_STATES: frozenset[AgentState] = frozenset(
    {
        AgentState.WAITING_FOR_APPROVAL,
        AgentState.WAITING_FOR_INPUT,
        AgentState.PAUSED,
        AgentState.BLOCKED,
    }
)

ALLOWED_TRANSITIONS: dict[AgentState, frozenset[AgentState]] = {
    AgentState.CREATED: frozenset(
        {AgentState.READY, AgentState.FAILED, AgentState.CANCELLED}
    ),
    AgentState.READY: frozenset(
        {
            AgentState.RUNNING,
            AgentState.PAUSED,
            AgentState.FAILED,
            AgentState.CANCELLED,
        }
    ),
    AgentState.RUNNING: frozenset(
        {
            AgentState.READY,
            AgentState.WAITING_FOR_APPROVAL,
            AgentState.WAITING_FOR_INPUT,
            AgentState.PAUSED,
            AgentState.BLOCKED,
            AgentState.COMPLETED,
            AgentState.FAILED,
            AgentState.CANCELLED,
        }
    ),
    AgentState.WAITING_FOR_APPROVAL: frozenset(
        {AgentState.READY, AgentState.FAILED, AgentState.CANCELLED}
    ),
    AgentState.WAITING_FOR_INPUT: frozenset(
        {AgentState.READY, AgentState.FAILED, AgentState.CANCELLED}
    ),
    AgentState.PAUSED: frozenset(
        {AgentState.READY, AgentState.FAILED, AgentState.CANCELLED}
    ),
    AgentState.BLOCKED: frozenset(
        {AgentState.READY, AgentState.FAILED, AgentState.CANCELLED}
    ),
    AgentState.COMPLETED: frozenset({AgentState.READY}),  # Root agent re-armed by new interactive turn
    AgentState.FAILED: frozenset({AgentState.READY}),     # Explicit user retry / new turn
    AgentState.CANCELLED: frozenset({AgentState.READY}),  # Root agent re-armed by new interactive turn
}


def validate_transition(
    current: AgentState,
    target: AgentState,
    *,
    allow_rearm_terminal: bool = False,
) -> None:
    """Validate an agent state transition against the canonical matrix."""
    if current in TERMINAL_STATES and not allow_rearm_terminal:
        raise InvalidStateTransitionError(
            f"Cannot transition from terminal state {current.value} to {target.value} "
            "without explicit re-arm"
        )
    allowed = ALLOWED_TRANSITIONS.get(current, frozenset())
    if target not in allowed:
        raise InvalidStateTransitionError(
            f"Illegal agent state transition: {current.value} -> {target.value}"
        )
