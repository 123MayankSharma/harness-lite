"""Guarded AgentStateMachine coupling atomic SQLite optimistic transitions with WAL events."""

from __future__ import annotations

import logging
from typing import Any

from harness_lite.domain.events import EventEnvelope, EventType, new_id
from harness_lite.domain.models import AgentRecord
from harness_lite.domain.states import AgentState
from harness_lite.observability.logging import get_logger, log_event
from harness_lite.queue.outbox import OutboxRelay
from harness_lite.storage.sqlite_store import SqliteStateStore

_logger = get_logger("runtime.state_machine")


class AgentStateMachine:
    """Enforces atomic state transitions + durable WAL landmark emission."""

    def __init__(self, store: SqliteStateStore, outbox: OutboxRelay) -> None:
        self._store = store
        self._outbox = outbox

    async def transition(
        self,
        *,
        agent: AgentRecord,
        next_state: AgentState,
        event_type: EventType,
        request_id: str | None = None,
        correlation_id: str | None = None,
        active_execution_id: str | None = None,
        clear_execution_id: bool = False,
        expected_execution_id: str | None = None,
        checkpoint_id: str | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
        payload: dict[str, Any] | None = None,
        allow_rearm_terminal: bool = False,
        publish_event: bool = True,
    ) -> tuple[AgentRecord, int]:
        """Atomically advance agent state in SQLite and append the corresponding WAL event.

        Returns `(updated_agent, wal_lsn)`.
        """
        updated = await self._store.transition_agent_state(
            agent_id=agent.agent_id,
            expected_state=agent.state,
            expected_version=agent.version,
            next_state=next_state,
            active_execution_id=active_execution_id,
            clear_execution_id=clear_execution_id,
            expected_execution_id=expected_execution_id,
            last_checkpoint_id=checkpoint_id,
            error_code=error_code,
            error_message=error_message,
            allow_rearm_terminal=allow_rearm_terminal,
        )
        env = EventEnvelope(
            event_type=event_type,
            session_id=agent.session_id,
            agent_id=agent.agent_id,
            request_id=request_id or new_id("req"),
            execution_id=active_execution_id or expected_execution_id or updated.active_execution_id,
            checkpoint_id=checkpoint_id or updated.last_checkpoint_id,
            correlation_id=correlation_id or agent.session_id,
            payload=payload or {},
        )
        res = await self._outbox.append_durable(env, publish_immediately=publish_event)
        log_event(
            _logger,
            logging.INFO,
            "agent_state_transition",
            f"Agent {agent.name} ({agent.agent_id}) {agent.state.value} -> {next_state.value} via {event_type.value}",
            agent_id=agent.agent_id,
            from_state=agent.state.value,
            to_state=next_state.value,
            version=updated.version,
            event_type=event_type.value,
            wal_lsn=res.lsn,
            checkpoint_id=checkpoint_id or updated.last_checkpoint_id,
            error_code=error_code,
        )
        return updated, res.lsn
