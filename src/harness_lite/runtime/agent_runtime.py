"""Checkpoint-resumable AgentRuntime and ReAct execution loop."""

from __future__ import annotations

import logging
import time
import traceback
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Protocol

import anyio

from harness_lite.config.models_catalog import ModelSpec
from harness_lite.domain.errors import ContextOverflowError
from harness_lite.domain.events import (
    EventEnvelope,
    EventType,
    TelemetryEvent,
    TelemetryEventType,
    new_id,
)
from harness_lite.observability.logging import bind_log_context, get_logger, log_event
from harness_lite.domain.models import (
    AgentRecord,
    CheckpointRecord,
    PendingRequestStatus,
    PermissionScope,
    PolicyDecision,
    ToolCallBinding,
    ToolExecutionRecord,
    ToolExecutionStatus,
    ToolOutputRecord,
    ToolOutputStatus,
    deterministic_request_id,
)
from harness_lite.domain.states import AgentState, CheckpointPhase
from harness_lite.queue.event_bus import EventBus
from harness_lite.queue.outbox import OutboxRelay
from harness_lite.runtime.providers.base import (
    CanonicalMessage,
    LLMProvider,
    ReasoningDelta,
    StreamChunk,
    SystemBlock,
    TextDelta,
    ToolCallDelta,
    ToolCallIntent,
    ToolSchema,
    accumulate_stream,
)
from harness_lite.runtime.state_machine import AgentStateMachine
from harness_lite.storage.sqlite_store import SqliteStateStore

_logger = get_logger("runtime.agent_runtime")


class ReentrantTimeoutClock:
    """Monotonic run timeout clock that pauses reentrantly during any HITL modal."""

    def __init__(self, budget_s: float | None = None) -> None:
        self._budget_s = budget_s
        self._elapsed_s = 0.0
        self._running_since: float | None = time.monotonic() if budget_s is not None else None
        self._pause_depth = 0

    @property
    def budget_s(self) -> float | None:
        return self._budget_s

    def set_budget(self, budget_s: float | None) -> None:
        self._budget_s = budget_s
        self._elapsed_s = 0.0
        self._running_since = (
            time.monotonic() if (budget_s is not None and self._pause_depth == 0) else None
        )

    def extend(self, extra_s: float) -> None:
        if self._budget_s is None:
            return
        self._budget_s += max(0.0, extra_s)

    def pause(self) -> None:
        if self._pause_depth == 0 and self._running_since is not None:
            self._elapsed_s += time.monotonic() - self._running_since
            self._running_since = None
        self._pause_depth += 1

    def resume(self) -> None:
        if self._pause_depth <= 0:
            return
        self._pause_depth -= 1
        if self._pause_depth == 0 and self._budget_s is not None:
            self._running_since = time.monotonic()

    @property
    def is_paused(self) -> bool:
        return self._pause_depth > 0

    def elapsed_s(self) -> float:
        cur = self._elapsed_s
        if self._running_since is not None:
            cur += time.monotonic() - self._running_since
        return cur

    def remaining_s(self) -> float | None:
        if self._budget_s is None:
            return None
        return max(0.0, self._budget_s - self.elapsed_s())

    def is_expired(self) -> bool:
        rem = self.remaining_s()
        return rem is not None and rem <= 0.0


@dataclass(frozen=True)
class IsolatedAgentContext:
    session_id: str
    agent_id: str
    parent_agent_id: str | None
    agent_label: str
    execution_id: str
    checkpoint_id: str | None
    step_index: int
    working_directory: Path
    model_spec: ModelSpec
    tool_permissions: PermissionScope
    context_window_tokens: int
    timeout_clock: ReentrantTimeoutClock
    cancel_scope: anyio.CancelScope


@dataclass
class PreparedContext:
    system_blocks: list[SystemBlock]
    messages: list[CanonicalMessage]
    token_estimate: int = 0
    compaction_state: Any | None = None


@dataclass
class PermissionEvalOutcome:
    decision: PolicyDecision
    reason: str = ""
    diff_preview: str | None = None


@dataclass
class ToolRunResult:
    output: ToolOutputRecord
    suspended_for_dependencies: list[str] = field(default_factory=list)
    wait_mode: str = "ALL"


@dataclass
class RuntimeStepOutcome:
    final_state: AgentState
    final_text: str = ""
    checkpoint_id: str | None = None
    pending_request_id: str | None = None
    error: str | None = None


class PermissionEvaluatorProtocol(Protocol):
    async def evaluate(
        self, binding: ToolCallBinding, scope: PermissionScope
    ) -> PermissionEvalOutcome: ...

    async def verify_and_consume_approval(
        self,
        binding: ToolCallBinding,
        *,
        pending_request_id: str,
        tool_execution_id: str,
        execution_id: str,
    ) -> None: ...


class ToolRunnerProtocol(Protocol):
    def list_schemas(self, scope: PermissionScope) -> list[ToolSchema]: ...

    async def execute(
        self,
        binding: ToolCallBinding,
        *,
        execution_id: str,
        tool_execution_id: str,
        cancel_scope: anyio.CancelScope,
    ) -> ToolRunResult: ...


class HITLBridgeProtocol(Protocol):
    async def suspend_for_approval(
        self,
        *,
        agent: AgentRecord,
        binding: ToolCallBinding,
        tool_exec: ToolExecutionRecord,
        checkpoint: CheckpointRecord,
        diff_preview: str | None,
    ) -> str: ...

    async def suspend_for_user_input(
        self,
        *,
        agent: AgentRecord,
        tool_call: ToolCallIntent,
        checkpoint: CheckpointRecord,
    ) -> str: ...


class ContextPreparerProtocol(Protocol):
    async def prepare_context(
        self,
        *,
        ctx: IsolatedAgentContext,
        checkpoint: CheckpointRecord,
        messages: list[dict[str, Any]],
        tool_schemas: list[Any] | None = None,
        skip_memory: bool = False,
        force_aggressive: bool = False,
    ) -> PreparedContext: ...

    async def maybe_background_prepare(
        self,
        *,
        ctx: IsolatedAgentContext,
        messages: list[dict[str, Any]],
        token_estimate: int,
    ) -> None: ...


class MemoryHookProtocol(Protocol):
    async def on_landmark_event(self, envelope: EventEnvelope) -> None: ...


class AgentRuntime:
    """Executes one resumable agent from its latest committed checkpoint until completion or suspension."""

    def __init__(
        self,
        *,
        store: SqliteStateStore,
        outbox: OutboxRelay,
        state_machine: AgentStateMachine,
        event_bus: EventBus,
        provider: LLMProvider,
        permission_evaluator: PermissionEvaluatorProtocol,
        tool_runner: ToolRunnerProtocol,
        hitl_bridge: HITLBridgeProtocol,
        context_preparer: ContextPreparerProtocol | None = None,
        memory_hook: MemoryHookProtocol | None = None,
        max_steps_per_turn: int = 40,
        interactive_mode: bool = True,
    ) -> None:
        self._store = store
        self._outbox = outbox
        self._sm = state_machine
        self._bus = event_bus
        self._provider = provider
        self._perms = permission_evaluator
        self._tools = tool_runner
        self._hitl = hitl_bridge
        self._ctx_prep = context_preparer
        self._memory_hook = memory_hook
        self._max_steps = max_steps_per_turn
        self._interactive = interactive_mode

    def _emit_telemetry(
        self,
        ctx: IsolatedAgentContext,
        etype: TelemetryEventType,
        payload: dict[str, Any],
    ) -> None:
        self._bus.publish(
            TelemetryEvent(
                event_type=etype,
                session_id=ctx.session_id,
                agent_id=ctx.agent_id,
                agent_label=ctx.agent_label,
                payload=payload,
            )
        )

    async def _append_event(self, env: EventEnvelope, *, publish: bool = True) -> int:
        res = await self._outbox.append_durable(env, publish_immediately=publish)
        if env.is_landmark and self._memory_hook is not None:
            await self._memory_hook.on_landmark_event(res.envelope)
        return res.lsn

    async def run_agent(
        self,
        *,
        agent: AgentRecord,
        model_spec: ModelSpec,
        timeout_clock: ReentrantTimeoutClock | None = None,
        cancel_scope: anyio.CancelScope | None = None,
        is_shutting_down: Callable[[], bool] = lambda: False,
    ) -> RuntimeStepOutcome:
        """Claim a READY agent and run its ReAct loop until COMPLETED, FAILED, CANCELLED, or SUSPENDED."""
        execution_id = new_id("exec")
        clock = timeout_clock or ReentrantTimeoutClock(None)
        scope = cancel_scope or anyio.CancelScope()

        # Atomically claim READY -> RUNNING with fresh fencing execution_id
        agent, start_lsn = await self._sm.transition(
            agent=agent,
            next_state=AgentState.RUNNING,
            event_type=EventType.AGENT_STARTED,
            active_execution_id=execution_id,
            payload={"execution_id": execution_id, "step_index": agent.step_index},
            publish_event=False,  # Local worker owns execution directly
        )

        label = "root" if agent.parent_agent_id is None else f"{agent.name} ({agent.agent_id[-6:]})"
        cp = await self._store.get_latest_checkpoint(agent.agent_id)
        if cp is None:
            cp = await self._store.save_checkpoint(
                CheckpointRecord(
                    session_id=agent.session_id,
                    agent_id=agent.agent_id,
                    step_index=agent.step_index,
                    phase=CheckpointPhase.BEFORE_LLM,
                    agent_state=AgentState.RUNNING,
                    wal_lsn=start_lsn,
                    execution_id=execution_id,
                    request_id=deterministic_request_id("cp_init", agent.agent_id, agent.step_index),
                    messages_ref=[],
                )
            )

        ctx = IsolatedAgentContext(
            session_id=agent.session_id,
            agent_id=agent.agent_id,
            parent_agent_id=agent.parent_agent_id,
            agent_label=label,
            execution_id=execution_id,
            checkpoint_id=cp.checkpoint_id,
            step_index=cp.step_index,
            working_directory=Path(agent.working_directory),
            model_spec=model_spec,
            tool_permissions=agent.tool_permissions,
            context_window_tokens=model_spec.context_window,
            timeout_clock=clock,
            cancel_scope=scope,
        )

        outcome: RuntimeStepOutcome | None = None
        with bind_log_context(
            session_id=agent.session_id,
            agent_id=agent.agent_id,
            execution_id=execution_id,
            checkpoint_id=cp.checkpoint_id,
        ):
            try:
                with scope:
                    outcome = await self._react_loop(agent, ctx, cp)
            except BaseException as exc:
                if not (scope.cancelled_caught or isinstance(exc, anyio.get_cancelled_exc_class())):
                    tb_str = traceback.format_exc()
                    log_event(
                        _logger,
                        logging.ERROR,
                        "agent_runtime_exception",
                        f"Agent {agent.name} ({agent.agent_id}) failed with {type(exc).__name__}: {exc}",
                        exc_info=True,
                        error_type=type(exc).__name__,
                        checkpoint_id=cp.checkpoint_id,
                    )
                    with anyio.CancelScope(shield=True):
                        fresh = await self._store.get_agent(agent.agent_id)
                        err_code = (
                            "CONTEXT_OVERFLOW"
                            if isinstance(exc, ContextOverflowError)
                            else type(exc).__name__
                        )
                        if (
                            fresh
                            and fresh.state == AgentState.RUNNING
                            and fresh.active_execution_id == execution_id
                        ):
                            await self._sm.transition(
                                agent=fresh,
                                next_state=AgentState.FAILED,
                                event_type=EventType.AGENT_FAILED,
                                expected_execution_id=execution_id,
                                clear_execution_id=True,
                                error_code=err_code,
                                error_message=str(exc),
                                payload={
                                    "error_code": err_code,
                                    "error_message": str(exc),
                                    "traceback_tail": tb_str[-1500:],
                                },
                            )
                    return RuntimeStepOutcome(
                        final_state=AgentState.FAILED,
                        checkpoint_id=cp.checkpoint_id,
                        error=str(exc),
                    )

            if (scope.cancelled_caught or outcome is None) and is_shutting_down():
                # Left RUNNING on purpose: startup recovery resumes it when the session reopens.
                return RuntimeStepOutcome(final_state=AgentState.RUNNING, checkpoint_id=cp.checkpoint_id)

            if scope.cancelled_caught or outcome is None:
                log_event(
                    _logger,
                    logging.INFO,
                    "agent_runtime_cancelled",
                    f"Agent {agent.name} ({agent.agent_id}) cancelled cleanly",
                    checkpoint_id=cp.checkpoint_id,
                )
                # Shield cleanup transition so an enclosing parent cancel scope never aborts SQLite persistence
                with anyio.CancelScope(shield=True):
                    fresh = await self._store.get_agent(agent.agent_id)
                    if (
                        fresh
                        and fresh.state == AgentState.RUNNING
                        and fresh.active_execution_id == execution_id
                    ):
                        await self._sm.transition(
                            agent=fresh,
                            next_state=AgentState.CANCELLED,
                            event_type=EventType.AGENT_CANCELLED,
                            expected_execution_id=execution_id,
                            clear_execution_id=True,
                            payload={"reason": "cancelled"},
                        )
                return RuntimeStepOutcome(final_state=AgentState.CANCELLED, checkpoint_id=cp.checkpoint_id)

        return outcome

    async def _react_loop(
        self,
        agent: AgentRecord,
        ctx: IsolatedAgentContext,
        cp: CheckpointRecord,
    ) -> RuntimeStepOutcome:
        messages = list(cp.messages_ref)
        pending_calls = list(cp.pending_tool_calls)
        step_index = cp.step_index
        phase = cp.phase
        compaction_state = cp.compaction_state
        steps_executed = 0

        while steps_executed < self._max_steps:
            # Timeout guardrail check
            if ctx.timeout_clock.is_expired():
                if self._interactive:
                    agent, _ = await self._sm.transition(
                        agent=agent,
                        next_state=AgentState.PAUSED,
                        event_type=EventType.AGENT_PAUSED,
                        expected_execution_id=ctx.execution_id,
                        clear_execution_id=True,
                        checkpoint_id=cp.checkpoint_id,
                        payload={"reason": "TIMEOUT_EXPIRED"},
                    )
                    return RuntimeStepOutcome(
                        final_state=AgentState.PAUSED,
                        checkpoint_id=cp.checkpoint_id,
                        error="TIMEOUT_EXPIRED",
                    )
                agent, _ = await self._sm.transition(
                    agent=agent,
                    next_state=AgentState.FAILED,
                    event_type=EventType.AGENT_FAILED,
                    expected_execution_id=ctx.execution_id,
                    clear_execution_id=True,
                    checkpoint_id=cp.checkpoint_id,
                    error_code="TIMEOUT",
                    error_message="Run timeout budget exceeded",
                    payload={"error_code": "TIMEOUT", "error_message": "Run timeout budget exceeded"},
                )
                return RuntimeStepOutcome(
                    final_state=AgentState.FAILED,
                    checkpoint_id=cp.checkpoint_id,
                    error="TIMEOUT",
                )

            # ----------------------------------------------------------
            # Phase A: Resume from WAITING_FOR_USER_INPUT
            # ----------------------------------------------------------
            if phase == CheckpointPhase.WAITING_FOR_USER_INPUT:
                resolved = await self._consume_resolved_user_input(agent.agent_id, cp.checkpoint_id)
                if resolved is not None:
                    tc_id, answer_text = resolved
                    tout = await self._store.save_tool_output(
                        ToolOutputRecord(
                            session_id=agent.session_id,
                            agent_id=agent.agent_id,
                            tool_name="ask_user",
                            status=ToolOutputStatus.OK,
                            summary_text=answer_text,
                            raw_output=answer_text,
                        )
                    )
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": tc_id,
                            "tool_name": "ask_user",
                            "tool_output_id": tout.tool_output_id,
                            "content": tout.summary_text,
                            "is_error": False,
                        }
                    )
                # Drop completed ask_user from pending_calls if queued
                if pending_calls and pending_calls[0].get("name") == "ask_user":
                    pending_calls.pop(0)
                if pending_calls:
                    phase = CheckpointPhase.READY_TO_EXECUTE_TOOL
                else:
                    step_index += 1
                    phase = CheckpointPhase.BEFORE_LLM
                    cp = await self._save_cp(
                        agent, ctx, step_index, phase, messages, pending_calls, compaction_state
                    )
                continue

            # ----------------------------------------------------------
            # Phase B: Resume from WAITING_FOR_DEPENDENCIES (subagents)
            # ----------------------------------------------------------
            if phase == CheckpointPhase.WAITING_FOR_DEPENDENCIES:
                dep_summary = await self._collect_dependency_summary(agent.session_id, pending_calls)
                if pending_calls:
                    wait_call = pending_calls.pop(0)
                    call_idx = int(wait_call.get("call_index", 0))
                    tout = await self._store.save_tool_output(
                        ToolOutputRecord(
                            session_id=agent.session_id,
                            agent_id=agent.agent_id,
                            tool_name=wait_call.get("name", "wait_agent"),
                            status=ToolOutputStatus.OK,
                            summary_text=dep_summary,
                            raw_output=dep_summary,
                        )
                    )
                    wait_req_id = deterministic_request_id(
                        "tool_call", agent.agent_id, step_index, call_idx
                    )
                    wait_exec = await self._store.get_tool_execution_by_request(wait_req_id)
                    if wait_exec is not None:
                        await self._store.update_tool_execution_status(
                            wait_exec.tool_execution_id,
                            status=ToolExecutionStatus.COMPLETED,
                            execution_id=ctx.execution_id,
                            tool_output_id=tout.tool_output_id,
                        )
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": wait_call.get("tool_call_id", ""),
                            "tool_name": wait_call.get("name", "wait_agent"),
                            "tool_output_id": tout.tool_output_id,
                            "content": tout.summary_text,
                            "is_error": False,
                        }
                    )
                phase = CheckpointPhase.READY_TO_EXECUTE_TOOL if pending_calls else CheckpointPhase.BEFORE_LLM
                if phase == CheckpointPhase.BEFORE_LLM:
                    step_index += 1
                cp = await self._save_cp(
                    agent, ctx, step_index, phase, messages, pending_calls, compaction_state
                )
                continue

            # ----------------------------------------------------------
            # Phase C: Process pending tool calls (including approval resumption)
            # ----------------------------------------------------------
            if phase in (
                CheckpointPhase.PENDING_TOOL_APPROVAL,
                CheckpointPhase.READY_TO_EXECUTE_TOOL,
            ):
                outcome = await self._process_pending_tools(
                    agent=agent,
                    ctx=ctx,
                    cp=cp,
                    step_index=step_index,
                    messages=messages,
                    pending_calls=pending_calls,
                    compaction_state=compaction_state,
                    resuming_from_approval=(phase == CheckpointPhase.PENDING_TOOL_APPROVAL),
                )
                if outcome is not None:
                    return outcome
                # All tool calls for this step finished cleanly -> commit AFTER_TOOL -> BEFORE_LLM
                cp = await self._save_cp(
                    agent,
                    ctx,
                    step_index,
                    CheckpointPhase.AFTER_TOOL,
                    messages,
                    [],
                    compaction_state,
                )
                step_index += 1
                phase = CheckpointPhase.BEFORE_LLM
                steps_executed += 1
                continue

            # ----------------------------------------------------------
            # Phase D: BEFORE_LLM / AFTER_TOOL -> Prepare context & call LLM
            # ----------------------------------------------------------
            if phase == CheckpointPhase.AFTER_TOOL:
                step_index += 1
                phase = CheckpointPhase.BEFORE_LLM

            cp = await self._save_cp(
                agent, ctx, step_index, CheckpointPhase.BEFORE_LLM, messages, [], compaction_state
            )

            self._emit_telemetry(
                ctx,
                TelemetryEventType.SPINNER_STATE_CHANGED,
                {"phase": "thinking", "label": f"Waiting for {ctx.model_spec.model_id}..."},
            )

            schemas = self._tools.list_schemas(ctx.tool_permissions)

            if self._ctx_prep is not None:
                prepared = await self._ctx_prep.prepare_context(
                    ctx=ctx, checkpoint=cp, messages=messages, tool_schemas=schemas
                )
                system_blocks = prepared.system_blocks
                canonical_messages = prepared.messages
                if prepared.compaction_state is not None:
                    compaction_state = prepared.compaction_state
            else:
                system_blocks = [SystemBlock(text="You are harness-lite, a coding assistant.", cacheable=True)]
                canonical_messages = self._messages_to_canonical(messages)

            reasoning_chars = 0
            reasoning_start: float | None = None

            def _on_chunk(chunk: StreamChunk) -> None:
                nonlocal reasoning_chars, reasoning_start
                if isinstance(chunk, TextDelta):
                    self._emit_telemetry(
                        ctx, TelemetryEventType.STREAM_TEXT_DELTA, {"text": chunk.text}
                    )
                elif isinstance(chunk, ReasoningDelta):
                    if reasoning_start is None:
                        reasoning_start = time.monotonic()
                    reasoning_chars += len(chunk.text)
                    self._emit_telemetry(
                        ctx,
                        TelemetryEventType.STREAM_REASONING_DELTA,
                        {
                            "text": chunk.text,
                            "chars": reasoning_chars,
                            "elapsed_s": time.monotonic() - reasoning_start,
                        },
                    )
                elif isinstance(chunk, ToolCallDelta) and chunk.name:
                    self._emit_telemetry(
                        ctx,
                        TelemetryEventType.STREAM_TOOL_ARGS_DELTA,
                        {"name": chunk.name, "call_index": chunk.call_index},
                    )

            try:
                turn_resp = await accumulate_stream(
                    self._provider.stream_turn(
                        model=ctx.model_spec,
                        system_blocks=system_blocks,
                        messages=canonical_messages,
                        tools=schemas,
                        cancel_scope=ctx.cancel_scope,
                    ),
                    model=ctx.model_spec,
                    on_chunk=_on_chunk,
                )
            except ContextOverflowError:
                # Emergency single retry: drop optional memory slice & aggressively compact before failing!
                self._emit_telemetry(
                    ctx,
                    TelemetryEventType.WARNING,
                    {
                        "message": (
                            f"Model {ctx.model_spec.ref} rejected prompt for exceeding its active context window; "
                            "retrying once with minimal context (optional memory dropped + aggressive compaction)."
                        )
                    },
                )
                if self._ctx_prep is not None:
                    emergency = await self._ctx_prep.prepare_context(
                        ctx=ctx,
                        checkpoint=cp,
                        messages=messages,
                        tool_schemas=schemas,
                        skip_memory=True,
                        force_aggressive=True,
                    )
                    system_blocks = emergency.system_blocks[:1]
                    canonical_messages = emergency.messages[-2:] if len(emergency.messages) > 2 else emergency.messages
                    if emergency.compaction_state is not None:
                        compaction_state = emergency.compaction_state
                else:
                    system_blocks = system_blocks[:1]
                    canonical_messages = canonical_messages[-2:]
                turn_resp = await accumulate_stream(
                    self._provider.stream_turn(
                        model=ctx.model_spec,
                        system_blocks=system_blocks,
                        messages=canonical_messages,
                        tools=schemas,
                        cancel_scope=ctx.cancel_scope,
                    ),
                    model=ctx.model_spec,
                    on_chunk=_on_chunk,
                )

            # Update real-time agent metrics & cost ledger
            await self._store.update_agent_metrics(
                agent.agent_id,
                step_index=step_index,
                turn_delta=1,
                input_tokens_delta=turn_resp.usage.input_tokens,
                output_tokens_delta=turn_resp.usage.output_tokens,
                cost_delta_usd=turn_resp.usage.cost_usd,
                pricing_status=turn_resp.usage.pricing_status,
            )
            self._emit_telemetry(
                ctx,
                TelemetryEventType.SUBAGENT_METRICS_TICK,
                {
                    "turns": agent.turn_count + steps_executed + 1,
                    "input_tokens": turn_resp.usage.input_tokens,
                    "output_tokens": turn_resp.usage.output_tokens,
                    "cost_usd": turn_resp.usage.cost_usd,
                    "pricing_status": turn_resp.usage.pricing_status.value,
                },
            )

            # Persist MODEL_RESPONSE durably before routing tool calls
            model_lsn = await self._append_event(
                EventEnvelope(
                    event_type=EventType.MODEL_RESPONSE,
                    session_id=agent.session_id,
                    agent_id=agent.agent_id,
                    request_id=deterministic_request_id("llm", agent.agent_id, step_index),
                    execution_id=ctx.execution_id,
                    checkpoint_id=cp.checkpoint_id,
                    correlation_id=agent.session_id,
                    payload={
                        "step_index": step_index,
                        "assistant_text": turn_resp.text,
                        "reasoning_chars": len(turn_resp.reasoning),
                        "tool_call_count": len(turn_resp.tool_calls),
                        "usage": turn_resp.usage.model_dump(),
                    },
                ),
                publish=False,
            )

            assistant_msg: dict[str, Any] = {
                "role": "assistant",
                "content": turn_resp.text,
                "reasoning": turn_resp.reasoning,
                "wal_lsn": model_lsn,
            }
            if turn_resp.tool_calls:
                assistant_msg["tool_calls"] = [tc.model_dump() for tc in turn_resp.tool_calls]
            messages.append(assistant_msg)

            if self._ctx_prep is not None:
                await self._ctx_prep.maybe_background_prepare(
                    ctx=ctx,
                    messages=messages,
                    token_estimate=turn_resp.usage.input_tokens + turn_resp.usage.output_tokens,
                )

            # No tool calls -> turn complete!
            if not turn_resp.tool_calls:
                final_cp = await self._save_cp(
                    agent,
                    ctx,
                    step_index,
                    CheckpointPhase.TERMINAL,
                    messages,
                    [],
                    compaction_state,
                    agent_state=AgentState.COMPLETED,
                )
                agent, _ = await self._sm.transition(
                    agent=agent,
                    next_state=AgentState.COMPLETED,
                    event_type=EventType.AGENT_COMPLETED,
                    expected_execution_id=ctx.execution_id,
                    clear_execution_id=True,
                    checkpoint_id=final_cp.checkpoint_id,
                    payload={
                        "final_output": turn_resp.text,
                        "usage": turn_resp.usage.model_dump(),
                        "checkpoint_id": final_cp.checkpoint_id,
                    },
                )
                return RuntimeStepOutcome(
                    final_state=AgentState.COMPLETED,
                    final_text=turn_resp.text,
                    checkpoint_id=final_cp.checkpoint_id,
                )

            # Queue all N tool calls deterministically with call_index for idempotent multi-tool resume
            pending_calls = [
                {
                    "call_index": idx,
                    "tool_call_id": tc.tool_call_id,
                    "name": tc.name,
                    "arguments": tc.arguments,
                    "raw_arguments": tc.raw_arguments,
                    "parse_error": tc.parse_error,
                }
                for idx, tc in enumerate(turn_resp.tool_calls)
            ]
            phase = CheckpointPhase.READY_TO_EXECUTE_TOOL
            cp = await self._save_cp(
                agent, ctx, step_index, phase, messages, pending_calls, compaction_state
            )

        # Max step guard reached
        agent, _ = await self._sm.transition(
            agent=agent,
            next_state=AgentState.FAILED,
            event_type=EventType.AGENT_FAILED,
            expected_execution_id=ctx.execution_id,
            clear_execution_id=True,
            error_code="MAX_STEPS_EXCEEDED",
            error_message=f"Exceeded max_steps_per_turn={self._max_steps}",
            payload={"error_code": "MAX_STEPS_EXCEEDED"},
        )
        return RuntimeStepOutcome(
            final_state=AgentState.FAILED,
            checkpoint_id=cp.checkpoint_id,
            error="MAX_STEPS_EXCEEDED",
        )

    async def _process_pending_tools(
        self,
        *,
        agent: AgentRecord,
        ctx: IsolatedAgentContext,
        cp: CheckpointRecord,
        step_index: int,
        messages: list[dict[str, Any]],
        pending_calls: list[dict[str, Any]],
        compaction_state: Any,
        resuming_from_approval: bool,
    ) -> RuntimeStepOutcome | None:
        while pending_calls:
            raw_call = pending_calls[0]
            call_index = int(raw_call.get("call_index", 0))
            tc = ToolCallIntent(
                tool_call_id=str(raw_call["tool_call_id"]),
                name=str(raw_call["name"]),
                arguments=dict(raw_call.get("arguments") or {}),
                raw_arguments=str(raw_call.get("raw_arguments") or ""),
                parse_error=raw_call.get("parse_error"),
            )

            # Malformed local-LLM tool JSON -> self-correction error back to model (never crash/prompt)
            if tc.parse_error:
                tout = await self._store.save_tool_output(
                    ToolOutputRecord(
                        session_id=agent.session_id,
                        agent_id=agent.agent_id,
                        tool_name=tc.name,
                        status=ToolOutputStatus.ERROR,
                        summary_text=f"Tool call argument error: {tc.parse_error}",
                        raw_output=tc.raw_arguments,
                    )
                )
                messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": tc.tool_call_id,
                        "tool_name": tc.name,
                        "tool_output_id": tout.tool_output_id,
                        "content": tout.summary_text,
                        "is_error": True,
                    }
                )
                pending_calls.pop(0)
                continue

            # Route ask_user through indefinite HITL checkpoint & release worker!
            if tc.name == "ask_user":
                wait_cp = await self._save_cp(
                    agent,
                    ctx,
                    step_index,
                    CheckpointPhase.WAITING_FOR_USER_INPUT,
                    messages,
                    pending_calls,
                    compaction_state,
                    agent_state=AgentState.WAITING_FOR_INPUT,
                )
                preq_id = await self._hitl.suspend_for_user_input(
                    agent=agent, tool_call=tc, checkpoint=wait_cp
                )
                return RuntimeStepOutcome(
                    final_state=AgentState.WAITING_FOR_INPUT,
                    checkpoint_id=wait_cp.checkpoint_id,
                    pending_request_id=preq_id,
                )

            # Build exact immutable ToolCallBinding
            req_id = deterministic_request_id("tool_call", agent.agent_id, step_index, call_index)
            # Check idempotency: if this exact tool call ALREADY completed in a previous attempt, reuse it!
            existing_exec = await self._store.get_tool_execution_by_request(req_id)
            if (
                existing_exec is not None
                and existing_exec.status == ToolExecutionStatus.COMPLETED
                and existing_exec.tool_output_id is not None
            ):
                tout = await self._store.get_tool_output(existing_exec.tool_output_id)
                if tout is not None:
                    already_in_msgs = any(
                        m.get("role") == "tool" and m.get("tool_call_id") == tc.tool_call_id
                        for m in messages
                    )
                    if not already_in_msgs:
                        messages.append(
                            {
                                "role": "tool",
                                "tool_call_id": tc.tool_call_id,
                                "tool_name": tc.name,
                                "tool_output_id": tout.tool_output_id,
                                "content": tout.summary_text,
                                "is_error": tout.status != ToolOutputStatus.OK,
                            }
                        )
                    pending_calls.pop(0)
                    resuming_from_approval = False
                    continue

            if (
                existing_exec is not None
                and existing_exec.status == ToolExecutionStatus.INTERRUPTED_UNKNOWN
            ):
                tout = await self._store.save_tool_output(
                    ToolOutputRecord(
                        session_id=agent.session_id,
                        agent_id=agent.agent_id,
                        tool_name=tc.name,
                        status=ToolOutputStatus.INTERRUPTED_UNKNOWN,
                        summary_text=(
                            f"{tc.name} was interrupted before it finished, so its effects are unknown. "
                            "Check the current state before running it again."
                        ),
                    )
                )
                messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": tc.tool_call_id,
                        "tool_name": tc.name,
                        "tool_output_id": tout.tool_output_id,
                        "content": tout.summary_text,
                        "is_error": True,
                    }
                )
                pending_calls.pop(0)
                resuming_from_approval = False
                continue

            # Checkpoint ID used for binding is the checkpoint where the tool call was originated/paused
            binding_cp_id = (
                existing_exec.checkpoint_id if existing_exec is not None else cp.checkpoint_id
            )
            binding = ToolCallBinding(
                request_id=req_id,
                session_id=agent.session_id,
                agent_id=agent.agent_id,
                checkpoint_id=binding_cp_id,
                tool_call_id=tc.tool_call_id,
                tool_name=tc.name,
                arguments=tc.arguments,
                working_directory=agent.working_directory,
            )

            # Check if resuming from a resolved approval request
            if resuming_from_approval and existing_exec is not None:
                resuming_from_approval = False
                preq = await self._store.get_pending_request_by_request_id(req_id)
                if preq is not None and preq.status == PendingRequestStatus.DENIED:
                    reason = (preq.resolution or {}).get("reason", "Denied by user")
                    tout = await self._store.save_tool_output(
                        ToolOutputRecord(
                            session_id=agent.session_id,
                            agent_id=agent.agent_id,
                            tool_name=tc.name,
                            status=ToolOutputStatus.DENIED,
                            summary_text=f"Tool call denied: {reason}",
                        )
                    )
                    await self._store.update_tool_execution_status(
                        existing_exec.tool_execution_id,
                        status=ToolExecutionStatus.DENIED,
                        tool_output_id=tout.tool_output_id,
                    )
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": tc.tool_call_id,
                            "tool_name": tc.name,
                            "tool_output_id": tout.tool_output_id,
                            "content": tout.summary_text,
                            "is_error": True,
                        }
                    )
                    pending_calls.pop(0)
                    continue
                if preq is not None and preq.status == PendingRequestStatus.APPROVED:
                    await self._perms.verify_and_consume_approval(
                        binding,
                        pending_request_id=preq.pending_request_id,
                        tool_execution_id=existing_exec.tool_execution_id,
                        execution_id=ctx.execution_id,
                    )
                    tool_exec = existing_exec
                else:
                    # Still pending? Re-suspend safely
                    return RuntimeStepOutcome(
                        final_state=AgentState.WAITING_FOR_APPROVAL,
                        checkpoint_id=cp.checkpoint_id,
                        pending_request_id=preq.pending_request_id if preq else None,
                    )
            else:
                # Fresh policy evaluation through PermissionManager
                eval_outcome = await self._perms.evaluate(binding, ctx.tool_permissions)
                if eval_outcome.decision == PolicyDecision.DENY:
                    tout = await self._store.save_tool_output(
                        ToolOutputRecord(
                            session_id=agent.session_id,
                            agent_id=agent.agent_id,
                            tool_name=tc.name,
                            status=ToolOutputStatus.DENIED,
                            summary_text=f"Permission denied: {eval_outcome.reason}",
                        )
                    )
                    tool_exec = await self._store.upsert_tool_execution(
                        ToolExecutionRecord(
                            request_id=req_id,
                            session_id=agent.session_id,
                            agent_id=agent.agent_id,
                            checkpoint_id=binding.checkpoint_id,
                            execution_id=ctx.execution_id,
                            tool_call_id=tc.tool_call_id,
                            tool_name=tc.name,
                            arguments=tc.arguments,
                            working_directory=binding.working_directory,
                            policy_decision=PolicyDecision.DENY,
                            status=ToolExecutionStatus.DENIED,
                            tool_output_id=tout.tool_output_id,
                        )
                    )
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": tc.tool_call_id,
                            "tool_name": tc.name,
                            "tool_output_id": tout.tool_output_id,
                            "content": tout.summary_text,
                            "is_error": True,
                        }
                    )
                    pending_calls.pop(0)
                    continue

                if eval_outcome.decision == PolicyDecision.ASK:
                    # Save checkpoint at PENDING_TOOL_APPROVAL FIRST so binding_cp_id is durable & exact
                    wait_cp = await self._save_cp(
                        agent,
                        ctx,
                        step_index,
                        CheckpointPhase.PENDING_TOOL_APPROVAL,
                        messages,
                        pending_calls,
                        compaction_state,
                        agent_state=AgentState.WAITING_FOR_APPROVAL,
                    )
                    bound_to_wait_cp = ToolCallBinding(
                        request_id=req_id,
                        session_id=agent.session_id,
                        agent_id=agent.agent_id,
                        checkpoint_id=wait_cp.checkpoint_id,
                        tool_call_id=tc.tool_call_id,
                        tool_name=tc.name,
                        arguments=tc.arguments,
                        working_directory=binding.working_directory,
                    )
                    tool_exec = await self._store.upsert_tool_execution(
                        ToolExecutionRecord(
                            request_id=req_id,
                            session_id=agent.session_id,
                            agent_id=agent.agent_id,
                            checkpoint_id=wait_cp.checkpoint_id,
                            tool_call_id=tc.tool_call_id,
                            tool_name=tc.name,
                            arguments=tc.arguments,
                            working_directory=binding.working_directory,
                            policy_decision=PolicyDecision.ASK,
                            status=ToolExecutionStatus.PENDING_APPROVAL,
                            diff_preview=eval_outcome.diff_preview,
                        )
                    )
                    preq_id = await self._hitl.suspend_for_approval(
                        agent=agent,
                        binding=bound_to_wait_cp,
                        tool_exec=tool_exec,
                        checkpoint=wait_cp,
                        diff_preview=eval_outcome.diff_preview,
                    )
                    return RuntimeStepOutcome(
                        final_state=AgentState.WAITING_FOR_APPROVAL,
                        checkpoint_id=wait_cp.checkpoint_id,
                        pending_request_id=preq_id,
                    )

                # Policy ALLOW -> persist EXECUTING record
                tool_exec = await self._store.upsert_tool_execution(
                    ToolExecutionRecord(
                        request_id=req_id,
                        session_id=agent.session_id,
                        agent_id=agent.agent_id,
                        checkpoint_id=binding.checkpoint_id,
                        execution_id=ctx.execution_id,
                        tool_call_id=tc.tool_call_id,
                        tool_name=tc.name,
                        arguments=tc.arguments,
                        working_directory=binding.working_directory,
                        policy_decision=PolicyDecision.ALLOW,
                        status=ToolExecutionStatus.EXECUTING,
                    )
                )

            # Execute approved/allowed tool
            target = next(
                (str(tc.arguments[k]) for k in ("path", "pattern", "command", "name") if tc.arguments.get(k)),
                "",
            )
            self._emit_telemetry(
                ctx,
                TelemetryEventType.SPINNER_STATE_CHANGED,
                {"phase": "tool", "label": f"Running {tc.name} {target}".rstrip()},
            )
            run_result = await self._tools.execute(
                binding,
                execution_id=ctx.execution_id,
                tool_execution_id=tool_exec.tool_execution_id,
                cancel_scope=ctx.cancel_scope,
            )
            await self._store.update_agent_metrics(agent.agent_id, tool_call_delta=1)

            # If wait_agent / sync spawn_agent needs to block on child subagents, check atomically!
            if run_result.suspended_for_dependencies:
                still_pending = await self._store.add_agent_dependencies(
                    agent.agent_id,
                    run_result.suspended_for_dependencies,
                    wait_mode=run_result.wait_mode,
                )
                pending_calls[0]["awaited_agent_ids"] = run_result.suspended_for_dependencies
                if still_pending:
                    block_cp = await self._save_cp(
                        agent,
                        ctx,
                        step_index,
                        CheckpointPhase.WAITING_FOR_DEPENDENCIES,
                        messages,
                        pending_calls,
                        compaction_state,
                        agent_state=AgentState.BLOCKED,
                    )
                    agent, _ = await self._sm.transition(
                        agent=agent,
                        next_state=AgentState.BLOCKED,
                        event_type=EventType.AGENT_BLOCKED,
                        expected_execution_id=ctx.execution_id,
                        clear_execution_id=True,
                        checkpoint_id=block_cp.checkpoint_id,
                        payload={"waiting_on": still_pending},
                    )
                    return RuntimeStepOutcome(
                        final_state=AgentState.BLOCKED,
                        checkpoint_id=block_cp.checkpoint_id,
                    )
                # Fast-child already finished before parent blocked -> inject summary immediately!
                dep_summary = await self._collect_dependency_summary(agent.session_id, pending_calls)
                run_result = ToolRunResult(
                    output=ToolOutputRecord(
                        session_id=agent.session_id,
                        agent_id=agent.agent_id,
                        tool_name=tc.name,
                        status=ToolOutputStatus.OK,
                        summary_text=dep_summary,
                        raw_output=dep_summary,
                    )
                )

            tout = run_result.output
            await self._store.save_tool_output(tout)
            await self._store.update_tool_execution_status(
                tool_exec.tool_execution_id,
                status=(
                    ToolExecutionStatus.COMPLETED
                    if tout.status == ToolOutputStatus.OK
                    else ToolExecutionStatus.FAILED
                ),
                execution_id=ctx.execution_id,
                tool_output_id=tout.tool_output_id,
            )
            await self._append_event(
                EventEnvelope(
                    event_type=EventType.TOOL_COMPLETED,
                    session_id=agent.session_id,
                    agent_id=agent.agent_id,
                    request_id=req_id,
                    execution_id=ctx.execution_id,
                    checkpoint_id=cp.checkpoint_id,
                    correlation_id=agent.session_id,
                    payload={
                        "tool_execution_id": tool_exec.tool_execution_id,
                        "tool_output_id": tout.tool_output_id,
                        "tool_name": tc.name,
                        "status": tout.status.value,
                        "duration_ms": tout.duration_ms,
                        "truncated": tout.truncated,
                        "exit_code": tout.exit_code,
                        "arguments": tc.arguments,
                    },
                ),
                publish=False,
            )
            messages.append(
                {
                    "role": "tool",
                    "tool_call_id": tc.tool_call_id,
                    "tool_name": tc.name,
                    "tool_output_id": tout.tool_output_id,
                    "content": tout.summary_text,
                    "is_error": tout.status != ToolOutputStatus.OK,
                }
            )
            pending_calls.pop(0)
            # Persist partial progress immediately so crash before tool #2 NEVER re-runs tool #1
            if pending_calls:
                cp = await self._save_cp(
                    agent,
                    ctx,
                    step_index,
                    CheckpointPhase.READY_TO_EXECUTE_TOOL,
                    messages,
                    pending_calls,
                    compaction_state,
                )

        return None

    async def _save_cp(
        self,
        agent: AgentRecord,
        ctx: IsolatedAgentContext,
        step_index: int,
        phase: CheckpointPhase,
        messages: list[dict[str, Any]],
        pending_calls: list[dict[str, Any]],
        compaction_state: Any,
        *,
        agent_state: AgentState = AgentState.RUNNING,
    ) -> CheckpointRecord:
        lsn = await self._store.get_last_projected_lsn(agent.session_id)
        return await self._store.save_checkpoint(
            CheckpointRecord(
                session_id=agent.session_id,
                agent_id=agent.agent_id,
                step_index=step_index,
                phase=phase,
                agent_state=agent_state,
                wal_lsn=lsn,
                execution_id=ctx.execution_id,
                request_id=deterministic_request_id("cp", agent.agent_id, step_index, phase.value),
                messages_ref=messages,
                compaction_state=compaction_state,
                pending_tool_calls=pending_calls,
                remaining_timeout_s=ctx.timeout_clock.remaining_s(),
            )
        )

    async def _consume_resolved_user_input(
        self, agent_id: str, checkpoint_id: str
    ) -> tuple[str, str] | None:
        cur = await self._store.conn.execute(
            """
            SELECT * FROM pending_requests
            WHERE agent_id = ? AND checkpoint_id = ? AND request_type = 'USER_INPUT'
              AND status = 'ANSWERED'
            ORDER BY resolved_at DESC LIMIT 1
            """,
            (agent_id, checkpoint_id),
        )
        row = await cur.fetchone()
        if row is None:
            return None
        import json

        payload = json.loads(row["payload_json"])
        resolution = json.loads(row["resolution_json"] or "{}")
        return str(payload.get("tool_call_id", "")), str(resolution.get("answer", ""))

    async def _collect_dependency_summary(
        self, session_id: str, pending_calls: list[dict[str, Any]]
    ) -> str:
        awaited_ids: list[str] = []
        if pending_calls:
            awaited_ids = list(pending_calls[0].get("awaited_agent_ids") or [])
        lines: list[str] = []
        for aid in awaited_ids:
            sub = await self._store.get_agent(aid)
            if sub is None:
                continue
            wt = await self._store.get_worktree_by_agent(aid)
            sub_cp = await self._store.get_latest_checkpoint(aid)
            final_msg = ""
            if sub_cp and sub_cp.messages_ref:
                for m in reversed(sub_cp.messages_ref):
                    if m.get("role") == "assistant" and m.get("content"):
                        final_msg = str(m["content"])[:500]
                        break
            wt_note = (
                f" | worktree={wt.worktree_id} status={wt.status.value} branch={wt.branch_name} stats={wt.diff_stats}"
                if wt
                else ""
            )
            err_note = f" | error={sub.error_message}" if sub.error_message else ""
            lines.append(
                f"- subagent {sub.name} ({sub.agent_id}): state={sub.state.value}{wt_note}{err_note}\n  output: {final_msg}"
            )
        return "\n".join(lines) or "All awaited subagents completed."

    @staticmethod
    def _messages_to_canonical(messages: list[dict[str, Any]]) -> list[CanonicalMessage]:
        out: list[CanonicalMessage] = []
        for m in messages:
            role = m.get("role", "user")
            if role == "assistant":
                tcs = [ToolCallIntent.model_validate(tc) for tc in (m.get("tool_calls") or [])]
                out.append(
                    CanonicalMessage(
                        role="assistant",
                        content=str(m.get("content", "")),
                        reasoning=str(m.get("reasoning", "")),
                        tool_calls=tcs,
                    )
                )
            elif role == "tool":
                out.append(
                    CanonicalMessage(
                        role="tool",
                        content=str(m.get("content", "")),
                        tool_call_id=m.get("tool_call_id"),
                        tool_name=m.get("tool_name"),
                        tool_output_id=m.get("tool_output_id"),
                        is_error=bool(m.get("is_error", False)),
                    )
                )
            else:
                out.append(CanonicalMessage(role="user", content=str(m.get("content", ""))))
        return out
