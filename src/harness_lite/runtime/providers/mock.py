"""Deterministic scripted MockProvider for unit, integration, and crash-recovery tests."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Callable

import anyio

from harness_lite.config.models_catalog import ModelSpec
from harness_lite.runtime.providers.base import (
    CanonicalMessage,
    ReasoningDelta,
    StreamChunk,
    SystemBlock,
    TextDelta,
    ToolCallDelta,
    ToolSchema,
    UsageChunk,
)


@dataclass
class ScriptedTurn:
    text: str = ""
    reasoning: str = ""
    tool_calls: list[dict[str, Any]] = field(default_factory=list)
    input_tokens: int = 120
    output_tokens: int = 40
    delay_per_chunk_s: float = 0.0
    error: Exception | None = None
    finish_reason: str = "stop"


class MockProvider:
    name = "mock"

    def __init__(
        self,
        turns: list[ScriptedTurn] | None = None,
        *,
        responder: Callable[[list[CanonicalMessage], list[ToolSchema]], ScriptedTurn] | None = None,
    ) -> None:
        self._turns: list[ScriptedTurn] = list(turns or [])
        self._responder = responder
        self.recorded_calls: list[dict[str, Any]] = []

    def push_turn(self, turn: ScriptedTurn) -> None:
        self._turns.append(turn)

    async def stream_turn(
        self,
        *,
        model: ModelSpec,
        system_blocks: list[SystemBlock],
        messages: list[CanonicalMessage],
        tools: list[ToolSchema],
        cancel_scope: anyio.CancelScope | None = None,
    ) -> AsyncIterator[StreamChunk]:
        self.recorded_calls.append(
            {
                "model": model.ref,
                "system_blocks": list(system_blocks),
                "messages": list(messages),
                "tools": [t.name for t in tools],
            }
        )
        if self._responder is not None:
            turn = self._responder(messages, tools)
        elif self._turns:
            turn = self._turns.pop(0)
        else:
            turn = ScriptedTurn(text="Done.")

        if turn.error is not None:
            raise turn.error

        if turn.reasoning:
            for ch in [turn.reasoning[i : i + 16] for i in range(0, len(turn.reasoning), 16)]:
                if turn.delay_per_chunk_s > 0:
                    await asyncio.sleep(turn.delay_per_chunk_s)
                yield ReasoningDelta(text=ch)

        if turn.text:
            for ch in [turn.text[i : i + 16] for i in range(0, len(turn.text), 16)]:
                if turn.delay_per_chunk_s > 0:
                    await asyncio.sleep(turn.delay_per_chunk_s)
                yield TextDelta(text=ch)

        for idx, tc in enumerate(turn.tool_calls):
            if turn.delay_per_chunk_s > 0:
                await asyncio.sleep(turn.delay_per_chunk_s)
            args_str = (
                tc["raw_arguments"]
                if "raw_arguments" in tc
                else json.dumps(tc.get("arguments", {}))
            )
            yield ToolCallDelta(
                call_index=idx,
                tool_call_id=tc.get("id", f"tc_{len(self.recorded_calls)}_{idx}"),
                name=tc["name"],
                arguments_delta=args_str,
            )

        yield UsageChunk(
            input_tokens=turn.input_tokens,
            output_tokens=turn.output_tokens,
            finish_reason="tool_calls" if turn.tool_calls else turn.finish_reason,
        )
