"""Normalized provider streaming protocol, canonical messages, and turn accumulator."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Literal, Protocol, Union

import anyio
from pydantic import BaseModel, Field

from harness_lite.config.models_catalog import ModelSpec
from harness_lite.domain.errors import ProviderError
from harness_lite.domain.models import TokenUsage


class SystemBlock(BaseModel):
    text: str
    cacheable: bool = False


class ToolSchema(BaseModel):
    name: str
    description: str
    input_schema: dict[str, Any]


class ToolCallIntent(BaseModel):
    tool_call_id: str
    name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    raw_arguments: str = ""
    parse_error: str | None = None


class CanonicalMessage(BaseModel):
    role: Literal["user", "assistant", "tool"]
    content: str = ""
    reasoning: str = ""
    tool_calls: list[ToolCallIntent] = Field(default_factory=list)
    tool_call_id: str | None = None
    tool_name: str | None = None
    tool_output_id: str | None = None
    is_error: bool = False


@dataclass(frozen=True, slots=True)
class TextDelta:
    text: str


@dataclass(frozen=True, slots=True)
class ReasoningDelta:
    text: str


@dataclass(frozen=True, slots=True)
class ToolCallDelta:
    call_index: int
    tool_call_id: str | None = None
    name: str | None = None
    arguments_delta: str = ""


@dataclass(frozen=True, slots=True)
class UsageChunk:
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0
    finish_reason: str | None = None


StreamChunk = Union[TextDelta, ReasoningDelta, ToolCallDelta, UsageChunk]


@dataclass
class TurnResponse:
    text: str = ""
    reasoning: str = ""
    tool_calls: list[ToolCallIntent] = field(default_factory=list)
    usage: TokenUsage = field(default_factory=TokenUsage)
    finish_reason: str | None = None


class LLMProvider(Protocol):
    name: str

    def stream_turn(
        self,
        *,
        model: ModelSpec,
        system_blocks: list[SystemBlock],
        messages: list[CanonicalMessage],
        tools: list[ToolSchema],
        cancel_scope: anyio.CancelScope | None = None,
    ) -> AsyncIterator[StreamChunk]: ...


def parse_tool_arguments(raw_args: str) -> tuple[dict[str, Any], str | None]:
    """Parse tool arguments safely, returning structured parse_error on malformed local-LLM JSON."""
    stripped = raw_args.strip()
    if not stripped:
        return {}, None
    try:
        parsed = json.loads(stripped)
        if not isinstance(parsed, dict):
            return {}, f"Tool arguments JSON must be an object, got {type(parsed).__name__}"
        return parsed, None
    except json.JSONDecodeError as exc:
        return {}, f"Malformed tool arguments JSON: {exc}"


async def accumulate_stream(
    chunks: AsyncIterator[StreamChunk],
    *,
    model: ModelSpec,
    on_chunk: Any | None = None,
) -> TurnResponse:
    """Fold normalized StreamChunks into a finalized TurnResponse with honest cost estimation."""
    text_parts: list[str] = []
    reasoning_parts: list[str] = []
    pending_calls: dict[int, dict[str, Any]] = {}
    in_tok = 0
    out_tok = 0
    cache_r = 0
    cache_w = 0
    finish_reason: str | None = None

    async for chunk in chunks:
        if on_chunk is not None:
            res = on_chunk(chunk)
            if hasattr(res, "__await__"):
                await res
        if isinstance(chunk, TextDelta):
            text_parts.append(chunk.text)
        elif isinstance(chunk, ReasoningDelta):
            reasoning_parts.append(chunk.text)
        elif isinstance(chunk, ToolCallDelta):
            entry = pending_calls.setdefault(
                chunk.call_index,
                {"id": f"call_{chunk.call_index}", "name": "", "args_parts": []},
            )
            if chunk.tool_call_id:
                entry["id"] = chunk.tool_call_id
            if chunk.name:
                entry["name"] = chunk.name
            if chunk.arguments_delta:
                entry["args_parts"].append(chunk.arguments_delta)
        elif isinstance(chunk, UsageChunk):
            if chunk.input_tokens:
                in_tok = chunk.input_tokens
            if chunk.output_tokens:
                out_tok = chunk.output_tokens
            if chunk.cache_read_tokens:
                cache_r = chunk.cache_read_tokens
            if chunk.cache_write_tokens:
                cache_w = chunk.cache_write_tokens
            if chunk.finish_reason:
                finish_reason = chunk.finish_reason

    tool_calls: list[ToolCallIntent] = []
    for idx in sorted(pending_calls):
        entry = pending_calls[idx]
        raw = "".join(entry["args_parts"])
        args, err = parse_tool_arguments(raw)
        tool_calls.append(
            ToolCallIntent(
                tool_call_id=entry["id"],
                name=entry["name"],
                arguments=args,
                raw_arguments=raw,
                parse_error=err,
            )
        )

    cost_usd, pricing_status = model.estimate_cost(in_tok, out_tok)
    return TurnResponse(
        text="".join(text_parts),
        reasoning="".join(reasoning_parts),
        tool_calls=tool_calls,
        usage=TokenUsage(
            input_tokens=in_tok,
            output_tokens=out_tok,
            cache_read_tokens=cache_r,
            cache_write_tokens=cache_w,
            cost_usd=cost_usd,
            pricing_status=pricing_status,
        ),
        finish_reason=finish_reason,
    )


class ProviderRegistry:
    """Explicit registry mapping provider names to normalized streaming adapters."""

    def __init__(self) -> None:
        self._providers: dict[str, LLMProvider] = {}

    def register(self, name: str, provider: LLMProvider) -> None:
        self._providers[name] = provider

    def get(self, name: str) -> LLMProvider:
        provider = self._providers.get(name)
        if provider is None:
            raise ProviderError(f"No LLM provider registered for {name!r}")
        return provider

    @classmethod
    def default(cls, *, env: dict[str, str] | None = None) -> ProviderRegistry:
        from harness_lite.runtime.providers.anthropic import AnthropicProvider
        from harness_lite.runtime.providers.openai_compat import (
            OpenAICompatProvider,
            OpenAIProvider,
        )

        reg = cls()
        reg.register("anthropic", AnthropicProvider(env=env))
        reg.register("openai", OpenAIProvider(env=env))
        compat = OpenAICompatProvider(env=env)
        reg.register("openai-compat", compat)
        reg.register("ollama", compat)
        return reg
