"""Anthropic Messages API streaming adapter (prompt caching + thinking + tool use)."""

from __future__ import annotations

import json
import os
from typing import Any, AsyncIterator

import anyio
import httpx

from harness_lite.config.models_catalog import ModelSpec
from harness_lite.domain.errors import ContextOverflowError, ProviderError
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


class AnthropicProvider:
    name = "anthropic"

    def __init__(
        self,
        *,
        env: dict[str, str] | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._env = env if env is not None else dict(os.environ)
        self._http_client = http_client

    def _build_payload(
        self,
        model: ModelSpec,
        system_blocks: list[SystemBlock],
        messages: list[CanonicalMessage],
        tools: list[ToolSchema],
    ) -> dict[str, Any]:
        sys_payload: list[dict[str, Any]] = []
        for blk in system_blocks:
            item: dict[str, Any] = {"type": "text", "text": blk.text}
            if blk.cacheable:
                item["cache_control"] = {"type": "ephemeral"}
            sys_payload.append(item)

        anth_messages: list[dict[str, Any]] = []
        for msg in messages:
            if msg.role == "user":
                anth_messages.append({"role": "user", "content": msg.content})
            elif msg.role == "assistant":
                blocks: list[dict[str, Any]] = []
                if msg.content:
                    blocks.append({"type": "text", "text": msg.content})
                for tc in msg.tool_calls:
                    blocks.append(
                        {
                            "type": "tool_use",
                            "id": tc.tool_call_id,
                            "name": tc.name,
                            "input": tc.arguments,
                        }
                    )
                anth_messages.append({"role": "assistant", "content": blocks or [{"type": "text", "text": ""}]})
            elif msg.role == "tool":
                tr_block = {
                    "type": "tool_result",
                    "tool_use_id": msg.tool_call_id or "",
                    "content": msg.content,
                    "is_error": msg.is_error,
                }
                # Anthropic requires consecutive tool_results to be merged into one user turn
                if (
                    anth_messages
                    and anth_messages[-1]["role"] == "user"
                    and isinstance(anth_messages[-1]["content"], list)
                ):
                    anth_messages[-1]["content"].append(tr_block)
                else:
                    anth_messages.append({"role": "user", "content": [tr_block]})

        anth_tools: list[dict[str, Any]] = []
        for idx, t in enumerate(tools):
            tdef: dict[str, Any] = {
                "name": t.name,
                "description": t.description,
                "input_schema": t.input_schema,
            }
            if idx == len(tools) - 1:
                tdef["cache_control"] = {"type": "ephemeral"}
            anth_tools.append(tdef)

        payload: dict[str, Any] = {
            "model": model.model_id,
            "max_tokens": 8192,
            "stream": True,
            "messages": anth_messages,
        }
        if sys_payload:
            payload["system"] = sys_payload
        if anth_tools:
            payload["tools"] = anth_tools
        return payload

    async def stream_turn(
        self,
        *,
        model: ModelSpec,
        system_blocks: list[SystemBlock],
        messages: list[CanonicalMessage],
        tools: list[ToolSchema],
        cancel_scope: anyio.CancelScope | None = None,
    ) -> AsyncIterator[StreamChunk]:
        api_key = model.resolve_api_key(self._env)
        if not api_key:
            raise ProviderError(
                f"Missing API key for Anthropic model {model.model_id!r} "
                f"(expected env var {model.api_key_env or 'ANTHROPIC_API_KEY'})."
            )
        base = (model.base_url or "https://api.anthropic.com").rstrip("/")
        url = f"{base}/v1/messages" if not base.endswith("/v1") else f"{base}/messages"
        headers = {
            "x-api-key": api_key,
            "anthropic-version": "2023-06-01",
            "content-type": "application/json",
            **model.headers,
        }
        payload = self._build_payload(model, system_blocks, messages, tools)

        owns = self._http_client is None
        client = self._http_client or httpx.AsyncClient(timeout=httpx.Timeout(120.0, connect=15.0))
        try:
            async with client.stream("POST", url, headers=headers, json=payload) as resp:
                if resp.status_code >= 400:
                    body = (await resp.aread()).decode("utf-8", errors="replace")
                    if "prompt is too long" in body.lower() or "context_length" in body.lower():
                        raise ContextOverflowError(
                            f"Context length exceeded on {model.ref}: {body}. Run /compact to free context."
                        )
                    raise ProviderError(f"Anthropic API error ({resp.status_code}): {body}")

                tool_idx = -1
                block_to_tool_idx: dict[int, int] = {}
                in_tokens = 0
                out_tokens = 0
                cache_read = 0
                cache_write = 0

                async for line in resp.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    raw = line[5:].strip()
                    if not raw or raw == "[DONE]":
                        continue
                    ev = json.loads(raw)
                    etype = ev.get("type")
                    if etype == "message_start":
                        usage = (ev.get("message") or {}).get("usage") or {}
                        in_tokens = int(usage.get("input_tokens") or 0)
                        cache_read = int(usage.get("cache_read_input_tokens") or 0)
                        cache_write = int(usage.get("cache_creation_input_tokens") or 0)
                    elif etype == "content_block_start":
                        cidx = int(ev.get("index", 0))
                        blk = ev.get("content_block") or {}
                        if blk.get("type") == "tool_use":
                            tool_idx += 1
                            block_to_tool_idx[cidx] = tool_idx
                            yield ToolCallDelta(
                                call_index=tool_idx,
                                tool_call_id=str(blk.get("id", f"call_{tool_idx}")),
                                name=str(blk.get("name", "")),
                            )
                    elif etype == "content_block_delta":
                        cidx = int(ev.get("index", 0))
                        delta = ev.get("delta") or {}
                        dtype = delta.get("type")
                        if dtype == "text_delta" and delta.get("text"):
                            yield TextDelta(text=str(delta["text"]))
                        elif dtype == "thinking_delta" and delta.get("thinking"):
                            yield ReasoningDelta(text=str(delta["thinking"]))
                        elif dtype == "input_json_delta" and delta.get("partial_json"):
                            tidx = block_to_tool_idx.get(cidx, max(0, tool_idx))
                            yield ToolCallDelta(
                                call_index=tidx,
                                arguments_delta=str(delta["partial_json"]),
                            )
                    elif etype == "message_delta":
                        usage = ev.get("usage") or {}
                        if usage.get("output_tokens"):
                            out_tokens = int(usage["output_tokens"])
                        finish = (ev.get("delta") or {}).get("stop_reason")
                        yield UsageChunk(
                            input_tokens=in_tokens,
                            output_tokens=out_tokens,
                            cache_read_tokens=cache_read,
                            cache_write_tokens=cache_write,
                            finish_reason=finish,
                        )
        finally:
            if owns:
                await client.aclose()
