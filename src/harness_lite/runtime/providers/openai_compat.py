"""OpenAI and OpenAI-Compatible (Ollama/vLLM/LM Studio/OpenRouter) streaming adapters."""

from __future__ import annotations

import json
import os
from typing import Any, AsyncIterator

import anyio
import httpx

from harness_lite.config.models_catalog import ModelSpec, is_loopback_url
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


class OpenAICompatProvider:
    name = "openai-compat"

    def __init__(
        self,
        *,
        env: dict[str, str] | None = None,
        http_client: httpx.AsyncClient | None = None,
        default_base_url: str = "https://api.openai.com/v1",
    ) -> None:
        self._env = env if env is not None else dict(os.environ)
        self._http_client = http_client
        self._default_base_url = default_base_url

    def _build_payload(
        self,
        model: ModelSpec,
        system_blocks: list[SystemBlock],
        messages: list[CanonicalMessage],
        tools: list[ToolSchema],
    ) -> dict[str, Any]:
        oai_messages: list[dict[str, Any]] = []
        if system_blocks:
            oai_messages.append(
                {"role": "system", "content": "\n\n".join(b.text for b in system_blocks if b.text)}
            )
        for msg in messages:
            if msg.role == "user":
                oai_messages.append({"role": "user", "content": msg.content})
            elif msg.role == "assistant":
                entry: dict[str, Any] = {"role": "assistant", "content": msg.content or None}
                if msg.tool_calls:
                    entry["tool_calls"] = [
                        {
                            "id": tc.tool_call_id,
                            "type": "function",
                            "function": {
                                "name": tc.name,
                                "arguments": json.dumps(tc.arguments),
                            },
                        }
                        for tc in msg.tool_calls
                    ]
                oai_messages.append(entry)
            elif msg.role == "tool":
                oai_messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": msg.tool_call_id or "",
                        "content": msg.content,
                    }
                )

        payload: dict[str, Any] = {
            "model": model.model_id,
            "messages": oai_messages,
            "stream": True,
            "stream_options": {"include_usage": True},
        }
        if tools:
            payload["tools"] = [
                {
                    "type": "function",
                    "function": {
                        "name": t.name,
                        "description": t.description,
                        "parameters": t.input_schema,
                    },
                }
                for t in tools
            ]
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
        base = (model.base_url or self._default_base_url).rstrip("/")
        url = (
            f"{base}/chat/completions"
            if base.endswith("/v1")
            else f"{base}/v1/chat/completions"
        )
        api_key = model.resolve_api_key(self._env)
        if not api_key and not is_loopback_url(base):
            raise ProviderError(
                f"Missing API key for endpoint {model.endpoint_name!r} ({base}). "
                f"Expected env var: {model.api_key_env or 'OPENAI_API_KEY / HARNESS_API_KEY'}."
            )

        headers: dict[str, str] = {"Content-Type": "application/json", **model.headers}
        if api_key and "Authorization" not in headers:
            headers["Authorization"] = f"Bearer {api_key}"

        payload = self._build_payload(model, system_blocks, messages, tools)
        owns = self._http_client is None
        client = self._http_client or httpx.AsyncClient(timeout=httpx.Timeout(120.0, connect=15.0))
        try:
            async with client.stream("POST", url, headers=headers, json=payload) as resp:
                if resp.status_code >= 400:
                    body = (await resp.aread()).decode("utf-8", errors="replace")
                    low = body.lower()
                    if any(
                        needle in low
                        for needle in (
                            "context_length_exceeded",
                            "maximum context length",
                            "longer than the context length",
                            "prompt is too long",
                            "exceeds the context",
                            "context window",
                        )
                    ):
                        raise ContextOverflowError(
                            f"Context length exceeded on {model.ref}: {body}. "
                            "Run /compact, increase the local server context length (e.g. Ollama Settings / OLLAMA_CONTEXT_LENGTH=16384), "
                            f"or configure [model_overrides.\"{model.model_id}\"] context_window in config.toml."
                        )
                    raise ProviderError(f"OpenAI-compat API error ({resp.status_code}): {body}")

                finish_reason: str | None = None
                async for line in resp.aiter_lines():
                    if not line.startswith("data:"):
                        continue
                    raw = line[5:].strip()
                    if not raw or raw == "[DONE]":
                        continue
                    ev = json.loads(raw)
                    usage = ev.get("usage")
                    if usage:
                        yield UsageChunk(
                            input_tokens=int(usage.get("prompt_tokens") or 0),
                            output_tokens=int(usage.get("completion_tokens") or 0),
                            finish_reason=finish_reason,
                        )
                    choices = ev.get("choices") or []
                    if not choices:
                        continue
                    ch = choices[0]
                    if ch.get("finish_reason"):
                        finish_reason = str(ch["finish_reason"])
                    delta = ch.get("delta") or {}
                    # Supports Ollama / Qwen3 / DeepSeek / vLLM reasoning_content & reasoning fields
                    reasoning = delta.get("reasoning_content") or delta.get("reasoning")
                    if reasoning:
                        yield ReasoningDelta(text=str(reasoning))
                    if delta.get("content"):
                        yield TextDelta(text=str(delta["content"]))
                    for tc in delta.get("tool_calls") or []:
                        idx = int(tc.get("index", 0))
                        fn = tc.get("function") or {}
                        yield ToolCallDelta(
                            call_index=idx,
                            tool_call_id=tc.get("id"),
                            name=fn.get("name"),
                            arguments_delta=str(fn.get("arguments") or ""),
                        )
        finally:
            if owns:
                await client.aclose()


class OpenAIProvider(OpenAICompatProvider):
    name = "openai"

    def __init__(
        self,
        *,
        env: dict[str, str] | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        super().__init__(
            env=env,
            http_client=http_client,
            default_base_url="https://api.openai.com/v1",
        )
