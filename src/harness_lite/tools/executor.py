"""Idempotent ToolExecutor with truncation, separate tool_outputs persistence, and PostToolUse hooks."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import anyio

from harness_lite.domain.errors import ToolValidationError
from harness_lite.domain.models import (
    PermissionScope,
    ToolCallBinding,
    ToolOutputRecord,
    ToolOutputStatus,
    new_id,
)
from harness_lite.observability.logging import get_logger, log_event
from harness_lite.runtime.agent_runtime import ToolRunResult

_logger = get_logger("tools.executor")
from harness_lite.runtime.hooks import HookManager
from harness_lite.runtime.providers.base import ToolSchema
from harness_lite.storage.idempotency import IdempotencyLedger
from harness_lite.storage.sqlite_store import SqliteStateStore
from harness_lite.tools.registry import ToolRegistry

MAX_INLINE_RAW_BYTES = 256 * 1024  # 256 KiB inline in SQLite tool_outputs; larger spooled if persistent


@dataclass
class ToolHandlerResponse:
    output_text: str
    status: ToolOutputStatus = ToolOutputStatus.OK
    exit_code: int | None = None
    content_type: str = "text/plain"
    suspended_for_dependencies: list[str] = field(default_factory=list)
    wait_mode: str = "ALL"
    truncation_strategy: str = "head_tail"  # head_tail | head_only


def truncate_output(
    text: str,
    *,
    max_chars: int = 24_000,
    max_lines: int = 400,
    strategy: str = "head_tail",
    tool_output_id: str = "",
) -> tuple[str, bool]:
    """Bounded tool output truncation: 60%/40% head+tail for shell/grep, head+hint for read_file."""
    lines = text.splitlines()
    if len(text) <= max_chars and len(lines) <= max_lines:
        return text, False

    if strategy == "head_only":
        kept_lines = lines[:max_lines]
        joined = "\n".join(kept_lines)
        if len(joined) > max_chars:
            joined = joined[:max_chars]
        hint = (
            f"\n... [truncated: showing first {len(kept_lines)} of {len(lines)} lines; "
            f"use start_line/end_line or inspect tool_output_id={tool_output_id}]"
        )
        return joined + hint, True

    # 60% head / 40% tail
    if len(lines) > max_lines:
        head_n = max(1, int(max_lines * 0.6))
        tail_n = max(1, max_lines - head_n)
        omitted = len(lines) - head_n - tail_n
        combined = (
            "\n".join(lines[:head_n])
            + f"\n... [{omitted} lines truncated · tool_output_id={tool_output_id}] ...\n"
            + "\n".join(lines[-tail_n:])
        )
        if len(combined) <= max_chars:
            return combined, True
        text = combined

    head_c = max(1, int(max_chars * 0.6))
    tail_c = max(1, max_chars - head_c)
    omitted_c = len(text) - head_c - tail_c
    return (
        text[:head_c]
        + f"\n... [{omitted_c} chars truncated · tool_output_id={tool_output_id}] ...\n"
        + text[-tail_c:],
        True,
    )


class ToolExecutor:
    """Executes validated, authorized tool calls idempotently and stores outputs in `tool_outputs`."""

    def __init__(
        self,
        *,
        registry: ToolRegistry,
        store: SqliteStateStore,
        hooks: HookManager | None = None,
        artifacts_dir: Path | None = None,
        in_memory: bool = False,
        max_chars: int = 24_000,
        max_lines: int = 400,
    ) -> None:
        self._registry = registry
        self._store = store
        self._ledger = IdempotencyLedger(store)
        self._hooks = hooks or HookManager()
        self._artifacts_dir = artifacts_dir
        self._in_memory = in_memory
        self._max_chars = max_chars
        self._max_lines = max_lines

    def list_schemas(self, scope: PermissionScope) -> list[ToolSchema]:
        return self._registry.list_schemas(scope)

    async def execute(
        self,
        binding: ToolCallBinding,
        *,
        execution_id: str,
        tool_execution_id: str,
        cancel_scope: anyio.CancelScope,
    ) -> ToolRunResult:
        # 1. Idempotency check: if already COMPLETED for this exact request_id, return persisted output!
        claim = await self._ledger.claim(
            scope="tool_exec",
            request_id=binding.request_id,
            execution_id=execution_id,
        )
        if claim.already_completed and claim.result_ref:
            cached = await self._store.get_tool_output(claim.result_ref)
            if cached is not None:
                return ToolRunResult(output=cached)

        t0 = time.monotonic()
        tool_def = self._registry.get(binding.tool_name)
        if tool_def is None:
            tout = ToolOutputRecord(
                session_id=binding.session_id,
                agent_id=binding.agent_id,
                tool_name=binding.tool_name,
                status=ToolOutputStatus.ERROR,
                summary_text=f"Unknown tool: {binding.tool_name!r}",
            )
            await self._store.save_tool_output(tout)
            await self._ledger.complete(
                scope="tool_exec",
                request_id=binding.request_id,
                result_ref=tout.tool_output_id,
                execution_id=execution_id,
            )
            return ToolRunResult(output=tout)

        # 2. Single Pydantic validation & local-LLM coercion boundary
        try:
            validated_args = self._registry.validate_args(binding.tool_name, binding.arguments)
        except ToolValidationError as exc:
            log_event(
                _logger,
                logging.WARNING,
                "tool_validation_error",
                f"Tool {binding.tool_name} failed schema validation: {exc}",
                tool_name=binding.tool_name,
                request_id=binding.request_id,
            )
            tout = ToolOutputRecord(
                session_id=binding.session_id,
                agent_id=binding.agent_id,
                tool_name=binding.tool_name,
                status=ToolOutputStatus.ERROR,
                summary_text=str(exc),
                duration_ms=int((time.monotonic() - t0) * 1000),
            )
            await self._store.save_tool_output(tout)
            await self._ledger.complete(
                scope="tool_exec",
                request_id=binding.request_id,
                result_ref=tout.tool_output_id,
                execution_id=execution_id,
            )
            return ToolRunResult(output=tout)

        # 3. Execute handler
        try:
            raw_res = await tool_def.handler(
                validated_args,
                binding=binding,
                cancel_scope=cancel_scope,
            )
        except BaseException as exc:
            if isinstance(exc, anyio.get_cancelled_exc_class()):
                await self._ledger.fail(
                    scope="tool_exec", request_id=binding.request_id, execution_id=execution_id
                )
                raise
            dur = int((time.monotonic() - t0) * 1000)
            log_event(
                _logger,
                logging.ERROR,
                "tool_handler_exception",
                f"Tool {binding.tool_name} raised {type(exc).__name__}: {exc}",
                exc_info=True,
                tool_name=binding.tool_name,
                request_id=binding.request_id,
                duration_ms=dur,
            )
            tout = ToolOutputRecord(
                session_id=binding.session_id,
                agent_id=binding.agent_id,
                tool_name=binding.tool_name,
                status=ToolOutputStatus.ERROR,
                summary_text=f"Tool {binding.tool_name} raised {type(exc).__name__}: {exc}",
                duration_ms=dur,
            )
            await self._store.save_tool_output(tout)
            await self._ledger.complete(
                scope="tool_exec",
                request_id=binding.request_id,
                result_ref=tout.tool_output_id,
                execution_id=execution_id,
            )
            return ToolRunResult(output=tout)

        if isinstance(raw_res, ToolHandlerResponse):
            resp = raw_res
        else:
            resp = ToolHandlerResponse(output_text=str(raw_res))

        dur = int((time.monotonic() - t0) * 1000)
        tout_id = new_id("tout")
        summary, truncated = truncate_output(
            resp.output_text,
            max_chars=self._max_chars,
            max_lines=self._max_lines,
            strategy=resp.truncation_strategy,
            tool_output_id=tout_id,
        )

        # 4. Separate tool_outputs storage + artifact spooling (NEVER writes to disk in --in-memory!)
        raw_bytes = resp.output_text.encode("utf-8")
        artifact_path: str | None = None
        inline_raw: str | None = resp.output_text
        if len(raw_bytes) > MAX_INLINE_RAW_BYTES:
            if not self._in_memory and self._artifacts_dir is not None:
                self._artifacts_dir.mkdir(parents=True, exist_ok=True)
                spool_file = self._artifacts_dir / f"{tout_id}.txt"
                spool_file.write_bytes(raw_bytes)
                artifact_path = str(spool_file)
                inline_raw = None
            else:
                # In-memory cap prevents unbounded RAM growth while writing 0 bytes to disk
                inline_raw = resp.output_text[:MAX_INLINE_RAW_BYTES]

        tout = ToolOutputRecord(
            tool_output_id=tout_id,
            session_id=binding.session_id,
            agent_id=binding.agent_id,
            tool_name=binding.tool_name,
            status=resp.status,
            exit_code=resp.exit_code,
            content_type=resp.content_type,
            summary_text=summary,
            raw_output=inline_raw,
            artifact_path=artifact_path,
            byte_size=len(raw_bytes),
            line_count=resp.output_text.count("\n") + 1 if resp.output_text else 0,
            truncated=truncated,
            duration_ms=dur,
        )

        # If suspending for subagent dependencies, wait until completion before marking idempotency done
        if resp.suspended_for_dependencies:
            await self._ledger.fail(
                scope="tool_exec", request_id=binding.request_id, execution_id=execution_id
            )
            return ToolRunResult(
                output=tout,
                suspended_for_dependencies=resp.suspended_for_dependencies,
                wait_mode=resp.wait_mode,
            )

        await self._store.save_tool_output(tout)
        await self._ledger.complete(
            scope="tool_exec",
            request_id=binding.request_id,
            result_ref=tout.tool_output_id,
            execution_id=execution_id,
        )

        # 5. PostToolUse lifecycle hooks
        await self._hooks.run(
            "PostToolUse",
            {
                "agent_id": binding.agent_id,
                "session_id": binding.session_id,
                "request_id": binding.request_id,
                "tool_name": binding.tool_name,
                "tool_output_id": tout.tool_output_id,
                "status": tout.status.value,
                "duration_ms": dur,
            },
            tool_name=binding.tool_name,
        )
        return ToolRunResult(output=tout)
