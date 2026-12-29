"""Lifecycle Hooks (PreToolUse, PostToolUse, SubagentStart, SubagentStop, OnCompaction)."""

from __future__ import annotations

import asyncio
import fnmatch
import json
import sys
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from harness_lite.config.settings import HookConfig

AsyncHookCallback = Callable[[dict[str, Any]], Awaitable[dict[str, Any] | None]]


@dataclass
class HookResult:
    allowed: bool = True
    reason: str = ""
    annotations: list[str] = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        if self.annotations is None:
            self.annotations = []


class HookManager:
    """Runs config-driven shell hooks (JSON stdin, exit code 2 = deny) and Python async hooks."""

    def __init__(self, shell_hooks: list[HookConfig] | None = None) -> None:
        self._shell_hooks: list[HookConfig] = list(shell_hooks or [])
        self._py_hooks: dict[str, list[tuple[str, AsyncHookCallback]]] = {}

    def register_python_hook(
        self,
        event: str,
        callback: AsyncHookCallback,
        *,
        tool_pattern: str = "*",
    ) -> None:
        self._py_hooks.setdefault(event, []).append((tool_pattern, callback))

    async def run(
        self,
        event: str,
        payload: dict[str, Any],
        *,
        tool_name: str = "*",
    ) -> HookResult:
        annotations: list[str] = []

        # 1. Programmatic Python async hooks
        for pattern, cb in self._py_hooks.get(event, []):
            if tool_name != "*" and not fnmatch.fnmatch(tool_name, pattern):
                continue
            res = await cb(payload)
            if isinstance(res, dict):
                if res.get("allow") is False or res.get("deny") is True:
                    return HookResult(
                        allowed=False,
                        reason=str(res.get("reason", f"Denied by Python {event} hook")),
                        annotations=annotations,
                    )
                if res.get("annotation"):
                    annotations.append(str(res["annotation"]))

        # 2. Config-driven cross-platform shell hooks
        stdin_bytes = json.dumps(payload, default=str).encode("utf-8")
        for cfg in self._shell_hooks:
            if cfg.event != event:
                continue
            if tool_name != "*" and not fnmatch.fnmatch(tool_name, cfg.tool_pattern):
                continue
            proc = await asyncio.create_subprocess_shell(
                cfg.command,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                stdout, stderr = await asyncio.wait_for(
                    proc.communicate(input=stdin_bytes),
                    timeout=cfg.timeout_s,
                )
            except asyncio.TimeoutError:
                proc.kill()
                await proc.wait()
                annotations.append(f"{event} hook timed out after {cfg.timeout_s}s: {cfg.command}")
                continue

            out_text = stdout.decode("utf-8", errors="replace").strip()
            err_text = stderr.decode("utf-8", errors="replace").strip()
            if proc.returncode == 2:
                return HookResult(
                    allowed=False,
                    reason=err_text or out_text or f"Denied by {event} hook ({cfg.command})",
                    annotations=annotations,
                )
            if out_text:
                annotations.append(out_text)

        return HookResult(allowed=True, annotations=annotations)
