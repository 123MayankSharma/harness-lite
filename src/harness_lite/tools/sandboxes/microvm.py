"""Pluggable MicroVM sandbox (firecracker / e2b / custom JSON-stdio runner)."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from pathlib import Path

import anyio

from harness_lite.tools.sandboxes.base import SandboxHealth, ShellExecutionResult


class MicroVMSandbox:
    name = "microvm"

    def __init__(
        self,
        *,
        workspace_root: Path,
        provider: str = "firecracker",
        custom_command: str | None = None,
    ) -> None:
        self._workspace_root = workspace_root.resolve()
        self._provider = provider
        self._custom_command = custom_command

    async def health_check(self) -> SandboxHealth:
        if self._provider == "firecracker":
            if sys.platform != "linux" or not Path("/dev/kvm").exists():
                remediation = (
                    "Firecracker requires Linux or WSL2 with /dev/kvm enabled. "
                    "On Windows/macOS, use `--sandbox docker` or `--microvm-provider e2b|custom`. "
                    "WARNING: falling back to `--sandbox none` executes commands directly on the host."
                )
                return SandboxHealth(
                    backend="microvm:firecracker",
                    healthy=False,
                    message="Firecracker KVM device (/dev/kvm) unavailable on this platform.",
                    remediation=remediation,
                )
            return SandboxHealth(backend="microvm:firecracker", healthy=True, message="Firecracker KVM ready.")
        if self._provider == "e2b":
            if not os.environ.get("E2B_API_KEY"):
                return SandboxHealth(
                    backend="microvm:e2b",
                    healthy=False,
                    message="E2B_API_KEY is not set.",
                    remediation=(
                        "Export E2B_API_KEY or switch to `--sandbox docker`. "
                        "WARNING: `--sandbox none` runs commands directly on host."
                    ),
                )
            return SandboxHealth(backend="microvm:e2b", healthy=True, message="E2B microVM configured.")
        if self._provider == "custom":
            if not self._custom_command:
                return SandboxHealth(
                    backend="microvm:custom",
                    healthy=False,
                    message="No microvm_custom_command configured.",
                    remediation="Configure `microvm_custom_command` in config.toml.",
                )
            return SandboxHealth(backend="microvm:custom", healthy=True, message="Custom JSON-stdio microVM ready.")
        return SandboxHealth(backend=f"microvm:{self._provider}", healthy=False, message="Unknown microVM provider.")

    async def run_command(
        self,
        command: str,
        *,
        cwd: Path,
        env: dict[str, str] | None = None,
        timeout_s: float | None = 120.0,
        cancel_scope: anyio.CancelScope | None = None,
    ) -> ShellExecutionResult:
        t0 = time.monotonic()
        if self._provider == "custom" and self._custom_command:
            payload = json.dumps({"command": command, "cwd": str(cwd), "timeout_s": timeout_s}).encode("utf-8")
            proc = await asyncio.create_subprocess_shell(
                self._custom_command,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout_b, stderr_b = await asyncio.wait_for(proc.communicate(payload), timeout=timeout_s)
            dur = int((time.monotonic() - t0) * 1000)
            try:
                res = json.loads(stdout_b.decode("utf-8"))
                return ShellExecutionResult(
                    exit_code=int(res.get("exit_code", proc.returncode or 0)),
                    stdout=str(res.get("stdout", "")),
                    stderr=str(res.get("stderr", "")),
                    duration_ms=dur,
                )
            except json.JSONDecodeError:
                return ShellExecutionResult(
                    exit_code=int(proc.returncode or 1),
                    stdout=stdout_b.decode("utf-8", errors="replace"),
                    stderr=stderr_b.decode("utf-8", errors="replace"),
                    duration_ms=dur,
                )

        health = await self.health_check()
        return ShellExecutionResult(
            exit_code=1,
            stdout="",
            stderr=f"{health.message} {health.remediation}".strip(),
            duration_ms=int((time.monotonic() - t0) * 1000),
        )

    async def teardown(self) -> None:
        return None
