"""Host execution sandbox (`none`) with OS-safe process-group termination."""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import anyio

from harness_lite.tools.sandboxes.base import SandboxHealth, ShellExecutionResult


async def _kill_process_tree(proc: asyncio.subprocess.Process) -> None:
    if proc.returncode is not None:
        return
    try:
        if sys.platform == "win32":
            # Kill entire child process tree cleanly on Windows
            killer = await asyncio.create_subprocess_exec(
                "taskkill",
                "/T",
                "/F",
                "/PID",
                str(proc.pid),
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            await killer.wait()
        else:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
    except (ProcessLookupError, PermissionError, OSError):
        try:
            proc.kill()
        except ProcessLookupError:
            pass
    try:
        await asyncio.wait_for(proc.wait(), timeout=3.0)
    except Exception:
        pass


class NoneSandbox:
    name = "none"

    async def health_check(self) -> SandboxHealth:
        return SandboxHealth(
            backend="none",
            healthy=True,
            host_warning=True,
            message=(
                "WARNING: Sandbox is disabled (--sandbox none). Shell commands execute directly on the host machine. "
                "Use --sandbox docker or --sandbox microvm for isolation."
            ),
        )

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
        run_env = dict(os.environ)
        if env:
            run_env.update(env)

        kwargs: dict[str, object] = {
            "cwd": str(cwd),
            "env": run_env,
            "stdout": asyncio.subprocess.PIPE,
            "stderr": asyncio.subprocess.PIPE,
        }
        if sys.platform == "win32":
            kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
        else:
            kwargs["start_new_session"] = True

        proc = await asyncio.create_subprocess_shell(command, **kwargs)  # type: ignore[arg-type]
        try:
            if timeout_s is not None:
                stdout_b, stderr_b = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
            else:
                stdout_b, stderr_b = await proc.communicate()
            dur = int((time.monotonic() - t0) * 1000)
            return ShellExecutionResult(
                exit_code=int(proc.returncode or 0),
                stdout=stdout_b.decode("utf-8", errors="replace"),
                stderr=stderr_b.decode("utf-8", errors="replace"),
                duration_ms=dur,
            )
        except asyncio.TimeoutError:
            await _kill_process_tree(proc)
            dur = int((time.monotonic() - t0) * 1000)
            return ShellExecutionResult(
                exit_code=124,
                stdout="",
                stderr=f"Command timed out after {timeout_s}s",
                timed_out=True,
                duration_ms=dur,
            )
        except BaseException:
            with anyio.CancelScope(shield=True):
                await _kill_process_tree(proc)
            raise

    async def teardown(self) -> None:
        return None
