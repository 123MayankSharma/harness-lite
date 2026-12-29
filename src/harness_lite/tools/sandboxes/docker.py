"""Hardened Docker session container sandbox with platform-aware remediation diagnostics."""

from __future__ import annotations

import asyncio
import shutil
import sys
import time
from pathlib import Path

import anyio

from harness_lite.tools.sandboxes.base import SandboxHealth, ShellExecutionResult


def _docker_remediation() -> str:
    if sys.platform == "win32":
        return (
            "Install or start Docker Desktop for Windows (WSL2 backend). "
            "If you explicitly choose `--sandbox none` as a fallback, WARNING: shell commands will run directly on your host."
        )
    if sys.platform == "darwin":
        return (
            "Start Docker Desktop or Colima (`colima start`). "
            "If you explicitly choose `--sandbox none`, WARNING: shell commands will run directly on your host."
        )
    return (
        "Start the Docker daemon (`sudo systemctl start docker`) and ensure your user is in the `docker` group. "
        "If you explicitly choose `--sandbox none`, WARNING: shell commands will run directly on your host."
    )


class DockerSandbox:
    name = "docker"

    def __init__(self, *, workspace_root: Path, image: str = "python:3.11-slim") -> None:
        self._workspace_root = workspace_root.resolve()
        self._image = image

    async def health_check(self) -> SandboxHealth:
        if not shutil.which("docker"):
            return SandboxHealth(
                backend="docker",
                healthy=False,
                message="Docker CLI not found on PATH.",
                remediation=_docker_remediation(),
            )
        proc = await asyncio.create_subprocess_exec(
            "docker",
            "info",
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
        )
        _, stderr = await proc.communicate()
        if proc.returncode != 0:
            return SandboxHealth(
                backend="docker",
                healthy=False,
                message=f"Docker daemon unreachable: {stderr.decode('utf-8', errors='replace').strip()}",
                remediation=_docker_remediation(),
            )
        return SandboxHealth(backend="docker", healthy=True, message=f"Docker sandbox ready ({self._image})")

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
        bind_root = cwd.resolve()
        args = [
            "docker",
            "run",
            "--rm",
            "--network",
            "none",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges",
            "--pids-limit",
            "256",
            "--memory",
            "2g",
            "--cpus",
            "2",
            "-v",
            f"{bind_root}:/workspace",
            "-w",
            "/workspace",
            self._image,
            "sh",
            "-lc",
            command,
        ]
        proc = await asyncio.create_subprocess_exec(
            *args,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            if timeout_s is not None:
                stdout_b, stderr_b = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
            else:
                stdout_b, stderr_b = await proc.communicate()
            return ShellExecutionResult(
                exit_code=int(proc.returncode or 0),
                stdout=stdout_b.decode("utf-8", errors="replace"),
                stderr=stderr_b.decode("utf-8", errors="replace"),
                duration_ms=int((time.monotonic() - t0) * 1000),
            )
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
            return ShellExecutionResult(
                exit_code=124,
                stdout="",
                stderr=f"Docker command timed out after {timeout_s}s",
                timed_out=True,
                duration_ms=int((time.monotonic() - t0) * 1000),
            )

    async def teardown(self) -> None:
        return None
