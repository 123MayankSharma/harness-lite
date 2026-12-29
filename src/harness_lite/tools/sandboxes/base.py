"""SandboxBackend protocol and factory."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

import anyio

from harness_lite.domain.errors import ConfigurationError


@dataclass(frozen=True)
class SandboxHealth:
    backend: str
    healthy: bool
    message: str
    remediation: str = ""
    host_warning: bool = False


@dataclass(frozen=True)
class ShellExecutionResult:
    exit_code: int
    stdout: str
    stderr: str
    timed_out: bool = False
    cancelled: bool = False
    duration_ms: int = 0

    @property
    def combined_output(self) -> str:
        parts: list[str] = []
        if self.stdout:
            parts.append(self.stdout)
        if self.stderr:
            parts.append(f"[stderr]\n{self.stderr}" if self.stdout else self.stderr)
        return "\n".join(parts)


class SandboxBackend(Protocol):
    name: str

    async def health_check(self) -> SandboxHealth: ...

    async def run_command(
        self,
        command: str,
        *,
        cwd: Path,
        env: dict[str, str] | None = None,
        timeout_s: float | None = 120.0,
        cancel_scope: anyio.CancelScope | None = None,
    ) -> ShellExecutionResult: ...

    async def teardown(self) -> None: ...


def create_sandbox(
    kind: str,
    *,
    workspace_root: Path,
    microvm_provider: str = "firecracker",
    microvm_custom_command: str | None = None,
) -> SandboxBackend:
    if kind == "none":
        from harness_lite.tools.sandboxes.none import NoneSandbox

        return NoneSandbox()
    if kind == "docker":
        from harness_lite.tools.sandboxes.docker import DockerSandbox

        return DockerSandbox(workspace_root=workspace_root)
    if kind == "microvm":
        from harness_lite.tools.sandboxes.microvm import MicroVMSandbox

        return MicroVMSandbox(
            workspace_root=workspace_root,
            provider=microvm_provider,
            custom_command=microvm_custom_command,
        )
    raise ConfigurationError(f"Unknown sandbox backend {kind!r}; expected 'none', 'docker', or 'microvm'")
