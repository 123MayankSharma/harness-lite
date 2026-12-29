"""Pluggable sandbox backends (none, docker, microvm) with cross-platform process cleanup."""

from harness_lite.tools.sandboxes.base import SandboxBackend, SandboxHealth, ShellExecutionResult, create_sandbox
from harness_lite.tools.sandboxes.docker import DockerSandbox
from harness_lite.tools.sandboxes.microvm import MicroVMSandbox
from harness_lite.tools.sandboxes.none import NoneSandbox

__all__ = [
    "DockerSandbox",
    "MicroVMSandbox",
    "NoneSandbox",
    "SandboxBackend",
    "SandboxHealth",
    "ShellExecutionResult",
    "create_sandbox",
]
