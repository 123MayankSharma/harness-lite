"""Built-in core toolset: read_file, write_file, edit_file, glob, grep, shell, ask_user, subagent & worktree tools."""

from __future__ import annotations

import asyncio
import fnmatch
import os
import re
import shutil
from pathlib import Path
from typing import Any, Literal, Protocol

import anyio
from pydantic import BaseModel, Field

from harness_lite.config.agents_md import AgentsMdLoader
from harness_lite.domain.models import ToolCallBinding, ToolOutputStatus
from harness_lite.permissions.path_guard import resolve_safe_path
from harness_lite.tools.diff import compute_unified_diff
from harness_lite.tools.executor import ToolHandlerResponse
from harness_lite.tools.registry import ToolDefinition, ToolRegistry
from harness_lite.tools.sandboxes.base import SandboxBackend

DEFAULT_IGNORE_DIRS: frozenset[str] = frozenset(
    {".git", ".venv", "venv", "node_modules", "__pycache__", ".pytest_cache", ".mypy_cache", ".harness-lite"}
)


class OrchestratorToolBridge(Protocol):
    async def spawn_agent(
        self,
        *,
        parent_agent_id: str,
        session_id: str,
        name: str,
        profile: str,
        task: str,
        mode: Literal["sync", "async"],
        model: str | None = None,
    ) -> dict[str, Any]: ...

    async def wait_agent(
        self, *, parent_agent_id: str, agent_ids: list[str], wait_mode: str = "ALL"
    ) -> dict[str, Any]: ...

    async def cancel_agent(self, *, session_id: str, agent_id: str) -> dict[str, Any]: ...

    async def list_agents(self, *, session_id: str) -> dict[str, Any]: ...

    async def merge_worktree(
        self,
        *,
        session_id: str,
        worktree_id: str,
        action: Literal["merge", "discard", "diff", "selective"],
        files: list[str] | None = None,
    ) -> dict[str, Any]: ...


# ------------------------------------------------------------------
# Pydantic Argument Schemas (Single Validation Boundary)
# ------------------------------------------------------------------


class ReadFileArgs(BaseModel):
    path: str = Field(..., description="Relative or workspace-scoped file or directory path")
    start_line: int | None = Field(None, ge=1, description="1-based inclusive starting line")
    end_line: int | None = Field(None, ge=1, description="1-based inclusive ending line")


class WriteFileArgs(BaseModel):
    path: str = Field(..., description="File path to create or overwrite inside workspace")
    content: str = Field(..., description="Complete UTF-8 file content")


class EditFileArgs(BaseModel):
    path: str = Field(..., description="File path to edit surgically")
    old_str: str = Field(..., min_length=1, description="Exact literal text to replace")
    new_str: str = Field(..., description="Replacement text")
    replace_all: bool = Field(False, description="Replace all occurrences if True; requires unique match if False")


class GlobArgs(BaseModel):
    pattern: str = Field(..., description="Glob pattern (e.g., '**/*.py')")
    directory: str = Field(".", description="Base directory relative to working directory")


class GrepArgs(BaseModel):
    pattern: str = Field(..., description="Regular expression to search for")
    path: str = Field(".", description="File or directory path to search")
    glob: str | None = Field(None, description="Optional filename glob filter (e.g. '*.py')")
    case_sensitive: bool = Field(True, description="Whether regex match is case-sensitive")


class ShellArgs(BaseModel):
    command: str = Field(..., min_length=1, description="Shell command to run inside active sandbox")
    cwd: str | None = Field(None, description="Optional working directory inside workspace")
    timeout_s: float | None = Field(120.0, gt=0, description="Timeout in seconds")


class AskUserArgs(BaseModel):
    question: str = Field(..., min_length=1, description="Clarifying question for the user")
    choices: list[str] | None = Field(None, description="Optional list of numbered selectable choices")
    default: str | None = Field(None, description="Optional default choice/value")


class SpawnAgentArgs(BaseModel):
    name: str = Field(..., min_length=1, description="Short descriptive name for the subagent")
    task: str = Field(..., min_length=1, description="Self-contained task instructions for the subagent")
    profile: str = Field("coder", description="Subagent profile: explorer | coder | reviewer | custom")
    mode: Literal["sync", "async"] = Field("sync", description="sync waits for completion; async runs in background")
    model: str | None = Field(None, description="Optional model override for this subagent")


class WaitAgentArgs(BaseModel):
    agent_ids: list[str] = Field(..., min_length=1, description="Subagent IDs to wait for")
    wait_mode: Literal["ALL", "ANY"] = Field("ALL", description="Wait until ALL or ANY complete")


class CancelAgentArgs(BaseModel):
    agent_id: str = Field(..., description="Subagent ID or 'all'")


class ListAgentsArgs(BaseModel):
    active_only: bool = Field(False, description="If true, only list non-terminal agents")


class MergeWorktreeArgs(BaseModel):
    worktree_id: str = Field(..., description="Worktree ID of a completed coding subagent")
    action: Literal["merge", "discard", "diff", "selective"] = Field(
        "merge", description="Action: merge | selective | diff | discard"
    )
    files: list[str] | None = Field(None, description="Specific file paths when action='selective'")


# ------------------------------------------------------------------
# Helper Utilities
# ------------------------------------------------------------------


def _load_gitignore_patterns(root: Path) -> list[str]:
    gi = root / ".gitignore"
    if not gi.exists():
        return []
    pats: list[str] = []
    for line in gi.read_text(encoding="utf-8", errors="replace").splitlines():
        s = line.strip()
        if s and not s.startswith("#"):
            pats.append(s.rstrip("/"))
    return pats


def _is_ignored(rel_posix: str, parts: tuple[str, ...], gitignore_pats: list[str]) -> bool:
    if any(p in DEFAULT_IGNORE_DIRS for p in parts):
        return True
    for pat in gitignore_pats:
        if fnmatch.fnmatch(rel_posix, pat) or any(fnmatch.fnmatch(p, pat) for p in parts):
            return True
    return False


def _is_binary_bytes(sample: bytes) -> bool:
    return b"\x00" in sample


def register_builtin_tools(
    registry: ToolRegistry,
    *,
    sandbox: SandboxBackend,
    agents_md: AgentsMdLoader | None = None,
    orchestrator_bridge: OrchestratorToolBridge | None = None,
    extra_allowed_dirs: list[Path] | None = None,
) -> None:
    """Register the complete core built-in toolset onto `registry`."""

    async def _read_file(
        args: ReadFileArgs, *, binding: ToolCallBinding, cancel_scope: anyio.CancelScope
    ) -> ToolHandlerResponse:
        wd = Path(binding.working_directory)
        target = resolve_safe_path(args.path, wd, extra_allowed_dirs=extra_allowed_dirs)
        if not target.exists():
            return ToolHandlerResponse(
                output_text=f"File not found: {args.path}", status=ToolOutputStatus.ERROR
            )
        if target.is_dir():
            entries = sorted(p.name + ("/" if p.is_dir() else "") for p in target.iterdir())
            return ToolHandlerResponse(output_text="\n".join(entries) or "(empty directory)")

        raw = target.read_bytes()
        if _is_binary_bytes(raw[:8192]):
            return ToolHandlerResponse(
                output_text=f"Binary file detected ({len(raw)} bytes): {args.path}",
                status=ToolOutputStatus.ERROR,
            )
        text = raw.decode("utf-8", errors="replace")
        lines = text.splitlines()
        start = args.start_line or 1
        end = args.end_line or len(lines)
        if start > len(lines) and lines:
            return ToolHandlerResponse(
                output_text=f"start_line={start} exceeds file length ({len(lines)} lines).",
                status=ToolOutputStatus.ERROR,
            )
        selected = lines[start - 1 : end]
        numbered = [f"{start + i:>5} | {line}" for i, line in enumerate(selected)]
        body = "\n".join(numbered)

        if agents_md is not None:
            newly = agents_md.maybe_load_for_file(target)
            if newly:
                notes = "\n\n".join(f"[Scoped AGENTS.md: {p}]\n{txt}" for p, txt in newly)
                body = f"{notes}\n\n{body}"

        return ToolHandlerResponse(output_text=body, truncation_strategy="head_only")

    async def _write_file(
        args: WriteFileArgs, *, binding: ToolCallBinding, cancel_scope: anyio.CancelScope
    ) -> ToolHandlerResponse:
        wd = Path(binding.working_directory)
        target = resolve_safe_path(args.path, wd, extra_allowed_dirs=extra_allowed_dirs)
        old_text = target.read_text(encoding="utf-8", errors="replace") if target.exists() and target.is_file() else ""
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(args.content, encoding="utf-8")
        diff = compute_unified_diff(args.path, old_text, args.content)
        summary = f"Wrote {len(args.content)} chars to {args.path}."
        if diff:
            summary += f"\n\n{diff}"
        return ToolHandlerResponse(output_text=summary)

    async def _edit_file(
        args: EditFileArgs, *, binding: ToolCallBinding, cancel_scope: anyio.CancelScope
    ) -> ToolHandlerResponse:
        wd = Path(binding.working_directory)
        target = resolve_safe_path(args.path, wd, extra_allowed_dirs=extra_allowed_dirs)
        if not target.exists() or not target.is_file():
            return ToolHandlerResponse(
                output_text=f"Cannot edit nonexistent file: {args.path}",
                status=ToolOutputStatus.ERROR,
            )
        old_text = target.read_text(encoding="utf-8")
        occurrences = old_text.count(args.old_str)
        if occurrences == 0:
            return ToolHandlerResponse(
                output_text=f"edit_file failed: exact match for old_str not found in {args.path}.",
                status=ToolOutputStatus.ERROR,
            )
        if occurrences > 1 and not args.replace_all:
            return ToolHandlerResponse(
                output_text=(
                    f"edit_file failed: old_str matched {occurrences} locations in {args.path}. "
                    "Provide more surrounding context or pass replace_all=true."
                ),
                status=ToolOutputStatus.ERROR,
            )
        new_text = (
            old_text.replace(args.old_str, args.new_str)
            if args.replace_all
            else old_text.replace(args.old_str, args.new_str, 1)
        )
        target.write_text(new_text, encoding="utf-8")
        diff = compute_unified_diff(args.path, old_text, new_text)
        return ToolHandlerResponse(
            output_text=f"Edited {args.path} ({occurrences if args.replace_all else 1} replacement(s)).\n\n{diff}"
        )

    async def _glob(
        args: GlobArgs, *, binding: ToolCallBinding, cancel_scope: anyio.CancelScope
    ) -> ToolHandlerResponse:
        wd = Path(binding.working_directory)
        base = resolve_safe_path(args.directory, wd, extra_allowed_dirs=extra_allowed_dirs)
        if not base.exists() or not base.is_dir():
            return ToolHandlerResponse(
                output_text=f"Directory not found: {args.directory}", status=ToolOutputStatus.ERROR
            )
        gi_pats = _load_gitignore_patterns(wd)
        matches: list[str] = []
        for dirpath, dirnames, filenames in os.walk(base):
            dirnames[:] = sorted(
                d for d in dirnames if d not in DEFAULT_IGNORE_DIRS and not _is_ignored(d, (d,), gi_pats)
            )
            for fname in sorted(filenames):
                full = Path(dirpath) / fname
                rel = full.relative_to(base).as_posix()
                if _is_ignored(rel, full.relative_to(base).parts, gi_pats):
                    continue
                stripped_pat = args.pattern[3:] if args.pattern.startswith("**/") else args.pattern
                if (
                    fnmatch.fnmatch(rel, args.pattern)
                    or fnmatch.fnmatch(rel, stripped_pat)
                    or fnmatch.fnmatch(fname, args.pattern)
                ):
                    matches.append(rel)
        return ToolHandlerResponse(output_text="\n".join(matches) or "(no matching files)")

    async def _grep(
        args: GrepArgs, *, binding: ToolCallBinding, cancel_scope: anyio.CancelScope
    ) -> ToolHandlerResponse:
        wd = Path(binding.working_directory)
        target = resolve_safe_path(args.path, wd, extra_allowed_dirs=extra_allowed_dirs)
        if not target.exists():
            return ToolHandlerResponse(
                output_text=f"Path not found: {args.path}", status=ToolOutputStatus.ERROR
            )

        rg = shutil.which("rg")
        if rg:
            cmd = [rg, "--line-number", "--no-heading", "--color", "never"]
            if not args.case_sensitive:
                cmd.append("-i")
            if args.glob:
                cmd.extend(["--glob", args.glob])
            cmd.extend(["--", args.pattern, str(target)])
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                cwd=str(wd),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout_b, stderr_b = await proc.communicate()
            out = stdout_b.decode("utf-8", errors="replace").strip()
            err = stderr_b.decode("utf-8", errors="replace").strip()
            if proc.returncode == 2:
                return ToolHandlerResponse(output_text=err or "Invalid regex", status=ToolOutputStatus.ERROR)
            return ToolHandlerResponse(output_text=out or "(no matches)")

        # Pure-Python regex fallback
        flags = 0 if args.case_sensitive else re.IGNORECASE
        try:
            rx = re.compile(args.pattern, flags)
        except re.error as exc:
            return ToolHandlerResponse(output_text=f"Invalid regex: {exc}", status=ToolOutputStatus.ERROR)

        gi_pats = _load_gitignore_patterns(wd)
        hits: list[str] = []
        files = [target] if target.is_file() else []
        if target.is_dir():
            for dp, dns, fns in os.walk(target):
                dns[:] = sorted(d for d in dns if d not in DEFAULT_IGNORE_DIRS)
                for fn in sorted(fns):
                    p = Path(dp) / fn
                    rel = p.relative_to(wd).as_posix()
                    if _is_ignored(rel, p.relative_to(wd).parts, gi_pats):
                        continue
                    if args.glob and not fnmatch.fnmatch(fn, args.glob) and not fnmatch.fnmatch(rel, args.glob):
                        continue
                    files.append(p)
        for fp in files:
            try:
                raw = fp.read_bytes()
                if _is_binary_bytes(raw[:4096]):
                    continue
                for lno, line in enumerate(raw.decode("utf-8", errors="replace").splitlines(), 1):
                    if rx.search(line):
                        rel = fp.relative_to(wd).as_posix()
                        hits.append(f"{rel}:{lno}:{line}")
            except OSError:
                continue
        return ToolHandlerResponse(output_text="\n".join(hits) or "(no matches)")

    async def _shell(
        args: ShellArgs, *, binding: ToolCallBinding, cancel_scope: anyio.CancelScope
    ) -> ToolHandlerResponse:
        wd = Path(binding.working_directory)
        run_cwd = resolve_safe_path(args.cwd, wd, extra_allowed_dirs=extra_allowed_dirs) if args.cwd else wd
        res = await sandbox.run_command(
            args.command,
            cwd=run_cwd,
            timeout_s=args.timeout_s,
            cancel_scope=cancel_scope,
        )
        status = ToolOutputStatus.OK if res.exit_code == 0 else ToolOutputStatus.ERROR
        body = res.combined_output or f"(command exited with code {res.exit_code})"
        return ToolHandlerResponse(
            output_text=body,
            status=status,
            exit_code=res.exit_code,
        )

    async def _ask_user(
        args: AskUserArgs, *, binding: ToolCallBinding, cancel_scope: anyio.CancelScope
    ) -> ToolHandlerResponse:
        # Normally intercepted directly by AgentRuntime -> HITLOrchestrator before execution
        return ToolHandlerResponse(
            output_text="ask_user is unavailable in direct non-HITL execution.",
            status=ToolOutputStatus.ERROR,
        )

    async def _spawn_agent(
        args: SpawnAgentArgs, *, binding: ToolCallBinding, cancel_scope: anyio.CancelScope
    ) -> ToolHandlerResponse:
        if orchestrator_bridge is None:
            return ToolHandlerResponse(
                output_text="Subagent orchestrator is not attached.", status=ToolOutputStatus.ERROR
            )
        info = await orchestrator_bridge.spawn_agent(
            parent_agent_id=binding.agent_id,
            session_id=binding.session_id,
            name=args.name,
            profile=args.profile,
            task=args.task,
            mode=args.mode,
            model=args.model,
        )
        sub_id = str(info["subagent_id"])
        if args.mode == "sync":
            return ToolHandlerResponse(
                output_text=f"Spawned sync subagent {args.name} ({sub_id}); waiting for completion.",
                suspended_for_dependencies=[sub_id],
                wait_mode="ALL",
            )
        return ToolHandlerResponse(
            output_text=f"Spawned async subagent {args.name} ({sub_id}) in {info.get('working_directory')}."
        )

    async def _wait_agent(
        args: WaitAgentArgs, *, binding: ToolCallBinding, cancel_scope: anyio.CancelScope
    ) -> ToolHandlerResponse:
        if orchestrator_bridge is None:
            return ToolHandlerResponse(
                output_text="Subagent orchestrator is not attached.", status=ToolOutputStatus.ERROR
            )
        info = await orchestrator_bridge.wait_agent(
            parent_agent_id=binding.agent_id,
            agent_ids=args.agent_ids,
            wait_mode=args.wait_mode,
        )
        still_running = list(info.get("pending_ids") or [])
        if still_running:
            return ToolHandlerResponse(
                output_text=f"Waiting for subagents: {', '.join(still_running)}",
                suspended_for_dependencies=still_running,
                wait_mode=args.wait_mode,
            )
        return ToolHandlerResponse(output_text=str(info.get("summary", "All subagents already finished.")))

    async def _cancel_agent(
        args: CancelAgentArgs, *, binding: ToolCallBinding, cancel_scope: anyio.CancelScope
    ) -> ToolHandlerResponse:
        if orchestrator_bridge is None:
            return ToolHandlerResponse(
                output_text="Subagent orchestrator is not attached.", status=ToolOutputStatus.ERROR
            )
        info = await orchestrator_bridge.cancel_agent(
            session_id=binding.session_id, agent_id=args.agent_id
        )
        return ToolHandlerResponse(output_text=str(info.get("summary", f"Cancelled {args.agent_id}")))

    async def _list_agents(
        args: ListAgentsArgs, *, binding: ToolCallBinding, cancel_scope: anyio.CancelScope
    ) -> ToolHandlerResponse:
        if orchestrator_bridge is None:
            return ToolHandlerResponse(output_text="No active subagents.")
        info = await orchestrator_bridge.list_agents(session_id=binding.session_id)
        return ToolHandlerResponse(output_text=str(info.get("summary", "No agents found.")))

    async def _merge_worktree(
        args: MergeWorktreeArgs, *, binding: ToolCallBinding, cancel_scope: anyio.CancelScope
    ) -> ToolHandlerResponse:
        if orchestrator_bridge is None:
            return ToolHandlerResponse(
                output_text="Worktree manager is not attached.", status=ToolOutputStatus.ERROR
            )
        info = await orchestrator_bridge.merge_worktree(
            session_id=binding.session_id,
            worktree_id=args.worktree_id,
            action=args.action,
            files=args.files,
        )
        ok = bool(info.get("ok", True))
        return ToolHandlerResponse(
            output_text=str(info.get("summary", "")),
            status=ToolOutputStatus.OK if ok else ToolOutputStatus.ERROR,
        )

    for td in [
        ToolDefinition("read_file", "Read a UTF-8 file with 1-based line numbers.", ReadFileArgs, _read_file, is_read_only=True, is_idempotent=True),
        ToolDefinition("write_file", "Create or overwrite a file in the workspace.", WriteFileArgs, _write_file, is_mutating=True),
        ToolDefinition("edit_file", "Apply an exact-match surgical edit to a file.", EditFileArgs, _edit_file, is_mutating=True),
        ToolDefinition("glob", "Find files matching a gitignore-aware glob pattern.", GlobArgs, _glob, is_read_only=True, is_idempotent=True),
        ToolDefinition("grep", "Search workspace files with a regex pattern.", GrepArgs, _grep, is_read_only=True, is_idempotent=True),
        ToolDefinition("shell", "Execute a shell command inside the active sandbox.", ShellArgs, _shell, is_mutating=True),
        ToolDefinition("ask_user", "Ask the user a clarifying question (suspends agent until answered).", AskUserArgs, _ask_user, is_read_only=True),
        ToolDefinition("spawn_agent", "Spawn an isolated subagent (uses Git worktree for code changes).", SpawnAgentArgs, _spawn_agent, is_mutating=True),
        ToolDefinition("wait_agent", "Block until specified async subagents complete.", WaitAgentArgs, _wait_agent, is_read_only=True),
        ToolDefinition("cancel_agent", "Gracefully cancel a subagent and its descendants.", CancelAgentArgs, _cancel_agent, is_mutating=True),
        ToolDefinition("list_agents", "List session agents, statuses, metrics, and profiles.", ListAgentsArgs, _list_agents, is_read_only=True, is_idempotent=True),
        ToolDefinition("merge_worktree", "Diff, merge, selectively apply, or discard a subagent's Git worktree.", MergeWorktreeArgs, _merge_worktree, is_mutating=True),
    ]:
        registry.register(td)
