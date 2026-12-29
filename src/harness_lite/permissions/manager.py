"""PermissionManager: intercepts every tool call with strict policy order & single-use binding."""

from __future__ import annotations

import fnmatch
import re
from pathlib import Path
from typing import Any

from harness_lite.domain.errors import ApprovalBindingMismatchError, PathBoundaryError
from harness_lite.domain.models import (
    PendingRequestStatus,
    PermissionMode,
    PermissionScope,
    PolicyDecision,
    ToolCallBinding,
)
from harness_lite.permissions.path_guard import resolve_safe_path
from harness_lite.runtime.agent_runtime import PermissionEvalOutcome
from harness_lite.runtime.hooks import HookManager
from harness_lite.storage.sqlite_store import SqliteStateStore
from harness_lite.tools.diff import compute_unified_diff

READ_ONLY_TOOLS: frozenset[str] = frozenset({"read_file", "glob", "grep", "list_agents"})
FILE_EDIT_TOOLS: frozenset[str] = frozenset({"write_file", "edit_file"})
AGENT_TOOLS: frozenset[str] = frozenset({"spawn_agent", "wait_agent", "list_agents", "cancel_agent"})
COMMAND_CONFIG_NAMES: frozenset[str] = frozenset({".git", ".harness-lite", ".mcp.json"})
PATH_ARG_KEYS: tuple[str, ...] = ("path", "file_path", "directory", "cwd")

_RULE_RE = re.compile(r"^([A-Za-z0-9_:*.-]+)(?:\((.*)\))?$")
_SHELL_CHAIN_SPLIT_RE = re.compile(r"(?:&&|\|\||[;|\r\n])+")
_SHELL_METACHAR_TOKENS: tuple[str, ...] = ("&&", "||", ";", "|", "`", "$(", "\n", "\r", ">", "<")


def _rule_matches(
    rule: str,
    tool_name: str,
    arguments: dict[str, Any],
    *,
    is_allow_rule: bool = False,
) -> bool:
    """Match rules like `read_file`, `shell(pytest*)`, `edit_file(.env*)`, `mcp__github__*`.

    Security hardening for shell rules:
    - For `allow_rules`, reject shell commands containing chaining/redirection metacharacters
      (`&&`, `||`, `;`, `|`, `` ` ``, `$(`, newlines, `>`, `<`) unless the rule itself explicitly
      mentions that metacharacter (prevents `pytest && rm -rf /` bypassing `shell(pytest*)`).
    - For `deny_rules`, inspect BOTH the full command AND every chained sub-segment so
      `echo ok && rm -rf /` is reliably caught by `shell(rm -rf*)`.
    """
    m = _RULE_RE.match(rule.strip())
    if not m:
        return False
    tool_pat, arg_pat = m.group(1), m.group(2)
    if not fnmatch.fnmatch(tool_name, tool_pat):
        return False
    if arg_pat is None:
        return True

    if tool_name == "shell" and "command" in arguments:
        cmd = str(arguments["command"]).strip()
        if is_allow_rule:
            for meta in _SHELL_METACHAR_TOKENS:
                if meta in cmd and meta not in arg_pat:
                    return False
            return fnmatch.fnmatch(cmd, arg_pat)
        # Deny rule: match full command OR any chained sub-command
        if fnmatch.fnmatch(cmd, arg_pat):
            return True
        segments = [seg.strip() for seg in _SHELL_CHAIN_SPLIT_RE.split(cmd) if seg.strip()]
        return any(fnmatch.fnmatch(seg, arg_pat) for seg in segments)

    candidates: list[str] = []
    for key in ("command", "path", "file_path", "pattern", "directory"):
        val = arguments.get(key)
        if val is not None:
            candidates.append(str(val))
    if not candidates:
        candidates.append(" ".join(f"{k}={v}" for k, v in sorted(arguments.items())))
    return any(fnmatch.fnmatch(c, arg_pat) for c in candidates)


def _edits_command_config(arguments: dict[str, Any], wd: Path, extra_dirs: list[Path]) -> bool:
    """True for files that can run commands or loosen policy, such as Git hooks and MCP config."""
    target = resolve_safe_path(str(arguments.get("path", "")), wd, extra_allowed_dirs=extra_dirs)
    root = wd.resolve()
    parts = target.relative_to(root).parts if target.is_relative_to(root) else target.parts
    # Windows ignores trailing dots, spaces and stream suffixes in file names.
    return any(p.split(":")[0].rstrip(" .").lower() in COMMAND_CONFIG_NAMES for p in parts)


class PermissionManager:
    """Policy Gate + cryptographic single-use approval verifier.

    Evaluation order (strict):
    1. Symlink-safe workspace/worktree path boundary check
    2. Agent profile tool allowlist / denylist
    3. Explicit config `deny_rules` (ALWAYS wins, even in full-auto)
    4. `PreToolUse` lifecycle hooks (exit code 2 = DENY)
    5. Explicit config `allow_rules`
    6. Agent coordination tools (spawn, wait, list, cancel) are allowed in every mode
    7. Mode fallback (`auto-edit` default = ASK for shell, MCP and worktree merges)
    """

    def __init__(
        self,
        *,
        store: SqliteStateStore,
        hooks: HookManager | None = None,
    ) -> None:
        self._store = store
        self._hooks = hooks or HookManager()

    async def evaluate(
        self,
        binding: ToolCallBinding,
        scope: PermissionScope,
    ) -> PermissionEvalOutcome:
        wd = Path(binding.working_directory)
        extra_dirs = [Path(d) for d in scope.extra_allowed_dirs]

        # 1. Symlink-safe path boundary check on all path/cwd arguments
        for key in PATH_ARG_KEYS:
            val = binding.arguments.get(key)
            if isinstance(val, str) and val.strip():
                try:
                    resolve_safe_path(val, wd, extra_allowed_dirs=extra_dirs)
                except PathBoundaryError as exc:
                    return PermissionEvalOutcome(decision=PolicyDecision.DENY, reason=str(exc))

        # 2. Subagent profile tool allowlist / denylist
        if binding.tool_name in scope.denied_tools or any(
            fnmatch.fnmatch(binding.tool_name, pat) for pat in scope.denied_tools
        ):
            return PermissionEvalOutcome(
                decision=PolicyDecision.DENY,
                reason=f"Tool {binding.tool_name!r} is denied by agent profile",
            )
        if scope.allowed_tools is not None:
            if not any(fnmatch.fnmatch(binding.tool_name, pat) for pat in scope.allowed_tools):
                return PermissionEvalOutcome(
                    decision=PolicyDecision.DENY,
                    reason=f"Tool {binding.tool_name!r} is not in agent profile allowed_tools",
                )

        # 3. Explicit deny rules ALWAYS win (even in full-auto)
        for rule in scope.deny_rules:
            if _rule_matches(rule, binding.tool_name, binding.arguments, is_allow_rule=False):
                return PermissionEvalOutcome(
                    decision=PolicyDecision.DENY,
                    reason=f"Blocked by explicit deny rule: {rule}",
                )

        # 4. PreToolUse lifecycle hooks
        hook_res = await self._hooks.run(
            "PreToolUse",
            {
                "agent_id": binding.agent_id,
                "session_id": binding.session_id,
                "request_id": binding.request_id,
                "checkpoint_id": binding.checkpoint_id,
                "tool_name": binding.tool_name,
                "arguments": binding.arguments,
                "working_directory": binding.working_directory,
            },
            tool_name=binding.tool_name,
        )
        if not hook_res.allowed:
            return PermissionEvalOutcome(decision=PolicyDecision.DENY, reason=hook_res.reason)

        # Pre-compute diff preview for file mutations before returning ASK
        diff_preview = self._build_diff_preview(binding, wd, extra_dirs)

        # 5. Explicit config allow rules
        for rule in scope.allow_rules:
            if _rule_matches(rule, binding.tool_name, binding.arguments, is_allow_rule=True):
                return PermissionEvalOutcome(
                    decision=PolicyDecision.ALLOW,
                    reason=f"Allowed by rule: {rule}",
                    diff_preview=diff_preview,
                )

        # 6. Coordinating agents is allowed in every mode; each subagent's own tools are still checked
        if binding.tool_name in AGENT_TOOLS:
            return PermissionEvalOutcome(
                decision=PolicyDecision.ALLOW, reason="Agent coordination is always allowed"
            )

        # 7. Mode fallback
        if scope.mode == PermissionMode.FULL_AUTO:
            return PermissionEvalOutcome(
                decision=PolicyDecision.ALLOW,
                reason="Allowed by full-auto mode",
                diff_preview=diff_preview,
            )

        if scope.mode == PermissionMode.AUTO_EDIT:
            if (
                binding.tool_name in READ_ONLY_TOOLS
                or binding.tool_name == "ask_user"
                or (
                    binding.tool_name in FILE_EDIT_TOOLS
                    and not _edits_command_config(binding.arguments, wd, extra_dirs)
                )
            ):
                return PermissionEvalOutcome(
                    decision=PolicyDecision.ALLOW,
                    reason="Allowed by auto-edit mode",
                    diff_preview=diff_preview,
                )
            return PermissionEvalOutcome(
                decision=PolicyDecision.ASK,
                reason=f"Approval required for {binding.tool_name} in auto-edit mode",
                diff_preview=diff_preview,
            )

        if scope.mode == PermissionMode.ASK:
            if binding.tool_name in READ_ONLY_TOOLS or binding.tool_name == "ask_user":
                return PermissionEvalOutcome(
                    decision=PolicyDecision.ALLOW,
                    reason="Read-only tool auto-allowed in ask mode",
                )
            return PermissionEvalOutcome(
                decision=PolicyDecision.ASK,
                reason=f"Approval required for {binding.tool_name} in ask mode",
                diff_preview=diff_preview,
            )

        # STRICT -> ask approval for every remaining tool
        if binding.tool_name == "ask_user":
            return PermissionEvalOutcome(decision=PolicyDecision.ALLOW, reason="HITL prompt")
        return PermissionEvalOutcome(
            decision=PolicyDecision.ASK,
            reason=f"Approval required for {binding.tool_name} in strict mode",
            diff_preview=diff_preview,
        )

    async def verify_and_consume_approval(
        self,
        binding: ToolCallBinding,
        *,
        pending_request_id: str,
        tool_execution_id: str,
        execution_id: str,
    ) -> None:
        """Verify exact single-call cryptographic binding and atomically consume the approval token.

        An approval applies STRICTLY to this exact `(agent_id, session_id, tool_name, arguments,
        working_directory, request_id, checkpoint_id)` invocation and can NEVER be reused.
        """
        preq = await self._store.get_pending_request(pending_request_id)
        if preq is None:
            raise ApprovalBindingMismatchError(
                f"Approval request {pending_request_id!r} does not exist"
            )
        if preq.status != PendingRequestStatus.APPROVED:
            raise ApprovalBindingMismatchError(
                f"Approval request {pending_request_id!r} has status {preq.status.value}, not APPROVED"
            )
        if preq.consumed_at is not None:
            raise ApprovalBindingMismatchError(
                f"Single-use approval {pending_request_id!r} was already consumed at {preq.consumed_at}"
            )
        if (
            preq.agent_id != binding.agent_id
            or preq.session_id != binding.session_id
            or preq.checkpoint_id != binding.checkpoint_id
            or preq.request_id != binding.request_id
            or preq.bound_tool_name != binding.tool_name
            or preq.bound_args_sha256 != binding.args_sha256
            or preq.bound_working_dir != binding.working_directory
            or preq.binding_fingerprint != binding.binding_fingerprint()
        ):
            raise ApprovalBindingMismatchError(
                "ToolCallBinding does not match the exact approved command tuple/fingerprint; "
                "reusing or mutating an approved tool call is forbidden"
            )

        consumed = await self._store.consume_single_use_approval(
            pending_request_id=pending_request_id,
            expected_fingerprint=binding.binding_fingerprint(),
            tool_execution_id=tool_execution_id,
            execution_id=execution_id,
        )
        if not consumed:
            raise ApprovalBindingMismatchError(
                f"Failed to atomically consume single-use approval {pending_request_id!r} "
                "(already consumed or fingerprint mismatch)"
            )

    @staticmethod
    def _build_diff_preview(
        binding: ToolCallBinding, wd: Path, extra_dirs: list[Path]
    ) -> str | None:
        if binding.tool_name not in FILE_EDIT_TOOLS:
            return None
        raw_path = binding.arguments.get("path")
        if not isinstance(raw_path, str):
            return None
        try:
            target = resolve_safe_path(raw_path, wd, extra_allowed_dirs=extra_dirs)
        except PathBoundaryError:
            return None
        old_text = target.read_text(encoding="utf-8", errors="replace") if target.exists() and target.is_file() else ""
        if binding.tool_name == "write_file":
            new_text = str(binding.arguments.get("content", ""))
            return compute_unified_diff(raw_path, old_text, new_text)
        if binding.tool_name == "edit_file":
            old_str = str(binding.arguments.get("old_str", ""))
            new_str = str(binding.arguments.get("new_str", ""))
            raw_ra = binding.arguments.get("replace_all", False)
            replace_all = (
                raw_ra.strip().lower() == "true" if isinstance(raw_ra, str) else bool(raw_ra)
            )
            if not old_str or old_str not in old_text:
                return None
            new_text = old_text.replace(old_str, new_str) if replace_all else old_text.replace(old_str, new_str, 1)
            return compute_unified_diff(raw_path, old_text, new_text)
        return None
