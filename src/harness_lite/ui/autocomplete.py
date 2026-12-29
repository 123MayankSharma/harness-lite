"""Fuzzy subsequence autocomplete for `@<file_name>` and `/<command>` + dynamic arguments."""

from __future__ import annotations

import fnmatch
import os
from dataclasses import dataclass
from pathlib import Path

from harness_lite.tools.builtins import DEFAULT_IGNORE_DIRS, _is_ignored, _load_gitignore_patterns


@dataclass(frozen=True)
class CompletionItem:
    insert_text: str
    display: str
    description: str = ""
    score: int = 0


SLASH_COMMANDS: tuple[tuple[str, str], ...] = (
    ("/help", "Show all slash commands and keybindings"),
    ("/model", "List, pick, switch, or refresh discovered models"),
    ("/agents", "Show agent state tree or inspect `/agents <id|#>`"),
    ("/agent", "Alias for `/agents`"),
    ("/worktrees", "Inspect, diff, merge, or discard subagent Git worktrees"),
    ("/cancel", "Stop the current task, or one subagent with `/cancel <id>`"),
    ("/cost", "Show token & honest cost breakdown per agent and total"),
    ("/compact", "Manually compact older turns while preserving landmarks"),
    ("/mode", "View or switch permission mode (strict|ask|auto-edit|full-auto)"),
    ("/sandbox", "Check active sandbox backend and health status"),
    ("/timeout", "View or update run timeout budget (seconds|none)"),
    ("/mcp", "List MCP servers, statuses, errors, and discovered tools"),
    ("/sessions", "Pick a session to resume, or `/sessions resume <id|latest>` / `/sessions delete <id>`"),
    ("/memory", "Inspect STM/MTM/LTM stats or search memory"),
    ("/debug", "Inspect live WAL/SQLite/queue diagnostics or `/debug dump`"),
    ("/exit", "Gracefully shut down and exit"),
    ("/quit", "Alias for `/exit`"),
)


def fuzzy_score(query: str, candidate: str) -> int | None:
    """Case-insensitive subsequence matcher returning higher score for tighter matches, or None."""
    q = query.replace("\\", "/").lower().strip()
    c = candidate.replace("\\", "/").lower()
    if not q:
        return 1
    if q == c:
        return 1000
    if c.startswith(q):
        return 800 - len(c)
    if q in c:
        return 600 - c.index(q)

    qi = 0
    score = 0
    prev_match = -2
    for ci, ch in enumerate(c):
        if qi < len(q) and ch == q[qi]:
            score += 15 if ci == prev_match + 1 else 5
            if ci == 0 or c[ci - 1] in ("/", "_", "-", "."):
                score += 10
            prev_match = ci
            qi += 1
    if qi != len(q):
        return None
    return max(1, score - len(c) // 4)


def list_workspace_files(workspace_root: Path, *, max_files: int = 2000) -> list[str]:
    root = workspace_root.resolve()
    gi_pats = _load_gitignore_patterns(root)
    files: list[str] = []
    for dp, dns, fns in os.walk(root):
        dns[:] = sorted(
            d for d in dns if d not in DEFAULT_IGNORE_DIRS and not _is_ignored(d, (d,), gi_pats)
        )
        for fn in sorted(fns):
            p = Path(dp) / fn
            rel = p.relative_to(root).as_posix()
            if _is_ignored(rel, p.relative_to(root).parts, gi_pats):
                continue
            files.append(rel)
            if len(files) >= max_files:
                return files
    return files


def complete_at_file(query: str, workspace_root: Path, *, limit: int = 12) -> list[CompletionItem]:
    """Fuzzy-match `@<file_name>` against workspace files, normalizing `/` and Windows `\\`."""
    norm_q = query.lstrip("@").replace("\\", "/")
    scored: list[CompletionItem] = []
    for rel in list_workspace_files(workspace_root):
        sc = fuzzy_score(norm_q, rel)
        if sc is not None:
            scored.append(
                CompletionItem(
                    insert_text=f"@{rel}",
                    display=f"@{rel}",
                    description="workspace file",
                    score=sc,
                )
            )
    scored.sort(key=lambda x: (-x.score, x.display))
    return scored[:limit]


def complete_slash_command(
    text: str,
    *,
    models: list[str] | None = None,
    agent_ids: list[str] | None = None,
    session_ids: list[str] | None = None,
    worktree_ids: list[str] | None = None,
    limit: int = 12,
) -> list[CompletionItem]:
    """Fuzzy-match `/<command>` and dynamically complete command arguments."""
    stripped = text.lstrip()
    if not stripped.startswith("/"):
        return []

    parts = stripped.split()
    has_trailing_space = stripped[-1].isspace()

    # Completing command name itself
    if len(parts) == 1 and not has_trailing_space:
        q = parts[0].lstrip("/")
        items: list[CompletionItem] = []
        for cmd, desc in SLASH_COMMANDS:
            sc = fuzzy_score(q, cmd.lstrip("/"))
            if sc is not None:
                items.append(CompletionItem(insert_text=cmd, display=cmd, description=desc, score=sc))
        items.sort(key=lambda x: (-x.score, x.display))
        return items[:limit]

    cmd = parts[0].lower()
    arg_q = "" if has_trailing_space else parts[-1]
    first_arg = len(parts) == 1 or (len(parts) == 2 and not has_trailing_space)
    second_arg = (len(parts) == 2 and has_trailing_space) or (
        len(parts) == 3 and not has_trailing_space
    )
    candidates: list[tuple[str, str]] = []

    if cmd == "/mode" and first_arg:
        candidates = [
            ("strict", "Ask approval for all commands (sane default)"),
            ("ask", "Auto-allow read-only tools; ask on edits/shell/MCP"),
            ("auto-edit", "Auto-allow file writes/edits; ask on shell/MCP"),
            ("full-auto", "Auto-allow everything not blocked by boundary or deny rules"),
        ]
    elif cmd == "/model" and first_arg:
        candidates = [("refresh", "Re-query configured model endpoints")]
        candidates.extend((m, "discovered model") for m in (models or []))
    elif cmd in ("/agents", "/agent") and first_arg:
        candidates = [("active", "Show only active/suspended agents")]
        candidates.extend((aid, "agent ID") for aid in (agent_ids or []))
    elif cmd == "/cancel" and first_arg:
        candidates = [("all", "Stop the current task and all its subagents")]
        candidates.extend((aid, "subagent ID") for aid in (agent_ids or []))
    elif cmd == "/timeout" and first_arg:
        candidates = [
            ("none", "Unlimited timeout"),
            ("60", "60 seconds"),
            ("300", "5 minutes"),
            ("600", "10 minutes"),
        ]
    elif cmd == "/memory" and first_arg:
        candidates = [("search", "Search STM/MTM/LTM memory items")]
    elif cmd == "/debug" and first_arg:
        candidates = [("dump", "Export redacted JSON debug bundle")]
    elif cmd == "/sessions":
        if first_arg:
            candidates = [
                ("list", "List workspace sessions by page"),
                ("resume", "Resume a session by ID or latest"),
                ("delete", "Delete an inactive session"),
            ]
        elif second_arg and parts[1] in ("resume", "delete"):
            if parts[1] == "resume":
                candidates.append(("latest", "Resume the most recent session"))
            candidates.extend((sid, "session ID") for sid in (session_ids or []) if sid != "latest")
    elif cmd == "/worktrees":
        if first_arg:
            candidates = [
                ("list", "List subagent Git worktrees"),
                ("diff", "Show unified diff for a worktree"),
                ("merge", "Merge a worktree into workspace"),
                ("discard", "Discard a worktree and branch"),
            ]
        elif second_arg and parts[1] in ("diff", "merge", "discard"):
            candidates = [(wid, "worktree ID") for wid in (worktree_ids or [])]

    prefix = " ".join(parts if has_trailing_space else parts[:-1])
    out: list[CompletionItem] = []
    for val, desc in candidates:
        sc = fuzzy_score(arg_q, val)
        if sc is not None:
            out.append(
                CompletionItem(
                    insert_text=f"{prefix} {val}",
                    display=val,
                    description=desc,
                    score=sc,
                )
            )
    if not (cmd == "/sessions" and second_arg and not arg_q):
        out.sort(key=lambda x: (-x.score, x.display))
    return out[:limit]


def format_prompt_prefix(workspace_root: Path) -> str:
    """Always display current workspace directory name cleanly (handles filesystem roots like C:\\ or /)."""
    resolved = workspace_root.resolve()
    name = resolved.name or str(resolved).rstrip("\\/") or "/"
    return f"harness({name})> "
