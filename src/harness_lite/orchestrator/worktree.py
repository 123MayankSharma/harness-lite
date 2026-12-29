"""Git Worktree isolation & explicit parent/user merge workflow for code-modifying subagents."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, Literal

from harness_lite.domain.errors import WorktreeError
from harness_lite.domain.events import EventEnvelope, EventType, new_id
from harness_lite.domain.models import WorktreeRecord, WorktreeStatus, utc_now_iso
from harness_lite.queue.outbox import OutboxRelay
from harness_lite.storage.sqlite_store import SqliteStateStore


class WorktreeManager:
    """Provisions isolated Git worktrees per coding subagent; NEVER auto-merges without explicit decision."""

    def __init__(
        self,
        *,
        repo_root: Path,
        store: SqliteStateStore,
        outbox: OutboxRelay | None = None,
    ) -> None:
        self._repo_root = repo_root.resolve()
        self._store = store
        self._outbox = outbox

    async def _git(self, *args: str, cwd: Path | None = None) -> tuple[int, str, str]:
        proc = await asyncio.create_subprocess_exec(
            "git",
            *args,
            cwd=str(cwd or self._repo_root),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        out_b, err_b = await proc.communicate()
        return (
            int(proc.returncode or 0),
            out_b.decode("utf-8", errors="replace").strip(),
            err_b.decode("utf-8", errors="replace").strip(),
        )

    async def is_git_repo(self) -> bool:
        rc, out, _ = await self._git("rev-parse", "--is-inside-work-tree")
        if rc != 0 or out != "true":
            return False
        rc_head, _, _ = await self._git("rev-parse", "--verify", "HEAD")
        return rc_head == 0

    async def _ensure_git_exclude(self) -> None:
        rc, git_dir_str, _ = await self._git("rev-parse", "--git-common-dir")
        if rc != 0 or not git_dir_str:
            return
        git_dir = Path(git_dir_str)
        if not git_dir.is_absolute():
            git_dir = (self._repo_root / git_dir).resolve()
        exclude = git_dir / "info" / "exclude"
        exclude.parent.mkdir(parents=True, exist_ok=True)
        existing = exclude.read_text(encoding="utf-8", errors="replace") if exclude.exists() else ""
        pattern = ".harness-lite/worktrees/"
        if pattern not in existing:
            with open(exclude, "a", encoding="utf-8") as fh:
                if existing and not existing.endswith("\n"):
                    fh.write("\n")
                fh.write(f"{pattern}\n")

    async def provision_worktree(self, *, session_id: str, agent_id: str) -> WorktreeRecord:
        """Create an isolated git worktree + branch rooted at current HEAD."""
        if not await self.is_git_repo():
            raise WorktreeError(
                f"{self._repo_root} is not a Git repository with an initial commit; cannot provision worktree."
            )
        await self._ensure_git_exclude()
        rc, base_sha, err = await self._git("rev-parse", "HEAD")
        if rc != 0:
            raise WorktreeError(f"Failed to resolve HEAD: {err}")

        sess_short = session_id.replace("sess_", "")[:8]
        ag_short = agent_id.replace("ag_", "")[:10]
        branch_name = f"harness/{sess_short}/{ag_short}"
        wt_path = (self._repo_root / ".harness-lite" / "worktrees" / session_id / agent_id).resolve()
        wt_path.parent.mkdir(parents=True, exist_ok=True)

        rc, _, err = await self._git(
            "worktree", "add", "-b", branch_name, str(wt_path), base_sha
        )
        if rc != 0:
            raise WorktreeError(f"git worktree add failed: {err}")

        wt = WorktreeRecord(
            session_id=session_id,
            agent_id=agent_id,
            repo_root=str(self._repo_root),
            worktree_path=str(wt_path),
            branch_name=branch_name,
            base_commit_sha=base_sha,
            head_commit_sha=base_sha,
            status=WorktreeStatus.ACTIVE,
        )
        return await self._store.save_worktree(wt)

    async def finalize_on_complete(self, worktree_id: str) -> WorktreeRecord:
        """Commit subagent worktree edits to its isolated branch, compute diff stats & conflict dry-run.

        NEVER auto-merges into the main workspace.
        """
        wt = await self._store.get_worktree(worktree_id)
        if wt is None:
            raise WorktreeError(f"Worktree {worktree_id!r} not found")
        wt_path = Path(wt.worktree_path)
        if not wt_path.exists():
            return wt

        # Stage & commit any changes inside the subagent's isolated worktree branch
        await self._git("add", "-A", cwd=wt_path)
        _, status_out, _ = await self._git("status", "--porcelain", cwd=wt_path)
        if status_out:
            rc, _, err = await self._git(
                "-c",
                "user.name=harness-lite",
                "-c",
                "user.email=harness-lite@local",
                "commit",
                "-m",
                f"harness subagent {wt.agent_id}",
                cwd=wt_path,
            )
            if rc != 0:
                raise WorktreeError(f"Failed to commit subagent worktree changes: {err}")

        _, head_sha, _ = await self._git("rev-parse", "HEAD", cwd=wt_path)
        _, numstat, _ = await self._git(
            "diff", "--numstat", f"{wt.base_commit_sha}..{head_sha}", cwd=wt_path
        )

        files_changed: list[str] = []
        insertions = 0
        deletions = 0
        for line in numstat.splitlines():
            parts = line.split("\t")
            if len(parts) == 3:
                ins, dels, fpath = parts
                files_changed.append(fpath)
                if ins.isdigit():
                    insertions += int(ins)
                if dels.isdigit():
                    deletions += int(dels)

        # Dry-run merge conflict check against main repo HEAD (read-only, never touches working tree!)
        has_conflicts = False
        conflict_detail = ""
        if files_changed:
            rc_mt, mt_out, mt_err = await self._git(
                "merge-tree", "--write-tree", "HEAD", wt.branch_name
            )
            if rc_mt != 0:
                has_conflicts = True
                conflict_detail = mt_out or mt_err

        new_status = WorktreeStatus.CONFLICT if has_conflicts else WorktreeStatus.READY_FOR_REVIEW
        updated = wt.model_copy(
            update={
                "head_commit_sha": head_sha,
                "status": new_status,
                "diff_stats": {
                    "files": files_changed,
                    "file_count": len(files_changed),
                    "insertions": insertions,
                    "deletions": deletions,
                    "has_conflicts": has_conflicts,
                    "conflict_detail": conflict_detail[:500],
                },
                "updated_at": utc_now_iso(),
            }
        )
        return await self._store.save_worktree(updated)

    async def get_diff(self, worktree_id: str) -> str:
        wt = await self._store.get_worktree(worktree_id)
        if wt is None:
            raise WorktreeError(f"Worktree {worktree_id!r} not found")
        target = wt.head_commit_sha or wt.branch_name
        _, diff_out, _ = await self._git("diff", f"{wt.base_commit_sha}..{target}")
        return diff_out or "(no changes in worktree)"

    async def apply_decision(
        self,
        *,
        worktree_id: str,
        action: Literal["merge", "selective", "discard", "diff"],
        files: list[str] | None = None,
        actor_agent_id: str = "root",
    ) -> dict[str, Any]:
        """Execute an explicit parent/user decision on a completed subagent worktree."""
        wt = await self._store.get_worktree(worktree_id)
        if wt is None:
            return {"ok": False, "summary": f"Worktree {worktree_id!r} not found."}

        if action == "diff":
            diff_text = await self.get_diff(worktree_id)
            return {
                "ok": True,
                "worktree_id": worktree_id,
                "status": wt.status.value,
                "diff_stats": wt.diff_stats,
                "summary": diff_text,
            }

        if action == "discard":
            await self._cleanup_worktree(wt)
            updated = wt.model_copy(
                update={"status": WorktreeStatus.DISCARDED, "updated_at": utc_now_iso()}
            )
            await self._store.save_worktree(updated)
            await self._emit_worktree_event(
                EventType.WORKTREE_DISCARDED, wt, actor_agent_id, f"Discarded worktree {worktree_id}"
            )
            return {"ok": True, "summary": f"Discarded worktree {worktree_id} and removed branch {wt.branch_name}."}

        if action == "selective":
            if not files:
                return {"ok": False, "summary": "action='selective' requires a non-empty list of files."}
            from harness_lite.permissions.path_guard import resolve_safe_path

            allowed_wt_files = set(wt.diff_stats.get("files") or [])
            safe_rel_files: list[str] = []
            for f in files:
                resolved = resolve_safe_path(f, self._repo_root)
                rel = resolved.relative_to(self._repo_root).as_posix()
                if allowed_wt_files and rel not in allowed_wt_files:
                    return {
                        "ok": False,
                        "summary": f"File {rel!r} was not modified in worktree {worktree_id} (modified: {sorted(allowed_wt_files)}).",
                    }
                safe_rel_files.append(rel)
            rc, _, err = await self._git("checkout", wt.branch_name, "--", *safe_rel_files)
            if rc != 0:
                return {"ok": False, "summary": f"Selective checkout failed: {err}"}
            await self._cleanup_worktree(wt)
            updated = wt.model_copy(
                update={"status": WorktreeStatus.MERGED, "updated_at": utc_now_iso()}
            )
            await self._store.save_worktree(updated)
            summary = f"Selectively applied {len(safe_rel_files)} file(s) from {wt.branch_name}: {', '.join(safe_rel_files)}"
            await self._emit_worktree_event(EventType.WORKTREE_MERGED, wt, actor_agent_id, summary)
            return {"ok": True, "summary": summary}

        # action == "merge": merge subagent branch cleanly into main workspace (abort cleanly on conflict!)
        rc, out, err = await self._git(
            "-c",
            "user.name=harness-lite",
            "-c",
            "user.email=harness-lite@local",
            "merge",
            "--no-edit",
            wt.branch_name,
        )
        if rc != 0:
            # Leave user's main workspace spotless if merge conflicts!
            await self._git("merge", "--abort")
            updated = wt.model_copy(
                update={
                    "status": WorktreeStatus.CONFLICT,
                    "diff_stats": {**wt.diff_stats, "has_conflicts": True, "merge_error": (out + "\n" + err).strip()},
                    "updated_at": utc_now_iso(),
                }
            )
            await self._store.save_worktree(updated)
            return {
                "ok": False,
                "conflict": True,
                "summary": (
                    f"Merge conflict while merging {wt.branch_name}; aborted cleanly so main workspace "
                    f"remains intact. Branch preserved for manual resolution or selective file apply.\n{out}\n{err}"
                ).strip(),
            }

        await self._cleanup_worktree(wt)
        updated = wt.model_copy(
            update={"status": WorktreeStatus.MERGED, "updated_at": utc_now_iso()}
        )
        await self._store.save_worktree(updated)
        summary = f"Merged branch {wt.branch_name} ({wt.diff_stats.get('file_count', 0)} file(s)) into workspace."
        await self._emit_worktree_event(EventType.WORKTREE_MERGED, wt, actor_agent_id, summary)
        return {"ok": True, "summary": summary}

    async def _cleanup_worktree(self, wt: WorktreeRecord) -> None:
        wt_path = Path(wt.worktree_path)
        if wt_path.exists():
            await self._git("worktree", "remove", "--force", str(wt_path))
        await self._git("worktree", "prune")
        await self._git("branch", "-D", wt.branch_name)

    async def _emit_worktree_event(
        self, et: EventType, wt: WorktreeRecord, actor_agent_id: str, summary: str
    ) -> None:
        if self._outbox is None:
            return
        await self._outbox.append_durable(
            EventEnvelope(
                event_type=et,
                session_id=wt.session_id,
                agent_id=actor_agent_id,
                request_id=new_id("req"),
                correlation_id=wt.session_id,
                payload={
                    "worktree_id": wt.worktree_id,
                    "subagent_id": wt.agent_id,
                    "branch_name": wt.branch_name,
                    "summary": summary,
                },
            ),
            publish_immediately=False,
        )
