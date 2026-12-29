"""Post-mortem & live SessionInspector: one-command visibility into SQLite, WAL, queues, and debug logs."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from harness_lite.observability.logging import RingBufferHandler, redact_secrets
from harness_lite.storage.sqlite_store import SqliteStateStore
from harness_lite.storage.wal import PageTableWAL


class SessionInspector:
    """Collects a complete, secret-redacted diagnostic snapshot for a live or historical session."""

    @staticmethod
    async def inspect(
        store: SqliteStateStore,
        session_id: str,
        *,
        wal: PageTableWAL | None = None,
        log_ring: RingBufferHandler | None = None,
        log_path: Path | None = None,
        max_events: int = 30,
        max_logs: int = 40,
    ) -> dict[str, Any]:
        sess = await store.get_session(session_id)
        if sess is None:
            raise ValueError(f"Session {session_id!r} not found")

        agents = await store.list_agents(session_id)
        agent_views: list[dict[str, Any]] = []
        tool_exec_views: list[dict[str, Any]] = []

        for ag in agents:
            cp = await store.get_latest_checkpoint(ag.agent_id)
            agent_views.append(
                {
                    "agent_id": ag.agent_id,
                    "parent_agent_id": ag.parent_agent_id,
                    "name": ag.name,
                    "profile": ag.profile,
                    "state": ag.state.value,
                    "version": ag.version,
                    "depth": ag.depth,
                    "active_execution_id": ag.active_execution_id,
                    "model_ref": ag.model_ref,
                    "context_window": ag.context_window,
                    "working_directory": ag.working_directory,
                    "worktree_id": ag.worktree_id,
                    "turns": ag.turn_count,
                    "tool_calls": ag.tool_call_count,
                    "input_tokens": ag.total_input_tokens,
                    "output_tokens": ag.total_output_tokens,
                    "pricing_status": ag.pricing_status.value,
                    "total_cost_usd": ag.total_cost_usd,
                    "error_code": ag.error_code,
                    "error_message": ag.error_message,
                    "latest_checkpoint": (
                        {
                            "checkpoint_id": cp.checkpoint_id,
                            "step_index": cp.step_index,
                            "phase": cp.phase.value,
                            "wal_lsn": cp.wal_lsn,
                            "message_count": len(cp.messages_ref),
                            "pending_tool_calls": len(cp.pending_tool_calls),
                            "tool_output_fk_count": len(cp.tool_output_ids),
                            "compacted_up_to_lsn": (
                                cp.compaction_state.compacted_up_to_lsn
                                if cp.compaction_state
                                else 0
                            ),
                            "compaction_degraded": (
                                cp.compaction_state.degraded
                                if cp.compaction_state
                                else False
                            ),
                        }
                        if cp
                        else None
                    ),
                }
            )
            for te in (await store.list_tool_executions(ag.agent_id))[-15:]:
                tout = (
                    await store.get_tool_output(te.tool_output_id)
                    if te.tool_output_id
                    else None
                )
                tool_exec_views.append(
                    {
                        "tool_execution_id": te.tool_execution_id,
                        "agent_id": te.agent_id,
                        "request_id": te.request_id,
                        "tool_name": te.tool_name,
                        "policy_decision": te.policy_decision.value,
                        "status": te.status.value,
                        "tool_output_id": te.tool_output_id,
                        "exit_code": tout.exit_code if tout else None,
                        "duration_ms": tout.duration_ms if tout else None,
                        "truncated": tout.truncated if tout else False,
                        "summary_preview": (tout.summary_text[:180] if tout else ""),
                    }
                )

        pending_reqs = await store.list_pending_requests(session_id, status=None)
        pending_views = [
            {
                "pending_request_id": r.pending_request_id,
                "agent_id": r.agent_id,
                "request_type": r.request_type.value,
                "status": r.status.value,
                "tool_name": r.bound_tool_name,
                "consumed_at": r.consumed_at,
                "created_at": r.created_at,
                "resolved_at": r.resolved_at,
            }
            for r in pending_reqs[-25:]
        ]

        worktrees = [
            {
                "worktree_id": w.worktree_id,
                "agent_id": w.agent_id,
                "branch_name": w.branch_name,
                "status": w.status.value,
                "diff_stats": w.diff_stats,
            }
            for w in await store.list_worktrees(session_id)
        ]

        events = await store.list_events(session_id)
        event_views = [
            {
                "lsn": e.wal_lsn,
                "event_type": e.event_type.value,
                "agent_id": e.agent_id,
                "request_id": e.request_id,
                "execution_id": e.execution_id,
                "checkpoint_id": e.checkpoint_id,
                "is_landmark": e.is_landmark,
                "occurred_at": e.occurred_at.isoformat(),
                "payload": redact_secrets(e.payload),
            }
            for e in events[-max_events:]
        ]

        # Durable queue health (SQLite durable_queue_messages)
        topic = f"harness.events.{session_id}"
        q_cur = await store.conn.execute(
            """
            SELECT status, COUNT(*) AS c FROM durable_queue_messages
            WHERE topic = ? GROUP BY status
            """,
            (topic,),
        )
        queue_counts = {str(r["status"]): int(r["c"]) for r in await q_cur.fetchall()}
        dlq_cur = await store.conn.execute(
            """
            SELECT delivery_id, attempt, last_error, created_at
            FROM durable_queue_messages
            WHERE topic = ? AND status = 'DEAD_LETTER'
            ORDER BY delivery_id DESC LIMIT 10
            """,
            (topic,),
        )
        dlq_items = [dict(r) for r in await dlq_cur.fetchall()]

        # WAL Page Table summary (live WAL object or SQLite wal_page_table mirror)
        wal_summary: dict[str, Any]
        if wal is not None:
            entries = wal.page_table_entries()
            wal_summary = {
                "source": "live_wal",
                "last_lsn": wal.last_lsn,
                "page_count": len(entries),
                "states": {
                    st: sum(1 for e in entries if e.state == st)
                    for st in ("ACTIVE", "SEALED", "ARCHIVED")
                },
                "recovered_truncated_records": wal.recovered_truncated_records,
            }
        else:
            # Read persisted page_table.idx directly if log_path's session folder has wal/page_table.idx
            idx_path = (log_path.parent / "wal" / "page_table.idx") if log_path is not None else None
            if idx_path is not None and idx_path.exists():
                try:
                    idx_doc = json.loads(idx_path.read_text(encoding="utf-8"))
                    entries_list = idx_doc.get("entries") or []
                    wal_summary = {
                        "source": "page_table_idx",
                        "last_lsn": max((int(e.get("last_lsn", 0)) for e in entries_list), default=0),
                        "page_count": len(entries_list),
                        "states": {
                            st: sum(1 for e in entries_list if e.get("state") == st)
                            for st in ("ACTIVE", "SEALED", "ARCHIVED")
                        },
                    }
                except Exception:
                    idx_path = None
            if idx_path is None or not idx_path.exists():
                w_cur = await store.conn.execute(
                    "SELECT state, COUNT(*) AS c, MAX(last_lsn) AS max_lsn FROM wal_page_table WHERE session_id = ? GROUP BY state",
                    (session_id,),
                )
                w_rows = await w_cur.fetchall()
                wal_summary = {
                    "source": "sqlite_mirror",
                    "last_lsn": max((int(r["max_lsn"] or 0) for r in w_rows), default=0),
                    "page_count": sum(int(r["c"]) for r in w_rows),
                    "states": {str(r["state"]): int(r["c"]) for r in w_rows},
                }

        # Recent structured debug logs (ring buffer or debug.jsonl tail)
        recent_logs: list[dict[str, Any]] = []
        if log_ring is not None:
            recent_logs = log_ring.snapshot(limit=max_logs)
        elif log_path is not None and log_path.exists():
            lines = log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-max_logs:]
            for ln in lines:
                try:
                    recent_logs.append(json.loads(ln))
                except json.JSONDecodeError:
                    recent_logs.append({"raw": ln})

        return redact_secrets(
            {
                "session": sess.model_dump(),
                "wal": wal_summary,
                "durable_queue": {"counts": queue_counts, "dead_letters": dlq_items},
                "agents": agent_views,
                "tool_executions": tool_exec_views,
                "pending_requests": pending_views,
                "worktrees": worktrees,
                "recent_events": event_views,
                "debug_log_path": str(log_path) if log_path else None,
                "recent_logs": recent_logs,
            }
        )


def format_diagnostic_report(snapshot: dict[str, Any]) -> str:
    """Format an inspection snapshot into a crisp human-readable report for CLI/TUI debugging."""
    sess = snapshot["session"]
    wal = snapshot["wal"]
    dq = snapshot["durable_queue"]

    lines: list[str] = [
        f"=== Session Diagnostics: {sess['session_id']} ===",
        f"Workspace: {sess['workspace_root']} · Mode: {sess['permission_mode']} · Sandbox: {sess['sandbox_backend']} · Model: {sess['default_model_ref']}",
        f"WAL ({wal['source']}): last_lsn={wal['last_lsn']} · pages={wal['page_count']} · states={wal['states']}",
        f"Durable Queue: counts={dq['counts'] or {'empty': 0}} · DLQ={len(dq['dead_letters'])}",
    ]
    if snapshot.get("debug_log_path"):
        lines.append(f"Debug Log: {snapshot['debug_log_path']}")

    lines.append("\n--- Agents ---")
    for ag in snapshot["agents"]:
        indent = "  " * int(ag["depth"])
        cp = ag.get("latest_checkpoint")
        cp_s = f"cp=step:{cp['step_index']}/{cp['phase']}@lsn:{cp['wal_lsn']} msgs={cp['message_count']}" if cp else "cp=none"
        err_s = f" · ERR={ag['error_code']}: {ag['error_message']}" if ag.get("error_code") else ""
        lines.append(
            f"{indent}- {ag['name']} ({ag['agent_id'][-8:]}) [{ag['profile']}] "
            f"state={ag['state']} v={ag['version']} ctx={ag['context_window']:,} "
            f"turns={ag['turns']} tools={ag['tool_calls']} {cp_s}{err_s}"
        )

    if snapshot["pending_requests"]:
        lines.append("\n--- Pending / Resolved HITL Requests ---")
        for r in snapshot["pending_requests"][-10:]:
            lines.append(
                f"  - {r['pending_request_id'][-8:]} [{r['request_type']}] status={r['status']} "
                f"agent={r['agent_id'][-8:]} tool={r['tool_name'] or '-'} consumed={bool(r['consumed_at'])}"
            )

    if snapshot["tool_executions"]:
        lines.append("\n--- Recent Tool Executions ---")
        for te in snapshot["tool_executions"][-10:]:
            lines.append(
                f"  - {te['tool_name']} [{te['policy_decision']}/{te['status']}] "
                f"exit={te['exit_code']} dur={te['duration_ms']}ms out={te['tool_output_id'] or '-'}"
            )

    if snapshot["worktrees"]:
        lines.append("\n--- Git Worktrees ---")
        for wt in snapshot["worktrees"]:
            lines.append(
                f"  - {wt['worktree_id'][-8:]} branch={wt['branch_name']} status={wt['status']} stats={wt['diff_stats']}"
            )

    if snapshot["recent_events"]:
        lines.append("\n--- Recent WAL Events (tail) ---")
        for ev in snapshot["recent_events"][-12:]:
            lm = "*" if ev["is_landmark"] else " "
            lines.append(
                f"  LSN {ev['lsn']:>4}{lm} {ev['event_type']:<20} agent={ev['agent_id'][-8:]} req={ev['request_id'][-8:]}"
            )

    if snapshot["recent_logs"]:
        lines.append("\n--- Recent Structured Logs (tail) ---")
        for lg in snapshot["recent_logs"][-10:]:
            if "raw" in lg:
                lines.append(f"  {lg['raw']}")
            else:
                lines.append(
                    f"  [{lg.get('level')}] {lg.get('event')}: {lg.get('message')}"
                )
    return "\n".join(lines)


def export_debug_bundle(snapshot: dict[str, Any], output_path: Path) -> Path:
    """Write a complete, secret-redacted diagnostic JSON bundle to disk."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(redact_secrets(snapshot), indent=2, default=str, ensure_ascii=False),
        encoding="utf-8",
    )
    return output_path
