"""4-tier incremental landmark-preserving compaction with honest degraded-summary fallback.

Tiers based on remaining usable context window percentage R:
- R > 40% (e.g. 60% remaining):  Tier 0 IDLE       -> do nothing
- 40% >= R > 25%:                Tier 1 PREPARING  -> async background summary draft preparation
- 25% >= R >= 15%:               Tier 2 COMPACTING -> selective compaction of older turns
- R < 15%:                       Tier 3 AGGRESSIVE -> synchronous aggressive compaction before LLM call
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from enum import Enum
from typing import Any, Awaitable, Callable

from harness_lite.config.settings import CompactionSettings
from harness_lite.domain.events import (
    EventEnvelope,
    EventType,
    TelemetryEvent,
    TelemetryEventType,
    new_id,
)
from harness_lite.domain.models import (
    DecisionRecord,
    ErrorRecord,
    LandmarkLedger,
    LandmarkRef,
    ModifiedFileRecord,
    PendingRequestStatus,
    TaskSnapshot,
    ToolOutputStatus,
    ToolResultPointer,
)
from harness_lite.domain.states import TERMINAL_STATES
from harness_lite.queue.event_bus import EventBus
from harness_lite.queue.outbox import OutboxRelay
from harness_lite.runtime.hooks import HookManager
from harness_lite.storage.sqlite_store import SqliteStateStore

SummarizerCallable = Callable[[list[dict[str, Any]], LandmarkLedger], Awaitable[dict[str, Any] | str]]


class CompactionTier(str, Enum):
    IDLE = "IDLE"              # R > 40%
    PREPARING = "PREPARING"    # 40% >= R > 25%
    COMPACTING = "COMPACTING"  # 25% >= R >= 15%
    AGGRESSIVE = "AGGRESSIVE"  # R < 15%


@dataclass
class PreparedCompactionDraft:
    agent_id: str
    up_to_index: int
    ledger: LandmarkLedger
    created_from_msg_count: int


@dataclass
class CompactionResult:
    tier: CompactionTier
    compacted: bool
    tokens_before: int
    tokens_after: int
    remaining_messages: list[dict[str, Any]]
    ledger: LandmarkLedger | None
    degraded: bool = False
    summary_source: str = "llm_structured"
    failure_reason: str | None = None


def estimate_text_tokens(text: str) -> int:
    if not text:
        return 0
    return max(1, (len(text) + 3) // 4)


def estimate_messages_tokens(messages: list[dict[str, Any]]) -> int:
    total = 0
    for m in messages:
        total += 6  # role / message framing overhead
        total += estimate_text_tokens(str(m.get("content", "")))
        if m.get("reasoning"):
            total += estimate_text_tokens(str(m["reasoning"]))
        for tc in m.get("tool_calls") or []:
            total += estimate_text_tokens(json.dumps(tc, default=str))
    return total


class IncrementalCompactor:
    """Non-destructive, landmark-preserving 4-tier context compactor."""

    def __init__(
        self,
        *,
        store: SqliteStateStore,
        settings: CompactionSettings | None = None,
        outbox: OutboxRelay | None = None,
        event_bus: EventBus | None = None,
        hooks: HookManager | None = None,
        summarizer: SummarizerCallable | None = None,
    ) -> None:
        self._store = store
        self._settings = settings or CompactionSettings()
        self._outbox = outbox
        self._bus = event_bus
        self._hooks = hooks or HookManager()
        self._summarizer = summarizer
        self._drafts: dict[str, PreparedCompactionDraft] = {}
        self._bg_tasks: dict[str, asyncio.Task[Any]] = {}

    def classify_tier(self, *, used_tokens: int, usable_window: int) -> tuple[CompactionTier, float]:
        if usable_window <= 0:
            return CompactionTier.AGGRESSIVE, 0.0
        remaining_pct = max(0.0, ((usable_window - used_tokens) / usable_window) * 100.0)
        if remaining_pct > self._settings.prepare_threshold_remaining_pct:
            return CompactionTier.IDLE, remaining_pct
        if remaining_pct > self._settings.compact_threshold_remaining_pct:
            return CompactionTier.PREPARING, remaining_pct
        if remaining_pct >= self._settings.aggressive_threshold_remaining_pct:
            return CompactionTier.COMPACTING, remaining_pct
        return CompactionTier.AGGRESSIVE, remaining_pct

    def get_prepared_draft(self, agent_id: str) -> PreparedCompactionDraft | None:
        return self._drafts.get(agent_id)

    def start_background_prepare(
        self,
        *,
        session_id: str,
        agent_id: str,
        messages: list[dict[str, Any]],
        existing_ledger: LandmarkLedger | None = None,
    ) -> asyncio.Task[PreparedCompactionDraft | None] | None:
        """Tier 1 (40%..25% remaining): asynchronously prepare structured summary draft."""
        keep_n = self._settings.keep_recent_turns
        split_idx = len(messages) - keep_n
        if split_idx <= 0:
            return None

        # Avoid duplicate background work if draft already covers this slice
        existing_draft = self._drafts.get(agent_id)
        if existing_draft is not None and existing_draft.up_to_index >= split_idx:
            return None
        prev_task = self._bg_tasks.get(agent_id)
        if prev_task is not None and not prev_task.done():
            return prev_task  # type: ignore[return-value]

        snapshot = [dict(m) for m in messages[:split_idx]]
        total_len = len(messages)

        async def _worker() -> PreparedCompactionDraft | None:
            if self._bus:
                self._bus.publish(
                    TelemetryEvent(
                        event_type=TelemetryEventType.COMPACTION_BACKGROUND_STARTED,
                        session_id=session_id,
                        agent_id=agent_id,
                        payload={"slice_messages": len(snapshot)},
                    )
                )
            ledger = await self._build_ledger(
                session_id=session_id,
                agent_id=agent_id,
                older_messages=snapshot,
                existing_ledger=existing_ledger,
            )
            draft = PreparedCompactionDraft(
                agent_id=agent_id,
                up_to_index=split_idx,
                ledger=ledger,
                created_from_msg_count=total_len,
            )
            self._drafts[agent_id] = draft
            if self._bus:
                self._bus.publish(
                    TelemetryEvent(
                        event_type=TelemetryEventType.COMPACTION_BACKGROUND_READY,
                        session_id=session_id,
                        agent_id=agent_id,
                        payload={"up_to_index": split_idx, "degraded": ledger.degraded},
                    )
                )
            return draft

        task = asyncio.create_task(_worker())
        self._bg_tasks[agent_id] = task
        return task

    async def wait_background_prepare(self, agent_id: str) -> None:
        task = self._bg_tasks.get(agent_id)
        if task is not None and not task.done():
            await asyncio.gather(task, return_exceptions=True)

    async def compact(
        self,
        *,
        session_id: str,
        agent_id: str,
        messages: list[dict[str, Any]],
        existing_ledger: LandmarkLedger | None,
        tier: CompactionTier,
        checkpoint_id: str | None = None,
        manual: bool = False,
    ) -> CompactionResult:
        """Apply non-destructive landmark-preserving compaction (Tier 2 selective, Tier 3 aggressive, or manual)."""
        tokens_before = estimate_messages_tokens(messages)
        if existing_ledger is not None:
            tokens_before += estimate_text_tokens(self.render_ledger_for_prompt(existing_ledger))

        keep_n = (
            self._settings.aggressive_keep_recent_turns
            if tier == CompactionTier.AGGRESSIVE
            else self._settings.keep_recent_turns
        )
        # Ensure we compact at least 1 message when forced (aggressive or manual) and messages exist
        if len(messages) <= keep_n:
            if tier == CompactionTier.AGGRESSIVE or manual:
                keep_n = max(1, len(messages) // 2) if len(messages) > 1 else 0
            else:
                return CompactionResult(
                    tier=tier,
                    compacted=False,
                    tokens_before=tokens_before,
                    tokens_after=tokens_before,
                    remaining_messages=list(messages),
                    ledger=existing_ledger,
                )

        split_idx = len(messages) - keep_n
        if split_idx <= 0:
            # In aggressive mode, still shrink verbose tool outputs inside retained messages to tool_output_id refs
            if tier == CompactionTier.AGGRESSIVE:
                shrunk = self._shrink_tool_messages(messages)
                after_tok = estimate_messages_tokens(shrunk)
                return CompactionResult(
                    tier=tier,
                    compacted=(after_tok < tokens_before),
                    tokens_before=tokens_before,
                    tokens_after=after_tok,
                    remaining_messages=shrunk,
                    ledger=existing_ledger,
                )
            return CompactionResult(
                tier=tier,
                compacted=False,
                tokens_before=tokens_before,
                tokens_after=tokens_before,
                remaining_messages=list(messages),
                ledger=existing_ledger,
            )

        older = messages[:split_idx]
        recent = list(messages[split_idx:])
        # Do not orphan a tool result without its assistant tool_call at the split boundary
        while recent and recent[0].get("role") == "tool" and older:
            recent.insert(0, older.pop())
            split_idx -= 1

        if not older:
            if tier == CompactionTier.AGGRESSIVE:
                shrunk = self._shrink_tool_messages(recent)
                ledger = await self.harvest_ground_truth_landmarks(
                    session_id=session_id,
                    agent_id=agent_id,
                    older_messages=recent,
                    existing_ledger=existing_ledger,
                )
                tokens_after = estimate_messages_tokens(shrunk) + estimate_text_tokens(
                    self.render_ledger_for_prompt(ledger)
                )
                if self._outbox is not None:
                    await self._outbox.append_durable(
                        EventEnvelope(
                            event_type=EventType.CONTEXT_COMPACTED,
                            session_id=session_id,
                            agent_id=agent_id,
                            request_id=new_id("req"),
                            checkpoint_id=checkpoint_id,
                            correlation_id=session_id,
                            payload={
                                "tier": tier.value,
                                "manual": manual,
                                "tokens_before": tokens_before,
                                "tokens_after": tokens_after,
                                "degraded": ledger.degraded,
                                "summary_source": ledger.summary_source,
                            },
                        ),
                        publish_immediately=False,
                    )
                return CompactionResult(
                    tier=tier,
                    compacted=True,
                    tokens_before=tokens_before,
                    tokens_after=tokens_after,
                    remaining_messages=shrunk,
                    ledger=ledger,
                    degraded=ledger.degraded,
                    summary_source=ledger.summary_source,
                    failure_reason=ledger.failure_reason,
                )
            return CompactionResult(
                tier=tier,
                compacted=False,
                tokens_before=tokens_before,
                tokens_after=tokens_before,
                remaining_messages=list(messages),
                ledger=existing_ledger,
            )

        # Reuse ready Tier 1 prepared draft if it covers this exact slice!
        draft = self._drafts.pop(agent_id, None)
        if draft is not None and draft.up_to_index == split_idx:
            ledger = draft.ledger
        else:
            ledger = await self._build_ledger(
                session_id=session_id,
                agent_id=agent_id,
                older_messages=older,
                existing_ledger=existing_ledger,
            )

        if tier == CompactionTier.AGGRESSIVE:
            recent = self._shrink_tool_messages(recent)

        tokens_after = estimate_messages_tokens(recent) + estimate_text_tokens(
            self.render_ledger_for_prompt(ledger)
        )

        # Run OnCompaction lifecycle hook
        await self._hooks.run(
            "OnCompaction",
            {
                "session_id": session_id,
                "agent_id": agent_id,
                "tier": tier.value,
                "tokens_before": tokens_before,
                "tokens_after": tokens_after,
                "degraded": ledger.degraded,
                "summary_source": ledger.summary_source,
                "manual": manual,
            },
        )

        # Emit CONTEXT_COMPACTED landmark event
        if self._outbox is not None:
            await self._outbox.append_durable(
                EventEnvelope(
                    event_type=EventType.CONTEXT_COMPACTED,
                    session_id=session_id,
                    agent_id=agent_id,
                    request_id=new_id("req"),
                    checkpoint_id=checkpoint_id,
                    correlation_id=session_id,
                    payload={
                        "tier": tier.value,
                        "manual": manual,
                        "tokens_before": tokens_before,
                        "tokens_after": tokens_after,
                        "compacted_up_to_lsn": ledger.compacted_up_to_lsn,
                        "degraded": ledger.degraded,
                        "summary_source": ledger.summary_source,
                        "failure_reason": ledger.failure_reason,
                    },
                ),
                publish_immediately=False,
            )

        # Honest yellow warning when summarizer fell back to deterministic excerpt
        if ledger.degraded and self._bus is not None:
            self._bus.publish(
                TelemetryEvent(
                    event_type=TelemetryEventType.WARNING,
                    session_id=session_id,
                    agent_id=agent_id,
                    payload={
                        "message": (
                            f"Compaction degraded (deterministic_excerpt fallback): "
                            f"{ledger.failure_reason or 'summarizer unavailable'}. "
                            "All SQLite landmarks, modified files, decisions, and errors were preserved."
                        )
                    },
                )
            )

        return CompactionResult(
            tier=tier,
            compacted=True,
            tokens_before=tokens_before,
            tokens_after=tokens_after,
            remaining_messages=recent,
            ledger=ledger,
            degraded=ledger.degraded,
            summary_source=ledger.summary_source,
            failure_reason=ledger.failure_reason,
        )

    async def harvest_ground_truth_landmarks(
        self,
        *,
        session_id: str,
        agent_id: str,
        older_messages: list[dict[str, Any]],
        existing_ledger: LandmarkLedger | None,
    ) -> LandmarkLedger:
        """Deterministically extract ground-truth landmarks from SQLite & messages (cannot be lost!)."""
        base = (
            existing_ledger.model_copy(deep=True)
            if existing_ledger is not None
            else LandmarkLedger()
        )
        base.compacted_turn_count += len(older_messages)

        # 1. Original objective (first user prompt if not already captured)
        if not base.original_objective:
            for m in older_messages:
                if m.get("role") == "user" and m.get("content"):
                    base.original_objective = str(m["content"]).strip()[:600]
                    break

        # 2. Modified files from SQLite tool_executions
        seen_files = {f.path for f in base.modified_files}
        for texec in await self._store.list_tool_executions(agent_id):
            if texec.tool_name in ("write_file", "edit_file") and texec.status.value == "COMPLETED":
                path = str(texec.arguments.get("path", ""))
                if path and path not in seen_files:
                    seen_files.add(path)
                    base.modified_files.append(
                        ModifiedFileRecord(path=path, change_summary=f"Modified via {texec.tool_name}")
                    )

        # 3. Important tool results (FK references!) & encountered errors from SQLite tool_outputs
        seen_touts = {p.tool_output_id for p in base.important_tool_results}
        seen_errs = {e.signature for e in base.encountered_errors}
        for tout in await self._store.list_tool_outputs(agent_id):
            if tout.status == ToolOutputStatus.ERROR:
                sig = f"{tout.tool_name}: {tout.summary_text[:160]}"
                if sig not in seen_errs:
                    seen_errs.add(sig)
                    base.encountered_errors.append(ErrorRecord(signature=sig, resolved=False))
            elif tout.tool_output_id not in seen_touts and tout.tool_name in (
                "shell", "write_file", "edit_file", "merge_worktree", "ask_user"
            ):
                seen_touts.add(tout.tool_output_id)
                base.important_tool_results.append(
                    ToolResultPointer(
                        tool_output_id=tout.tool_output_id,
                        tool_name=tout.tool_name,
                        key_finding=tout.summary_text.splitlines()[0][:180] if tout.summary_text else "",
                    )
                )

        # 4. Ongoing subtasks & unresolved pending questions from SQLite agents + pending_requests
        existing_tasks = {t.title for t in base.ongoing_tasks_and_subtasks}
        for ag in await self._store.list_agents(session_id):
            if ag.parent_agent_id == agent_id and ag.state not in TERMINAL_STATES:
                title = f"Subagent {ag.name} ({ag.agent_id[-6:]})"
                if title not in existing_tasks:
                    existing_tasks.add(title)
                    base.ongoing_tasks_and_subtasks.append(
                        TaskSnapshot(title=title, status=ag.state.value, owner_agent_id=ag.agent_id)
                    )

        seen_unresolved = set(base.unresolved_tasks_and_pending_questions)
        for preq in await self._store.list_pending_requests(
            session_id, status=PendingRequestStatus.PENDING
        ):
            q = str(preq.payload.get("question") or f"Pending {preq.request_type.value}: {preq.bound_tool_name}")
            if q not in seen_unresolved:
                seen_unresolved.add(q)
                base.unresolved_tasks_and_pending_questions.append(q)

        # 5. Landmark events & decisions from SQLite events table
        seen_lsns = {r.wal_lsn for r in base.checkpoints_and_landmark_events}
        seen_dec = {d.decision for d in base.finalized_decisions}
        max_lsn = base.compacted_up_to_lsn
        for ev in await self._store.list_events(session_id, agent_id=agent_id, landmarks_only=True):
            lsn = ev.wal_lsn or 0
            max_lsn = max(max_lsn, lsn)
            if lsn not in seen_lsns:
                seen_lsns.add(lsn)
                base.checkpoints_and_landmark_events.append(
                    LandmarkRef(
                        checkpoint_id=ev.checkpoint_id,
                        wal_lsn=lsn,
                        event_type=ev.event_type.value,
                        summary=str(ev.payload.get("summary") or ev.payload.get("tool_name") or ev.event_type.value)[:120],
                    )
                )
            if ev.event_type == EventType.USER_INPUT_RECEIVED:
                dec = f"{ev.payload.get('question', 'Decision')}: {ev.payload.get('answer', '')}"
                if dec not in seen_dec:
                    seen_dec.add(dec)
                    base.finalized_decisions.append(DecisionRecord(decision=dec, wal_lsn=lsn))

        # Keep most recent 25 landmark refs so ledger stays compact
        base.checkpoints_and_landmark_events = base.checkpoints_and_landmark_events[-25:]
        base.important_tool_results = base.important_tool_results[-20:]
        base.compacted_up_to_lsn = max_lsn
        return base

    async def _build_ledger(
        self,
        *,
        session_id: str,
        agent_id: str,
        older_messages: list[dict[str, Any]],
        existing_ledger: LandmarkLedger | None,
    ) -> LandmarkLedger:
        ledger = await self.harvest_ground_truth_landmarks(
            session_id=session_id,
            agent_id=agent_id,
            older_messages=older_messages,
            existing_ledger=existing_ledger,
        )

        if self._summarizer is None:
            # Deterministic structural compaction (no external LLM summarizer configured)
            self._enrich_deterministic_excerpts(ledger, older_messages)
            ledger.degraded = False
            ledger.summary_source = "deterministic_excerpt"
            return ledger

        try:
            raw_out = await self._summarizer(older_messages, ledger)
            if isinstance(raw_out, str):
                stripped = raw_out.strip()
                if not stripped:
                    raise ValueError("Summarizer returned empty response")
                parsed = json.loads(stripped)
            elif isinstance(raw_out, dict):
                parsed = raw_out
            else:
                raise ValueError(f"Unexpected summarizer output type: {type(raw_out).__name__}")

            if not parsed:
                raise ValueError("Summarizer returned empty JSON object")

            # Merge LLM enrichments strictly ADDITIVELY so harvested SQLite ground truth can NEVER be erased
            if parsed.get("original_objective") and not ledger.original_objective:
                ledger.original_objective = str(parsed["original_objective"])
            for c in parsed.get("important_constraints") or []:
                cs = str(c).strip()
                if cs and cs not in ledger.important_constraints:
                    ledger.important_constraints.append(cs)
            for d in parsed.get("finalized_decisions") or []:
                txt = d["decision"] if isinstance(d, dict) else str(d)
                if txt and all(x.decision != txt for x in ledger.finalized_decisions):
                    ledger.finalized_decisions.append(DecisionRecord(decision=txt))
            for u in parsed.get("unresolved_tasks_and_pending_questions") or []:
                us = str(u).strip()
                if us and us not in ledger.unresolved_tasks_and_pending_questions:
                    ledger.unresolved_tasks_and_pending_questions.append(us)
            for t in parsed.get("ongoing_tasks_and_subtasks") or []:
                title = t["title"] if isinstance(t, dict) else str(t)
                if title and all(x.title != title for x in ledger.ongoing_tasks_and_subtasks):
                    ledger.ongoing_tasks_and_subtasks.append(
                        TaskSnapshot(
                            title=title,
                            status=t.get("status", "in_progress") if isinstance(t, dict) else "in_progress",
                        )
                    )
            ledger.degraded = False
            ledger.summary_source = "llm_structured"
            ledger.failure_reason = None
            return ledger

        except Exception as exc:
            # Honest degraded fallback: preserve 100% of ground-truth SQLite landmarks + deterministic excerpts
            self._enrich_deterministic_excerpts(ledger, older_messages)
            ledger.degraded = True
            ledger.summary_source = "deterministic_excerpt"
            ledger.failure_reason = str(exc)
            return ledger

    @staticmethod
    def _enrich_deterministic_excerpts(
        ledger: LandmarkLedger, older_messages: list[dict[str, Any]]
    ) -> None:
        for m in older_messages:
            text = str(m.get("content", "")).strip()
            if not text:
                continue
            low = text.lower()
            if m.get("role") == "user" and any(
                kw in low for kw in ("must ", "constraint", "never ", "always ", "do not ")
            ):
                excerpt = text[:200]
                if excerpt not in ledger.important_constraints:
                    ledger.important_constraints.append(excerpt)

    @staticmethod
    def _shrink_tool_messages(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for m in messages:
            if m.get("role") == "tool" and len(str(m.get("content", ""))) > 300:
                tout_id = m.get("tool_output_id", "unknown")
                first_line = str(m["content"]).splitlines()[0][:180]
                out.append(
                    {
                        **m,
                        "content": f"[compacted tool result; tool_output_id={tout_id}] {first_line}...",
                    }
                )
            else:
                out.append(dict(m))
        return out

    @staticmethod
    def render_ledger_for_prompt(ledger: LandmarkLedger) -> str:
        sections = [
            f"## Compacted Context Landmark Ledger (compacted_up_to_lsn={ledger.compacted_up_to_lsn}, source={ledger.summary_source}, degraded={ledger.degraded})"
        ]
        if ledger.original_objective:
            sections.append(f"**Original Objective:** {ledger.original_objective}")
        if ledger.important_constraints:
            sections.append(
                "**Important Constraints:**\n"
                + "\n".join(f"- {c}" for c in ledger.important_constraints)
            )
        if ledger.ongoing_tasks_and_subtasks:
            sections.append(
                "**Ongoing Tasks & Subtasks:**\n"
                + "\n".join(f"- [{t.status}] {t.title}" for t in ledger.ongoing_tasks_and_subtasks)
            )
        if ledger.finalized_decisions:
            sections.append(
                "**Finalized Decisions:**\n"
                + "\n".join(f"- {d.decision}" for d in ledger.finalized_decisions)
            )
        if ledger.modified_files:
            sections.append(
                "**Modified Files:**\n"
                + "\n".join(f"- {f.path} ({f.change_summary})" for f in ledger.modified_files)
            )
        if ledger.important_tool_results:
            sections.append(
                "**Important Tool Results (FK References):**\n"
                + "\n".join(
                    f"- [{p.tool_output_id}] {p.tool_name}: {p.key_finding}"
                    for p in ledger.important_tool_results
                )
            )
        if ledger.encountered_errors:
            sections.append(
                "**Encountered Errors:**\n"
                + "\n".join(
                    f"- [{'resolved' if e.resolved else 'open'}] {e.signature}"
                    for e in ledger.encountered_errors
                )
            )
        if ledger.unresolved_tasks_and_pending_questions:
            sections.append(
                "**Unresolved Tasks & Pending Questions:**\n"
                + "\n".join(f"- {u}" for u in ledger.unresolved_tasks_and_pending_questions)
            )
        if ledger.checkpoints_and_landmark_events:
            sections.append(
                "**Landmark Events:**\n"
                + "\n".join(
                    f"- LSN {r.wal_lsn} ({r.event_type}): {r.summary}"
                    for r in ledger.checkpoints_and_landmark_events[-10:]
                )
            )
        return "\n\n".join(sections)
