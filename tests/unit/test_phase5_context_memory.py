"""Phase 5 tests: 4-tier incremental landmark-preserving compaction & 3-tier memory architecture.

Includes adversarial tests for sudden <15% overflow spikes, summarizer failure honest degradation,
FTS5 query injection / precision cutoff, contradiction supersession, and consolidation idempotency.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import anyio
import pytest

from harness_lite.config import CompactionSettings, ModelSpec
from harness_lite.context import CompactionTier, ContextManager, IncrementalCompactor
from harness_lite.domain import (
    AgentRecord,
    AgentState,
    CheckpointPhase,
    CheckpointRecord,
    EventEnvelope,
    EventType,
    MemoryTier,
    PendingRequestRecord,
    PendingRequestType,
    PermissionScope,
    PolicyDecision,
    SessionRecord,
    TelemetryEventType,
    ToolExecutionRecord,
    ToolExecutionStatus,
    ToolOutputRecord,
    ToolOutputStatus,
    new_id,
)
from harness_lite.memory import MemoryManager, MemoryQuery
from harness_lite.queue import EventBus, InMemoryQueueAdapter, OutboxRelay
from harness_lite.runtime import IsolatedAgentContext, ReentrantTimeoutClock
from harness_lite.storage import InMemoryPageTableWAL, SqliteStateStore


class TestIncrementalCompaction:
    def test_four_tier_threshold_classification(self) -> None:
        store = SqliteStateStore(":memory:")
        comp = IncrementalCompactor(store=store, settings=CompactionSettings())

        # 60% remaining -> IDLE (do nothing)
        t0, rem0 = comp.classify_tier(used_tokens=40_000, usable_window=100_000)
        assert t0 == CompactionTier.IDLE and rem0 == pytest.approx(60.0)

        # 35% remaining (40%..25%) -> PREPARING (async draft)
        t1, rem1 = comp.classify_tier(used_tokens=65_000, usable_window=100_000)
        assert t1 == CompactionTier.PREPARING and rem1 == pytest.approx(35.0)

        # 20% remaining (25%..15%) -> COMPACTING (selective)
        t2, rem2 = comp.classify_tier(used_tokens=80_000, usable_window=100_000)
        assert t2 == CompactionTier.COMPACTING and rem2 == pytest.approx(20.0)

        # 10% remaining (<15%) -> AGGRESSIVE (sync pre-LLM barrier)
        t3, rem3 = comp.classify_tier(used_tokens=90_000, usable_window=100_000)
        assert t3 == CompactionTier.AGGRESSIVE and rem3 == pytest.approx(10.0)

    async def test_adversarial_tier1_draft_tier2_selective_tier3_spike_and_degraded_honesty(
        self,
    ) -> None:
        store = SqliteStateStore(":memory:")
        await store.open()
        wal = InMemoryPageTableWAL()
        bus = EventBus()
        sub = bus.subscribe()
        outbox = OutboxRelay(wal=wal, store=store, queue=InMemoryQueueAdapter())

        try:
            sess = await store.create_session(SessionRecord(workspace_root="/repo", workspace_id="ws"))
            root = await store.create_agent(
                AgentRecord(
                    agent_id="ag_root",
                    session_id=sess.session_id,
                    model_ref="mock:m",
                    working_directory="/repo",
                    state=AgentState.RUNNING,
                )
            )
            # Populate SQLite ground-truth landmarks (modified file, tool error, pending question, user decision)
            cp0 = await store.save_checkpoint(
                CheckpointRecord(
                    session_id=sess.session_id,
                    agent_id=root.agent_id,
                    step_index=0,
                    phase=CheckpointPhase.BEFORE_LLM,
                    agent_state=AgentState.RUNNING,
                    wal_lsn=1,
                    request_id="req_cp0",
                )
            )
            await store.upsert_tool_execution(
                ToolExecutionRecord(
                    request_id="req_edit_auth",
                    session_id=sess.session_id,
                    agent_id=root.agent_id,
                    checkpoint_id=cp0.checkpoint_id,
                    tool_call_id="tc_e1",
                    tool_name="edit_file",
                    arguments={"path": "src/auth.py", "old_str": "a", "new_str": "b"},
                    working_directory="/repo",
                    policy_decision=PolicyDecision.ALLOW,
                    status=ToolExecutionStatus.COMPLETED,
                )
            )
            err_tout = await store.save_tool_output(
                ToolOutputRecord(
                    session_id=sess.session_id,
                    agent_id=root.agent_id,
                    tool_name="shell",
                    status=ToolOutputStatus.ERROR,
                    summary_text="AssertionError: token refresh failed",
                )
            )
            ok_tout = await store.save_tool_output(
                ToolOutputRecord(
                    session_id=sess.session_id,
                    agent_id=root.agent_id,
                    tool_name="shell",
                    status=ToolOutputStatus.OK,
                    summary_text="14 passed in 0.4s",
                )
            )
            await store.create_pending_request(
                PendingRequestRecord(
                    request_id="req_open_q",
                    session_id=sess.session_id,
                    agent_id=root.agent_id,
                    checkpoint_id=cp0.checkpoint_id,
                    request_type=PendingRequestType.USER_INPUT,
                    payload={"question": "Should refresh tokens rotate?"},
                )
            )
            await outbox.append_durable(
                EventEnvelope(
                    event_type=EventType.USER_INPUT_RECEIVED,
                    session_id=sess.session_id,
                    agent_id=root.agent_id,
                    request_id="req_pg_dec",
                    correlation_id=sess.session_id,
                    payload={"question": "Postgres version", "answer": "16"},
                ),
                publish_immediately=False,
            )

            # 1. Failing summarizer MUST produce honest degraded=True fallback while preserving ALL SQLite landmarks!
            async def _failing_summarizer(msgs: list[dict[str, Any]], ledger: Any) -> str:
                raise RuntimeError("Summarizer API 503 overloaded")

            comp = IncrementalCompactor(
                store=store,
                settings=CompactionSettings(keep_recent_turns=4, aggressive_keep_recent_turns=2),
                outbox=outbox,
                event_bus=bus,
                summarizer=_failing_summarizer,
            )

            messages = [
                {"role": "user", "content": "Build OAuth login. Never store plaintext passwords!"},
                *[
                    {"role": "assistant" if i % 2 else "user", "content": f"Turn {i}: " + ("detail " * 80)}
                    for i in range(1, 10)
                ],
            ]

            # Tier 1 async preparation completes cleanly without throwing
            task = comp.start_background_prepare(
                session_id=sess.session_id, agent_id=root.agent_id, messages=messages
            )
            assert task is not None
            await comp.wait_background_prepare(root.agent_id)
            draft = comp.get_prepared_draft(root.agent_id)
            assert draft is not None and draft.ledger.degraded is True

            # Tier 2 selective compaction promotes draft, emits CONTEXT_COMPACTED + WARNING, preserves ALL landmarks
            res2 = await comp.compact(
                session_id=sess.session_id,
                agent_id=root.agent_id,
                messages=messages,
                existing_ledger=None,
                tier=CompactionTier.COMPACTING,
                checkpoint_id=cp0.checkpoint_id,
            )
            assert res2.compacted is True
            assert res2.degraded is True
            assert res2.summary_source == "deterministic_excerpt"
            assert "503 overloaded" in (res2.failure_reason or "")
            assert len(res2.remaining_messages) == 4
            assert res2.ledger is not None
            assert "Build OAuth login" in res2.ledger.original_objective
            assert any(f.path == "src/auth.py" for f in res2.ledger.modified_files)
            assert any("AssertionError" in e.signature for e in res2.ledger.encountered_errors)
            assert any(p.tool_output_id == ok_tout.tool_output_id for p in res2.ledger.important_tool_results)
            assert any("Postgres version: 16" in d.decision for d in res2.ledger.finalized_decisions)
            assert any("refresh tokens rotate" in u for u in res2.ledger.unresolved_tasks_and_pending_questions)
            assert any("Never store plaintext" in c for c in res2.ledger.important_constraints)

            # Verify yellow WARNING telemetry was emitted
            emitted_types = []
            while not sub.queue.empty():
                emitted_types.append(sub.queue.get_nowait().event_type)
            assert TelemetryEventType.WARNING in emitted_types

            # Verify non-destructive history: tool_outputs & WAL events are completely intact!
            assert await store.get_tool_output(err_tout.tool_output_id) is not None
            assert await store.get_tool_output(ok_tout.tool_output_id) is not None

            # 2. Adversarial sudden <15% spike via ContextManager: ONE huge tool output jumps straight into Tier 3!
            ctx_mgr = ContextManager(
                workspace_id="ws",
                compactor=comp,
                compaction_settings=CompactionSettings(keep_recent_turns=6, aggressive_keep_recent_turns=2),
            )
            huge_messages = [
                {"role": "user", "content": "Analyze huge log"},
                {"role": "assistant", "content": "Reading log", "tool_calls": [{"tool_call_id": "tc_h", "name": "shell", "arguments": {"command": "cat huge.log"}}]},
                {"role": "tool", "tool_call_id": "tc_h", "tool_name": "shell", "tool_output_id": ok_tout.tool_output_id, "content": "LOG_LINE\n" * 6000},
            ]
            # Small context window (4000 tokens -> usable ~3400) so the ~13500-token tool output puts R < 15% immediately!
            ctx = IsolatedAgentContext(
                session_id=sess.session_id,
                agent_id=root.agent_id,
                parent_agent_id=None,
                agent_label="root",
                execution_id="ex1",
                checkpoint_id=cp0.checkpoint_id,
                step_index=1,
                working_directory=Path("/repo"),
                model_spec=ModelSpec(provider="mock", model_id="small", context_window=4000),
                tool_permissions=PermissionScope(),
                context_window_tokens=4000,
                timeout_clock=ReentrantTimeoutClock(None),
                cancel_scope=anyio.CancelScope(),
            )
            prepared = await ctx_mgr.prepare_context(ctx=ctx, checkpoint=cp0, messages=huge_messages)
            assert prepared.compaction_state is not None
            assert prepared.token_estimate < 3000  # Aggressively compacted pre-LLM!
            assert any("tool_output_id=" in m.content for m in prepared.messages if m.role == "tool")
        finally:
            wal.close()
            await store.close()


class TestThreeTierMemory:
    async def test_adversarial_precision_contradiction_supersession_and_idempotency(
        self, tmp_path: Path
    ) -> None:
        session_store = SqliteStateStore(":memory:")
        global_store = SqliteStateStore(":memory:")
        await session_store.open()
        await global_store.open()
        wal = InMemoryPageTableWAL()
        outbox = OutboxRelay(wal=wal, store=session_store, queue=InMemoryQueueAdapter())

        try:
            sess = await session_store.create_session(
                SessionRecord(workspace_root=str(tmp_path), workspace_id="ws_proj")
            )
            mm = MemoryManager(
                session_store=session_store,
                global_store=global_store,
                outbox=outbox,
                in_memory=True,
            )

            # 1. Synchronous landmark persistence from domain events
            await mm.on_landmark_event(
                EventEnvelope(
                    event_type=EventType.TASK_CREATED,
                    session_id=sess.session_id,
                    agent_id="ag_root",
                    request_id=new_id("req"),
                    correlation_id=sess.session_id,
                    wal_lsn=1,
                    payload={"prompt": "Migrate database driver to asyncpg"},
                )
            )
            # Old decision: Postgres 15
            await mm.record_memory(
                tier=MemoryTier.SHORT,
                scope_id=sess.session_id,
                category="decision",
                title="Postgres version",
                content="Use Postgres 15 for database deployment",
                tags=["postgres", "database"],
                file_paths=["db/config.py"],
                source_wal_lsn=2,
                importance=0.9,
                is_landmark=True,
            )
            # Promote initial decision to MTM via async consolidation
            rep1 = await mm.consolidate_now(session_id=sess.session_id, workspace_id="ws_proj")
            assert not rep1.was_cached
            assert len(rep1.promoted_to_mtm) == 1

            # Second consolidation over identical state MUST be idempotently cached!
            rep1_dup = await mm.consolidate_now(session_id=sess.session_id, workspace_id="ws_proj")
            assert rep1_dup.was_cached is True

            # 2. Contradiction: newer decision updates Postgres 15 -> Postgres 16
            await mm.record_memory(
                tier=MemoryTier.SHORT,
                scope_id=sess.session_id,
                category="decision",
                title="Postgres version",
                content="Use Postgres 16 with pgvector extension",
                tags=["postgres", "database"],
                file_paths=["db/config.py"],
                source_wal_lsn=10,
                importance=0.95,
                is_landmark=True,
            )
            # Also record a reusable user preference (promotes STM -> LTM)
            await mm.record_memory(
                tier=MemoryTier.SHORT,
                scope_id=sess.session_id,
                category="preference",
                title="Test runner preference",
                content="Always run pytest -q with concise tracebacks",
                tags=["pytest", "workflow"],
                source_wal_lsn=11,
                importance=0.9,
                is_landmark=True,
            )

            rep2 = await mm.consolidate_now(session_id=sess.session_id, workspace_id="ws_proj")
            assert not rep2.was_cached
            assert rep2.superseded_count >= 2  # Superseded old Postgres 15 in BOTH STM and MTM!
            assert len(rep2.promoted_to_mtm) == 1
            assert len(rep2.promoted_to_ltm) == 1

            # 3. Adversarial precision check:
            # Query about Postgres MUST return ONLY "Postgres 16" (never superseded "Postgres 15"!)
            pg_hits = await mm.retrieve(
                MemoryQuery(
                    session_id=sess.session_id,
                    workspace_id="ws_proj",
                    task_text='Configure "postgres" OR NOT database driver',  # Deliberate FTS5 metacharacters!
                    touched_files=["db/config.py"],
                    token_budget=1500,
                    include_pinned_session_constraints=False,
                )
            )
            assert len(pg_hits) >= 1
            assert all("Postgres 15" not in h.item.content for h in pg_hits)
            assert any("Postgres 16" in h.item.content for h in pg_hits)

            # Completely unrelated query MUST return 0 items (never dump memories "just in case"!)
            irrelevant_hits = await mm.retrieve(
                MemoryQuery(
                    session_id=sess.session_id,
                    workspace_id="ws_proj",
                    task_text="Adjust SVG favicon padding color in navbar",
                    touched_files=["frontend/favicon.svg"],
                    token_budget=1500,
                    include_pinned_session_constraints=False,
                )
            )
            assert irrelevant_hits == []

            # Cross-project LTM query from a DIFFERENT workspace retrieves user's pytest preference!
            ltm_hits = await mm.retrieve(
                MemoryQuery(
                    session_id="brand_new_session",
                    workspace_id="other_workspace",
                    task_text="How should I run pytest?",
                    token_budget=1500,
                    include_pinned_session_constraints=False,
                )
            )
            assert any("pytest -q" in h.item.content and h.item.tier == MemoryTier.LONG for h in ltm_hits)

            # Zero disk writes in --in-memory mode
            assert list(tmp_path.iterdir()) == []
        finally:
            wal.close()
            await session_store.close()
            await global_store.close()
