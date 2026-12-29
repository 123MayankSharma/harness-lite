"""Phase 1 tests: Domain models, Page-Table WAL, SQLite store, idempotency, and crash recovery.

Includes full adversarial red-team test vectors for Phase 1 sign-off.
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from pathlib import Path

import pytest

from harness_lite.domain import (
    AgentRecord,
    AgentState,
    CheckpointPhase,
    CheckpointRecord,
    EventEnvelope,
    EventType,
    FencingViolationError,
    IdempotencyConflictError,
    InvalidStateTransitionError,
    PendingRequestRecord,
    PendingRequestStatus,
    PendingRequestType,
    PolicyDecision,
    SessionRecord,
    StaleStateTransitionError,
    ToolCallBinding,
    ToolExecutionRecord,
    ToolExecutionStatus,
    ToolOutputRecord,
    ToolOutputStatus,
    WALCorruptionError,
    deterministic_request_id,
    new_id,
    validate_transition,
)
from harness_lite.storage import (
    EventProjector,
    IdempotencyLedger,
    InMemoryPageTableWAL,
    PageTableWAL,
    SqliteStateStore,
    StartupRecoveryManager,
)
from harness_lite.storage.wal import PAGE_HEADER_SIZE


def _make_event(
    *,
    session_id: str = "sess_1",
    agent_id: str = "ag_root",
    event_type: EventType = EventType.TASK_CREATED,
    payload: dict | None = None,
    execution_id: str | None = None,
    checkpoint_id: str | None = None,
) -> EventEnvelope:
    return EventEnvelope(
        event_type=event_type,
        session_id=session_id,
        agent_id=agent_id,
        request_id=new_id("req"),
        execution_id=execution_id,
        checkpoint_id=checkpoint_id,
        correlation_id="corr_1",
        payload=payload or {},
    )


class TestDomainAndBindings:
    def test_state_machine_transition_matrix(self) -> None:
        validate_transition(AgentState.CREATED, AgentState.READY)
        validate_transition(AgentState.READY, AgentState.RUNNING)
        validate_transition(AgentState.RUNNING, AgentState.WAITING_FOR_APPROVAL)
        validate_transition(AgentState.RUNNING, AgentState.WAITING_FOR_INPUT)
        validate_transition(AgentState.RUNNING, AgentState.BLOCKED)
        validate_transition(AgentState.RUNNING, AgentState.PAUSED)
        validate_transition(AgentState.RUNNING, AgentState.COMPLETED)

        with pytest.raises(InvalidStateTransitionError):
            validate_transition(AgentState.CREATED, AgentState.RUNNING)
        with pytest.raises(InvalidStateTransitionError):
            validate_transition(AgentState.WAITING_FOR_INPUT, AgentState.RUNNING)
        with pytest.raises(InvalidStateTransitionError):
            validate_transition(AgentState.COMPLETED, AgentState.READY)
        # Explicit re-arm allowed for root interactive turn continuation
        validate_transition(AgentState.COMPLETED, AgentState.READY, allow_rearm_terminal=True)

    def test_tool_call_binding_fingerprint_and_tamper_detection(self) -> None:
        b1 = ToolCallBinding(
            request_id="req_1",
            session_id="sess_1",
            agent_id="ag_1",
            checkpoint_id="chk_1",
            tool_call_id="call_1",
            tool_name="shell",
            arguments={"cmd": "pytest", "timeout": 30},
            working_directory="/workspace",
        )
        # Identical args in different dict key order produce identical hash & fingerprint
        b2 = ToolCallBinding(
            request_id="req_1",
            session_id="sess_1",
            agent_id="ag_1",
            checkpoint_id="chk_1",
            tool_call_id="call_1",
            tool_name="shell",
            arguments={"timeout": 30, "cmd": "pytest"},
            working_directory="/workspace",
        )
        assert b1.args_sha256 == b2.args_sha256
        assert b1.binding_fingerprint() == b2.binding_fingerprint()

        # Mutating ANY bound field changes the cryptographic fingerprint
        for overrides in [
            {"agent_id": "ag_2"},
            {"session_id": "sess_2"},
            {"checkpoint_id": "chk_2"},
            {"request_id": "req_2"},
            {"tool_name": "edit_file"},
            {"arguments": {"cmd": "pytest -k foo", "timeout": 30}},
            {"working_directory": "/other"},
        ]:
            mutated = b1.model_copy(update={**overrides, "args_sha256": ""})
            mutated = ToolCallBinding(**mutated.model_dump(exclude={"args_sha256"}))
            assert mutated.binding_fingerprint() != b1.binding_fingerprint()

        # Supplying mismatched args_sha256 is rejected at construction
        with pytest.raises(ValueError, match="args_sha256"):
            ToolCallBinding(
                request_id="req_1",
                session_id="sess_1",
                agent_id="ag_1",
                checkpoint_id="chk_1",
                tool_call_id="call_1",
                tool_name="shell",
                arguments={"cmd": "rm -rf /"},
                args_sha256=b1.args_sha256,
                working_directory="/workspace",
            )


class TestPageTableWAL:
    def test_append_lookup_rollover_and_reopen(self, tmp_path: Path) -> None:
        wal_dir = tmp_path / "wal"
        wal = PageTableWAL(wal_dir, page_size=2048, max_pages_per_segment=2)
        lsns: list[int] = []
        for i in range(25):
            res = wal.append(
                _make_event(
                    event_type=EventType.MODEL_RESPONSE,
                    payload={"idx": i, "text": "x" * 180},
                )
            )
            lsns.append(res.lsn)

        assert lsns == list(range(1, 26))
        entries = wal.page_table_entries()
        assert len(entries) >= 3
        assert max(e.segment_id for e in entries) >= 2  # Segment rollover exercised

        # O(log P) exact lookup & range iteration
        rec12 = wal.get_by_lsn(12)
        assert rec12 is not None and rec12.payload["idx"] == 11
        assert wal.get_by_lsn(999) is None
        sliced = list(wal.iter_from_lsn(20))
        assert [r.wal_lsn for r in sliced] == list(range(20, 26))

        # Archive old sealed pages
        archived = wal.archive_sealed_pages_before(entries[0].last_lsn)
        assert archived >= 1
        wal.close()

        # Reopen and verify full integrity + archived state preserved
        wal2 = PageTableWAL(wal_dir, page_size=2048, max_pages_per_segment=2)
        assert wal2.last_lsn == 25
        assert wal2.get_by_lsn(1) is not None
        assert wal2.get_by_lsn(25) is not None
        assert wal2.page_table_entries()[0].state == "ARCHIVED"
        wal2.close()

    def test_adversarial_missing_and_corrupted_page_table_index(self, tmp_path: Path) -> None:
        wal_dir = tmp_path / "wal"
        wal = PageTableWAL(wal_dir, page_size=2048, max_pages_per_segment=3)
        for i in range(10):
            wal.append(_make_event(payload={"i": i, "pad": "a" * 200}))
        wal.close()

        # Attack 1: Delete page_table.idx completely
        (wal_dir / "page_table.idx").unlink()
        wal2 = PageTableWAL(wal_dir, page_size=2048, max_pages_per_segment=3)
        assert wal2.last_lsn == 10
        assert [e.payload["i"] for e in wal2.iter_from_lsn(1)] == list(range(10))
        wal2.close()

        # Attack 2: Overwrite page_table.idx with garbage JSON
        (wal_dir / "page_table.idx").write_text("{corrupt!!", encoding="utf-8")
        wal3 = PageTableWAL(wal_dir, page_size=2048, max_pages_per_segment=3)
        assert wal3.last_lsn == 10
        assert wal3.get_by_lsn(7) is not None and wal3.get_by_lsn(7).payload["i"] == 6
        wal3.close()

    def test_adversarial_torn_tail_and_unaligned_segment(self, tmp_path: Path) -> None:
        wal_dir = tmp_path / "wal"
        wal = PageTableWAL(wal_dir, page_size=4096)
        r1 = wal.append(_make_event(payload={"step": 1}))
        r2 = wal.append(_make_event(payload={"step": 2}))
        r3 = wal.append(_make_event(payload={"step": 3}))
        wal.close()

        # Attack 1: Corrupt the 3rd record's payload bytes (torn tail write on active page)
        seg_path = wal_dir / "wal_000001.seg"
        data = bytearray(seg_path.read_bytes())
        corrupt_pos = r3.byte_offset + 30
        data[corrupt_pos : corrupt_pos + 10] = b"\xff" * 10
        # Also append unaligned partial page garbage bytes at EOF
        data.extend(b"PARTIAL_WRITE_CRASH" * 10)
        seg_path.write_bytes(bytes(data))

        wal2 = PageTableWAL(wal_dir, page_size=4096)
        assert wal2.recovered_truncated_records >= 2
        assert wal2.last_lsn == r2.lsn
        assert wal2.get_by_lsn(1) is not None
        assert wal2.get_by_lsn(2) is not None
        assert wal2.get_by_lsn(3) is None

        # Appending new records after recovery works cleanly with monotonic LSN=3
        r_new = wal2.append(_make_event(payload={"step": "recovered_3"}))
        assert r_new.lsn == 3
        wal2.close()

        wal3 = PageTableWAL(wal_dir, page_size=4096)
        assert wal3.get_by_lsn(3) is not None
        assert wal3.get_by_lsn(3).payload["step"] == "recovered_3"
        wal3.close()

    def test_adversarial_historical_sealed_page_corruption_raises(self, tmp_path: Path) -> None:
        wal_dir = tmp_path / "wal"
        wal = PageTableWAL(wal_dir, page_size=2048)
        for i in range(15):
            wal.append(_make_event(payload={"i": i, "pad": "z" * 200}))
        wal.close()

        # Flip a byte inside sealed historical Page 0 (NOT the tail)
        seg_path = wal_dir / "wal_000001.seg"
        data = bytearray(seg_path.read_bytes())
        data[PAGE_HEADER_SIZE + 40] ^= 0xFF
        seg_path.write_bytes(bytes(data))

        for _ in range(2):
            with pytest.raises(WALCorruptionError):
                PageTableWAL(wal_dir, page_size=2048)

    def test_adversarial_oversized_multi_page_record_and_torn_span_cleanup(
        self, tmp_path: Path
    ) -> None:
        wal_dir = tmp_path / "wal"
        wal = PageTableWAL(wal_dir, page_size=2048, max_pages_per_segment=10)
        wal.append(_make_event(payload={"kind": "small_before"}))
        big_text = "MEGA_PAYLOAD_" * 500  # ~6.5 KiB -> spans 4 pages at 2048 B/page
        r_big = wal.append(_make_event(payload={"kind": "huge", "blob": big_text}))
        r_after = wal.append(_make_event(payload={"kind": "small_after"}))
        wal.close()

        # Reopen and verify multi-page record integrity
        wal2 = PageTableWAL(wal_dir, page_size=2048, max_pages_per_segment=10)
        loaded_big = wal2.get_by_lsn(r_big.lsn)
        assert loaded_big is not None
        assert loaded_big.payload["blob"] == big_text
        assert wal2.get_by_lsn(r_after.lsn) is not None
        # Add another oversized record at tail, then simulate crash cutting off its last continuation page
        r_big_tail = wal2.append(_make_event(payload={"kind": "tail_huge", "blob": "T" * 5000}))
        head_entry = [e for e in wal2.page_table_entries() if e.first_lsn == r_big_tail.lsn and not e.is_continuation][0]
        assert head_entry.span_pages >= 3
        wal2.close()

        # Chop off the last page from segment file (simulating crash mid-multi-page write)
        seg_path = wal_dir / "wal_000001.seg"
        raw = seg_path.read_bytes()
        seg_path.write_bytes(raw[: -2048])

        wal3 = PageTableWAL(wal_dir, page_size=2048, max_pages_per_segment=10)
        assert wal3.recovered_truncated_records >= 1
        assert wal3.last_lsn == r_after.lsn
        assert wal3.get_by_lsn(r_big_tail.lsn) is None
        # Append a normal small event and reopen AGAIN to prove zombie continuation pages were physically wiped
        r_clean = wal3.append(_make_event(payload={"kind": "post_span_recovery"}))
        assert r_clean.lsn == r_after.lsn + 1
        wal3.close()

        wal4 = PageTableWAL(wal_dir, page_size=2048, max_pages_per_segment=10)
        assert wal4.recovered_truncated_records == 0
        assert wal4.last_lsn == r_clean.lsn
        assert wal4.get_by_lsn(r_clean.lsn).payload["kind"] == "post_span_recovery"
        wal4.close()

    def test_in_memory_wal_zero_disk_writes(self, tmp_path: Path) -> None:
        wal = InMemoryPageTableWAL(page_size=2048)
        for i in range(8):
            wal.append(_make_event(payload={"i": i, "data": "m" * 400}))
        assert wal.last_lsn == 8
        assert wal.get_by_lsn(5).payload["i"] == 4
        wal.close()
        assert list(tmp_path.iterdir()) == []

    def test_adversarial_wal_exclusive_writer_lock(self, tmp_path: Path) -> None:
        from harness_lite.domain import WALReadError

        wal_dir = tmp_path / "wal_locked"
        wal1 = PageTableWAL(wal_dir, page_size=2048)
        try:
            with pytest.raises(WALReadError, match="already locked"):
                PageTableWAL(wal_dir, page_size=2048)
        finally:
            wal1.close()
        # Once closed, a second writer can acquire cleanly
        wal2 = PageTableWAL(wal_dir, page_size=2048)
        wal2.close()


class TestSqliteIdempotencyAndRecovery:
    async def test_session_history_projections_and_literal_id_search(self) -> None:
        store = SqliteStateStore(":memory:")
        await store.open()
        try:
            recent = "2026-02-01T00:00:00+00:00"
            older = "2026-01-01T00:00:00+00:00"
            for session_id, workspace_id, updated_at in [
                ("old_Ab%cd", "ws", recent),
                ("new_AbXcd", "ws", recent),
                ("prior-Ab%cd", "ws", older),
                ("active_Ab%cd", "ws", recent),
                ("other_Ab%cd", "elsewhere", recent),
            ]:
                await store.create_session(
                    SessionRecord(
                        session_id=session_id,
                        workspace_root="/repo",
                        workspace_id=workspace_id,
                        updated_at=updated_at,
                    )
                )

            latest = await store.get_latest_session(workspace_id="ws", exclude_session_id="active_Ab%cd")
            assert latest is not None and latest.session_id == "new_AbXcd"
            await store.conn.execute("UPDATE sessions SET metadata_json = 'not JSON'")
            page = await store.list_session_summaries(workspace_id="ws", limit=2, offset=1)
            assert [(item.session_id, item.status, item.updated_at) for item in page] == [
                ("new_AbXcd", "ACTIVE", recent),
                ("old_Ab%cd", "ACTIVE", recent),
            ]
            assert not hasattr(page[0], "metadata")
            assert await store.list_session_summaries(workspace_id="ws", limit=-1) == []

            async def ids(query: str = "", limit: int = 12) -> list[str]:
                return await store.list_session_ids(
                    workspace_id="ws", exclude_session_id="active_Ab%cd", query=query, limit=limit
                )

            assert await ids() == ["new_AbXcd", "old_Ab%cd", "prior-Ab%cd"]
            assert await ids("aB%", limit=1) == ["old_Ab%cd"]
            assert await ids("_ab") == ["new_AbXcd", "old_Ab%cd"]
            assert await ids("missing") == []
            assert await ids(limit=-1) == []
        finally:
            await store.close()

    async def test_new_task_advances_session_recency_in_event_transaction(self) -> None:
        store = SqliteStateStore(":memory:")
        await store.open()
        try:
            initial = "2026-01-01T00:00:00+00:00"
            for session_id in ("resumed", "other"):
                await store.create_session(
                    SessionRecord(
                        session_id=session_id, workspace_root="/repo", workspace_id="ws", updated_at=initial
                    )
                )
            projector = EventProjector(store)
            activity = datetime.fromisoformat("2026-02-01T00:00:00+00:00")
            task = _make_event(session_id="resumed").model_copy(
                update={"wal_lsn": 1, "occurred_at": activity}
            )
            statements: list[str] = []
            await store.conn.set_trace_callback(statements.append)
            assert await projector.project_event(task)
            await store.conn.set_trace_callback(None)
            assert sum(sql.startswith("COMMIT") for sql in statements) == 1

            later = datetime.fromisoformat("2026-03-01T00:00:00+00:00")
            assert not await projector.project_event(task.model_copy(update={"occurred_at": later}))
            stale = _make_event(session_id="resumed").model_copy(
                update={"wal_lsn": 2, "occurred_at": datetime.fromisoformat(initial)}
            )
            assert await projector.project_event(stale)
            other_event = _make_event(session_id="resumed", event_type=EventType.AGENT_STARTED)
            assert await projector.project_event(
                other_event.model_copy(update={"wal_lsn": 3, "occurred_at": later})
            )
            summaries = await store.list_session_summaries(workspace_id="ws")
            assert [(item.session_id, item.updated_at) for item in summaries] == [
                ("resumed", activity.isoformat()),
                ("other", initial),
            ]
        finally:
            await store.close()

    async def test_latest_follows_agent_activity_and_skips_unused_sessions(self) -> None:
        store = SqliteStateStore(":memory:")
        await store.open()
        try:
            for session_id, state, updated_at in (
                ("interrupted", AgentState.BLOCKED, "2026-01-01T00:00:00+00:00"),
                ("finished", AgentState.COMPLETED, "2026-01-02T00:00:00+00:00"),
                ("unused", AgentState.CREATED, "2026-01-05T00:00:00+00:00"),
            ):
                await store.create_session(
                    SessionRecord(
                        session_id=session_id, workspace_root="/repo", workspace_id="ws", updated_at=updated_at
                    )
                )
                await store.create_agent(
                    AgentRecord(
                        agent_id=f"ag_{session_id}", session_id=session_id, model_ref="mock:m",
                        working_directory="/repo", state=state,
                    )
                )
            latest = await store.get_latest_session(workspace_id="ws")
            assert latest is not None and latest.session_id == "finished"

            tool_done = _make_event(session_id="interrupted", event_type=EventType.TOOL_COMPLETED)
            occurred_at = datetime.fromisoformat("2026-01-03T00:00:00+00:00")
            await store.record_event(
                tool_done.model_copy(update={"wal_lsn": 1, "occurred_at": occurred_at}),
                wal_page_id=1,
                wal_byte_offset=0,
            )
            latest = await store.get_latest_session(workspace_id="ws")
            assert latest is not None and latest.session_id == "interrupted"
            progress = {s.session_id: s.progress for s in await store.list_session_summaries(workspace_id="ws")}
            assert progress == {"interrupted": "interrupted", "finished": "completed", "unused": "created"}
        finally:
            await store.close()

    async def test_v3_upgrade_names_sessions_and_repairs_activity_time(self, tmp_path: Path) -> None:
        store = SqliteStateStore(tmp_path / "index.db")
        await store.open()
        try:
            await store.create_session(
                SessionRecord(
                    session_id="old", workspace_root="/repo", workspace_id="ws",
                    updated_at="2026-01-01T00:00:00+00:00",
                )
            )
            root = await store.create_agent(
                AgentRecord(session_id="old", model_ref="mock:m", working_directory="/repo")
            )
            await store.save_checkpoint(
                CheckpointRecord(
                    session_id="old", agent_id=root.agent_id, step_index=0, phase=CheckpointPhase.BEFORE_LLM,
                    agent_state=AgentState.READY, wal_lsn=1, request_id="req",
                    messages_ref=[{"role": "user", "content": "Fix the\n  login page"}],
                )
            )
            await store.conn.execute("ALTER TABLE sessions DROP COLUMN name")
            await store.conn.execute("PRAGMA user_version = 3")
            await store.close()
            await store.open()
            upgraded = await store.get_session("old")
            assert upgraded is not None and upgraded.name == "Fix the login page"
            agent = await store.get_agent(root.agent_id)
            assert agent is not None and upgraded.updated_at == agent.updated_at
        finally:
            await store.close()

    async def test_checkpoints_reference_separate_tool_outputs_and_cascade_delete(self) -> None:
        store = SqliteStateStore(":memory:")
        await store.open()
        try:
            sess = await store.create_session(
                SessionRecord(workspace_root="/repo", workspace_id="ws_1")
            )
            ag = await store.create_agent(
                AgentRecord(
                    session_id=sess.session_id,
                    model_ref="mock:test",
                    working_directory="/repo",
                    state=AgentState.READY,
                )
            )
            tout = await store.save_tool_output(
                ToolOutputRecord(
                    session_id=sess.session_id,
                    agent_id=ag.agent_id,
                    tool_name="grep",
                    summary_text="Matched 3 lines in auth.py",
                    raw_output="LARGE_RAW_OUTPUT\n" * 500,
                    truncated=True,
                )
            )

            # Adversarial check: attempting to inline raw_output directly into checkpoint MUST fail
            with pytest.raises(ValueError, match="tool_output_id FK"):
                await store.save_checkpoint(
                    CheckpointRecord(
                        session_id=sess.session_id,
                        agent_id=ag.agent_id,
                        step_index=1,
                        phase=CheckpointPhase.AFTER_TOOL,
                        agent_state=AgentState.RUNNING,
                        wal_lsn=5,
                        request_id="req_bad",
                        messages_ref=[{"role": "tool", "raw_output": "BLOAT"}],
                    )
                )

            cp = await store.save_checkpoint(
                CheckpointRecord(
                    session_id=sess.session_id,
                    agent_id=ag.agent_id,
                    step_index=1,
                    phase=CheckpointPhase.AFTER_TOOL,
                    agent_state=AgentState.RUNNING,
                    wal_lsn=5,
                    request_id="req_ok",
                    messages_ref=[
                        {
                            "role": "tool",
                            "tool_output_id": tout.tool_output_id,
                            "summary_text": tout.summary_text,
                        }
                    ],
                )
            )
            loaded = await store.get_latest_checkpoint(ag.agent_id)
            assert loaded is not None
            assert loaded.checkpoint_id == cp.checkpoint_id
            assert loaded.tool_output_ids == [tout.tool_output_id]

            # Deleting session cascades cleanly across agents, checkpoints, and tool_outputs
            assert await store.delete_session(sess.session_id) is True
            assert await store.get_agent(ag.agent_id) is None
            assert await store.get_checkpoint(cp.checkpoint_id) is None
            assert await store.get_tool_output(tout.tool_output_id) is None
        finally:
            await store.close()

    async def test_adversarial_optimistic_race_and_fencing_and_zombie_fail(self) -> None:
        store = SqliteStateStore(":memory:")
        await store.open()
        try:
            sess = await store.create_session(
                SessionRecord(workspace_root="/repo", workspace_id="ws_1")
            )
            ag = await store.create_agent(
                AgentRecord(
                    session_id=sess.session_id,
                    model_ref="mock:test",
                    working_directory="/repo",
                    state=AgentState.READY,
                )
            )

            # Two workers race to claim the same READY agent at version 1
            results = await asyncio.gather(
                store.transition_agent_state(
                    agent_id=ag.agent_id,
                    expected_state=AgentState.READY,
                    expected_version=1,
                    next_state=AgentState.RUNNING,
                    active_execution_id="exec_A",
                ),
                store.transition_agent_state(
                    agent_id=ag.agent_id,
                    expected_state=AgentState.READY,
                    expected_version=1,
                    next_state=AgentState.RUNNING,
                    active_execution_id="exec_B",
                ),
                return_exceptions=True,
            )
            successes = [r for r in results if isinstance(r, AgentRecord)]
            errors = [r for r in results if isinstance(r, StaleStateTransitionError)]
            assert len(successes) == 1
            assert len(errors) == 1
            winner = successes[0]
            loser_exec = "exec_B" if winner.active_execution_id == "exec_A" else "exec_A"

            # Stale loser worker attempting transition with its execution_id fails fencing check
            with pytest.raises(FencingViolationError):
                await store.transition_agent_state(
                    agent_id=ag.agent_id,
                    expected_state=AgentState.RUNNING,
                    expected_version=winner.version,
                    next_state=AgentState.COMPLETED,
                    expected_execution_id=loser_exec,
                )

            # Idempotency ledger: Worker A claims with tiny lease, Worker B takes over after expiry,
            # then zombie Worker A fails -> MUST NOT clobber Worker B's COMPLETED state!
            ledger = IdempotencyLedger(store, default_lease_s=60.0)
            req_id = deterministic_request_id("tool", ag.agent_id, 1, 0)
            claim_a = await ledger.claim(
                scope="tool_exec", request_id=req_id, execution_id="exec_zombie", lease_s=0.01
            )
            assert not claim_a.already_completed
            # Active lease blocks concurrent claimant before expiry
            await ledger.claim(
                scope="tool_exec", request_id="req_locked", execution_id="exec_owner", lease_s=30.0
            )
            with pytest.raises(IdempotencyConflictError):
                await ledger.claim(
                    scope="tool_exec", request_id="req_locked", execution_id="exec_intruder"
                )

            await asyncio.sleep(0.03)
            # Worker B legitimately takes over expired lease and completes it
            claim_b = await ledger.claim(
                scope="tool_exec",
                request_id=req_id,
                execution_id=winner.active_execution_id,
                lease_s=30.0,
            )
            assert not claim_b.already_completed
            await ledger.complete(
                scope="tool_exec",
                request_id=req_id,
                result_ref="tout_winner",
                agent_id=ag.agent_id,
                execution_id=winner.active_execution_id,
            )
            # Zombie Worker A attempts to fail & complete — neither may clobber Winner!
            await ledger.fail(scope="tool_exec", request_id=req_id, execution_id="exec_zombie")
            with pytest.raises(FencingViolationError):
                await ledger.complete(
                    scope="tool_exec",
                    request_id=req_id,
                    result_ref="tout_zombie",
                    agent_id=ag.agent_id,
                    execution_id="exec_zombie",
                )
            recheck = await ledger.claim(scope="tool_exec", request_id=req_id)
            assert recheck.already_completed is True
            assert recheck.result_ref == "tout_winner"
        finally:
            await store.close()

    async def test_recovery_counts_all_unpublished_events_for_one_session(self) -> None:
        wal = InMemoryPageTableWAL(page_size=4096)
        store = SqliteStateStore(":memory:")
        await store.open()
        try:
            for session_id in ("other", "target"):
                await store.create_session(
                    SessionRecord(session_id=session_id, workspace_root="/repo", workspace_id="ws")
                )
            async with store.transaction() as conn:
                await conn.executemany(
                    """
                    INSERT INTO events (
                        event_id, wal_lsn, wal_page_id, wal_byte_offset, event_type, session_id,
                        agent_id, request_id, correlation_id, published_to_queue, payload_json, occurred_at
                    ) VALUES (?, ?, 0, 0, 'MODEL_RESPONSE', ?, 'ag', 'req', 'corr', ?, '{}',
                              '2026-01-01T00:00:00+00:00')
                    """,
                    (
                        (f"evt_{lsn}", lsn, "other" if lsn == 1 else "target", lsn == 2)
                        for lsn in range(1, 1004)
                    ),
                )

            report = await StartupRecoveryManager(wal, store).recover("target")
            assert report.unpublished_outbox_events == 1001
            outbox = await store.list_unpublished_events(limit=2)
            assert [event.wal_lsn for event in outbox] == [1, 3]
            scoped = await store.list_unpublished_events(session_id="target", limit=2)
            assert [event.wal_lsn for event in scoped] == [3, 4]
        finally:
            wal.close()
            await store.close()

    async def test_adversarial_crash_recovery_replay_and_in_flight_tools(
        self, tmp_path: Path
    ) -> None:
        wal = PageTableWAL(tmp_path / "wal", page_size=4096)
        store = SqliteStateStore(tmp_path / "state.db")
        await store.open()
        try:
            sess = await store.create_session(
                SessionRecord(workspace_root="/repo", workspace_id="ws_1")
            )
            root = await store.create_agent(
                AgentRecord(
                    agent_id="ag_root",
                    session_id=sess.session_id,
                    model_ref="mock:test",
                    working_directory="/repo",
                    state=AgentState.READY,
                )
            )
            # Simulate WAL received AGENT_SPAWNED + AGENT_STARTED for a subagent & root,
            # but process crashed BEFORE projecting them to SQLite!
            e_spawn = wal.append(
                _make_event(
                    session_id=sess.session_id,
                    agent_id="ag_sub_coder",
                    event_type=EventType.AGENT_SPAWNED,
                    payload={
                        "parent_agent_id": root.agent_id,
                        "name": "coder-1",
                        "profile": "coder",
                        "working_directory": "/repo/.wt/sub1",
                        "model_ref": "mock:test",
                    },
                )
            )
            e_start_root = wal.append(
                _make_event(
                    session_id=sess.session_id,
                    agent_id=root.agent_id,
                    event_type=EventType.AGENT_STARTED,
                    execution_id="dead_exec_1",
                )
            )
            # Also simulate an approved non-idempotent shell tool left EXECUTING when crash hit
            cp = await store.save_checkpoint(
                CheckpointRecord(
                    session_id=sess.session_id,
                    agent_id=root.agent_id,
                    step_index=1,
                    phase=CheckpointPhase.READY_TO_EXECUTE_TOOL,
                    agent_state=AgentState.RUNNING,
                    wal_lsn=e_start_root.lsn,
                    request_id="req_cp_1",
                )
            )
            shell_exec = await store.upsert_tool_execution(
                ToolExecutionRecord(
                    request_id="req_shell_crash",
                    session_id=sess.session_id,
                    agent_id=root.agent_id,
                    checkpoint_id=cp.checkpoint_id,
                    execution_id="dead_exec_1",
                    tool_call_id="tc_1",
                    tool_name="shell",
                    arguments={"command": "alembic upgrade head"},
                    working_directory="/repo",
                    policy_decision=PolicyDecision.ASK,
                    status=ToolExecutionStatus.EXECUTING,
                )
            )
            # And a pending HITL question awaiting resumption
            preq = await store.create_pending_request(
                PendingRequestRecord(
                    request_id="req_hitl_1",
                    session_id=sess.session_id,
                    agent_id=root.agent_id,
                    checkpoint_id=cp.checkpoint_id,
                    request_type=PendingRequestType.USER_INPUT,
                    payload={"question": "Which Postgres version?"},
                )
            )

            # Run StartupRecoveryManager
            recovery = StartupRecoveryManager(wal, store)
            report = await recovery.recover(sess.session_id)

            assert report.replayed_events == 2
            assert shell_exec.tool_execution_id in report.interrupted_non_idempotent_tools
            assert preq.pending_request_id in report.pending_hitl_request_ids

            # Subagent materialized solely from WAL replay!
            sub = await store.get_agent("ag_sub_coder")
            assert sub is not None
            assert sub.state == AgentState.READY
            assert sub.parent_agent_id == root.agent_id

            # The agent resumes and is told about the interruption; the runtime never re-runs the command.
            root_after = await store.get_agent(root.agent_id)
            assert root_after is not None
            assert root_after.state == AgentState.READY
            assert root_after.active_execution_id is None
            shell_after = await store.get_tool_execution(shell_exec.tool_execution_id)
            assert shell_after is not None
            assert shell_after.status == ToolExecutionStatus.INTERRUPTED_UNKNOWN

            # Re-projecting the exact same WAL event is strictly idempotent (returns False)
            projector = EventProjector(store)
            assert await projector.project_event(e_spawn.envelope) is False

            # Also verify read-only tool in-flight crash auto-resets to APPROVED + agent READY
            ro_agent = await store.create_agent(
                AgentRecord(
                    agent_id="ag_ro",
                    session_id=sess.session_id,
                    model_ref="mock:test",
                    working_directory="/repo",
                    state=AgentState.RUNNING,
                    active_execution_id="dead_exec_2",
                )
            )
            cp_ro = await store.save_checkpoint(
                CheckpointRecord(
                    session_id=sess.session_id,
                    agent_id=ro_agent.agent_id,
                    step_index=1,
                    phase=CheckpointPhase.READY_TO_EXECUTE_TOOL,
                    agent_state=AgentState.RUNNING,
                    wal_lsn=e_start_root.lsn,
                    request_id="req_cp_ro",
                )
            )
            ro_exec = await store.upsert_tool_execution(
                ToolExecutionRecord(
                    request_id="req_ro_crash",
                    session_id=sess.session_id,
                    agent_id=ro_agent.agent_id,
                    checkpoint_id=cp_ro.checkpoint_id,
                    execution_id="dead_exec_2",
                    tool_call_id="tc_ro",
                    tool_name="read_file",
                    arguments={"path": "README.md"},
                    working_directory="/repo",
                    policy_decision=PolicyDecision.ALLOW,
                    status=ToolExecutionStatus.EXECUTING,
                )
            )
            report2 = await recovery.recover(sess.session_id)
            assert ro_exec.tool_execution_id in report2.auto_retried_read_only_tools
            assert (await store.get_agent(ro_agent.agent_id)).state == AgentState.READY
            assert (await store.get_tool_execution(ro_exec.tool_execution_id)).status == ToolExecutionStatus.APPROVED
        finally:
            wal.close()
            await store.close()

    async def test_v2_upgrade_preserves_events_and_allows_independent_session_lsns(
        self, tmp_path: Path
    ) -> None:
        store = SqliteStateStore(tmp_path / "index.db")
        await store.open()
        try:
            for session_id in ("first", "second"):
                await store.create_session(
                    SessionRecord(session_id=session_id, workspace_root="/repo", workspace_id="ws")
                )
            await store.conn.execute("CREATE UNIQUE INDEX global_lsn ON events(wal_lsn)")
            await store.conn.execute("PRAGMA user_version = 2")
            first = _make_event(session_id="first").model_copy(update={"wal_lsn": 1})
            await store.record_event(first, wal_page_id=1, wal_byte_offset=0, published_to_queue=True)
            await store.close()
            await store.open()
            assert store.migrated_from_legacy_backup is None
            assert (await store.list_events("first"))[0].event_id == first.event_id
            assert await store.count_unpublished_events("first") == 0
            second = _make_event(session_id="second").model_copy(update={"wal_lsn": 1})
            assert await store.record_event(second, wal_page_id=1, wal_byte_offset=0)
            duplicate = _make_event(session_id="second").model_copy(update={"wal_lsn": 1})
            assert not await store.record_event(duplicate, wal_page_id=1, wal_byte_offset=0)
            await store.delete_session("first")
            assert (await store.list_events("second"))[0].event_id == second.event_id
        finally:
            await store.close()

    async def test_legacy_v1_sqlite_schema_is_safely_archived_and_upgraded(
        self, tmp_path: Path
    ) -> None:
        import sqlite3

        db_path = tmp_path / "index.db"
        # Seed an exact harness-lite v1 schema (agents uses `status`, NOT `state`; user_version=0)
        legacy = sqlite3.connect(db_path)
        legacy.executescript(
            """
            CREATE TABLE sessions (
                session_id TEXT PRIMARY KEY,
                workspace_root TEXT NOT NULL,
                provider TEXT NOT NULL,
                model TEXT NOT NULL,
                permission_mode TEXT NOT NULL,
                sandbox_mode TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE agents (
                agent_id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                name TEXT NOT NULL,
                mode TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            INSERT INTO sessions VALUES ('v1_sess', '/repo', 'openai', 'gpt-4o', 'ask', 'none', '2026-01-01', '2026-01-01');
            INSERT INTO agents VALUES ('v1_ag', 'v1_sess', 'root', 'sync', 'COMPLETED', '2026-01-01');
            """
        )
        legacy.commit()
        legacy.close()

        store = SqliteStateStore(db_path)
        await store.open()
        try:
            # 1. Legacy v1 DB archived non-destructively with original data intact
            backup = store.migrated_from_legacy_backup
            assert backup is not None and backup.exists()
            bak_conn = sqlite3.connect(backup)
            assert bak_conn.execute("SELECT session_id FROM sessions").fetchall() == [("v1_sess",)]
            bak_conn.close()

            cur = await store.conn.execute("PRAGMA user_version;")
            assert int((await cur.fetchone())[0]) == 4
            sess = await store.create_session(SessionRecord(workspace_root="/repo", workspace_id="ws_v2"))
            ag = await store.create_agent(
                AgentRecord(
                    session_id=sess.session_id,
                    model_ref="mock:m",
                    working_directory="/repo",
                    state=AgentState.READY,
                )
            )
            assert (await store.get_agent(ag.agent_id)).state == AgentState.READY
        finally:
            await store.close()

        store2 = SqliteStateStore(db_path)
        await store2.open()
        try:
            assert store2.migrated_from_legacy_backup is None
            assert len(await store2.list_sessions()) == 1
        finally:
            await store2.close()
