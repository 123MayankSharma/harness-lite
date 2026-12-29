"""Phase 7 End-to-End Integration & Adversarial Tests: HITL, Restart Recovery, Headless CLI & Textual TUI."""

from __future__ import annotations

import asyncio
import io
import json
import re
import sys
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from textual.containers import Vertical
from textual.widgets import Input, OptionList, RichLog, Static

from harness_lite.config import ModelSpec, load_settings
from harness_lite.domain import (
    AgentState,
    ExitCode,
    PermissionMode,
    PricingStatus,
    TelemetryEvent,
    TelemetryEventType,
)
from harness_lite.domain.models import ToolExecutionStatus
from harness_lite.engine import HarnessEngine
from harness_lite.hitl import UiActorQueue, UiRequestKind, UiResponse
from harness_lite.runtime.providers import MockProvider, ProviderRegistry, ScriptedTurn
from harness_lite.storage import PageTableWAL
from harness_lite.ui import (
    HarnessApp,
    HeadlessClient,
    complete_at_file,
    complete_slash_command,
    format_prompt_prefix,
)
from harness_lite.ui.textual_app import (
    ApprovalModal,
    CancelConfirmModal,
    SessionsModal,
    UserInputModal,
)
from harness_lite.ui.textual_app.app import SPINNER_FRAMES


def _make_mock_registry(provider: MockProvider) -> ProviderRegistry:
    reg = ProviderRegistry()
    reg.register("mock", provider)
    return reg


def _session_engine(tmp_path: Path, provider: MockProvider, workspace: str = "ws") -> HarnessEngine:
    home = tmp_path / "home"
    root = tmp_path / workspace
    home.mkdir(exist_ok=True)
    root.mkdir(exist_ok=True)
    settings = load_settings(
        workspace_root=root,
        env={"HARNESS_HOME": str(home)},
        cli_overrides={"provider": "mock", "model": "mock-resume"},
    )
    return HarnessEngine(settings, provider_registry=_make_mock_registry(provider))


def _spawn(name: str, mode: str) -> dict[str, Any]:
    arguments = {"name": name, "profile": "explorer", "task": "Look around", "mode": mode}
    return {"id": f"spawn_{name}", "name": "spawn_agent", "arguments": arguments}


class TestIndefiniteWaitAcrossRestartAndApprovals:
    async def test_resume_is_strict_and_workspace_scoped(self, tmp_path: Path) -> None:
        first = _session_engine(tmp_path, MockProvider(), "first")
        session = await first.start(skip_model_discovery=True)
        await first.close()
        for workspace, selector in (("first", "missing"), ("other", session.session_id), ("other", "latest")):
            with pytest.raises(ValueError, match="not found in this workspace"):
                engine = _session_engine(tmp_path, MockProvider(), workspace)
                await engine.start(resume_session_id=selector, skip_model_discovery=True)

        resumed = _session_engine(tmp_path, MockProvider(), "first")
        try:
            target = await resumed.start(resume_session_id="latest", skip_model_discovery=True)
            assert target.session_id == session.session_id
            assert [row.session_id for row in await resumed.store.list_sessions()] == [session.session_id]
        finally:
            await resumed.close()

    async def test_adversarial_indefinite_waiting_for_input_survives_full_engine_restart(
        self, tmp_path: Path
    ) -> None:
        ws = tmp_path / "ws"
        home = tmp_path / "home"
        ws.mkdir()
        home.mkdir()

        # ---------------- DAY 1: Engine 1 asks a question and shuts down completely ----------------
        settings1 = load_settings(
            workspace_root=ws,
            env={"HARNESS_HOME": str(home)},
            cli_overrides={"provider": "mock", "model": "mock-pg", "permission_mode": "strict"},
        )
        prov1 = MockProvider(
            turns=[
                ScriptedTurn(
                    tool_calls=[
                        {
                            "id": "tc_pg",
                            "name": "ask_user",
                            "arguments": {
                                "question": "Which version of Postgres should we use?",
                                "choices": ["15", "16", "17"],
                            },
                        }
                    ]
                )
            ]
        )
        eng1 = HarnessEngine(
            settings1,
            env={"HARNESS_HOME": str(home)},
            provider_registry=_make_mock_registry(prov1),
            interactive_mode=True,
        )
        sess = await eng1.start(skip_model_discovery=True)
        await eng1.submit_user_prompt("Set up Postgres database")

        # Wait until root enters WAITING_FOR_INPUT and releases worker completely!
        ui_req1 = await eng1.ui_queue.next_request(timeout_s=5.0)
        assert ui_req1 is not None
        assert ui_req1.kind == UiRequestKind.USER_INPUT
        assert "Postgres" in ui_req1.payload["question"]
        assert ui_req1.agent_label == "root"

        await asyncio.sleep(0.05)
        root1 = await eng1.store.get_agent(eng1.root_agent.agent_id)
        assert root1 is not None and root1.state == AgentState.WAITING_FOR_INPUT
        assert root1.active_execution_id is None
        assert eng1.orchestrator.active_worker_count == 0

        # User closes CLI WITHOUT answering yet!
        await eng1.close()

        # ---------------- DAY 2: Brand-new Engine 2 resumes from SQLite + Page-Table WAL ----------------
        prov2 = MockProvider(
            responder=lambda msgs, _tools: ScriptedTurn(
                text=f"Configured Postgres {msgs[-1].content} successfully!"
            )
        )
        eng2 = HarnessEngine(
            settings1,
            env={"HARNESS_HOME": str(home)},
            provider_registry=_make_mock_registry(prov2),
            interactive_mode=True,
        )
        resumed_sess = await eng2.start(resume_session_id=sess.session_id, skip_model_discovery=True)
        assert resumed_sess.session_id == sess.session_id

        # Pending question is automatically re-emitted into Engine 2's UiActorQueue!
        ui_req2 = await eng2.ui_queue.next_request(timeout_s=5.0)
        assert ui_req2 is not None
        assert ui_req2.kind == UiRequestKind.USER_INPUT
        assert "Postgres" in ui_req2.payload["question"]

        # User finally answers "16"
        await eng2.ui_queue.complete_request(ui_req2, UiResponse(action="answer", value="16"))
        outcome = await eng2.wait_for_root_terminal(timeout_s=5.0)
        assert outcome.final_state == AgentState.COMPLETED
        assert "Configured Postgres 16 successfully!" in outcome.final_text

        # Verify USER_INPUT_RECEIVED also persisted synchronously into Short-Term Memory!
        stm_items = await eng2.memory.stm.list_active(sess.session_id)
        assert any("16" in m.content for m in stm_items)
        await eng2.close()

    async def test_strict_single_call_tool_approval_e2e_through_engine(self, tmp_path: Path) -> None:
        ws = tmp_path / "ws"
        home = tmp_path / "home"
        ws.mkdir()
        home.mkdir()

        settings = load_settings(
            workspace_root=ws,
            env={"HARNESS_HOME": str(home)},
            cli_overrides={
                "provider": "mock",
                "model": "mock-coder",
                "permission_mode": "strict",
                "in_memory": True,
            },
        )
        prov = MockProvider(
            turns=[
                ScriptedTurn(
                    tool_calls=[
                        {
                            "id": "tc_w1",
                            "name": "write_file",
                            "arguments": {"path": "hello.txt", "content": "hello world\n"},
                        }
                    ]
                ),
                ScriptedTurn(text="Created hello.txt after your approval."),
            ]
        )
        eng = HarnessEngine(
            settings,
            env={"HARNESS_HOME": str(home)},
            provider_registry=_make_mock_registry(prov),
            interactive_mode=True,
        )
        await eng.start(skip_model_discovery=True)
        try:
            await eng.submit_user_prompt("Create hello.txt")

            # Strict default MUST pause for approval and include pre-computed unified diff!
            req = await eng.ui_queue.next_request(timeout_s=5.0)
            assert req is not None
            assert req.kind == UiRequestKind.TOOL_APPROVAL
            assert req.payload["tool_name"] == "write_file"
            assert "+hello world" in (req.payload.get("diff_preview") or "")
            await asyncio.sleep(0.05)
            assert eng.orchestrator.active_worker_count == 0  # Worker released during wait!

            await eng.ui_queue.complete_request(req, UiResponse(action="approve"))
            outcome = await eng.wait_for_root_terminal(timeout_s=5.0)
            assert outcome.final_state == AgentState.COMPLETED
            assert (ws / "hello.txt").read_text(encoding="utf-8") == "hello world\n"
        finally:
            await eng.close()

    async def test_adversarial_hitl_storm_serialization_and_ctrl_c_dedup_autodismiss(self) -> None:
        q = UiActorQueue()

        # Submit 3 concurrent requests + 3 rapid Ctrl+C presses
        r_sub_a = await q.submit(
            kind=UiRequestKind.TOOL_APPROVAL,
            pending_request_id="p_a",
            agent_id="ag_a",
            agent_label="subagent: coder-a",
            payload={"tool_name": "shell"},
        )
        r_sub_b = await q.submit(
            kind=UiRequestKind.USER_INPUT,
            pending_request_id="p_b",
            agent_id="ag_b",
            agent_label="subagent: coder-b",
            payload={"question": "API port?"},
        )
        c1 = await q.submit(kind=UiRequestKind.CANCEL_CONFIRM, agent_id="root", agent_label="root", payload={})
        c2 = await q.submit(kind=UiRequestKind.CANCEL_CONFIRM, agent_id="root", agent_label="root", payload={})
        c3 = await q.submit(kind=UiRequestKind.CANCEL_CONFIRM, agent_id="root", agent_label="root", payload={})
        # Repeated Ctrl+C deduplicates cleanly to ONE modal request
        assert c1 is c2 is c3

        # Priority 0 CANCEL_CONFIRM pops first, and natural task completion auto-dismisses it!
        first = await q.next_request(timeout_s=1.0)
        assert first is c1
        assert await q.dismiss_cancel_confirm() is True
        assert first.cancellation_event.is_set()
        assert (await first.response_future).action == "continue"

        # Remaining subagent prompts dequeue strictly 1-at-a-time with accurate agent attribution
        second = await q.next_request(timeout_s=1.0)
        assert second is r_sub_a and second.agent_label == "subagent: coder-a"
        await q.complete_request(second, UiResponse(action="approve"))

        third = await q.next_request(timeout_s=1.0)
        assert third is r_sub_b and third.agent_label == "subagent: coder-b"
        await q.complete_request(third, UiResponse(action="answer", value="8080"))


class TestHeadlessCLIContracts:
    async def test_headless_json_ndjson_startup_error_and_auto_deny(self, tmp_path: Path) -> None:
        ws = tmp_path / "ws"
        home = tmp_path / "home"
        ws.mkdir()
        home.mkdir()

        # 1. Headless JSON mode on startup failure (zero credentials) MUST still emit ONE valid schema_version=1 JSON doc!
        bad_settings = load_settings(workspace_root=ws, env={"HARNESS_HOME": str(home)})
        bad_engine = HarnessEngine(bad_settings, env={"HARNESS_HOME": str(home)}, interactive_mode=False)
        out_err, err_err = io.StringIO(), io.StringIO()
        client_err = HeadlessClient(bad_engine, output_format="json", quiet=True, stdout=out_err, stderr=err_err)
        code_err = await client_err.run_single_shot("hello")
        assert code_err == ExitCode.ERROR
        doc_err = json.loads(out_err.getvalue())
        assert doc_err["schema_version"] == 1
        assert doc_err["type"] == "summary"
        assert doc_err["status"] == "error"
        assert doc_err["exit_code"] == 1
        assert "[ERROR]" in err_err.getvalue()  # Fatal error preserved even under --quiet!

        # 2. Headless NDJSON mode with strict tool auto-deny -> summary MUST be exact final line (0 events after summary!)
        settings = load_settings(
            workspace_root=ws,
            env={"HARNESS_HOME": str(home)},
            cli_overrides={
                "provider": "mock",
                "model": "m1",
                "permission_mode": "strict",
                "in_memory": True,
            },
        )
        prov = MockProvider(
            turns=[
                ScriptedTurn(
                    tool_calls=[{"id": "tc1", "name": "shell", "arguments": {"command": "echo hi"}}]
                ),
                ScriptedTurn(text="Shell was denied in headless mode, completed cleanly."),
            ]
        )
        eng = HarnessEngine(
            settings,
            env={"HARNESS_HOME": str(home)},
            provider_registry=_make_mock_registry(prov),
            interactive_mode=False,
        )
        out_nd, err_nd = io.StringIO(), io.StringIO()
        client_nd = HeadlessClient(eng, output_format="ndjson", quiet=False, stdout=out_nd, stderr=err_nd)
        code_nd = await client_nd.run_single_shot("run echo", skip_model_discovery=True)
        assert code_nd == ExitCode.OK
        # Upfront warnings emitted on stderr for --sandbox none & strict mode
        assert "--sandbox none" in err_nd.getvalue()
        assert "auto-denied" in err_nd.getvalue()

        lines = [json.loads(ln) for ln in out_nd.getvalue().strip().splitlines()]
        assert len(lines) >= 2
        assert lines[-1]["type"] == "summary"
        assert lines[-1]["schema_version"] == 1
        assert "Shell was denied" in lines[-1]["final_output"]
        assert sum(1 for ln in lines if ln["type"] == "summary") == 1


class TestSessionSwitching:
    async def test_resume_round_trip_is_lazy_and_preserves_context(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        first = _session_engine(tmp_path, MockProvider([ScriptedTurn(text="Original answer")]))
        original = await first.start(skip_model_discovery=True)
        assert first.root_agent is not None
        root_id = first.root_agent.agent_id
        await first.submit_user_prompt("Original question")
        await first.wait_for_root_terminal(timeout_s=5)
        await first.close()

        provider = MockProvider([ScriptedTurn(text="Other answer"), ScriptedTurn(text="Continued")])
        second = _session_engine(tmp_path, provider)
        ids = AsyncMock(wraps=second.store.list_session_ids)
        summaries = AsyncMock(wraps=second.store.list_session_summaries)
        full_list = AsyncMock(wraps=second.store.list_sessions)
        monkeypatch.setattr(second.store, "list_session_ids", ids)
        monkeypatch.setattr(second.store, "list_session_summaries", summaries)
        monkeypatch.setattr(second.store, "list_sessions", full_list)
        app = HarnessApp(second, skip_model_discovery=True)
        async with app.run_test(size=(110, 32)) as pilot:
            assert second.session is not None
            other_id = second.session.session_id
            composer = app.query_one("#prompt-input", Input)
            transcript = app.query_one("#transcript", RichLog)
            composer.value = "Other question"
            await pilot.press("enter")
            assert app._active_turn_task is not None
            await asyncio.wait_for(app._active_turn_task, 5)
            ids.assert_not_awaited()
            summaries.assert_not_awaited()
            full_list.assert_not_awaited()

            composer.value = "/sessions"
            await pilot.press("enter")
            await pilot.pause()
            assert isinstance(app.screen, SessionsModal)
            summaries.assert_awaited_once()
            options = app.screen.query_one("#sessions-list", OptionList)
            assert "Original question" in str(options.get_option(original.session_id).prompt)
            assert options.get_option(other_id).disabled
            await pilot.press("escape")
            await pilot.pause()
            assert not isinstance(app.screen, SessionsModal)
            composer.value = "/sessions resume "
            await pilot.pause()
            suggestions = [item.insert_text for item in app._completions]
            assert f"/sessions resume {original.session_id}" in suggestions
            assert "/sessions resume latest" in suggestions
            assert f"/sessions resume {other_id}" not in suggestions
            composer.value = "/sessions resume latest"
            await pilot.press("enter")
            await pilot.pause()
            full_list.assert_not_awaited()
            assert app.engine.session.session_id == original.session_id
            assert app.engine.root_agent.agent_id == root_id
            assert original.session_id[-8:] in str(app.query_one("#top-bar", Static).render())
            assert "Original question" in str(app.query_one("#top-bar", Static).render())
            visible = "\n".join(line.text for line in transcript.lines)
            assert "Original question" in visible and "Original answer" in visible
            assert "Other question" not in visible and "Other answer" not in visible
            assert app.focused is composer

            composer.value = "Follow up"
            await pilot.press("enter")
            await asyncio.wait_for(app._active_turn_task, 5)
            messages = [msg.content for msg in provider.recorded_calls[-1]["messages"]]
            assert messages[-3:] == ["Original question", "Original answer", "Follow up"]
            assert "Other question" not in messages
            assert len(await app.engine.store.list_sessions()) == 2
            for session_id in (original.session_id, other_id):
                events = await app.engine.store.list_events(session_id)
                assert events[0].wal_lsn == 1
            await app._handle_slash_command("/sessions")
            await pilot.pause()
            await pilot.press("enter")
            for _ in range(40):
                await pilot.pause(0.05)
                if app.engine.session and app.engine.session.session_id == other_id and not app._switching_session:
                    break
            assert app.engine.session.session_id == other_id
            assert "Other answer" in "\n".join(line.text for line in transcript.lines)
            assert not app._turn_active

    async def test_resume_guards_and_locked_target_restore(self, tmp_path: Path) -> None:
        first = _session_engine(tmp_path, MockProvider())
        target = await first.start(skip_model_discovery=True)
        await first.close()
        app = HarnessApp(_session_engine(tmp_path, MockProvider()), skip_model_discovery=True)
        async with app.run_test(size=(110, 32)) as pilot:
            current_id = app.engine.session.session_id
            output = app.query_one("#command-output", RichLog)
            for selector, expected in (("missing", "not found"), (current_id, "Already on")):
                await app._handle_slash_command(f"/sessions resume {selector}")
                await pilot.pause()
                assert expected in "\n".join(line.text for line in output.lines)
                assert app.engine.session.session_id == current_id
            app._start_turn("Do not interrupt this turn")
            await app._handle_slash_command(f"/sessions resume {target.session_id}")
            assert "Finish the current turn" in "\n".join(line.text for line in output.lines)
            assert app.engine.session.session_id == current_id
            assert app._active_turn_task is not None
            await asyncio.wait_for(app._active_turn_task, 5)
            lock = PageTableWAL(app.engine.settings.sessions_dir / target.session_id / "wal")
            try:
                await app._handle_slash_command(f"/sessions resume {target.session_id}")
                await pilot.pause()
                assert "Restored" in "\n".join(line.text for line in output.lines)
                assert app.engine.session.session_id == current_id
            finally:
                lock.close()
            composer = app.query_one("#prompt-input", Input)
            composer.value = "Still working?"
            await pilot.press("enter")
            assert app._active_turn_task is not None
            await asyncio.wait_for(app._active_turn_task, 5)
            visible = "\n".join(line.text for line in app.query_one("#transcript", RichLog).lines)
            assert visible.count("Done.") == 2

    async def test_queued_and_open_requests_prevent_switching(self, tmp_path: Path) -> None:
        engine = _session_engine(tmp_path, MockProvider())
        await engine.start(skip_model_discovery=True)
        try:
            request = await engine.ui_queue.submit(
                kind=UiRequestKind.USER_INPUT, agent_id="root", agent_label="root", payload={}
            )
            with pytest.raises(RuntimeError, match="pending question"):
                await engine.check_session_idle()
            assert await engine.ui_queue.next_request(timeout_s=1) is request
            with pytest.raises(RuntimeError, match="pending question"):
                await engine.check_session_idle()
            await engine.ui_queue.complete_request(request, UiResponse(action="answer", value="ok"))
            await engine.check_session_idle()
        finally:
            await engine.close()

    async def test_resume_pending_question_finishes_without_new_prompt(self, tmp_path: Path) -> None:
        question = ScriptedTurn(tool_calls=[{
            "id": "question", "name": "ask_user", "arguments": {"question": "Which port?"},
        }])
        first = _session_engine(tmp_path, MockProvider([question]))
        target = await first.start(skip_model_discovery=True)
        await first.submit_user_prompt("Configure server")
        assert await first.ui_queue.next_request(timeout_s=5) is not None
        await first.close()

        provider = MockProvider([ScriptedTurn(text="Configured server")])
        app = HarnessApp(_session_engine(tmp_path, provider), skip_model_discovery=True)
        async with app.run_test(size=(110, 32)) as pilot:
            await app._handle_slash_command(f"/sessions resume {target.session_id}")
            await pilot.pause()
            assert isinstance(app.screen, UserInputModal)
            assert app._turn_active and app._active_turn_task is not None
            await pilot.press("8", "0", "8", "0", "enter")
            await asyncio.wait_for(app._active_turn_task, 5)
            assert len(provider.recorded_calls) == 1
            assert "8080" in provider.recorded_calls[0]["messages"][-1].content
            visible = "\n".join(line.text for line in app.query_one("#transcript", RichLog).lines)
            assert visible.count("Configured server") == 1
            assert visible.count("Configure server") == 2

    async def test_latest_reopens_and_finishes_work_interrupted_by_exit(self, tmp_path: Path) -> None:
        slow = ScriptedTurn(text="x" * 400, delay_per_chunk_s=0.2)
        first = _session_engine(tmp_path, MockProvider([slow]))
        target = await first.start(skip_model_discovery=True)
        await first.submit_user_prompt("Long task")
        await asyncio.sleep(0.5)
        await first.close()
        unused = _session_engine(tmp_path, MockProvider())
        await unused.start(skip_model_discovery=True)
        await unused.close()

        resumed = _session_engine(tmp_path, MockProvider([ScriptedTurn(text="Finished later")]))
        try:
            session = await resumed.start(resume_session_id="latest", skip_model_discovery=True)
            assert session.session_id == target.session_id and session.name == "Long task"
            outcome = await resumed.wait_for_root_terminal(timeout_s=5)
            assert outcome.final_state == AgentState.COMPLETED
            assert outcome.final_text == "Finished later"
        finally:
            await resumed.close()

    async def test_interrupted_command_is_reported_and_not_run_again(self, tmp_path: Path) -> None:
        command = f'"{sys.executable}" -c "import time; time.sleep(30)"'
        call = ScriptedTurn(tool_calls=[{"id": "t", "name": "shell", "arguments": {"command": command}}])
        first = _session_engine(tmp_path, MockProvider([call]))
        target = await first.start(skip_model_discovery=True)
        await first.submit_user_prompt("Run it")
        request = await first.ui_queue.next_request(timeout_s=5)
        assert request is not None and first.root_agent is not None
        await first.ui_queue.complete_request(request, UiResponse(action="approve"))
        for _ in range(100):
            await asyncio.sleep(0.02)
            runs = await first.store.list_tool_executions(first.root_agent.agent_id)
            if runs and runs[0].status == ToolExecutionStatus.EXECUTING:
                break
        assert runs[0].status == ToolExecutionStatus.EXECUTING
        await asyncio.sleep(0.2)
        await first.close()

        provider = MockProvider([ScriptedTurn(text="Checked state")])
        resumed = _session_engine(tmp_path, provider)
        try:
            await resumed.start(resume_session_id=target.session_id, skip_model_discovery=True)
            outcome = await resumed.wait_for_root_terminal(timeout_s=5)
            assert outcome.final_text == "Checked state"
            assert "was interrupted before it finished" in provider.recorded_calls[0]["messages"][-1].content
        finally:
            await resumed.close()

    async def test_cancelling_a_root_blocked_on_a_subagent_ends_the_turn(self, tmp_path: Path) -> None:
        def respond(messages: list[Any], _tools: list[Any]) -> ScriptedTurn:
            if "[Profile: explorer]" in messages[0].content:
                return ScriptedTurn(text="y" * 800, delay_per_chunk_s=0.2)
            return ScriptedTurn(tool_calls=[_spawn("kid", "sync")])

        engine = _session_engine(tmp_path, MockProvider(responder=respond))
        await engine.start(skip_model_discovery=True)
        try:
            await engine.submit_user_prompt("Delegate")
            assert engine.root_agent is not None
            for _ in range(100):
                await asyncio.sleep(0.02)
                root = await engine.store.get_agent(engine.root_agent.agent_id)
                if root is not None and root.state == AgentState.BLOCKED:
                    break
            turn = asyncio.create_task(engine.wait_for_root_terminal())
            await asyncio.sleep(0.05)
            await engine.cancel_active_turn()
            assert (await asyncio.wait_for(turn, 5)).final_state == AgentState.CANCELLED
        finally:
            await engine.close()

    async def test_each_running_subagent_has_a_live_line_without_approval(self, tmp_path: Path) -> None:
        def respond(messages: list[Any], _tools: list[Any]) -> ScriptedTurn:
            if "[Profile: explorer]" in messages[0].content:
                return ScriptedTurn(text="z" * 160, delay_per_chunk_s=0.15)
            spawned = [m.content for m in messages if m.role == "tool" and "Spawned async" in m.content]
            if not spawned:
                return ScriptedTurn(tool_calls=[_spawn("alpha", "async"), _spawn("beta", "async")])
            if any("output:" in m.content for m in messages if m.role == "tool"):
                return ScriptedTurn(text="All done")
            ids = [re.search(r"\((ag_[^)]+)\)", text).group(1) for text in spawned]
            return ScriptedTurn(tool_calls=[{"id": "w", "name": "wait_agent", "arguments": {"agent_ids": ids}}])

        app = HarnessApp(_session_engine(tmp_path, MockProvider(responder=respond)), skip_model_discovery=True)
        async with app.run_test(size=(110, 32)) as pilot:
            strip = app.query_one("#activity-strip", Static)
            composer = app.query_one("#prompt-input", Input)
            composer.value = "Look in two places"
            await pilot.press("enter")
            shown = ""
            for _ in range(60):
                await pilot.pause(0.05)
                shown = str(strip.render())
                if "alpha" in shown and "beta" in shown and "Waiting for subagents" in shown:
                    break
            lines = shown.splitlines()
            assert len(lines) == 3 and "root" in lines[0] and "Waiting for subagents" in lines[0]
            assert all(any(frame in line for frame in SPINNER_FRAMES) for line in lines[1:])
            assert not isinstance(app.screen, ApprovalModal)
            assert app._active_turn_task is not None
            await asyncio.wait_for(app._active_turn_task, 10)
            await pilot.pause(0.6)
            assert strip.display is False
            assert "All done" in "\n".join(line.text for line in app.query_one("#transcript", RichLog).lines)


class TestPromptQueueAndCancellation:
    async def test_new_prompt_after_cancel_closes_the_old_tasks_tool_calls(self, tmp_path: Path) -> None:
        def respond(messages: list[Any], _tools: list[Any]) -> ScriptedTurn:
            if "[Profile: explorer]" in messages[0].content:
                return ScriptedTurn(text="y" * 800, delay_per_chunk_s=0.2)
            if messages[-1].content == "hi":
                return ScriptedTurn(text="hello")
            return ScriptedTurn(tool_calls=[_spawn("one", "sync"), _spawn("two", "sync")])

        provider = MockProvider(responder=respond)
        engine = _session_engine(tmp_path, provider)
        await engine.start(skip_model_discovery=True)
        try:
            await engine.submit_user_prompt("First task")
            await asyncio.sleep(0.5)
            await engine.cancel_active_turn()
            await engine.submit_user_prompt("hi")
            assert (await engine.wait_for_root_terminal(timeout_s=5)).final_text == "hello"
            sent = provider.recorded_calls[-1]["messages"]
            assert [m.role for m in sent] == ["user", "assistant", "tool", "tool", "assistant", "user"]
            assert [m.tool_call_id for m in sent[2:4]] == ["spawn_one", "spawn_two"]
            assert "cancelled this task" in sent[4].content
            names = [a.name for a in await engine.store.list_agents(engine.session.session_id)]
            assert names == ["root", "one"]
        finally:
            await engine.close()

    async def test_prompt_waits_for_work_recovered_on_resume(self, tmp_path: Path) -> None:
        first = _session_engine(tmp_path, MockProvider([ScriptedTurn(text="x" * 400, delay_per_chunk_s=0.2)]))
        target = await first.start(skip_model_discovery=True)
        await first.submit_user_prompt("Interrupted")
        await asyncio.sleep(0.5)
        await first.close()

        provider = MockProvider(
            responder=lambda messages, _tools: ScriptedTurn(
                text=f"answer to {messages[-1].content}", delay_per_chunk_s=0.1
            )
        )
        out = io.StringIO()
        client = HeadlessClient(
            _session_engine(tmp_path, provider), output_format="json", quiet=True, stdout=out, stderr=io.StringIO()
        )
        code = await client.run_single_shot(
            "Second", resume_session_id=target.session_id, skip_model_discovery=True
        )
        assert code == ExitCode.OK
        assert json.loads(out.getvalue())["final_output"] == "answer to Second"
        assert [call["messages"][-1].content for call in provider.recorded_calls] == ["Interrupted", "Second"]

    async def test_prompt_is_queued_until_background_subagents_finish(self, tmp_path: Path) -> None:
        states: list[str] = []

        def respond(messages: list[Any], _tools: list[Any]) -> ScriptedTurn:
            if "[Profile: explorer]" in messages[0].content:
                states.append("subagent started")
                return ScriptedTurn(text="found", delay_per_chunk_s=1.0)
            if messages[-1].content == "Second":
                states.append("second prompt")
                return ScriptedTurn(text="Second answer")
            if messages[-1].role == "tool":
                return ScriptedTurn(text="First answer")
            return ScriptedTurn(tool_calls=[_spawn("kid", "async")])

        app = HarnessApp(_session_engine(tmp_path, MockProvider(responder=respond)), skip_model_discovery=True)
        async with app.run_test(size=(110, 32)) as pilot:
            transcript = app.query_one("#transcript", RichLog)
            composer = app.query_one("#prompt-input", Input)
            composer.value = "First"
            await pilot.press("enter")
            for _ in range(60):
                await pilot.pause(0.02)
                if "First answer" in "\n".join(line.text for line in transcript.lines):
                    break
            assert app._turn_active
            composer.value = "Second"
            await pilot.press("enter")
            assert "1 queued · next: Second" in str(app.query_one("#activity-strip", Static).render())
            assert "> Second" not in "\n".join(line.text for line in transcript.lines)
            for _ in range(80):
                await pilot.pause(0.05)
                if not app._turn_active:
                    break
            visible = "\n".join(line.text for line in transcript.lines)
            assert states == ["subagent started", "second prompt"]
            assert visible.index("COMPLETED") < visible.index("> Second") < visible.index("Second answer")

    @pytest.mark.parametrize("how", ["ctrl+c", "/cancel"])
    async def test_cancel_stops_the_whole_task_then_sends_the_queued_prompt(
        self, tmp_path: Path, how: str
    ) -> None:
        def respond(messages: list[Any], _tools: list[Any]) -> ScriptedTurn:
            if "[Profile: explorer]" in messages[0].content:
                return ScriptedTurn(text="y" * 800, delay_per_chunk_s=0.2)
            if messages[-1].content == "Next":
                return ScriptedTurn(text="Next answer")
            return ScriptedTurn(tool_calls=[_spawn("one", "sync"), _spawn("two", "sync")])

        app = HarnessApp(_session_engine(tmp_path, MockProvider(responder=respond)), skip_model_discovery=True)
        async with app.run_test(size=(110, 32)) as pilot:
            composer = app.query_one("#prompt-input", Input)
            composer.value = "Delegate"
            await pilot.press("enter")
            await pilot.pause(0.5)
            composer.value = "Next"
            await pilot.press("enter")
            if how == "ctrl+c":
                await asyncio.wait_for(pilot.press("ctrl+c"), 3)
                await pilot.pause(0.1)
                assert isinstance(app.screen, CancelConfirmModal)
                await asyncio.wait_for(pilot.press("y"), 3)
            else:
                composer.value = how
                await pilot.press("enter")
            for _ in range(80):
                await pilot.pause(0.05)
                if not app._turn_active:
                    break
            assert "Next answer" in "\n".join(
                line.text for line in app.query_one("#transcript", RichLog).lines
            )
            agents = await app.engine.store.list_agents(app.engine.session.session_id)
            assert [(a.name, a.state) for a in agents] == [
                ("root", AgentState.COMPLETED), ("one", AgentState.CANCELLED),
            ]


class TestAutocompleteAndTextualPilotTUI:
    def test_fuzzy_autocomplete_and_prompt_prefix(self, tmp_path: Path) -> None:
        ws = tmp_path / "my-proj"
        (ws / "src" / "auth").mkdir(parents=True)
        (ws / ".gitignore").write_text("dist/\n", encoding="utf-8")
        (ws / "dist").mkdir()
        (ws / "dist" / "bundle.js").write_text("x", encoding="utf-8")
        (ws / "src" / "auth" / "oauth_handler.py").write_text("x", encoding="utf-8")

        assert format_prompt_prefix(ws) == "harness(my-proj)> "
        assert format_prompt_prefix(Path("C:\\")).startswith("harness(")

        # Windows backslash & fuzzy subsequence matching
        hits = complete_at_file(r"@src\oah", ws)
        assert any(h.insert_text == "@src/auth/oauth_handler.py" for h in hits)
        assert all("bundle.js" not in h.insert_text for h in hits)

        # Fuzzy slash commands & dynamic argument completion
        cmd_hits = complete_slash_command("/md")
        names = [c.insert_text for c in cmd_hits]
        assert "/model" in names and "/mode" in names
        mode_args = complete_slash_command("/mode au")
        assert any("auto-edit" in a.insert_text for a in mode_args)
        assert any(item.insert_text == "/sessions resume" for item in complete_slash_command("/sessions re"))
        delete = complete_slash_command("/sessions delete ", session_ids=["sess_1"])
        assert [item.insert_text for item in delete] == ["/sessions delete sess_1"]

    async def test_textual_pilot_e2e_approval_modal_markup_safety_and_slash_commands(
        self, tmp_path: Path
    ) -> None:
        ws = tmp_path / "demo-repo"
        home = tmp_path / "home"
        ws.mkdir()
        home.mkdir()

        settings = load_settings(
            workspace_root=ws,
            env={"HARNESS_HOME": str(home)},
            cli_overrides={
                "provider": "mock",
                "model": "mock-tui",
                "permission_mode": "strict",
                "in_memory": True,
            },
        )
        prov = MockProvider(
            turns=[
                ScriptedTurn(
                    reasoning="Checking what file to write...",
                    tool_calls=[
                        {
                            "id": "tc_tui_1",
                            "name": "write_file",
                            "arguments": {
                                "path": "note.txt",
                                "content": "Literal brackets: [bold red]SAFE[/bold red]\n",
                            },
                        }
                    ],
                ),
                ScriptedTurn(text="Wrote note.txt with [bold red]literal tags[/bold red] safely!"),
            ]
        )
        eng = HarnessEngine(
            settings,
            env={"HARNESS_HOME": str(home)},
            provider_registry=_make_mock_registry(prov),
            interactive_mode=True,
        )
        app = HarnessApp(eng, skip_model_discovery=True)

        async with app.run_test(size=(100, 30)) as pilot:
            await pilot.pause(0.2)

            # 1. Verify prompt prefix displays workspace directory name & single-line toolbar never overflows width
            prefix_text = str(app.query_one("#prompt-prefix", Static).render())
            assert prefix_text == "harness(demo-repo)> "
            toolbar_text = str(app.query_one("#bottom-toolbar", Static).render())
            assert "\n" not in toolbar_text
            assert len(toolbar_text) <= 100

            # 2. Exercise slash commands interactively (/help, /cost, /memory)
            inp = app.query_one("#prompt-input", Input)
            inp.value = "/help"
            await pilot.press("enter")
            await pilot.pause(0.1)

            inp.value = "/memory"
            await pilot.press("enter")
            await pilot.pause(0.1)

            # 3. Submit coding task requiring single-use approval modal!
            inp.value = "Write note.txt with [bold red]brackets[/bold red]"
            await pilot.press("enter")

            # Wait until ApprovalModal mounts on screen
            for _ in range(40):
                await pilot.pause(0.05)
                if isinstance(app.screen, ApprovalModal):
                    break
            assert isinstance(app.screen, ApprovalModal)

            # Adversarial check: background telemetry emitted WHILE modal is open MUST buffer, not clobber screen!
            eng.event_bus.publish(
                TelemetryEvent(
                    event_type=TelemetryEventType.WARNING,
                    session_id=eng.session.session_id,
                    agent_id="bg_sub",
                    payload={"message": "Buffered background notice [not markup]"},
                )
            )
            await pilot.pause(0.05)
            assert len(app._buffered_telemetry) >= 1

            # Approve once via keyboard shortcut 'a'
            await pilot.press("a")
            for _ in range(40):
                await pilot.pause(0.05)
                if not app._turn_active and not isinstance(app.screen, ApprovalModal):
                    break

            assert not isinstance(app.screen, ApprovalModal)
            assert app._buffered_telemetry == []  # Flushed cleanly after modal closed!
            assert (ws / "note.txt").read_text(encoding="utf-8") == "Literal brackets: [bold red]SAFE[/bold red]\n"

            await app.action_quit_clean()

    async def test_textual_pilot_slash_command_drawer_isolation_dismiss_and_autocomplete(
        self, tmp_path: Path
    ) -> None:
        ws = tmp_path / "ux-repo"
        home = tmp_path / "home"
        ws.mkdir()
        home.mkdir()

        settings = load_settings(
            workspace_root=ws,
            env={"HARNESS_HOME": str(home)},
            cli_overrides={
                "provider": "mock",
                "model": "mock-ux",
                "permission_mode": "strict",
                "in_memory": True,
            },
        )
        prov = MockProvider(turns=[ScriptedTurn(text="All done with normal prompt.")])
        eng = HarnessEngine(
            settings,
            env={"HARNESS_HOME": str(home)},
            provider_registry=_make_mock_registry(prov),
            interactive_mode=True,
        )
        app = HarnessApp(eng, skip_model_discovery=True)

        async with app.run_test(size=(100, 30)) as pilot:
            await pilot.pause(0.2)

            transcript = app.query_one("#transcript", RichLog)
            cmd_box = app.query_one("#command-output-box", Vertical)
            cmd_header = app.query_one("#command-output-header", Static)
            cmd_out = app.query_one("#command-output", RichLog)
            popup = app.query_one("#autocomplete-popup", OptionList)
            inp = app.query_one("#prompt-input", Input)

            assert cmd_box.display is False
            transcript_lines_before = len(transcript.lines)

            inp.value = "/sessions resume latest"
            await pilot.press("enter")
            await pilot.pause()
            assert "--in-memory" in "\n".join(line.text for line in cmd_out.lines)
            assert app.engine is eng

            # (a) Running /help opens #command-output-box with /help header and does NOT append to #transcript
            inp.value = "/help"
            await pilot.press("enter")
            await pilot.pause(0.1)

            assert cmd_box.display is True
            assert "/help" in str(cmd_header.render())
            assert "[Esc]" in str(cmd_header.render())
            help_text = "\n".join(line.text for line in cmd_out.lines)
            assert "/sessions" in help_text
            assert "/memory" in help_text
            assert len(transcript.lines) == transcript_lines_before
            assert app.focused is inp

            # (b) Running /memory immediately after /help REPLACES #command-output (never appends)
            inp.value = "/memory"
            await pilot.press("enter")
            await pilot.pause(0.1)

            assert cmd_box.display is True
            assert "/memory" in str(cmd_header.render())
            memory_text = "\n".join(line.text for line in cmd_out.lines)
            assert "Memory counts" in memory_text
            assert "/sessions" not in memory_text
            assert len(cmd_out.lines) == 1
            assert len(transcript.lines) == transcript_lines_before
            assert app.focused is inp

            # Literal Rich-like brackets inside slash command input/output remain safe
            inp.value = "/memory search [bold red]literal[/bold red]"
            await pilot.press("enter")
            await pilot.pause(0.1)
            assert "[bold red]literal[/bold red]" in str(cmd_header.render())
            assert len(transcript.lines) == transcript_lines_before

            # (c) Escape dismisses autocomplete popup first, then #command-output-box
            inp.value = "/md"
            await pilot.pause(0.05)
            assert popup.display is True
            assert cmd_box.display is True

            await pilot.press("escape")
            await pilot.pause(0.05)
            assert popup.display is False
            assert cmd_box.display is True  # First Escape closed popup only

            await pilot.press("escape")
            await pilot.pause(0.05)
            assert cmd_box.display is False  # Second Escape closed command output box
            assert app.focused is inp

            # (e) Tab completes fuzzy /command while keeping #prompt-input focused; Down/Up navigates popup
            inp.value = ""
            await pilot.pause(0.05)
            inp.value = "/md"
            await pilot.pause(0.05)
            assert popup.display is True
            await pilot.press("tab")
            await pilot.pause(0.05)
            assert inp.value.strip() in ("/mode", "/model")
            assert app.focused is inp

            # Navigate down to second match and accept with Tab
            inp.value = ""
            await pilot.pause(0.05)
            inp.value = "/md"
            await pilot.pause(0.05)
            assert popup.display is True
            first_match = app._completions[0].insert_text
            second_match = app._completions[1].insert_text
            assert {first_match, second_match} >= {"/mode", "/model"}
            await pilot.press("down")
            await pilot.pause(0.05)
            assert popup.highlighted == 1
            await pilot.press("up")
            await pilot.pause(0.05)
            assert popup.highlighted == 0
            await pilot.press("down")
            await pilot.pause(0.05)
            assert popup.highlighted == 1
            await pilot.press("tab")
            await pilot.pause(0.05)
            assert inp.value.strip() == second_match
            assert app.focused is inp

            # Re-open #command-output-box, then verify (d) submitting normal prompt auto-hides it & appends to #transcript
            inp.value = "/help"
            await pilot.press("enter")
            await pilot.pause(0.1)
            assert cmd_box.display is True

            inp.value = "Say hello"
            await pilot.press("enter")
            for _ in range(40):
                await pilot.pause(0.05)
                if not app._turn_active and len(transcript.lines) > transcript_lines_before + 1:
                    break

            assert cmd_box.display is False
            assert len(transcript.lines) > transcript_lines_before
            transcript_text = "\n".join(line.text for line in transcript.lines)
            assert "> Say hello" in transcript_text
            assert "All done with normal prompt." in transcript_text

            await app.action_quit_clean()

    async def test_textual_pilot_slash_commands_guarded_on_startup_failure(
        self, tmp_path: Path
    ) -> None:
        ws = tmp_path / "no-creds-repo"
        home = tmp_path / "home"
        ws.mkdir()
        home.mkdir()

        # Zero credentials -> engine.start() fails cleanly during on_mount()
        bad_settings = load_settings(workspace_root=ws, env={"HARNESS_HOME": str(home)})
        bad_engine = HarnessEngine(bad_settings, env={"HARNESS_HOME": str(home)}, interactive_mode=True)
        app = HarnessApp(bad_engine, skip_model_discovery=True)

        async with app.run_test(size=(100, 30)) as pilot:
            await pilot.pause(0.2)

            transcript = app.query_one("#transcript", RichLog)
            cmd_box = app.query_one("#command-output-box", Vertical)
            cmd_out = app.query_one("#command-output", RichLog)
            inp = app.query_one("#prompt-input", Input)

            transcript_lines_after_error = len(transcript.lines)
            assert any("[STARTUP ERROR]" in line.text for line in transcript.lines)

            # Session-dependent commands must NOT crash with AssertionError; they render a clean error in #command-output
            for cmd in ("/memory", "/sessions", "/agents", "/cost", "/worktrees", "/compact", "/debug"):
                inp.value = cmd
                await pilot.press("enter")
                await pilot.pause(0.05)
                assert cmd_box.display is True
                out_text = "\n".join(line.text for line in cmd_out.lines)
                assert "no active session" in out_text
                assert len(transcript.lines) == transcript_lines_after_error

            # Startup-independent commands (/help, /model, /sandbox) still work cleanly
            inp.value = "/help"
            await pilot.press("enter")
            await pilot.pause(0.05)
            assert "/exit" in "\n".join(line.text for line in cmd_out.lines)

            inp.value = "/model"
            await pilot.press("enter")
            await pilot.pause(0.05)
            assert len(cmd_out.lines) >= 1

            inp.value = "/sandbox"
            await pilot.press("enter")
            await pilot.pause(0.05)
            assert "Sandbox" in "\n".join(line.text for line in cmd_out.lines)
            assert len(transcript.lines) == transcript_lines_after_error

            await app.action_quit_clean()
