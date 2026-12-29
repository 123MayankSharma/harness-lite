"""Production debuggability tests: structured JSONL logging, correlation context, redaction & session inspector."""

from __future__ import annotations

import json
import logging
from pathlib import Path

from harness_lite.config import load_settings
from harness_lite.domain import AgentState
from harness_lite.engine import HarnessEngine
from harness_lite.observability import (
    SessionInspector,
    bind_log_context,
    configure_session_logging,
    export_debug_bundle,
    format_diagnostic_report,
    get_logger,
    log_event,
    redact_secrets,
)
from harness_lite.runtime.providers import MockProvider, ProviderRegistry, ScriptedTurn


def test_secret_redaction_preserves_token_metrics() -> None:
    sample = {
        "api_key": "sk-ant-secret1234567890",
        "headers": {"Authorization": "Bearer super_secret_token_999"},
        "input_tokens": 1200,
        "output_tokens": 350,
        "note": "Failed with key sk-proj-abcdefghijklmnop",
    }
    redacted = redact_secrets(sample)
    assert redacted["api_key"] == "[REDACTED]"
    assert redacted["headers"]["Authorization"] == "[REDACTED]"
    assert redacted["input_tokens"] == 1200
    assert redacted["output_tokens"] == 350
    assert "abcdefghijklmnop" not in redacted["note"]
    assert "[REDACTED]" in redacted["note"]


def test_structured_jsonl_logging_correlation_and_in_memory_isolation(tmp_path: Path) -> None:
    # 1. Persistent session writes correlated JSONL lines
    handle = configure_session_logging(
        session_id="sess_obs_1", log_dir=tmp_path / "sess_obs_1", level="DEBUG", in_memory=False
    )
    logger = get_logger("test.obs")
    try:
        with bind_log_context(session_id="sess_obs_1", agent_id="ag_root", execution_id="exec_42"):
            log_event(
                logger,
                logging.INFO,
                "sample_step",
                "Executing step",
                api_key="sk-ant-MUST_NOT_APPEAR_12345",
                step_index=3,
            )
    finally:
        handle.close()

    log_file = tmp_path / "sess_obs_1" / "debug.jsonl"
    assert log_file.exists()
    records = [json.loads(ln) for ln in log_file.read_text(encoding="utf-8").splitlines()]
    step_rec = [r for r in records if r["event"] == "sample_step"][0]
    assert step_rec["ctx"]["agent_id"] == "ag_root"
    assert step_rec["ctx"]["execution_id"] == "exec_42"
    assert step_rec["fields"]["api_key"] == "[REDACTED]"
    assert step_rec["fields"]["step_index"] == 3

    # 2. --in-memory mode keeps ring buffer with ZERO disk writes
    mem_dir = tmp_path / "mem_should_not_exist"
    mem_handle = configure_session_logging(
        session_id="sess_mem", log_dir=mem_dir, level="DEBUG", in_memory=True
    )
    try:
        log_event(logger, logging.INFO, "mem_ping", "in-ram only")
        assert any(r["event"] == "mem_ping" for r in mem_handle.ring_handler.snapshot())
    finally:
        mem_handle.close()
    assert not mem_dir.exists()


async def test_runtime_failure_captures_traceback_and_debug_bundle(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    home = tmp_path / "home"
    ws.mkdir()
    home.mkdir()

    settings = load_settings(
        workspace_root=ws,
        env={"HARNESS_HOME": str(home)},
        cli_overrides={
            "provider": "mock",
            "model": "mock-boom",
            "log_level": "DEBUG",
        },
    )
    prov = MockProvider(turns=[ScriptedTurn(error=RuntimeError("Simulated boom with sk-ant-secretkey123456"))])
    reg = ProviderRegistry()
    reg.register("mock", prov)

    eng = HarnessEngine(settings, env={"HARNESS_HOME": str(home)}, provider_registry=reg)
    sess = await eng.start(skip_model_discovery=True)
    try:
        await eng.submit_user_prompt("Trigger failure")
        outcome = await eng.wait_for_root_terminal(timeout_s=5.0)
        assert outcome.final_state == AgentState.FAILED

        snap = await eng.inspect_debug()
        report = format_diagnostic_report(snap)
        assert sess.session_id in report
        assert "RuntimeError" in report

        # Traceback captured in structured log & secret redacted!
        err_logs = [lg for lg in snap["recent_logs"] if lg.get("event") == "agent_runtime_exception"]
        assert len(err_logs) == 1
        assert "Traceback" in err_logs[0].get("traceback", "")
        assert "secretkey123456" not in json.dumps(snap)

        # Export redacted JSON debug bundle
        bundle_path = await eng.export_debug_bundle(tmp_path / "bundle.json")
        assert bundle_path.exists()
        bundle = json.loads(bundle_path.read_text(encoding="utf-8"))
        assert bundle["session"]["session_id"] == sess.session_id
        assert bundle["wal"]["last_lsn"] >= 1
    finally:
        await eng.close()

    # Post-mortem inspection AFTER engine closed (reads SQLite + debug.jsonl directly)
    from harness_lite.storage import SqliteStateStore

    ro_store = SqliteStateStore(settings.sqlite_db_path)
    await ro_store.open()
    try:
        post_snap = await SessionInspector.inspect(
            ro_store,
            sess.session_id,
            log_path=settings.sessions_dir / sess.session_id / "debug.jsonl",
        )
        assert post_snap["agents"][0]["state"] == "FAILED"
        assert len(post_snap["recent_logs"]) >= 1
    finally:
        await ro_store.close()
