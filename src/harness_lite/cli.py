"""CLI entrypoint supporting Interactive Textual TUI and Headless `-p` Single-Shot modes."""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path
from typing import Any, Sequence

from harness_lite.config import load_settings
from harness_lite.domain import ConfigurationError, ExitCode
from harness_lite.engine import HarnessEngine
from harness_lite.storage import SqliteStateStore
from harness_lite.ui.headless import HeadlessClient
from harness_lite.ui.textual_app import HarnessApp


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="harness-lite",
        description="Event-driven, checkpoint-resumable terminal coding agent harness.",
    )
    p.add_argument("-p", "--prompt", help="Run a single headless prompt and exit.")
    p.add_argument(
        "--output-format",
        choices=("text", "json", "ndjson"),
        default="text",
        help="Output format for headless (-p) mode.",
    )
    p.add_argument("-q", "--quiet", action="store_true", help="Suppress non-error stderr progress/warnings.")
    p.add_argument("--workspace", type=Path, default=None, help="Target workspace directory.")
    p.add_argument("--provider", default=None, help="Provider: anthropic | openai | openai-compat | ollama")
    p.add_argument("--model", default=None, help="Model ID or provider:model reference.")
    p.add_argument("--base-url", default=None, help="Custom OpenAI-compatible/Anthropic endpoint URL.")
    p.add_argument("--models-config", type=Path, default=None, help="Additional models.json path.")
    p.add_argument("--mcp-config", type=Path, default=None, help="Additional mcp.json path.")
    p.add_argument("--sandbox", choices=("none", "docker", "microvm"), default=None)
    p.add_argument("--microvm-provider", choices=("firecracker", "e2b", "custom"), default=None)
    p.add_argument(
        "--permission-mode",
        choices=("strict", "ask", "auto-edit", "full-auto"),
        default=None,
    )
    p.add_argument("--diff-viewer", choices=("auto", "vimdiff", "inline"), default=None)
    p.add_argument("--timeout", type=float, default=None, help="Finite wall-clock run timeout in seconds.")
    p.add_argument("--resume", default=None, help="Resume an existing session ID or 'latest'.")
    p.add_argument("--delete-session", default=None, help="Delete a stored session by ID and exit.")
    p.add_argument("--in-memory", action="store_true", help="Ephemeral RAM-only mode (zero disk writes).")
    p.add_argument("--queue-backend", default=None, help="Durable queue adapter: sqlite | redis | memory | custom:mod:Class")
    p.add_argument("--redis-url", default=None, help="Redis URL when --queue-backend redis is used.")
    p.add_argument("--debug", action="store_true", help="Enable DEBUG-level structured JSONL diagnostics logging.")
    p.add_argument("--log-level", choices=("DEBUG", "INFO", "WARNING", "ERROR"), default=None)
    p.add_argument(
        "--inspect-session",
        default=None,
        help="Print a post-mortem diagnostic report (agents, checkpoints, WAL, DLQ, logs) for a session ID or 'latest'.",
    )
    p.add_argument(
        "--dump-debug-bundle",
        type=Path,
        default=None,
        help="Write a redacted JSON debug bundle when used with --inspect-session.",
    )
    return p


def _parse_cli_overrides(ns: argparse.Namespace) -> dict[str, Any]:
    log_level = "DEBUG" if ns.debug else ns.log_level
    overrides: dict[str, Any] = {
        "provider": ns.provider,
        "model": ns.model,
        "base_url": ns.base_url,
        "models_config": ns.models_config,
        "mcp_config": ns.mcp_config,
        "sandbox": ns.sandbox,
        "microvm_provider": ns.microvm_provider,
        "permission_mode": ns.permission_mode,
        "diff_viewer": ns.diff_viewer,
        "timeout_s": ns.timeout,
        "in_memory": True if ns.in_memory else None,
        "log_level": log_level,
    }
    if ns.queue_backend or ns.redis_url:
        q_ovr: dict[str, Any] = {}
        if ns.queue_backend:
            q_ovr["backend"] = ns.queue_backend
        if ns.redis_url:
            q_ovr["redis_url"] = ns.redis_url
        overrides["queue"] = q_ovr
    return overrides


async def _delete_session_cmd(settings: Any, session_id: str) -> int:
    store = SqliteStateStore(settings.sqlite_db_path)
    await store.open()
    try:
        deleted = await store.delete_session(session_id)
        if not deleted:
            sys.stderr.write(f"[ERROR] Session {session_id!r} not found.\n")
            return int(ExitCode.ERROR)
        sys.stdout.write(f"Deleted session {session_id}.\n")
        return int(ExitCode.OK)
    finally:
        await store.close()


async def _inspect_session_cmd(
    settings: Any,
    session_selector: str,
    *,
    output_format: str = "text",
    dump_bundle: Path | None = None,
) -> int:
    import json
    from harness_lite.observability import (
        SessionInspector,
        export_debug_bundle,
        format_diagnostic_report,
    )

    store = SqliteStateStore(settings.sqlite_db_path)
    await store.open()
    try:
        target_id = session_selector
        if session_selector == "latest":
            sessions = await store.list_sessions(workspace_id=settings.workspace_id)
            if not sessions:
                sessions = await store.list_sessions()
            if not sessions:
                sys.stderr.write("[ERROR] No stored sessions found.\n")
                return int(ExitCode.ERROR)
            target_id = sessions[0].session_id

        log_path = settings.sessions_dir / target_id / "debug.jsonl"
        snapshot = await SessionInspector.inspect(store, target_id, log_path=log_path)
        if dump_bundle is not None:
            saved = export_debug_bundle(snapshot, dump_bundle)
            sys.stdout.write(f"Exported redacted debug bundle to {saved}\n")
        if output_format == "json":
            sys.stdout.write(json.dumps(snapshot, indent=2, default=str) + "\n")
        else:
            sys.stdout.write(format_diagnostic_report(snapshot) + "\n")
        return int(ExitCode.OK)
    except ValueError as exc:
        sys.stderr.write(f"[ERROR] {exc}\n")
        return int(ExitCode.ERROR)
    finally:
        await store.close()


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    try:
        ns = parser.parse_args(argv)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else int(ExitCode.USAGE)

    try:
        settings = load_settings(
            workspace_root=ns.workspace,
            cli_overrides=_parse_cli_overrides(ns),
        )
    except ConfigurationError as exc:
        sys.stderr.write(f"[ERROR] {exc}\n")
        if ns.prompt is not None and ns.output_format in ("json", "ndjson"):
            import json

            sys.stdout.write(
                json.dumps(
                    {
                        "schema_version": 1,
                        "type": "summary",
                        "status": "error",
                        "exit_code": int(ExitCode.ERROR),
                        "session_id": None,
                        "final_output": "",
                        "error": str(exc),
                        "cost": {},
                    }
                )
                + "\n"
            )
            sys.stdout.flush()
        return int(ExitCode.ERROR)

    if ns.delete_session:
        return asyncio.run(_delete_session_cmd(settings, ns.delete_session))

    if ns.inspect_session:
        return asyncio.run(
            _inspect_session_cmd(
                settings,
                ns.inspect_session,
                output_format=ns.output_format,
                dump_bundle=ns.dump_debug_bundle,
            )
        )

    prompt = ns.prompt
    if prompt is None and not sys.stdin.isatty():
        piped = sys.stdin.read().strip()
        if piped:
            prompt = piped

    if prompt is not None:
        engine = HarnessEngine(settings, interactive_mode=False)
        client = HeadlessClient(
            engine,
            output_format=ns.output_format,
            quiet=ns.quiet,
        )
        return int(asyncio.run(client.run_single_shot(prompt, resume_session_id=ns.resume)))

    engine = HarnessEngine(settings, interactive_mode=True)
    app = HarnessApp(engine, resume_session_id=ns.resume)
    app.run()
    return int(ExitCode.OK)


if __name__ == "__main__":
    raise SystemExit(main())
