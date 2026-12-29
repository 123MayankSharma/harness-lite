"""Headless single-shot CLI client (`-p` / piped stdin) supporting text, json, and ndjson formats."""

from __future__ import annotations

import asyncio
import json
import sys
from typing import Any, Literal, TextIO

from harness_lite.domain import (
    AgentState,
    ExitCode,
    PermissionMode,
    TelemetryEventType,
)
from harness_lite.engine import HarnessEngine
from harness_lite.hitl import UiRequestKind, UiResponse


class HeadlessClient:
    """Deterministic CI-friendly client enforcing uniform json/ndjson contracts and exit codes."""

    def __init__(
        self,
        engine: HarnessEngine,
        *,
        output_format: Literal["text", "json", "ndjson"] = "text",
        quiet: bool = False,
        stdout: TextIO | None = None,
        stderr: TextIO | None = None,
    ) -> None:
        self._engine = engine
        self._fmt = output_format
        self._quiet = quiet
        self._stdout = stdout or sys.stdout
        self._stderr = stderr or sys.stderr
        self._summary_emitted = False

    def _warn(self, message: str) -> None:
        if not self._quiet:
            self._stderr.write(f"[WARN] {message}\n")
            self._stderr.flush()

    def _error(self, message: str) -> None:
        # Fatal diagnostics are NEVER suppressed even under --quiet
        self._stderr.write(f"[ERROR] {message}\n")
        self._stderr.flush()

    def _emit_ndjson(self, record: dict[str, Any]) -> None:
        # Strict invariant: NEVER emit any event after the terminal summary line!
        if self._summary_emitted:
            return
        self._stdout.write(json.dumps(record, default=str) + "\n")
        self._stdout.flush()

    def _emit_terminal_summary(
        self,
        *,
        status: str,
        exit_code: ExitCode,
        final_output: str = "",
        error: str | None = None,
        session_id: str | None = None,
        cost: dict[str, Any] | None = None,
    ) -> None:
        if self._summary_emitted:
            return
        doc: dict[str, Any] = {
            "schema_version": 1,
            "type": "summary",
            "status": status,
            "exit_code": int(exit_code),
            "session_id": session_id,
            "final_output": final_output,
            "error": error,
            "cost": cost or {},
        }
        if self._fmt == "json":
            self._stdout.write(json.dumps(doc, default=str) + "\n")
            self._stdout.flush()
        elif self._fmt == "ndjson":
            self._emit_ndjson(doc)
        self._summary_emitted = True

    async def run_single_shot(
        self,
        prompt: str,
        *,
        resume_session_id: str | None = None,
        skip_model_discovery: bool = False,
    ) -> ExitCode:
        # Upfront operational warnings on stderr (unless --quiet)
        if self._engine.settings.sandbox == "none":
            self._warn(
                "Sandbox is disabled (--sandbox none). Shell commands execute directly on the host machine. "
                "Consider --sandbox docker or --sandbox microvm."
            )
        mode = self._engine.settings.permissions.mode
        if mode in (PermissionMode.STRICT, PermissionMode.ASK, PermissionMode.AUTO_EDIT):
            self._warn(
                f"Running headless in permission mode '{mode.value}': any tool call requiring approval "
                "will be auto-denied. Configure explicit allow_rules or --permission-mode full-auto if intended."
            )

        try:
            session = await self._engine.start(
                resume_session_id=resume_session_id,
                skip_model_discovery=skip_model_discovery,
            )
        except Exception as exc:
            self._error(str(exc))
            self._emit_terminal_summary(
                status="error",
                exit_code=ExitCode.ERROR,
                error=str(exc),
            )
            return ExitCode.ERROR

        sub = self._engine.event_bus.subscribe(maxsize=2048)
        stop_bg = asyncio.Event()
        streamed_chunks: list[str] = []

        async def _telemetry_consumer() -> None:
            while not stop_bg.is_set() or not sub.queue.empty():
                try:
                    ev = await asyncio.wait_for(sub.queue.get(), timeout=0.05)
                except asyncio.TimeoutError:
                    continue
                if ev.event_type == TelemetryEventType.STREAM_TEXT_DELTA:
                    txt = str(ev.payload.get("text", ""))
                    streamed_chunks.append(txt)
                    if self._fmt == "text":
                        self._stdout.write(txt)
                        self._stdout.flush()
                    elif self._fmt == "ndjson":
                        self._emit_ndjson(
                            {
                                "schema_version": 1,
                                "type": "event",
                                "event_type": ev.event_type.value,
                                "agent_id": ev.agent_id,
                                "payload": ev.payload,
                            }
                        )
                elif ev.event_type == TelemetryEventType.WARNING:
                    self._warn(str(ev.payload.get("message", "")))
                elif self._fmt == "ndjson":
                    self._emit_ndjson(
                        {
                            "schema_version": 1,
                            "type": "event",
                            "event_type": ev.event_type.value,
                            "agent_id": ev.agent_id,
                            "payload": ev.payload,
                        }
                    )

        async def _headless_hitl_responder() -> None:
            while not stop_bg.is_set():
                req = await self._engine.ui_queue.next_request(timeout_s=0.05)
                if req is None:
                    continue
                if req.kind == UiRequestKind.USER_INPUT:
                    await self._engine.ui_queue.complete_request(
                        req,
                        UiResponse(
                            action="error",
                            reason="ask_user is unavailable in headless mode (-p).",
                        ),
                    )
                elif req.kind == UiRequestKind.TOOL_APPROVAL:
                    await self._engine.ui_queue.complete_request(
                        req,
                        UiResponse(
                            action="deny",
                            reason="Auto-denied in headless mode (requires approval).",
                        ),
                    )
                else:
                    await self._engine.ui_queue.complete_request(req, UiResponse(action="deny"))

        tel_task = asyncio.create_task(_telemetry_consumer())
        hitl_task = asyncio.create_task(_headless_hitl_responder())

        exit_code = ExitCode.OK
        status = "completed"
        final_output = ""
        error_msg: str | None = None

        try:
            async with asyncio.timeout(self._engine.settings.timeout_s):
                await self._engine.wait_until_idle()
                if streamed_chunks and self._fmt == "text":
                    self._stdout.write("\n")
                streamed_chunks.clear()
                await self._engine.submit_user_prompt(prompt)
                outcome = await self._engine.wait_for_root_terminal()
            final_output = outcome.final_text or "".join(streamed_chunks)
            if outcome.final_state == AgentState.COMPLETED:
                status = "completed"
                exit_code = ExitCode.OK
                if self._fmt == "text" and final_output and not final_output.endswith("\n"):
                    self._stdout.write("\n")
                    self._stdout.flush()
            elif outcome.error == "TIMEOUT":
                status = "timeout"
                exit_code = ExitCode.TIMEOUT
                error_msg = "Run timeout budget exceeded."
                self._stderr.write(f"[TIMEOUT] {error_msg}\n")
                self._stderr.flush()
            elif outcome.final_state == AgentState.CANCELLED:
                status = "cancelled"
                exit_code = ExitCode.CANCELLED
                error_msg = "Cancelled."
            else:
                status = "error"
                exit_code = ExitCode.ERROR
                error_msg = outcome.error or f"Agent terminated with state {outcome.final_state.value}"
                self._error(error_msg)
        except asyncio.TimeoutError:
            await self._engine.cancel_active_turn()
            status = "timeout"
            exit_code = ExitCode.TIMEOUT
            error_msg = f"Headless run exceeded timeout of {self._engine.settings.timeout_s}s."
            self._stderr.write(f"[TIMEOUT] {error_msg}\n")
            self._stderr.flush()
        except (KeyboardInterrupt, asyncio.CancelledError):
            await self._engine.cancel_active_turn()
            status = "cancelled"
            exit_code = ExitCode.CANCELLED
            error_msg = "Interrupted by SIGINT."
        except Exception as exc:
            status = "error"
            exit_code = ExitCode.ERROR
            error_msg = str(exc)
            self._error(error_msg)
        finally:
            stop_bg.set()
            await asyncio.gather(tel_task, hitl_task, return_exceptions=True)
            sub.close()
            cost_summary = await self._engine.get_cost_summary()
            # Emit terminal summary BEFORE teardown so ZERO teardown events ever follow summary!
            self._emit_terminal_summary(
                status=status,
                exit_code=exit_code,
                final_output=final_output,
                error=error_msg,
                session_id=session.session_id,
                cost=cost_summary,
            )
            await self._engine.close()

        return exit_code
