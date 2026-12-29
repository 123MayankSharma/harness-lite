"""Single-owner reactive Textual TUI (`HarnessApp`) with fuzzy autocomplete, spinners & serialized modals."""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from rich.text import Text
from textual import events
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical
from textual.css.query import NoMatches
from textual.screen import ModalScreen
from textual.widgets import Input, OptionList, RichLog, Static
from textual.widgets.option_list import Option

from harness_lite.domain import (
    AgentState,
    PermissionMode,
    SessionRecord,
    TelemetryEvent,
    TelemetryEventType,
)
from harness_lite.domain.states import ACTIVE_STATES
from harness_lite.engine import HarnessEngine
from harness_lite.hitl.protocol import UiRequest, UiRequestKind, UiResponse
from harness_lite.memory import MemoryQuery
from harness_lite.ui.autocomplete import (
    CompletionItem,
    complete_at_file,
    complete_slash_command,
    format_prompt_prefix,
)
from harness_lite.ui.textual_app.modals import (
    AgentInspectorModal,
    ApprovalModal,
    CancelConfirmModal,
    SessionsModal,
    TimeoutExtendModal,
    UserInputModal,
)

SPINNER_FRAMES = ("⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏")
MAX_AGENT_LINES = 6
WAITING_LABELS = {
    AgentState.READY: "Queued",
    AgentState.BLOCKED: "Waiting for subagents",
    AgentState.WAITING_FOR_APPROVAL: "Waiting for your approval",
    AgentState.WAITING_FOR_INPUT: "Waiting for your answer",
    AgentState.PAUSED: "Paused",
}


@dataclass
class AgentActivity:
    name: str
    label: str
    started: float
    is_root: bool
    waiting: bool = False
    thinking_started: float | None = None
    thinking_chars: int = 0


def format_elapsed(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.1f}s"
    mins = int(seconds // 60)
    rem = int(seconds % 60)
    return f"{mins}m {rem:02d}s"


class HarnessApp(App[None]):
    """Single-owner Textual TUI owning 100% of terminal rendering, input, autocomplete, and HITL modals."""

    CSS = """
    Screen {
        layout: vertical;
    }
    #top-bar {
        height: 1;
        background: $primary-darken-2;
        color: $text;
        padding: 0 1;
    }
    #transcript {
        height: 1fr;
        padding: 0 1;
        border: none;
    }
    #activity-strip {
        height: auto;
        max-height: 9;
        background: $surface-lighten-1;
        color: $accent;
        padding: 0 1;
        display: none;
    }
    #command-output-box {
        display: none;
        height: auto;
        max-height: 14;
        border: solid $accent;
        background: $surface;
        padding: 0 1;
    }
    #command-output-header {
        height: 1;
        color: $accent;
        text-style: bold;
    }
    #command-output {
        height: auto;
        max-height: 11;
    }
    #autocomplete-popup {
        max-height: 8;
        display: none;
        border: solid $primary;
        background: $surface;
    }
    #composer-row {
        height: 3;
        padding: 0 1;
        border-top: solid $primary-darken-1;
    }
    #prompt-prefix {
        width: auto;
        content-align-vertical: middle;
        color: $success;
        padding-right: 1;
    }
    #prompt-input {
        width: 1fr;
        border: none;
    }
    #bottom-toolbar {
        height: 1;
        background: $panel;
        color: $text-muted;
        padding: 0 1;
    }
    """

    BINDINGS = [
        Binding("ctrl+c", "handle_ctrl_c", "Cancel / Exit", priority=True),
        Binding("ctrl+d", "quit_clean", "Exit", priority=True),
        Binding("ctrl+r", "reverse_history_search", "History search"),
        Binding("ctrl+j", "insert_newline", "Newline"),
    ]

    def __init__(
        self,
        engine: HarnessEngine,
        *,
        resume_session_id: str | None = None,
        skip_model_discovery: bool = False,
    ) -> None:
        super().__init__()
        self.engine = engine
        self._resume_session_id = resume_session_id
        self._skip_model_discovery = skip_model_discovery

        self._history: list[str] = []
        self._history_idx: int = -1
        self._history_path: Path | None = (
            None if engine.settings.in_memory else (engine.settings.harness_home / "history")
        )
        self._last_idle_ctrl_c: float = 0.0

        self._turn_active = False
        self._root_active = False
        self._prompt_queue: deque[str] = deque()
        self._switching_session = False
        self._active_turn_task: asyncio.Task[None] | None = None
        self._cancel_task: asyncio.Task[None] | None = None
        self._modal_open = False
        self._buffered_telemetry: list[TelemetryEvent] = []
        self._completions: list[CompletionItem] = []
        self._cached_agent_ids: list[str] = []
        self._cached_worktree_ids: list[str] = []

        self._spinner_idx = 0
        self._activity_label = ""
        self._activity_started = 0.0
        self._agent_activity: dict[str, AgentActivity] = {}
        self._stream_line_buf: list[str] = []

        self._telemetry_task: asyncio.Task[None] | None = None
        self._ui_actor_task: asyncio.Task[None] | None = None
        self._sub: Any = None
        self._shutdown_done = False

    def compose(self) -> ComposeResult:
        yield Static("harness-lite · starting...", id="top-bar")
        yield RichLog(id="transcript", wrap=True, highlight=False, markup=False)
        yield Static("", id="activity-strip")
        with Vertical(id="command-output-box"):
            yield Static("", id="command-output-header")
            yield RichLog(
                id="command-output",
                wrap=True,
                highlight=False,
                markup=False,
                auto_scroll=False,
            )
        yield OptionList(id="autocomplete-popup")
        with Horizontal(id="composer-row"):
            yield Static(format_prompt_prefix(self.engine.settings.workspace_root), id="prompt-prefix")
            yield Input(placeholder="Ask a coding task, @file, or /help...", id="prompt-input")
        yield Static("", id="bottom-toolbar")

    async def on_mount(self) -> None:
        self._load_history()
        self._refresh_bottom_toolbar()
        self.set_interval(0.12, self._tick_spinner)
        self.set_interval(0.5, self._poll_agent_activity)
        self.query_one("#prompt-input", Input).focus()

        self._set_activity("Starting harness-lite...")
        try:
            await self.engine.start(
                resume_session_id=self._resume_session_id,
                skip_model_discovery=self._skip_model_discovery,
            )
        except Exception as exc:
            self._clear_activity()
            self._write_line(f"[STARTUP ERROR] {exc}", style="bold red")
            await self._refresh_top_bar()
            self._refresh_bottom_toolbar()
            return

        await self._attach_session()

    async def _attach_session(self, *, preserve_transcript: bool = False) -> None:
        session = self.engine.session
        root = self.engine.root_agent
        assert session is not None and root is not None
        self._clear_activity()
        self._cached_agent_ids.clear()
        self._cached_worktree_ids.clear()
        self._buffered_telemetry.clear()
        self._stream_line_buf.clear()
        await self._refresh_completion_caches()
        await self._refresh_top_bar()
        self._refresh_bottom_toolbar()
        if not preserve_transcript:
            checkpoint = None
            if root.last_checkpoint_id:
                checkpoint = await self.engine.store.get_checkpoint(root.last_checkpoint_id)
            self.query_one("#transcript", RichLog).clear()
            self._show_session_banner(session)
            if checkpoint is not None:
                for message in checkpoint.messages_ref:
                    content = message.get("content")
                    if not isinstance(content, str) or not content:
                        continue
                    if message.get("role") == "user":
                        self._write_line(f"\n> {content}", style="bold green")
                    elif message.get("role") == "assistant" and not message.get("tool_calls"):
                        self._write_line(content)

        self._sub = self.engine.event_bus.subscribe(maxsize=1024)
        self._telemetry_task = asyncio.create_task(self._telemetry_loop())
        self._ui_actor_task = asyncio.create_task(self._ui_actor_loop())
        if root.state in ACTIVE_STATES or await self.engine.has_active_work():
            self._start_turn(None)
        await self._sync_agent_activity()

    def _show_session_banner(self, session: SessionRecord) -> None:
        model_ref = self.engine.active_model.ref if self.engine.active_model else "unconfigured"
        self._write_line(
            f"{session.name or 'New session'} · {session.session_id} · model: {model_ref} · "
            f"mode: {self._permission_mode.value} · sandbox: {self.engine.settings.sandbox}",
            style="bold cyan",
        )
        if self.engine.store.migrated_from_legacy_backup is not None:
            self._write_line(
                f"Archived legacy v1 SQLite database to {self.engine.store.migrated_from_legacy_backup} "
                "and initialized the current schema.",
                style="yellow",
            )
        if self.engine.sandbox_health and self.engine.sandbox_health.host_warning:
            self._write_line(self.engine.sandbox_health.message, style="bold yellow")
        if self.engine.recovery_report and (
            self.engine.recovery_report.replayed_events
            or self.engine.recovery_report.pending_hitl_request_ids
        ):
            rr = self.engine.recovery_report
            self._write_line(
                f"Recovered from WAL: replayed={rr.replayed_events} events, "
                f"pending_hitl={len(rr.pending_hitl_request_ids)}",
                style="yellow",
            )

    @property
    def _permission_mode(self) -> PermissionMode:
        root = self.engine.root_agent
        return root.tool_permissions.mode if root else self.engine.settings.permissions.mode

    async def _replace_session(self, session_id: str, *, preserve_transcript: bool = False) -> None:
        await self._detach_session()
        self.engine = self.engine.new_session_engine()
        await self.engine.start(resume_session_id=session_id, skip_model_discovery=True)
        await self._attach_session(preserve_transcript=preserve_transcript)

    async def _resume_session(self, selector: str) -> None:
        current = self.engine.session
        if current is None:
            self._render_session_unavailable("/sessions resume")
            return
        if self._turn_active or self._switching_session or self._modal_open or isinstance(self.screen, ModalScreen):
            self._write_command_line(
                "Finish the current turn or dialog before switching sessions.", style="yellow"
            )
            return

        self._switching_session = True
        composer = self.query_one("#prompt-input", Input)
        composer.disabled = True
        try:
            try:
                target = await self.engine.resolve_session(selector)
                if target.session_id == current.session_id:
                    self._write_command_line("Already on this session.")
                    return
                await self.engine.check_session_idle()
            except Exception as exc:
                self._write_command_line(str(exc), style="yellow")
                return

            self._set_activity("Opening session...")
            try:
                await self._replace_session(target.session_id)
            except Exception as exc:
                self._write_command_line(f"Could not resume {target.session_id}: {exc}", style="yellow")
                try:
                    await self._replace_session(current.session_id, preserve_transcript=True)
                    self._write_command_line(f"Restored {current.session_id}.")
                except Exception as restore_error:
                    self._clear_activity()
                    await self._refresh_top_bar()
                    self._write_command_line(
                        f"Could not reopen {current.session_id}: {restore_error}. Exit and retry with --resume.",
                        style="bold red",
                    )
                return
            self._write_command_line(
                f"Resumed {target.name or 'untitled session'} ({target.session_id}).", style="cyan"
            )
        finally:
            composer.disabled = False
            self._switching_session = False

    def _open_sessions_popup(self, session: SessionRecord, page: int) -> None:
        store, workspace_id = self.engine.store, self.engine.settings.workspace_id

        def _on_choice(session_id: str | None) -> None:
            if session_id:
                # Deferred because the popup is still on screen while this callback runs.
                self.call_later(self._handle_slash_command, f"/sessions resume {session_id}")

        self.push_screen(
            SessionsModal(
                lambda limit, offset: store.list_session_summaries(
                    workspace_id=workspace_id, limit=limit, offset=offset
                ),
                current_session_id=session.session_id,
                page=page,
            ),
            callback=_on_choice,
        )

    def on_resize(self) -> None:
        self._refresh_bottom_toolbar()

    def _refresh_bottom_toolbar(self) -> None:
        width = max(20, self.size.width or 80)
        mode = self._permission_mode.value
        sb = self.engine.settings.sandbox
        raw = f"Enter submit · Alt+Enter/Ctrl+J newline · Ctrl+R history · Ctrl+C cancel · mode: {mode} · sandbox: {sb}"
        clipped = raw[: max(1, width - 2)]
        self.query_one("#bottom-toolbar", Static).update(Text(clipped))

    async def _refresh_top_bar(self) -> None:
        model = self.engine.active_model.ref if self.engine.active_model else "none"
        session = self.engine.session
        cost = await self.engine.get_cost_summary() if session else {"total_cost_display": "unknown"}
        title = f"{session.name or 'New session'} ({session.session_id[-8:]})" if session else "-"
        bar = f"harness-lite · {model} · cost: {cost['total_cost_display']} · session: {title}"
        self.query_one("#top-bar", Static).update(Text(bar))

    def _write_line(self, text: str, *, style: str = "") -> None:
        """Write literal text safely to `#transcript` (NEVER interprets `[...]` as Rich markup!)."""
        log = self.query_one("#transcript", RichLog)
        log.write(Text(text, style=style))

    def _open_command_output(self, command_line: str) -> None:
        """Clear and display the dedicated `#command-output-box` drawer for a slash command."""
        box = self.query_one("#command-output-box", Vertical)
        header = self.query_one("#command-output-header", Static)
        out = self.query_one("#command-output", RichLog)
        out.clear()
        out.scroll_home(animate=False)
        header.update(Text(f"{command_line}  ·  [Esc] dismiss"))
        box.display = True

    def _write_command_line(self, text: str, *, style: str = "") -> None:
        """Write literal text safely to `#command-output` (NEVER interprets `[...]` as Rich markup!)."""
        out = self.query_one("#command-output", RichLog)
        out.write(Text(text, style=style))

    def _hide_command_output(self) -> None:
        """Hide the dedicated slash-command output drawer."""
        self.query_one("#command-output-box", Vertical).display = False

    def _render_session_unavailable(self, cmd: str) -> None:
        """Render a clear non-fatal error when a session-dependent command runs before engine startup."""
        self._write_command_line(
            f"Cannot run {cmd}: no active session (engine did not finish starting). "
            "Check startup errors above, or use /help, /model, /sandbox, or /exit.",
            style="yellow",
        )

    def _hide_autocomplete(self) -> None:
        popup = self.query_one("#autocomplete-popup", OptionList)
        popup.display = False
        self._completions = []

    def _apply_completion(self, idx: int) -> None:
        if not (0 <= idx < len(self._completions)):
            return
        chosen = self._completions[idx]
        inp = self.query_one("#prompt-input", Input)
        if inp.value.lstrip().startswith("/"):
            inp.value = chosen.insert_text + " "
        else:
            parts = inp.value.split()
            if parts:
                parts[-1] = chosen.insert_text
                inp.value = " ".join(parts) + " "
            else:
                inp.value = chosen.insert_text + " "
        inp.cursor_position = len(inp.value)
        self._hide_autocomplete()
        inp.focus()

    async def _refresh_completion_caches(self) -> None:
        session = self.engine.session
        if session is None:
            self._cached_agent_ids = []
            self._cached_worktree_ids = []
            return
        try:
            agents = await self.engine.store.list_agents(session.session_id)
            self._cached_agent_ids = [a.agent_id for a in agents]
            worktrees = await self.engine.store.list_worktrees(session.session_id)
            self._cached_worktree_ids = [w.worktree_id for w in worktrees]
        except Exception:
            pass

    def _set_activity(self, label: str) -> None:
        self._activity_label = label
        if self._activity_started == 0.0:
            self._activity_started = time.monotonic()
        self._render_activity()

    def _clear_activity(self) -> None:
        self._activity_label = ""
        self._activity_started = 0.0
        self._render_activity()

    def _tick_spinner(self) -> None:
        if self._activity_label or self._agent_activity:
            self._spinner_idx = (self._spinner_idx + 1) % len(SPINNER_FRAMES)
            self._render_activity()

    def _render_activity(self) -> None:
        now = time.monotonic()
        frame = SPINNER_FRAMES[self._spinner_idx]
        lines: list[Text] = []
        if self._activity_label:
            elapsed = format_elapsed(now - self._activity_started)
            lines.append(Text(f"{frame} {self._activity_label} ({elapsed})"))
        agents = sorted(self._agent_activity.values(), key=lambda a: not a.is_root)
        for a in agents[:MAX_AGENT_LINES]:
            mark = "·" if a.waiting else frame
            label = " ".join(a.label.split())
            lines.append(Text(f"{mark} {a.name} · {format_elapsed(now - a.started)} · {label}"))
        if len(agents) > MAX_AGENT_LINES:
            lines.append(Text(f"  +{len(agents) - MAX_AGENT_LINES} more · /agents active"))
        if self._prompt_queue:
            upcoming = " ".join(self._prompt_queue[0].split())
            lines.append(Text(f"  {len(self._prompt_queue)} queued · next: {upcoming}"))
        for line in lines:
            line.truncate(max(1, self.size.width - 2), overflow="ellipsis")
        strip = self.query_one("#activity-strip", Static)
        strip.display = bool(lines)
        strip.update(Text("\n").join(lines))

    async def _poll_agent_activity(self) -> None:
        if self._turn_active or self._agent_activity:
            await self._sync_agent_activity()

    async def _sync_agent_activity(self) -> None:
        """Match the activity lines to stored agent states, which telemetry alone can miss."""
        session = self.engine.session
        if session is None or self._sub is None:
            return
        try:
            agents = await self.engine.store.list_agents(session.session_id)
        except Exception:
            return
        if self.engine.session is not session:
            return
        live = {a.agent_id: a for a in agents if a.state == AgentState.RUNNING or a.state in WAITING_LABELS}
        for agent_id, entry in list(self._agent_activity.items()):
            if agent_id not in live and not (entry.is_root and self._root_active):
                del self._agent_activity[agent_id]
        for agent_id, agent in live.items():
            is_root = agent.parent_agent_id is None
            name = "root" if is_root else f"{agent.name} ({agent_id[-6:]})"
            entry = self._agent_entry(agent_id, name)
            if agent.state in WAITING_LABELS:
                entry.label = WAITING_LABELS[agent.state]
                entry.waiting = True
            elif entry.waiting:
                entry.label = "Working"
                entry.waiting = False
        self._render_activity()

    def _agent_entry(self, agent_id: str, name: str) -> AgentActivity:
        return self._agent_activity.setdefault(
            agent_id, AgentActivity(name, "Working", time.monotonic(), is_root=name == "root")
        )

    # ------------------------------------------------------------------
    # Single UI Actor Loop & Background Telemetry Isolation
    # ------------------------------------------------------------------

    async def _telemetry_loop(self) -> None:
        assert self._sub is not None
        while True:
            try:
                ev: TelemetryEvent = await self._sub.queue.get()
            except asyncio.CancelledError:
                return
            if self._modal_open:
                # Strict HITL isolation: buffer background output cleanly until modal closes!
                self._buffered_telemetry.append(ev)
            else:
                self._render_telemetry_event(ev)

    def _render_telemetry_event(self, ev: TelemetryEvent) -> None:
        et = ev.event_type
        if et in (
            TelemetryEventType.STREAM_REASONING_DELTA,
            TelemetryEventType.STREAM_TEXT_DELTA,
            TelemetryEventType.STREAM_TOOL_ARGS_DELTA,
            TelemetryEventType.SPINNER_STATE_CHANGED,
        ):
            entry = self._agent_entry(ev.agent_id, ev.agent_label)
            entry.waiting = False
        if et == TelemetryEventType.STREAM_REASONING_DELTA:
            if entry.thinking_started is None:
                entry.thinking_started = time.monotonic()
            entry.thinking_chars = int(ev.payload.get("chars", entry.thinking_chars))
            entry.label = f"Thinking... ({entry.thinking_chars:,} chars)"
        elif et == TelemetryEventType.STREAM_TEXT_DELTA:
            if entry.thinking_started is not None:
                dur = format_elapsed(time.monotonic() - entry.thinking_started)
                prefix = "" if entry.is_root else f"[{ev.agent_label}] "
                self._write_line(
                    f"💭 {prefix}Thought ({dur} · {entry.thinking_chars:,} chars)", style="dim italic"
                )
                entry.thinking_started = None
                entry.thinking_chars = 0
            entry.label = "Writing response..."
            root_id = self.engine.root_agent.agent_id if self.engine.root_agent else None
            if root_id is None or ev.agent_id == root_id:
                self._stream_line_buf.append(str(ev.payload.get("text", "")))
        elif et == TelemetryEventType.STREAM_TOOL_ARGS_DELTA:
            entry.label = f"Preparing tool call: {ev.payload.get('name', 'tool')}..."
        elif et == TelemetryEventType.SPINNER_STATE_CHANGED:
            entry.label = str(ev.payload.get("label", "Working..."))
        elif et == TelemetryEventType.WARNING:
            self._write_line(f"[WARNING] {ev.payload.get('message', '')}", style="bold yellow")
        elif et == TelemetryEventType.DOMAIN_EVENT_NOTIFICATION:
            if ev.payload.get("kind") == "subagent_completed":
                self._agent_activity.pop(ev.agent_id, None)
                preview = str(ev.payload.get("preview", ""))
                wt = str(ev.payload.get("worktree_summary", ""))
                hint = str(ev.payload.get("inspect_hint", ""))
                self._write_line(
                    f"[{ev.agent_label}] {ev.payload.get('state')}{wt}  ({hint})",
                    style="cyan",
                )
                if preview:
                    self._write_line(f"  {preview}", style="dim")

    def _flush_buffered_telemetry(self) -> None:
        if not self._buffered_telemetry:
            return
        pending = list(self._buffered_telemetry)
        self._buffered_telemetry.clear()
        for ev in pending:
            self._render_telemetry_event(ev)

    async def _ui_actor_loop(self) -> None:
        """Single actor pulling UiRequests strictly 1-at-a-time; zero competing prompts."""
        while True:
            req = await self.engine.ui_queue.next_request()
            if req is None:
                return
            self._modal_open = True
            self.engine.timeout_clock.pause()
            try:
                resp = await self._present_modal(req)
                await self.engine.ui_queue.complete_request(req, resp)
            finally:
                self.engine.timeout_clock.resume()
                self._modal_open = False
                self._flush_buffered_telemetry()

    async def _present_modal(self, req: UiRequest) -> UiResponse:
        done_fut: asyncio.Future[UiResponse] = asyncio.get_running_loop().create_future()

        def _on_dismiss(result: UiResponse | None) -> None:
            if not done_fut.done():
                done_fut.set_result(result or UiResponse(action="deny"))

        if req.kind == UiRequestKind.TOOL_APPROVAL:
            screen: Any = ApprovalModal(req, diff_viewer=self.engine.settings.diff_viewer)
        elif req.kind == UiRequestKind.USER_INPUT:
            screen = UserInputModal(req)
        elif req.kind == UiRequestKind.CANCEL_CONFIRM:
            screen = CancelConfirmModal(req)
        elif req.kind == UiRequestKind.TIMEOUT_EXTEND:
            screen = TimeoutExtendModal(req)
        else:
            return UiResponse(action="deny")

        self.push_screen(screen, callback=_on_dismiss)
        return await done_fut

    # ------------------------------------------------------------------
    # Composer Input, Fuzzy Autocomplete & Slash Commands
    # ------------------------------------------------------------------

    def on_key(self, event: events.Key) -> None:
        if isinstance(self.screen, ModalScreen):
            return
        try:
            inp = self.query_one("#prompt-input", Input)
            popup = self.query_one("#autocomplete-popup", OptionList)
            cmd_box = self.query_one("#command-output-box", Vertical)
        except NoMatches:
            return

        if event.key == "escape":
            if popup.display:
                self._hide_autocomplete()
                inp.focus()
                event.prevent_default()
                event.stop()
                return
            if cmd_box.display:
                self._hide_command_output()
                inp.focus()
                event.prevent_default()
                event.stop()
                return
            return

        if popup.display and self._completions:
            if event.key == "tab" and self.focused in (inp, popup):
                idx = popup.highlighted if popup.highlighted is not None else 0
                self._apply_completion(idx)
                event.prevent_default()
                event.stop()
                return
            if self.focused is inp:
                if event.key == "down":
                    if popup.highlighted is None:
                        popup.highlighted = 0
                    else:
                        popup.action_cursor_down()
                    event.prevent_default()
                    event.stop()
                    return
                if event.key == "up":
                    if popup.highlighted is None:
                        popup.highlighted = len(self._completions) - 1
                    else:
                        popup.action_cursor_up()
                    event.prevent_default()
                    event.stop()
                    return

    async def on_input_changed(self, event: Input.Changed) -> None:
        if event.input.id != "prompt-input" or event.input.value != event.value:
            return
        val = event.value
        popup = self.query_one("#autocomplete-popup", OptionList)

        items: list[CompletionItem] = []
        if val.lstrip().startswith("/"):
            session_ids: list[str] = []
            parts = val.split()
            if val[-1].isspace():
                parts.append("")
            if (
                len(parts) == 3
                and parts[0].lower() == "/sessions"
                and parts[1] in ("resume", "delete")
            ):
                self._hide_autocomplete()
                session = self.engine.session
                if session is None:
                    return
                try:
                    session_ids = await self.engine.store.list_session_ids(
                        workspace_id=self.engine.settings.workspace_id,
                        exclude_session_id=session.session_id,
                        query=parts[2],
                        limit=12,
                    )
                except Exception:
                    return
                if event.input.value != val or self.engine.session is not session:
                    return
            models = [m.ref for m in self.engine.catalog.models.values()]
            items = complete_slash_command(
                val,
                models=models,
                agent_ids=self._cached_agent_ids,
                session_ids=session_ids,
                worktree_ids=self._cached_worktree_ids,
            )
        elif not val.endswith(" "):
            tokens = val.split()
            if tokens and tokens[-1].startswith("@"):
                items = complete_at_file(tokens[-1], self.engine.settings.workspace_root)

        self._completions = items
        popup.clear_options()
        if items:
            for it in items:
                popup.add_option(Option(Text(f"{it.display}  — {it.description}")))
            popup.highlighted = 0
            popup.display = True
        else:
            popup.display = False

    def on_option_list_option_selected(self, event: OptionList.OptionSelected) -> None:
        if event.option_list.id != "autocomplete-popup":
            return
        self._apply_completion(event.option_index)

    async def on_input_submitted(self, event: Input.Submitted) -> None:
        if event.input.id != "prompt-input" or self._switching_session:
            return
        text = event.value.strip()
        event.input.value = ""
        self._hide_autocomplete()
        if not text:
            return
        self._append_history(text)
        if text.startswith("/"):
            await self._handle_slash_command(text)
            return
        self._hide_command_output()
        if self.engine.session is None or self.engine.root_agent is None:
            self._write_line(
                "[ERROR] No active session (engine did not finish starting). Run /help, /model, or /exit.",
                style="bold red",
            )
            return
        if self._turn_active:
            self._prompt_queue.append(text)
            self._render_activity()
            return
        self._send_prompt(text)

    def _send_prompt(self, text: str) -> None:
        self._write_line(f"\n> {text}", style="bold green")
        self._start_turn(text)

    def _start_turn(self, prompt: str | None) -> None:
        self._turn_active = True
        self._active_turn_task = asyncio.create_task(self._run_turn(prompt))

    async def _run_turn(self, prompt: str | None) -> None:
        self._stream_line_buf.clear()
        root = self.engine.root_agent
        assert root is not None
        self._root_active = prompt is not None or root.state in ACTIVE_STATES
        if self._root_active:
            self._agent_entry(root.agent_id, "root").label = (
                "Thinking..." if prompt is not None else "Resuming task..."
            )
        self._render_activity()
        try:
            if prompt is not None:
                await self.engine.submit_user_prompt(prompt)
                await self._refresh_top_bar()
            while self._root_active:
                outcome = await self.engine.wait_for_root_terminal()
                if outcome.final_state == AgentState.PAUSED and outcome.error == "TIMEOUT_EXPIRED":
                    req = await self.engine.ui_queue.submit(
                        kind=UiRequestKind.TIMEOUT_EXTEND,
                        agent_id=self.engine.root_agent.agent_id if self.engine.root_agent else "root",
                        agent_label="root",
                        payload={},
                    )
                    resp = await req.response_future
                    if resp.action == "extend" and resp.extend_seconds:
                        await self.engine.resume_paused_root(extend_seconds=resp.extend_seconds)
                        self._write_line(
                            f"Extended timeout by {resp.extend_seconds:.0f}s — resuming task...",
                            style="cyan",
                        )
                        continue
                    await self.engine.cancel_active_turn()
                    self._write_line("[Stopped on timeout.]", style="yellow")
                    break

                final_text = outcome.final_text or "".join(self._stream_line_buf)
                if outcome.final_state == AgentState.COMPLETED:
                    if final_text:
                        self._write_line(final_text)
                elif outcome.final_state == AgentState.CANCELLED:
                    self._write_line("[Task cancelled cleanly.]", style="yellow")
                else:
                    self._write_line(
                        f"[ERROR] {outcome.error or outcome.final_state.value}", style="bold red"
                    )
                break
            self._root_active = False
            self._agent_activity.pop(root.agent_id, None)
            await self._refresh_completion_caches()
            await self._refresh_top_bar()
            # Background subagents still belong to this task, so the next prompt waits for them.
            await self.engine.wait_until_idle()
        except Exception as exc:
            self._write_line(f"[ERROR] {exc}", style="bold red")
        finally:
            self._turn_active = False
            self._root_active = False
            self._agent_activity.pop(root.agent_id, None)
            self._render_activity()
        if self._prompt_queue:
            self._send_prompt(self._prompt_queue.popleft())

    async def _handle_slash_command(self, line: str) -> None:
        parts = line.split()
        cmd = parts[0].lower()
        args = parts[1:]

        if cmd in ("/exit", "/quit"):
            await self.action_quit_clean()
            return

        self._open_command_output(line)
        try:
            if cmd == "/help":
                from harness_lite.ui.autocomplete import SLASH_COMMANDS

                for c, d in SLASH_COMMANDS:
                    self._write_command_line(f"  {c:<12} {d}")
            elif cmd == "/mode":
                if not args:
                    self._write_command_line(
                        f"Current permission mode: {self._permission_mode.value}"
                    )
                else:
                    try:
                        new_mode = PermissionMode(args[0])
                        await self.engine.set_permission_mode(new_mode)
                        self._refresh_bottom_toolbar()
                        self._write_command_line(
                            f"Switched permission mode to {new_mode.value}.", style="cyan"
                        )
                    except ValueError:
                        self._write_command_line(
                            "Valid modes: strict | ask | auto-edit | full-auto", style="yellow"
                        )
            elif cmd == "/model":
                if args and args[0] == "refresh":
                    self._set_activity("Refreshing model endpoints...")
                    try:
                        await self.engine.catalog.discover()
                    finally:
                        self._clear_activity()
                    self._write_command_line(
                        f"Discovered {len(self.engine.catalog.models)} model(s)."
                    )
                    for err in self.engine.catalog.errors:
                        self._write_command_line(
                            f"  [endpoint error] {err.endpoint_name} ({err.base_url}): {err.error}",
                            style="yellow",
                        )
                elif args:
                    try:
                        spec = await self.engine.switch_model(args[0])
                        await self._refresh_top_bar()
                        self._write_command_line(
                            f"Switched to {spec.ref} · ctx: {spec.context_hint()} · pricing: {spec.pricing_status.value}",
                            style="cyan",
                        )
                    except ValueError as exc:
                        self._write_command_line(str(exc), style="yellow")
                else:
                    if not self.engine.catalog.models and not self.engine.catalog.errors:
                        self._write_command_line(
                            "No models configured or discovered. Run /model refresh after configuring credentials.",
                            style="yellow",
                        )
                    for i, spec in enumerate(self.engine.catalog.models.values(), 1):
                        mark = (
                            "*"
                            if self.engine.active_model and spec.ref == self.engine.active_model.ref
                            else " "
                        )
                        self._write_command_line(
                            f" {mark} {i}. {spec.ref} · ctx={spec.context_hint()} · pricing={spec.pricing_status.value}"
                        )
                    for err in self.engine.catalog.errors:
                        self._write_command_line(
                            f"  [endpoint error] {err.endpoint_name} ({err.base_url}): {err.error}",
                            style="yellow",
                        )
            elif cmd in ("/agents", "/agent"):
                session = self.engine.session
                lifecycle = self.engine.lifecycle
                if session is None or lifecycle is None:
                    self._render_session_unavailable(cmd)
                    return
                if not args or args[0] == "active":
                    info = await lifecycle.format_agents_summary(
                        session.session_id, active_only=(bool(args) and args[0] == "active")
                    )
                    self._write_command_line(info["summary"])
                else:
                    agents = await self.engine.store.list_agents(session.session_id)
                    target = None
                    sel = args[0]
                    if sel.isdigit() and 1 <= int(sel) <= len(agents):
                        target = agents[int(sel) - 1]
                    else:
                        target = next(
                            (a for a in agents if a.agent_id == sel or a.agent_id.endswith(sel)),
                            None,
                        )
                    if target is None:
                        self._write_command_line(f"Agent {sel!r} not found.", style="yellow")
                    else:
                        events_list = await self.engine.store.list_events(
                            session.session_id, agent_id=target.agent_id
                        )
                        timeline = "\n".join(
                            f"  LSN {e.wal_lsn}: {e.event_type.value} ({e.occurred_at.isoformat()})"
                            for e in events_list[-20:]
                        )
                        detail = (
                            f"Agent: {target.name} ({target.agent_id})\n"
                            f"Profile: {target.profile} · State: {target.state.value} · Depth: {target.depth}\n"
                            f"Working Dir: {target.working_directory}\n"
                            f"Turns: {target.turn_count} · Tools: {target.tool_call_count}\n"
                            f"Tokens: in={target.total_input_tokens:,} out={target.total_output_tokens:,}\n\n"
                            f"Lifecycle Timeline:\n{timeline or '  (none)'}"
                        )
                        self._hide_command_output()
                        self.push_screen(
                            AgentInspectorModal(f"Agent Inspector: {target.name}", detail),
                            callback=lambda _res: self.query_one("#prompt-input", Input).focus(),
                        )
                await self._refresh_completion_caches()
            elif cmd == "/worktrees":
                session = self.engine.session
                worktrees = self.engine.worktrees
                if session is None or worktrees is None:
                    self._render_session_unavailable(cmd)
                    return
                if not args or args[0] == "list":
                    wts = await self.engine.store.list_worktrees(session.session_id)
                    if not wts:
                        self._write_command_line("No subagent worktrees in this session.")
                    for wt in wts:
                        self._write_command_line(
                            f"  {wt.worktree_id} · agent={wt.agent_id[-8:]} · branch={wt.branch_name} · "
                            f"status={wt.status.value} · stats={wt.diff_stats}"
                        )
                elif len(args) >= 2 and args[0] in ("diff", "merge", "discard"):
                    res = await worktrees.apply_decision(
                        worktree_id=args[1], action=args[0]  # type: ignore[arg-type]
                    )
                    self._write_command_line(str(res.get("summary", res)))
                else:
                    self._write_command_line(
                        "Usage: /worktrees [list | diff <id> | merge <id> | discard <id>]",
                        style="yellow",
                    )
                await self._refresh_completion_caches()
            elif cmd == "/cancel":
                session = self.engine.session
                if session is None or self.engine.lifecycle is None:
                    self._render_session_unavailable(cmd)
                    return
                target = args[0] if args else "all"
                if target == "all" and not self._turn_active:
                    self._write_command_line("No task is running.")
                    return
                self._set_activity("Cancelling task..." if target == "all" else f"Cancelling {target}...")
                try:
                    if target == "all":
                        cancelled = await self.engine.cancel_active_turn()
                    else:
                        cancelled = await self.engine.cancel_agents(target)
                finally:
                    self._clear_activity()
                self._write_command_line(f"Cancelled {len(cancelled)} agent(s).", style="yellow")
                await self._refresh_completion_caches()
            elif cmd == "/cost":
                if self.engine.session is None:
                    self._render_session_unavailable(cmd)
                    return
                c = await self.engine.get_cost_summary()
                for r in c["agents"]:
                    self._write_command_line(
                        f"  {r['name']} ({r['model_ref']}): in={r['input_tokens']:,} out={r['output_tokens']:,} cost={r['cost_display']}"
                    )
                self._write_command_line(
                    f"Total: in={c['total_input_tokens']:,} out={c['total_output_tokens']:,} cost={c['total_cost_display']}",
                    style="bold cyan",
                )
            elif cmd == "/compact":
                if (
                    self.engine.session is None
                    or self.engine.root_agent is None
                    or self.engine.context_manager is None
                ):
                    self._render_session_unavailable(cmd)
                    return
                self._set_activity("Compacting conversation context...")
                try:
                    res = await self.engine.manual_compact()
                finally:
                    self._clear_activity()
                if res.degraded:
                    self._write_command_line(
                        f"[WARNING] Compaction degraded ({res.summary_source}): {res.failure_reason}",
                        style="bold yellow",
                    )
                self._write_command_line(
                    f"Compaction complete: {res.tokens_before:,} -> {res.tokens_after:,} tokens (compacted={res.compacted}).",
                    style="cyan",
                )
            elif cmd == "/sandbox":
                h = await self.engine.sandbox.health_check()
                self._write_command_line(f"Sandbox '{h.backend}': healthy={h.healthy} · {h.message}")
                if h.remediation:
                    self._write_command_line(f"  Remediation: {h.remediation}", style="yellow")
            elif cmd == "/timeout":
                if not args:
                    t = self.engine.settings.timeout_s
                    self._write_command_line(
                        f"Run timeout budget: {'unlimited' if t is None else f'{t}s'}"
                    )
                elif args[0].lower() in ("none", "infinite", "inf"):
                    self.engine.set_timeout(None)
                    self._write_command_line("Run timeout set to unlimited.")
                else:
                    try:
                        sec = float(args[0])
                        self.engine.set_timeout(sec)
                        self._write_command_line(f"Run timeout set to {sec}s.")
                    except ValueError:
                        self._write_command_line("Usage: /timeout <seconds|none>", style="yellow")
            elif cmd == "/mcp":
                if not self.engine.mcp.statuses:
                    self._write_command_line("No MCP servers configured.")
                for st in self.engine.mcp.statuses.values():
                    err = f" · error={st.error}" if st.error else ""
                    self._write_command_line(
                        f"  {st.name} [{st.transport}]: {st.status} · {len(st.tools)} tools{err}"
                    )
            elif cmd == "/sessions":
                session = self.engine.session
                if session is None:
                    self._render_session_unavailable(cmd)
                    return
                action = args[0] if args else "list"
                if action == "resume" and len(args) == 2:
                    await self._resume_session(args[1])
                    return
                if action == "delete" and len(args) == 2:
                    try:
                        ok, msg = await self.engine.delete_session(args[1])
                    except Exception as exc:
                        ok, msg = False, f"Could not delete session: {exc}"
                    self._write_command_line(msg, style="cyan" if ok else "yellow")
                    return
                if action != "list" or len(args) > 2:
                    self._write_command_line(
                        "Usage: /sessions [list [page] | resume <id|latest> | delete <id>]",
                        style="yellow",
                    )
                    return

                try:
                    page = int(args[1]) if len(args) == 2 else 1
                except ValueError:
                    page = 0
                if page < 1:
                    self._write_command_line(
                        "Usage: /sessions list [page] (page must be a positive integer).",
                        style="yellow",
                    )
                    return
                self._hide_command_output()
                self._open_sessions_popup(session, page)
            elif cmd == "/memory":
                session = self.engine.session
                memory = self.engine.memory
                if session is None or memory is None:
                    self._render_session_unavailable(cmd)
                    return
                if args and args[0] == "search" and len(args) > 1:
                    qtext = " ".join(args[1:])
                    hits = await memory.retrieve(
                        MemoryQuery(
                            session_id=session.session_id,
                            workspace_id=self.engine.settings.workspace_id,
                            task_text=qtext,
                        )
                    )
                    for h in hits:
                        self._write_command_line(
                            f"  [{h.item.tier.value}:{h.item.category}] {h.item.title}: {h.item.content}"
                        )
                    if not hits:
                        self._write_command_line(
                            "No matching memory items above relevance threshold."
                        )
                else:
                    st = await memory.stats(
                        session_id=session.session_id,
                        workspace_id=self.engine.settings.workspace_id,
                    )
                    self._write_command_line(
                        f"Memory counts — short: {st['short']}, medium: {st['medium']}, long: {st['long']}"
                    )
            elif cmd == "/debug":
                if self.engine.session is None:
                    self._render_session_unavailable(cmd)
                    return
                from harness_lite.observability import format_diagnostic_report

                if args and args[0] == "dump":
                    target_path = Path(args[1]) if len(args) > 1 else None
                    saved = await self.engine.export_debug_bundle(target_path)
                    self._write_command_line(
                        f"Exported redacted debug bundle to {saved}", style="cyan"
                    )
                else:
                    snap = await self.engine.inspect_debug()
                    self._write_command_line(format_diagnostic_report(snap))
            else:
                self._write_command_line(
                    f"Unknown command {cmd!r}. Type /help for commands.", style="yellow"
                )
        finally:
            if not isinstance(self.screen, ModalScreen):
                self.query_one("#prompt-input", Input).focus()

    # ------------------------------------------------------------------
    # Keybinding Actions (Ctrl+C Cancel Confirm, History, Clean Exit)
    # ------------------------------------------------------------------

    async def action_handle_ctrl_c(self) -> None:
        if self._turn_active:
            # Awaiting the answer here would block the key press that gives it.
            if self._cancel_task is None or self._cancel_task.done():
                self._cancel_task = asyncio.create_task(self._confirm_cancel())
            return

        now = time.monotonic()
        inp = self.query_one("#prompt-input", Input)
        if inp.value:
            inp.value = ""
            self._last_idle_ctrl_c = now
            return
        if now - self._last_idle_ctrl_c <= 2.0:
            await self.action_quit_clean()
        else:
            self._last_idle_ctrl_c = now
            self._write_line("Press Ctrl+C again within 2s (or Ctrl+D / /exit) to quit.", style="dim")

    async def _confirm_cancel(self) -> None:
        req = await self.engine.ui_queue.submit(
            kind=UiRequestKind.CANCEL_CONFIRM,
            agent_id=self.engine.root_agent.agent_id if self.engine.root_agent else "root",
            agent_label="root",
            payload={},
        )
        resp = await req.response_future
        if resp.action == "cancel":
            await self.engine.cancel_active_turn()

    def action_insert_newline(self) -> None:
        inp = self.query_one("#prompt-input", Input)
        inp.value = inp.value + "\n"
        inp.cursor_position = len(inp.value)

    def action_reverse_history_search(self) -> None:
        if not self._history:
            return
        self._history_idx = (self._history_idx + 1) % len(self._history)
        inp = self.query_one("#prompt-input", Input)
        inp.value = self._history[-(self._history_idx + 1)]
        inp.cursor_position = len(inp.value)

    async def _shutdown_resources(self) -> None:
        if self._shutdown_done:
            return
        self._shutdown_done = True
        await self._detach_session()

    async def _detach_session(self) -> None:
        tasks = [
            t
            for t in (self._active_turn_task, self._cancel_task, self._telemetry_task, self._ui_actor_task)
            if t is not None and not t.done()
        ]
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if self._sub is not None:
            self._sub.close()
            self._sub = None
        self._agent_activity.clear()
        await self.engine.close()

    async def on_unmount(self) -> None:
        await self._shutdown_resources()

    async def action_quit_clean(self) -> None:
        await self._shutdown_resources()
        self.exit()

    def _load_history(self) -> None:
        if self._history_path and self._history_path.exists():
            self._history = [
                ln for ln in self._history_path.read_text(encoding="utf-8", errors="replace").splitlines() if ln.strip()
            ][-500:]

    def _append_history(self, line: str) -> None:
        self._history.append(line)
        self._history_idx = -1
        if self._history_path is not None:
            self._history_path.parent.mkdir(parents=True, exist_ok=True)
            with open(self._history_path, "a", encoding="utf-8") as fh:
                fh.write(line.replace("\n", " ") + "\n")
