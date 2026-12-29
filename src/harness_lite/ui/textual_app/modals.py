"""Textual ModalScreen dialogs for strict 1-at-a-time HITL prompts and agent inspection."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from pathlib import Path
from typing import Any, Awaitable, Callable

from rich.markup import escape
from rich.text import Text
from textual.app import ComposeResult
from textual.binding import Binding
from textual.containers import Vertical, VerticalScroll
from textual.screen import ModalScreen
from textual.widgets import Button, Input, Label, OptionList, Static
from textual.widgets.option_list import Option

from harness_lite.hitl.protocol import UiRequest, UiResponse
from harness_lite.storage.sqlite_store import SessionSummary
from harness_lite.tools.diff import find_vimdiff_command, launch_vimdiff_readonly


class ApprovalModal(ModalScreen[UiResponse]):
    """Single-use per-call tool approval modal with agent attribution, diff preview & vimdiff."""

    CSS = """
    ApprovalModal {
        align: center middle;
    }
    #approval-box {
        width: 90%;
        max-width: 110;
        height: auto;
        max-height: 85%;
        border: heavy $warning;
        background: $surface;
        padding: 1 2;
    }
    #approval-diff {
        max-height: 18;
        border: solid $primary-darken-2;
        padding: 0 1;
        margin: 1 0;
    }
    """

    BINDINGS = [
        Binding("a", "approve", "Approve once"),
        Binding("d", "deny", "Deny"),
        Binding("v", "open_vimdiff", "Open in vimdiff"),
        Binding("escape", "deny", "Deny"),
    ]

    def __init__(self, ui_request: UiRequest, *, diff_viewer: str = "auto") -> None:
        super().__init__()
        self._req = ui_request
        self._diff_viewer = diff_viewer
        self._has_vimdiff = (
            diff_viewer != "inline"
            and bool(ui_request.payload.get("diff_preview"))
            and find_vimdiff_command() is not None
        )
        self._watch_task: asyncio.Task[None] | None = None

    def compose(self) -> ComposeResult:
        p = self._req.payload
        tool_name = str(p.get("tool_name", "unknown"))
        args_str = json.dumps(p.get("arguments") or {}, indent=2, default=str)
        cwd = str(p.get("working_directory", ""))
        req_id = str(p.get("request_id", ""))
        diff_preview = p.get("diff_preview")

        with Vertical(id="approval-box"):
            yield Label(
                f"Tool Approval Required  ·  [{escape(self._req.agent_label)}]",
                id="approval-title",
            )
            yield Static(
                Text(
                    f"Tool: {tool_name}\n"
                    f"Directory: {cwd}\n"
                    f"Request ID (single-use): {req_id}\n"
                    f"Arguments:\n{args_str}"
                )
            )
            if diff_preview:
                with VerticalScroll(id="approval-diff"):
                    yield Static(Text(str(diff_preview)))
            menu_lines = [
                "[a] Approve once (strictly bound to this single tool call)",
                "[d] Deny (default on Enter)",
            ]
            if self._has_vimdiff:
                menu_lines.append("[v] Open in vimdiff")
            yield Static(Text("\n".join(menu_lines)))
            yield Button("Deny (default)", id="btn-deny", variant="error")
            yield Button("Approve once [a]", id="btn-approve", variant="success")

    def on_mount(self) -> None:
        self.query_one("#btn-deny", Button).focus()
        self._watch_task = asyncio.create_task(self._watch_cancel())

    async def _watch_cancel(self) -> None:
        await self._req.cancellation_event.wait()
        if self.is_mounted:
            self.dismiss(UiResponse(action="deny", reason="cancelled"))

    def on_unmount(self) -> None:
        if self._watch_task and not self._watch_task.done():
            self._watch_task.cancel()

    def on_button_pressed(self, event: Button.Pressed) -> None:
        if event.button.id == "btn-approve":
            self.action_approve()
        else:
            self.action_deny()

    def action_approve(self) -> None:
        self.dismiss(UiResponse(action="approve"))

    def action_deny(self) -> None:
        self.dismiss(UiResponse(action="deny", reason="Denied by user"))

    def action_open_vimdiff(self) -> None:
        if not self._has_vimdiff:
            return
        p = self._req.payload
        args = p.get("arguments") or {}
        raw_path = str(args.get("path", "file.txt"))
        wd = Path(str(p.get("working_directory", ".")))
        target = wd / raw_path
        old_text = target.read_text(encoding="utf-8", errors="replace") if target.exists() and target.is_file() else ""
        if p.get("tool_name") == "write_file":
            new_text = str(args.get("content", ""))
        else:
            new_text = old_text.replace(str(args.get("old_str", "")), str(args.get("new_str", "")), 1)
        with self.app.suspend():
            launch_vimdiff_readonly(old_text, new_text, raw_path)


class UserInputModal(ModalScreen[UiResponse]):
    """Indefinite `ask_user` modal supporting numbered choices, freeform input, and default value."""

    CSS = """
    UserInputModal {
        align: center middle;
    }
    #input-box {
        width: 85%;
        max-width: 96;
        height: auto;
        border: heavy $accent;
        background: $surface;
        padding: 1 2;
    }
    """

    def __init__(self, ui_request: UiRequest) -> None:
        super().__init__()
        self._req = ui_request
        self._choices: list[str] = list(ui_request.payload.get("choices") or [])
        self._default: str = str(ui_request.payload.get("default") or "")
        self._watch_task: asyncio.Task[None] | None = None

    def compose(self) -> ComposeResult:
        q = str(self._req.payload.get("question", "Input required:"))
        with Vertical(id="input-box"):
            yield Label(f"Input Requested  ·  [{escape(self._req.agent_label)}]")
            yield Static(Text(q))
            if self._choices:
                numbered = "\n".join(f"  {i}. {c}" for i, c in enumerate(self._choices, 1))
                yield Static(Text(f"Choices (enter number or custom text):\n{numbered}"))
            yield Input(
                value=self._default,
                placeholder="Type your response and press Enter...",
                id="user-answer-input",
            )

    def on_mount(self) -> None:
        self.query_one("#user-answer-input", Input).focus()
        self._watch_task = asyncio.create_task(self._watch_cancel())

    async def _watch_cancel(self) -> None:
        await self._req.cancellation_event.wait()
        if self.is_mounted:
            self.dismiss(UiResponse(action="deny", reason="cancelled"))

    def on_unmount(self) -> None:
        if self._watch_task and not self._watch_task.done():
            self._watch_task.cancel()

    def on_input_submitted(self, event: Input.Submitted) -> None:
        val = event.value.strip() or self._default
        if self._choices and val.isdigit():
            idx = int(val) - 1
            if 0 <= idx < len(self._choices):
                val = self._choices[idx]
        self.dismiss(UiResponse(action="answer", value=val))


class CancelConfirmModal(ModalScreen[UiResponse]):
    """Interactive Ctrl+C modal: ALWAYS asks `Cancel task? (y/n): ` and auto-dismisses if task finishes."""

    CSS = """
    CancelConfirmModal {
        align: center middle;
    }
    #cancel-box {
        width: 60;
        height: auto;
        border: heavy $error;
        background: $surface;
        padding: 1 2;
    }
    """

    BINDINGS = [
        Binding("y", "confirm_cancel", "Yes, cancel"),
        Binding("n", "resume_task", "No, continue"),
        Binding("enter", "resume_task", "No, continue"),
        Binding("escape", "resume_task", "No, continue"),
    ]

    def __init__(self, ui_request: UiRequest) -> None:
        super().__init__()
        self._req = ui_request
        self._watch_task: asyncio.Task[None] | None = None

    def compose(self) -> ComposeResult:
        with Vertical(id="cancel-box"):
            yield Static(Text("Cancel task? (y/n):"))
            yield Button("No — Continue (default)", id="btn-no", variant="primary")
            yield Button("Yes — Cancel task [y]", id="btn-yes", variant="error")

    def on_mount(self) -> None:
        self.query_one("#btn-no", Button).focus()
        self._watch_task = asyncio.create_task(self._watch_auto_dismiss())

    async def _watch_auto_dismiss(self) -> None:
        await self._req.cancellation_event.wait()
        if self.is_mounted:
            self.dismiss(UiResponse(action="continue", reason="task_completed_naturally"))

    def on_unmount(self) -> None:
        if self._watch_task and not self._watch_task.done():
            self._watch_task.cancel()

    def on_button_pressed(self, event: Button.Pressed) -> None:
        if event.button.id == "btn-yes":
            self.action_confirm_cancel()
        else:
            self.action_resume_task()

    def action_confirm_cancel(self) -> None:
        self.dismiss(UiResponse(action="cancel"))

    def action_resume_task(self) -> None:
        self.dismiss(UiResponse(action="continue"))


class TimeoutExtendModal(ModalScreen[UiResponse]):
    """Interactive finite-timeout guardrail modal allowing extension by N seconds or clean stop."""

    CSS = """
    TimeoutExtendModal {
        align: center middle;
    }
    #timeout-box {
        width: 68;
        height: auto;
        border: heavy $warning;
        background: $surface;
        padding: 1 2;
    }
    """

    def __init__(self, ui_request: UiRequest) -> None:
        super().__init__()
        self._req = ui_request

    def compose(self) -> ComposeResult:
        with Vertical(id="timeout-box"):
            yield Static(Text("Run timeout budget reached. Extend by seconds (e.g. 60) or leave blank to stop:"))
            yield Input(value="60", id="extend-seconds")
            yield Button("Extend", id="btn-extend", variant="success")
            yield Button("Stop task", id="btn-stop", variant="error")

    def on_button_pressed(self, event: Button.Pressed) -> None:
        if event.button.id == "btn-extend":
            raw = self.query_one("#extend-seconds", Input).value.strip()
            try:
                sec = float(raw)
            except ValueError:
                sec = 60.0
            self.dismiss(UiResponse(action="extend", extend_seconds=max(1.0, sec)))
        else:
            self.dismiss(UiResponse(action="cancel"))


class SessionsModal(ModalScreen[str | None]):
    """Session picker that returns the chosen session ID."""

    CSS = """
    SessionsModal {
        align: center middle;
    }
    #sessions-box {
        width: 90%;
        max-width: 110;
        height: auto;
        max-height: 85%;
        border: heavy $accent;
        background: $surface;
        padding: 1 2;
    }
    #sessions-list {
        height: auto;
        max-height: 22;
        margin: 1 0;
    }
    """

    BINDINGS = [
        Binding("escape", "close_modal", "Close"),
        Binding("q", "close_modal", "Close"),
        Binding("n", "turn_page(1)", "Next page"),
        Binding("p", "turn_page(-1)", "Previous page"),
    ]

    PAGE_SIZE = 10

    def __init__(
        self,
        load_page: Callable[[int, int], Awaitable[list[SessionSummary]]],
        *,
        current_session_id: str,
        page: int = 1,
    ) -> None:
        super().__init__()
        self._load_page = load_page
        self._current_session_id = current_session_id
        self._page = page
        self._has_next = False

    def compose(self) -> ComposeResult:
        with Vertical(id="sessions-box"):
            yield Label("Sessions", id="sessions-title")
            yield OptionList(id="sessions-list")
            yield Static("", id="sessions-hint")

    async def on_mount(self) -> None:
        await self._show_page(self._page)
        self.query_one("#sessions-list", OptionList).focus()

    async def _show_page(self, page: int) -> None:
        hint = self.query_one("#sessions-hint", Static)
        try:
            rows = await self._load_page(self.PAGE_SIZE + 1, (page - 1) * self.PAGE_SIZE)
        except Exception as exc:
            hint.update(Text(f"Could not list sessions: {exc}", style="yellow"))
            return
        self._page = page
        self._has_next = len(rows) > self.PAGE_SIZE
        options = self.query_one("#sessions-list", OptionList)
        options.clear_options()
        for row in rows[: self.PAGE_SIZE]:
            current = row.session_id == self._current_session_id
            updated = datetime.fromisoformat(row.updated_at).astimezone().strftime("%d %b %H:%M")
            label = Text(row.name or "Untitled session", style="bold")
            label.append(
                f"\n  {'current' if current else row.progress} · {updated} · {row.session_id}",
                style="dim",
            )
            options.add_option(Option(label, id=row.session_id, disabled=current))
        options.action_first()
        keys = ["[Enter] Resume", "[Esc] Close"]
        if self._has_next:
            keys.insert(1, "[n] Next page")
        if page > 1:
            keys.insert(1, "[p] Previous page")
        self.query_one("#sessions-title", Label).update(f"Sessions  ·  page {page}")
        hint.update(Text(" · ".join(keys) if rows else "No sessions on this page. [p] Previous page · [Esc] Close"))

    async def action_turn_page(self, step: int) -> None:
        if (step > 0 and self._has_next) or (step < 0 and self._page > 1):
            await self._show_page(self._page + step)

    def on_option_list_option_selected(self, event: OptionList.OptionSelected) -> None:
        self.dismiss(event.option.id)

    def action_close_modal(self) -> None:
        self.dismiss(None)


class AgentInspectorModal(ModalScreen[None]):
    """Full `/agents <id>` detail inspector showing metadata, timeline, worktree & tool transcript."""

    CSS = """
    AgentInspectorModal {
        align: center middle;
    }
    #inspector-box {
        width: 92%;
        height: 85%;
        border: heavy $primary;
        background: $surface;
        padding: 1 2;
    }
    """

    BINDINGS = [Binding("escape", "close_modal", "Close"), Binding("q", "close_modal", "Close")]

    def __init__(self, title: str, content: str) -> None:
        super().__init__()
        self._title = title
        self._content = content

    def compose(self) -> ComposeResult:
        with Vertical(id="inspector-box"):
            yield Label(escape(self._title))
            with VerticalScroll():
                yield Static(Text(self._content))
            yield Button("Close [Esc]", id="btn-close")

    def on_button_pressed(self, event: Button.Pressed) -> None:
        self.dismiss(None)

    def action_close_modal(self) -> None:
        self.dismiss(None)
