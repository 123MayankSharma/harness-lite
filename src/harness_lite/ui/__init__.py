"""UI clients: Textual interactive TUI, Headless CLI, and fuzzy autocomplete."""

from harness_lite.ui.autocomplete import (
    SLASH_COMMANDS,
    CompletionItem,
    complete_at_file,
    complete_slash_command,
    format_prompt_prefix,
    fuzzy_score,
)
from harness_lite.ui.headless import HeadlessClient
from harness_lite.ui.textual_app import HarnessApp

__all__ = [
    "SLASH_COMMANDS",
    "CompletionItem",
    "HarnessApp",
    "HeadlessClient",
    "complete_at_file",
    "complete_slash_command",
    "format_prompt_prefix",
    "fuzzy_score",
]
