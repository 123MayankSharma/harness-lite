# 10 — Textual CLI & Headless Client Architecture

## 1. Single-Owner UI Architecture

`harness-lite` enforces a strict **Engine ↔ Client boundary**. `HarnessEngine` never writes to `stdout`/`stderr` or reads from `stdin`. Two first-class clients attach to the exact same engine:

1. **`HarnessApp` (`textual.app.App`)** — Interactive reactive TUI owning 100% of terminal rendering, keyboard input, spinners, fuzzy completion, and HITL modals.
2. **`HeadlessClient` (`-p` / piped `stdin`)** — Scriptable CI/CD client consuming the same event stream and answering `UiRequest`s deterministically.

---

## 2. Textual TUI Layout & Widget Hierarchy

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│ TopStatusBar: harness-lite · model: claude-sonnet-4-5 · ctx: 68% left · $0.04│
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│ TranscriptView (RichLog / VerticalScroll — auto-follows unless scrolled up)  │
│   • User turns & streamed assistant Markdown (safe literal [...] escaping)   │
│   • Collapsible Thinking summary: 💭 Thought (3.4s · 1,240 chars)            │
│   • Typed Tool Call Cards (never regex-scraping raw tool JSON)               │
│   • Dimmed 2-3 line Subagent completion previews + worktree diff + /agents   │
│   • Prominent startup warnings (host execution on --sandbox none, etc.)      │
│                                                                              │
├──────────────────────────────────────────────────────────────────────────────┤
│ LiveActivityStrip (docked above input; hidden when idle)                     │
│   ⠋ root · 3.4s · Thinking... (1,240 chars)                                  │
│   ⠋ api-scan (4f9a1c) · 12.1s · Running grep TODO                            │
├──────────────────────────────────────────────────────────────────────────────┤
│ AutocompletePopup (floating overlay above composer on `@file` or `/cmd`)     │
├──────────────────────────────────────────────────────────────────────────────┤
│ PromptComposer                                                               │
│ harness(harness-lite)> _                                                     │
├──────────────────────────────────────────────────────────────────────────────┤
│ BottomToolbar (strictly 1 line, clipped to terminal width — never wraps)     │
│ Enter submit · Ctrl+J newline · Ctrl+R history · Ctrl+C cancel · mode: ...   │
└──────────────────────────────────────────────────────────────────────────────┘
```

### 2.1 Composer & Fuzzy Autocomplete
- **Prompt Prefix:** Always displays current workspace folder name: `harness(<directory>)> ` (gracefully handles root paths like `C:\` or `/`).
- **Keybindings:**
  - `Enter`: Submit prompt
  - `Ctrl+J`: Insert newline
  - `Ctrl+R`: Step backward through persistent input history (`~/.harness-lite/history`; RAM-only in `--in-memory` mode)
  - `Ctrl+C`: Active run → pushes priority-0 `CANCEL_CONFIRM` modal (`Cancel task? (y/n): `); idle prompt → clear input or press twice within 2s to exit cleanly
- **Fuzzy `@file` Completion:** Typing `@<subseq>` fuzzy-matches workspace-relative paths respecting `.gitignore` and standard ignore dirs (`.git`, `.venv`, `node_modules`, `__pycache__`), normalizing both `/` and Windows `\` separators.
- **Fuzzy `/command` & Argument Completion:** Fuzzy-matches slash commands with descriptions (`/md` → `/model`, `/mode`; `/agt` → `/agents`) and dynamically completes arguments for `/mode`, `/model`, `/agents`, `/cancel`, `/sessions resume`, `/sessions delete`, `/timeout`, and `/worktrees`.
- **Session discovery:** Ordinary startup and prompt completion do not list historical sessions. `/sessions` opens `SessionsModal`, which reads one page of workspace summaries at a time. Completion queries matching IDs only while editing a resume or delete argument.
- **Switching sessions:** Validate the target and require an idle session with no pending UI requests. Detach the UI tasks, close the old engine, and start a fresh engine for the selected ID using the existing model catalog and providers. Restore the retained checkpoint transcript, bind new telemetry and UI consumers, and monitor recovered work without submitting a new prompt. On failure, try to reopen the previous ID.

### 2.2 Live Spinners, Timers & Thinking Display
Each unfinished agent has its own line with its current action and elapsed time. Working agents show a spinner, and waiting agents show what they are waiting for. The strip shows six agents, then a count of the rest.

Every blocking operation renders a live spinner + elapsed timer (`0.4s`, `12.3s`, `1m 05s`):
- Startup (sandbox boot, MCP connections, model catalog discovery)
- Waiting for model response & model thinking/reasoning (`Thinking... (3.4s · 1,240 chars)` → collapses to `💭 Thought (3.4s · 1,240 chars)`)
- Streaming tool arguments (`Preparing tool call: <name>...`)
- Executing tools & shell commands
- Waiting on / cancelling subagents
- Manual `/compact` & `/model refresh`

### 2.3 Single UI Actor Queue & Modal Isolation

A single background worker (`_ui_actor_loop`) inside `HarnessApp` reads from `HITLOrchestrator`'s `UiRequest` queue **one item at a time**:

```mermaid
flowchart LR
    HITL["HITLOrchestrator<br/>Priority Queue[UiRequest]"] --> ACTOR["HarnessApp._ui_actor_loop<br/>(Strict 1-at-a-time)"]
    ACTOR -->|"1. Enable telemetry buffer<br/>2. Pause timeout clock"| MODAL["Push Textual ModalScreen<br/>• ApprovalModal (with diff + [v] vimdiff)<br/>• UserInputModal (choices + freeform)<br/>• CancelConfirmModal (auto-dismiss)<br/>• TimeoutExtendModal"]
    MODAL -->|"3. User submits decision"| RESOLVE["Resolve UiRequest.response_future"]
    RESOLVE -->|"4. Resume timeout clock<br/>5. Flush buffered background events"| TRANSCRIPT["TranscriptView"]
```

- **External `vimdiff` Handoff:** Pressing `[v]` inside `ApprovalModal` calls Textual's native `with self.app.suspend():` to hand terminal control cleanly to `vimdiff`/`nvim -d` with read-only temp files (always deleted in `finally`), then returns seamlessly to the exact approval modal without terminal corruption.
- **Literal Text Safety:** All user/model/tool text rendered in Rich/Textual widgets uses `rich.markup.escape` or `Text(...)` objects so literal `[...]` brackets in code/logs are never mangled as Rich markup tags.

---

## 3. Slash Commands Surface

| Command | Behavior |
|---|---|
| `/help` | Display all slash commands, keybindings, and descriptions |
| `/model [model\|#\|provider:model\|refresh]` | List discovered models (with endpoint errors, context window provenance & pricing status), pick interactively, switch mid-session, or refresh endpoints |
| `/agents [active\|<id>\|<#>]` (alias `/agent`) | Live agent state-machine tree, active-only filter, or full detail inspector modal (metadata, prompt, state transitions, worktree diff status, tool transcript, log export path) |
| `/worktrees [list\|diff <id>\|merge <id>\|discard <id>]` | Inspect, diff, selectively merge, or discard completed subagent Git worktrees |
| `/cancel [<agent_id>\|all]` | Stop the current task and all its subagents (default), or one subagent and its tree (spinner + timer) |
| `/cost` | Per-agent and session token/cost breakdown with honest `priced` / `free` / `unknown` formatting (`$0.01000 (+ unknown)`) |
| `/compact` | Trigger manual non-destructive compaction with spinner, `LandmarkLedger` summary, and yellow warning if degraded fallback occurred |
| `/mode [strict\|ask\|auto-edit\|full-auto]` | View or switch policy fallback mode mid-session |
| `/sandbox` | Inspect active sandbox backend (`none`/`docker`/`microvm`) and health diagnostics |
| `/timeout [seconds\|none\|infinite]` | View or update run timeout budget |
| `/mcp` | List configured MCP servers, connection statuses, errors, and discovered `mcp__*` tools |
| `/sessions` or `/sessions list [page]` | Open the sessions popup: name, progress and last activity, ten per page |
| `/sessions resume <id>` or `/sessions resume latest` | Open a saved workspace session; `latest` is the most recently active other session with work in it |
| `/sessions delete <id>` | Delete an inactive session (FK-safe cascade) |
| `/memory [stats\|search <query>]` | Inspect STM/MTM/LTM counts and test precise retrieval queries for transparency |
| `/exit` (alias `/quit`) | Stop workers, leaving unfinished work resumable, flush WAL/SQLite, teardown MCP & sandbox, exit |

---

## 4. Headless Single-Shot CLI (`-p` / Piped `stdin`)

When invoked with `-p "<prompt>"` or piped stdin, `cli.py` skips Textual and mounts `HeadlessClient` onto the exact same `HarnessEngine`:

### 4.1 Output Formats (`--output-format`)
- **`text` (default):** Streams final assistant text to `stdout`; operational status, spinners-as-lines, and warnings go to `stderr`.
- **`json`:** Buffers execution and emits **exactly ONE** uniform `schema_version: 1` summary JSON object to `stdout` on completion, timeout, cancellation, OR startup/runtime failure (guaranteeing `| jq '.final_output'` never breaks).
- **`ndjson`:** Streams each typed event as one JSON line to `stdout`, followed by exactly one terminal `summary` JSON line (strictly zero teardown events emitted after `summary`).

### 4.2 Quiet Mode, Warnings & Exit Codes
- **`-q` / `--quiet`:** Suppresses informational progress and warnings on `stderr` while always preserving fatal `[ERROR]` and fatal `[TIMEOUT]` diagnostics.
- **Upfront Warnings (when not `--quiet`):** Immediately warns on `stderr` when running headless in `strict`/`ask`/`auto-edit` mode (explaining which tool calls will auto-deny) and when `--sandbox none` executes commands directly on the host.
- **Deterministic Exit Codes:**
  - `0` — Completed successfully
  - `1` — Startup, configuration, provider, or runtime error
  - `2` — Invalid CLI arguments / usage
  - `124` — Run timeout exceeded
  - `130` — Cancelled via `SIGINT` (`Ctrl+C`)

### 4.3 Session Diagnostics
- **`--inspect-session <id|latest>`:** Prints a report of a stored session's agents, checkpoints, WAL, dead-lettered queue messages and logs, then exits. `--output-format json` prints the same data as JSON.
- **`--dump-debug-bundle <path>`:** Used with `--inspect-session` to also write a redacted JSON bundle.
- **`--debug` / `--log-level`:** Set the detail written to the session's `debug.jsonl`.
