# `harness-lite` — Product & UX Specification Handoff

> **Status:** This is the original v1 product specification. Where v2 behaves differently, [architecture/INDEX.md](./architecture/INDEX.md) section 3 takes precedence. Known gaps are listed in [BUILD-PLAN.md](./BUILD-PLAN.md).

> **Purpose of this document:** Captures every settled **product capability, user-facing behavior, interaction contract, safety rule, CLI surface, and UX invariant** for `harness-lite`, decoupled from its current internals.
>
> **Why a handoff now:** Through real-world usage and iterative bug hunting (`BUG-01` through `BUG-16`), we validated the product and UX thoroughly — and discovered that the **internals need a structural revamp** (specifically the UI/terminal ownership model, concurrency/cancellation model, and Engine ↔ Client boundary). Use this document as the **source of truth for what the product must do from the user's point of view** while rebuilding the internals cleanly.

---

## 1. Product Vision & Scope

`harness-lite` is a Python 3.11+ (`uv`-managed) terminal coding agent harness (in the category of Claude Code and OpenAI Codex CLI) with two first-class execution modes:

1. **Interactive Terminal Session** — conversational coding assistant with live streaming, tool execution, human-in-the-loop approvals, interactive user-input prompts, subagent orchestration, slash commands, and session management.
2. **Headless Single-Shot CLI (`-p`)** — scriptable, CI-friendly execution with clean `text`, buffered `json`, and streaming `ndjson` outputs and deterministic exit codes.

---

## 2. Startup, Configuration & Readiness Contract

### 2.1 Configuration Precedence (Lowest → Highest)
1. Built-in defaults
2. User config: `~/.harness-lite/config.toml` (overridable via `HARNESS_HOME`)
3. Project config: `<workspace>/.harness-lite/config.toml`
4. Environment variables (`HARNESS_PROVIDER`, `HARNESS_MODEL`, `HARNESS_BASE_URL`, `HARNESS_TIMEOUT`, `HARNESS_SANDBOX`, `HARNESS_PERMISSION_MODE`, `HARNESS_DIFF_VIEWER`, `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `HARNESS_API_KEY`)
5. CLI flags

### 2.2 Project Instructions (`AGENTS.md`)
- `AGENTS.md` is the canonical base instructions file.
- Discovered and merged hierarchically:
  1. User-global: `~/.harness-lite/AGENTS.md`
  2. Workspace root: `<workspace>/AGENTS.md`
  3. Scoped subdirectory overrides: `<workspace>/<subdir>/AGENTS.md` (loaded lazily once when files inside `<subdir>` are read).

### 2.3 Startup Readiness & Fail-Fast Behavior
- **No silent broken startup:** Launching `harness-lite` with **no registered models and no valid provider credentials** MUST fail immediately at startup with a clear, actionable error explaining how to configure credentials (`ANTHROPIC_API_KEY`, `OPENAI_API_KEY`), define `.harness-lite/models.json`, or target a local endpoint (`--provider openai-compat`).
- **Host-execution warning (`--sandbox none`):** Whenever no sandbox is enabled (`--sandbox none`, the default), the startup screen MUST prominently warn the user that shell commands execute directly on the host machine and mention `--sandbox docker` / `--sandbox microvm` for isolation.
- **No silent model mismatch:** `--provider openai-compat` without `--model` must NEVER silently send a cloud default like `claude-sonnet-4-5` to a local server; it must pick a discovered local model or fail clearly.
- **Startup progress feedback:** All startup steps (sandbox boot, MCP server connections, model catalog discovery) must display a live spinner with elapsed time.

---

## 3. Providers, Dynamic Model Catalog, Context & Cost Honesty

### 3.1 Supported Providers
- **Anthropic** (streaming, tool use, prompt caching for static system prompt, `AGENTS.md`, and tool definitions)
- **OpenAI** (streaming, tool use)
- **OpenAI-Compatible / Local** (Ollama, vLLM, LM Studio, OpenRouter, custom proxies — no real API key required for local servers)

### 3.2 Dynamic Model Catalog (`models.json`)
- The model catalog MUST NOT be purely static/hardcoded.
- Endpoints are configured via JSON files merged in order:
  1. `~/.harness-lite/models.json`
  2. `<workspace>/.harness-lite/models.json`
  3. `--models-config <path>`
- Supports `${ENV_VAR}` expansion in headers/URLs and per-endpoint `"enabled": true|false`.
- Supports OpenAI/Anthropic `/v1/models` (`{"data": [...]}`) and Ollama `/api/tags` + `/api/show` (for real reported context windows).
- **Strict credential isolation:** An endpoint with an explicit `api_key_env` must ONLY read that env var — never fall through to another provider's API key. Never forward `OPENAI_API_KEY` or `ANTHROPIC_API_KEY` to arbitrary third-party/custom endpoints.
- One unreachable or malformed endpoint must degrade gracefully (recorded as an endpoint error visible in `/model`) without breaking healthy endpoints.

### 3.3 Context Window & Cost Transparency
- **Never mislead the user with fake `$0.00000` or silent 128k defaults:**
  - Pricing status must distinguish three explicit states:
    - **`priced`** — known USD rate (show `$X.XXXXX`)
    - **`free`** — confirmed local endpoint (`localhost`, `127.0.0.1`, `::1`, `host.docker.internal`) with no override (show `free`)
    - **`unknown`** — unpriced cloud or remote `openai-compat` endpoint like OpenRouter (show `unknown`, and in mixed `/cost` rollups show `$0.01000 (+ unknown)` rather than hiding unknown usage)
  - Context window provenance must distinguish **`reported`** (from endpoint), **`configured`** (from `model_overrides`), and **`fallback`** (assumed default — explicitly annotated with a hint telling the user how to configure `model_overrides.<model>.context_window`).

---

## 4. Interactive Terminal UX & Ergonomics

### 4.1 Prompt, Directory Indicator & Bottom Toolbar
- **Prompt format:** Always show the current workspace directory name alongside the prompt:
  ```text
  harness(<directory>)>
  ```
  *(e.g., `harness(harness-lite)> `; falls back cleanly on filesystem roots like `C:\` or `/`.)*
- **Multiline editing:** `Enter` submits; `Alt+Enter` and `Ctrl+J` insert a newline; `Ctrl+R` searches persistent input history (`~/.harness-lite/history`, or RAM-only in `--in-memory` mode).
- **Compact single-line bottom toolbar:** Always fitted strictly to terminal width (never wrapping or tearing near the bottom of the screen):
  ```text
  Enter submit · Alt+Enter newline · Ctrl+R history · Ctrl+C cancel · mode: ask · sandbox: none
  ```
- **Single unified input surface:** Every interactive prompt (main prompt, tool approvals, `ask_user`, `/model` picker, timeout extension, cancel confirmation) MUST go through one singular input architecture — never competing `input()` threads, multiple `PromptSession` instances, or raw `stdout` writes colliding with an active prompt.

### 4.2 Fuzzy Autocomplete
- **`@<file_name>` fuzzy file completion:** Typing `@` followed by any subsequence fuzzy-matches workspace-relative file paths (respecting `.gitignore` and standard ignore dirs like `.git`, `.venv`, `node_modules`, `__pycache__`), normalizing both `/` and Windows `\` separators.
- **`/<command>` fuzzy command & argument completion:**
  - Fuzzy-matches slash commands with descriptions (e.g., `/md` → `/model`, `/mode`; `/agt` → `/agents`).
  - Dynamically completes arguments for `/mode`, `/model`, `/agents` / `/agent`, `/cancel`, `/sessions resume`, `/sessions delete`, and `/timeout`.

### 4.3 Live Feedback, Spinners, Timers & Thinking Display
- **Every blocking action MUST show a live spinner with a corresponding elapsed timer** (`0.4s`, `12.3s`, `1m 05s`):
  - Waiting for model response
  - Model thinking / reasoning
  - Streaming tool-call arguments (`Preparing tool call: <name>...`)
  - Running a tool or shell command
  - Running / waiting on subagents
  - Manual compaction (`/compact`)
  - Cancelling subagents (`/cancel`)
  - Refreshing models (`/model refresh`)
  - Session startup
- **Reasoning / Thinking feedback:** Works for both Anthropic thinking blocks AND OpenAI-compatible reasoning models (`reasoning_content` / `reasoning` from Ollama/Qwen3/DeepSeek/vLLM). Shows live elapsed time + character count while thinking (`Thinking... (3.4s · 1,240 chars)`), collapsing to a concise summary (`💭 Thought (3.4s · 1,240 chars)`) when done.
- **No terminal distortion:** Background output, spinners, and modals MUST NEVER overwrite the prompt line, tear the bottom toolbar at the end of the page, or leave Rich markup tags mangling literal `[...]` text.

### 4.4 Human-in-the-Loop (HITL) Strict Serialization & Clean Isolation
- **Critical UX invariant:** Whenever **any** human-in-the-loop prompt is active (tool approval, `ask_user`, timeout extension, cancel confirmation):
  1. Background async agents MAY continue computing in the background, **but NO background logs, tool lines, or spinners may print to the screen** while the user is reading/answering the prompt.
  2. **NO second agent may open a competing prompt** until the current human decision completes (strict one-at-a-time HITL queue).
  3. Buffered background updates appear cleanly in order only *after* the user finishes responding.
  4. Every approval and `ask_user` prompt MUST clearly identify **which agent** (`root` vs `subagent name + ID`) is asking.
- **Paused timeout during human thinking:** Waiting for the user to answer an approval, `ask_user`, cancel confirmation, or timeout prompt MUST pause the run timeout clock (reentrantly, so nested prompts never unpause it early).

### 4.5 `Ctrl+C` Cancellation Behavior
- **In interactive mode:** Pressing `Ctrl+C` during an active task **ALWAYS asks `Cancel task? (y/n): `** — whether pressed once, twice, or $N$ times:
  - `y` / `yes` → gracefully cancels the active LLM stream, kills child subprocess groups cleanly (Windows + POSIX), cascades cancellation to child subagents, flushes partial state to the session log, and returns cleanly to the prompt without killing the session.
  - `n` / `no` / Enter → resumes the task seamlessly with the timeout clock and elapsed timer preserved.
  - If the task finishes naturally while `Cancel task? (y/n): ` is open, the stale prompt dismisses automatically.
  - Pressing `Ctrl+C` at the idle prompt clears/prompts to press `Ctrl+C` again within 2s (or `Ctrl+D` / `/exit`) to exit cleanly.
- **In headless mode (`-p`):** `Ctrl+C` cancels immediately with no interactive prompt and exits with code `130`.

### 4.6 Timeout Guardrail
- **Default initial run timeout is unlimited (`None` / infinite).**
- Users can opt into a finite wall-clock budget via `--timeout <seconds>`, `HARNESS_TIMEOUT`, `config.toml`, `--ask-timeout` (prompt at startup), or `/timeout <seconds>` mid-session.
- When a finite timeout expires:
  - **Interactive:** Pauses cleanly and asks the user whether to extend by $N$ seconds or stop.
  - **Headless:** Stops cleanly, emits terminal output, and exits with code `124`.

---

## 5. Core Toolset & MCP Client

### 5.1 Built-In Tools
| Tool | Behavior & UX Notes |
|---|---|
| `read_file` | UTF-8 text with 1-based line numbers, optional `start_line`/`end_line`, binary detection, directory listing fallback, nested `AGENTS.md` loading. |
| `write_file` | Create or overwrite file inside workspace; computes diff in memory before approval. |
| `edit_file` | Exact-match surgical replacement (`old_str`, `new_str`, optional `replace_all`); fails explicitly on 0 or >1 matches so code is never silently corrupted. |
| `glob` | Gitignore-aware recursive file matching. |
| `grep` | Regex search using `rg` if available, pure-Python fallback otherwise. |
| `shell` | Runs commands through the active `SandboxBackend` (`none`, `docker`, `microvm`) with cwd validation, timeout, and process-group kill on cancel. |
| `ask_user` | Lets the root agent or any subagent ask the user a clarifying question or request runtime task input (supports optional numbered `choices`, custom freeform text, and `default`). Auto-allowed by policy (non-mutating, unless explicitly denied); returns an explicit error in headless mode. |
| `spawn_agent`, `wait_agent`, `cancel_agent`, `list_agents` | Full subagent orchestration (see Section 6). |

### 5.2 Tool Safety, Diffing & Output Truncation
- **Output Truncation:** Caps oversized tool output (default `24,000` chars / `400` lines) using head+tail (60%/40%) for shell/grep and head+line-range hints for `read_file`. Spools full raw output to `.harness-lite/tmp/` in persistent mode, never writes temp files in `--in-memory` mode.
- **Diff Preview (`--diff-viewer auto|vimdiff|inline`):**
  - Always computes a lightweight inline unified diff before mutating files.
  - When `vim`/`nvim`/`vimdiff` is available on PATH in an interactive TTY, offers `[v] Open in vimdiff` (read-only side-by-side diff with guaranteed temp-file cleanup), falling back to inline diff with an explicit notice if `vimdiff` is unavailable or fails.
- **Local-LLM Tolerance:** Tool argument validation must cleanly coerce common local-LLM quirks (e.g., `"False"`/`"True"` strings for booleans, JSON-stringified arrays for `choices`, malformed tool JSON returning structured self-correction errors to the model).

### 5.3 MCP Client
- Discovers servers from `~/.harness-lite/mcp.json`, `<workspace>/.mcp.json`, and `--mcp-config <path>` with `${ENV_VAR}` expansion.
- Supports **`stdio`**, **Streamable HTTP**, and **SSE** transports.
- Exposes discovered tools under `mcp__<server>__<tool>` passing through the same hooks, Policy Gate, truncation, and cancellation pipeline.
- Fault-isolated per server (one broken server shows `error` in `/mcp` without breaking the harness).

---

## 6. Subagents & End-to-End Observability

- **Modes:** Both `sync` (parent waits) and parallel `async` (background) execution, with configurable concurrency cap (`max_concurrent`) and nesting depth cap (`max_depth`).
- **Strict Lifecycle State Machine:** `QUEUED → STARTING → RUNNING ↔ WAITING_TOOL → CANCELLING → COMPLETED | FAILED | CANCELLED | TIMED_OUT`, persisted in SQLite (`agents` + `lifecycle_events`).
- **Custom Subagent Profiles:** Built-in (`explorer`, `coder`, `reviewer`) + user (`~/.harness-lite/agents/*.md`) + project (`.harness-lite/agents/*.md`) Markdown+YAML profiles with model overrides, system prompts, and enforced `allowed_tools` / `denied_tools`.
- **Observability First (Non-Negotiable):**
  - Every spawned subagent's full transcript (messages, tool calls, results) MUST be persisted (`logs/<session_id>/agents/<agent_id>.jsonl`, or in RAM for `--in-memory`) for post-hoc inspection.
  - Live metrics (`turns`, `tool_calls`, `active_tool`, `duration`, `cost`) update in real time — never stuck at `0` until completion.
  - On subagent completion, render a **dimmed 2–3 line subtext preview** of its output plus an **expandable inspection affordance** (`/agents <id>` / clickable `file://` log link).
  - Async subagent completions MUST surface visibly in the REPL (without stealing the completion notice injected into the parent LLM's next turn).
  - `/agents <id|#>` (alias `/agent <id|#>`) opens a full detail view: metadata, prompt, lifecycle timeline, output/error, tool call transcript, and log file path.
  - `list_agents` returns a human-readable summary, live agent list, and `available_profiles`.

---

## 7. Permissions, Sandboxing & Hooks

### 7.1 Policy Gate
Evaluation order (strict):
1. **Symlink-safe workspace path boundary check** — blocks `..` traversal and symlink escapes outside `workspace_root` (+ `extra_allowed_dirs`).
2. **Explicit `deny` rules** — ALWAYS win, even in `full-auto` mode.
3. **Explicit `allow` rules** + **session-scoped grants** (`Allow in session`).
4. **Read-only tools, `ask_user` and agent tools** — `spawn_agent`, `wait_agent`, `list_agents` and `cancel_agent` are allowed in every mode.
5. **Permission mode fallback:**
   - `strict`: prompts on every remaining tool, including reads.
   - `ask`: prompts on file writes/edits, shell, and mutating MCP tools.
   - `auto-edit` (default): auto-allows file writes/edits; prompts on shell, MCP tools, worktree merges, and edits inside `.git`, `.harness-lite` or `.mcp.json`.
   - `full-auto`: auto-allows everything not blocked by boundary or `deny` rules.

### 7.2 Interactive Approval Menu
Clear vertical menu showing the **exact rule scope** granted by session approval:
```text
[a] Approve once
[s] Allow in session (shell(pytest*))
[d] Deny (default on Enter)
[v] Open in vimdiff   (when vim/nvim/vimdiff is available)
```

### 7.3 Pluggable Sandbox Backends (`--sandbox none|docker|microvm`)
- **`none` (default):** Host execution with process-group termination + upfront host-execution warning.
- **`docker`:** Cross-platform hardened session container (`--network none`, `--cap-drop ALL`, `--security-opt no-new-privileges`, CPU/memory/PID limits, `/workspace` bind mount).
- **`microvm` (`--microvm-provider firecracker|e2b|custom`):** Firecracker (Linux/WSL2 `/dev/kvm`), E2B cloud microVMs, or user-configured JSON-stdio custom runner.
- **OS-specific remediation:** Startup/health-check failures MUST emit platform-aware (`win32` / `darwin` / `linux`) fix instructions and warn explicitly if suggesting `--sandbox none`.

### 7.4 Lifecycle Hooks
- Events: `PreToolUse` (can allow/deny/annotate), `PostToolUse`, `SubagentStart` (can block spawn), `SubagentStop`, `OnCompaction`.
- Supports both config-driven shell hooks (JSON on stdin, exit code `2` = explicit deny, cross-platform shell execution) and programmatic Python async callbacks.

---

## 8. Sessions, Persistence & Compaction

### 8.1 Dual Storage Modes
- **Persistent (default):** SQLite (`~/.harness-lite/sessions/index.db`, WAL, FK-safe deletion) + append-only JSONL (`logs/<session_id>/root.jsonl` and `agents/<agent_id>.jsonl`). Resume with `--resume <id|latest>` at startup or `/sessions resume <id|latest>` while idle. The TUI excludes the current session from `latest`. Use `/sessions delete <id>` or `--delete-session <id>` for deletion.
- **Ephemeral (`--in-memory`):** Full session, subagent, `/cost`, and `/agents <id>` functionality in RAM with **zero disk writes**.

### 8.2 Manual Compaction Only (Auto-Compaction Deferred)
- **Compaction is currently manual via `/compact` only.** Automatic threshold-based compaction is explicitly deferred as a **Future Enhancement** (the `--compact-threshold` flag is reserved).
- When a provider hits `context_length_exceeded`, fail clearly and tell the user to run `/compact`.
- **Non-destructive:** Never deletes JSONL history; appends a `CompactionRecord` boundary and preserves the most recent `keep_recent_turns` (default `6`) verbatim.
- **Degraded-summary honesty:** If the summarization LLM fails or returns empty text, fall back to deterministic excerpts, set `degraded=True`, `summary_source="deterministic_excerpt"`, and `failure_reason`, and display a **prominent yellow warning** (never pretend it succeeded normally). `Ctrl+C` during `/compact` must cancel cleanly without swallowing the interrupt.

---

## 9. Interactive Slash Commands & Headless CLI Contract

### 9.1 Slash Commands
| Command | Behavior |
|---|---|
| `/help` | Show all slash commands and descriptions |
| `/model [model\|#\|provider:model\|refresh]` | List discovered models, pick interactively, switch model/provider, or re-query endpoints |
| `/agents [active\|<id>\|<#>]` (alias `/agent`) | Show agent lifecycle tree, active-only tree, or full detail inspector (timeline, prompt, transcript, clickable log path) |
| `/cancel [<agent_id>\|all]` | Stop the current task and all its subagents (default), or one subagent (with spinner + timer) |
| `/cost` | Show token & cost breakdown per agent and total (honest `priced` / `free` / `unknown` formatting) |
| `/compact` | Manually compact older turns with alert banner and honest degraded-fallback warning |
| `/mode [ask\|auto-edit\|full-auto]` | View or switch permission mode mid-session |
| `/sandbox` | Check active sandbox backend and health status |
| `/timeout [seconds\|none\|infinite]` | View or update run timeout budget |
| `/mcp` | List MCP servers, statuses, errors, and discovered tools |
| `/sessions` or `/sessions list [page]` | Open a popup of named workspace sessions and resume one |
| `/sessions resume <id>` or `/sessions resume latest` | Continue another saved workspace session without restarting the TUI |
| `/sessions delete <id>` | Delete an inactive session |
| `/exit` (alias `/quit`) | Cleanly cancel background work, teardown MCP/sandbox, flush stores, and exit |

### 9.2 Headless Single-Shot Mode (`-p` / Piped `stdin`)
- **Output formats (`--output-format`):**
  - **`text` (default):** Final assistant text streams to `stdout`; operational progress/warnings go to `stderr`.
  - **`json`:** Buffers everything and emits **exactly ONE** uniform `schema_version: 1` `summary` JSON document to `stdout` on completion, timeout, cancellation, OR startup/runtime failure (so `| jq '.final_output'` always works).
  - **`ndjson`:** Streams each `RuntimeEvent` as one JSON line to `stdout`, followed by the terminal `summary` JSON line (never emitting teardown events after `summary`).
- **`-q` / `--quiet`:** Suppresses non-error progress and warnings on `stderr` while preserving fatal `[ERROR]` and fatal `[TIMEOUT]` diagnostics.
- **Upfront warnings (when not `--quiet`):** Immediately warns on `stderr` when running in headless `ask` or `auto-edit` mode (explaining which mutating tools will be auto-denied) and when `--sandbox none` runs on host.
- **Exit codes:** `0` completed · `1` error · `2` invalid CLI usage · `124` timeout · `130` cancelled (`SIGINT`).

---

## 10. Internal Revamp Mandate (Architectural Guardrails for v2 Internals)

When revamping the internals to deliver **100% of the product spec above** without the recurring bug cascade we hit in v1:

### Keep (Proven Solid)
- Pure, deterministic `PolicyGate` + symlink-safe `resolve_safe_path`
- Typed Pydantic `RuntimeEvent` / `Message` / `ContentBlock` schemas
- Hybrid SQLite (`WAL`, add `ON DELETE CASCADE`) + append-only JSONL persistence & replay
- Conservative two-stage manual compactor with degraded-summary metadata
- Normalized multi-provider streaming adapters (`Anthropic`, `OpenAI` / `OpenAI-compat`) & `priced`/`free`/`unknown` honesty

### Revamp Structurally (Root Causes of ~75% of v1 Bugs)
1. **Replace `Rich` + `prompt_toolkit` stdout-fighting with a Single-Owner UI Architecture:**
   - Adopt a true single-owner reactive TUI (e.g., **Textual** — native `asyncio`, built on Rich, dedicated regions for transcript, fixed toolbar, input box, fuzzy completion, and modal dialogs/dropdowns, zero `patch_stdout` or ConPTY cursor corruption).
   - Decouple the **Agent Engine** from the **UI Client** via a strict async event-stream + request/response protocol (no inline `console.print()`, no UI regex-scraping tool JSON — tools emit typed display summaries, and `EventBus` delivers via per-subscriber queues so persistence/UI never block model streaming).
2. **Eliminate the 4-Lock HITL Maze with One Central UI Actor Queue:**
   - Replace `ApprovalCoordinator._lock` + `UserInputCoordinator._lock` + `_hitl_lock` + `TerminalInputCoordinator._lock` with a **single `asyncio.Queue[UiRequest]`** (each carrying an `asyncio.Future`) owned exclusively by the UI actor.
   - Serialization, non-interleaving output, and clean subagent attribution become **structural guarantees** with zero lock ordering or deadlock hazards.
3. **Replace Hand-Rolled `CancellationToken` with Structured Concurrency:**
   - Use **`anyio.CancelScope` / `asyncio.TaskGroup`** with native `asyncio.CancelledError` (`BaseException`) instead of custom `CancelledRunError(Exception)` + manual `await_cancellable` / `acquire_lock_cancellable` wrappers. Every `await` (HTTP, locks, semaphores, events, subprocesses) becomes automatically, leak-free cancellable.
4. **Enforce Tool Input Schemas Once at the Dispatch Boundary:**
   - Validate and coerce every tool's arguments through a typed Pydantic model at a single middleware layer rather than ad-hoc coercion inside individual tool implementations.
5. **Keep Provider/Model Config Crisp & Isolated:**
   - Maintain strict per-endpoint credential/base-URL scoping and keep model discovery modular behind an explicit provider/endpoint registry rather than tangling it inside session bootstrapping.

---

## 11. Reference Artifacts in This Repository

The v1 architecture, bug catalog and test suite are not part of this repository. The v2 equivalents are:

- **[architecture/INDEX.md](./architecture/INDEX.md)** — v2 architecture and its differences from this document
- **[FLOW.md](./FLOW.md)** — End-to-end walkthroughs
- **[quickstart.md](./quickstart.md)** — Setup and usage guide
- **[BUILD-PLAN.md](./BUILD-PLAN.md)** — Every feature in build order, with its tests
- **`tests/`** — Behavioral contract tests
