# `harness-lite` Quickstart Guide

`harness-lite` is an event-driven, checkpoint-resumable terminal coding agent harness built for Python 3.11+.

---

## 1. Overview

`harness-lite` separates its core async execution engine (`HarnessEngine`) from its UI surfaces so both interactive development and CI/CD automation share the exact same reliability guarantees:

- **Interactive Textual TUI (`harness-lite`)** — Single-owner terminal interface with streaming output, animated spinners/timers, fuzzy `@file` and `/command` autocomplete, and serialized 1-at-a-time HITL (Human-in-the-Loop) approval modals.
- **Headless Single-Shot CLI (`harness-lite -p ...`)** — Scriptable, CI-friendly execution supporting `text`, `json`, and `ndjson` output contracts, piped `stdin`, deterministic exit codes, and zero-disk `--in-memory` runs.
- **Event-Driven, Checkpoint-Resumable Runtime** — Agents run as explicit state machines (`CREATED`, `READY`, `RUNNING`, `WAITING_FOR_APPROVAL`, `WAITING_FOR_INPUT`, `PAUSED`, `BLOCKED`, `COMPLETED`, `FAILED`, `CANCELLED`). Landmark transitions are appended to a checksummed Page-Table binary WAL and projected idempotently into SQLite (`WAL` mode + `FTS5`), enabling deterministic crash recovery and session resumption across restarts.
- **Safety & Isolation by Default** — Shell commands ask for approval by default, with single-use cryptographic approval binding, symlink-safe workspace path boundaries, pluggable shell sandboxes (`none`, `docker`, `microvm`), 4-tier incremental landmark-preserving context compaction, 3-tier memory (`short` / `medium` / `long`), and Git worktree isolation for code-modifying subagents.

For deep design specifications, see [architecture/INDEX.md](architecture/INDEX.md).

---

## 2. Prerequisites & Installation

### Prerequisites

- **Python 3.11+** (`requires-python = ">=3.11"`)
- **Git** (optional; required for subagent Git worktree isolation)
- **Optional runtime extras:**
  - **Docker** (Docker Desktop / Colima / Docker daemon) for `--sandbox docker`
  - **Redis 5+** for `--queue-backend redis`
  - **`vimdiff`** on `PATH` for side-by-side read-only diff inspection (`[v]`) in approval modals

### Install from Source (Editable)

Create and activate a virtual environment, then install `harness-lite`:

**Windows (PowerShell):**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
```

**macOS / Linux (bash/zsh):**

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

To include the optional Redis Streams durable queue adapter (`redis>=5.0`):

```bash
pip install -e ".[dev,redis]"
```

*(If you use `uv`, run `uv pip install -e ".[dev]"` or `uv pip install -e ".[dev,redis]"`.)*

### Verify Installation & Run Tests

```bash
harness-lite --help
pytest
```

The test suite (`pytest` with `asyncio_mode = "auto"`) covers unit tests (`tests/unit/`) and end-to-end HITL/TUI/headless integration tests (`tests/integration/`).

---

## 3. Provider & Model Setup

`harness-lite` discovers available models at startup and **fails fast** if no valid provider credentials or model endpoints are configured. It never silently sends a cloud default model name to a local server.

### Anthropic

Export `ANTHROPIC_API_KEY`:

```powershell
# PowerShell
$env:ANTHROPIC_API_KEY = "sk-ant-..."
```

```bash
# bash/zsh
export ANTHROPIC_API_KEY="sk-ant-..."
```

When `ANTHROPIC_API_KEY` is set, the catalog automatically registers built-in Anthropic models:

- `anthropic:claude-sonnet-4-5` (200k context)
- `anthropic:claude-3-7-sonnet-latest` (200k context)
- `anthropic:claude-3-5-haiku-latest` (200k context)

You can also target any Anthropic model ID explicitly:

```bash
harness-lite --provider anthropic --model claude-sonnet-4-5
# or using provider:model syntax:
harness-lite --model anthropic:claude-sonnet-4-5
```

### OpenAI

Export `OPENAI_API_KEY`:

```powershell
# PowerShell
$env:OPENAI_API_KEY = "sk-..."
```

```bash
# bash/zsh
export OPENAI_API_KEY="sk-..."
```

Built-in OpenAI models registered automatically when `OPENAI_API_KEY` is set:

- `openai:gpt-4o` (128k context)
- `openai:gpt-4o-mini` (128k context)
- `openai:o3-mini` (200k context)

```bash
harness-lite --provider openai --model gpt-4o
```

### Local / Ollama / OpenAI-Compatible Endpoints

#### Quick Ad-Hoc Launch (`--provider` & `--base-url`)

Target a local or custom server directly from the CLI (or via `HARNESS_PROVIDER`, `HARNESS_BASE_URL`, `HARNESS_MODEL`, and optional `HARNESS_API_KEY`):

```bash
# Local Ollama (auto-discovers models via /v1/models or /api/tags)
harness-lite --provider openai-compat --base-url http://localhost:11434/v1

# Explicit model on a local vLLM / LM Studio / Ollama server
harness-lite --provider openai-compat --base-url http://localhost:11434/v1 --model qwen2.5-coder:14b
```

#### Persistent Multi-Endpoint Catalog (`models.json`)

For multiple endpoints (Ollama, vLLM, LM Studio, OpenRouter, private gateways), define `models.json`. Files are loaded and merged by endpoint `name` in this order (later files override earlier entries with the same `name`):

1. `~/.harness-lite/models.json` (or `$HARNESS_HOME/models.json`)
2. `<workspace>/.harness-lite/models.json`
3. Any extra file supplied via `--models-config <path>`

**Exact `models.json` schema (with `${ENV_VAR}` expansion):**

```json
{
  "endpoints": [
    {
      "name": "local-ollama",
      "provider": "ollama",
      "base_url": "http://localhost:11434",
      "enabled": true
    },
    {
      "name": "local-vllm",
      "provider": "openai-compat",
      "base_url": "http://127.0.0.1:8000/v1",
      "enabled": true,
      "models": ["Qwen/Qwen2.5-Coder-32B-Instruct"]
    },
    {
      "name": "openrouter",
      "provider": "openai-compat",
      "base_url": "https://openrouter.ai/api/v1",
      "api_key_env": "OPENROUTER_API_KEY",
      "headers": {
        "HTTP-Referer": "${APP_URL}",
        "X-Title": "harness-lite"
      },
      "enabled": true,
      "models": ["anthropic/claude-sonnet-4"]
    }
  ]
}
```

**Endpoint fields:**

| Field | Required | Default | Description |
|---|---|---|---|
| `name` | Yes | — | Unique endpoint identifier (used for merging across `models.json` files) |
| `provider` | No | `"openai-compat"` | `"anthropic"` \| `"openai"` \| `"openai-compat"` \| `"ollama"` |
| `base_url` | Yes | — | Endpoint base URL; supports `${ENV_VAR}` expansion |
| `api_key_env` | No | `null` | Name of the environment variable holding the API key |
| `headers` | No | `{}` | Extra HTTP headers; values support `${ENV_VAR}` expansion |
| `enabled` | No | `true` | Set `false` to disable without deleting the entry |
| `models` | No | `[]` | Optional static seed model IDs (in addition to live discovery) |

**Discovery, Credential Isolation & Cost Honesty:**

- **Auto-discovery:** `"ollama"` endpoints (or URLs ending in `:11434`) query `/api/tags` and `/api/show` to extract each model's reported context length, then chat via `/v1/chat/completions`. Other endpoints query `/v1/models` (or `/models` if `base_url` ends with `/v1`).
- **Strict credential isolation:** When `api_key_env` is set, *only* that environment variable is read. `OPENAI_API_KEY` and `ANTHROPIC_API_KEY` are **never** forwarded to third-party or custom `openai-compat` endpoints. Loopback URLs (`localhost`, `127.0.0.1`, `::1`, `host.docker.internal`) require no key (using `HARNESS_API_KEY` if set, otherwise `"local-no-key-required"`). Non-loopback custom endpoints without `api_key_env` use only `HARNESS_API_KEY`.
- **Honest context & pricing:** Loopback endpoints report cost as `free`; known cloud models or overrides report `$X.XXXXX`; unpriced remote endpoints report `unknown` (never fake `$0.00000`). If an endpoint does not report a context window, it falls back to `128,000` (`fallback`) — override per model in `config.toml` under `[model_overrides."<model_id>"]`.

---

## 4. Configuration

### 5-Layer `config.toml` Precedence

Settings are deep-merged strictly in this order (highest wins):

1. **Built-in defaults**
2. **User config:** `~/.harness-lite/config.toml` (or `$HARNESS_HOME/config.toml`)
3. **Project config:** `<workspace>/.harness-lite/config.toml`
4. **Environment variables**
5. **CLI flags**

#### Environment Variables

| Variable | Equivalent Config / Flag | Notes |
|---|---|---|
| `HARNESS_HOME` | — | Overrides `~/.harness-lite` state & config directory |
| `HARNESS_PROVIDER` | `provider` / `--provider` | `anthropic`, `openai`, `openai-compat`, `ollama` |
| `HARNESS_MODEL` | `model` / `--model` | Model ID or `provider:model` |
| `HARNESS_BASE_URL` | `base_url` / `--base-url` | Ad-hoc endpoint URL |
| `HARNESS_TIMEOUT` | `timeout_s` / `--timeout` | Float seconds, or `none`/`infinite`/`inf`/`0` for unlimited |
| `HARNESS_SANDBOX` | `sandbox` / `--sandbox` | `none`, `docker`, `microvm` |
| `HARNESS_PERMISSION_MODE` | `permissions.mode` / `--permission-mode` | `strict`, `ask`, `auto-edit`, `full-auto` |
| `HARNESS_DIFF_VIEWER` | `diff_viewer` / `--diff-viewer` | `auto`, `vimdiff`, `inline` |
| `HARNESS_QUEUE_BACKEND` | `queue.backend` / `--queue-backend` | `sqlite`, `redis`, `memory`, `custom:mod:Class` |
| `HARNESS_REDIS_URL` | `queue.redis_url` / `--redis-url` | Default `redis://localhost:6379/0` |
| `ANTHROPIC_API_KEY` | — | Official Anthropic API key |
| `OPENAI_API_KEY` | — | Official OpenAI API key |
| `HARNESS_API_KEY` | — | Fallback key for ad-hoc `--base-url` / `openai-compat` endpoints |
| `E2B_API_KEY` | — | Required when `--sandbox microvm --microvm-provider e2b` |

#### Example `config.toml`

```toml
# ~/.harness-lite/config.toml or <workspace>/.harness-lite/config.toml
provider = "anthropic"
model = "claude-sonnet-4-5"
sandbox = "none"              # none | docker | microvm
microvm_provider = "firecracker"  # firecracker | e2b | custom
# microvm_custom_command = "/usr/local/bin/my-microvm-runner"
diff_viewer = "auto"          # auto | vimdiff | inline
# timeout_s = 300.0           # omit for unlimited (default)
tool_output_max_chars = 24000
tool_output_max_lines = 400
strict_durability = false

[permissions]
mode = "auto-edit"            # strict | ask | auto-edit | full-auto
allow_rules = ["read_file", "glob", "grep", "shell(pytest*)"]
deny_rules = ["shell(rm -rf*)", "edit_file(.env*)"]
denied_tools = []
extra_allowed_dirs = []

[compaction]
enabled = true
prepare_threshold_remaining_pct = 40.0
compact_threshold_remaining_pct = 25.0
aggressive_threshold_remaining_pct = 15.0
keep_recent_turns = 6
aggressive_keep_recent_turns = 2

[subagents]
max_concurrent = 4
max_depth = 3
use_git_worktrees = true

[queue]
backend = "sqlite"            # sqlite | redis | memory | custom:module.path:ClassName
redis_url = "redis://localhost:6379/0"
lease_ms = 30000
max_attempts = 5

[model_overrides."qwen2.5-coder:14b"]
context_window = 32768
input_price_per_1m = 0.0
output_price_per_1m = 0.0

# Optional lifecycle hooks (PreToolUse, PostToolUse, SubagentStart, SubagentStop, OnCompaction)
# [[hooks]]
# event = "PreToolUse"
# tool_pattern = "shell"
# command = "python scripts/check_tool.py"
# timeout_s = 15.0
```

### `AGENTS.md` Hierarchy

Project and personal instructions are automatically discovered and merged without duplicating scopes:

1. **User-global:** `~/.harness-lite/AGENTS.md` (or `$HARNESS_HOME/AGENTS.md`) — loaded at startup.
2. **Workspace root:** `<workspace>/AGENTS.md` — loaded at startup.
3. **Scoped subdirectories:** `<workspace>/<subdir>/.../AGENTS.md` — lazily loaded when the agent accesses a file under that subdirectory.

### Permission Modes & Policy Rules

Every tool call passes through `PermissionManager` in strict evaluation order:

1. Symlink-safe workspace/worktree path boundary check
2. Agent profile `allowed_tools` / `denied_tools`
3. Explicit `deny_rules` (**always wins**, even in `full-auto`; inspects chained shell sub-commands)
4. `PreToolUse` lifecycle hooks (exit code `2` denies)
5. Explicit `allow_rules` (for `shell(...)` allow rules, shell chaining/redirection metacharacters such as `&&`, `||`, `;`, `|`, `` ` ``, `$(`, `>`, `<` are rejected unless explicitly part of the pattern)
6. Agent tools (`spawn_agent`, `wait_agent`, `list_agents`, `cancel_agent`) are allowed in every mode. Block spawning with `deny_rules = ["spawn_agent"]`. Each subagent's own tool calls are still checked.
7. Mode fallback:

| Mode | Behavior |
|---|---|
| `strict` | Asks approval for every tool except `ask_user` and the agent tools. |
| `ask` | Auto-allows read-only tools (`read_file`, `glob`, `grep`, `list_agents`) and `ask_user`; asks on edits, shell, and MCP tools. |
| `auto-edit` *(default)* | Auto-allows read-only tools, `write_file`, `edit_file`, and `ask_user`; asks on shell, MCP tools, worktree merges, and edits inside `.git`, `.harness-lite` or `.mcp.json`. |
| `full-auto` | Auto-allows everything not blocked by path boundaries, profile restrictions, `deny_rules`, or `PreToolUse` hooks. |

Every interactive user approval produces a single-use cryptographic receipt bound strictly to that exact `(session_id, agent_id, checkpoint_id, request_id, tool_name, args_sha256, working_directory)` invocation and is atomically consumed on execution.

### Sandbox Modes

Configure via `--sandbox`, `HARNESS_SANDBOX`, or `sandbox` in `config.toml`:

| Mode | Isolation & Requirements |
|---|---|
| `none` *(default)* | Runs shell commands directly on the host machine (emits a startup warning; cleans up full process trees on timeout/cancel). |
| `docker` | Hardened ephemeral containers (`--rm --network none --cap-drop ALL --security-opt no-new-privileges --pids-limit 256 --memory 2g --cpus 2`, bind-mounted at `/workspace`, default image `python:3.11-slim`). Requires a running Docker daemon. |
| `microvm` | Pluggable microVM backend chosen via `--microvm-provider`: `firecracker` (Linux/WSL2 with `/dev/kvm`), `e2b` (requires `E2B_API_KEY`), or `custom` (JSON-stdio runner via `microvm_custom_command` in `config.toml`). |

### Durable Queue Adapters

Configure via `--queue-backend`, `HARNESS_QUEUE_BACKEND`, or `[queue].backend`:

| Backend | Use Case |
|---|---|
| `sqlite` *(default)* | Zero-dependency durable queue persisted in `~/.harness-lite/sessions/index.db`. |
| `redis` | Redis Streams adapter for multi-process durability (`--redis-url` / `HARNESS_REDIS_URL`; requires `pip install -e ".[redis]"`). |
| `memory` | In-memory queue for ephemeral runs and tests (auto-selected when `--in-memory` is enabled unless explicitly overridden). |
| `custom:pkg.mod:Class` | Loads any custom class satisfying the `DurableQueueAdapter` protocol. |

### MCP Servers (Optional)

MCP servers (stdio, Streamable HTTP, or SSE) are discovered from `~/.harness-lite/mcp.json`, `<workspace>/.mcp.json`, and `--mcp-config <path>`, and exposed as `mcp__<server>__<tool>` tools. Inspect server health and registered tools with `/mcp`.

---

## 5. Launching the Interactive Textual TUI

Start the interactive TUI in your current project directory (or point to another directory with `--workspace`):

```bash
harness-lite
harness-lite --workspace /path/to/repo --permission-mode ask --sandbox docker
```

The composer displays your current workspace folder name in the prompt:

```text
harness(harness-lite)>
```

### Keybindings

| Keybinding | Action |
|---|---|
| `Enter` | Submit prompt or slash command (or accept highlighted autocomplete option) |
| `Ctrl+J` | Insert a newline into the prompt composer |
| `Ctrl+R` | Cycle backward through prompt history (saved in `~/.harness-lite/history` unless `--in-memory`) |
| `Ctrl+C` | **While a turn is running:** opens `Cancel task? (y/n):` modal (`y` cancels, `n`/`Enter`/`Esc` continues; auto-dismisses if task finishes naturally).<br>**While idle:** clears non-empty input, or press twice within 2s on empty input to quit cleanly. |
| `Ctrl+D` | Gracefully shut down and exit immediately |

A prompt you send while a task is running is queued, and sent once the main agent and all its subagents have stopped. The activity area shows how many prompts are queued. Cancelling the current task sends the next one. The queue is not saved when you exit.

### Fuzzy Autocomplete (`@file` and `/command`)

- **`@file` completion:** Type `@` followed by any case-insensitive subsequence (e.g., `@app`, `@cfg/set`, `@modals`) to fuzzy-match workspace files. Normalizes `/` and Windows `\`, and automatically skips `.gitignore` patterns and default ignored directories (`.git`, `.venv`, `venv`, `node_modules`, `__pycache__`, `.pytest_cache`, `.mypy_cache`, `.harness-lite`).
- **`/command` completion:** Type `/` to fuzzy-match slash commands, then press space to dynamically complete arguments (models for `/model`, modes for `/mode`, agent IDs for `/agents` and `/cancel`, timeouts for `/timeout`, session IDs for `/sessions resume` and `/sessions delete`, and worktree subcommands/IDs for `/worktrees`).

### Serialized HITL Approval Modals

All prompts from root and subagents funnel through a single UI actor queue so only one modal ever opens at a time. While a modal is open, background telemetry is buffered cleanly and the run timeout clock is paused.

In the **Tool Approval Modal** (which shows agent attribution, tool name, working directory, single-use `request_id`, arguments, and an inline unified diff for file edits):

| Key | Action |
|---|---|
| `[a]` | **Approve once** — strictly bound to this single tool invocation |
| `[d]` *(or `Enter` / `Esc`)* | **Deny** — default focused safe action |
| `[v]` | **Open in `vimdiff`** — read-only side-by-side diff (shown for file edits when `diff_viewer != "inline"` and `vimdiff` is on `PATH`; suspends and restores the TUI cleanly) |

*(Other modals include `UserInputModal` for `ask_user` prompts with numbered choices or freeform input, `TimeoutExtendModal` to extend a finite run budget or stop cleanly, and `AgentInspectorModal` closed with `Esc`/`q`.)*

### Slash Commands Reference

| Command | Description |
|---|---|
| `/help` | Show all slash commands and keybindings |
| `/model [refresh \| <index\|id\|ref>]` | List discovered models (with context provenance & pricing), refresh endpoints, or switch active model |
| `/agents [active \| <id\|#>]` | Show agent state tree, filter active/suspended agents, or open the Agent Inspector modal |
| `/agent` | Alias for `/agents` |
| `/worktrees [list \| diff <id> \| merge <id> \| discard <id>]` | Inspect, diff, merge, or discard subagent Git worktrees |
| `/cancel [all \| <agent_id>]` | Stop the current task and all its subagents (default), or one subagent and its tree |
| `/cost` | Show per-agent and total token counts and honest cost summary |
| `/compact` | Manually compact older turns while preserving the 9-dimension landmark ledger |
| `/mode [strict\|ask\|auto-edit\|full-auto]` | View or switch the active permission mode |
| `/sandbox` | Check active sandbox backend health and remediation guidance |
| `/timeout [seconds\|none]` | View or update the run timeout budget (`none`/`infinite`/`inf` for unlimited) |
| `/mcp` | List configured MCP servers, transports, statuses, errors, and discovered tools |
| `/sessions` or `/sessions list [page]` | Open the sessions popup, ten per page |
| `/sessions resume <session_id>` or `/sessions resume latest` | Continue another saved session in this workspace |
| `/sessions delete <session_id>` | Delete an inactive session |
| `/memory [search <query>]` | Show `short`/`medium`/`long` memory counts or search memory across tiers |
| `/exit` | Gracefully shut down and exit |
| `/quit` | Alias for `/exit` |

---

## 6. Headless Single-Shot CLI

Run a single prompt non-interactively using `-p` / `--prompt` or by piping text via `stdin`:

```bash
# Direct prompt (text output to stdout)
harness-lite -p "Explain how AgentStateMachine validates transitions"

# Piped stdin (when -p is omitted and stdin is not a TTY)
echo "List all Pydantic models in src/harness_lite/domain/models.py" | harness-lite

# Machine-readable JSON summary (quiet mode suppresses non-error stderr warnings)
harness-lite -p "Run pytest and summarize failures" \
  --permission-mode full-auto \
  --sandbox docker \
  --output-format json \
  -q

# Streaming NDJSON events ending with a single terminal summary record
harness-lite -p "Audit permissions/manager.py" --output-format ndjson

# Ephemeral CI run (zero disk writes: RAM SQLite + RAM WAL + memory queue)
harness-lite --in-memory -p "Summarize pyproject.toml" --output-format json

# Resume a previous session in headless mode with a 120s timeout
harness-lite --resume latest -p "Continue fixing the failing tests" --timeout 120
```

### Output Formats (`--output-format`)

| Format | `stdout` Contract |
|---|---|
| `text` *(default)* | Streams assistant response text directly to `stdout`. |
| `json` | Emits one final JSON summary object (`schema_version`, `type: "summary"`, `status`, `exit_code`, `session_id`, `final_output`, `error`, `cost`). |
| `ndjson` | Emits newline-delimited JSON event records (`type: "event"`, `event_type`, `agent_id`, `payload`), guaranteed to terminate with exactly one `type: "summary"` record and zero trailing teardown events. |

Use `-q` / `--quiet` to suppress `[WARN]` diagnostics on `stderr`; fatal `[ERROR]` lines are always printed.

> **Headless Approval Note:** In headless mode, any tool call requiring approval is automatically **denied** (and `ask_user` returns an error). When running automated tasks that need tools, configure explicit `allow_rules` in `.harness-lite/config.toml` or pass `--permission-mode full-auto` (recommended alongside `--sandbox docker` or `--sandbox microvm`).

### Exit Codes

| Code | Meaning |
|---|---|
| `0` | Success (`OK`) |
| `1` | Configuration error, provider/runtime error, or agent failure (`ERROR`) |
| `2` | Invalid CLI arguments / usage error (`USAGE`) |
| `124` | Run exceeded `--timeout` / `HARNESS_TIMEOUT` budget (`TIMEOUT`) |
| `130` | Interrupted via `SIGINT` / cancelled (`CANCELLED`) |

---

## 7. Subagents, Worktrees & Session Management

### Subagents (`/agents`, `/cancel`)

`harness-lite` includes three built-in subagent profiles (and loads custom Markdown profiles with YAML frontmatter from `~/.harness-lite/agents/*.md` and `<workspace>/.harness-lite/agents/*.md`):

| Profile | Role & Tools | Git Worktree |
|---|---|---|
| `explorer` | Read-only research (`read_file`, `glob`, `grep`, `list_agents`) | No (shared read-only) |
| `coder` | Code implementation (`read_file`, `write_file`, `edit_file`, `glob`, `grep`, `shell`, `ask_user`) | Yes (isolated branch) |
| `reviewer` | Read-only review (`read_file`, `glob`, `grep`, `shell`; writes denied) | No (shared read-only) |

Subagents run with strictly attenuated permissions (inheriting all `deny_rules`, unable to escalate beyond parent or profile, and bounded by `[subagents].max_concurrent` and `max_depth`).

In the TUI:
- `/agents` — View the session's agent hierarchy and states.
- `/agents active` — View only active or suspended agents.
- `/agents <id|#>` — Open the `AgentInspectorModal` (by 1-based index, full ID, or ID suffix) for turns, tokens, working directory, and WAL lifecycle timeline.
- `/cancel` — Stop the current task, including the main agent and every subagent.
- `/cancel <agent_id>` — Stop one subagent and its descendants. The main agent carries on.

### Git Worktree Isolation (`/worktrees`)

When `[subagents].use_git_worktrees = true` (default) inside a Git repository with at least one commit:

1. Each code-modifying subagent is provisioned an isolated worktree at `.harness-lite/worktrees/<session_id>/<agent_id>` on branch `harness/<sess_short>/<agent_short>` (auto-added to `.git/info/exclude`).
2. When the subagent completes, its changes are committed to that branch, diff stats and a read-only `git merge-tree` conflict check are recorded, and the worktree moves to `READY_FOR_REVIEW` or `CONFLICT`.
3. **Worktrees are never auto-merged.** Review and apply an explicit decision in the TUI:

```text
/worktrees                  # List worktrees, branches, statuses, and diff stats
/worktrees diff <wt_id>     # Inspect unified diff against base commit
/worktrees merge <wt_id>    # Merge worktree changes into the main workspace
/worktrees discard <wt_id>  # Discard the worktree and delete its branch
```

### Session Management (`/sessions`, `--resume`, `--delete-session`)

Persistent state lives under `~/.harness-lite/` (or `$HARNESS_HOME`):
- `sessions/index.db` — SQLite relational state, FTS5 memory, checkpoints, and SQLite durable queue
- `sessions/<session_id>/wal/` — Checksummed Page-Table binary WAL
- `sessions/<session_id>/artifacts/` — Large tool outputs referenced by foreign key
- `global_memory.db` — Long-term cross-workspace memory

Common session workflows:

```bash
# Resume the latest session for the current workspace (TUI or headless -p)
harness-lite --resume latest

# Resume a specific session ID (automatically replays WAL & re-emits pending HITL requests)
harness-lite --resume sess_0123456789abcdef

# Delete a stored session from the CLI and exit
harness-lite --delete-session sess_0123456789abcdef
```

Inside the TUI:
- `/sessions` opens a popup of this workspace's sessions, most recently active first. Each row shows the session's name (its first prompt), its progress and when it was last active. Use the arrow keys and Enter to resume one, `n` and `p` to change page, and Esc to close.
- `/sessions resume <session_id>` opens that conversation in place. Type `/sessions resume ` and press Tab to complete an ID.
- `/sessions resume latest` opens the most recently active **other** session, choosing one with work in it over one that was never used. At startup, `--resume latest` has no current session to exclude.
- `/sessions delete <session_id>` deletes an inactive session. You cannot delete the current session.

Finish or cancel active work and resolve pending dialogs before switching. The selected session keeps its ID, root agent, and saved context. The transcript shows the user messages and final answers retained in the latest checkpoint, so compacted history may be shorter than the original conversation. Unanswered questions and approvals reappear automatically.

Work that was running when you exited, or when the process was killed, continues from its last checkpoint. A command that was interrupted is not run again automatically. The agent is told that it may have partly completed, and asks for approval if it wants to rerun it.

Resume requires persistent storage. A missing ID, an ID from another workspace, or no match for `latest` reports an error instead of creating a session. If the target is locked by another process, the TUI attempts to reopen your previous session.

---

## 8. Troubleshooting & Quick Verification

### Quick Verification Commands

```bash
# 1. Verify CLI entrypoint and flags
harness-lite --help

# 2. Run the full automated test suite
pytest

# 3. Run unit or integration tests individually
pytest tests/unit/
pytest tests/integration/

# 4. Ephemeral headless smoke test (zero disk writes, JSON contract)
harness-lite --in-memory -p "Reply with exactly: OK" --output-format json

# 5. Diagnose a stored session, optionally writing a redacted debug bundle
harness-lite --inspect-session latest
harness-lite --inspect-session latest --dump-debug-bundle bundle.json
```

Each saved session also keeps a log at `~/.harness-lite/sessions/<session_id>/debug.jsonl`. Pass `--debug` for more detail.

### Common Issues

| Symptom / Error | Cause & Fix |
|---|---|
| `No registered models and no valid provider credentials found` | Export `ANTHROPIC_API_KEY` or `OPENAI_API_KEY`, configure `~/.harness-lite/models.json` or `.harness-lite/models.json`, or pass `--provider openai-compat --base-url http://localhost:11434/v1`. |
| `No models discovered for --provider openai-compat` | Ensure your local server (Ollama/vLLM/LM Studio) is running, pass `--model <id> --base-url <url>`, or seed `"models": [...]` in `models.json`. In the TUI, run `/model refresh` after starting the server. |
| Tool calls auto-denied in headless `-p` mode | The default mode, `auto-edit`, still asks before shell and MCP calls. Add explicit `allow_rules` in `.harness-lite/config.toml` or pass `--permission-mode full-auto` (ideally with `--sandbox docker`). |
| Docker or MicroVM sandbox reports unhealthy | Run `/sandbox` in the TUI for OS-specific remediation: start Docker Desktop/Colima/Docker daemon; Firecracker requires Linux/WSL2 `/dev/kvm`; E2B requires `E2B_API_KEY`; custom microVM requires `microvm_custom_command` in `config.toml`. |
| Cost shows `unknown` or context shows `(fallback)` | Remote custom endpoints without reported metadata fall back to `128,000` tokens and `unknown` pricing. Set `[model_overrides."<model_id>"]` (`context_window`, `input_price_per_1m`, `output_price_per_1m`) in `config.toml`. |
| Subagent worktree creation fails | Workspace must be an initialized Git repository with an initial commit (`git init && git add . && git commit -m "init"`), or disable worktrees via `use_git_worktrees = false` under `[subagents]` in `config.toml`. |
| Redis queue backend fails to import or connect | Install the Redis extra (`pip install -e ".[redis]"`) and verify `--redis-url` / `HARNESS_REDIS_URL` points to a reachable Redis instance (default `redis://localhost:6379/0`). |
