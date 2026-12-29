# 05 — Tool Execution & Permissions Architecture

## 1. Design Principle: Intercept Every Tool Call

No tool—built-in or MCP—can ever run directly from `AgentRuntime`. Every invocation passes through a strict three-stage pipeline:

```text
LLM ToolCall
  → [1] ToolRegistry Pydantic Schema Validation & Local-LLM Coercion
  → [2] PermissionManager (Path Boundary → PreToolUse Hooks → Policy Rules → Single-Use Call Binding)
  → [3] ToolExecutor (Idempotency Check → Sandbox/MCP Dispatch → Truncation → tool_outputs FK → PostToolUse Hooks)
```

---

## 2. Exact Per-Call Binding (`ToolCallBinding`)

Every tool invocation is encapsulated into an immutable `ToolCallBinding` before policy evaluation or approval storage:

```python
class ToolCallBinding(BaseModel, frozen=True):
    request_id: str               # Deterministic idempotency key for this specific tool call
    session_id: str               # Active session ID
    agent_id: str                 # Exact requesting agent (root or subagent_id)
    checkpoint_id: str            # Checkpoint from which this tool call originated
    tool_call_id: str             # LLM-issued tool_use_id
    tool_name: str                # e.g., "shell", "edit_file", "mcp__github__create_issue"
    arguments: dict[str, Any]     # Validated canonical arguments
    args_sha256: str              # SHA-256 of canonical sorted JSON(arguments)
    working_directory: str        # Resolved canonical cwd (workspace root or subagent worktree)

    def binding_fingerprint(self) -> str:
        """Exact cryptographic fingerprint of this single command invocation."""
        raw = f"{self.session_id}|{self.agent_id}|{self.checkpoint_id}|{self.request_id}|{self.tool_name}|{self.args_sha256}|{self.working_directory}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()
```

### Single-Use Approval Invariant
- When `PermissionManager` returns `ASK`, `HITLOrchestrator` creates a `pending_requests` record storing `binding_fingerprint`, `request_id`, `tool_name`, `args_sha256`, `working_directory`, and `checkpoint_id`.
- When the user approves, `TOOL_APPROVED` carries a single-use approval receipt bound to `binding_fingerprint`.
- Immediately before `ToolExecutor` runs the tool, `PermissionManager.verify_single_use_approval(binding, approval_receipt)` verifies:
  1. `pending_requests.status == 'APPROVED'` and has not yet been consumed (`consumed_at IS NULL`).
  2. `approval_receipt.binding_fingerprint == binding.binding_fingerprint()` (proving `agent_id`, `session_id`, `checkpoint_id`, `request_id`, `tool_name`, `arguments`, and `working_directory` are 100% identical).
  3. Atomically marks the approval receipt **consumed** inside the same SQLite transaction that sets `tool_executions.status = 'EXECUTING'`.
- **Result:** An approval granted for `shell("pytest tests/unit")` at checkpoint `chk_12` can **never** authorize another call—even the exact same command at checkpoint `chk_14` or from a different subagent.

---

## 3. `PermissionManager` Evaluation Order

Configuration is layered (`defaults < ~/.harness-lite/config.toml < <workspace>/.harness-lite/config.toml < env < CLI`).

### Default Safe Posture
- **Sane Default:** Ask approval for **all** commands and mutating tool calls (`default_decision = "ask"`).
- What is pre-allowed or pre-denied is **explicitly configurable** via policy rules in `config.toml` and agent profiles.

### Strict Policy Evaluation Pipeline

```mermaid
flowchart TD
    IN["ToolCallBinding"] --> P1{"1. Symlink-Safe Path Boundary Check<br/>Inside agent.working_directory<br/>(+ extra_allowed_dirs)?"}
    P1 -->|"Outside boundary"| DENY1["DENY (Boundary Violation)<br/>Never overridable"]

    P1 -->|"Inside boundary"| P2{"2. Agent Profile Tool Scope<br/>In denied_tools or not in allowed_tools?"}
    P2 -->|"Blocked by profile"| DENY2["DENY (Subagent Profile Restriction)"]

    P2 -->|"In scope"| P3{"3. Explicit Config `deny` Rules<br/>(glob/regex match on tool + args)"}
    P3 -->|"Matched deny rule"| DENY3["DENY (Explicit Deny Rule)<br/>Always wins, even in full-auto"]

    P3 -->|"Not denied"| P4{"4. PreToolUse Lifecycle Hooks"}
    P4 -->|"Exit code 2 / Hook Deny"| DENY4["DENY (Hook Rejection + annotation)"]

    P4 -->|"Allow / Pass"| P5{"5. Explicit Config `allow` Rules<br/>(user-configured trusted commands/tools)"}
    P5 -->|"Matched allow rule"| ALLOW1["ALLOW (Configured Rule)"]

    P5 -->|"No explicit rule"| PA{"6. Agent tool?<br/>(spawn, wait, list, cancel)"}
    PA -->|"Yes"| ALLOW5["ALLOW (every mode)"]
    PA -->|"No"| P6{"7. Policy Mode Fallback<br/>(default: auto-edit)"}
    P6 -->|"strict"| ASK["ASK (Persist pending_requests +<br/>Suspend agent in WAITING_FOR_APPROVAL)"]
    P6 -->|"ask (read-only allowed)"| RO{"Read-only tool or ask_user?"}
    RO -->|"Yes"| ALLOW2["ALLOW"]
    RO -->|"No"| ASK
    P6 -->|"auto-edit (default)"| EDIT{"Read-only, or an edit outside<br/>.git, .harness-lite and .mcp.json?"}
    EDIT -->|"Yes"| ALLOW3["ALLOW"]
    EDIT -->|"No (shell, MCP, merge, config edit)"| ASK
    P6 -->|"full-auto"| ALLOW4["ALLOW (Bounded by rules 1-4)"]
```

> **Default Mode vs Configurable Modes:**  
> - Out of the box, `auto-edit` lets agents read, edit files and spawn subagents, and asks before shell commands, MCP tools and worktree merges. Edits to files that can run commands or change policy (`.git`, `.harness-lite`, `.mcp.json`) also ask. Use `strict` to approve every other tool call too.
> - Note that even if a user switches modes via `/mode`, **a single per-call approval click (`[a] Approve once`) NEVER widens policy rules**; changing policy rules is always an explicit, separate action.

---

## 4. `ToolExecutor` & Single Validation Boundary

### 4.1 Pydantic Validation & Local-LLM Coercion Middleware
Every registered tool defines a typed Pydantic `ArgsModel`. Before `PermissionManager` or tool code ever sees arguments:
- JSON-stringified arrays/objects (common with local Qwen/Llama/DeepSeek models, e.g., `choices: '["v15","v16"]'`) are safely parsed.
- Boolean string quirks (`"True"` / `"False"`) are coerced cleanly.
- Validation failures return a structured self-correction error tool result to the model without crashing the runtime or prompting the user.

### 4.2 Built-In Tool Catalog

| Tool | Category | Key Behavior & Safety Guarantees |
|---|---|---|
| `read_file` | Read | UTF-8 text with 1-based line numbers, `start_line`/`end_line`, binary detection, directory fallback, lazy scoped `<subdir>/AGENTS.md` loading |
| `write_file` | Mutate | Workspace/worktree-bounded write; computes unified diff **in memory before approval** |
| `edit_file` | Mutate | Exact-match surgical replacement (`old_str`, `new_str`, `replace_all`); fails explicitly on `0` or `>1` ambiguous matches; computes unified diff before approval |
| `glob` | Read | `.gitignore`-aware recursive matching |
| `grep` | Read | Uses `rg` when available, pure-Python regex fallback otherwise |
| `shell` | Execute | Runs through active `SandboxBackend` (`none`, `docker`, `microvm`), strict `cwd` binding, timeout, cross-platform process-group kill (Windows Job Objects / `CTRL_BREAK_EVENT` + POSIX `os.killpg`) |
| `ask_user` | HITL | Triggers `USER_INPUT_REQUIRED` → `WAITING_FOR_INPUT` checkpoint & releases worker (see Doc 07); fails explicitly in headless mode |
| `spawn_agent` | Orchestrate | Spawns subagent (provisions Git worktree if code-modifying); enforces `max_concurrent` & `max_depth` |
| `wait_agent` | Orchestrate | Registers `agent_dependencies`, transitions parent `RUNNING → BLOCKED`, releases worker |
| `cancel_agent` | Orchestrate | Cascades cancellation to target subagent & descendants |
| `list_agents` | Read | Returns live subagent tree, metrics, worktree statuses, and available profiles |
| `merge_worktree` | Mutate | Parent/user-authorized merge or discard of a completed subagent's Git worktree branch |

### 4.3 MCP Client Integration
- Discovers servers from `~/.harness-lite/mcp.json`, `<workspace>/.mcp.json`, and `--mcp-config <path>` with `${ENV_VAR}` expansion.
- Supports **`stdio`**, **Streamable HTTP**, and **SSE** transports.
- Exposes discovered tools under `mcp__<server>__<tool>` and routes them through the **exact same** Pydantic validation, `PermissionManager` per-call binding, `PreToolUse`/`PostToolUse` hooks, `tool_outputs` truncation, and cancellation pipeline.
- Fault-isolated per server (failing MCP servers report `error` in `/mcp` without blocking harness startup).

### 4.4 Pluggable Sandbox Backends (`--sandbox none|docker|microvm`)
```python
class SandboxBackend(Protocol):
    name: str
    async def health_check(self) -> SandboxHealth: ...
    async def run_command(
        self,
        command: str,
        *,
        cwd: Path,
        env: dict[str, str],
        timeout_s: float | None,
        cancel_scope: anyio.CancelScope,
    ) -> ShellExecutionResult: ...
    async def teardown(self) -> None: ...
```
- **`none` (default):** Direct host execution with upfront prominent host-execution security warning + OS-safe process-group cleanup.
- **`docker`:** Hardened session container (`--network none`, `--cap-drop ALL`, `--security-opt no-new-privileges`, CPU/RAM/PID limits, workspace/worktree bind mount).
- **`microvm` (`firecracker` | `e2b` | `custom`):** Hardware-isolated microVM execution with platform-aware (`win32` / `darwin` / `linux`) remediation diagnostics on health-check failure.

### 4.5 Diff Preview & Output Storage (`tool_outputs` Table)
1. **Pre-Approval Diffing:** For `write_file` and `edit_file`, `ToolExecutor` pre-computes an inline unified diff stored on `tool_executions.diff_preview` before entering `WAITING_FOR_APPROVAL`. When `vim`/`nvim`/`vimdiff` is available in interactive mode, the approval modal offers `[v] Open in vimdiff` via `TextualApp.suspend()` with guaranteed temp-file cleanup.
2. **Output Truncation & Separate Persistence:**
   - Every completed tool call writes a row into `tool_outputs` (never bloating `checkpoints`):
     - `summary_text`: bounded for LLM context (default cap: `24,000` chars / `400` lines; head+tail 60%/40% for `shell`/`grep`; head+line-range hints for `read_file`).
     - `raw_output`: full output up to 256 KiB inline in `tool_outputs.raw_output`, or spooled to `~/.harness-lite/sessions/<id>/artifacts/<tool_output_id>.txt` when larger (strictly RAM-capped with zero disk writes in `--in-memory` mode).
   - The checkpoint conversation message stores only `{ "tool_output_id": "...", "summary_text": "...", "truncated": true }`.

### 4.6 Lifecycle Hooks
- **`PreToolUse`:** Receives JSON binding payload on stdin; exit code `2` denies execution with reason; exit code `0` allows (with optional structured annotation).
- **`PostToolUse`:** Runs after `tool_outputs` commit for logging, formatting, or telemetry side effects.
- Supports both config-driven cross-platform shell hooks and programmatic Python async callbacks.
