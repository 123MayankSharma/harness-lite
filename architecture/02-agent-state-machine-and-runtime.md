# 02 — Agent State Machine & Runtime Execution Loop

## 1. Canonical Agent State Machine

Every agent (root or subagent) is modeled as a **durable, checkpoint-resumable finite state machine**. No agent may perform work unless its persisted SQLite row is atomically transitioned to `RUNNING` with a fresh fencing `execution_id`.

### 1.1 States

| State | Category | Meaning | Worker Held? | Resumable? |
|---|---|---|---|---|
| `CREATED` | Initial | Agent record and initial configuration/worktree allocated; not yet scheduled | No | Yes |
| `READY` | Runnable | Eligible to acquire a worker slot from the in-memory `AgentRunQueue` | No | Yes |
| `RUNNING` | Active | Owned by a worker with fencing token `execution_id`; actively executing a ReAct step (context build, LLM call, or approved tool execution) | **Yes** | Yes (via last checkpoint on crash) |
| `WAITING_FOR_APPROVAL` | Suspended | Suspended awaiting user decision on a persisted single-use tool approval request | **No** (released) | Yes (indefinitely) |
| `WAITING_FOR_INPUT` | Suspended | Suspended awaiting human answer to an `ask_user` / clarification prompt | **No** (released) | Yes (indefinitely) |
| `PAUSED` | Suspended | Explicitly paused by user, timeout extension prompt, or system maintenance | **No** (released) | Yes |
| `BLOCKED` | Suspended | Waiting on one or more child subagents or prerequisite tasks (`agent_dependencies`) | **No** (released) | Yes |
| `COMPLETED` | Terminal | Task/turn finished cleanly with final output persisted | No | No (new turn spawns/re-arms root via `TASK_CREATED`) |
| `FAILED` | Terminal | Unrecoverable error (e.g., provider fatal error, max retries exhausted, headless timeout) | No | Recoverable only via explicit retry/new attempt |
| `CANCELLED` | Terminal | Explicitly cancelled by user (`Ctrl+C` confirmed, `/cancel`) or parent cascade | No | No |

> **Design Note:** `COMPLETED` is included explicitly alongside `FAILED` and `CANCELLED` as the success terminal state corresponding to `AGENT_COMPLETED`. In interactive REPL sessions, after the root agent finishes a conversational turn, the root agent's *turn* completes (`COMPLETED` for single-shot tasks or parked at `READY`/idle turn boundary awaiting the next user prompt `TASK_CREATED`).

### 1.2 State Transition Diagram

```mermaid
stateDiagram-v2
    [*] --> CREATED : AGENT_SPAWNED / TASK_CREATED

    CREATED --> READY : Resources initialized (worktree, profile, initial checkpoint)
    CREATED --> FAILED : Init failure (invalid profile/worktree)
    CREATED --> CANCELLED : Cancelled before start

    READY --> RUNNING : AGENT_STARTED (worker acquires slot + execution_id)
    READY --> PAUSED : AGENT_PAUSED
    READY --> CANCELLED : Cancel requested

    RUNNING --> WAITING_FOR_APPROVAL : TOOL_REQUESTED (policy = ASK) + Checkpoint saved + Release worker
    RUNNING --> WAITING_FOR_INPUT : USER_INPUT_REQUIRED + Checkpoint saved + Release worker
    RUNNING --> BLOCKED : Waiting on child subagents / tasks + Checkpoint saved + Release worker
    RUNNING --> PAUSED : AGENT_PAUSED / Interactive timeout reached + Checkpoint saved + Release worker
    RUNNING --> READY : Step checkpointed (preemption / yield)
    RUNNING --> COMPLETED : AGENT_COMPLETED (terminal model response, no pending tools)
    RUNNING --> FAILED : AGENT_FAILED (unrecoverable error / headless timeout)
    RUNNING --> CANCELLED : User confirmed Ctrl+C / /cancel

    WAITING_FOR_APPROVAL --> READY : TOOL_APPROVED or TOOL_DENIED (persist decision)
    WAITING_FOR_APPROVAL --> CANCELLED : Cancel while awaiting approval

    WAITING_FOR_INPUT --> READY : USER_INPUT_RECEIVED (persist user answer)
    WAITING_FOR_INPUT --> CANCELLED : Cancel while awaiting input

    BLOCKED --> READY : All awaited dependencies reach terminal state
    BLOCKED --> CANCELLED : Cancel while blocked

    PAUSED --> READY : AGENT_RESUMED (user resumes or extends timeout)
    PAUSED --> CANCELLED : User declines extension or cancels

    COMPLETED --> [*]
    FAILED --> [*]
    CANCELLED --> [*]
```

### 1.3 Atomic Optimistic State Transitions

Every transition executes inside a single SQLite transaction paired with a WAL event append:

```sql
UPDATE agents
SET state = :next_state,
    version = version + 1,
    active_execution_id = :new_execution_id,
    last_checkpoint_id = COALESCE(:checkpoint_id, last_checkpoint_id),
    updated_at = :now
WHERE agent_id = :agent_id
  AND state = :expected_state
  AND version = :expected_version;
```

If `rowcount == 0`, the transition is rejected (`StaleStateTransitionError`), guaranteeing that a duplicate queue delivery or slow crashed worker can **never** corrupt state or double-execute an agent.

---

## 2. `IsolatedAgentContext`

Every running agent operates inside a strictly isolated context object hydrated from its latest checkpoint:

```python
@dataclass(frozen=True)
class IsolatedAgentContext:
    session_id: str
    agent_id: str
    parent_agent_id: str | None
    execution_id: str                 # Fresh UUIDv7 per RUNNING attempt (fencing token)
    checkpoint_id: str                # Last committed checkpoint ID
    step_index: int                   # Monotonically increasing ReAct step counter
    working_directory: Path           # Workspace root or isolated Git worktree path
    model_ref: ModelRef               # Resolved provider + model ID + context window provenance
    tool_permissions: PermissionScope # Effective allow/deny/mode policy for this agent
    context_window_tokens: int        # Total model context budget
    timeout_budget_s: float | None    # Remaining wall-clock budget (None = unlimited)
    cancel_scope: anyio.CancelScope   # Structured cancellation handle
```

---

## 3. `AgentRuntime` & ReAct Execution Loop

The runtime executes **checkpoint-bounded phases** so that any interruption between LLM call, permission check, and tool execution can resume cleanly from the exact phase stored in the checkpoint.

### 3.1 Checkpoint Phase (`CheckpointPhase`)

Each checkpoint records `phase`, allowing resumption without repeating already-committed work:

| Phase | Meaning | What Resumption Does |
|---|---|---|
| `BEFORE_LLM` | Ready to construct context & invoke LLM | Assemble context (compact if `<15%` remaining), call LLM |
| `PENDING_TOOL_APPROVAL` | LLM requested tool call(s); waiting on `pending_requests` | Inspect resolution (`TOOL_APPROVED` / `TOOL_DENIED`); if approved, transition to executing that tool; if denied, append denial result to transcript and proceed to `BEFORE_LLM` |
| `READY_TO_EXECUTE_TOOL` | Tool call approved (or policy-allowed) and persisted in `tool_executions` | Execute tool idempotently using `(request_id, execution_id)`; write `tool_outputs` row; commit `AFTER_TOOL` checkpoint |
| `WAITING_FOR_USER_INPUT` | Agent invoked `ask_user`; question persisted in `pending_requests` | Inject persisted user response from `USER_INPUT_RECEIVED` as tool result; commit `BEFORE_LLM` checkpoint |
| `WAITING_FOR_DEPENDENCIES` | Agent spawned sync subagents or called `wait_agent` | Gather child completion summaries & worktree diff metadata; inject results; commit `BEFORE_LLM` checkpoint |
| `AFTER_TOOL` | All tool calls for current LLM turn completed | Check loop termination / step budget → loop to `BEFORE_LLM` |

### 3.2 Step-by-Step ReAct Flow

```mermaid
flowchart TD
    START["Worker claims READY agent<br/>(atomic READY → RUNNING, new execution_id)"] --> LOAD["Load latest Checkpoint +<br/>pending tool/input resolutions"]
    LOAD --> PHASE{"Inspect checkpoint.phase"}

    PHASE -->|"PENDING_TOOL_APPROVAL"| CHECK_DEC{"Decision in<br/>pending_requests?"}
    CHECK_DEC -->|"TOOL_APPROVED"| EXEC_TOOL
    CHECK_DEC -->|"TOOL_DENIED"| APPEND_DENY["Record structured denial<br/>in conversation state"] --> SAVE_PRE_LLM

    PHASE -->|"WAITING_FOR_USER_INPUT"| INJECT_INPUT["Inject USER_INPUT_RECEIVED<br/>answer as tool result"] --> SAVE_PRE_LLM
    PHASE -->|"WAITING_FOR_DEPENDENCIES"| INJECT_DEPS["Inject child subagent results<br/>+ worktree diffs"] --> SAVE_PRE_LLM
    PHASE -->|"READY_TO_EXECUTE_TOOL"| EXEC_TOOL

    PHASE -->|"BEFORE_LLM / AFTER_TOOL"| COMPACT_CHECK["ContextManager.prepare_context()<br/>• Retrieve precise Memory slice<br/>• Check remaining context %<br/>• If <15%: aggressive pre-LLM compaction"]
    COMPACT_CHECK --> LLM["Stream LLM Call<br/>(emit ephemeral TOKEN_DELTA / REASONING_DELTA)"]
    LLM --> PERSIST_LLM["Persist MODEL_RESPONSE to WAL<br/>+ update token/cost ledger"]

    PERSIST_LLM --> RESP_TYPE{"Response contains<br/>tool calls?"}
    RESP_TYPE -->|"No (final text)"| COMPLETE_CHECK{"Turn complete /<br/>no unresolved tasks?"}
    COMPLETE_CHECK -->|"Yes"| FINISH["Save final checkpoint<br/>Emit AGENT_COMPLETED<br/>RUNNING → COMPLETED"]
    COMPLETE_CHECK -->|"No (continuation required)"| SAVE_PRE_LLM

    RESP_TYPE -->|"Yes (1..N tool calls)"| ROUTE_TOOL{"Is tool == ask_user?"}
    ROUTE_TOOL -->|"Yes"| SUSPEND_INPUT["HITLOrchestrator.request_user_input()<br/>Emit USER_INPUT_REQUIRED<br/>Save WAITING_FOR_USER_INPUT checkpoint<br/>RUNNING → WAITING_FOR_INPUT<br/>Release Worker"]

    ROUTE_TOOL -->|"No"| PERM_CHECK["PermissionManager.evaluate(ToolCallBinding)"]
    PERM_CHECK -->|"DENY"| APPEND_DENY
    PERM_CHECK -->|"ASK"| SUSPEND_APPROVAL["HITLOrchestrator.request_approval()<br/>Persist pending_requests + TOOL_REQUESTED<br/>Save PENDING_TOOL_APPROVAL checkpoint<br/>RUNNING → WAITING_FOR_APPROVAL<br/>Release Worker"]
    PERM_CHECK -->|"ALLOW"| EXEC_TOOL["ToolExecutor.execute_idempotent()<br/>Store full output in tool_outputs table<br/>Emit TOOL_COMPLETED"]

    EXEC_TOOL --> MORE_TOOLS{"More tool calls in<br/>this model response?"}
    MORE_TOOLS -->|"Yes"| ROUTE_TOOL
    MORE_TOOLS -->|"No"| SPAWN_WAIT{"Blocking wait on<br/>subagents?"}
    SPAWN_WAIT -->|"Yes"| SUSPEND_BLOCK["Save WAITING_FOR_DEPENDENCIES checkpoint<br/>RUNNING → BLOCKED<br/>Release Worker"]
    SPAWN_WAIT -->|"No"| SAVE_PRE_LLM["Save BEFORE_LLM checkpoint<br/>+ trigger async compaction/memory hooks"] --> COMPACT_CHECK
```

### 3.3 Handling Multi-Tool Model Responses Deterministically

When an LLM returns multiple tool calls `[T1, T2, T3]` in a single assistant message:
1. All `N` tool call intents are persisted immediately in `tool_executions` with deterministic sequence indices `0..N-1` and unique `request_id`s derived from `(agent_id, step_index, call_index)` (idempotent on replay!).
2. They are processed sequentially (or read-only batch-concurrently only if all are pre-allowed read-only tools):
   - If `T1` is allowed and runs, its `tool_output_id` is saved.
   - If `T2` requires approval, the checkpoint records `completed_calls=[T1]` and `pending_call=T2`, transitioning to `WAITING_FOR_APPROVAL` and releasing the worker.
   - Upon `TOOL_APPROVED` for `T2`, the resumed worker does **not** re-run `T1`; it executes `T2`, then moves on to `T3`.
   - After all `N` calls finish (executed or denied), all tool result blocks are paired with their `tool_call_id`s and fed into the next LLM turn.

### 3.4 Timeout Budget & Reentrant Pause

- Default run timeout is `None` (unlimited), configurable via `--timeout`, `HARNESS_TIMEOUT`, `config.toml`, or `/timeout`.
- Timeout accounting uses a **reentrant monotonic pause clock**:
  - Entering any HITL modal (`WAITING_FOR_APPROVAL`, `WAITING_FOR_INPUT`, cancel confirmation, timeout extension prompt) increments `pause_depth` and freezes elapsed timeout consumption.
  - Exiting decrements `pause_depth` and resumes counting only when `pause_depth == 0`.
- When a finite timeout expires during `RUNNING`:
  - **Interactive mode:** Transitions `RUNNING → PAUSED`, emits a timeout extension `UiRequest` (extend by $N$ seconds or stop). Extending transitions `PAUSED → READY`; declining transitions `PAUSED → CANCELLED`.
  - **Headless mode (`-p`):** Transitions `RUNNING → FAILED(error_code="TIMEOUT")`, flushes terminal output, exits with code `124`.

---

## 4. Provider Layer & Dynamic Model Catalog

The runtime calls LLMs exclusively through a normalized `LLMProvider` interface so Anthropic, OpenAI, and OpenAI-Compatible local servers behave identically.

### 4.1 Normalized Streaming Protocol

```python
class LLMProvider(Protocol):
    async def stream_turn(
        self,
        *,
        model: ModelSpec,
        system_blocks: list[SystemBlock],   # Supports Anthropic cache_control breakpoints
        messages: list[CanonicalMessage],
        tools: list[ToolSchema],
        cancel_scope: anyio.CancelScope,
    ) -> AsyncIterator[StreamChunk]: ...
```

`StreamChunk` normalizes provider-specific formats into:
- `ReasoningDelta(text)` — supports both Anthropic `thinking` blocks and OpenAI-compat `reasoning_content` / `reasoning` (Ollama, Qwen3, DeepSeek, vLLM).
- `TextDelta(text)`
- `ToolCallDelta(call_index, tool_call_id, name, arguments_delta)` — drives the UI spinner (`Preparing tool call: <name>...`).
- `UsageChunk(input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, finish_reason)`

### 4.2 Dynamic Model Catalog (`models.json`) & Honesty Invariants

1. **Discovery Order:** Merges `~/.harness-lite/models.json` → `<workspace>/.harness-lite/models.json` → `--models-config <path>`, supporting `${ENV_VAR}` expansion and `"enabled": true|false`.
2. **Dynamic Querying:** Queries `/v1/models` (OpenAI/Anthropic-compat) and Ollama `/api/tags` + `/api/show` (for real reported context windows). Unreachable endpoints degrade gracefully and record endpoint error status for `/model`.
3. **Strict Credential Isolation:** An endpoint with explicit `api_key_env` reads ONLY that environment variable and never falls back to or leaks `OPENAI_API_KEY` / `ANTHROPIC_API_KEY` to third-party endpoints.
4. **No Silent Broken Startup / Model Mismatch:**
   - Launching with zero registered models and no valid provider credentials fails immediately at startup with actionable setup instructions.
   - `--provider openai-compat` without `--model` selects a discovered local model or fails explicitly—never silently sending `claude-sonnet-4-5` to a local server.
5. **Cost & Context Transparency:**
   - `PricingStatus`: `priced` (`$X.XXXXX`) | `free` (confirmed loopback `localhost`/`127.0.0.1`/`::1`/`host.docker.internal`) | `unknown` (unpriced remote endpoints; mixed rollups display `$0.01000 (+ unknown)`).
   - `ContextWindowProvenance`: `reported` (endpoint API) | `configured` (`model_overrides`) | `fallback` (annotated with config hint).
