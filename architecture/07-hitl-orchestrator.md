# 07 — Human-in-the-Loop (HITL) Orchestrator

## 1. Core Architectural Shift: Checkpoint-and-Release Instead of Blocking Workers

In naive agent loops, asking the user a question or requesting tool approval blocks a coroutine/thread on `await input()`, tying up concurrency slots, holding locks, and dying if the terminal closes.

In `harness-lite` v2, **HITL waits are durable state-machine suspensions**:
1. The agent persists its question or bound tool request into SQLite `pending_requests`.
2. A landmark event (`USER_INPUT_REQUIRED` or `TOOL_REQUESTED`) is synchronously `fsync`'d to the Page-Table WAL.
3. A checkpoint is saved with state `WAITING_FOR_INPUT` or `WAITING_FOR_APPROVAL`.
4. **The worker coroutine exits immediately**, freeing its concurrency slot completely.
5. The agent can wait **3 seconds or 3 days**—even across a full CLI exit and `--resume <session_id>`.
6. When the user finally answers, `HITLOrchestrator` durably records `USER_INPUT_RECEIVED` / `TOOL_APPROVED` / `TOOL_DENIED`, transitions the agent to `READY`, and lets `Scheduler` dispatch a fresh worker from the saved checkpoint.

---

## 2. Indefinite Human Input Flow (`WAITING_FOR_INPUT`)

Example: Agent asks *"Which version of Postgres should we use?"*

```mermaid
sequenceDiagram
    participant RT as AgentRuntime Worker
    participant HITL as HITLOrchestrator
    participant DB as WAL + SQLite
    participant UIQ as Central UI Actor Queue
    participant User as Textual TUI / User
    participant Sched as Scheduler + AgentRunQueue

    RT->>HITL: ask_user("Which version of Postgres should we use?", choices=["15","16","17"])
    HITL->>DB: Sync WAL append USER_INPUT_REQUIRED (fsync)
    HITL->>DB: Insert pending_requests(status='PENDING', type='USER_INPUT')
    HITL->>DB: Save Checkpoint(phase='WAITING_FOR_USER_INPUT', state='WAITING_FOR_INPUT')
    HITL->>DB: Atomic transition RUNNING → WAITING_FOR_INPUT
    RT-->>RT: Worker exits cleanly (0 resources held!)

    Note over DB,User: Wait can last seconds, hours, or survive full CLI restart (--resume)

    HITL->>UIQ: Enqueue UiRequest(USER_INPUT, agent="root", question=..., pending_request_id)
    UIQ->>User: Render isolated Modal (pauses timeout clock, buffers background logs)
    User-->>UIQ: Submits answer "16"

    HITL->>DB: Atomic UPDATE pending_requests SET status='ANSWERED', resolution_json=...
    HITL->>DB: Sync WAL append USER_INPUT_RECEIVED (fsync)
    HITL->>DB: Atomic transition WAITING_FOR_INPUT → READY
    HITL->>Sched: Publish USER_INPUT_RECEIVED → DurableQueue
    Sched->>Sched: Enqueue root agent at priority=0 (HITL fast-track)
    Sched->>RT: Dispatch new worker (fresh execution_id)
    RT->>DB: Hydrate checkpoint + inject answer "16" as ask_user tool output
    RT->>RT: Continue ReAct loop seamlessly
```

---

## 3. Tool Approval Flow (`WAITING_FOR_APPROVAL`)

1. `PermissionManager` intercepts a tool call bound via `ToolCallBinding(agent_id, session_id, tool_name, arguments, args_sha256, working_directory, request_id, checkpoint_id)`.
2. Policy evaluates to `ASK`.
3. `HITLOrchestrator` persists `tool_executions(status='PENDING_APPROVAL')` + `pending_requests(type='TOOL_APPROVAL', bound_tool_name, bound_args_sha256, bound_working_dir)` + `TOOL_REQUESTED` landmark WAL event + Checkpoint (`PENDING_TOOL_APPROVAL`).
4. Agent transitions `RUNNING → WAITING_FOR_APPROVAL`; **worker releases immediately**.
5. UI Actor presents the exact bound call details:
   - Clearly attributes the requesting agent (`root` or `subagent: coder-1 (ag_019...)`)
   - Shows exact `tool_name`, resolved `working_directory`, canonical arguments, and pre-computed inline diff (plus `[v] Open in vimdiff` when available)
   - Offers single-call options:
     - `[a] Approve once` (generates single-use approval receipt bound ONLY to this `request_id` + `binding_fingerprint`)
     - `[d] Deny` (default on Enter; optional denial reason fed back to the model)
     - `[v] Open in vimdiff` (when editing files and `vimdiff` is available)
6. On `[a]`:
   - `HITLOrchestrator` atomically updates `pending_requests` (`PENDING → APPROVED`), writes `TOOL_APPROVED` to WAL, transitions `WAITING_FOR_APPROVAL → READY`, and enqueues on `AgentRunQueue` at priority `0`.
   - The resumed worker verifies the single-use binding, consumes it atomically, executes the tool idempotently, saves `tool_outputs`, and continues.
7. On `[d]`:
   - Writes `TOOL_DENIED` to WAL, transitions `WAITING_FOR_APPROVAL → READY`.
   - The resumed worker injects a structured denial message (`"User denied tool call: <reason>"`) so the agent can adapt cleanly without crashing.

---

## 4. Single Central UI Actor Queue (Eliminating the v1 4-Lock Maze)

All interactive prompts—from the root agent, any parallel subagent, timeout guardrails, crash recovery prompts, or `Ctrl+C` confirmations—flow through **one singular `asyncio.Queue[UiRequest]`** consumed exclusively by the UI Client actor.

```python
class UiRequestKind(str, Enum):
    TOOL_APPROVAL = "tool_approval"
    USER_INPUT = "user_input"
    CANCEL_CONFIRM = "cancel_confirm"
    TIMEOUT_EXTEND = "timeout_extend"
    CRASH_RECOVERY = "crash_recovery"

@dataclass
class UiRequest:
    ui_request_id: str
    kind: UiRequestKind
    pending_request_id: str | None    # Links to durable pending_requests row (None for ephemeral cancel prompt)
    agent_id: str
    agent_label: str                  # e.g., "root" or "subagent: coder-1 (a3f9)"
    priority: int                     # 0 = CANCEL_CONFIRM, 1 = TIMEOUT_EXTEND, 2 = USER_INPUT / TOOL_APPROVAL
    payload: dict[str, Any]
    response_future: asyncio.Future[UiResponse]
    cancellation_event: asyncio.Event # Auto-dismisses stale modal if task finishes or cancels externally
```

### Structural UX Guarantees
1. **Strict One-at-a-Time Serialization:** Only one modal can be open at any instant. If Subagent A and Subagent B both request approval concurrently, Subagent B's `UiRequest` waits calmly in the queue while Subagent A's modal is open—zero lock-ordering deadlocks, zero competing prompts.
2. **Clean Visual Isolation (Background Buffering):** While any `UiRequest` modal is open:
   - Background async subagents MAY continue computing in the background.
   - All incoming UI telemetry events (`STREAM_TEXT_DELTA`, tool progress lines, subagent completions) are buffered in a FIFO display buffer inside the Textual client and flushed cleanly in order only *after* the modal closes.
3. **Clear Agent Attribution:** Every modal header displays `[root]` or `[subagent: <name> · <short_id>]` plus its working directory / worktree branch.
4. **Reentrant Timeout Pause:** Opening any modal calls `timeout_clock.pause()` (`pause_depth += 1`); closing calls `timeout_clock.resume()` (`pause_depth -= 1`). Human thinking time NEVER counts against run timeouts.
5. **Resuming Unanswered Requests on Restart:** When `harness-lite --resume <session_id>` starts, `HITLOrchestrator` queries `SELECT * FROM pending_requests WHERE session_id = ? AND status = 'PENDING' ORDER BY created_at ASC` and immediately re-enqueues them into the UI Actor Queue so the user picks up the exact pending question or approval!

---

## 5. `Ctrl+C` Cancellation & Timeout Guardrail Protocols

### 5.1 Interactive `Ctrl+C` Protocol
- Pressing `Ctrl+C` during an active run pushes a priority-`0` `CANCEL_CONFIRM` `UiRequest` (`Cancel task? (y/n): `) — whether pressed once, twice, or $N$ times (idempotent while already open).
- **`y` / `yes`:** Cancels active `anyio.CancelScope`s, kills child process groups (Windows + POSIX), cascades `AGENT_CANCELLED` to all running/suspended child subagents, flushes state to WAL/SQLite, and returns cleanly to the idle prompt.
- **`n` / `no` / `Enter`:** Dismisses modal and resumes seamlessly with timeout clock and elapsed timer intact.
- **Auto-Dismiss:** If the task finishes naturally while `Cancel task? (y/n): ` is open, `cancellation_event` triggers automatic dismissal of the stale modal.
- **Idle Prompt `Ctrl+C`:** Clears composer or prompts to press `Ctrl+C` again within 2s (or `Ctrl+D` / `/exit`) to shut down gracefully.

### 5.2 Headless (`-p`) HITL Contract
In headless mode, `HeadlessClient` answers the UI Actor Queue deterministically without waiting for a TTY:
- `USER_INPUT` (`ask_user`): Returns explicit structured error (`"ask_user is unavailable in headless mode"`), injected as tool error so the agent knows it cannot ask interactively.
- `TOOL_APPROVAL`: Auto-denies any call that policy classified as `ASK` (emitting upfront warning on `stderr` at startup if running in `strict`/`ask`/`auto-edit` mode without `--quiet`).
- `Ctrl+C` (`SIGINT`): Cancels immediately with no confirmation prompt and exits with code `130`.
- Timeout expiry: Terminates cleanly, flushes terminal `text`/`json`/`ndjson` output, and exits with code `124`.
