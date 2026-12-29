# 11 — End-to-End Execution Flows & Crash Recovery Traces

This document traces five critical operational scenarios step by step across the **Page-Table WAL**, **SQLite**, **Durable Queue**, **Agent State Machine**, **HITL Orchestrator**, and **Workers**.

---

## Scenario 1: Turn With Tool Approval & Single-Use Binding

**User asks:** `"Run pytest and fix any failing test in auth.py"`

| Step | Actor | WAL Event (`lsn`) | SQLite State Change | Worker / Queue Action |
|---|---|---|---|---|
| 1 | CLI / TUI | `TASK_CREATED` (`lsn=1`, `fsync`) | `agents(root): state=READY, v=1`; STM landmark saved (`objective`) | Outbox publishes to `DurableQueue` → `Scheduler` pushes `root` to `AgentRunQueue` |
| 2 | Worker #1 | `AGENT_STARTED` (`lsn=2`) | `agents(root): READY→RUNNING, v=2, exec_id=E1` | Hydrates `IsolatedAgentContext`, calls `ContextManager` + `MemoryRetriever` |
| 3 | Worker #1 | `MODEL_RESPONSE` (`lsn=3`, `fsync`) | Records assistant tool call: `shell(cmd="pytest -q")` | Passes `ToolCallBinding(req=R1, args_sha256=H1, cwd=/repo, chk=C1)` to `PermissionManager` |
| 4 | Permission + HITL | `TOOL_REQUESTED` (`lsn=4`, `fsync`) | Inserts `tool_executions(R1, PENDING_APPROVAL)` + `pending_requests(P1, PENDING, bound_args_sha256=H1)`; saves `checkpoints(C1, PENDING_TOOL_APPROVAL)`; `agents(root): RUNNING→WAITING_FOR_APPROVAL, v=3, exec_id=NULL` | **Worker #1 exits cleanly.** `HITLOrchestrator` pushes `UiRequest` to Textual UI Actor Queue |
| 5 | User in TUI | `TOOL_APPROVED` (`lsn=5`, `fsync`) | Atomically marks `pending_requests(P1): PENDING→APPROVED`; `agents(root): WAITING_FOR_APPROVAL→READY, v=4` | Publishes `TOOL_APPROVED` → `Scheduler` pushes `root` to `AgentRunQueue` (`priority=0`) |
| 6 | Worker #2 | `AGENT_STARTED` (`lsn=6`) | `agents(root): READY→RUNNING, v=5, exec_id=E2` | Loads `C1`, verifies `binding_fingerprint(R1)` matches `P1`, atomically consumes `P1` (`consumed_at=now`) and marks `tool_executions(R1)=EXECUTING` |
| 7 | ToolExecutor | `TOOL_COMPLETED` (`lsn=7`, `fsync`) | Writes `tool_outputs(O1)` (summary + raw); updates `tool_executions(R1, COMPLETED, tool_output_id=O1)`; saves `checkpoints(C2, AFTER_TOOL)` referencing ONLY `O1` FK | Worker #2 loops to `BEFORE_LLM`, sees failing test output via `O1`, proceeds to edit flow |

> **Security Proof:** If the model later emits another `shell("pytest -q")` call at step `C4`, it has a new `request_id=R4` and `checkpoint_id=C4`, producing a completely different `binding_fingerprint`. Approval `P1` is already consumed and fails fingerprint verification—`PermissionManager` enforces a fresh approval check.

---

## Scenario 2: Indefinite User Input Wait Across Full Process Restart

**Agent encounters ambiguity and invokes:** `ask_user("Which version of Postgres should we use?", choices=["15", "16", "17"])`

1. **Suspend (Day 1, 17:58):**
   - `HITLOrchestrator` appends `USER_INPUT_REQUIRED` (`lsn=42`, `fsync`) to Page-Table WAL.
   - Commits `pending_requests(P7, type='USER_INPUT', status='PENDING')`, `checkpoints(C9, phase='WAITING_FOR_USER_INPUT')`, and `agents(root): RUNNING → WAITING_FOR_INPUT`.
   - Worker exits immediately (`0` running coroutines).
   - User closes laptop / exits CLI (`Ctrl+D` or `/exit`) without answering yet.
2. **Resume (Day 2, 09:15):**
   - User runs `harness-lite --resume <session_id>`.
   - Startup recovery verifies `page_table.idx`, confirms SQLite is caught up to `lsn=42`, sees `agents(root).state == 'WAITING_FOR_INPUT'` and `pending_requests(P7).status == 'PENDING'`.
   - `HITLOrchestrator` immediately renders the `UserInputModal` for `P7`: `[root] Which version of Postgres should we use?`
3. **User Answers `"16"`:**
   - `HITLOrchestrator` appends `USER_INPUT_RECEIVED` (`lsn=43`, `fsync`) to WAL.
   - Synchronously writes STM landmark (`"Decision: Use Postgres 16"`).
   - Atomically updates `pending_requests(P7): PENDING→ANSWERED` and `agents(root): WAITING_FOR_INPUT→READY`.
   - `Scheduler` enqueues `root` (`priority=0`); fresh Worker #3 hydrates `C9`, injects `"16"` as the `ask_user` tool output, and resumes seamlessly.

---

## Scenario 3: Parallel Coding Subagents With Isolated Git Worktrees

**User asks:** `"Implement OAuth login and add unit tests for token refresh in parallel."`

1. Root agent calls `spawn_agent(profile="coder", name="oauth-impl", mode="async")` and `spawn_agent(profile="coder", name="refresh-tests", mode="async")`, then `wait_agent([sub1, sub2], mode="ALL")`.
2. `WorktreeManager` creates two isolated worktrees off current `HEAD`:
   - `.harness-lite/worktrees/<sess>/sub1` on branch `harness/<sess>/sub1`
   - `.harness-lite/worktrees/<sess>/sub2` on branch `harness/<sess>/sub2`
3. Root saves checkpoint (`WAITING_FOR_DEPENDENCIES`), transitions `RUNNING → BLOCKED`, and **releases its worker**.
4. `sub1` and `sub2` run in parallel inside their own worktrees with isolated `conversation_history`, `context_window`, and `tool_permissions`.
   - If both request tool approval simultaneously, `HITLOrchestrator`'s single UI Actor Queue serializes their modals strictly one at a time, labeling `[subagent: oauth-impl]` vs `[subagent: refresh-tests]` while buffering background logs cleanly.
5. Both subagents reach `AGENT_COMPLETED`. `WorktreeManager` commits each worktree's edits to its temporary branch, computes diff stats & dry-run merge conflict checks (`git merge-tree`), and sets `worktrees.status = 'READY_FOR_REVIEW'`.
6. Both `agent_dependencies` rows are satisfied → `Scheduler` transitions Root `BLOCKED → READY` and resumes Root with both summaries and diffs.
7. Root (or user via `/worktrees`) reviews both diffs and explicitly invokes `merge_worktree` (subject to user approval) to merge the chosen changes and discard/prune the temporary worktrees.

---

## Scenario 4: Mid-Execution Crash Recovery & Idempotency Verification

```mermaid
sequenceDiagram
    participant W1 as Worker #1 (Crashes mid-step!)
    participant WAL as Page-Table WAL
    participant DB as SQLite
    participant REC as Startup Recovery
    participant W2 as Worker #2 (Post-restart)

    Note over W1,DB: Case A: Crash AFTER WAL append (lsn=88), BEFORE SQLite commit
    W1->>WAL: Append TOOL_COMPLETED (lsn=88, fsync)
    W1--xW1: SIGKILL / Power Loss!
    REC->>WAL: Scan active page, verify CRC32C, last_valid_lsn=88
    REC->>DB: SELECT MAX(wal_lsn) FROM events → 87
    REC->>DB: Replay lsn=88 idempotently → commits tool_outputs + checkpoint
    REC->>DB: Transition orphaned RUNNING → READY
    W2->>DB: Resumes from lsn=88 (tool is NOT re-executed!)

    Note over W1,DB: Case B: Crash MID-WRITE (torn WAL record at tail of page)
    W1->>WAL: Partial write of record lsn=89 (corrupted CRC)
    W1--xW1: Power Loss!
    REC->>WAL: CRC32C fails on lsn=89 → truncate active page back to end of lsn=88
    REC->>DB: Check tool_executions(status='EXECUTING')
    alt Pure read-only tool (read_file / glob / grep)
        REC->>DB: Safe automatic retry via idempotent request_id
    else Non-idempotent tool (shell / mutating MCP)
        REC->>DB: Mark INTERRUPTED_UNKNOWN, agent RUNNING → READY
        Note right of REC: Agent is told the command may have partly completed
    end
```

---

## Scenario 5: Incremental Compaction + Asynchronous Memory Consolidation

1. **At 65% context remaining ($R = 65\%$):** Tier 0 (`IDLE`). No compaction activity; normal fast turns.
2. **At 34% remaining ($R = 34\%$):** Tier 1 (`PREPARING`). `ContextManager` triggers an async background task to summarize turns `1..18` and harvest SQLite landmarks (`modified_files`, `encountered_errors`, `finalized_decisions`) into a cached `PreparedCompactionDraft(up_to_lsn=120)`. Active LLM calls experience **zero latency**.
3. **At 22% remaining ($R = 22\%$):** Tier 2 (`COMPACTING`). Before the next turn, `ContextManager` promotes the cached `PreparedCompactionDraft`, writes `LandmarkLedger` into the new checkpoint (`compacted_up_to_lsn=120`), keeps the last `6` turns verbatim, replaces old bulky tool outputs with `tool_output_id` references, and appends `CONTEXT_COMPACTED` (`fsync`) to WAL. Context remaining jumps back up to **62%**.
4. **If a massive tool output suddenly drops $R$ to 11% ($R < 15\%$):** Tier 3 (`AGGRESSIVE`) runs synchronously **before** invoking the LLM, aggressively pruning old verbose outputs down to `tool_output_id` pointers + `LandmarkLedger` so the LLM call fits cleanly inside budget. If the summarizer LLM errors out, deterministic fallback sets `degraded=True` and displays a prominent yellow warning banner.
5. **Post-Compaction Async Consolidation:** `CONTEXT_COMPACTED` wakes `MemoryConsolidator` in the background. It merges duplicate STM landmarks up to `lsn=120`, promotes verified project build commands/architecture facts from `STM → MTM`, marks superseded decisions, and appends `MEMORY_UPDATED` (idempotent per `session_id + end_lsn`). On the next turn, `MemoryRetriever` pulls only the top relevant memory items matching the active task and touched files within its strict token cap.
