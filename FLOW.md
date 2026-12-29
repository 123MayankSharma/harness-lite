# `harness-lite` End-to-End Execution Flows

This document walks through **five real-world input scenarios** end-to-end across the actual `harness-lite` implementation—tracing every state transition, Page-Table WAL landmark, SQLite table mutation, queue hop, checkpoint boundary, memory read/write, and UI/CLI interaction.

---

## 1. Architecture Flow Recap & Legend

`harness-lite` separates **durable state & event truth** from **ephemeral scheduling & UI streaming**, while keeping `HarnessEngine` completely decoupled from terminal I/O (`HarnessApp` for interactive Textual TUI, `HeadlessClient` for `-p` CI runs).

```mermaid
flowchart LR
    U["User / CI Input"] --> CL["Client<br/>(HarnessApp | HeadlessClient)"]
    CL -->|"submit_user_prompt()"| ENG["HarnessEngine"]

    subgraph Durable["Durable Plane (Crash-Safe)"]
        direction TB
        ENG -->|"OutboxRelay.append_durable()"| WAL["PageTableWAL<br/>(64 KiB pages, HLR1 frames,<br/>CRC32, fsync on landmarks)"]
        WAL -->|"record_event(published=0→1)"| DB[("SqliteStateStore<br/>sessions, agents, checkpoints,<br/>tool_outputs, tool_executions,<br/>pending_requests, events,<br/>memory_items, worktrees,<br/>agent_dependencies, idempotency_keys")]
        WAL -->|"OutboxRelay._publish_one()"| DQ["DurableQueueAdapter<br/>(sqlite | redis | memory)"]
    end

    subgraph Runtime["Execution Plane (In-Memory Workers)"]
        direction TB
        DQ -->|"consume() / ack()"| SCH["Scheduler"]
        SCH -->|"enqueue(priority)"| RQ["AgentRunQueue<br/>(0=HITL, 10=Root,<br/>20=SyncSub, 30=AsyncSub)"]
        ENG -->|"direct enqueue()"| RQ
        RQ -->|"dequeue() / mark_done()"| ORCH["AgentOrchestrator<br/>(Bounded Worker Pool)"]
        ORCH -->|"run_agent()"| RT["AgentRuntime<br/>(ReAct Loop + CancelScope)"]
        RT -->|"prepare_context()"| CTX["ContextManager +<br/>IncrementalCompactor +<br/>MemoryRetriever"]
        RT -->|"evaluate() /<br/>verify_and_consume_approval()"| PM["PermissionManager"]
        RT -->|"execute()"| TE["ToolExecutor +<br/>IdempotencyLedger +<br/>SandboxBackend"]
        RT -->|"suspend_for_approval() /<br/>suspend_for_user_input()"| HITL["HITLOrchestrator"]
        ORCH -.->|"async post-terminal"| MEM["MemoryManager +<br/>MemoryConsolidator"]
        ORCH -.->|"coder subagents"| WT["WorktreeManager<br/>(Isolated Git Worktrees)"]
    end

    subgraph UIPlane["UI & Telemetry Plane (Non-Blocking)"]
        direction TB
        RT -->|"publish(TelemetryEvent)"| BUS["EventBus<br/>(Per-subscriber bounded queues)"]
        HITL -->|"submit(UiRequest)"| UIQ["UiActorQueue<br/>(Strict 1-at-a-time modal queue)"]
        BUS --> CL
        UIQ --> CL
        CL -->|"UiResponse"| HITL
    end
```

### Quick Reference Legend

| Plane / Concept | Concrete Implementation | Key Invariants |
|---|---|---|
| **Binary WAL** | `PageTableWAL` / `InMemoryPageTableWAL` (`src/harness_lite/storage/wal.py`) | Fixed 64 KiB pages (`HLWP` 32B header) + 24B `HLR1` record frames with CRC32; synchronous `fsync()` + atomic `page_table.idx` replace on landmark events; torn-tail truncation on startup. |
| **Materialized State** | `SqliteStateStore` (`src/harness_lite/storage/sqlite_store.py`) | `PRAGMA foreign_keys = ON`, `journal_mode = WAL`, serialized `BEGIN IMMEDIATE` transactions, optimistic locking (`version`), worker fencing (`active_execution_id`), separate `tool_outputs` FK table. |
| **Outbox & Durable Queue** | `OutboxRelay` → `DurableQueueAdapter` (`SqliteDurableQueueAdapter` default, `RedisStreamsQueueAdapter`, `InMemoryQueueAdapter`) | WAL append → SQLite `events(published_to_queue=0)` → `publish(topic="harness.events.<session_id>", dedup_key=event_id)` → `published_to_queue=1`. Unsent rows relayed on restart via `Scheduler.rehydrate()`. |
| **Priority Run Queue** | `AgentRunQueue` (`src/harness_lite/queue/run_queue.py`) | Deduplicating min-heap with priority upgrades: `PRIORITY_HITL_RESUME = 0`, `PRIORITY_ROOT = 10`, `PRIORITY_SYNC_SUBAGENT = 20`, `PRIORITY_ASYNC_SUBAGENT = 30`. |
| **Agent States (`AgentState`)** | `CREATED`, `READY`, `RUNNING`, `WAITING_FOR_APPROVAL`, `WAITING_FOR_INPUT`, `PAUSED`, `BLOCKED`, `COMPLETED`, `FAILED`, `CANCELLED` | Guarded by `AgentStateMachine.transition()` + `validate_transition()`. Every suspended state (`WAITING_*`, `PAUSED`, `BLOCKED`) clears `active_execution_id` and **releases the worker immediately**. |
| **Checkpoint Phases (`CheckpointPhase`)** | `BEFORE_LLM`, `PENDING_TOOL_APPROVAL`, `READY_TO_EXECUTE_TOOL`, `WAITING_FOR_USER_INPUT`, `WAITING_FOR_DEPENDENCIES`, `AFTER_TOOL`, `TERMINAL` | Unique per `(agent_id, step_index, phase)`. Stores only bounded summaries + `tool_output_id` FKs (`checkpoint_tool_output_refs`), never raw multi-MB blobs. |
| **HITL & Telemetry** | `HITLOrchestrator` + `UiActorQueue` + `EventBus` | Single UI actor pops `UiRequest`s strictly 1-at-a-time (`CANCEL_CONFIRM=0`, `TIMEOUT_EXTEND=1`, `TOOL_APPROVAL/USER_INPUT=2`); pauses `ReentrantTimeoutClock` and buffers `EventBus` telemetry while any modal is open. |
| **Three-Tier Memory** | `MemoryManager` (`ShortTermMemoryStore`, `MediumTermMemoryStore`, `LongTermMemoryStore`) | Sync landmark capture on `TASK_CREATED`, `USER_INPUT_RECEIVED`, `TOOL_COMPLETED` (file edits/errors), `WORKTREE_MERGED/DISCARDED`; FTS5 + path-overlap budgeted retrieval (`MemoryRetriever`); async post-turn `MemoryConsolidator`. |

---

## 2. Five Real-World Input Scenarios

---

### Scenario 1: Simple Read-Only Q&A in Interactive TUI

#### User Input & Mode
- **Client & Mode:** Interactive Textual TUI (`HarnessApp`, `interactive_mode=True`), workspace is `harness-lite`.
- **Permission Mode:** Highlighted primarily under `--permission-mode ask` (read-only auto-allowed), with explicit contrast for `--permission-mode strict` (every tool except `ask_user` and the agent tools requires single-use approval). The default is `auto-edit`.
- **User Prompt:** `"Explain how @src/harness_lite/storage/wal.py handles torn tail recovery"` (typed using fuzzy `@wal` autocomplete).

#### End-to-End Flow Diagram

```mermaid
sequenceDiagram
    autonumber
    participant User
    participant TUI as HarnessApp (TUI)
    participant ENG as HarnessEngine
    participant WAL as PageTableWAL + OutboxRelay
    participant DB as SqliteStateStore
    participant RQ as AgentRunQueue / Worker
    participant RT as AgentRuntime
    participant CTX as ContextManager + MemoryRetriever
    participant PM as PermissionManager
    participant TE as ToolExecutor (read_file)
    participant LLM as LLMProvider
    participant MEM as MemoryConsolidator

    User->>TUI: Types "@wal" in Input#prompt-input
    TUI-->>User: complete_at_file() fuzzy-matches @src/harness_lite/storage/wal.py
    User->>TUI: Submits full prompt (Enter)
    TUI->>ENG: submit_user_prompt(prompt)
    ENG->>WAL: append_durable(TASK_CREATED, fsync=True)
    WAL->>DB: INSERT events + durable_queue_messages
    ENG->>DB: MemoryManager.on_landmark_event() -> STM objective
    ENG->>DB: save_checkpoint(BEFORE_LLM, READY) + agents: READY
    ENG->>RQ: enqueue(root, priority=10 PRIORITY_ROOT)

    RQ->>RT: Worker claims root -> AGENT_STARTED (READY -> RUNNING, exec_1)
    RT->>CTX: prepare_context(ctx, cp, messages)
    CTX->>DB: MemoryRetriever.retrieve() (FTS5 + path overlap, <=10% window, cutoff>=0.35)
    CTX-->>RT: PreparedContext (Tier 0 IDLE: R > 40%)

    RT->>LLM: stream_turn(system_blocks, messages, tools)
    LLM-->>TUI: EventBus: STREAM_REASONING_DELTA, STREAM_TOOL_ARGS_DELTA(read_file)
    RT->>WAL: append_durable(MODEL_RESPONSE, fsync=True)
    RT->>DB: save_checkpoint(READY_TO_EXECUTE_TOOL, pending=[read_file])

    RT->>PM: evaluate(ToolCallBinding(read_file, wal.py), scope)
    alt mode == ask
        PM-->>RT: PolicyDecision.ALLOW (READ_ONLY_TOOLS)
    else mode == strict
        PM-->>RT: PolicyDecision.ASK -> suspend WAITING_FOR_APPROVAL -> ApprovalModal [a] -> resume
    end

    RT->>TE: execute(binding, exec_1)
    TE->>DB: IdempotencyLedger.claim("tool_exec", req_id)
    TE->>DB: save_tool_output(tout_1: summary + raw_output)
    TE->>DB: IdempotencyLedger.complete(result_ref=tout_1)
    RT->>DB: tool_executions=COMPLETED(tool_output_id=tout_1)
    RT->>WAL: append_durable(TOOL_COMPLETED, fsync=True)
    RT->>DB: save_checkpoint(AFTER_TOOL, checkpoint_tool_output_refs FK -> tout_1)

    RT->>LLM: stream_turn(step_index+1 with read_file summary)
    LLM-->>TUI: EventBus: STREAM_REASONING_DELTA -> STREAM_TEXT_DELTA
    RT->>WAL: append_durable(MODEL_RESPONSE, tool_call_count=0, fsync=True)
    RT->>DB: save_checkpoint(TERMINAL, agent_state=COMPLETED)
    RT->>WAL: transition(RUNNING -> COMPLETED, AGENT_COMPLETED, fsync=True)
    RQ-->>MEM: _post_worker_step() -> schedule_async_consolidation() (non-blocking)
    TUI-->>User: Renders "💭 Thought (...)" + final explanation + updates #top-bar cost
```

#### Step-by-Step Lifecycle Table

| Step | Component | Agent State (`CheckpointPhase`) | WAL Landmark Event | SQLite & Queue Changes | UI Experience |
|---|---|---|---|---|---|
| 1 | `HarnessApp.on_input_changed()` + `complete_at_file()` | `CREATED` (or prior `COMPLETED`) | — | None (reads workspace tree ignoring `DEFAULT_IGNORE_DIRS` & `.gitignore`, normalizes `/` and `\`) | Typing `@wal` opens `OptionList#autocomplete-popup` ranked by `fuzzy_score()`; selecting inserts `@src/harness_lite/storage/wal.py `. |
| 2 | `HarnessEngine.submit_user_prompt()` | `CREATED`/`COMPLETED` → `READY` (`BEFORE_LLM`) | `TASK_CREATED` (`fsync`) | `events` (`published_to_queue=1`); `durable_queue_messages` (`PENDING`); `memory_items` STM row (`category='objective'`, `is_landmark=1`); `checkpoints` (`BEFORE_LLM`); `agents.state='READY'`; `AgentRunQueue.enqueue(PRIORITY_ROOT=10)`. | Prompt echoed as `> Explain how ...` in `RichLog#transcript` (via `rich.text.Text`); `#activity-strip` shows `⠋ Thinking... (0.0s)`. |
| 3 | `AgentOrchestrator._worker_loop()` → `AgentRuntime.run_agent()` | `READY` → `RUNNING` (`BEFORE_LLM`) | `AGENT_STARTED` (non-landmark) | `agents`: `state='RUNNING'`, `version += 1`, `active_execution_id='exec_...'`; `_active_workers.add(root)`. | `#activity-strip` updates via `SPINNER_STATE_CHANGED`: `Waiting for <model_id>...`. |
| 4 | `ContextManager.prepare_context()` + `MemoryRetriever.retrieve()` | `RUNNING` (`BEFORE_LLM`) | — | Reads `memory_items` + `memory_fts` across STM, MTM (e.g. indexed `architecture/04-wal-and-persistence.md`), and LTM (`global_memory.db`); touches `access_count`. `classify_tier()` returns `CompactionTier.IDLE` ($R > 40\%$). | Transparent to user; zero compaction delay. |
| 5 | `LLMProvider.stream_turn()` + `accumulate_stream()` | `RUNNING` (`BEFORE_LLM` → `READY_TO_EXECUTE_TOOL`) | `MODEL_RESPONSE` (`fsync`) | `agents` token/turn/cost metrics incremented via `update_agent_metrics()`; `checkpoints` saved with `phase='READY_TO_EXECUTE_TOOL'` and `pending_tool_calls=[read_file]`. | `EventBus` streams `STREAM_REASONING_DELTA` (`[root] Thinking... (N chars)`) and `STREAM_TOOL_ARGS_DELTA` (`Preparing tool call: read_file...`). |
| 6 | `PermissionManager.evaluate()` | `RUNNING` (`READY_TO_EXECUTE_TOOL`) *(or `WAITING_FOR_APPROVAL` in `strict`)* | *(In `strict`: `TOOL_REQUESTED` → `TOOL_APPROVED`, both `fsync`)* | Evaluates 6-step policy chain (`resolve_safe_path()` → profile → `deny_rules` → `PreToolUse` → `allow_rules` → mode). In `ask`: `read_file ∈ READ_ONLY_TOOLS` → `ALLOW`; inserts `tool_executions(status='EXECUTING')`. In `strict`: returns `ASK`, suspends & releases worker until `[a] Approve once`. | In `ask`: seamless, zero modal interruption. In `strict`: `ApprovalModal` prompts once for `read_file`. |
| 7 | `ToolExecutor.execute()` (`_read_file`) | `RUNNING` (`READY_TO_EXECUTE_TOOL` → `AFTER_TOOL`) | `TOOL_COMPLETED` (`fsync`) | `idempotency_keys` (`scope='tool_exec'`, `COMPLETED`, `result_ref=tout_1`); `tool_outputs` row `tout_1` stores `summary_text` (truncated via `head_only` at 24k chars / 400 lines) + `raw_output` (or spooled artifact if `>256 KiB`); `tool_executions` updated to `COMPLETED` with `tool_output_id=tout_1`; `checkpoints` (`AFTER_TOOL`) + `checkpoint_tool_output_refs(chk, tout_1)`. | `#activity-strip` shows `[root] Running read_file...`. Scoped `AGENTS.md` auto-injected if present in parent dirs. |
| 8 | `AgentRuntime._react_loop()` (Step `step_index + 1`, LLM Call #2) | `RUNNING` (`BEFORE_LLM` → `TERMINAL`) | `MODEL_RESPONSE` (`fsync`) | `agents` metrics updated; `maybe_background_prepare()` checks remaining window (still `IDLE`); `checkpoints` saved with `phase='TERMINAL'`, `agent_state='COMPLETED'`. | First `STREAM_TEXT_DELTA` writes dimmed `💭 Thought (1.8s · 1,240 chars)`; streams answer tokens cleanly. |
| 9 | `AgentStateMachine.transition()` + `AgentOrchestrator._post_worker_step()` | `RUNNING` → `COMPLETED` (`TERMINAL`) | `AGENT_COMPLETED` (`fsync`) | `agents`: `state='COMPLETED'`, `active_execution_id=NULL`; worker exits (`active_worker_count=0`); `MemoryManager.schedule_async_consolidation()` spawns background `MemoryConsolidator.consolidate_session()`; `ui_queue.dismiss_cancel_confirm()`. | Final explanation written to `#transcript`; `#activity-strip` hidden; `#top-bar` refreshes model & honest cost display (`priced`/`free`/`unknown`). |

#### Key Architectural Guarantees Exercised
- **FK Separation of Tool Outputs:** `SqliteStateStore.save_checkpoint()` enforces at write time that `messages_ref` **never** carries `raw_output` blobs—only bounded `summary_text` and a `tool_output_id` FK tracked in `checkpoint_tool_output_refs`.
- **Targeted, Budget-Capped Memory Retrieval:** `MemoryRetriever.retrieve()` enforces a strict token budget ($\le 10\%$ of usable window, capped at 3,000 tokens) and a hard relevance floor (`min_relevance_score = 0.35`) so unrelated STM/MTM/LTM items never pollute the prompt.
- **`strict` vs `ask` Mode:** `strict` mode requires explicit per-call approval even for reads, while `ask` auto-allows `READ_ONLY_TOOLS` (`read_file`, `glob`, `grep`, `list_agents`) after passing symlink-safe `resolve_safe_path()` and `deny_rules`.
- **Non-Blocking Post-Turn Consolidation:** `MemoryConsolidator` runs asynchronously after `AGENT_COMPLETED` and never adds latency to the user's answer.

---

### Scenario 2: Code Modification & Shell Test Run With Single-Use Approval + Diff Preview

#### User Input & Mode
- **Client & Mode:** Interactive Textual TUI (`HarnessApp`, `--permission-mode ask`, `--diff-viewer auto`).
- **User Prompt:** `"Fix the bug in src/auth.py and run pytest -q"`
- **Multi-Tool Model Turn:** After inspecting `src/auth.py`, the model responds at `step_index = 1` with **two tool calls in one response**:
  1. `call_index=0`: `edit_file(path="src/auth.py", old_str="...", new_str="...")`
  2. `call_index=1`: `shell(command="pytest -q")`

#### End-to-End Flow Diagram

```mermaid
sequenceDiagram
    autonumber
    participant User
    participant TUI as HarnessApp + ApprovalModal
    participant RT as AgentRuntime (Workers #1..#3)
    participant PM as PermissionManager
    participant HITL as HITLOrchestrator + UiActorQueue
    participant WAL as PageTableWAL + SqliteStateStore
    participant TE as ToolExecutor + Sandbox

    Note over RT: Worker #1 receives MODEL_RESPONSE with [edit_file (idx=0), shell (idx=1)]
    RT->>WAL: save_checkpoint(READY_TO_EXECUTE_TOOL, pending=[edit_file, shell])
    RT->>PM: evaluate(ToolCallBinding(req_0, edit_file, src/auth.py))
    PM-->>RT: PolicyDecision.ASK + pre-computed unified diff_preview (disk untouched)

    RT->>WAL: save_checkpoint(PENDING_TOOL_APPROVAL, chk_w1) + upsert tool_executions(texec_1)
    RT->>HITL: suspend_for_approval(binding(chk_w1), texec_1, diff_preview)
    HITL->>WAL: INSERT pending_requests(preq_1, binding_fingerprint=FP1) + TOOL_REQUESTED (fsync)
    HITL->>WAL: agents(root): RUNNING -> WAITING_FOR_APPROVAL (exec_id=NULL)
    Note over RT: Worker #1 EXITS immediately (active_worker_count == 0)

    HITL->>TUI: UiActorQueue -> ApprovalModal ([root], unified diff, [a]/[d]/[v])
    Note over TUI: timeout_clock.pause() & telemetry buffered
    User->>TUI: Presses [v] -> app.suspend() -> launch_vimdiff_readonly() (temp files auto-cleaned)
    User->>TUI: Closes vimdiff, presses [a] Approve once
    TUI->>HITL: UiResponse(action="approve") & timeout_clock.resume()
    HITL->>WAL: preq_1: PENDING->APPROVED; root: WAITING_FOR_APPROVAL->READY; TOOL_APPROVED (fsync)
    HITL->>RT: AgentRunQueue.enqueue(root, PRIORITY_HITL_RESUME=0)

    Note over RT: Fresh Worker #2 claims root (READY -> RUNNING, exec_2)
    RT->>PM: verify_and_consume_approval(binding, preq_1, texec_1, exec_2)
    PM->>WAL: Atomic UPDATE pending_requests SET consumed_at=now WHERE fingerprint=FP1 AND consumed_at IS NULL
    RT->>TE: execute(edit_file) -> edits src/auth.py -> tool_outputs(tout_1)
    RT->>WAL: texec_1=COMPLETED(tout_1), TOOL_COMPLETED (fsync) -> STM landmark "Modified file: src/auth.py"
    RT->>WAL: save_checkpoint(READY_TO_EXECUTE_TOOL, pending=[shell]) (Tool #1 progress committed!)

    Note over RT: Loop advances to call_index=1: shell("pytest -q")
    RT->>PM: evaluate(ToolCallBinding(req_1, shell, "pytest -q")) -> PolicyDecision.ASK
    RT->>WAL: save_checkpoint(PENDING_TOOL_APPROVAL, chk_w2, pending=[shell]) + preq_2(FP2) + TOOL_REQUESTED
    Note over RT: Worker #2 EXITS immediately (active_worker_count == 0)
    User->>TUI: ApprovalModal for shell("pytest -q") -> presses [a] Approve once
    HITL->>WAL: TOOL_APPROVED (fsync) -> AgentRunQueue(PRIORITY_HITL_RESUME=0)

    Note over RT: Fresh Worker #3 claims root (exec_3) -> verifies & consumes preq_2 (FP2)
    RT->>TE: execute(shell("pytest -q")) -> SandboxBackend.run_command() -> tool_outputs(tout_2)
    RT->>WAL: texec_2=COMPLETED(tout_2), TOOL_COMPLETED (fsync), save_checkpoint(AFTER_TOOL)
    RT->>WAL: Next LLM call summarizes green tests -> AGENT_COMPLETED (fsync)
```

#### Step-by-Step Lifecycle Table

| Step | Component | Agent State (`CheckpointPhase`) | WAL Landmark Event | SQLite & Queue Changes | UI Experience |
|---|---|---|---|---|---|
| 1 | `AgentRuntime._react_loop()` (Worker #1) | `RUNNING` (`BEFORE_LLM` → `READY_TO_EXECUTE_TOOL`) | `MODEL_RESPONSE` (`fsync`) | `checkpoints` commits `pending_tool_calls = [{call_index:0, edit_file}, {call_index:1, shell}]`. | Activity strip shows tool preparation (`edit_file`, `shell`). |
| 2 | `PermissionManager.evaluate()` | `RUNNING` (`READY_TO_EXECUTE_TOOL`) | — | Computes `diff_preview` via `_build_diff_preview()` → `compute_unified_diff("src/auth.py", old, new)` **in memory before modifying disk**; returns `PolicyDecision.ASK`. | Disk remains untouched until approval. |
| 3 | `AgentRuntime._process_pending_tools()` + `HITLOrchestrator.suspend_for_approval()` | `RUNNING` → `WAITING_FOR_APPROVAL` (`PENDING_TOOL_APPROVAL`) | `TOOL_REQUESTED` (`fsync`) | Saves `checkpoints(chk_w1, PENDING_TOOL_APPROVAL)` first; derives `req_0 = deterministic_request_id("tool_call", root_id, 1, 0)` and immutable `ToolCallBinding` (`args_sha256`, `binding_fingerprint()`); upserts `tool_executions(texec_1, PENDING_APPROVAL, diff_preview)`; inserts `pending_requests(preq_1, PENDING, bound_args_sha256, binding_fingerprint)`; clears `agents.active_execution_id`. **Worker #1 exits.** | `UiActorQueue` pushes `ApprovalModal` (`Tool Approval Required · [root]`), displaying args, single-use `req_0`, scrollable `#approval-diff`, `[a] Approve once`, `[d] Deny (default on Enter)`, and `[v] Open in vimdiff`. `timeout_clock.pause()` activates. |
| 4 | `ApprovalModal.action_open_vimdiff()` + `action_approve()` | `WAITING_FOR_APPROVAL` → `READY` (`PENDING_TOOL_APPROVAL`) | `TOOL_APPROVED` (`fsync`) | User presses `v` → `with self.app.suspend(): launch_vimdiff_readonly()` spawns read-only `vimdiff -R` / `nvim -d -R` / `vim -d -R` on temp files and cleans them up in `finally:`. User presses `a` → `HITLOrchestrator.resolve_approval()` marks `pending_requests(preq_1): PENDING → APPROVED`; transitions root `WAITING_FOR_APPROVAL → READY`; publishes `TOOL_APPROVED` to `DurableQueueAdapter`; enqueues root on `AgentRunQueue(PRIORITY_HITL_RESUME=0)`. | Modal dismisses; `timeout_clock.resume()` and `_flush_buffered_telemetry()` run immediately. |
| 5 | `AgentRuntime.run_agent()` (Worker #2) + `PermissionManager.verify_and_consume_approval()` | `READY` → `RUNNING` (`PENDING_TOOL_APPROVAL`) | `AGENT_STARTED` | Worker #2 claims root (`exec_2`). Loads `chk_w1`. Verifies `preq_1.status == 'APPROVED'`, `consumed_at IS NULL`, and exact `binding_fingerprint()`. Atomically executes `consume_single_use_approval()` (`pending_requests.consumed_at = now`, `tool_executions(texec_1).status = 'EXECUTING'`). | `#activity-strip` shows `[root] Running edit_file...`. |
| 6 | `ToolExecutor.execute()` (`_edit_file`) + Partial-Progress Checkpoint | `RUNNING` (`READY_TO_EXECUTE_TOOL`) | `TOOL_COMPLETED` (`fsync`) | Applies surgical edit to `src/auth.py`; saves `tool_outputs(tout_1)` + `idempotency_keys(scope='tool_exec', req_0, COMPLETED, tout_1)`; updates `texec_1(COMPLETED, tool_output_id=tout_1)`; `MemoryManager.on_landmark_event()` records STM landmark `"Modified file: src/auth.py"`; pops `edit_file` and saves `checkpoints(READY_TO_EXECUTE_TOOL, pending=[shell])`. | `src/auth.py` updated on disk; checkpoint already holds `tout_1` FK before tool #2 begins. |
| 7 | `PermissionManager.evaluate()` + `HITLOrchestrator.suspend_for_approval()` (Tool #2: `shell`) | `RUNNING` → `WAITING_FOR_APPROVAL` (`PENDING_TOOL_APPROVAL`) | `TOOL_REQUESTED` (`fsync`) | `req_1 = deterministic_request_id("tool_call", root_id, 1, 1)` evaluates to `ASK` (in `ask`, `strict`, and `auto-edit` unless matched by a metacharacter-safe `allow_rule`). Saves `chk_w2`, `texec_2`, `preq_2` with fresh fingerprint `FP2`, clears `active_execution_id`. **Worker #2 exits.** | `ApprovalModal` opens for `shell(command="pytest -q")`. |
| 8 | User approves `shell` → Worker #3 executes `pytest -q` | `WAITING_FOR_APPROVAL` → `READY` → `RUNNING` (`AFTER_TOOL`) | `TOOL_APPROVED` (`fsync`), `AGENT_STARTED`, `TOOL_COMPLETED` (`fsync`) | `preq_2` atomically consumed (`consumed_at = now`); `SandboxBackend.run_command("pytest -q")` runs inside workspace; output truncated (`head_tail` 60%/40%) and saved to `tool_outputs(tout_2)`; `texec_2=COMPLETED(tout_2)`; `checkpoints(AFTER_TOOL)` references `[tout_1, tout_2]` in `checkpoint_tool_output_refs`. | `#activity-strip` shows `[root] Running shell...`. |
| 9 | LLM Call (Step 2) → Completion | `RUNNING` → `COMPLETED` (`TERMINAL`) | `MODEL_RESPONSE` (`fsync`), `AGENT_COMPLETED` (`fsync`) | Final response persisted; `agents.state='COMPLETED'`; async `MemoryConsolidator` scheduled. | TUI prints fix summary & `pytest -q` results; updates `#top-bar`. |

#### Key Architectural Guarantees Exercised
- **Cryptographic Single-Use Approval Binding:** `ToolCallBinding.binding_fingerprint()` hashes `session_id | agent_id | checkpoint_id | request_id | tool_name | args_sha256 | working_directory`. `consume_single_use_approval()` sets `consumed_at` atomically. Even an identical `shell("pytest -q")` later in step 4 has a new `request_id` and `checkpoint_id` and **cannot** reuse `preq_2`.
- **Safe Default Denial & Pre-Approval Diff Inspection:** `ApprovalModal` focuses `Deny (default)` on mount; diffs are computed purely in memory before any write occurs; `vimdiff` runs read-only with guaranteed temp-file cleanup.
- **Idempotent Multi-Tool Resumption (Zero Re-Execution of Tool #1):** Because `AgentRuntime` checks `store.get_tool_execution_by_request(req_id)` (and `ToolExecutor` checks `IdempotencyLedger`) and commits a checkpoint after popping `edit_file`, suspending or crashing before `shell` **never** re-runs `edit_file`.
- **Zero Held Workers During Human Think Time:** Workers #1 and #2 both exit immediately on `WAITING_FOR_APPROVAL`; `ReentrantTimeoutClock` pauses reentrantly while modals are open.

---

### Scenario 3: Ambiguous Task Requiring Indefinite Human Input (`ask_user`) Across Full CLI Restart

#### User Input & Mode
- **Day 1:** Interactive Textual TUI (`HarnessApp`). Prompt: `"Migrate the database layer to Postgres"`. Model detects ambiguity and calls `ask_user(question="Which version of Postgres should we use?", choices=["15", "16", "17"])`. User exits CLI cleanly without answering.
- **Day 2:** User restarts with `harness-lite --resume <session_id>` (or `--resume latest`) and answers `"2"` (selecting `"16"`).

#### End-to-End Flow Diagram

```mermaid
sequenceDiagram
    autonumber
    participant User
    participant TUI1 as Day 1: HarnessApp
    participant RT1 as Day 1: AgentRuntime + HITL
    participant WAL as PageTableWAL + SqliteStateStore
    participant REC as Day 2: StartupRecoveryManager + HITL
    participant TUI2 as Day 2: HarnessApp (--resume)
    participant RT2 as Day 2: Fresh Worker (AgentRuntime)

    Note over User,WAL: === DAY 1: Suspend Indefinitely & Exit Process ===
    User->>TUI1: "Migrate the database layer to Postgres"
    TUI1->>WAL: TASK_CREATED (fsync) -> STM objective -> root READY -> RUNNING
    RT1->>WAL: MODEL_RESPONSE (fsync) with ToolCallIntent(ask_user, choices=["15","16","17"])
    RT1->>WAL: save_checkpoint(chk_u1, phase=WAITING_FOR_USER_INPUT, agent_state=WAITING_FOR_INPUT)
    RT1->>WAL: INSERT pending_requests(preq_u1, type='USER_INPUT', status='PENDING')
    RT1->>WAL: transition(RUNNING -> WAITING_FOR_INPUT, USER_INPUT_REQUIRED, fsync, exec_id=NULL)
    Note over RT1: Worker EXITS immediately (0 active coroutines, no TTL/expiry)
    RT1->>TUI1: UiActorQueue -> UserInputModal ("Which version of Postgres...?")
    User->>TUI1: Closes CLI (Ctrl+D / exits laptop) without answering
    TUI1->>WAL: _shutdown_resources() flushes WAL, releases wal.lock, closes SQLite

    Note over WAL,RT2: === DAY 2: harness-lite --resume <session_id> ===
    User->>TUI2: Runs `harness-lite --resume <session_id>`
    TUI2->>REC: HarnessEngine.start(resume_session_id) -> PageTableWAL._recover_on_open()
    REC->>WAL: StartupRecoveryManager.recover(): sync page_table, replay WAL > last_lsn, scan RUNNING
    REC->>WAL: Finds pending_requests(preq_u1, status='PENDING') & agents(root)=WAITING_FOR_INPUT
    REC->>TUI2: HITLOrchestrator.reemit_pending_requests() -> UiActorQueue(USER_INPUT)
    TUI2-->>User: Logs "Recovered from WAL: ... pending_hitl=1" & pops UserInputModal

    User->>TUI2: Enters "2" -> UserInputModal resolves choices[1] == "16"
    TUI2->>REC: UiResponse(action="answer", value="16")
    REC->>WAL: resolve_user_input(): preq_u1 PENDING->ANSWERED
    REC->>WAL: transition(WAITING_FOR_INPUT -> READY, USER_INPUT_RECEIVED, fsync)
    REC->>WAL: MemoryManager.on_landmark_event(USER_INPUT_RECEIVED) -> Sync STM decision landmark!
    REC->>RT2: AgentRunQueue.enqueue(root, PRIORITY_HITL_RESUME=0)

    RT2->>WAL: Claims root READY -> RUNNING (AGENT_STARTED), loads chk_u1 (WAITING_FOR_USER_INPUT)
    RT2->>WAL: _consume_resolved_user_input() -> saves tool_outputs(ask_user, "16")
    RT2->>WAL: Appends tool message("16"), saves checkpoint(step_index+1, BEFORE_LLM)
    RT2->>WAL: Resumes LLM turn -> completes migration -> AGENT_COMPLETED (fsync)
    RT2-->>WAL: Async MemoryConsolidator promotes decision landmark STM -> MTM
```

#### Step-by-Step Lifecycle Table

| Step | Component | Agent State (`CheckpointPhase`) | WAL Landmark Event | SQLite & Queue Changes | UI Experience |
|---|---|---|---|---|---|
| 1 | `HarnessEngine.submit_user_prompt()` → `AgentRuntime` (Day 1) | `READY` → `RUNNING` (`BEFORE_LLM`) | `TASK_CREATED` (`fsync`), `AGENT_STARTED`, `MODEL_RESPONSE` (`fsync`) | Root processes prompt; LLM emits `ToolCallIntent(name="ask_user", arguments={"question": "Which version of Postgres should we use?", "choices": ["15","16","17"]})`. | Spinner shows thinking, then `Preparing tool call: ask_user...`. |
| 2 | `AgentRuntime._process_pending_tools()` + `HITLOrchestrator.suspend_for_user_input()` | `RUNNING` → `WAITING_FOR_INPUT` (`WAITING_FOR_USER_INPUT`) | `USER_INPUT_REQUIRED` (`fsync`) | Intercepts `tc.name == "ask_user"` directly. Saves `checkpoints(chk_u1, WAITING_FOR_USER_INPUT)`; inserts `pending_requests(preq_u1, request_type='USER_INPUT', status='PENDING')`; transitions `agents(root)` to `WAITING_FOR_INPUT` with `active_execution_id=NULL`. **Worker exits immediately.** | `UserInputModal` displays `Input Requested · [root]`, question text, numbered list `1. 15`, `2. 16`, `3. 17`, and focused input box. |
| 3 | `HarnessApp._shutdown_resources()` → `HarnessEngine.close()` (Day 1 Exit) | `WAITING_FOR_INPUT` (`WAITING_FOR_USER_INPUT`) | — | Cancels UI watcher tasks, closes `UiActorQueue`, `AgentOrchestrator`, `DurableQueueAdapter`, flushes & closes `PageTableWAL` (releases `wal.lock`), closes SQLite. `preq_u1` remains durably `PENDING` on disk with zero expiration. | Process exits cleanly; laptop can sleep/reboot for days. |
| 4 | `cli.main()` → `HarnessEngine.start(resume_session_id=...)` (Day 2) | `WAITING_FOR_INPUT` (`WAITING_FOR_USER_INPUT`) | — | `_open_or_create_session()` loads existing `SessionRecord`. `PageTableWAL` opens `~/.harness-lite/sessions/<session_id>/wal`, validates `page_table.idx` and page/record CRC32s. `StartupRecoveryManager.recover()` syncs `wal_page_table`, replays any unprojected WAL LSNs via `EventProjector`, confirms 0 orphaned `RUNNING` agents, and reports `pending_hitl_request_ids=[preq_u1]`. | TUI prints `Session <id> ready` and yellow status line `Recovered from WAL: replayed=0 events, pending_hitl=1`. |
| 5 | `AgentOrchestrator.start()` + `HITLOrchestrator.reemit_pending_requests()` | `WAITING_FOR_INPUT` (`WAITING_FOR_USER_INPUT`) | — | `Scheduler.rehydrate()` relays any pending outbox rows and rehydrates `READY` agents. `reemit_pending_requests()` loads `PENDING` rows from `pending_requests`, submits `UiRequest(kind=USER_INPUT, pending_request_id=preq_u1)` into `UiActorQueue` (deduplicated by `pending_request_id`), and attaches `_await_and_resolve_user_input()`. | `UserInputModal` immediately reappears with the exact question and choices from Day 1. |
| 6 | `UserInputModal.on_input_submitted()` → `HITLOrchestrator.resolve_user_input()` | `WAITING_FOR_INPUT` → `READY` (`WAITING_FOR_USER_INPUT`) | `USER_INPUT_RECEIVED` (`fsync`) | `"2"` maps to `"16"`. Atomically updates `pending_requests(preq_u1): PENDING → ANSWERED`; transitions root `WAITING_FOR_INPUT → READY`; publishes `USER_INPUT_RECEIVED` to `DurableQueueAdapter`; **synchronously** calls `MemoryManager.on_landmark_event()` writing STM landmark (`category='decision'`, `importance=0.9`, `is_landmark=1`); enqueues root onto `AgentRunQueue(PRIORITY_HITL_RESUME=0)`. | Modal closes cleanly; `timeout_clock.resume()` runs; activity strip resumes. |
| 7 | `AgentRuntime._react_loop()` (Phase A: `WAITING_FOR_USER_INPUT`) | `READY` → `RUNNING` (`BEFORE_LLM`) | `AGENT_STARTED` | Fresh worker claims root (`exec_day2`), loads `chk_u1`. `_consume_resolved_user_input()` reads `ANSWERED` row, saves `tool_outputs(tool_name='ask_user', summary_text='16')`, appends tool message, pops `ask_user`, increments `step_index`, commits `checkpoints(BEFORE_LLM)`. | Agent immediately resumes planning/editing for Postgres 16 with full prior context. |
| 8 | Completion & Post-Turn Consolidation | `RUNNING` → `COMPLETED` (`TERMINAL`) | `MODEL_RESPONSE` (`fsync`), `AGENT_COMPLETED` (`fsync`), `MEMORY_UPDATED` (async) | Root finishes; `_post_worker_step()` schedules `MemoryConsolidator.consolidate_session()` which promotes the verified Postgres 16 `decision` landmark (`confidence=1.0`, `importance=0.9`) from `STM → MTM` for future workspace sessions. | Final Postgres 16 migration answer rendered in `#transcript`. |

#### Key Architectural Guarantees Exercised
- **Indefinite Process-Independent Wait:** `WAITING_FOR_INPUT` requires zero live memory, zero held workers, and zero TTLs. All resume metadata lives durably in `checkpoints` + `pending_requests` + Page-Table WAL.
- **Deterministic Restart Recovery:** `StartupRecoveryManager.recover()` + `HITLOrchestrator.reemit_pending_requests()` guarantee that pending HITL requests automatically resurface on `--resume` without duplicating entries (`UiActorQueue._queued_pending_ids` deduplication).
- **Synchronous Landmark Persistence + Priority Wake:** `USER_INPUT_RECEIVED` synchronously persists the user's decision into STM before the next LLM call and wakes the agent at `PRIORITY_HITL_RESUME = 0`.

---

### Scenario 4: Complex Parallel Task Spawning Coding Subagents in Isolated Git Worktrees + Conflict & Selective Merge

#### User Input & Mode
- **Client & Mode:** Interactive Textual TUI (`HarnessApp`) inside an initialized Git repository (`subagents.use_git_worktrees=True`, `subagents.max_concurrent=4`, `subagents.max_depth=3`, `--permission-mode ask`).
- **User Prompt:** `"Implement OAuth login and add token refresh unit tests in parallel"`
- **Delegation Plan:** Root calls `spawn_agent(name="oauth-impl", profile="coder", mode="async")` (`sub1`) and `spawn_agent(name="refresh-tests", profile="coder", mode="async")` (`sub2`), then calls `wait_agent(agent_ids=[sub1, sub2], wait_mode="ALL")`. Both coding subagents edit files (including overlapping edits to `src/auth.py` while `sub2` also adds `tests/test_refresh.py`).

#### End-to-End Flow Diagram

```mermaid
sequenceDiagram
    autonumber
    participant User
    participant TUI as HarnessApp + UiActorQueue
    participant Root as Root Agent (Worker #1)
    participant LC as LifecycleManager + WorktreeManager
    participant DB as SqliteStateStore + WAL
    participant Sub1 as Subagent 1: oauth-impl (WT1)
    participant Sub2 as Subagent 2: refresh-tests (WT2)

    Root->>LC: spawn_agent("oauth-impl", profile="coder", mode="async")
    LC->>LC: attenuate_permissions() + git worktree add -b harness/<sess>/<sub1>
    LC->>DB: create_agent(sub1) + worktrees(wt1, ACTIVE) + AGENT_SPAWNED (fsync) + enqueue(prio=30)

    Root->>LC: spawn_agent("refresh-tests", profile="coder", mode="async")
    LC->>LC: attenuate_permissions() + git worktree add -b harness/<sess>/<sub2>
    LC->>DB: create_agent(sub2) + worktrees(wt2, ACTIVE) + AGENT_SPAWNED (fsync) + enqueue(prio=30)

    Root->>DB: wait_agent([sub1, sub2], ALL) -> add_agent_dependencies() (atomic non-terminal check)
    Root->>DB: save_checkpoint(WAITING_FOR_DEPENDENCIES) + AGENT_BLOCKED (fsync)
    Note over Root: Root moves RUNNING -> BLOCKED & RELEASES Worker #1!

    par Parallel Coding Execution in Isolated Git Worktrees
        Sub1->>DB: Worker claims sub1 -> edits src/oauth.py + src/auth.py in WT1
        Sub2->>DB: Worker claims sub2 -> edits src/auth.py + tests/test_refresh.py in WT2
    end

    Note over Sub1,TUI: Concurrent HITL Serialization via Single UiActorQueue
    Sub1->>TUI: suspend_for_approval(edit_file) -> WAITING_FOR_APPROVAL (Worker exits)
    Sub2->>TUI: suspend_for_approval(edit_file) -> WAITING_FOR_APPROVAL (Worker exits)
    TUI-->>User: Modal #1: [subagent: oauth-impl] (EventBus telemetry buffered!)
    User->>TUI: [a] Approve once -> sub1 wakes at PRIORITY_HITL_RESUME=0
    TUI-->>User: Flushes buffered telemetry -> Modal #2: [subagent: refresh-tests]
    User->>TUI: [a] Approve once -> sub2 wakes at PRIORITY_HITL_RESUME=0

    Sub1->>LC: AGENT_COMPLETED -> finalize_on_complete(wt1): git commit + merge-tree dry-run
    LC->>DB: worktrees(wt1)=READY_FOR_REVIEW; mark_dependency_satisfied(sub1) (sub2 still pending)
    LC-->>TUI: DOMAIN_EVENT_NOTIFICATION (dimmed preview + worktree stats)

    Sub2->>LC: AGENT_COMPLETED -> finalize_on_complete(wt2): git commit + merge-tree dry-run
    LC->>DB: worktrees(wt2)=READY_FOR_REVIEW; mark_dependency_satisfied(sub2) -> ALL satisfied!
    LC->>DB: Root BLOCKED -> READY + AgentRunQueue.enqueue(root)

    Root->>DB: Resumes Phase B (WAITING_FOR_DEPENDENCIES) -> _collect_dependency_summary()
    Root->>LC: merge_worktree(wt1, action="merge") [user approved] -> git merge --no-edit -> MERGED + cleanup
    LC->>DB: WORKTREE_MERGED (fsync) + STM landmark
    Root->>LC: merge_worktree(wt2, action="merge") -> CONFLICT on src/auth.py -> git merge --abort!
    LC->>DB: worktrees(wt2)=CONFLICT (main workspace spotless, branch preserved)
    Root->>LC: merge_worktree(wt2, action="selective", files=["tests/test_refresh.py"])
    LC->>DB: git checkout <branch> -- tests/test_refresh.py -> cleanup -> MERGED + WORKTREE_MERGED (fsync)
```

#### Step-by-Step Lifecycle Table

| Step | Component | Agent State (`CheckpointPhase`) | WAL Landmark Event | SQLite & Queue Changes | UI Experience |
|---|---|---|---|---|---|
| 1 | `LifecycleManager.spawn_subagent()` + `WorktreeManager.provision_worktree()` (×2) | Root: `RUNNING`; `sub1`, `sub2`: `CREATED` → `READY` (`BEFORE_LLM`) | `AGENT_SPAWNED` ×2 (`fsync`) | Validates `depth <= 3`, runs `SubagentStart` hook, runs `attenuate_permissions()` (denies `merge_worktree`, clears `extra_allowed_dirs`). Adds `.harness-lite/worktrees/` to `.git/info/exclude`, creates 2 worktrees & branches `harness/<sess8>/<ag10>` off `HEAD`, inserts `worktrees(ACTIVE)`, `agents`, isolated initial `checkpoints` (task-only, zero parent history), enqueues both at `PRIORITY_ASYNC_SUBAGENT = 30`. *(Note: `spawn_agent` and `wait_agent` are allowed in every mode unless a deny rule blocks them.)* | Spinner shows `Running spawn_agent...`; `/agents` displays tree hierarchy with depth indentation and `wt=...`. |
| 2 | `AgentRuntime._process_pending_tools()` (`wait_agent`) | Root: `RUNNING` → `BLOCKED` (`WAITING_FOR_DEPENDENCIES`) | `AGENT_BLOCKED` (`fsync`) | `store.add_agent_dependencies(root, [sub1, sub2], "ALL")` atomically verifies targets are still non-terminal and inserts 2 rows into `agent_dependencies(satisfied=0)`. Saves `WAITING_FOR_DEPENDENCIES` checkpoint with `awaited_agent_ids=[sub1, sub2]`, transitions root `RUNNING → BLOCKED` (`active_execution_id=NULL`). **Root releases its worker.** | Root pauses cleanly without holding a worker slot while `sub1` and `sub2` occupy bounded worker slots (`max_concurrent=4`). |
| 3 | Parallel Subagent Workers + Concurrent `HITLOrchestrator.suspend_for_approval()` | `sub1`, `sub2`: `READY` → `RUNNING` → `WAITING_FOR_APPROVAL` (`PENDING_TOOL_APPROVAL`) | `AGENT_STARTED` ×2, `TOOL_REQUESTED` ×2 (`fsync`) | Both subagents work inside their own `worktree_path` (jailed by `resolve_safe_path`). When both request approval concurrently, both insert `pending_requests`, transition to `WAITING_FOR_APPROVAL`, **release their workers**, and submit to the single `UiActorQueue`. | `HarnessApp._ui_actor_loop()` presents modals strictly **1-at-a-time**: first `[subagent: oauth-impl (...)]`, then `[subagent: refresh-tests (...)]`. All background `EventBus` telemetry is buffered in `_buffered_telemetry` while `_modal_open=True` and flushed cleanly between modals. |
| 4 | `HITLOrchestrator.resolve_approval()` (×2) → Subagent Execution | `WAITING_FOR_APPROVAL` → `READY` → `RUNNING` | `TOOL_APPROVED` ×2 (`fsync`), `TOOL_COMPLETED` (`fsync`) | Each approval wakes its subagent at `PRIORITY_HITL_RESUME = 0`, verifies & consumes single-use receipt, executes edits/tests strictly inside `wt1`/`wt2`. | User sees smooth interleaved progress indicators without scrambled prompts. |
| 5 | `AgentOrchestrator._post_worker_step()` + `WorktreeManager.finalize_on_complete()` (`sub1`, then `sub2`) | `sub1`, `sub2`: `RUNNING` → `COMPLETED` (`TERMINAL`); Root: `BLOCKED` → `READY` | `AGENT_COMPLETED` ×2 (`fsync`) | For each subagent: commits edits inside its worktree (`git add -A && git commit`), computes `git diff --numstat`, runs read-only `git merge-tree --write-tree HEAD <branch>` (never auto-merges!), updates `worktrees.status = 'READY_FOR_REVIEW'` (or `'CONFLICT'` if `HEAD` diverged), runs `SubagentStop` hook. `mark_dependency_satisfied(sub1)` marks 1/2 satisfied; `mark_dependency_satisfied(sub2)` deletes root's `agent_dependencies` rows, transitions root `BLOCKED → READY`, and enqueues root on `AgentRunQueue`. | `EventBus` delivers `DOMAIN_EVENT_NOTIFICATION` for each child: dimmed 2–3 line summary + worktree stats (`+ins -dels across N file(s)`) + inspect hint `(/agents <id>)`. |
| 6 | Root Resumes Phase B (`WAITING_FOR_DEPENDENCIES`) | Root: `READY` → `RUNNING` (`BEFORE_LLM`) | `AGENT_STARTED` | `_collect_dependency_summary()` reads both subagents' latest assistant text + worktree IDs, statuses, branches, and `diff_stats`, writes `tool_outputs` for `wait_agent`, and enters next LLM turn. | Root inspects both worktree diffs before taking any merge action. |
| 7 | Explicit Merge #1: `merge_worktree(wt1, action="merge")` *(or `/worktrees merge <wt1>`)* | Root: `RUNNING` (after approval) | `TOOL_COMPLETED` (`fsync`), `WORKTREE_MERGED` (`fsync`) | `WorktreeManager.apply_decision(wt1, action="merge")` executes `git merge --no-edit harness/<sess>/<sub1>` → clean merge! Runs `_cleanup_worktree()` (`git worktree remove --force`, `git worktree prune`, `git branch -D`), sets `worktrees(wt1).status = 'MERGED'`, appends `WORKTREE_MERGED` + STM decision landmark. | OAuth changes land cleanly in main workspace; `wt1` pruned. |
| 8 | Conflict Handling & Selective Apply: `merge_worktree(wt2, action="merge")` → `action="selective"` | Root: `RUNNING` → `COMPLETED` (`TERMINAL`) | `TOOL_COMPLETED` (`fsync`), `WORKTREE_MERGED` (`fsync`), `AGENT_COMPLETED` (`fsync`) | Attempting `merge` on `wt2` hits conflict in `src/auth.py` → `WorktreeManager` immediately runs `git merge --abort` (keeping main workspace spotless), marks `worktrees(wt2).status = 'CONFLICT'`, and preserves the branch. Root inspects diff (`action="diff"`) and calls `merge_worktree(wt2, action="selective", files=["tests/test_refresh.py"])`: validates path via `resolve_safe_path()` and `wt2.diff_stats["files"]`, runs `git checkout <branch> -- tests/test_refresh.py`, prunes `wt2`, sets `MERGED`, emits `WORKTREE_MERGED`. | User reviews conflict report without dirty conflict markers in workspace; selective apply imports `tests/test_refresh.py` safely (alternatively `/worktrees discard <wt2>` emits `WORKTREE_DISCARDED`). |

#### Key Architectural Guarantees Exercised
- **Strict Subagent Isolation & Attenuation:** Each coding subagent gets its own `AgentRecord`, `checkpoints` history, `context_window`, `worktree_path`, and attenuated `PermissionScope` (cannot escalate beyond parent, cannot access outside worktree, cannot call `merge_worktree`).
- **Race-Free Dependency Blocking:** `add_agent_dependencies()` checks child states inside the same SQLite transaction as inserting dependency rows, so a fast child completing before the parent suspends never leaves the parent permanently `BLOCKED`.
- **Zero Auto-Merge & Spotless Main Workspace:** `finalize_on_complete()` only commits to the subagent's isolated branch and runs read-only `git merge-tree`. Failed merges immediately execute `git merge --abort` and preserve the branch for `diff`, `selective`, or `discard`.
- **Single-Actor HITL Serialization:** `UiActorQueue` + `_buffered_telemetry` prevent concurrent subagent approval prompts or streaming logs from colliding on the terminal.

---

### Scenario 5: Long Session Hitting Incremental 4-Tier Compaction + Headless CI Mode (`-p --output-format json|ndjson`) & Cancellation/Timeout

This combined operational scenario covers **(A) Context Window Pressure & 4-Tier Incremental Compaction** in a long debugging session, and **(B) Deterministic Headless CI Execution** (`harness-lite -p "Audit auth.py" --output-format ndjson --timeout 60`) with strict auto-deny, cancellation, and timeout exit codes.

#### User Input & Mode
- **Part A (Compaction):** Long interactive debugging session approaching model context limits (`usable_window = context_window - min(16384, max(512, int(0.15 * context_window)))`; thresholds: `prepare=40%`, `compact=25%`, `aggressive=15%`).
- **Part B (Headless CI):** `harness-lite -p "Audit auth.py" --output-format ndjson --timeout 60` (`interactive_mode=False`, default `sandbox="none"`, `permission_mode="auto-edit"`).

#### End-to-End Flow Diagrams

##### Part A: 4-Tier Incremental Compaction State Flow

```mermaid
stateDiagram-v2
    [*] --> Tier0_IDLE: "R > 40% remaining"

    Tier0_IDLE --> Tier1_PREPARING: "40% >= R > 25%<br/>(pre-LLM or maybe_background_prepare)"
    state Tier1_PREPARING {
        [*] --> AsyncTask: "start_background_prepare()"
        AsyncTask --> Harvest: "harvest_ground_truth_landmarks()<br/>(SQLite 9 dimensions)"
        Harvest --> DraftReady: "Cache PreparedCompactionDraft<br/>Emit COMPACTION_BACKGROUND_READY"
    }

    Tier1_PREPARING --> Tier2_COMPACTING: "25% >= R >= 15%<br/>(or manual /compact)"
    state Tier2_COMPACTING {
        [*] --> PromoteDraft: "Reuse PreparedCompactionDraft<br/>if up_to_index matches"
        PromoteDraft --> KeepRecent: "Keep keep_recent_turns=6 verbatim<br/>(preserve tool_call/tool boundary)"
        KeepRecent --> PersistL2: "OnCompaction hook +<br/>WAL CONTEXT_COMPACTED (fsync)"
    }

    Tier2_COMPACTING --> Tier0_IDLE: "Remaining R restored (>40%)"
    Tier2_COMPACTING --> Tier3_AGGRESSIVE: "R < 15%<br/>(sudden huge output)"
    Tier0_IDLE --> Tier3_AGGRESSIVE: "Sudden burst drops R < 15%"

    state Tier3_AGGRESSIVE {
        [*] --> DropMem: "Trim optional MemoryRetriever slice"
        DropMem --> SyncCompact: "Sync compact(aggressive_keep_recent_turns=2)"
        SyncCompact --> ShrinkTools: "_shrink_tool_messages() (>300 chars -> tool_output_id FK)"
        ShrinkTools --> FallbackCheck: "If summarizer fails: degraded=True,<br/>deterministic_excerpt + WARNING telemetry"
        FallbackCheck --> PersistL3: "WAL CONTEXT_COMPACTED (fsync)<br/>before LLM call"
    }

    Tier3_AGGRESSIVE --> Tier0_IDLE: "LLM call fits safely inside usable_window"
```

##### Part B: Headless CI Mode (`-p --output-format ndjson --timeout 60`) & Termination Paths

```mermaid
sequenceDiagram
    autonumber
    participant CI as CI Runner
    participant CLI as cli.py -> HeadlessClient
    participant ENG as HarnessEngine (interactive=False)
    participant HITL as UiActorQueue (_headless_hitl_responder)
    participant RT as AgentRuntime + LifecycleManager

    CI->>CLI: harness-lite -p "Audit auth.py" --output-format ndjson --timeout 60
    CLI-->>CI: stderr [WARN]: sandbox=none host warning (unless -q)
    CLI-->>CI: stderr [WARN]: permission_mode='strict' auto-deny warning (unless -q)
    CLI->>ENG: start() -> subscribe(EventBus) -> submit_user_prompt("Audit auth.py")
    CLI->>ENG: wait_for_root_terminal(timeout_s=60)

    RT->>HITL: Tool requires approval (TOOL_APPROVAL) or ask_user (USER_INPUT)
    HITL-->>RT: Immediate UiResponse(deny / error) -> TOOL_DENIED (zero hang!)
    RT-->>CLI: EventBus -> stdout NDJSON: {"schema_version":1,"type":"event",...}

    alt Normal Completion
        RT->>ENG: AGENT_COMPLETED (fsync)
        CLI->>CLI: stop_bg.set(); await bg tasks; sub.close()
        CLI-->>CI: stdout NDJSON: {"schema_version":1,"type":"summary","status":"completed","exit_code":0,...}
        CLI->>ENG: close() (ZERO events possible after summary!)
        CLI-->>CI: ExitCode.OK (0)
    else Timeout (60s elapsed)
        Note over RT,CLI: ReentrantTimeoutClock expired -> AGENT_FAILED(TIMEOUT) OR wait timeout -> cancel_active_turn()
        CLI-->>CI: stderr: [TIMEOUT] ...
        CLI-->>CI: stdout NDJSON: {"schema_version":1,"type":"summary","status":"timeout","exit_code":124,...}
        CLI->>ENG: close()
        CLI-->>CI: ExitCode.TIMEOUT (124)
    else SIGINT / Cancellation
        CI->>CLI: SIGINT (KeyboardInterrupt / CancelledError)
        CLI->>RT: cancel_active_turn() -> CancelScope.cancel() + shield=True AGENT_CANCELLED
        CLI-->>CI: stdout NDJSON: {"schema_version":1,"type":"summary","status":"cancelled","exit_code":130,...}
        CLI->>ENG: close()
        CLI-->>CI: ExitCode.CANCELLED (130)
    end
```

#### Step-by-Step Lifecycle Table

| Step | Component | Agent State (`CheckpointPhase`) | WAL Landmark Event | SQLite & Queue Changes | UI / CLI Experience |
|---|---|---|---|---|---|
| A1 | `ContextManager.prepare_context()` / `maybe_background_prepare()` ($R \in (25\%, 40\%]$) | `RUNNING` (`BEFORE_LLM`) | — | `IncrementalCompactor.classify_tier()` returns `PREPARING`. `start_background_prepare()` spawns async worker reading `tool_executions`, `tool_outputs`, `agents`, `pending_requests`, and `events` into `LandmarkLedger` (all 9 required dimensions) and caches `PreparedCompactionDraft(up_to_index, ledger)` in RAM. | Emits `COMPACTION_BACKGROUND_STARTED` and `COMPACTION_BACKGROUND_READY` on `EventBus`. Active LLM turn sees **0 ms latency**. |
| A2 | `ContextManager.prepare_context()` ($R \in [15\%, 25\%]$) | `RUNNING` (`BEFORE_LLM`) | `CONTEXT_COMPACTED` (`fsync`) | `IncrementalCompactor.compact(tier=COMPACTING)` reuses cached `PreparedCompactionDraft` (if `up_to_index == split_idx`), ensures no `role="tool"` message is orphaned across the split boundary, keeps `keep_recent_turns=6` verbatim, runs `OnCompaction` hook, appends `CONTEXT_COMPACTED`, mutates `messages[:]` in place, and persists `compaction_state=ledger` in the next `CheckpointRecord`. | Remaining usable context jumps back into `IDLE`; `render_ledger_for_prompt(ledger)` injected as a non-cacheable `SystemBlock`. |
| A3 | `ContextManager.prepare_context()` ($R < 15\%$, Synchronous Pre-LLM Barrier) | `RUNNING` (`BEFORE_LLM`) | `CONTEXT_COMPACTED` (`fsync`) | Drops optional `MemoryRetriever` slice (`memory_text = ""`), runs `compact(tier=AGGRESSIVE)` synchronously with `aggressive_keep_recent_turns=2`, runs `_shrink_tool_messages()` turning tool contents `>300` chars into `[compacted tool result; tool_output_id=<id>] <first_line>...`. If an external summarizer errors/returns invalid JSON, falls back to `degraded=True`, `summary_source="deterministic_excerpt"` preserving 100% of SQLite ground-truth landmarks. | If degraded, publishes `TelemetryEventType.WARNING` (bold yellow `[WARNING]` banner in TUI / `[WARN]` on `stderr` in headless). Next LLM call fits safely inside budget. |
| B1 | `cli.main()` → `HeadlessClient.run_single_shot()` | `CREATED` → `READY` (`BEFORE_LLM`) | `TASK_CREATED` (`fsync`) | Instantiates `HarnessEngine(settings, interactive_mode=False)`. Writes upfront `stderr` warnings for `--sandbox none` and auto-deny permission modes (`strict`/`ask`/`auto-edit`) unless `-q/--quiet`. Starts engine, subscribes to `EventBus`, spawns `_telemetry_consumer()` & `_headless_hitl_responder()`. | `stdout` stays 100% pure machine-readable NDJSON (or single JSON doc for `--output-format json`); warnings go strictly to `stderr`. |
| B2 | `_headless_hitl_responder()` + `HITLOrchestrator` | `RUNNING` → `WAITING_FOR_APPROVAL` → `READY` → `RUNNING` | `TOOL_REQUESTED` (`fsync`), `TOOL_DENIED` (`fsync`) | When any tool needs approval under `strict`/`ask`, `_headless_hitl_responder()` pops `UiRequest` from `UiActorQueue` and responds immediately with `UiResponse(action="deny", reason="Auto-denied in headless mode...")` (or `action="error"` for `ask_user`). `AgentRuntime` records `ToolOutputStatus.DENIED` so the agent never blocks indefinitely. | NDJSON streams `{"schema_version": 1, "type": "event", "event_type": "...", ...}` per telemetry event. |
| B3 | Terminal Outcome: Success (`0`), Timeout (`124`), Cancellation (`130`), or Error (`1`) | `COMPLETED` / `FAILED` / `CANCELLED` (`TERMINAL`) | `AGENT_COMPLETED` / `AGENT_FAILED` / `AGENT_CANCELLED` (`fsync`) | On timeout (`interactive_mode=False`): `AgentRuntime` transitions `RUNNING → FAILED` (`error_code="TIMEOUT"`) or `HeadlessClient` catches `asyncio.TimeoutError` and invokes `cancel_active_turn()`. On `SIGINT`: `LifecycleManager.cancel_agent_tree()` cancels active `anyio.CancelScope`s (aborting HTTP/subprocesses), cancels `PENDING` HITL requests, and transitions agents to `CANCELLED` inside `CancelScope(shield=True)`. `finally:` sets `stop_bg`, awaits bg tasks, closes `sub`, fetches `get_cost_summary()`, emits terminal `summary`, sets `_summary_emitted = True`, then calls `engine.close()`. | `stdout` emits deterministic `{"schema_version": 1, "type": "summary", "status": "...", "exit_code": 0|1|124|130, "session_id": "...", "final_output": "...", "error": ..., "cost": {...}}` with **zero post-summary events**. Process exits with exact `ExitCode` (`0`, `1`, `2`, `124`, or `130`). *(In interactive TUI, timeout transitions to `PAUSED` and opens `TimeoutExtendModal` instead of failing.)* |

#### Key Architectural Guarantees Exercised
- **Ground-Truth Non-Destructive Compaction:** `harvest_ground_truth_landmarks()` reads directly from SQLite (`tool_executions`, `tool_outputs`, `agents`, `pending_requests`, `events`) before any optional LLM summarizer runs, merging LLM output strictly additively so modified files, errors, decisions, and FK pointers can **never** be lost—even on degraded fallback.
- **Deterministic CI Output Contract:** `HeadlessClient._emit_terminal_summary()` runs after stopping background subscribers and **before** `engine.close()`, flipping `_summary_emitted = True` so teardown events can never corrupt JSON/NDJSON stdout. Fatal `[ERROR]` messages on `stderr` are never silenced by `--quiet`.
- **Shielded Cancellation Cleanup:** `AgentRuntime` executes cancellation transitions inside `anyio.CancelScope(shield=True)` so an outer cancellation never aborts the final SQLite/WAL `AGENT_CANCELLED` commit.

---

## 3. Side-by-Side Comparison Matrix

| Dimension | Scenario 1: Read-Only Q&A | Scenario 2: Code Edit + Shell Test | Scenario 3: `ask_user` Across Restart | Scenario 4: Parallel Worktree Subagents | Scenario 5: 4-Tier Compaction + Headless CI |
|---|---|---|---|---|---|
| **Client & Mode** | `HarnessApp` (TUI, `ask` vs `strict`) | `HarnessApp` (TUI, `ask`, `vimdiff`) | `HarnessApp` (TUI Day 1 → `--resume` Day 2) | `HarnessApp` (TUI, Git worktrees enabled) | Part A: TUI long run; Part B: `HeadlessClient` (`-p --output-format ndjson --timeout 60`) |
| **Agent States Visited** | `CREATED → READY → RUNNING → COMPLETED` *(+ `WAITING_FOR_APPROVAL` in `strict`)* | `READY → RUNNING → WAITING_FOR_APPROVAL → READY → RUNNING` (×2) `→ COMPLETED` | `READY → RUNNING → WAITING_FOR_INPUT` *(restart)* `→ READY → RUNNING → COMPLETED` | Root: `READY → RUNNING → BLOCKED → READY → RUNNING → COMPLETED`; Children: `CREATED → READY → RUNNING → WAITING_FOR_APPROVAL → READY → RUNNING → COMPLETED` | Part A: `RUNNING` (compacts in-place); Part B: `READY → RUNNING → [WAITING_FOR_APPROVAL → READY → RUNNING] → COMPLETED \| FAILED \| CANCELLED` |
| **Checkpoint Phases** | `BEFORE_LLM`, `READY_TO_EXECUTE_TOOL`, `AFTER_TOOL`, `TERMINAL` | `BEFORE_LLM`, `READY_TO_EXECUTE_TOOL`, `PENDING_TOOL_APPROVAL` (×2), `AFTER_TOOL`, `TERMINAL` | `BEFORE_LLM`, `WAITING_FOR_USER_INPUT`, `BEFORE_LLM`, `TERMINAL` | Root: `WAITING_FOR_DEPENDENCIES`, `BEFORE_LLM`, `AFTER_TOOL`, `TERMINAL`; Children: `BEFORE_LLM`, `PENDING_TOOL_APPROVAL`, `TERMINAL` | Part A: `BEFORE_LLM` (`compaction_state = LandmarkLedger`); Part B: `BEFORE_LLM`, `PENDING_TOOL_APPROVAL`, `TERMINAL` |
| **Worker Release Points (`active_worker_count → 0`)** | After `AGENT_COMPLETED` *(and on `WAITING_FOR_APPROVAL` in `strict`)* | Immediately on both `WAITING_FOR_APPROVAL` suspensions (`edit_file` & `shell`) and on `COMPLETED` | Immediately on `WAITING_FOR_INPUT` (survives full process exit) and on `COMPLETED` | Root releases on `BLOCKED` (`wait_agent`); subagents release on every `WAITING_FOR_APPROVAL` and `COMPLETED` | Headless auto-denies release & re-queue cleanly; timeout/cancel aborts via `CancelScope` |
| **WAL Landmark Events (`fsync`)** | `TASK_CREATED`, `MODEL_RESPONSE`, `TOOL_COMPLETED`, `AGENT_COMPLETED` | `TASK_CREATED`, `MODEL_RESPONSE`, `TOOL_REQUESTED` (×2), `TOOL_APPROVED` (×2), `TOOL_COMPLETED` (×2), `AGENT_COMPLETED` | `TASK_CREATED`, `MODEL_RESPONSE`, `USER_INPUT_REQUIRED`, *(restart)*, `USER_INPUT_RECEIVED`, `AGENT_COMPLETED` | `AGENT_SPAWNED` (×2), `AGENT_BLOCKED`, `TOOL_REQUESTED`/`TOOL_APPROVED`, `AGENT_COMPLETED` (×2), `WORKTREE_MERGED` (×2) | Part A: `CONTEXT_COMPACTED`; Part B: `TASK_CREATED`, `TOOL_REQUESTED`, `TOOL_DENIED`, `AGENT_COMPLETED` / `AGENT_FAILED` / `AGENT_CANCELLED` |
| **Key SQLite Tables Touched** | `sessions`, `agents`, `events`, `durable_queue_messages`, `checkpoints`, `tool_outputs`, `checkpoint_tool_output_refs`, `tool_executions`, `idempotency_keys`, `memory_items`, `memory_fts` | + `pending_requests` (`binding_fingerprint`, `consumed_at`), `tool_executions.diff_preview` | + `wal_page_table`, `pending_requests` (`USER_INPUT`, `PENDING → ANSWERED`), STM→MTM promotion in `memory_items` | + `agent_dependencies`, `worktrees` (`ACTIVE → READY_FOR_REVIEW → CONFLICT/MERGED`) | Part A: `checkpoints.compaction_state_json` + all landmark source tables; Part B: `pending_requests` (`DENIED`), `agents.error_code` |
| **Queue & HITL Routing** | `PRIORITY_ROOT (10)`; `EventBus` streaming; no modal in `ask` | `UiActorQueue` (`TOOL_APPROVAL`, prio 2); resumes at `PRIORITY_HITL_RESUME (0)` | Re-emitted via `reemit_pending_requests()` → `UiActorQueue` (`USER_INPUT`); wakes at `PRIORITY_HITL_RESUME (0)` | Subagents spawn at `PRIORITY_ASYNC_SUBAGENT (30)`; concurrent HITL serialized 1-at-a-time; wakes at `PRIORITY_HITL_RESUME (0)` | Headless `_headless_hitl_responder()` auto-denies `UiActorQueue`; `EventBus` streams NDJSON |
| **Primary Guarantees Exercised** | `tool_outputs` FK separation; targeted `MemoryRetriever` cap/cutoff; non-blocking `MemoryConsolidator` | Pre-approval in-memory diff + `vimdiff`; single-use cryptographic `ToolCallBinding`; idempotent multi-tool resume | Indefinite checkpointed wait across restarts; `StartupRecoveryManager` + `reemit_pending_requests()`; sync STM decision capture | Worktree & permission isolation; atomic race-free `agent_dependencies`; conflict-safe `git merge --abort` + `selective` apply | 4-tier non-destructive `LandmarkLedger` + degraded fallback warning; pure JSON/NDJSON summary contract; exit codes `0`/`1`/`2`/`124`/`130` |
