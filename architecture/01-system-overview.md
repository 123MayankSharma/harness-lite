# 01 — System Overview & Component Topology

## 1. High-Level Composition

`harness-lite` is an **event-driven, checkpoint-resumable coding agent harness** composed of independent, protocol-bounded subsystems coordinated through a durable event log and materialized state store.

### Structural Composition (`Harness`)

```text
Harness
├── Client (HarnessApp | HeadlessClient)              # Single-owner UI / CLI input & rendering
├── HarnessEngine                                     # Pure async engine (zero terminal I/O)
│   ├── AgentOrchestrator
│   │   ├── Scheduler                                 # Consumes DurableQueue → feeds AgentRunQueue
│   │   ├── LifecycleManager                          # Enforces state machine & subagent lifecycle
│   │   ├── WorktreeManager                           # Isolated Git worktrees for coding subagents
│   │   ├── AgentRuntime (per runnable worker)
│   │   │   ├── IsolatedAgentContext                  # Scoped window, cwd, permissions, checkpoint
│   │   │   └── ReActLoop                             # Construct context → LLM → tools → checkpoint
│   │   ├── PermissionManager                         # Intercepts every tool call; single-use binding
│   │   └── ToolExecutor                              # Pydantic boundary, built-ins, MCP, sandboxes
│   ├── HITLOrchestrator                              # Indefinite waits, single UI actor queue
│   ├── ContextManager                                # Slot budgets + context window provenance
│   │   └── IncrementalCompactor                      # 4-tier (>40 / 40-25 / 25-15 / <15%) landmark compactor
│   ├── MemoryManager
│   │   ├── ShortTermMemory                           # In-memory cache + durable session state
│   │   ├── MediumTermMemory                          # Project-level durable store + AGENTS.md
│   │   ├── LongTermMemory                            # Cross-project user preferences & workflows
│   │   ├── MemoryConsolidator                        # Asynchronous background consolidation worker
│   │   └── MemoryRetriever                           # Precise, budgeted FTS5 + metadata retrieval
│   ├── ProviderRegistry & ModelCatalog               # Anthropic, OpenAI, OpenAI-compat, models.json
│   ├── QueueLayer
│   │   ├── DurableQueueAdapter                       # Pluggable: Redis Streams | SQLite | In-Memory
│   │   └── AgentRunQueue                             # In-memory async priority queue for READY agents
│   └── DurableEventStore
│       ├── PageTableWAL                              # Append-only binary WAL + page directory (SoT)
│       └── SqliteStateStore                          # Materialized agents, checkpoints, tool_outputs,
│                                                     # events index, pending_requests, idempotency_keys
```

---

## 2. System Architecture Diagram

```mermaid
flowchart TB
    subgraph Clients["Frontend Clients (Single-Owner UI / CLI)"]
        TUI["Textual TUI Client<br/>(Interactive REPL, Modals, Fuzzy Complete)"]
        CLI["Headless CLI Client (-p)<br/>(text / json / ndjson)"]
    end

    subgraph Boundary["Engine ↔ Client Protocol"]
        EB["Ephemeral Telemetry Stream<br/>(Token deltas, spinners, state updates)"]
        UIQ["Single HITL UiRequest Queue<br/>(Approvals, ask_user, cancel, timeout)"]
    end

    subgraph Engine["HarnessEngine (Pure Async Core)"]
        ORCH["AgentOrchestrator<br/>(Scheduler + LifecycleManager)"]
        RUNQ["In-Memory Async<br/>AgentRunQueue"]
        RT["AgentRuntime Workers<br/>(Isolated Context + ReAct Loop)"]
        PERM["PermissionManager<br/>(Exact Per-Call Binding)"]
        TOOL["ToolExecutor<br/>(Built-ins + MCP + Sandbox + Worktrees)"]
        HITL["HITLOrchestrator<br/>(Suspend / Persist / Resume)"]
        CTX["ContextManager<br/>(Token Budgets + 4-Tier Compactor)"]
        MEM["MemoryManager<br/>(STM / MTM / LTM + Async Consolidator)"]
        PROV["Provider Registry &<br/>Dynamic Model Catalog"]
    end

    subgraph Durability["Durable Event & State Backbone"]
        DQUEUE["DurableQueueAdapter<br/>(Redis Streams | SQLite | In-Memory)"]
        WAL["Page-Table WAL<br/>(Append-Only Source of Truth)"]
        SQLITE[("SQLite Materialized Store<br/>agents · checkpoints · tool_outputs<br/>events · pending_requests · memory")]
    end

    TUI <--> EB
    TUI <--> UIQ
    CLI <--> EB
    CLI <--> UIQ

    ORCH <--> DQUEUE
    ORCH --> RUNQ
    RUNQ --> RT
    RT <--> CTX
    RT <--> MEM
    RT <--> PROV
    RT --> PERM
    PERM --> TOOL
    PERM --> HITL
    RT --> HITL
    HITL <--> UIQ
    HITL --> DQUEUE
    RT --> DQUEUE
    TOOL --> DQUEUE

    DQUEUE -.->|"Append landmark events"| WAL
    ORCH --> WAL
    WAL -->|"Idempotent projection"| SQLITE
    RT <--> SQLITE
    MEM <--> SQLITE
    CTX <--> SQLITE
```

---

## 3. Core Design Invariants

### 3.1 Strict Separation of Responsibilities
| Subsystem | Owns | Must NEVER Own |
|---|---|---|
| `AgentRuntime` | Running one ReAct step for one `READY` agent from a checkpoint | Terminal printing, lock acquisition across HITL prompts, direct raw disk log mutation |
| `PermissionManager` | Policy evaluation, single-use call binding, approval verification | Executing tool side effects or rendering approval prompts |
| `ToolExecutor` | Validating tool args, sandboxed/MCP execution, writing `tool_outputs` | Deciding whether a tool call is permitted |
| `AgentOrchestrator` | State transitions, subagent spawning, worktree provisioning, worker scheduling | Prompt construction or LLM streaming details |
| `HITLOrchestrator` | Persisting pending user requests, suspending/resuming agents, serializing `UiRequest`s | Tool execution or policy decisions |
| `ContextManager` | Token budgets, prompt assembly, 4-tier incremental compaction | Long-term cross-project memory consolidation |
| `MemoryManager` | STM/MTM/LTM storage, sync landmark writes, async consolidation, targeted retrieval | Raw turn-by-turn conversation transcript management |
| `DurableEventStore` | Page-Table WAL writes, CRC verification, crash replay, SQLite projection | Business policy logic or UI formatting |
| `HarnessApp` / `HeadlessClient` | Rendering, keyboard input, fuzzy completion, modals, stdout/stderr formatting | Direct SQLite writes or bypassing `HarnessEngine` commands |

### 3.2 Worker Release on Wait (Zero Held Workers)
Whenever an agent blocks on **human approval** (`WAITING_FOR_APPROVAL`), **human input** (`WAITING_FOR_INPUT`), or **child tasks** (`BLOCKED`):
1. The runtime writes a durable checkpoint and emits the domain event to the WAL.
2. The state machine transitions out of `RUNNING`.
3. **The async worker exits immediately and returns its concurrency slot to the pool.**
4. When the external stimulus arrives (`TOOL_APPROVED`, `TOOL_DENIED`, `USER_INPUT_RECEIVED`, or child `AGENT_COMPLETED`), the orchestrator transitions the agent to `READY` and schedules a fresh worker to resume from the checkpoint.

This guarantees that waiting 5 seconds or 5 days consumes **zero active worker coroutines**, eliminates deadlocks when subagents wait on humans or other subagents, and makes process restart recovery identical to normal resumption.

### 3.3 Structured Concurrency & Cancellation
- All background loops (durable queue consumer, scheduler workers, async memory consolidator, background compaction preparer, MCP connections) run inside structured `anyio` task groups (`anyio.create_task_group()`).
- Cancellation uses native `anyio.CancelScope` / `asyncio.CancelledError` (`BaseException`), ensuring HTTP streams, database waits, and subprocess process groups terminate cleanly without leaked tasks.

### 3.4 Dual Storage Modes
- **Persistent Mode (Default):** Data stored under `~/.harness-lite/` (or `$HARNESS_HOME`) and `<workspace>/.harness-lite/`. Page-Table WAL segments + SQLite database (`WAL` journal mode, `foreign_keys=ON`).
- **Ephemeral Mode (`--in-memory`):** Uses `sqlite3` `:memory:` + RAM-backed `InMemoryPageTableWAL` + `InMemoryQueueAdapter`. Full sessions, subagents, compaction, `/cost`, and `/agents <id>` work identically with **zero disk writes**.

---

## 4. Repository Package Structure

```text
harness-lite/
├── pyproject.toml                       # uv / hatchling, Python >=3.11, textual, pydantic, aiosqlite, anyio, httpx, redis (optional)
├── architecture/                        # This architecture specification suite
├── src/harness_lite/
│   ├── __init__.py
│   ├── cli.py                           # CLI entrypoint (interactive Textual vs headless -p)
│   ├── config/
│   │   ├── settings.py                  # Layered config precedence (defaults < user < project < env < CLI)
│   │   ├── models_catalog.py            # Dynamic models.json discovery + strict credential isolation
│   │   └── agents_md.py                 # Hierarchical AGENTS.md loader (global, root, lazy subdirs)
│   ├── domain/
│   │   ├── states.py                    # AgentState enum & transition matrix
│   │   ├── events.py                    # Typed EventEnvelope + all 16 core events + UI telemetry events
│   │   ├── models.py                    # AgentRecord, Checkpoint, ToolCallBinding, PendingRequest, MemoryItem
│   │   └── errors.py                    # Structured error hierarchy & exit-code mapping
│   ├── storage/
│   │   ├── wal.py                       # Page-Table WAL (64 KiB pages, CRC32C, segment rollover, crash recovery)
│   │   ├── sqlite_store.py              # Async SQLite materialized state store + migrations
│   │   ├── idempotency.py               # (request_id, execution_id) deduplication & fencing ledger
│   │   └── projections.py               # Deterministic WAL → SQLite event projector
│   ├── queue/
│   │   ├── base.py                      # DurableQueueAdapter protocol + QueueMessage envelope
│   │   ├── sqlite_adapter.py            # Zero-dependency SQLite durable queue adapter (default)
│   │   ├── redis_adapter.py             # Redis Streams durable queue adapter (consumer groups, XAUTOCLAIM)
│   │   ├── memory_adapter.py            # In-memory durable queue adapter (--in-memory & tests)
│   │   ├── outbox.py                    # WAL-first relay from events to the durable queue
│   │   ├── event_bus.py                 # Bounded in-memory telemetry fan-out to UI subscribers
│   │   └── run_queue.py                 # In-memory priority queue for READY agents
│   ├── runtime/
│   │   ├── state_machine.py             # Guarded atomic state transitions with optimistic version checks
│   │   ├── agent_runtime.py             # IsolatedAgentContext + ReAct execution loop
│   │   ├── providers/                   # Anthropic, OpenAI, OpenAI-compat streaming adapters
│   │   └── hooks.py                     # PreToolUse, PostToolUse, SubagentStart, SubagentStop, OnCompaction
│   ├── permissions/
│   │   ├── manager.py                   # PermissionManager, single-use call binding, policy engine
│   │   └── path_guard.py                # Symlink-safe workspace + worktree boundary resolver
│   ├── tools/
│   │   ├── registry.py                  # Typed tool registry + single Pydantic validation/coercion boundary
│   │   ├── executor.py                  # Idempotent ToolExecutor + output truncation + tool_outputs FK writer
│   │   ├── builtins.py                  # read_file, write_file, edit_file, glob, grep, shell, ask_user, subagent tools
│   │   ├── diff.py                      # Unified diff generator + vimdiff integration
│   │   ├── mcp_client.py                # stdio, Streamable HTTP, SSE MCP client
│   │   └── sandboxes/                   # none, docker, microvm (firecracker / e2b / custom)
│   ├── orchestrator/
│   │   ├── orchestrator.py              # AgentOrchestrator wiring scheduler, lifecycle, workers
│   │   ├── scheduler.py                 # Durable queue consumer → state projection → AgentRunQueue feeder
│   │   ├── lifecycle.py                 # Subagent spawn/wait/cancel, profiles, dependency DAG
│   │   └── worktree.py                  # Git worktree isolation, diffing, conflict check, explicit merge
│   ├── hitl/
│   │   ├── orchestrator.py              # HITLOrchestrator (suspend, persist, resolve, resume)
│   │   └── protocol.py                  # Typed UiRequest / UiResponse + central UI actor queue
│   ├── context/
│   │   ├── manager.py                   # Token budgeting, prompt caching tags, context assembly
│   │   └── compactor.py                 # 4-tier incremental landmark-preserving compactor
│   ├── memory/
│   │   ├── manager.py                   # Three-tier MemoryManager facade (STM / MTM / LTM)
│   │   ├── stores.py                    # Tier-specific persistence & sync landmark writer
│   │   ├── consolidator.py              # Async background memory consolidation worker
│   │   └── retriever.py                 # Precise FTS5 + metadata + budget-capped retriever
│   ├── observability/
│   │   ├── logging.py                   # Structured JSONL logs with secret redaction
│   │   └── inspector.py                 # Session diagnostics and debug bundle export
│   ├── engine.py                        # HarnessEngine facade combining all subsystems
│   └── ui/
│       ├── autocomplete.py              # Fuzzy @file and /command completion
│       ├── textual_app/                 # Single-owner Textual TUI (app, modals, slash commands)
│       └── headless.py                  # Headless single-shot (-p) client (text / json / ndjson)
└── tests/
    ├── unit/                            # Per-subsystem tests, including crash recovery and worktrees
    └── integration/                     # Engine, HITL, TUI and headless end-to-end tests
```
