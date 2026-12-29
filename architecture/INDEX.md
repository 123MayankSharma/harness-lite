# `harness-lite` v2 — Core Architecture Index

> **Status:** Design Baseline (Event-Driven Checkpointable Agent Harness)  
> **Tech Stack:** Python 3.11+ (`uv`), SQLite (WAL mode + FTS5), Page-Table Binary WAL, Pluggable Queue Adapter (Redis Streams / SQLite Durable Queue / In-Memory), Textual CLI Framework, Pydantic v2, `anyio` Structured Concurrency.

---

## 1. Document Map

| # | Document | Component & Scope |
|---|---|---|
| 00 | [INDEX.md](./INDEX.md) | Master map, design principles, `handoff.md` reconciliation, and phased build plan |
| 01 | [01-system-overview.md](./01-system-overview.md) | `Harness` top-level composition, Engine ↔ Client boundary, package structure, and non-negotiable invariants |
| 02 | [02-agent-state-machine-and-runtime.md](./02-agent-state-machine-and-runtime.md) | Checkpointable Agent State Machine, ReAct execution loop, isolated per-agent context, provider/catalog layer |
| 03 | [03-event-system-and-queue-architecture.md](./03-event-system-and-queue-architecture.md) | Domain vs telemetry events, pluggable `DurableQueueAdapter` (Redis Streams / SQLite / In-Memory), in-memory `AgentRunQueue`, idempotency |
| 04 | [04-wal-and-persistence.md](./04-wal-and-persistence.md) | Page-Table WAL binary format, fsync policy, crash replay, complete SQLite DDL (`agents`, `checkpoints`, `tool_outputs`, `pending_requests`, etc.) |
| 05 | [05-tool-execution-and-permissions.md](./05-tool-execution-and-permissions.md) | `PermissionManager` (exact per-call cryptographic/tuple binding), `ToolExecutor`, Pydantic boundary, sandboxes, MCP, hooks |
| 06 | [06-orchestrator-and-subagents.md](./06-orchestrator-and-subagents.md) | `AgentOrchestrator`, `Scheduler`, `LifecycleManager`, subagent profiles/dependencies, Git Worktree isolation & merge workflow |
| 07 | [07-hitl-orchestrator.md](./07-hitl-orchestrator.md) | Indefinite checkpointed HITL waits (`WAITING_FOR_INPUT`, `WAITING_FOR_APPROVAL`), single UI actor queue, `Ctrl+C` & timeout semantics |
| 08 | [08-context-and-compaction.md](./08-context-and-compaction.md) | Token budgeting, 4-tier incremental compaction (`>40%`, `40–25%`, `25–15%`, `<15%` remaining), landmark preservation, degraded-summary honesty |
| 09 | [09-three-tier-memory.md](./09-three-tier-memory.md) | Short/Medium/Long-term memory separate from conversation history, sync landmark persistence, async consolidation, precise retrieval |
| 10 | [10-textual-cli-and-headless-ui.md](./10-textual-cli-and-headless-ui.md) | Single-owner Textual TUI, fuzzy `@file` & `/command` completion, modal serialization, slash commands, Headless `-p` CLI contract |
| 11 | [11-end-to-end-flows-and-recovery.md](./11-end-to-end-flows-and-recovery.md) | Sequence traces for approvals, indefinite waits across restarts, worktree merges, mid-execution crash recovery, and compaction |
| 12 | [PHASES.md](./PHASES.md) | 7-phase implementation plan, adversarial review gates, attack vectors, and live review sign-off log |
| 13 | [BUILD-PLAN.md](../BUILD-PLAN.md) | Every feature in build order, including those added after Phase 7, mapped to commits and tests |

---

## 2. Core Architectural Principles

1. **Agents Are Resumable State Machines:** An agent is never just a fragile in-memory coroutine loop. Every meaningful transition persists a checkpoint and domain event so workers can be released during waits (approvals, user input, blocked dependencies) and resumed deterministically—even after a full process restart.
2. **Page-Table WAL Is the Append-Only Source of Truth; SQLite Is Materialized State:** Landmark events and transitions are appended to a checksummed, page-indexed Write-Ahead Log (`WAL`), then projected idempotently into SQLite relational tables (`agents`, `checkpoints`, `events`, `pending_requests`, `tool_outputs`, `memory_items`).
3. **Every Failable Step Is Idempotent:** Every command, event handler, approval resolution, tool execution, and checkpoint commit carries a `(request_id, execution_id)` pair plus optimistic state version checks so retries and crash replays never duplicate side effects.
4. **Strict Single-Call Approval Binding:** Every tool call is intercepted by `PermissionManager` and bound to `(agent_id, session_id, tool_name, arguments, args_sha256, working_directory, request_id, checkpoint_id)`. A user approval applies strictly to that single tool invocation.
5. **Pluggable Two-Tier Queuing:** Durable event delivery sits behind a clean `DurableQueueAdapter` interface (Redis Streams for distributed/multi-process durability, SQLite Durable Queue for zero-dependency single-machine CLI, In-Memory for `--in-memory`/tests), while an in-memory `AgentRunQueue` schedules `READY` agents onto bounded async workers.
6. **Memory Is Separate From Conversation History:** Conversation history is the raw turn transcript; memory is curated, tiered (`short`, `medium`, `long`) knowledge persisted synchronously on landmarks, consolidated asynchronously, and retrieved selectively under strict token budgets.
7. **Single-Owner UI & Strict Engine Decoupling:** `HarnessEngine` owns zero terminal I/O. Both the Textual TUI and the Headless CLI (`-p`) subscribe to the same typed event stream and answer serialized `UiRequest` prompts through one central UI actor queue.

---

## 3. Reconciliation With `handoff.md` (v1 Product Spec → v2 Architecture)

`handoff.md` captures all battle-tested product/UX behaviors from v1. Where the v2 architecture intentionally evolves or tightens v1 rules, the resolution is explicitly defined below:

| Area | `handoff.md` (v1 Contract) | v2 Architecture Specification | Resolution in v2 |
|---|---|---|---|
| **Agent States** | `QUEUED → STARTING → RUNNING ↔ WAITING_TOOL → CANCELLING → COMPLETED\|FAILED\|CANCELLED\|TIMED_OUT` | `CREATED`, `READY`, `RUNNING`, `WAITING_FOR_APPROVAL`, `WAITING_FOR_INPUT`, `PAUSED`, `BLOCKED`, `COMPLETED`, `FAILED`, `CANCELLED` | Adopt the v2 checkpointable state machine as canonical. `COMPLETED` is added explicitly as the success terminal state (matching `AGENT_COMPLETED`). Timeouts transition to `PAUSED` (interactive extend prompt) or `FAILED(reason="TIMEOUT")` (headless exit `124`). |
| **Compaction** | Manual `/compact` only; auto-compaction deferred | 4-tier incremental compaction (`>40%`, `40–25%`, `25–15%`, `<15%` remaining) preserving landmarks | Implement incremental 4-tier compaction as first-class (configurable on/off via config flag, enabled by default), retain manual `/compact`, and preserve v1's non-destructive storage & degraded-summary yellow-warning honesty. |
| **Tool Approvals** | `ask` / `auto-edit` / `full-auto` modes + `[s] Allow in session` | Ask before commands by default; every approval applies strictly to that specific tool call | Default policy is `auto-edit`: reads, edits and agent spawning are allowed, while shell, MCP and worktree merges ask. Single approvals are cryptographically/tuple-bound to one `request_id` and NEVER broaden automatically. Configurable `allow`/`deny` policy rules (`config.toml`) and explicit policy profiles (`strict`, `ask`, `auto-edit`, `full-auto`) remain supported as separate policy-layer rules, never conflated with per-call approval tokens. |
| **Persistence** | SQLite + JSONL logs | Page-Table WAL (source of truth) + SQLite (`agents`, `checkpoints`, `tool_outputs`, `pending_requests`) | Page-Table WAL replaces ad-hoc JSONL as the canonical append-only log (with a fast JSONL export/view for `/agents <id>` inspection). SQLite stores materialized relational state + separate `tool_outputs` table referenced by FK. `--in-memory` uses `:memory:` SQLite + RAM WAL with zero disk writes. |
| **Subagent Edits** | Shared workspace with path checks | Isolated Git worktrees per code-modifying subagent; parent/user decides merge | Code-modifying subagents run in dedicated `git worktree` directories; read-only subagents (e.g., `explorer`) share the repo read-only. Merges are always explicit decisions by the parent agent or user. |
| **Queue Transport** | Direct in-process asyncio calls | Durable queue (Redis Streams) + in-memory scheduler queue, behind plug-and-play adapter | Define `DurableQueueAdapter` protocol with three first-class adapters: `RedisStreamsQueueAdapter`, `SqliteDurableQueueAdapter` (default zero-setup CLI mode), and `InMemoryQueueAdapter`. |
| **TUI & UX** | Single-owner Textual TUI, fuzzy `@file`/`/cmd`, spinners/timers, single UI actor queue, headless `-p` | Python + SQLite + Textual CLI | Fully preserved and natively built on Textual from day one. |

---

## 4. Phased Build Roadmap

| Phase | Milestone | Key Deliverables |
|---|---|---|
| **Phase 1** | Foundation & Persistence | `uv` project setup, Pydantic models, Page-Table WAL engine, SQLite schema + migrations, idempotency ledger, `--in-memory` mode |
| **Phase 2** | Event Bus & Pluggable Queues | `EventEnvelope`, `DurableQueueAdapter` (`SqliteDurableQueueAdapter`, `RedisStreamsQueueAdapter`, `InMemoryQueueAdapter`), `AgentRunQueue` |
| **Phase 3** | State Machine, Runtime & Providers | `AgentStateMachine`, `AgentRuntime` ReAct loop, checkpoint save/resume, Anthropic/OpenAI/OpenAI-compat streaming, dynamic `models.json` catalog |
| **Phase 4** | Permissions, Tools & Sandboxes | `PermissionManager` (exact per-call binding), `ToolExecutor` + Pydantic validation, built-in tools, `tool_outputs` storage, diff preview, sandboxes, MCP, hooks |
| **Phase 5** | Context Compaction & 3-Tier Memory | `ContextManager` + 4-tier incremental landmark-preserving compactor; `MemoryManager` (STM/MTM/LTM), sync landmark writer, async consolidator, FTS5 retriever |
| **Phase 6** | Orchestrator, Subagents & Worktrees | `AgentOrchestrator`, `Scheduler`, `LifecycleManager`, subagent profiles, `BLOCKED` dependency resolution, `WorktreeManager` + explicit merge flow |
| **Phase 7** | HITL, Textual TUI & Headless CLI | `HITLOrchestrator`, single UI actor queue, full Textual `HarnessApp` (composer, fuzzy autocomplete, modals, slash commands), Headless `-p` (`text`/`json`/`ndjson`) |
