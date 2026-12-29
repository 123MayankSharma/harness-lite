# `harness-lite` v2 — Phased Implementation & Adversarial Review Plan

> **Purpose:** Splits the full construction of `harness-lite` v2 into **7 sequential, testable phases**. Each phase ends with a mandatory **Adversarial Review Gate** (red-team audit + targeted failure/attack tests + fixes) recorded directly in this document before advancing to the next phase.

---

## Governance & Adversarial Review Protocol

Every phase MUST pass all four gates before the next phase begins:

1. **Build Gate:** All deliverables for the phase are implemented cleanly with full type annotations, zero placeholder stubs on critical paths, and strict adherence to [architecture/INDEX.md](./INDEX.md) and [handoff.md](../handoff.md).
2. **Verification Gate:** Unit and integration tests for the phase pass (`pytest`) with zero lint/syntax errors.
3. **Adversarial Review Gate (Red-Team Audit):** Actively attempt to break the newly built subsystem against concrete attack/failure vectors (crash injection, race conditions, replay/idempotency abuse, security/path escapes, resource leaks, UX regressions).
4. **Remediation & Sign-Off Gate:** Every finding (severity `CRITICAL` / `HIGH` / `MEDIUM`) is fixed in code, locked down with an automated regression test, re-verified via `pytest`, and logged in the **Adversarial Review Log** section below.

---

## Phase Overview

| Phase | Name | Primary Subsystems | Status |
|---|---|---|---|
| **Phase 1** | Foundation, Domain Models, Page-Table WAL & SQLite Store | `domain/`, `storage/wal.py`, `storage/sqlite_store.py`, `storage/idempotency.py`, `storage/projections.py` | ✅ Complete |
| **Phase 2** | Event Bus, Pluggable Durable Queues & In-Memory Run Queue | `queue/base.py`, `queue/sqlite_adapter.py`, `queue/redis_adapter.py`, `queue/memory_adapter.py`, `queue/run_queue.py`, `queue/event_bus.py`, `queue/outbox.py` | ✅ Complete |
| **Phase 3** | Config, Dynamic Model Catalog, Providers, State Machine & Runtime | `config/`, `runtime/providers/`, `runtime/state_machine.py`, `runtime/agent_runtime.py` | ✅ Complete |
| **Phase 4** | Permissions (Single-Call Binding), Tools, Sandboxes, Hooks & MCP | `permissions/`, `runtime/hooks.py`, `tools/` (registry, executor, builtins, diff, sandboxes, mcp) | ✅ Complete |
| **Phase 5** | Context Management (4-Tier Compaction) & Three-Tier Memory | `context/`, `memory/` (STM, MTM, LTM, sync landmarks, async consolidator, precise retriever) | ✅ Complete |
| **Phase 6** | AgentOrchestrator, Scheduler, Subagents & Git Worktrees | `orchestrator/` (worktree, lifecycle, scheduler, orchestrator) | ✅ Complete |
| **Phase 7** | HITL Orchestrator, Engine, Textual TUI, Headless CLI & E2E | `hitl/`, `engine.py`, `ui/textual_app/`, `ui/headless.py`, `cli.py` | ✅ Complete |

---

Features added after Phase 7 are listed in [BUILD-PLAN.md](../BUILD-PLAN.md). Test counts in the review log below are from when each phase finished.

---

## Detailed Phase Specifications

### Phase 1 — Foundation, Domain Models, Page-Table WAL & SQLite Store
- **Scope:**
  - `pyproject.toml` (`uv`/hatchling, Python 3.11+, `pydantic`, `aiosqlite`, `anyio`, `httpx`, `textual`, `rich`, optional `redis`, dev `pytest`, `pytest-asyncio`).
  - `domain/states.py`, `domain/events.py`, `domain/models.py`, `domain/errors.py`: 10-state machine (`CREATED`, `READY`, `RUNNING`, `WAITING_FOR_APPROVAL`, `WAITING_FOR_INPUT`, `PAUSED`, `BLOCKED`, `COMPLETED`, `FAILED`, `CANCELLED`), all 16 core events + supporting events, `ToolCallBinding` with SHA-256 fingerprint, `Checkpoint`, `PendingRequest`, `MemoryItem`, `WorktreeRecord`, `SubagentSpec`.
  - `storage/wal.py`: 64 KiB fixed-page binary WAL (`HLWP` / `HLR1`), CRC32C/CRC32 integrity framing, multi-page spans, segment rollover, persistent `page_table.idx`, `fsync` on landmarks, torn-tail truncation recovery, and `InMemoryPageTableWAL` for `--in-memory`.
  - `storage/sqlite_store.py`: Complete DDL (`sessions`, `agents`, `tool_outputs`, `checkpoints`, `checkpoint_tool_output_refs`, `tool_executions`, `pending_requests`, `events`, `wal_page_table`, `idempotency_keys`, `agent_dependencies`, `worktrees`, `memory_items` + `memory_fts`, `durable_queue_messages`), WAL mode, FK cascades, `:memory:` support.
  - `storage/idempotency.py`: `(scope, request_id, execution_id)` claim, lease expiration, fencing check, and completion cache.
  - `storage/projections.py`: Idempotent WAL → SQLite projector & startup crash recovery.
- **Adversarial Review Vectors:**
  1. Torn/corrupted tail bytes in active WAL page & missing/corrupted `page_table.idx`.
  2. Oversized record (> 64 KiB) spanning multiple pages & binary search LSN lookup correctness.
  3. Duplicate WAL replay (`event_id` idempotency) and stale worker `execution_id` fencing violation.
  4. FK cascade deletion integrity and `tool_outputs` separation (ensuring checkpoints store only FKs, never raw blobs).
  5. Strict zero-disk-write invariant in `--in-memory` mode.

### Phase 2 — Event Bus, Pluggable Durable Queues & In-Memory Run Queue
- **Scope:**
  - `queue/base.py`: `DurableQueueAdapter` protocol, `QueueMessage`, adapter registry/factory (`sqlite`, `redis`, `memory`, `custom:module.Class`).
  - `queue/sqlite_adapter.py`: Zero-dependency transactional SQLite durable queue (`publish`, `consume`, `ack`, `nack` with backoff & DLQ, `reclaim_stale`).
  - `queue/redis_adapter.py`: Redis Streams durable queue adapter (`XADD`, `XGROUP CREATE`, `XREADGROUP`, `XACK`, `XAUTOCLAIM`, DLQ stream) with lazy optional `redis.asyncio` import.
  - `queue/memory_adapter.py`: In-memory durable queue adapter for `--in-memory` and deterministic tests.
  - `queue/run_queue.py`: In-memory async priority `AgentRunQueue` with deduplication set and SQLite `READY` rehydration.
  - `queue/event_bus.py`: Ephemeral per-subscriber bounded `EventBus` isolating slow UI readers from engine/LLM streaming.
  - `queue/outbox.py`: WAL-first outbox relay closing the WAL ↔ Queue dual-write crash window.
- **Adversarial Review Vectors:**
  1. Duplicate publish with identical `dedup_key` across all adapters.
  2. Consumer crash mid-lease followed by `reclaim_stale` + DLQ routing after max attempts.
  3. Outbox crash gap (WAL written, process dies before queue publish) verified on restart relay.
  4. Slow/stalled UI subscriber on `EventBus` must never block publishers or drop domain durability.
  5. `AgentRunQueue` concurrent enqueue deduplication & priority ordering (HITL resume > root > sync subagent > async subagent).

### Phase 3 — Configuration, Dynamic Model Catalog, Providers, State Machine & AgentRuntime
- **Scope:**
  - `config/settings.py`: 5-layer precedence (`defaults < ~/.harness-lite/config.toml < workspace/.harness-lite/config.toml < env < CLI`).
  - `config/agents_md.py`: Hierarchical `AGENTS.md` discovery (global, workspace root, lazy scoped subdirs).
  - `config/models_catalog.py`: Dynamic `models.json` discovery (`/v1/models`, Ollama `/api/tags` + `/api/show`), strict credential isolation, `priced`/`free`/`unknown` honesty, `reported`/`configured`/`fallback` context provenance, fail-fast startup validation & no silent model mismatch.
  - `runtime/providers/`: Normalized streaming adapters (`AnthropicProvider`, `OpenAIProvider`, `OpenAICompatProvider`, `MockProvider`) handling reasoning/thinking blocks and tool argument deltas.
  - `runtime/state_machine.py`: Atomic optimistic-locked state transitions + WAL landmark writes.
  - `runtime/agent_runtime.py`: `IsolatedAgentContext`, checkpoint-phase-resumable ReAct loop, multi-tool partial checkpointing, reentrant timeout clock.
- **Adversarial Review Vectors:**
  1. Credential leakage across custom endpoints with explicit `api_key_env`.
  2. `--provider openai-compat` without `--model` must never fall back to a cloud Claude/GPT model.
  3. Pricing honesty: remote unpriced OpenAI-compat models must report `unknown`, never fake `$0.00000`.
  4. Two concurrent workers racing to transition the same `READY` agent → exactly one wins, second gets `StaleStateTransitionError`.
  5. Multi-tool response `[T1, T2]` suspending on `T2` → resumption MUST NOT re-execute `T1`.
  6. Mid-stream `anyio.CancelScope` cancellation leaves clean state without leaked coroutines.

### Phase 4 — Permissions (Single-Call Binding), ToolExecutor, Built-In Tools, Sandboxes, Hooks & MCP
- **Scope:**
  - `permissions/path_guard.py`: Symlink-safe workspace & worktree path boundary checker.
  - `permissions/manager.py`: Strict evaluation order, ask-all safe default, configurable rules/modes, exact cryptographic single-use `binding_fingerprint` verification & atomic consumption.
  - `runtime/hooks.py`: `PreToolUse`, `PostToolUse`, `SubagentStart`, `SubagentStop`, `OnCompaction` (shell exit-code-2 deny + Python async hooks).
  - `tools/registry.py`: Single Pydantic schema validation + local-LLM coercion middleware.
  - `tools/diff.py`: Pre-approval inline unified diff + `vimdiff` launcher with guaranteed temp-file cleanup.
  - `tools/sandboxes/`: `NoneSandbox` (cross-platform process-group kill), `DockerSandbox`, `MicroVMSandbox` (Firecracker/E2B/custom + OS-aware remediation).
  - `tools/executor.py`: Idempotent execution, `INTERRUPTED_UNKNOWN` recovery on non-idempotent crashes, head+tail truncation, separate `tool_outputs` FK storage & spooling.
  - `tools/builtins/`: `read_file`, `write_file`, `edit_file`, `glob`, `grep`, `shell`, `ask_user`, `spawn_agent`, `wait_agent`, `cancel_agent`, `list_agents`, `merge_worktree`.
  - `tools/mcp_client.py`: Fault-isolated `stdio`, Streamable HTTP, and SSE MCP client (`mcp__<server>__<tool>`).
- **Adversarial Review Vectors:**
  1. Path traversal (`..`) and symlink escape attempts outside workspace/worktree.
  2. Approval replay attacks: attempting to reuse a consumed approval, or apply it to mutated args, a different `checkpoint_id`, a different `working_directory`, or another `agent_id`.
  3. Explicit `deny` rule bypass attempt in `full-auto` mode.
  4. `edit_file` ambiguity (`0` or `>1` matches) must fail loudly without corrupting files.
  5. Malformed local-LLM tool arguments (`"False"`, stringified JSON arrays, invalid types) coerced or cleanly rejected with self-correction errors.
  6. Mid-flight crash of non-idempotent `shell` tool → detected as `INTERRUPTED_UNKNOWN`, NOT blindly re-executed.

### Phase 5 — ContextManager (4-Tier Incremental Compaction) & Three-Tier Memory
- **Scope:**
  - `context/compactor.py`: 4-tier thresholds (`>40%` idle, `40–25%` async draft prep, `25–15%` selective compaction, `<15%` sync pre-LLM aggressive compaction), structured `LandmarkLedger` preserving all 9 mandatory dimensions, SQLite ground-truth harvesting, non-destructive boundary advancement, honest degraded fallback.
  - `context/manager.py`: 6-slot token budget allocator, usage calibration, cache breakpoints, overflow safeguard.
  - `memory/stores.py`: STM (write-through RAM + SQLite), MTM (project SQLite + architecture docs), LTM (`global_memory.db`), synchronous landmark persistence.
  - `memory/consolidator.py`: Asynchronous idempotent consolidator (dedup, supersession, STM→MTM→LTM promotion, decay).
  - `memory/retriever.py`: Precise FTS5 + path-overlap + composite scoring + `min_relevance_score` cutoff + strict token budget.
  - `memory/manager.py`: Unified `MemoryManager` facade.
- **Adversarial Review Vectors:**
  1. Single massive tool output jumping remaining context straight from 65% to <15% triggers Tier 3 pre-LLM barrier.
  2. Summarizer LLM failure / empty output sets `degraded=True`, preserves deterministic SQLite landmarks (modified files, errors, decisions, unresolved tasks), and surfaces warning.
  3. Memory retrieval precision: irrelevant prompt injects `0` unrelated items; relevant file/error query retrieves exact items within token cap.
  4. Contradiction resolution: newer decision cleanly supersedes older decision so stale decisions stop surfacing.
  5. Consolidation idempotency across repeated WAL LSN windows & zero disk writes in `--in-memory`.

### Phase 6 — AgentOrchestrator, Scheduler, Subagent Lifecycle & Git Worktree Isolation
- **Scope:**
  - `orchestrator/worktree.py`: Git worktree creation per code-modifying subagent, commit-on-complete, diff stats, dry-run conflict detection (`git merge-tree`), explicit parent/user merge, selective file apply, discard, non-Git fallback.
  - `orchestrator/lifecycle.py`: Subagent profiles (`explorer`, `coder`, `reviewer` + custom `.md`), `max_concurrent` & `max_depth`, `agent_dependencies` (`ALL`/`ANY`), recursive cancellation cascade.
  - `orchestrator/scheduler.py`: Durable queue consumer loop, projection dispatch, `BLOCKED → READY` wake-ups, `AgentRunQueue` feeding, startup recovery/rehydration.
  - `orchestrator/orchestrator.py`: Full `AgentOrchestrator` coordinating worker pool (`anyio.create_task_group()`), runtime, permissions, tools, compaction, memory.
- **Adversarial Review Vectors:**
  1. Worker release verification: active worker count MUST drop to `0` while agents are in `WAITING_FOR_APPROVAL`, `WAITING_FOR_INPUT`, `BLOCKED`, or `PAUSED`.
  2. Parallel coding subagents editing overlapping files in separate worktrees: zero workspace cross-contamination; conflict accurately detected; parent/user controls merge.
  3. Subagent permission escalation attempt (e.g., `explorer` trying to call `write_file` or `shell`).
  4. Deep/recursive cancellation cascade cancels grandchildren, terminates subprocesses, and cancels pending HITL requests cleanly.
  5. Concurrency & nesting depth boundary attacks (`max_depth`, `max_concurrent`).

### Phase 7 — HITL Orchestrator, HarnessEngine, Textual TUI, Headless CLI & End-to-End Integration
- **Scope:**
  - `hitl/protocol.py`: Single priority `UiRequest`/`UiResponse` central actor queue with `cancellation_event` auto-dismiss.
  - `hitl/orchestrator.py`: Indefinite wait suspension, restart recovery of `PENDING` requests, single-call approval resolution, `ask_user` resolution, reentrant timeout pause clock.
  - `engine.py`: Complete `HarnessEngine` facade wiring all subsystems.
  - `ui/textual_app/`: Single-owner Textual TUI (`HarnessApp`, composer `harness(<dir>)> `, `@file` & `/command` fuzzy autocomplete, spinners/timers, thinking collapse, isolated modals + background telemetry buffering, `vimdiff` suspend, all slash commands).
  - `ui/headless.py`: Headless `-p` / piped stdin client (`text`, `json` schema_version 1, `ndjson` with strict no-post-summary invariant, `-q`, upfront warnings, deterministic exit codes `0`/`1`/`2`/`124`/`130`).
  - `cli.py`: Full CLI entrypoint.
- **Adversarial Review Vectors:**
  1. Concurrent HITL storm: 3 parallel subagents requesting approvals & `ask_user` simultaneously → strict 1-at-a-time modal queue, background logs buffered until modal closes, zero misattribution.
  2. Indefinite `WAITING_FOR_INPUT` / `WAITING_FOR_APPROVAL` across full engine teardown & `--resume` restart.
  3. `Ctrl+C` pressed 1x / 3x during execution & task completing naturally while `Cancel task? (y/n)` modal is open (auto-dismiss).
  4. Rich markup injection (`[red]`, `[/bold]`) inside file contents, tool outputs, and model responses rendered safely verbatim.
  5. Headless `json` emits exactly ONE valid JSON document even on startup failure / timeout / cancellation; `ndjson` emits zero events after `summary`.
  6. Textual TUI Pilot end-to-end tests: prompt directory display, fuzzy `@file`/`/cmd`, slash commands, modal approvals, and bottom toolbar width clipping.

---

## Adversarial Review Log

*(Populated live after each phase completes.)*

| Phase | Review Status | Findings Identified | Fixes Applied & Verified | Test Suite Status |
|---|---|---|---|---|
| Phase 1 | ✅ Passed | 1) Torn multi-page tail left zombie continuation pages on disk; 2) Unaligned partial segment tail skipped; 3) Historical sealed page bit-rot silently truncated instead of raising `WALCorruptionError`; 4) `get_latest_checkpoint` tie-breaker vulnerable to coarse Windows timer; 5) `IdempotencyLedger.fail()` lacked `owner_execution_id` guard (zombie could clobber successor); 6) `EventProjector` skipped `AGENT_SPAWNED` replay when `agents` row was not yet committed; 7) Checkpoint needed structural guard against inline `raw_output` blobs | Physically truncated zombie tail pages & unaligned segment remainders; distinguished historical sealed corruption (`WALCorruptionError`) vs recoverable tail; added `rowid DESC` tiebreaker + FK auto-harvest & raw_output guard; fenced `IdempotencyLedger.fail()` by `owner_execution_id`; materialized `agents` on WAL `AGENT_SPAWNED` replay; verified exclusive `wal.lock` | 12/12 passed (`test_phase1_foundation.py`) |
| Phase 2 | ✅ Passed | 1) Redis Streams `SET NX` before `XADD` could silently swallow an event for 24h if `XADD` failed mid-flight; 2) Delayed `nack(delay_ms)` starved consumer wake-up for full `block_ms`; 3) Duplicate `nack` on already `DEAD_LETTER` row wasn't guarded; 4) `AgentRunQueue` version-only updates pushed redundant heap entries | Switched Redis dedup lock to short `__IN_FLIGHT__` guard deleted immediately on `XADD` failure; capped consumer `wait_for` to next `MIN(available_at)`; guarded `nack` against `DEAD_LETTER`/`ACKED`; updated `AgentRunQueue` version in-place & preserved priority upgrade + in-flight requeue buffer | 7/7 new, 19/19 total (`test_phase2_queues.py`) |
| Phase 3 | ✅ Passed | 1) `anyio.CancelScope` swallows `CancelledError` cleanly at `with scope:` exit, leaving `run_agent` returning `None` without persisting `CANCELLED`; 2) Multi-approval steps reusing `PENDING_TOOL_APPROVAL` could mis-order `get_latest_checkpoint` by `rowid`; 3) Replaying completed tool in multi-tool step could append duplicate tool messages; 4) Anthropic API rejects consecutive unmerged `tool_result` user messages | Handled `scope.cancelled_caught` post-exit with `CancelScope(shield=True)` around SQLite cleanup; made `get_latest_checkpoint` resolve authoritative `agents.last_checkpoint_id` first; deduplicated tool message injection on replay; merged consecutive Anthropic `tool_result` blocks into one `user` turn | 6/6 new, 25/25 total (`test_phase3_runtime.py`) |
| Phase 4 | ✅ Passed | 1) Shell `allow_rules` using raw `fnmatch` (`shell(pytest*)`) were bypassable via chaining (`pytest && rm -rf /`, newlines, pipes); 2) Shell `deny_rules` missed chained sub-commands (`echo hi && rm -rf .`); 3) `edit_file` pre-approval diff used `bool("False") == True` on local-LLM string booleans; 4) `glob("**/*.py")` missed root-level `.py` files under `fnmatch`; 5) Null-byte path payloads needed explicit guard | Blocked shell metacharacters/chaining in `allow_rules` unless explicitly permitted; split chained commands for `deny_rules` across all modes; fixed string boolean parsing in diff preview; normalized leading `**/` in `glob`; guarded `\x00` in `resolve_safe_path`; verified single-use replay & tamper rejection + MCP fault isolation | 6/6 new, 31/31 total (`test_phase4_permissions_tools.py`) |
| Phase 5 | ✅ Passed | 1) `MemoryConsolidator` included its own `MEMORY_UPDATED` WAL events in the input LSN watermark, breaking idempotency & risking feedback loops; 2) Consolidation key using only `len(active_stm)` missed in-place replacements; 3) Aggressive Tier 3 tool-only shrinkage skipped emitting `CONTEXT_COMPACTED`; 4) Tier 1 async draft needed deep dict copy of message slice | Excluded `MEMORY_UPDATED` from consolidator input LSN watermark; fingerprinted STM by `(memory_id, updated_at)`; emitted `CONTEXT_COMPACTED` on all aggressive paths; deep-copied message slice for background drafts; verified honest degraded fallback, FTS5 metacharacter safety, zero irrelevant retrieval, and contradiction supersession across STM & MTM | 3/3 new, 34/34 total (`test_phase5_context_memory.py`) |
| Phase 6 | ✅ Passed | 1) Fast-child race: sync subagent could finish & emit `AGENT_COMPLETED` before parent registered `agent_dependencies` and entered `BLOCKED` (permanent deadlock); 2) Selective worktree merge lacked path-guard & allowed-file verification; 3) `AgentOrchestrator.stop()` needed to cancel active worker `CancelScope`s immediately; 4) `Scheduler.run_forever` keyword-only `stop_event` broke `anyio.TaskGroup.start_soon` positional invocation | Made `add_agent_dependencies` atomically verify still-non-terminal targets inside `BEGIN IMMEDIATE` so finished fast children inject immediately without blocking; hardened selective worktree checkout with `resolve_safe_path` & worktree file allowlist; cancelled all active scopes in `stop()`; fixed `Scheduler.run_forever` signature; verified real Git worktree conflict abort & selective merge | 3/3 new, 37/37 total (`test_phase6_orchestrator_worktrees.py`) |
| Phase 7 | ✅ Passed | 1) Interactive timeout extension extended clock without transitioning `PAUSED -> READY` or re-waiting; 2) Pre-engine `ConfigurationError` in `cli.py` skipped uniform `schema_version: 1` JSON output for `-p --output-format json`; 3) `HarnessEngine.start()` opened both `aiosqlite` connections BEFORE `resolve_initial_model()`, leaking 2 SQLite worker threads on startup failure (`PytestUnhandledThreadExceptionWarning`); 4) `HarnessApp` exit cancelled tasks without awaiting cleanup / `on_unmount`; 5) `ApprovalModal` / `CancelConfirmModal` needed explicit default-button focus for Enter-to-Deny/Continue safety | Added `HarnessEngine.resume_paused_root` and looped `_run_turn` on timeout extend; emitted uniform `schema_version: 1` JSON summary on pre-engine `ConfigurationError`; validated model catalog BEFORE opening DBs & added `try/except` cleanup in `HarnessEngine.start()`; added idempotent `_shutdown_resources()` awaited in `action_quit_clean` & `on_unmount`; focused safe default buttons in modals; verified full restart HITL resumption, Textual Pilot modal buffering & markup safety, and 0 warnings | 6/6 new, **43/43 total, 0 warnings** (`test_phase7_e2e_hitl_tui_headless.py`) |
