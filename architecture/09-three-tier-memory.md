# 09 — Three-Tier Memory Architecture

## 1. Fundamental Separation: Memory ≠ Conversation History

| Dimension | Conversation History | Three-Tier Memory |
|---|---|---|
| **Nature** | Chronological, turn-by-turn raw messages & tool call results | Curated, structured, deduplicated facts, decisions, constraints, architecture knowledge, and user workflows |
| **Ownership** | `ContextManager` + `checkpoints` + `tool_outputs` | `MemoryManager` (`STM` / `MTM` / `LTM`) |
| **Lifecycle** | Grows linearly within a single agent's run; compacted via `LandmarkLedger` | Persists across turns, subagents, sessions, and projects; evolves via consolidation & supersession |
| **Injection Policy** | Included sequentially (up to compaction boundary) | **Pulled selectively & precisely** based on active task intent—never dumped wholesale |

---

## 2. The Three Memory Tiers

```mermaid
flowchart TB
    EVENTS["Landmark Events<br/>(Sync Persistence)"] --> STM

    subgraph STM["Tier 1: Short-Term Memory (Session / Execution Scope)"]
        STM_RAM["In-Memory Cache<br/>(Sub-ms read/write per active session)"]
        STM_DB["Durable SQLite Session State<br/>(memory_items: tier='short', scope=session_id)"]
        STM_RAM <-->|"Write-through on landmarks"| STM_DB
    end

    subgraph MTM["Tier 2: Medium-Term Memory (Project / Workspace Scope)"]
        MTM_DB["SQLite Workspace Store<br/>(memory_items: tier='medium', scope=workspace_id)"]
        MTM_FILES["Project Architecture Docs & AGENTS.md<br/>(Indexed read/sync: build cmds, conventions, modules)"]
    end

    subgraph LTM["Tier 3: Long-Term Memory (User / Cross-Project Scope)"]
        LTM_DB["Global SQLite Store<br/>(~/.harness-lite/global_memory.db<br/>tier='long', scope=user_id)"]
    end

    CONSOL["Asynchronous Memory Consolidator<br/>(Background Worker · Idempotent per WAL LSN window)"]
    STM -->|"Promote verified project facts"| CONSOL
    CONSOL --> MTM
    CONSOL -->|"Promote recurring user patterns"| LTM
    CONSOL -.->|"Emit MEMORY_UPDATED"| WAL["Page-Table WAL"]

    RET["MemoryRetriever<br/>(Precise Query · FTS5 + Metadata + Token Cap)"]
    STM --> RET
    MTM --> RET
    LTM --> RET
    RET -->|"Only relevant slice (<= budget)"| CTX["ContextManager Slot 3"]
```

### Tier Specification

| Tier | Scope Key | Backing Storage | What Lives Here | Lifetime |
|---|---|---|---|---|
| **Short-Term Memory (STM)** | `session_id` (+ optional `agent_id`) | In-memory LRU/dict write-through cache + SQLite `memory_items (tier='short')` | Current execution objectives, active task plan, hypotheses, recently touched files, resolved HITL answers (`"Use Postgres 16"`), active errors & worktree statuses | Current session (survives crash/restart via durable SQLite) |
| **Medium-Term Memory (MTM)** | `workspace_id` | SQLite `memory_items (tier='medium')` + indexed workspace files (`AGENTS.md`, `architecture/*.md`, project notes) | Repository architecture, module boundaries, verified build/test/lint commands, project-specific coding conventions, past architectural decisions & recurring repo gotchas | Across sessions within the same project |
| **Long-Term Memory (LTM)** | `user_id` (`local_default`) | `~/.harness-lite/global_memory.db` (`memory_items (tier='long')` + FTS5) | User preferences (editor/diff tools, style preferences, approval habits), recurring multi-project workflows, reusable debugging insights & framework patterns | Cross-project, indefinite |

> **`--in-memory` Mode Rule:** In `--in-memory` mode, MTM/LTM may be opened **read-only** (if configured) or completely isolated in RAM, and **zero writes** ever touch disk.

---

## 3. Synchronous Landmark Persistence vs Asynchronous Consolidation

### 3.1 Synchronous Landmark Persistence (Zero Data Loss)
When one of the **landmark events** below occurs, `MemoryManager.on_landmark_event(...)` is awaited right after the event is committed to the WAL and SQLite:

| Landmark Trigger | Automatically Captured Memory Item | Target Tier |
|---|---|---|
| `TASK_CREATED` | Original objective & explicit user constraints | `short` |
| `USER_INPUT_RECEIVED` | User decision / clarification (e.g., *"Use Postgres 16"*) | `short` (candidate for `medium`) |
| `TOOL_COMPLETED` (successful file edit, or any tool error) | Modified file path, or failed tool and exit code | `short` |
| `WORKTREE_MERGED` / `WORKTREE_DISCARDED` | Accepted/rejected implementation decision & rationale | `short` |

Because this write is lightweight (1 indexed SQLite row + FTS5 insert + write-through RAM cache update, `< 2ms`), it guarantees zero lost landmarks on crash without adding LLM latency.

### 3.2 Asynchronous Memory Consolidation (Background Worker)
`MemoryConsolidator` runs asynchronously on a dedicated background task inside `HarnessEngine` (never blocking the ReAct loop). The orchestrator schedules it when an agent finishes. Repeated runs over unchanged state do nothing, because each run is keyed in `idempotency_keys` by the session, its latest WAL LSN and its active short-term items.

**Consolidation Operations:**
1. **Deduplication & Merging:** Collapses repeated STM items about the same file/topic into one canonical entry, linking older records via `superseded_by` (soft history, never silent corruption).
2. **Contradiction Resolution:** Newer verified decisions (e.g., user changed from Postgres 15 to Postgres 16) mark older conflicting items as superseded.
3. **Cross-Tier Promotion:**
   - `STM → MTM`: `architecture`, `decision`, `convention` and `build_command` items with `confidence >= 0.8` that are important, tied to files, or landmarks. This includes answers to clarification questions.
   - `STM → LTM`: `preference` and `workflow` items with `confidence >= 0.8` that are important or landmarks.
4. **Audit Event:** Emits `MEMORY_UPDATED` (non-blocking) detailing created/merged/promoted `memory_ids`.

Memory items are never deleted by age. Older items only rank lower, through the recency term in the retrieval score.

---

## 4. Precise, Targeted Retrieval (`MemoryRetriever`)

**Core Rule:** Never dump all STM/MTM/LTM records into the system prompt "just in case". Every turn pulls ONLY high-signal items directly relevant to the current execution step under a strict token cap.

### 4.1 Multi-Signal Retrieval Pipeline

```python
class MemoryQuery(BaseModel):
    session_id: str
    workspace_id: str
    agent_id: str
    task_text: str                      # Current user turn or active subtask prompt
    touched_files: list[str]            # Files read/edited in recent turns
    active_errors: list[str]            # Recent exception/stderr signatures
    active_tools: list[str]             # Tools relevant to this step
    token_budget: int                   # Strict cap assigned by ContextManager (e.g. 1500-4000 tokens)
    min_relevance_score: float = 0.35   # Hard cutoff: if nothing is relevant, return 0 items!
```

**Execution Steps:**
1. **Scoped Candidate Generation (Fast SQLite Queries, `< 5ms`):**
   - **Exact Path Match:** Items whose `file_paths_json` overlaps `touched_files` or parent directories (highest structural signal for coding tasks).
   - **BM25 Full-Text Search (`memory_fts`):** Extracted keywords, symbol names, and error tokens queried against FTS5 across `short` (`session_id`), `medium` (`workspace_id`), and `long` (`user_id`), excluding any rows where `superseded_by IS NOT NULL`.
   - **Always-Pinned Session Constraints:** Only explicitly tagged `is_landmark=1 AND category IN ('objective', 'constraint')` for the active `session_id` (strictly capped).
2. **Composite Scoring:**
   $$\text{score}(m) = 0.45 \cdot \text{lexical\_or\_path\_relevance}(m) + 0.25 \cdot \text{tier\_affinity}(m) + 0.15 \cdot \text{importance}(m) + 0.15 \cdot \text{recency\_decay}(m)$$
   *(Optional pluggable local embedding reranker can replace/augment lexical relevance when configured, without introducing mandatory external API calls.)*
3. **Threshold Cutoff & Greedy Budget Packing:**
   - Drop every candidate below `min_relevance_score` (it is completely normal and healthy to inject **zero** LTM items on a routine code edit!).
   - Deduplicate overlapping facts across tiers (preferring more specific `short` / `medium` over generic `long`).
   - Pack top-ranked items until `token_budget` is reached; increment `access_count` and `last_accessed_at` asynchronously.
4. **Provenance Formatting:** Each injected item includes its `[mem:<id> | tier:<tier> | cat:<category>]` header so the model (and `/agents` inspector) knows exact provenance and can trust or challenge stale knowledge.
