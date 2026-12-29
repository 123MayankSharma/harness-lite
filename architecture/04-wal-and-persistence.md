# 04 — Page-Table WAL & SQLite Persistence Architecture

## 1. Dual-Layer Durability Model

`harness-lite` separates **append-only event truth** from **queryable relational state**:

1. **Page-Table Write-Ahead Log (`PageTableWAL`)** — The **append-only source of truth** for every durable event and checkpoint landmark. Supports sequential high-throughput writes, CRC32C integrity verification, deterministic crash replay, and $O(1)$ random-access page lookups without scanning the entire log.
2. **SQLite Materialized Store (`SqliteStateStore`)** — The **relational source of truth for live queries & atomic state transitions** (`agents`, `checkpoints`, `tool_outputs`, `tool_executions`, `pending_requests`, `events`, `idempotency_keys`, `memory_items`, `worktrees`). Built strictly via idempotent projections from WAL events + transactional state transitions.

> **Why separate `tool_outputs` from `checkpoints`?**  
> Tool outputs (e.g., `grep`, `read_file`, test suite stdout) can easily span tens of kilobytes or megabytes. Embedding them inside checkpoint JSON blobs causes exponential write amplification on every ReAct step. Instead, every tool result is written **once** into `tool_outputs`, and `checkpoints` + `tool_executions` store only the foreign key `tool_output_id` plus a compact summary pointer.

---

## 2. Page-Table WAL Architecture

### 2.1 Logical & Physical Layout

Instead of one unbounded flat log file, the WAL is organized into **fixed-size logical pages (64 KiB each)** packed into bounded segment files (`wal_000001.seg`, default 64 MiB = 1,024 pages per segment), indexed by an explicit **Page Table**:

```text
~/.harness-lite/sessions/<session_id>/wal/
├── page_table.idx        # Persistent Page Table (logical_page_id → physical location + LSN range)
├── wal_000001.seg        # Sealed segment (1024 × 64 KiB pages)
├── wal_000002.seg        # Active segment (being appended)
└── wal.lock              # Single-writer advisory lock (exclusive process ownership)
```

```mermaid
flowchart LR
    subgraph PageTable["Page Table Directory (In-Memory HashMap + page_table.idx + SQLite mirror)"]
        P0["Page 0<br/>seg=1, off=0<br/>LSN 1..84<br/>SEALED · CRC OK"]
        P1["Page 1<br/>seg=1, off=65536<br/>LSN 85..171<br/>SEALED · CRC OK"]
        P2["Page 2<br/>seg=1, off=131072<br/>LSN 172..219<br/>ACTIVE · used=38 KiB"]
    end

    subgraph Segment["Physical Segment File (wal_000001.seg)"]
        S0["[Page 0: 64 KiB]<br/>PageHdr | Rec#1 | Rec#2 | ... | Pad"]
        S1["[Page 1: 64 KiB]<br/>PageHdr | Rec#85 | ... | Pad"]
        S2["[Page 2: 64 KiB]<br/>PageHdr | Rec#172 | ... | Free Space"]
    end

    P0 --> S0
    P1 --> S1
    P2 --> S2
```

### 2.2 Binary Framing Format

#### Page Header (32 bytes, at start of every 64 KiB page)
| Offset | Size | Field | Description |
|---|---|---|---|
| `0` | `4 B` | `magic` | `b"HLWP"` (Harness-Lite WAL Page) |
| `4` | `2 B` | `version` | Format version (`1`) |
| `6` | `2 B` | `flags` | Bit 0: `SEALED`, Bit 1: `COMPRESSED_ARCHIVE`, Bit 2: `CONTINUATION_PAGE` |
| `8` | `8 B` | `page_id` | Monotonic logical page ID (`uint64`) |
| `16` | `8 B` | `first_lsn` | First LSN stored on this page (`uint64`) |
| `24` | `4 B` | `used_bytes` | Valid byte offset within page (`32..65536`) |
| `28` | `4 B` | `page_crc32c` | CRC32C over bytes `[0..used_bytes]` when sealed |

#### Record Frame (variable size, packed sequentially inside a page)
| Offset | Size | Field | Description |
|---|---|---|---|
| `0` | `4 B` | `rec_magic` | `b"HLR1"` |
| `4` | `8 B` | `lsn` | Strictly monotonic Log Sequence Number (`uint64`, 1-based) |
| `12` | `4 B` | `payload_len` | Byte length of UTF-8 JSON / MsgPack `EventEnvelope` |
| `16` | `2 B` | `rec_type` | `1=EVENT`, `2=CHECKPOINT_REF`, `3=CONTINUATION_CHUNK`, `4=PAGE_SEAL` |
| `18` | `2 B` | `flags` | Bit 0: `LANDMARK`, Bit 1: `MULTI_PAGE_SPAN` |
| `20` | `4 B` | `rec_crc32c` | CRC32C over header `[0..20]` + payload bytes |
| `24` | `N B` | `payload` | Canonical serialized `EventEnvelope` |

> **Oversized Records (> ~64 KiB):** Any record exceeding a single page's free capacity either rolls cleanly to a fresh page or spans contiguous `CONTINUATION_PAGE` entries tracked in the Page Table (`span_pages > 1`). In practice, because bulky tool outputs live in `tool_outputs`, WAL records remain tiny (~0.3–4 KiB each).

### 2.3 Page Table Entry Structure

```python
@dataclass(slots=True)
class PageTableEntry:
    page_id: int
    segment_id: int
    file_offset: int        # Byte offset within wal_<segment_id>.seg
    page_size: int          # Default 65536 (64 KiB)
    first_lsn: int
    last_lsn: int
    record_count: int
    used_bytes: int
    state: Literal["ACTIVE", "SEALED", "ARCHIVED"]
    checksum: int           # CRC32C
    span_pages: int = 1     # >1 only for multi-page records
```

**Fast Lookups Provided by the Page Table:**
- **Find by LSN (`get_by_lsn(lsn)`):** Binary search over the in-memory sorted Page Table (`O(log P)`), followed by a single `pread(segment_fd, 65536, file_offset)` to locate the exact record.
- **Replay from LSN (`iter_from_lsn(start_lsn)`):** Jump directly to the page containing `start_lsn` instead of reading the WAL from byte 0.
- **Clean Archival:** `archive_sealed_pages_before(lsn)` marks older `SEALED` pages as `ARCHIVED` in the Page Table without touching active pages. Nothing calls it yet, and archived pages are neither compressed nor deleted.

### 2.4 Synchronous vs Buffered Persistence Policy

| Write Category | Events / Operations | Durability Mode |
|---|---|---|
| **Landmark Events** (`is_landmark=True`) | `TASK_CREATED`, `AGENT_SPAWNED`, `MODEL_RESPONSE`, `TOOL_REQUESTED`, `TOOL_APPROVED`, `TOOL_DENIED`, `TOOL_COMPLETED`, `USER_INPUT_REQUIRED`, `USER_INPUT_RECEIVED`, `CONTEXT_COMPACTED`, `AGENT_PAUSED`, `AGENT_RESUMED`, `AGENT_COMPLETED`, `AGENT_FAILED`, `AGENT_CANCELLED`, Checkpoint commits | **Synchronous WAL append + `os.fsync()`** before returning |
| **Non-Landmark Operational Events** | `AGENT_STARTED`, `MEMORY_UPDATED` | Written to the WAL segment without `fsync`; made durable by the next landmark `fsync` |
| **Ephemeral UI Telemetry** | Token deltas, reasoning deltas, spinner ticks | **Never written to WAL** (memory-only `EventBus`) |

### 2.5 WAL Crash Recovery Protocol (On Startup)

```text
1. Acquire exclusive `wal.lock`.
2. Load `page_table.idx` (or reconstruct from segment headers if `page_table.idx` was torn).
3. Inspect the last `ACTIVE` page:
   - Walk records sequentially from offset 32.
   - Verify `rec_magic == b"HLR1"` and `CRC32C(record) == rec_crc32c`.
   - On the first invalid/torn record (power loss mid-write), truncate `used_bytes` cleanly to the end of the last valid record and zero-pad the tail.
4. Query SQLite `SELECT COALESCE(MAX(wal_lsn), 0) FROM events WHERE session_id = ?` → `last_projected_lsn`.
5. Replay every WAL record with `lsn > last_projected_lsn` through `EventProjector.apply_idempotent(envelope)` inside SQLite transactions.
6. Scan `agents` where `state = 'RUNNING'` (orphaned by dead process):
   - Mark dead `execution_id` as orphaned.
   - Inspect any `tool_executions` with `status = 'EXECUTING'` (apply idempotent vs non-idempotent recovery rules from Doc 03).
   - Transition recoverable agents `RUNNING → READY` at their last committed `checkpoint_id` so the `Scheduler` resumes them cleanly.
7. Relay the selected session's `events` with `published_to_queue = 0` to `DurableQueueAdapter`.
```

---

## 3. SQLite Materialized Schema (Complete DDL)

SQLite is opened with:
```sql
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;
PRAGMA synchronous = NORMAL;   -- FULL when strict_durability = true
PRAGMA busy_timeout = 5000;
```

### 3.1 Sessions & Agents

```sql
CREATE TABLE sessions (
    session_id         TEXT PRIMARY KEY,
    name               TEXT,                       -- First prompt, shortened
    workspace_root     TEXT NOT NULL,
    workspace_id       TEXT NOT NULL,              -- Stable hash of canonical workspace path
    status             TEXT NOT NULL CHECK (status IN ('ACTIVE','COMPLETED','CANCELLED','FAILED')),
    permission_mode    TEXT NOT NULL DEFAULT 'strict',
    sandbox_backend    TEXT NOT NULL DEFAULT 'none',
    default_model_ref  TEXT NOT NULL,
    metadata_json      TEXT NOT NULL DEFAULT '{}',
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL
);

CREATE INDEX idx_sessions_workspace_updated ON sessions(workspace_id, updated_at);

CREATE TABLE agents (
    agent_id             TEXT PRIMARY KEY,
    session_id           TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    parent_agent_id      TEXT REFERENCES agents(agent_id) ON DELETE CASCADE,
    name                 TEXT NOT NULL,            -- e.g. 'root', 'coder-1', 'explorer-2'
    profile              TEXT NOT NULL,            -- 'root', 'explorer', 'coder', 'reviewer', or custom
    state                TEXT NOT NULL CHECK (state IN (
                             'CREATED','READY','RUNNING',
                             'WAITING_FOR_APPROVAL','WAITING_FOR_INPUT',
                             'PAUSED','BLOCKED',
                             'COMPLETED','FAILED','CANCELLED'
                         )),
    version              INTEGER NOT NULL DEFAULT 1, -- Optimistic locking counter
    depth                INTEGER NOT NULL DEFAULT 0,
    active_execution_id  TEXT,                       -- Fencing token while RUNNING
    last_checkpoint_id   TEXT,                       -- FK logically referencing checkpoints(checkpoint_id)
    model_ref            TEXT NOT NULL,
    context_window       INTEGER NOT NULL,
    working_directory    TEXT NOT NULL,              -- Workspace root or isolated git worktree path
    worktree_id          TEXT,                       -- Nullable FK to worktrees(worktree_id)
    tool_permissions_json TEXT NOT NULL,             -- Serialized PermissionScope
    step_index           INTEGER NOT NULL DEFAULT 0,
    turn_count           INTEGER NOT NULL DEFAULT 0,
    tool_call_count      INTEGER NOT NULL DEFAULT 0,
    total_input_tokens   INTEGER NOT NULL DEFAULT 0,
    total_output_tokens  INTEGER NOT NULL DEFAULT 0,
    total_cost_usd       REAL,                       -- NULL if pricing unknown
    pricing_status       TEXT NOT NULL DEFAULT 'unknown' CHECK (pricing_status IN ('priced','free','unknown')),
    error_code           TEXT,
    error_message        TEXT,
    created_at           TEXT NOT NULL,
    updated_at           TEXT NOT NULL
);

CREATE INDEX idx_agents_session_state ON agents(session_id, state);
CREATE INDEX idx_agents_parent ON agents(parent_agent_id);
```

### 3.2 Checkpoints & Separate Tool Outputs

```sql
CREATE TABLE tool_outputs (
    tool_output_id     TEXT PRIMARY KEY,
    session_id         TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    agent_id           TEXT NOT NULL REFERENCES agents(agent_id) ON DELETE CASCADE,
    tool_name          TEXT NOT NULL,
    status             TEXT NOT NULL CHECK (status IN ('OK','ERROR','DENIED','CANCELLED','INTERRUPTED_UNKNOWN')),
    exit_code          INTEGER,
    content_type       TEXT NOT NULL DEFAULT 'text/plain',
    summary_text       TEXT NOT NULL,              -- Compact bounded representation for LLM context
    raw_output         TEXT,                       -- Stored inline up to 256 KiB; NULL if spooled to artifact_path
    artifact_path      TEXT,                       -- Optional external spool file for multi-MB outputs (NULL in --in-memory)
    output_sha256      TEXT NOT NULL,
    byte_size          INTEGER NOT NULL,
    line_count         INTEGER NOT NULL,
    truncated          INTEGER NOT NULL DEFAULT 0,
    duration_ms        INTEGER NOT NULL DEFAULT 0,
    created_at         TEXT NOT NULL
);

CREATE INDEX idx_tool_outputs_agent ON tool_outputs(agent_id, created_at);

CREATE TABLE checkpoints (
    checkpoint_id           TEXT PRIMARY KEY,
    session_id              TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    agent_id                TEXT NOT NULL REFERENCES agents(agent_id) ON DELETE CASCADE,
    step_index              INTEGER NOT NULL,
    phase                   TEXT NOT NULL CHECK (phase IN (
                                'BEFORE_LLM','PENDING_TOOL_APPROVAL',
                                'READY_TO_EXECUTE_TOOL','WAITING_FOR_USER_INPUT',
                                'WAITING_FOR_DEPENDENCIES','AFTER_TOOL','TERMINAL'
                            )),
    agent_state             TEXT NOT NULL,
    wal_lsn                 INTEGER NOT NULL,       -- Exact WAL position captured by this checkpoint
    execution_id            TEXT,
    request_id              TEXT NOT NULL,
    -- Compact conversation state: message list stores `tool_output_id` FKs instead of raw outputs!
    messages_ref_json       TEXT NOT NULL,          -- Ordered turns with tool_output_id pointers
    compaction_state_json   TEXT,                   -- Structured LandmarkLedger + compacted boundary LSN
    pending_tool_calls_json TEXT,                   -- Remaining tool calls in current multi-tool step
    remaining_timeout_s     REAL,
    token_estimate          INTEGER NOT NULL DEFAULT 0,
    created_at              TEXT NOT NULL,
    UNIQUE(agent_id, step_index, phase)
);

CREATE INDEX idx_checkpoints_agent_latest ON checkpoints(agent_id, wal_lsn DESC);

CREATE TABLE checkpoint_tool_output_refs (
    checkpoint_id  TEXT NOT NULL REFERENCES checkpoints(checkpoint_id) ON DELETE CASCADE,
    tool_output_id TEXT NOT NULL REFERENCES tool_outputs(tool_output_id) ON DELETE CASCADE,
    PRIMARY KEY (checkpoint_id, tool_output_id)
);
```

### 3.3 Tool Executions & Pending HITL Requests

```sql
CREATE TABLE tool_executions (
    tool_execution_id  TEXT PRIMARY KEY,
    request_id         TEXT NOT NULL UNIQUE,       -- Idempotency key for this specific tool invocation
    session_id         TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    agent_id           TEXT NOT NULL REFERENCES agents(agent_id) ON DELETE CASCADE,
    checkpoint_id      TEXT NOT NULL REFERENCES checkpoints(checkpoint_id) ON DELETE CASCADE,
    execution_id       TEXT,                       -- Worker execution_id that ran this tool
    tool_call_id       TEXT NOT NULL,              -- LLM-assigned tool_use / call ID
    tool_name          TEXT NOT NULL,
    args_json          TEXT NOT NULL,              -- Canonical sorted JSON arguments
    args_sha256        TEXT NOT NULL,              -- SHA-256 of canonical args_json
    working_directory  TEXT NOT NULL,              -- Exact bound cwd
    policy_decision    TEXT NOT NULL CHECK (policy_decision IN ('ALLOW','DENY','ASK')),
    status             TEXT NOT NULL CHECK (status IN (
                           'PENDING_APPROVAL','APPROVED','DENIED',
                           'EXECUTING','COMPLETED','FAILED','CANCELLED','INTERRUPTED_UNKNOWN'
                       )),
    tool_output_id     TEXT REFERENCES tool_outputs(tool_output_id) ON DELETE SET NULL,
    diff_preview       TEXT,
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL
);

CREATE INDEX idx_tool_exec_agent ON tool_executions(agent_id, created_at);

CREATE TABLE pending_requests (
    pending_request_id TEXT PRIMARY KEY,
    request_id         TEXT NOT NULL UNIQUE,       -- Idempotency key
    session_id         TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    agent_id           TEXT NOT NULL REFERENCES agents(agent_id) ON DELETE CASCADE,
    checkpoint_id      TEXT NOT NULL REFERENCES checkpoints(checkpoint_id) ON DELETE CASCADE,
    request_type       TEXT NOT NULL CHECK (request_type IN ('TOOL_APPROVAL','USER_INPUT','TIMEOUT_EXTEND','CRASH_RECOVERY')),
    tool_execution_id  TEXT REFERENCES tool_executions(tool_execution_id) ON DELETE CASCADE,
    -- Binding tuple snapshot (enforces single-call approval immutability)
    bound_tool_name    TEXT,
    bound_args_sha256  TEXT,
    bound_working_dir  TEXT,
    binding_fingerprint TEXT,                      -- Hash of the exact bound tool call
    payload_json       TEXT NOT NULL,              -- Question, choices, diff preview, context metadata
    status             TEXT NOT NULL CHECK (status IN ('PENDING','APPROVED','DENIED','ANSWERED','CANCELLED','EXPIRED')),
    resolution_json    TEXT,                       -- User answer / denial reason / single-use token receipt
    resolved_by        TEXT,
    consumed_at        TEXT,                       -- Set once, when the approval is used
    created_at         TEXT NOT NULL,
    resolved_at        TEXT
);

CREATE INDEX idx_pending_requests_status ON pending_requests(session_id, status, created_at);
```

### 3.4 Events Index, Page Table Mirror, Idempotency & Dependencies

Each session WAL starts at LSN 1. Schema v3 replaces the v2 database-wide LSN constraint with a unique `(session_id, wal_lsn)` pair. The upgrade copies existing events and their publication flags in a transaction without archiving the v2 database.

Schema v4 adds `sessions.name`, filled from each session's first prompt. Landmark events now advance `sessions.updated_at`, and the upgrade corrects older values from agent activity.

```sql
CREATE TABLE events (
    event_id            TEXT PRIMARY KEY,
    wal_lsn             INTEGER NOT NULL,
    wal_page_id         INTEGER NOT NULL,
    wal_byte_offset     INTEGER NOT NULL,
    event_type          TEXT NOT NULL,
    session_id          TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    agent_id            TEXT NOT NULL,
    request_id          TEXT NOT NULL,
    execution_id        TEXT,
    checkpoint_id       TEXT,
    correlation_id      TEXT NOT NULL,
    causation_id        TEXT,
    is_landmark         INTEGER NOT NULL DEFAULT 0,
    published_to_queue  INTEGER NOT NULL DEFAULT 0, -- Transactional outbox flag
    payload_json        TEXT NOT NULL,
    occurred_at         TEXT NOT NULL,
    UNIQUE(session_id, wal_lsn)
);

CREATE INDEX idx_events_agent_lsn ON events(agent_id, wal_lsn);
CREATE INDEX idx_events_outbox ON events(published_to_queue, wal_lsn) WHERE published_to_queue = 0;
CREATE INDEX idx_events_unpublished_session ON events(session_id) WHERE published_to_queue = 0;

CREATE TABLE wal_page_table (
    session_id    TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    page_id       INTEGER NOT NULL,
    segment_id    INTEGER NOT NULL,
    file_offset   INTEGER NOT NULL,
    page_size     INTEGER NOT NULL,
    first_lsn     INTEGER NOT NULL,
    last_lsn      INTEGER NOT NULL,
    record_count  INTEGER NOT NULL,
    used_bytes    INTEGER NOT NULL,
    state         TEXT NOT NULL CHECK (state IN ('ACTIVE','SEALED','ARCHIVED')),
    checksum      INTEGER NOT NULL,
    span_pages    INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (session_id, page_id)
);

CREATE TABLE idempotency_keys (
    scope               TEXT NOT NULL,             -- e.g. 'event_project', 'tool_exec', 'spawn_agent', 'compact'
    request_id          TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (status IN ('IN_PROGRESS','COMPLETED','FAILED')),
    owner_execution_id  TEXT,
    result_ref          TEXT,                      -- JSON pointer / FK ID
    lease_expires_at    TEXT NOT NULL,
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    PRIMARY KEY (scope, request_id)
);

CREATE TABLE agent_dependencies (
    waiter_agent_id   TEXT NOT NULL REFERENCES agents(agent_id) ON DELETE CASCADE,
    target_agent_id   TEXT NOT NULL REFERENCES agents(agent_id) ON DELETE CASCADE,
    wait_mode         TEXT NOT NULL CHECK (wait_mode IN ('ALL','ANY')),
    satisfied         INTEGER NOT NULL DEFAULT 0,
    created_at        TEXT NOT NULL,
    PRIMARY KEY (waiter_agent_id, target_agent_id)
);

CREATE TABLE worktrees (
    worktree_id       TEXT PRIMARY KEY,
    session_id        TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    agent_id          TEXT NOT NULL UNIQUE REFERENCES agents(agent_id) ON DELETE CASCADE,
    repo_root         TEXT NOT NULL,
    worktree_path     TEXT NOT NULL UNIQUE,
    branch_name       TEXT NOT NULL,
    base_commit_sha   TEXT NOT NULL,
    head_commit_sha   TEXT,
    status            TEXT NOT NULL CHECK (status IN ('ACTIVE','READY_FOR_REVIEW','MERGED','DISCARDED','CONFLICT','CLEANED')),
    diff_stats_json   TEXT NOT NULL DEFAULT '{}',
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL
);
```

### 3.5 Three-Tier Memory & Local Durable Queue Tables

```sql
CREATE TABLE memory_items (
    memory_id          TEXT PRIMARY KEY,
    tier               TEXT NOT NULL CHECK (tier IN ('short','medium','long')),
    scope_id           TEXT NOT NULL,              -- session_id (short) | workspace_id (medium) | user_id (long)
    category           TEXT NOT NULL,              -- 'objective','decision','constraint','error','architecture','preference','workflow','fact'
    title              TEXT NOT NULL,
    content            TEXT NOT NULL,
    tags_json          TEXT NOT NULL DEFAULT '[]',
    file_paths_json    TEXT NOT NULL DEFAULT '[]', -- Associated workspace paths for precise retrieval
    source_agent_id    TEXT,
    source_wal_lsn     INTEGER,
    confidence         REAL NOT NULL DEFAULT 1.0,
    importance         REAL NOT NULL DEFAULT 0.5,
    access_count       INTEGER NOT NULL DEFAULT 0,
    is_landmark        INTEGER NOT NULL DEFAULT 0,
    superseded_by      TEXT REFERENCES memory_items(memory_id) ON DELETE SET NULL,
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL,
    last_accessed_at   TEXT NOT NULL
);

CREATE INDEX idx_memory_tier_scope ON memory_items(tier, scope_id, superseded_by);

CREATE VIRTUAL TABLE memory_fts USING fts5(
    memory_id UNINDEXED,
    title,
    content,
    tags,
    file_paths,
    tokenize = 'porter unicode61'
);

-- Used exclusively by SqliteDurableQueueAdapter (zero external broker mode)
CREATE TABLE durable_queue_messages (
    delivery_id      INTEGER PRIMARY KEY AUTOINCREMENT,
    topic            TEXT NOT NULL,
    consumer_group   TEXT NOT NULL,
    dedup_key        TEXT NOT NULL,
    envelope_json    TEXT NOT NULL,
    status           TEXT NOT NULL CHECK (status IN ('PENDING','CLAIMED','ACKED','DEAD_LETTER')),
    claimed_by       TEXT,
    lease_until      TEXT,
    available_at     TEXT NOT NULL,
    attempt          INTEGER NOT NULL DEFAULT 0,
    last_error       TEXT,
    created_at       TEXT NOT NULL,
    UNIQUE(topic, consumer_group, dedup_key)
);

CREATE INDEX idx_dq_fetch ON durable_queue_messages(topic, consumer_group, status, available_at);
```

---

## 4. Storage Layout & `--in-memory` Parity

```text
~/.harness-lite/                              # Overridable via HARNESS_HOME
├── config.toml                               # User-global config
├── models.json                               # User-global model endpoints
├── mcp.json                                  # User-global MCP servers
├── AGENTS.md                                 # Global instructions
├── history                                   # Prompt history (skipped in --in-memory)
├── global_memory.db                          # Long-Term Memory (LTM) SQLite + FTS5
└── sessions/
    ├── index.db                              # Primary SQLite database (WAL mode)
    └── <session_id>/
        ├── debug.jsonl                       # Structured diagnostics log (secrets redacted)
        ├── wal/                              # Page-Table WAL segments + page_table.idx
        └── artifacts/                        # Optional multi-MB tool output spools
```

In `--in-memory` mode:
- `index.db` and `global_memory.db` open as `sqlite3` `:memory:` (read-only hydration of `AGENTS.md`/`config.toml` only, zero writes).
- `PageTableWAL` runs as `InMemoryPageTableWAL` (same 64 KiB page abstraction in `bytearray` buffers).
- Oversized tool outputs remain capped in RAM and never create `.harness-lite/tmp/` or `artifacts/` files.
