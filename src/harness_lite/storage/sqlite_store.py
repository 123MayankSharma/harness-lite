"""Async SQLite materialized state store (WAL mode, FK cascades, separate tool_outputs)."""

from __future__ import annotations

import asyncio
import json
import shutil
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, AsyncIterator, NamedTuple

import aiosqlite
import anyio

from harness_lite.domain.errors import (
    FencingViolationError,
    StaleStateTransitionError,
)
from harness_lite.domain.events import EventEnvelope, EventType
from harness_lite.domain.models import (
    AgentRecord,
    CheckpointRecord,
    LandmarkLedger,
    MemoryItem,
    MemoryTier,
    PendingRequestRecord,
    PendingRequestStatus,
    PendingRequestType,
    PermissionMode,
    PermissionScope,
    PolicyDecision,
    PricingStatus,
    SessionRecord,
    ToolExecutionRecord,
    ToolExecutionStatus,
    ToolOutputRecord,
    ToolOutputStatus,
    WorktreeRecord,
    WorktreeStatus,
    canonical_json,
    session_name_from_prompt,
    utc_now_iso,
)
from harness_lite.domain.states import AgentState, CheckpointPhase, validate_transition
from harness_lite.storage.wal import PageTableEntry

EVENTS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS events (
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
    published_to_queue  INTEGER NOT NULL DEFAULT 0,
    payload_json        TEXT NOT NULL,
    occurred_at         TEXT NOT NULL,
    UNIQUE(session_id, wal_lsn)
);
"""

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS sessions (
    session_id         TEXT PRIMARY KEY,
    name               TEXT,
    workspace_root     TEXT NOT NULL,
    workspace_id       TEXT NOT NULL,
    status             TEXT NOT NULL CHECK (status IN ('ACTIVE','COMPLETED','CANCELLED','FAILED')),
    permission_mode    TEXT NOT NULL DEFAULT 'strict',
    sandbox_backend    TEXT NOT NULL DEFAULT 'none',
    default_model_ref  TEXT NOT NULL,
    metadata_json      TEXT NOT NULL DEFAULT '{}',
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_sessions_workspace_updated ON sessions(workspace_id, updated_at);

CREATE TABLE IF NOT EXISTS agents (
    agent_id              TEXT PRIMARY KEY,
    session_id            TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    parent_agent_id       TEXT REFERENCES agents(agent_id) ON DELETE CASCADE,
    name                  TEXT NOT NULL,
    profile               TEXT NOT NULL,
    state                 TEXT NOT NULL CHECK (state IN (
                              'CREATED','READY','RUNNING',
                              'WAITING_FOR_APPROVAL','WAITING_FOR_INPUT',
                              'PAUSED','BLOCKED',
                              'COMPLETED','FAILED','CANCELLED'
                          )),
    version               INTEGER NOT NULL DEFAULT 1,
    depth                 INTEGER NOT NULL DEFAULT 0,
    active_execution_id   TEXT,
    last_checkpoint_id    TEXT,
    model_ref             TEXT NOT NULL,
    context_window        INTEGER NOT NULL,
    working_directory     TEXT NOT NULL,
    worktree_id           TEXT,
    tool_permissions_json TEXT NOT NULL,
    step_index            INTEGER NOT NULL DEFAULT 0,
    turn_count            INTEGER NOT NULL DEFAULT 0,
    tool_call_count       INTEGER NOT NULL DEFAULT 0,
    total_input_tokens    INTEGER NOT NULL DEFAULT 0,
    total_output_tokens   INTEGER NOT NULL DEFAULT 0,
    total_cost_usd        REAL,
    pricing_status        TEXT NOT NULL DEFAULT 'unknown' CHECK (pricing_status IN ('priced','free','unknown')),
    error_code            TEXT,
    error_message         TEXT,
    created_at            TEXT NOT NULL,
    updated_at            TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_agents_session_state ON agents(session_id, state);
CREATE INDEX IF NOT EXISTS idx_agents_parent ON agents(parent_agent_id);

CREATE TABLE IF NOT EXISTS tool_outputs (
    tool_output_id     TEXT PRIMARY KEY,
    session_id         TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    agent_id           TEXT NOT NULL REFERENCES agents(agent_id) ON DELETE CASCADE,
    tool_name          TEXT NOT NULL,
    status             TEXT NOT NULL CHECK (status IN ('OK','ERROR','DENIED','CANCELLED','INTERRUPTED_UNKNOWN')),
    exit_code          INTEGER,
    content_type       TEXT NOT NULL DEFAULT 'text/plain',
    summary_text       TEXT NOT NULL,
    raw_output         TEXT,
    artifact_path      TEXT,
    output_sha256      TEXT NOT NULL,
    byte_size          INTEGER NOT NULL,
    line_count         INTEGER NOT NULL,
    truncated          INTEGER NOT NULL DEFAULT 0,
    duration_ms        INTEGER NOT NULL DEFAULT 0,
    created_at         TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tool_outputs_agent ON tool_outputs(agent_id, created_at);

CREATE TABLE IF NOT EXISTS checkpoints (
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
    wal_lsn                 INTEGER NOT NULL,
    execution_id            TEXT,
    request_id              TEXT NOT NULL,
    messages_ref_json       TEXT NOT NULL,
    compaction_state_json   TEXT,
    pending_tool_calls_json TEXT,
    remaining_timeout_s     REAL,
    token_estimate          INTEGER NOT NULL DEFAULT 0,
    created_at              TEXT NOT NULL,
    UNIQUE(agent_id, step_index, phase)
);

CREATE INDEX IF NOT EXISTS idx_checkpoints_agent_latest ON checkpoints(agent_id, wal_lsn DESC);

CREATE TABLE IF NOT EXISTS checkpoint_tool_output_refs (
    checkpoint_id  TEXT NOT NULL REFERENCES checkpoints(checkpoint_id) ON DELETE CASCADE,
    tool_output_id TEXT NOT NULL REFERENCES tool_outputs(tool_output_id) ON DELETE CASCADE,
    PRIMARY KEY (checkpoint_id, tool_output_id)
);

CREATE TABLE IF NOT EXISTS tool_executions (
    tool_execution_id  TEXT PRIMARY KEY,
    request_id         TEXT NOT NULL UNIQUE,
    session_id         TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    agent_id           TEXT NOT NULL REFERENCES agents(agent_id) ON DELETE CASCADE,
    checkpoint_id      TEXT NOT NULL REFERENCES checkpoints(checkpoint_id) ON DELETE CASCADE,
    execution_id       TEXT,
    tool_call_id       TEXT NOT NULL,
    tool_name          TEXT NOT NULL,
    args_json          TEXT NOT NULL,
    args_sha256        TEXT NOT NULL,
    working_directory  TEXT NOT NULL,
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

CREATE INDEX IF NOT EXISTS idx_tool_exec_agent ON tool_executions(agent_id, created_at);

CREATE TABLE IF NOT EXISTS pending_requests (
    pending_request_id  TEXT PRIMARY KEY,
    request_id          TEXT NOT NULL UNIQUE,
    session_id          TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    agent_id            TEXT NOT NULL REFERENCES agents(agent_id) ON DELETE CASCADE,
    checkpoint_id       TEXT NOT NULL REFERENCES checkpoints(checkpoint_id) ON DELETE CASCADE,
    request_type        TEXT NOT NULL CHECK (request_type IN ('TOOL_APPROVAL','USER_INPUT','TIMEOUT_EXTEND','CRASH_RECOVERY')),
    tool_execution_id   TEXT REFERENCES tool_executions(tool_execution_id) ON DELETE CASCADE,
    bound_tool_name     TEXT,
    bound_args_sha256   TEXT,
    bound_working_dir   TEXT,
    binding_fingerprint TEXT,
    payload_json        TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (status IN ('PENDING','APPROVED','DENIED','ANSWERED','CANCELLED','EXPIRED')),
    resolution_json     TEXT,
    resolved_by         TEXT,
    consumed_at         TEXT,
    created_at          TEXT NOT NULL,
    resolved_at         TEXT
);

CREATE INDEX IF NOT EXISTS idx_pending_requests_status ON pending_requests(session_id, status, created_at);

""" + EVENTS_TABLE_SQL + """

CREATE INDEX IF NOT EXISTS idx_events_agent_lsn ON events(agent_id, wal_lsn);
CREATE INDEX IF NOT EXISTS idx_events_outbox ON events(published_to_queue, wal_lsn) WHERE published_to_queue = 0;
CREATE INDEX IF NOT EXISTS idx_events_unpublished_session ON events(session_id) WHERE published_to_queue = 0;

CREATE TABLE IF NOT EXISTS wal_page_table (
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

CREATE TABLE IF NOT EXISTS idempotency_keys (
    scope               TEXT NOT NULL,
    request_id          TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (status IN ('IN_PROGRESS','COMPLETED','FAILED')),
    owner_execution_id  TEXT,
    result_ref          TEXT,
    lease_expires_at    TEXT NOT NULL,
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    PRIMARY KEY (scope, request_id)
);

CREATE TABLE IF NOT EXISTS agent_dependencies (
    waiter_agent_id   TEXT NOT NULL REFERENCES agents(agent_id) ON DELETE CASCADE,
    target_agent_id   TEXT NOT NULL REFERENCES agents(agent_id) ON DELETE CASCADE,
    wait_mode         TEXT NOT NULL CHECK (wait_mode IN ('ALL','ANY')),
    satisfied         INTEGER NOT NULL DEFAULT 0,
    created_at        TEXT NOT NULL,
    PRIMARY KEY (waiter_agent_id, target_agent_id)
);

CREATE TABLE IF NOT EXISTS worktrees (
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

CREATE TABLE IF NOT EXISTS memory_items (
    memory_id          TEXT PRIMARY KEY,
    tier               TEXT NOT NULL CHECK (tier IN ('short','medium','long')),
    scope_id           TEXT NOT NULL,
    category           TEXT NOT NULL,
    title              TEXT NOT NULL,
    content            TEXT NOT NULL,
    tags_json          TEXT NOT NULL DEFAULT '[]',
    file_paths_json    TEXT NOT NULL DEFAULT '[]',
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

CREATE INDEX IF NOT EXISTS idx_memory_tier_scope ON memory_items(tier, scope_id, superseded_by);

CREATE VIRTUAL TABLE IF NOT EXISTS memory_fts USING fts5(
    memory_id UNINDEXED,
    title,
    content,
    tags,
    file_paths,
    tokenize = 'porter unicode61'
);

CREATE TABLE IF NOT EXISTS durable_queue_messages (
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

CREATE INDEX IF NOT EXISTS idx_dq_fetch ON durable_queue_messages(topic, consumer_group, status, available_at);
"""


SCHEMA_VERSION = 4


class SessionSummary(NamedTuple):
    session_id: str
    status: str
    updated_at: str
    name: str | None
    progress: str


class SqliteStateStore:
    """Async SQLite store with serialized write transactions and full relational schema."""

    def __init__(self, db_path: Path | str = ":memory:", *, strict_durability: bool = False) -> None:
        self.db_path = str(db_path)
        self.is_in_memory = self.db_path == ":memory:"
        self.strict_durability = strict_durability
        self._conn: aiosqlite.Connection | None = None
        self._tx_lock = asyncio.Lock()
        self.migrated_from_legacy_backup: Path | None = None

    @staticmethod
    async def _has_incompatible_legacy_schema(conn: aiosqlite.Connection) -> bool:
        cur = await conn.execute("PRAGMA user_version;")
        ver_row = await cur.fetchone()
        user_version = int(ver_row[0]) if ver_row else 0
        if user_version >= SCHEMA_VERSION:
            return False

        tcur = await conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('agents', 'sessions')"
        )
        tables = {r["name"] for r in await tcur.fetchall()}
        if not tables:
            return False

        if "agents" in tables:
            acur = await conn.execute("PRAGMA table_info(agents);")
            cols = {r["name"] for r in await acur.fetchall()}
            if "state" not in cols or "version" not in cols:
                return True

        if "sessions" in tables:
            scur = await conn.execute("PRAGMA table_info(sessions);")
            cols = {r["name"] for r in await scur.fetchall()}
            if "workspace_id" not in cols or "default_model_ref" not in cols:
                return True

        return False

    def _archive_legacy_database(self) -> Path:
        src = Path(self.db_path)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        backup = src.with_name(f"{src.stem}.v1.bak.{stamp}{src.suffix}")
        suffix_idx = 1
        while backup.exists():
            backup = src.with_name(f"{src.stem}.v1.bak.{stamp}_{suffix_idx}{src.suffix}")
            suffix_idx += 1

        shutil.move(str(src), str(backup))
        for sidecar_ext in ("-wal", "-shm"):
            sidecar = Path(f"{self.db_path}{sidecar_ext}")
            if sidecar.exists():
                shutil.move(str(sidecar), f"{backup}{sidecar_ext}")
        return backup

    async def open(self) -> None:
        if not self.is_in_memory:
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        # isolation_level=None puts sqlite3 in manual transaction control (BEGIN IMMEDIATE / COMMIT)
        self._conn = await aiosqlite.connect(self.db_path, isolation_level=None)
        self._conn.row_factory = aiosqlite.Row

        # Detect incompatible harness-lite v1 SQLite database and archive it non-destructively
        if not self.is_in_memory and await self._has_incompatible_legacy_schema(self._conn):
            await self._conn.close()
            self._conn = None
            self.migrated_from_legacy_backup = self._archive_legacy_database()
            self._conn = await aiosqlite.connect(self.db_path, isolation_level=None)
            self._conn.row_factory = aiosqlite.Row

        await self._conn.execute("PRAGMA foreign_keys = ON;")
        await self._conn.execute("PRAGMA busy_timeout = 5000;")
        if not self.is_in_memory:
            await self._conn.execute("PRAGMA journal_mode = WAL;")
            sync_mode = "FULL" if self.strict_durability else "NORMAL"
            await self._conn.execute(f"PRAGMA synchronous = {sync_mode};")
        try:
            await self._migrate_session_event_keys()
            await self._conn.executescript(SCHEMA_SQL)
            await self._migrate_session_names()
            await self._conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION};")
        except BaseException:
            await self.close()
            raise

    async def _migrate_session_event_keys(self) -> None:
        """Replace v2's database-wide LSN uniqueness with one sequence per session WAL."""
        version = await self.conn.execute("PRAGMA user_version")
        if (await version.fetchone())[0] >= 3:
            return
        async with self.transaction() as conn:
            table = await conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='events'")
            if await table.fetchone():
                await conn.execute("ALTER TABLE events RENAME TO events_v2")
                await conn.execute(EVENTS_TABLE_SQL)
                await conn.execute("INSERT INTO events SELECT * FROM events_v2")
                await conn.execute("DROP TABLE events_v2")

    async def _migrate_session_names(self) -> None:
        """Name existing sessions and correct the stale activity times recorded before v4."""
        version = await self.conn.execute("PRAGMA user_version")
        if (await version.fetchone())[0] >= 4:
            return
        async with self.transaction() as conn:
            columns = await conn.execute("PRAGMA table_info(sessions)")
            if "name" not in {row["name"] for row in await columns.fetchall()}:
                await conn.execute("ALTER TABLE sessions ADD COLUMN name TEXT")
            await conn.execute(
                """
                UPDATE sessions SET updated_at = MAX(updated_at, COALESCE(
                    (SELECT MAX(a.updated_at) FROM agents a WHERE a.session_id = sessions.session_id),
                    updated_at
                ))
                """
            )
            prompts = await conn.execute(
                """
                SELECT s.session_id, (
                    SELECT json_extract(c.messages_ref_json, '$[0].content')
                    FROM agents a JOIN checkpoints c ON c.agent_id = a.agent_id
                    WHERE a.session_id = s.session_id AND a.parent_agent_id IS NULL
                      AND json_extract(c.messages_ref_json, '$[0].role') = 'user'
                    ORDER BY c.step_index, c.rowid LIMIT 1
                ) AS prompt
                FROM sessions s WHERE s.name IS NULL
                """
            )
            for row in await prompts.fetchall():
                await conn.execute(
                    "UPDATE sessions SET name = ? WHERE session_id = ?",
                    (session_name_from_prompt(str(row["prompt"] or "")), row["session_id"]),
                )

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("SqliteStateStore is not open")
        return self._conn

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[aiosqlite.Connection]:
        """Serialize BEGIN IMMEDIATE transactions on the shared async connection."""
        async with self._tx_lock:
            conn = self.conn
            try:
                await conn.execute("BEGIN IMMEDIATE;")
                yield conn
            except BaseException:
                with anyio.CancelScope(shield=True):
                    # A cancelled BEGIN still runs on the SQLite thread; wait for it before checking.
                    await conn.execute("SELECT 1;")
                    if conn.in_transaction:
                        await conn.execute("ROLLBACK;")
                raise
            else:
                await conn.execute("COMMIT;")

    # ------------------------------------------------------------------
    # Sessions
    # ------------------------------------------------------------------

    async def create_session(self, session: SessionRecord) -> SessionRecord:
        async with self.transaction() as conn:
            await conn.execute(
                """
                INSERT INTO sessions (
                    session_id, name, workspace_root, workspace_id, status, permission_mode,
                    sandbox_backend, default_model_ref, metadata_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    session.session_id,
                    session.name,
                    session.workspace_root,
                    session.workspace_id,
                    session.status,
                    session.permission_mode.value,
                    session.sandbox_backend,
                    session.default_model_ref,
                    canonical_json(session.metadata),
                    session.created_at,
                    session.updated_at,
                ),
            )
        return session

    async def get_session(self, session_id: str) -> SessionRecord | None:
        cur = await self.conn.execute(
            "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
        )
        row = await cur.fetchone()
        return self._row_to_session(row) if row else None

    async def get_latest_session(
        self, *, workspace_id: str, exclude_session_id: str | None = None
    ) -> SessionRecord | None:
        """Most recently active session, preferring any with work over never-used ones."""
        cur = await self.conn.execute(
            """
            SELECT * FROM sessions AS s WHERE workspace_id = ? AND session_id IS NOT ?
            ORDER BY EXISTS (
                SELECT 1 FROM agents WHERE session_id = s.session_id AND state <> 'CREATED'
            ) DESC, updated_at DESC, rowid DESC LIMIT 1
            """,
            (workspace_id, exclude_session_id),
        )
        row = await cur.fetchone()
        return self._row_to_session(row) if row else None

    async def list_session_summaries(
        self, *, workspace_id: str, limit: int = 20, offset: int = 0
    ) -> list[SessionSummary]:
        cur = await self.conn.execute(
            """
            SELECT session_id, status, updated_at, name, COALESCE((
                SELECT CASE
                    WHEN MAX(state IN ('WAITING_FOR_APPROVAL', 'WAITING_FOR_INPUT')) THEN 'needs input'
                    WHEN MAX(state IN ('READY', 'RUNNING', 'BLOCKED', 'PAUSED')) THEN 'interrupted'
                    ELSE lower(MAX(CASE WHEN parent_agent_id IS NULL THEN state END))
                END
                FROM agents WHERE session_id = s.session_id
            ), 'created') AS progress
            FROM sessions AS s
            WHERE workspace_id = ?
            ORDER BY updated_at DESC, rowid DESC LIMIT ? OFFSET ?
            """,
            (workspace_id, max(0, limit), max(0, offset)),
        )
        return [SessionSummary(*row) for row in await cur.fetchall()]

    async def list_session_ids(
        self, *, workspace_id: str, exclude_session_id: str, query: str = "", limit: int = 12
    ) -> list[str]:
        cur = await self.conn.execute(
            """
            SELECT session_id FROM sessions
            WHERE workspace_id = ? AND session_id <> ?
              AND instr(lower(session_id), lower(?)) > 0
            ORDER BY updated_at DESC, rowid DESC LIMIT ?
            """,
            (workspace_id, exclude_session_id, query, max(0, limit)),
        )
        return [row["session_id"] for row in await cur.fetchall()]

    async def list_sessions(self, *, workspace_id: str | None = None) -> list[SessionRecord]:
        if workspace_id:
            cur = await self.conn.execute(
                "SELECT * FROM sessions WHERE workspace_id = ? ORDER BY updated_at DESC",
                (workspace_id,),
            )
        else:
            cur = await self.conn.execute("SELECT * FROM sessions ORDER BY updated_at DESC")
        return [self._row_to_session(r) for r in await cur.fetchall()]

    async def delete_session(self, session_id: str) -> bool:
        async with self.transaction() as conn:
            cur = await conn.execute("DELETE FROM sessions WHERE session_id = ?", (session_id,))
            return cur.rowcount > 0

    async def update_session_status(self, session_id: str, status: str) -> None:
        async with self.transaction() as conn:
            await conn.execute(
                "UPDATE sessions SET status = ?, updated_at = ? WHERE session_id = ?",
                (status, utc_now_iso(), session_id),
            )

    @staticmethod
    def _row_to_session(row: aiosqlite.Row) -> SessionRecord:
        return SessionRecord(
            session_id=row["session_id"],
            name=row["name"],
            workspace_root=row["workspace_root"],
            workspace_id=row["workspace_id"],
            status=row["status"],
            permission_mode=PermissionMode(row["permission_mode"]),
            sandbox_backend=row["sandbox_backend"],
            default_model_ref=row["default_model_ref"],
            metadata=json.loads(row["metadata_json"]),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    # ------------------------------------------------------------------
    # Agents & Atomic State Machine Transitions
    # ------------------------------------------------------------------

    async def create_agent(self, agent: AgentRecord) -> AgentRecord:
        async with self.transaction() as conn:
            await conn.execute(
                """
                INSERT INTO agents (
                    agent_id, session_id, parent_agent_id, name, profile, state, version, depth,
                    active_execution_id, last_checkpoint_id, model_ref, context_window,
                    working_directory, worktree_id, tool_permissions_json, step_index,
                    turn_count, tool_call_count, total_input_tokens, total_output_tokens,
                    total_cost_usd, pricing_status, error_code, error_message, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    agent.agent_id,
                    agent.session_id,
                    agent.parent_agent_id,
                    agent.name,
                    agent.profile,
                    agent.state.value,
                    agent.version,
                    agent.depth,
                    agent.active_execution_id,
                    agent.last_checkpoint_id,
                    agent.model_ref,
                    agent.context_window,
                    agent.working_directory,
                    agent.worktree_id,
                    agent.tool_permissions.model_dump_json(),
                    agent.step_index,
                    agent.turn_count,
                    agent.tool_call_count,
                    agent.total_input_tokens,
                    agent.total_output_tokens,
                    agent.total_cost_usd,
                    agent.pricing_status.value,
                    agent.error_code,
                    agent.error_message,
                    agent.created_at,
                    agent.updated_at,
                ),
            )
        return agent

    async def get_agent(self, agent_id: str) -> AgentRecord | None:
        cur = await self.conn.execute("SELECT * FROM agents WHERE agent_id = ?", (agent_id,))
        row = await cur.fetchone()
        return self._row_to_agent(row) if row else None

    async def list_agents(
        self, session_id: str, *, state: AgentState | None = None
    ) -> list[AgentRecord]:
        if state is not None:
            cur = await self.conn.execute(
                "SELECT * FROM agents WHERE session_id = ? AND state = ? ORDER BY created_at ASC",
                (session_id, state.value),
            )
        else:
            cur = await self.conn.execute(
                "SELECT * FROM agents WHERE session_id = ? ORDER BY created_at ASC",
                (session_id,),
            )
        return [self._row_to_agent(r) for r in await cur.fetchall()]

    async def list_ready_agents(self, session_id: str | None = None) -> list[AgentRecord]:
        if session_id:
            cur = await self.conn.execute(
                "SELECT * FROM agents WHERE session_id = ? AND state = 'READY' ORDER BY updated_at ASC",
                (session_id,),
            )
        else:
            cur = await self.conn.execute(
                "SELECT * FROM agents WHERE state = 'READY' ORDER BY updated_at ASC"
            )
        return [self._row_to_agent(r) for r in await cur.fetchall()]

    async def list_descendant_agent_ids(self, root_agent_id: str) -> list[str]:
        cur = await self.conn.execute(
            """
            WITH RECURSIVE tree(aid) AS (
                SELECT agent_id FROM agents WHERE parent_agent_id = ?
                UNION ALL
                SELECT a.agent_id FROM agents a JOIN tree t ON a.parent_agent_id = t.aid
            )
            SELECT aid FROM tree
            """,
            (root_agent_id,),
        )
        return [r["aid"] for r in await cur.fetchall()]

    async def transition_agent_state(
        self,
        *,
        agent_id: str,
        expected_state: AgentState,
        expected_version: int,
        next_state: AgentState,
        active_execution_id: str | None = None,
        clear_execution_id: bool = False,
        expected_execution_id: str | None = None,
        last_checkpoint_id: str | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
        allow_rearm_terminal: bool = False,
    ) -> AgentRecord:
        """Atomically transition an agent using optimistic locking + optional execution fencing."""
        validate_transition(
            expected_state, next_state, allow_rearm_terminal=allow_rearm_terminal
        )
        now = utc_now_iso()
        async with self.transaction() as conn:
            cur = await conn.execute("SELECT * FROM agents WHERE agent_id = ?", (agent_id,))
            row = await cur.fetchone()
            if row is None:
                raise StaleStateTransitionError(f"Agent {agent_id} does not exist")
            if expected_execution_id is not None and row["active_execution_id"] != expected_execution_id:
                raise FencingViolationError(
                    f"Fencing violation for agent {agent_id}: expected execution_id "
                    f"{expected_execution_id!r}, active is {row['active_execution_id']!r}"
                )
            new_exec_id = None if clear_execution_id else (
                active_execution_id if active_execution_id is not None else row["active_execution_id"]
            )
            upd = await conn.execute(
                """
                UPDATE agents
                SET state = ?,
                    version = version + 1,
                    active_execution_id = ?,
                    last_checkpoint_id = COALESCE(?, last_checkpoint_id),
                    error_code = COALESCE(?, error_code),
                    error_message = COALESCE(?, error_message),
                    updated_at = ?
                WHERE agent_id = ? AND state = ? AND version = ?
                """,
                (
                    next_state.value,
                    new_exec_id,
                    last_checkpoint_id,
                    error_code,
                    error_message,
                    now,
                    agent_id,
                    expected_state.value,
                    expected_version,
                ),
            )
            if upd.rowcount == 0:
                raise StaleStateTransitionError(
                    f"Stale state transition on agent {agent_id}: expected "
                    f"({expected_state.value}, v={expected_version}), "
                    f"found ({row['state']}, v={row['version']})"
                )
            cur2 = await conn.execute("SELECT * FROM agents WHERE agent_id = ?", (agent_id,))
            updated = await cur2.fetchone()
            assert updated is not None
            return self._row_to_agent(updated)

    async def update_agent_metrics(
        self,
        agent_id: str,
        *,
        step_index: int | None = None,
        turn_delta: int = 0,
        tool_call_delta: int = 0,
        input_tokens_delta: int = 0,
        output_tokens_delta: int = 0,
        cost_delta_usd: float | None = None,
        pricing_status: PricingStatus | None = None,
        model_ref: str | None = None,
        context_window: int | None = None,
        worktree_id: str | None = None,
        working_directory: str | None = None,
    ) -> None:
        async with self.transaction() as conn:
            cur = await conn.execute(
                "SELECT total_cost_usd, pricing_status FROM agents WHERE agent_id = ?",
                (agent_id,),
            )
            row = await cur.fetchone()
            if row is None:
                return
            current_cost = row["total_cost_usd"]
            new_cost = current_cost
            if cost_delta_usd is not None:
                new_cost = (current_cost or 0.0) + cost_delta_usd
            await conn.execute(
                """
                UPDATE agents
                SET step_index = COALESCE(?, step_index),
                    turn_count = turn_count + ?,
                    tool_call_count = tool_call_count + ?,
                    total_input_tokens = total_input_tokens + ?,
                    total_output_tokens = total_output_tokens + ?,
                    total_cost_usd = ?,
                    pricing_status = COALESCE(?, pricing_status),
                    model_ref = COALESCE(?, model_ref),
                    context_window = COALESCE(?, context_window),
                    worktree_id = COALESCE(?, worktree_id),
                    working_directory = COALESCE(?, working_directory),
                    updated_at = ?
                WHERE agent_id = ?
                """,
                (
                    step_index,
                    turn_delta,
                    tool_call_delta,
                    input_tokens_delta,
                    output_tokens_delta,
                    new_cost,
                    pricing_status.value if pricing_status else None,
                    model_ref,
                    context_window,
                    worktree_id,
                    working_directory,
                    utc_now_iso(),
                    agent_id,
                ),
            )

    @staticmethod
    def _row_to_agent(row: aiosqlite.Row) -> AgentRecord:
        return AgentRecord(
            agent_id=row["agent_id"],
            session_id=row["session_id"],
            parent_agent_id=row["parent_agent_id"],
            name=row["name"],
            profile=row["profile"],
            state=AgentState(row["state"]),
            version=row["version"],
            depth=row["depth"],
            active_execution_id=row["active_execution_id"],
            last_checkpoint_id=row["last_checkpoint_id"],
            model_ref=row["model_ref"],
            context_window=row["context_window"],
            working_directory=row["working_directory"],
            worktree_id=row["worktree_id"],
            tool_permissions=PermissionScope.model_validate_json(row["tool_permissions_json"]),
            step_index=row["step_index"],
            turn_count=row["turn_count"],
            tool_call_count=row["tool_call_count"],
            total_input_tokens=row["total_input_tokens"],
            total_output_tokens=row["total_output_tokens"],
            total_cost_usd=row["total_cost_usd"],
            pricing_status=PricingStatus(row["pricing_status"]),
            error_code=row["error_code"],
            error_message=row["error_message"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    # ------------------------------------------------------------------
    # Tool Outputs (Separate table referenced by FK from checkpoints)
    # ------------------------------------------------------------------

    async def save_tool_output(self, output: ToolOutputRecord) -> ToolOutputRecord:
        async with self.transaction() as conn:
            await conn.execute(
                """
                INSERT OR IGNORE INTO tool_outputs (
                    tool_output_id, session_id, agent_id, tool_name, status, exit_code,
                    content_type, summary_text, raw_output, artifact_path, output_sha256,
                    byte_size, line_count, truncated, duration_ms, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    output.tool_output_id,
                    output.session_id,
                    output.agent_id,
                    output.tool_name,
                    output.status.value,
                    output.exit_code,
                    output.content_type,
                    output.summary_text,
                    output.raw_output,
                    output.artifact_path,
                    output.output_sha256,
                    output.byte_size,
                    output.line_count,
                    1 if output.truncated else 0,
                    output.duration_ms,
                    output.created_at,
                ),
            )
        return output

    async def get_tool_output(self, tool_output_id: str) -> ToolOutputRecord | None:
        cur = await self.conn.execute(
            "SELECT * FROM tool_outputs WHERE tool_output_id = ?", (tool_output_id,)
        )
        row = await cur.fetchone()
        return self._row_to_tool_output(row) if row else None

    async def list_tool_outputs(self, agent_id: str) -> list[ToolOutputRecord]:
        cur = await self.conn.execute(
            "SELECT * FROM tool_outputs WHERE agent_id = ? ORDER BY created_at ASC",
            (agent_id,),
        )
        return [self._row_to_tool_output(r) for r in await cur.fetchall()]

    @staticmethod
    def _row_to_tool_output(row: aiosqlite.Row) -> ToolOutputRecord:
        return ToolOutputRecord(
            tool_output_id=row["tool_output_id"],
            session_id=row["session_id"],
            agent_id=row["agent_id"],
            tool_name=row["tool_name"],
            status=ToolOutputStatus(row["status"]),
            exit_code=row["exit_code"],
            content_type=row["content_type"],
            summary_text=row["summary_text"],
            raw_output=row["raw_output"],
            artifact_path=row["artifact_path"],
            output_sha256=row["output_sha256"],
            byte_size=row["byte_size"],
            line_count=row["line_count"],
            truncated=bool(row["truncated"]),
            duration_ms=row["duration_ms"],
            created_at=row["created_at"],
        )

    # ------------------------------------------------------------------
    # Checkpoints (Store FK references to tool_outputs, never raw blobs)
    # ------------------------------------------------------------------

    async def save_checkpoint(self, cp: CheckpointRecord) -> CheckpointRecord:
        # Automatically collect any tool_output_id FKs embedded in messages_ref
        collected_tout_ids = set(cp.tool_output_ids)
        for msg in cp.messages_ref:
            if isinstance(msg, dict):
                tid = msg.get("tool_output_id")
                if isinstance(tid, str) and tid:
                    collected_tout_ids.add(tid)
                # Guard against accidentally bloating checkpoints with raw tool blobs
                if msg.get("role") == "tool" and "raw_output" in msg:
                    raise ValueError(
                        "Checkpoints must reference tool_outputs via tool_output_id FK, "
                        "not inline raw_output blobs"
                    )
        all_tout_ids = sorted(collected_tout_ids)

        async with self.transaction() as conn:
            # Idempotent by (agent_id, step_index, phase)
            cur = await conn.execute(
                """
                SELECT checkpoint_id FROM checkpoints
                WHERE agent_id = ? AND step_index = ? AND phase = ?
                """,
                (cp.agent_id, cp.step_index, cp.phase.value),
            )
            existing = await cur.fetchone()
            if existing is not None:
                # Update existing checkpoint in place idempotently
                cp_id = existing["checkpoint_id"]
                await conn.execute(
                    """
                    UPDATE checkpoints
                    SET agent_state = ?, wal_lsn = ?, execution_id = ?, request_id = ?,
                        messages_ref_json = ?, compaction_state_json = ?,
                        pending_tool_calls_json = ?, remaining_timeout_s = ?, token_estimate = ?
                    WHERE checkpoint_id = ?
                    """,
                    (
                        cp.agent_state.value,
                        cp.wal_lsn,
                        cp.execution_id,
                        cp.request_id,
                        canonical_json(cp.messages_ref),
                        cp.compaction_state.model_dump_json() if cp.compaction_state else None,
                        canonical_json(cp.pending_tool_calls) if cp.pending_tool_calls else None,
                        cp.remaining_timeout_s,
                        cp.token_estimate,
                        cp_id,
                    ),
                )
                cp = cp.model_copy(update={"checkpoint_id": cp_id, "tool_output_ids": all_tout_ids})
            else:
                await conn.execute(
                    """
                    INSERT INTO checkpoints (
                        checkpoint_id, session_id, agent_id, step_index, phase, agent_state,
                        wal_lsn, execution_id, request_id, messages_ref_json,
                        compaction_state_json, pending_tool_calls_json, remaining_timeout_s,
                        token_estimate, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        cp.checkpoint_id,
                        cp.session_id,
                        cp.agent_id,
                        cp.step_index,
                        cp.phase.value,
                        cp.agent_state.value,
                        cp.wal_lsn,
                        cp.execution_id,
                        cp.request_id,
                        canonical_json(cp.messages_ref),
                        cp.compaction_state.model_dump_json() if cp.compaction_state else None,
                        canonical_json(cp.pending_tool_calls) if cp.pending_tool_calls else None,
                        cp.remaining_timeout_s,
                        cp.token_estimate,
                        cp.created_at,
                    ),
                )
                cp = cp.model_copy(update={"tool_output_ids": all_tout_ids})

            for tout_id in all_tout_ids:
                await conn.execute(
                    """
                    INSERT OR IGNORE INTO checkpoint_tool_output_refs (checkpoint_id, tool_output_id)
                    VALUES (?, ?)
                    """,
                    (cp.checkpoint_id, tout_id),
                )

            await conn.execute(
                "UPDATE agents SET last_checkpoint_id = ?, updated_at = ? WHERE agent_id = ?",
                (cp.checkpoint_id, utc_now_iso(), cp.agent_id),
            )
        return cp

    async def get_checkpoint(self, checkpoint_id: str) -> CheckpointRecord | None:
        cur = await self.conn.execute(
            "SELECT * FROM checkpoints WHERE checkpoint_id = ?", (checkpoint_id,)
        )
        row = await cur.fetchone()
        if row is None:
            return None
        refs = await self.conn.execute(
            "SELECT tool_output_id FROM checkpoint_tool_output_refs WHERE checkpoint_id = ?",
            (checkpoint_id,),
        )
        tout_ids = [r["tool_output_id"] for r in await refs.fetchall()]
        return self._row_to_checkpoint(row, tout_ids)

    async def get_latest_checkpoint(self, agent_id: str) -> CheckpointRecord | None:
        # Prefer the authoritative pointer updated atomically on every save_checkpoint
        acur = await self.conn.execute(
            "SELECT last_checkpoint_id FROM agents WHERE agent_id = ?", (agent_id,)
        )
        arow = await acur.fetchone()
        if arow is not None and arow["last_checkpoint_id"]:
            cp = await self.get_checkpoint(arow["last_checkpoint_id"])
            if cp is not None:
                return cp

        cur = await self.conn.execute(
            """
            SELECT * FROM checkpoints
            WHERE agent_id = ?
            ORDER BY step_index DESC, wal_lsn DESC, rowid DESC
            LIMIT 1
            """,
            (agent_id,),
        )
        row = await cur.fetchone()
        if row is None:
            return None
        refs = await self.conn.execute(
            "SELECT tool_output_id FROM checkpoint_tool_output_refs WHERE checkpoint_id = ?",
            (row["checkpoint_id"],),
        )
        tout_ids = [r["tool_output_id"] for r in await refs.fetchall()]
        return self._row_to_checkpoint(row, tout_ids)

    @staticmethod
    def _row_to_checkpoint(row: aiosqlite.Row, tout_ids: list[str]) -> CheckpointRecord:
        compaction = (
            LandmarkLedger.model_validate_json(row["compaction_state_json"])
            if row["compaction_state_json"]
            else None
        )
        pending_calls = (
            json.loads(row["pending_tool_calls_json"])
            if row["pending_tool_calls_json"]
            else []
        )
        return CheckpointRecord(
            checkpoint_id=row["checkpoint_id"],
            session_id=row["session_id"],
            agent_id=row["agent_id"],
            step_index=row["step_index"],
            phase=CheckpointPhase(row["phase"]),
            agent_state=AgentState(row["agent_state"]),
            wal_lsn=row["wal_lsn"],
            execution_id=row["execution_id"],
            request_id=row["request_id"],
            messages_ref=json.loads(row["messages_ref_json"]),
            compaction_state=compaction,
            pending_tool_calls=pending_calls,
            remaining_timeout_s=row["remaining_timeout_s"],
            token_estimate=row["token_estimate"],
            tool_output_ids=tout_ids,
            created_at=row["created_at"],
        )

    # ------------------------------------------------------------------
    # Tool Executions
    # ------------------------------------------------------------------

    async def upsert_tool_execution(self, rec: ToolExecutionRecord) -> ToolExecutionRecord:
        async with self.transaction() as conn:
            cur = await conn.execute(
                "SELECT * FROM tool_executions WHERE request_id = ?", (rec.request_id,)
            )
            existing = await cur.fetchone()
            if existing is not None:
                return self._row_to_tool_exec(existing)
            await conn.execute(
                """
                INSERT INTO tool_executions (
                    tool_execution_id, request_id, session_id, agent_id, checkpoint_id,
                    execution_id, tool_call_id, tool_name, args_json, args_sha256,
                    working_directory, policy_decision, status, tool_output_id,
                    diff_preview, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    rec.tool_execution_id,
                    rec.request_id,
                    rec.session_id,
                    rec.agent_id,
                    rec.checkpoint_id,
                    rec.execution_id,
                    rec.tool_call_id,
                    rec.tool_name,
                    canonical_json(rec.arguments),
                    rec.args_sha256,
                    rec.working_directory,
                    rec.policy_decision.value,
                    rec.status.value,
                    rec.tool_output_id,
                    rec.diff_preview,
                    rec.created_at,
                    rec.updated_at,
                ),
            )
        return rec

    async def get_tool_execution_by_request(self, request_id: str) -> ToolExecutionRecord | None:
        cur = await self.conn.execute(
            "SELECT * FROM tool_executions WHERE request_id = ?", (request_id,)
        )
        row = await cur.fetchone()
        return self._row_to_tool_exec(row) if row else None

    async def get_tool_execution(self, tool_execution_id: str) -> ToolExecutionRecord | None:
        cur = await self.conn.execute(
            "SELECT * FROM tool_executions WHERE tool_execution_id = ?", (tool_execution_id,)
        )
        row = await cur.fetchone()
        return self._row_to_tool_exec(row) if row else None

    async def update_tool_execution_status(
        self,
        tool_execution_id: str,
        *,
        status: ToolExecutionStatus,
        execution_id: str | None = None,
        tool_output_id: str | None = None,
    ) -> None:
        async with self.transaction() as conn:
            await conn.execute(
                """
                UPDATE tool_executions
                SET status = ?,
                    execution_id = COALESCE(?, execution_id),
                    tool_output_id = COALESCE(?, tool_output_id),
                    updated_at = ?
                WHERE tool_execution_id = ?
                """,
                (status.value, execution_id, tool_output_id, utc_now_iso(), tool_execution_id),
            )

    async def list_tool_executions(
        self, agent_id: str, *, status: ToolExecutionStatus | None = None
    ) -> list[ToolExecutionRecord]:
        if status:
            cur = await self.conn.execute(
                "SELECT * FROM tool_executions WHERE agent_id = ? AND status = ? ORDER BY created_at ASC",
                (agent_id, status.value),
            )
        else:
            cur = await self.conn.execute(
                "SELECT * FROM tool_executions WHERE agent_id = ? ORDER BY created_at ASC",
                (agent_id,),
            )
        return [self._row_to_tool_exec(r) for r in await cur.fetchall()]

    @staticmethod
    def _row_to_tool_exec(row: aiosqlite.Row) -> ToolExecutionRecord:
        return ToolExecutionRecord(
            tool_execution_id=row["tool_execution_id"],
            request_id=row["request_id"],
            session_id=row["session_id"],
            agent_id=row["agent_id"],
            checkpoint_id=row["checkpoint_id"],
            execution_id=row["execution_id"],
            tool_call_id=row["tool_call_id"],
            tool_name=row["tool_name"],
            arguments=json.loads(row["args_json"]),
            args_sha256=row["args_sha256"],
            working_directory=row["working_directory"],
            policy_decision=PolicyDecision(row["policy_decision"]),
            status=ToolExecutionStatus(row["status"]),
            tool_output_id=row["tool_output_id"],
            diff_preview=row["diff_preview"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    # ------------------------------------------------------------------
    # Pending HITL Requests (Indefinite durable waits + single-use consume)
    # ------------------------------------------------------------------

    async def create_pending_request(self, req: PendingRequestRecord) -> PendingRequestRecord:
        async with self.transaction() as conn:
            cur = await conn.execute(
                "SELECT * FROM pending_requests WHERE request_id = ?", (req.request_id,)
            )
            existing = await cur.fetchone()
            if existing is not None:
                return self._row_to_pending_request(existing)
            await conn.execute(
                """
                INSERT INTO pending_requests (
                    pending_request_id, request_id, session_id, agent_id, checkpoint_id,
                    request_type, tool_execution_id, bound_tool_name, bound_args_sha256,
                    bound_working_dir, binding_fingerprint, payload_json, status,
                    resolution_json, resolved_by, consumed_at, created_at, resolved_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    req.pending_request_id,
                    req.request_id,
                    req.session_id,
                    req.agent_id,
                    req.checkpoint_id,
                    req.request_type.value,
                    req.tool_execution_id,
                    req.bound_tool_name,
                    req.bound_args_sha256,
                    req.bound_working_dir,
                    req.binding_fingerprint,
                    canonical_json(req.payload),
                    req.status.value,
                    canonical_json(req.resolution) if req.resolution is not None else None,
                    req.resolved_by,
                    req.consumed_at,
                    req.created_at,
                    req.resolved_at,
                ),
            )
        return req

    async def get_pending_request(self, pending_request_id: str) -> PendingRequestRecord | None:
        cur = await self.conn.execute(
            "SELECT * FROM pending_requests WHERE pending_request_id = ?",
            (pending_request_id,),
        )
        row = await cur.fetchone()
        return self._row_to_pending_request(row) if row else None

    async def get_pending_request_by_request_id(
        self, request_id: str
    ) -> PendingRequestRecord | None:
        cur = await self.conn.execute(
            "SELECT * FROM pending_requests WHERE request_id = ?", (request_id,)
        )
        row = await cur.fetchone()
        return self._row_to_pending_request(row) if row else None

    async def list_pending_requests(
        self,
        session_id: str,
        *,
        status: PendingRequestStatus | None = PendingRequestStatus.PENDING,
        agent_id: str | None = None,
    ) -> list[PendingRequestRecord]:
        clauses = ["session_id = ?"]
        params: list[Any] = [session_id]
        if status is not None:
            clauses.append("status = ?")
            params.append(status.value)
        if agent_id is not None:
            clauses.append("agent_id = ?")
            params.append(agent_id)
        sql = f"SELECT * FROM pending_requests WHERE {' AND '.join(clauses)} ORDER BY created_at ASC"
        cur = await self.conn.execute(sql, tuple(params))
        return [self._row_to_pending_request(r) for r in await cur.fetchall()]

    async def resolve_pending_request(
        self,
        pending_request_id: str,
        *,
        new_status: PendingRequestStatus,
        resolution: dict[str, Any],
        resolved_by: str = "user",
    ) -> PendingRequestRecord | None:
        """Atomically resolve a PENDING request (returns None if already resolved)."""
        now = utc_now_iso()
        async with self.transaction() as conn:
            upd = await conn.execute(
                """
                UPDATE pending_requests
                SET status = ?, resolution_json = ?, resolved_by = ?, resolved_at = ?
                WHERE pending_request_id = ? AND status = 'PENDING'
                """,
                (
                    new_status.value,
                    canonical_json(resolution),
                    resolved_by,
                    now,
                    pending_request_id,
                ),
            )
            if upd.rowcount == 0:
                return None
            cur = await conn.execute(
                "SELECT * FROM pending_requests WHERE pending_request_id = ?",
                (pending_request_id,),
            )
            row = await cur.fetchone()
            return self._row_to_pending_request(row) if row else None

    async def consume_single_use_approval(
        self,
        *,
        pending_request_id: str,
        expected_fingerprint: str,
        tool_execution_id: str,
        execution_id: str,
    ) -> bool:
        """Atomically verify & consume a single-use APPROVED request and mark tool EXECUTING."""
        now = utc_now_iso()
        async with self.transaction() as conn:
            upd = await conn.execute(
                """
                UPDATE pending_requests
                SET consumed_at = ?
                WHERE pending_request_id = ?
                  AND status = 'APPROVED'
                  AND consumed_at IS NULL
                  AND binding_fingerprint = ?
                """,
                (now, pending_request_id, expected_fingerprint),
            )
            if upd.rowcount == 0:
                return False
            await conn.execute(
                """
                UPDATE tool_executions
                SET status = 'EXECUTING', execution_id = ?, updated_at = ?
                WHERE tool_execution_id = ?
                """,
                (execution_id, now, tool_execution_id),
            )
            return True

    @staticmethod
    def _row_to_pending_request(row: aiosqlite.Row) -> PendingRequestRecord:
        return PendingRequestRecord(
            pending_request_id=row["pending_request_id"],
            request_id=row["request_id"],
            session_id=row["session_id"],
            agent_id=row["agent_id"],
            checkpoint_id=row["checkpoint_id"],
            request_type=PendingRequestType(row["request_type"]),
            tool_execution_id=row["tool_execution_id"],
            bound_tool_name=row["bound_tool_name"],
            bound_args_sha256=row["bound_args_sha256"],
            bound_working_dir=row["bound_working_dir"],
            binding_fingerprint=row["binding_fingerprint"],
            payload=json.loads(row["payload_json"]),
            status=PendingRequestStatus(row["status"]),
            resolution=json.loads(row["resolution_json"]) if row["resolution_json"] else None,
            resolved_by=row["resolved_by"],
            consumed_at=row["consumed_at"],
            created_at=row["created_at"],
            resolved_at=row["resolved_at"],
        )

    # ------------------------------------------------------------------
    # Events Index & Transactional Outbox & Page Table Mirror
    # ------------------------------------------------------------------

    async def record_event(
        self,
        envelope: EventEnvelope,
        *,
        wal_page_id: int,
        wal_byte_offset: int,
        published_to_queue: bool = False,
    ) -> bool:
        """Idempotently index a WAL event in SQLite; returns True if newly inserted."""
        if envelope.wal_lsn is None:
            raise ValueError("EventEnvelope must have wal_lsn assigned before indexing")
        async with self.transaction() as conn:
            cur = await conn.execute(
                """
                INSERT OR IGNORE INTO events (
                    event_id, wal_lsn, wal_page_id, wal_byte_offset, event_type,
                    session_id, agent_id, request_id, execution_id, checkpoint_id,
                    correlation_id, causation_id, is_landmark, published_to_queue,
                    payload_json, occurred_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    envelope.event_id,
                    envelope.wal_lsn,
                    wal_page_id,
                    wal_byte_offset,
                    envelope.event_type.value,
                    envelope.session_id,
                    envelope.agent_id,
                    envelope.request_id,
                    envelope.execution_id,
                    envelope.checkpoint_id,
                    envelope.correlation_id,
                    envelope.causation_id,
                    1 if envelope.is_landmark else 0,
                    1 if published_to_queue else 0,
                    canonical_json(envelope.payload),
                    envelope.occurred_at.isoformat(),
                ),
            )
            inserted = cur.rowcount > 0
            if inserted and envelope.is_landmark:
                occurred_at = envelope.occurred_at.astimezone(timezone.utc).isoformat()
                await conn.execute(
                    "UPDATE sessions SET updated_at = ? WHERE session_id = ? AND updated_at < ?",
                    (occurred_at, envelope.session_id, occurred_at),
                )
            if inserted and envelope.event_type == EventType.TASK_CREATED:
                await conn.execute(
                    "UPDATE sessions SET name = ? WHERE session_id = ? AND name IS NULL",
                    (
                        session_name_from_prompt(str(envelope.payload.get("prompt") or "")),
                        envelope.session_id,
                    ),
                )
            return inserted

    async def get_last_projected_lsn(self, session_id: str | None = None) -> int:
        if session_id:
            cur = await self.conn.execute(
                "SELECT COALESCE(MAX(wal_lsn), 0) AS max_lsn FROM events WHERE session_id = ?",
                (session_id,),
            )
        else:
            cur = await self.conn.execute("SELECT COALESCE(MAX(wal_lsn), 0) AS max_lsn FROM events")
        row = await cur.fetchone()
        return int(row["max_lsn"]) if row else 0

    async def count_unpublished_events(self, session_id: str) -> int:
        cur = await self.conn.execute(
            "SELECT COUNT(*) FROM events WHERE session_id = ? AND published_to_queue = 0",
            (session_id,),
        )
        row = await cur.fetchone()
        return int(row[0]) if row else 0

    async def list_unpublished_events(
        self, *, limit: int = 100, session_id: str | None = None
    ) -> list[EventEnvelope]:
        sql = "SELECT * FROM events WHERE published_to_queue = 0"
        params: list[Any] = []
        if session_id is not None:
            sql += " AND session_id = ?"
            params.append(session_id)
        cur = await self.conn.execute(sql + " ORDER BY wal_lsn ASC LIMIT ?", (*params, limit))
        return [self._row_to_event(r) for r in await cur.fetchall()]

    async def mark_event_published(self, event_id: str) -> None:
        async with self.transaction() as conn:
            await conn.execute(
                "UPDATE events SET published_to_queue = 1 WHERE event_id = ?", (event_id,)
            )

    async def list_events(
        self,
        session_id: str,
        *,
        agent_id: str | None = None,
        since_lsn: int = 0,
        landmarks_only: bool = False,
    ) -> list[EventEnvelope]:
        clauses = ["session_id = ?", "wal_lsn > ?"]
        params: list[Any] = [session_id, since_lsn]
        if agent_id:
            clauses.append("agent_id = ?")
            params.append(agent_id)
        if landmarks_only:
            clauses.append("is_landmark = 1")
        sql = f"SELECT * FROM events WHERE {' AND '.join(clauses)} ORDER BY wal_lsn ASC"
        cur = await self.conn.execute(sql, tuple(params))
        return [self._row_to_event(r) for r in await cur.fetchall()]

    @staticmethod
    def _row_to_event(row: aiosqlite.Row) -> EventEnvelope:
        return EventEnvelope(
            event_id=row["event_id"],
            event_type=EventType(row["event_type"]),
            session_id=row["session_id"],
            agent_id=row["agent_id"],
            request_id=row["request_id"],
            execution_id=row["execution_id"],
            checkpoint_id=row["checkpoint_id"],
            wal_lsn=row["wal_lsn"],
            causation_id=row["causation_id"],
            correlation_id=row["correlation_id"],
            is_landmark=bool(row["is_landmark"]),
            occurred_at=row["occurred_at"],
            payload=json.loads(row["payload_json"]),
        )

    async def sync_wal_page_table(
        self, session_id: str, entries: list[PageTableEntry]
    ) -> None:
        async with self.transaction() as conn:
            for e in entries:
                await conn.execute(
                    """
                    INSERT INTO wal_page_table (
                        session_id, page_id, segment_id, file_offset, page_size,
                        first_lsn, last_lsn, record_count, used_bytes, state, checksum, span_pages
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(session_id, page_id) DO UPDATE SET
                        last_lsn = excluded.last_lsn,
                        record_count = excluded.record_count,
                        used_bytes = excluded.used_bytes,
                        state = excluded.state,
                        checksum = excluded.checksum,
                        span_pages = excluded.span_pages
                    """,
                    (
                        session_id,
                        e.page_id,
                        e.segment_id,
                        e.file_offset,
                        e.page_size,
                        e.first_lsn,
                        e.last_lsn,
                        e.record_count,
                        e.used_bytes,
                        e.state,
                        e.checksum,
                        e.span_pages,
                    ),
                )

    # ------------------------------------------------------------------
    # Dependencies & Worktrees
    # ------------------------------------------------------------------

    async def add_agent_dependencies(
        self, waiter_agent_id: str, target_agent_ids: list[str], wait_mode: str = "ALL"
    ) -> list[str]:
        """Atomically register dependencies only for targets that are STILL non-terminal.

        Returns the list of targets that still require waiting (empty => caller MUST NOT block,
        eliminating the fast-child-finishes-before-parent-blocks race condition!).
        """
        now = utc_now_iso()
        still_pending: list[str] = []
        any_terminal = False
        async with self.transaction() as conn:
            for target_id in target_agent_ids:
                cur = await conn.execute(
                    "SELECT state FROM agents WHERE agent_id = ?", (target_id,)
                )
                row = await cur.fetchone()
                if row is None or row["state"] in ("COMPLETED", "FAILED", "CANCELLED"):
                    any_terminal = True
                else:
                    still_pending.append(target_id)

            if not still_pending or (wait_mode == "ANY" and any_terminal):
                return []

            for target_id in still_pending:
                await conn.execute(
                    """
                    INSERT OR REPLACE INTO agent_dependencies (
                        waiter_agent_id, target_agent_id, wait_mode, satisfied, created_at
                    ) VALUES (?, ?, ?, 0, ?)
                    """,
                    (waiter_agent_id, target_id, wait_mode, now),
                )
        return still_pending

    async def mark_dependency_satisfied(self, target_agent_id: str) -> list[str]:
        """Mark target satisfied and return waiter agent_ids that are now unblocked."""
        unblocked: list[str] = []
        async with self.transaction() as conn:
            await conn.execute(
                "UPDATE agent_dependencies SET satisfied = 1 WHERE target_agent_id = ?",
                (target_agent_id,),
            )
            cur = await conn.execute(
                "SELECT DISTINCT waiter_agent_id, wait_mode FROM agent_dependencies WHERE target_agent_id = ?",
                (target_agent_id,),
            )
            waiters = await cur.fetchall()
            for w in waiters:
                wid = w["waiter_agent_id"]
                mode = w["wait_mode"]
                if mode == "ANY":
                    unblocked.append(wid)
                    await conn.execute(
                        "DELETE FROM agent_dependencies WHERE waiter_agent_id = ?", (wid,)
                    )
                else:
                    rem = await conn.execute(
                        "SELECT COUNT(*) AS c FROM agent_dependencies WHERE waiter_agent_id = ? AND satisfied = 0",
                        (wid,),
                    )
                    row = await rem.fetchone()
                    if row and row["c"] == 0:
                        unblocked.append(wid)
                        await conn.execute(
                            "DELETE FROM agent_dependencies WHERE waiter_agent_id = ?", (wid,)
                        )
        return unblocked

    async def save_worktree(self, wt: WorktreeRecord) -> WorktreeRecord:
        async with self.transaction() as conn:
            await conn.execute(
                """
                INSERT INTO worktrees (
                    worktree_id, session_id, agent_id, repo_root, worktree_path,
                    branch_name, base_commit_sha, head_commit_sha, status,
                    diff_stats_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(worktree_id) DO UPDATE SET
                    head_commit_sha = excluded.head_commit_sha,
                    status = excluded.status,
                    diff_stats_json = excluded.diff_stats_json,
                    updated_at = excluded.updated_at
                """,
                (
                    wt.worktree_id,
                    wt.session_id,
                    wt.agent_id,
                    wt.repo_root,
                    wt.worktree_path,
                    wt.branch_name,
                    wt.base_commit_sha,
                    wt.head_commit_sha,
                    wt.status.value,
                    canonical_json(wt.diff_stats),
                    wt.created_at,
                    wt.updated_at,
                ),
            )
        return wt

    async def get_worktree(self, worktree_id: str) -> WorktreeRecord | None:
        cur = await self.conn.execute(
            "SELECT * FROM worktrees WHERE worktree_id = ?", (worktree_id,)
        )
        row = await cur.fetchone()
        return self._row_to_worktree(row) if row else None

    async def get_worktree_by_agent(self, agent_id: str) -> WorktreeRecord | None:
        cur = await self.conn.execute(
            "SELECT * FROM worktrees WHERE agent_id = ?", (agent_id,)
        )
        row = await cur.fetchone()
        return self._row_to_worktree(row) if row else None

    async def list_worktrees(self, session_id: str) -> list[WorktreeRecord]:
        cur = await self.conn.execute(
            "SELECT * FROM worktrees WHERE session_id = ? ORDER BY created_at ASC",
            (session_id,),
        )
        return [self._row_to_worktree(r) for r in await cur.fetchall()]

    @staticmethod
    def _row_to_worktree(row: aiosqlite.Row) -> WorktreeRecord:
        return WorktreeRecord(
            worktree_id=row["worktree_id"],
            session_id=row["session_id"],
            agent_id=row["agent_id"],
            repo_root=row["repo_root"],
            worktree_path=row["worktree_path"],
            branch_name=row["branch_name"],
            base_commit_sha=row["base_commit_sha"],
            head_commit_sha=row["head_commit_sha"],
            status=WorktreeStatus(row["status"]),
            diff_stats=json.loads(row["diff_stats_json"]),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    # ------------------------------------------------------------------
    # Memory Items + FTS5
    # ------------------------------------------------------------------

    async def upsert_memory_item(self, item: MemoryItem) -> MemoryItem:
        async with self.transaction() as conn:
            await conn.execute(
                """
                INSERT INTO memory_items (
                    memory_id, tier, scope_id, category, title, content, tags_json,
                    file_paths_json, source_agent_id, source_wal_lsn, confidence,
                    importance, access_count, is_landmark, superseded_by,
                    created_at, updated_at, last_accessed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(memory_id) DO UPDATE SET
                    title = excluded.title,
                    content = excluded.content,
                    tags_json = excluded.tags_json,
                    file_paths_json = excluded.file_paths_json,
                    confidence = excluded.confidence,
                    importance = excluded.importance,
                    superseded_by = excluded.superseded_by,
                    updated_at = excluded.updated_at
                """,
                (
                    item.memory_id,
                    item.tier.value,
                    item.scope_id,
                    item.category,
                    item.title,
                    item.content,
                    canonical_json(item.tags),
                    canonical_json(item.file_paths),
                    item.source_agent_id,
                    item.source_wal_lsn,
                    item.confidence,
                    item.importance,
                    item.access_count,
                    1 if item.is_landmark else 0,
                    item.superseded_by,
                    item.created_at,
                    item.updated_at,
                    item.last_accessed_at,
                ),
            )
            await conn.execute("DELETE FROM memory_fts WHERE memory_id = ?", (item.memory_id,))
            await conn.execute(
                """
                INSERT INTO memory_fts (memory_id, title, content, tags, file_paths)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    item.memory_id,
                    item.title,
                    item.content,
                    " ".join(item.tags),
                    " ".join(item.file_paths),
                ),
            )
        return item

    async def supersede_memory_item(self, old_memory_id: str, new_memory_id: str) -> None:
        async with self.transaction() as conn:
            await conn.execute(
                "UPDATE memory_items SET superseded_by = ?, updated_at = ? WHERE memory_id = ?",
                (new_memory_id, utc_now_iso(), old_memory_id),
            )

    async def list_memory_items(
        self,
        *,
        tier: MemoryTier | None = None,
        scope_id: str | None = None,
        include_superseded: bool = False,
    ) -> list[MemoryItem]:
        clauses: list[str] = []
        params: list[Any] = []
        if tier is not None:
            clauses.append("tier = ?")
            params.append(tier.value)
        if scope_id is not None:
            clauses.append("scope_id = ?")
            params.append(scope_id)
        if not include_superseded:
            clauses.append("superseded_by IS NULL")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        cur = await self.conn.execute(
            f"SELECT * FROM memory_items {where} ORDER BY importance DESC, updated_at DESC",
            tuple(params),
        )
        return [self._row_to_memory(r) for r in await cur.fetchall()]

    async def search_memory_fts(
        self,
        fts_query: str,
        *,
        tier: MemoryTier | None = None,
        scope_id: str | None = None,
        limit: int = 20,
    ) -> list[tuple[MemoryItem, float]]:
        clauses = ["m.superseded_by IS NULL"]
        params: list[Any] = [fts_query]
        if tier is not None:
            clauses.append("m.tier = ?")
            params.append(tier.value)
        if scope_id is not None:
            clauses.append("m.scope_id = ?")
            params.append(scope_id)
        params.append(limit)
        sql = f"""
            SELECT m.*, bm25(memory_fts) AS rank_score
            FROM memory_fts f
            JOIN memory_items m ON m.memory_id = f.memory_id
            WHERE memory_fts MATCH ? AND {' AND '.join(clauses)}
            ORDER BY rank_score ASC
            LIMIT ?
        """
        cur = await self.conn.execute(sql, tuple(params))
        return [(self._row_to_memory(r), float(r["rank_score"])) for r in await cur.fetchall()]

    async def touch_memory_access(self, memory_ids: list[str]) -> None:
        if not memory_ids:
            return
        now = utc_now_iso()
        async with self.transaction() as conn:
            for mid in memory_ids:
                await conn.execute(
                    """
                    UPDATE memory_items
                    SET access_count = access_count + 1, last_accessed_at = ?
                    WHERE memory_id = ?
                    """,
                    (now, mid),
                )

    @staticmethod
    def _row_to_memory(row: aiosqlite.Row) -> MemoryItem:
        return MemoryItem(
            memory_id=row["memory_id"],
            tier=MemoryTier(row["tier"]),
            scope_id=row["scope_id"],
            category=row["category"],
            title=row["title"],
            content=row["content"],
            tags=json.loads(row["tags_json"]),
            file_paths=json.loads(row["file_paths_json"]),
            source_agent_id=row["source_agent_id"],
            source_wal_lsn=row["source_wal_lsn"],
            confidence=row["confidence"],
            importance=row["importance"],
            access_count=row["access_count"],
            is_landmark=bool(row["is_landmark"]),
            superseded_by=row["superseded_by"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            last_accessed_at=row["last_accessed_at"],
        )
