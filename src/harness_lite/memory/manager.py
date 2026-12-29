"""Unified three-tier MemoryManager facade: sync landmark writes, async consolidation & precise retrieval."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from harness_lite.domain.events import EventEnvelope, EventType
from harness_lite.domain.models import MemoryItem, MemoryTier
from harness_lite.memory.consolidator import ConsolidationReport, MemoryConsolidator
from harness_lite.memory.retriever import MemoryQuery, MemoryRetriever, RetrievedMemory
from harness_lite.memory.stores import (
    LongTermMemoryStore,
    MediumTermMemoryStore,
    ShortTermMemoryStore,
)
from harness_lite.queue.outbox import OutboxRelay
from harness_lite.storage.sqlite_store import SqliteStateStore


class MemoryManager:
    """Coordinates STM, MTM, and LTM strictly separate from raw conversation history."""

    def __init__(
        self,
        *,
        session_store: SqliteStateStore,
        global_store: SqliteStateStore,
        outbox: OutboxRelay | None = None,
        in_memory: bool = False,
    ) -> None:
        self.stm = ShortTermMemoryStore(session_store)
        self.mtm = MediumTermMemoryStore(session_store)
        self.ltm = LongTermMemoryStore(global_store, read_only=False)
        self.in_memory = in_memory
        self.retriever = MemoryRetriever(session_store=session_store, global_store=global_store)
        self.consolidator = MemoryConsolidator(
            store=session_store,
            stm=self.stm,
            mtm=self.mtm,
            ltm=self.ltm,
            outbox=outbox,
        )
        self._bg_tasks: set[asyncio.Task[Any]] = set()

    async def index_workspace(self, workspace_id: str, workspace_root: Path) -> int:
        return await self.mtm.index_workspace_architecture_docs(workspace_id, workspace_root)

    async def record_memory(
        self,
        *,
        tier: MemoryTier,
        scope_id: str,
        category: str,
        title: str,
        content: str,
        tags: list[str] | None = None,
        file_paths: list[str] | None = None,
        source_agent_id: str | None = None,
        source_wal_lsn: int | None = None,
        importance: float = 0.6,
        confidence: float = 1.0,
        is_landmark: bool = False,
    ) -> MemoryItem:
        item = MemoryItem(
            tier=tier,
            scope_id=scope_id,
            category=category,
            title=title,
            content=content,
            tags=list(tags or []),
            file_paths=list(file_paths or []),
            source_agent_id=source_agent_id,
            source_wal_lsn=source_wal_lsn,
            importance=importance,
            confidence=confidence,
            is_landmark=is_landmark,
        )
        if tier == MemoryTier.SHORT:
            return await self.stm.put(item)
        if tier == MemoryTier.MEDIUM:
            return await self.mtm.put(item)
        return await self.ltm.put(item)

    async def on_landmark_event(self, envelope: EventEnvelope) -> None:
        """Synchronously persist high-value landmarks immediately when landmark events occur."""
        et = envelope.event_type
        p = envelope.payload

        if et == EventType.TASK_CREATED and p.get("prompt"):
            await self.record_memory(
                tier=MemoryTier.SHORT,
                scope_id=envelope.session_id,
                category="objective",
                title="Original Objective",
                content=str(p["prompt"])[:1000],
                tags=["objective", "task"],
                source_agent_id=envelope.agent_id,
                source_wal_lsn=envelope.wal_lsn,
                importance=1.0,
                is_landmark=True,
            )
        elif et == EventType.USER_INPUT_RECEIVED:
            question = str(p.get("question", "User clarification"))
            answer = str(p.get("answer", ""))
            await self.record_memory(
                tier=MemoryTier.SHORT,
                scope_id=envelope.session_id,
                category="decision",
                title=f"Decision: {question[:80]}",
                content=f"Q: {question} -> A: {answer}",
                tags=["decision", "hitl", "user_input"],
                source_agent_id=envelope.agent_id,
                source_wal_lsn=envelope.wal_lsn,
                importance=0.9,
                is_landmark=True,
            )
        elif et == EventType.TOOL_COMPLETED:
            tool_name = str(p.get("tool_name", ""))
            args = p.get("arguments") or {}
            status = str(p.get("status", "OK"))
            path = args.get("path") or args.get("file_path")
            if tool_name in ("write_file", "edit_file") and path and status == "OK":
                await self.record_memory(
                    tier=MemoryTier.SHORT,
                    scope_id=envelope.session_id,
                    category="fact",
                    title=f"Modified file: {path}",
                    content=f"Agent {envelope.agent_id} updated {path} via {tool_name}.",
                    tags=["modified_file", tool_name],
                    file_paths=[str(path)],
                    source_agent_id=envelope.agent_id,
                    source_wal_lsn=envelope.wal_lsn,
                    importance=0.75,
                    is_landmark=True,
                )
            elif status == "ERROR":
                await self.record_memory(
                    tier=MemoryTier.SHORT,
                    scope_id=envelope.session_id,
                    category="error",
                    title=f"Tool error: {tool_name}",
                    content=f"Tool {tool_name} failed (exit_code={p.get('exit_code')}, tool_output_id={p.get('tool_output_id')}).",
                    tags=["error", tool_name],
                    file_paths=[str(path)] if path else [],
                    source_agent_id=envelope.agent_id,
                    source_wal_lsn=envelope.wal_lsn,
                    importance=0.8,
                    is_landmark=True,
                )
        elif et in (EventType.WORKTREE_MERGED, EventType.WORKTREE_DISCARDED):
            await self.record_memory(
                tier=MemoryTier.SHORT,
                scope_id=envelope.session_id,
                category="decision",
                title=f"Worktree {et.value.lower()}: {p.get('worktree_id', '')}",
                content=str(p.get("summary", et.value)),
                tags=["worktree", "decision"],
                source_agent_id=envelope.agent_id,
                source_wal_lsn=envelope.wal_lsn,
                importance=0.85,
                is_landmark=True,
            )

    async def retrieve(self, query: MemoryQuery) -> list[RetrievedMemory]:
        return await self.retriever.retrieve(query)

    async def consolidate_now(
        self, *, session_id: str, workspace_id: str, user_id: str = "local_default"
    ) -> ConsolidationReport:
        return await self.consolidator.consolidate_session(
            session_id=session_id, workspace_id=workspace_id, user_id=user_id
        )

    def schedule_async_consolidation(
        self, *, session_id: str, workspace_id: str, user_id: str = "local_default"
    ) -> asyncio.Task[ConsolidationReport]:
        """Fire-and-forget async background consolidation (never blocks agent execution)."""
        task = asyncio.create_task(
            self.consolidate_now(
                session_id=session_id, workspace_id=workspace_id, user_id=user_id
            )
        )
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    async def wait_background_tasks(self) -> None:
        if self._bg_tasks:
            await asyncio.gather(*list(self._bg_tasks), return_exceptions=True)

    async def stats(
        self, *, session_id: str, workspace_id: str, user_id: str = "local_default"
    ) -> dict[str, int]:
        return {
            "short": len(await self.stm.list_active(session_id)),
            "medium": len(await self.mtm.list_active(workspace_id)),
            "long": len(await self.ltm.list_active(user_id)),
        }
