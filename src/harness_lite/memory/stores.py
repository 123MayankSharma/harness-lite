"""Tier-specific backing stores for Short-Term (STM), Medium-Term (MTM), and Long-Term (LTM) memory."""

from __future__ import annotations

from pathlib import Path

from harness_lite.domain.models import MemoryItem, MemoryTier, deterministic_request_id
from harness_lite.storage.sqlite_store import SqliteStateStore


class ShortTermMemoryStore:
    """Session-scoped execution memory: write-through RAM cache + durable SQLite session state."""

    def __init__(self, store: SqliteStateStore) -> None:
        self._store = store
        self._cache: dict[str, dict[str, MemoryItem]] = {}

    async def put(self, item: MemoryItem) -> MemoryItem:
        if item.tier != MemoryTier.SHORT:
            item = item.model_copy(update={"tier": MemoryTier.SHORT})
        saved = await self._store.upsert_memory_item(item)
        self._cache.setdefault(saved.scope_id, {})[saved.memory_id] = saved
        return saved

    async def list_active(self, session_id: str) -> list[MemoryItem]:
        if session_id not in self._cache:
            rows = await self._store.list_memory_items(tier=MemoryTier.SHORT, scope_id=session_id)
            self._cache[session_id] = {r.memory_id: r for r in rows}
        return [m for m in self._cache[session_id].values() if m.superseded_by is None]

    async def supersede(self, session_id: str, old_memory_id: str, new_memory_id: str) -> None:
        await self._store.supersede_memory_item(old_memory_id, new_memory_id)
        sess_cache = self._cache.get(session_id)
        if sess_cache and old_memory_id in sess_cache:
            sess_cache[old_memory_id] = sess_cache[old_memory_id].model_copy(
                update={"superseded_by": new_memory_id}
            )

    def invalidate_session(self, session_id: str) -> None:
        self._cache.pop(session_id, None)


class MediumTermMemoryStore:
    """Project-scoped durable memory: SQLite workspace rows + indexed project architecture docs."""

    def __init__(self, store: SqliteStateStore) -> None:
        self._store = store

    async def put(self, item: MemoryItem) -> MemoryItem:
        if item.tier != MemoryTier.MEDIUM:
            item = item.model_copy(update={"tier": MemoryTier.MEDIUM})
        return await self._store.upsert_memory_item(item)

    async def list_active(self, workspace_id: str) -> list[MemoryItem]:
        return await self._store.list_memory_items(tier=MemoryTier.MEDIUM, scope_id=workspace_id)

    async def supersede(self, old_memory_id: str, new_memory_id: str) -> None:
        await self._store.supersede_memory_item(old_memory_id, new_memory_id)

    async def index_workspace_architecture_docs(
        self, workspace_id: str, workspace_root: Path
    ) -> int:
        """Index key project architecture markdown files into MTM idempotently (bounded excerpts)."""
        candidates: list[Path] = []
        for rel in ("AGENTS.md", "README.md"):
            p = workspace_root / rel
            if p.exists() and p.is_file():
                candidates.append(p)
        arch_dir = workspace_root / "architecture"
        if arch_dir.exists() and arch_dir.is_dir():
            for md in sorted(arch_dir.glob("*.md"))[:15]:
                candidates.append(md)

        count = 0
        for p in candidates:
            rel_posix = p.relative_to(workspace_root).as_posix()
            text = p.read_text(encoding="utf-8", errors="replace").strip()
            if not text:
                continue
            # Keep compact heading + opening overview excerpt (never flood small context windows)
            excerpt = text[:450]
            mid = deterministic_request_id("mtm_doc", workspace_id, rel_posix).replace("req_", "mem_")
            await self.put(
                MemoryItem(
                    memory_id=mid,
                    tier=MemoryTier.MEDIUM,
                    scope_id=workspace_id,
                    category="architecture",
                    title=f"Project doc: {rel_posix}",
                    content=excerpt,
                    tags=["architecture", "docs", p.stem.lower()],
                    file_paths=[rel_posix],
                    importance=0.65,
                    confidence=1.0,
                )
            )
            count += 1
        return count


class LongTermMemoryStore:
    """User-global cross-project durable memory (`~/.harness-lite/global_memory.db` or `:memory:`)."""

    def __init__(self, global_store: SqliteStateStore, *, read_only: bool = False) -> None:
        self._store = global_store
        self._read_only = read_only

    @property
    def store(self) -> SqliteStateStore:
        return self._store

    async def put(self, item: MemoryItem) -> MemoryItem:
        if item.tier != MemoryTier.LONG:
            item = item.model_copy(update={"tier": MemoryTier.LONG})
        if self._read_only:
            return item
        return await self._store.upsert_memory_item(item)

    async def list_active(self, user_id: str = "local_default") -> list[MemoryItem]:
        return await self._store.list_memory_items(tier=MemoryTier.LONG, scope_id=user_id)

    async def supersede(self, old_memory_id: str, new_memory_id: str) -> None:
        if not self._read_only:
            await self._store.supersede_memory_item(old_memory_id, new_memory_id)
