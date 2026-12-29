"""Precise, budget-capped MemoryRetriever (FTS5 + file path overlap + hard relevance cutoff)."""

from __future__ import annotations

import logging
import math
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone

from pydantic import BaseModel, Field

from harness_lite.domain.models import MemoryItem, MemoryTier
from harness_lite.observability.logging import get_logger, log_event
from harness_lite.storage.sqlite_store import SqliteStateStore

_logger = get_logger("memory.retriever")

_TOKEN_RE = re.compile(r"[A-Za-z0-9_./-]{2,}")
_STOPWORDS: frozenset[str] = frozenset(
    {
        "the", "and", "for", "with", "that", "this", "from", "into", "your", "have",
        "will", "what", "when", "where", "which", "should", "could", "would", "about",
        "please", "make", "code", "file", "files", "using", "use", "are", "not", "can",
    }
)
_FTS_RESERVED: frozenset[str] = frozenset({"and", "or", "not", "near"})


class MemoryQuery(BaseModel):
    session_id: str
    workspace_id: str
    user_id: str = "local_default"
    agent_id: str = "root"
    task_text: str = ""
    touched_files: list[str] = Field(default_factory=list)
    active_errors: list[str] = Field(default_factory=list)
    active_tools: list[str] = Field(default_factory=list)
    token_budget: int = 2000
    min_relevance_score: float = 0.35
    include_pinned_session_constraints: bool = True


@dataclass(frozen=True)
class RetrievedMemory:
    item: MemoryItem
    score: float
    reason: str


def _estimate_item_tokens(item: MemoryItem) -> int:
    text = f"[mem:{item.memory_id} | tier:{item.tier.value} | cat:{item.category}] {item.title}\n{item.content}"
    return max(12, len(text) // 4 + 8)


def _extract_query_terms(query: MemoryQuery) -> list[str]:
    raw_parts = [query.task_text, *query.active_errors, *query.touched_files]
    seen: set[str] = set()
    terms: list[str] = []
    for text in raw_parts:
        for tok in _TOKEN_RE.findall(text):
            for sub in re.split(r"[/\\._-]+", tok):
                low = sub.lower()
                if len(low) < 2 or low in _STOPWORDS or low in _FTS_RESERVED or low in seen:
                    continue
                seen.add(low)
                terms.append(low)
                if len(terms) >= 14:
                    return terms
    return terms


def _build_safe_fts_query(terms: list[str]) -> str:
    if not terms:
        return ""
    # Quote each sanitized alphanumeric token and combine with OR for high-recall candidate generation
    escaped = [f'"{t.replace(chr(34), "")}"' for t in terms if t.strip()]
    return " OR ".join(escaped)


def _recency_decay(iso_ts: str) -> float:
    try:
        dt = datetime.fromisoformat(iso_ts)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        age_hours = max(0.0, (datetime.now(timezone.utc) - dt).total_seconds() / 3600.0)
        return math.exp(-age_hours / 168.0)  # 7-day half-life curve
    except Exception:
        return 0.5


def _path_overlap_score(touched_files: list[str], item_paths: list[str]) -> float:
    if not touched_files or not item_paths:
        return 0.0
    norm_touched = [p.replace("\\", "/").strip("/").lower() for p in touched_files if p]
    norm_item = [p.replace("\\", "/").strip("/").lower() for p in item_paths if p]
    best = 0.0
    for t in norm_touched:
        t_parts = t.split("/")
        for ip in norm_item:
            if t == ip:
                return 1.0
            ip_parts = ip.split("/")
            # Parent directory or same filename overlap
            if t_parts[-1] == ip_parts[-1]:
                best = max(best, 0.85)
            elif len(t_parts) > 1 and len(ip_parts) > 1 and t_parts[0] == ip_parts[0]:
                best = max(best, 0.45)
    return best


class MemoryRetriever:
    """Pulls ONLY directly relevant STM/MTM/LTM items under a strict token cap — never floods context."""

    def __init__(
        self,
        *,
        session_store: SqliteStateStore,
        global_store: SqliteStateStore,
    ) -> None:
        self._session_store = session_store
        self._global_store = global_store

    async def retrieve(self, query: MemoryQuery) -> list[RetrievedMemory]:
        if query.token_budget <= 0:
            return []

        terms = _extract_query_terms(query)
        fts_expr = _build_safe_fts_query(terms)

        candidates: dict[str, tuple[MemoryItem, float, str]] = {}

        # 1. FTS5 BM25 candidates across all three tiers (strictly non-superseded)
        if fts_expr:
            tier_sources = [
                (self._session_store, MemoryTier.SHORT, query.session_id, 1.0),
                (self._session_store, MemoryTier.MEDIUM, query.workspace_id, 0.85),
                (self._global_store, MemoryTier.LONG, query.user_id, 0.70),
            ]
            for store, tier, scope_id, tier_affinity in tier_sources:
                try:
                    hits = await store.search_memory_fts(
                        fts_expr, tier=tier, scope_id=scope_id, limit=15
                    )
                except Exception as exc:
                    log_event(
                        _logger,
                        logging.WARNING,
                        "memory_fts_query_error",
                        f"FTS5 memory search failed for tier={tier.value}: {exc}",
                        tier=tier.value,
                        fts_expr=fts_expr,
                    )
                    hits = []
                for item, bm25_rank in hits:
                    # SQLite FTS5 bm25() returns negative scores where more negative = better match
                    lexical = min(1.0, 1.0 / (1.0 + math.exp(bm25_rank * 0.4 + 0.5)) * 1.4)
                    # Boost lexical match if exact query tokens appear in title/content
                    haystack = f"{item.title} {item.content} {' '.join(item.tags)}".lower()
                    token_hits = sum(1 for t in terms if t in haystack)
                    token_ratio = token_hits / max(1, min(len(terms), 4))
                    rel = max(lexical, min(1.0, token_ratio))
                    path_rel = _path_overlap_score(query.touched_files, item.file_paths)
                    best_rel = max(rel, path_rel)
                    composite = (
                        0.50 * best_rel
                        + 0.20 * tier_affinity
                        + 0.15 * item.importance
                        + 0.15 * _recency_decay(item.updated_at)
                    )
                    reason = "path+fts" if path_rel > 0.5 else "fts"
                    prev = candidates.get(item.memory_id)
                    if prev is None or composite > prev[1]:
                        candidates[item.memory_id] = (item, composite, reason)

        # 2. Direct file-path overlap scan for touched_files even if FTS terms didn't fire
        if query.touched_files:
            for tier, scope_id, affinity in [
                (MemoryTier.SHORT, query.session_id, 1.0),
                (MemoryTier.MEDIUM, query.workspace_id, 0.85),
            ]:
                for item in await self._session_store.list_memory_items(
                    tier=tier, scope_id=scope_id
                ):
                    p_rel = _path_overlap_score(query.touched_files, item.file_paths)
                    if p_rel >= 0.45:
                        composite = (
                            0.50 * p_rel
                            + 0.20 * affinity
                            + 0.15 * item.importance
                            + 0.15 * _recency_decay(item.updated_at)
                        )
                        prev = candidates.get(item.memory_id)
                        if prev is None or composite > prev[1]:
                            candidates[item.memory_id] = (item, composite, "path_match")

        # 3. Always-pinned active session constraints/objectives (capped tightly to <= 25% of budget)
        pinned: list[RetrievedMemory] = []
        if query.include_pinned_session_constraints:
            stm_items = await self._session_store.list_memory_items(
                tier=MemoryTier.SHORT, scope_id=query.session_id
            )
            pinned_budget = max(128, query.token_budget // 4)
            used_pinned = 0
            for item in stm_items:
                if item.is_landmark and item.category in ("objective", "constraint"):
                    tok = _estimate_item_tokens(item)
                    if used_pinned + tok <= pinned_budget:
                        pinned.append(RetrievedMemory(item=item, score=1.0, reason="pinned_landmark"))
                        used_pinned += tok
                        candidates.pop(item.memory_id, None)

        # 4. Enforce hard relevance cutoff (irrelevant queries return 0 non-pinned items!)
        filtered = [
            RetrievedMemory(item=item, score=score, reason=reason)
            for item, score, reason in candidates.values()
            if score >= query.min_relevance_score
        ]
        filtered.sort(key=lambda r: (r.score, r.item.importance), reverse=True)

        # 5. Deduplicate across tiers by normalized (category, title) & pack greedily under token_budget
        selected: list[RetrievedMemory] = []
        seen_keys: set[tuple[str, str]] = set()
        used_tokens = 0

        for rm in [*pinned, *filtered]:
            dedup_key = (rm.item.category.lower(), rm.item.title.strip().lower())
            if dedup_key in seen_keys:
                continue
            tok = _estimate_item_tokens(rm.item)
            if used_tokens + tok > query.token_budget:
                continue
            seen_keys.add(dedup_key)
            selected.append(rm)
            used_tokens += tok

        # Touch access counters asynchronously
        sess_ids = [r.item.memory_id for r in selected if r.item.tier != MemoryTier.LONG]
        glob_ids = [r.item.memory_id for r in selected if r.item.tier == MemoryTier.LONG]
        if sess_ids:
            await self._session_store.touch_memory_access(sess_ids)
        if glob_ids:
            await self._global_store.touch_memory_access(glob_ids)

        return selected

    @staticmethod
    def format_for_prompt(items: list[RetrievedMemory]) -> str:
        if not items:
            return ""
        lines = ["## Relevant Retrieved Memory (Targeted Slice)"]
        for rm in items:
            it = rm.item
            lines.append(
                f"- [mem:{it.memory_id} | tier:{it.tier.value} | cat:{it.category}] "
                f"**{it.title}**: {it.content}"
            )
        return "\n".join(lines)
