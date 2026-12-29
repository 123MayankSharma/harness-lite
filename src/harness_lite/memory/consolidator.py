"""Asynchronous MemoryConsolidator: idempotent dedup, contradiction supersession, STM->MTM->LTM promotion."""

from __future__ import annotations

from dataclasses import dataclass, field

from harness_lite.domain.events import EventEnvelope, EventType
from harness_lite.domain.models import (
    MemoryItem,
    MemoryTier,
    deterministic_request_id,
    utc_now_iso,
)
from harness_lite.memory.stores import (
    LongTermMemoryStore,
    MediumTermMemoryStore,
    ShortTermMemoryStore,
)
from harness_lite.queue.outbox import OutboxRelay
from harness_lite.storage.idempotency import IdempotencyLedger
from harness_lite.storage.sqlite_store import SqliteStateStore


@dataclass
class ConsolidationReport:
    was_cached: bool = False
    superseded_count: int = 0
    promoted_to_mtm: list[str] = field(default_factory=list)
    promoted_to_ltm: list[str] = field(default_factory=list)
    end_lsn: int = 0


class MemoryConsolidator:
    """Background async memory consolidator — never blocks the active ReAct execution loop."""

    def __init__(
        self,
        *,
        store: SqliteStateStore,
        stm: ShortTermMemoryStore,
        mtm: MediumTermMemoryStore,
        ltm: LongTermMemoryStore,
        outbox: OutboxRelay | None = None,
    ) -> None:
        self._store = store
        self._stm = stm
        self._mtm = mtm
        self._ltm = ltm
        self._outbox = outbox
        self._ledger = IdempotencyLedger(store)

    async def consolidate_session(
        self,
        *,
        session_id: str,
        workspace_id: str,
        user_id: str = "local_default",
    ) -> ConsolidationReport:
        """Idempotently consolidate STM -> MTM -> LTM up to the session's current WAL LSN."""
        # Exclude MEMORY_UPDATED audit events emitted by the consolidator itself so they never break idempotency!
        cur = await self._store.conn.execute(
            """
            SELECT COALESCE(MAX(wal_lsn), 0) AS max_lsn
            FROM events
            WHERE session_id = ? AND event_type != 'MEMORY_UPDATED'
            """,
            (session_id,),
        )
        row = await cur.fetchone()
        end_lsn = int(row["max_lsn"]) if row else 0
        active_stm = await self._stm.list_active(session_id)
        stm_sig = ",".join(
            sorted(f"{m.memory_id}:{m.updated_at}" for m in active_stm)
        )
        window_req_id = deterministic_request_id(
            "mem_consolidate", session_id, end_lsn, stm_sig
        )
        claim = await self._ledger.claim(scope="memory_consolidate", request_id=window_req_id)
        if claim.already_completed:
            return ConsolidationReport(was_cached=True, end_lsn=end_lsn)

        report = ConsolidationReport(end_lsn=end_lsn)
        try:
            # 1. Contradiction resolution & deduplication within STM by normalized (category, title)
            by_key: dict[tuple[str, str], list[MemoryItem]] = {}
            for item in active_stm:
                k = (item.category.strip().lower(), item.title.strip().lower())
                by_key.setdefault(k, []).append(item)

            canonical_stm: list[MemoryItem] = []
            for items in by_key.values():
                items.sort(
                    key=lambda m: (m.source_wal_lsn or 0, m.updated_at, m.created_at)
                )
                newest = items[-1]
                for older in items[:-1]:
                    await self._stm.supersede(session_id, older.memory_id, newest.memory_id)
                    report.superseded_count += 1
                canonical_stm.append(newest)

            # 2. Promote verified project-level facts STM -> MTM (with contradiction supersession in MTM!)
            existing_mtm = await self._mtm.list_active(workspace_id)
            mtm_by_key: dict[tuple[str, str], MemoryItem] = {
                (m.category.strip().lower(), m.title.strip().lower()): m for m in existing_mtm
            }

            for item in canonical_stm:
                should_promote_mtm = (
                    item.confidence >= 0.8
                    and item.category in ("architecture", "decision", "convention", "build_command")
                    and (item.importance >= 0.7 or bool(item.file_paths) or item.is_landmark)
                )
                if should_promote_mtm:
                    k = (item.category.strip().lower(), item.title.strip().lower())
                    prev_mtm = mtm_by_key.get(k)
                    if prev_mtm is not None and prev_mtm.content.strip() == item.content.strip():
                        continue
                    promoted = await self._mtm.put(
                        MemoryItem(
                            tier=MemoryTier.MEDIUM,
                            scope_id=workspace_id,
                            category=item.category,
                            title=item.title,
                            content=item.content,
                            tags=list(set(item.tags + ["promoted"])),
                            file_paths=list(item.file_paths),
                            source_agent_id=item.source_agent_id,
                            source_wal_lsn=item.source_wal_lsn,
                            confidence=item.confidence,
                            importance=max(item.importance, 0.75),
                            is_landmark=item.is_landmark,
                            updated_at=utc_now_iso(),
                        )
                    )
                    if prev_mtm is not None:
                        await self._mtm.supersede(prev_mtm.memory_id, promoted.memory_id)
                        report.superseded_count += 1
                    mtm_by_key[k] = promoted
                    report.promoted_to_mtm.append(promoted.memory_id)

                # 3. Promote cross-project user preferences / workflows to LTM
                should_promote_ltm = (
                    item.confidence >= 0.8
                    and item.category in ("preference", "workflow")
                    and (item.is_landmark or item.importance >= 0.75)
                )
                if should_promote_ltm:
                    existing_ltm = await self._ltm.list_active(user_id)
                    ltm_match = next(
                        (
                            m
                            for m in existing_ltm
                            if m.category.lower() == item.category.lower()
                            and m.title.strip().lower() == item.title.strip().lower()
                        ),
                        None,
                    )
                    if ltm_match is not None and ltm_match.content.strip() == item.content.strip():
                        continue
                    promoted_l = await self._ltm.put(
                        MemoryItem(
                            tier=MemoryTier.LONG,
                            scope_id=user_id,
                            category=item.category,
                            title=item.title,
                            content=item.content,
                            tags=list(set(item.tags + ["user_global"])),
                            source_agent_id=item.source_agent_id,
                            source_wal_lsn=item.source_wal_lsn,
                            confidence=item.confidence,
                            importance=max(item.importance, 0.8),
                            is_landmark=item.is_landmark,
                            updated_at=utc_now_iso(),
                        )
                    )
                    if ltm_match is not None:
                        await self._ltm.supersede(ltm_match.memory_id, promoted_l.memory_id)
                        report.superseded_count += 1
                    report.promoted_to_ltm.append(promoted_l.memory_id)

            # 4. Emit non-blocking MEMORY_UPDATED audit event if mutations occurred
            if self._outbox is not None and (
                report.superseded_count > 0 or report.promoted_to_mtm or report.promoted_to_ltm
            ):
                await self._outbox.append_durable(
                    EventEnvelope(
                        event_type=EventType.MEMORY_UPDATED,
                        session_id=session_id,
                        agent_id="memory_consolidator",
                        request_id=window_req_id,
                        correlation_id=session_id,
                        payload={
                            "superseded_count": report.superseded_count,
                            "promoted_to_mtm": report.promoted_to_mtm,
                            "promoted_to_ltm": report.promoted_to_ltm,
                            "end_lsn": end_lsn,
                        },
                    ),
                    publish_immediately=False,
                )

            await self._ledger.complete(
                scope="memory_consolidate",
                request_id=window_req_id,
                result_ref=f"lsn:{end_lsn}",
            )
            return report
        except BaseException:
            await self._ledger.fail(scope="memory_consolidate", request_id=window_req_id)
            raise
