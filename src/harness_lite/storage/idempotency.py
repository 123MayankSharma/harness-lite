"""Idempotency ledger with (scope, request_id) deduplication and execution_id fencing."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Awaitable, Callable, TypeVar

from harness_lite.domain.errors import FencingViolationError, IdempotencyConflictError
from harness_lite.storage.sqlite_store import SqliteStateStore

T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class IdempotencyClaim:
    already_completed: bool
    result_ref: str | None = None


class IdempotencyLedger:
    """Guards failable steps using `(scope, request_id)` + worker `execution_id` fencing."""

    def __init__(self, store: SqliteStateStore, *, default_lease_s: float = 60.0) -> None:
        self._store = store
        self._default_lease_s = default_lease_s

    async def claim(
        self,
        *,
        scope: str,
        request_id: str,
        execution_id: str | None = None,
        lease_s: float | None = None,
    ) -> IdempotencyClaim:
        now = datetime.now(timezone.utc)
        now_iso = now.isoformat()
        lease_until = (now + timedelta(seconds=lease_s or self._default_lease_s)).isoformat()

        async with self._store.transaction() as conn:
            cur = await conn.execute(
                "SELECT * FROM idempotency_keys WHERE scope = ? AND request_id = ?",
                (scope, request_id),
            )
            row = await cur.fetchone()
            if row is not None:
                status = row["status"]
                if status == "COMPLETED":
                    return IdempotencyClaim(already_completed=True, result_ref=row["result_ref"])
                if status == "IN_PROGRESS":
                    owner = row["owner_execution_id"]
                    expires_at = datetime.fromisoformat(row["lease_expires_at"])
                    if expires_at > now and owner != execution_id:
                        raise IdempotencyConflictError(
                            f"Idempotency key ({scope}, {request_id}) is actively leased "
                            f"by execution {owner!r} until {row['lease_expires_at']}"
                        )
                await conn.execute(
                    """
                    UPDATE idempotency_keys
                    SET status = 'IN_PROGRESS',
                        owner_execution_id = ?,
                        lease_expires_at = ?,
                        updated_at = ?
                    WHERE scope = ? AND request_id = ?
                    """,
                    (execution_id, lease_until, now_iso, scope, request_id),
                )
            else:
                await conn.execute(
                    """
                    INSERT INTO idempotency_keys (
                        scope, request_id, status, owner_execution_id,
                        result_ref, lease_expires_at, created_at, updated_at
                    ) VALUES (?, ?, 'IN_PROGRESS', ?, NULL, ?, ?, ?)
                    """,
                    (scope, request_id, execution_id, lease_until, now_iso, now_iso),
                )
        return IdempotencyClaim(already_completed=False)

    async def complete(
        self,
        *,
        scope: str,
        request_id: str,
        result_ref: str | None = None,
        agent_id: str | None = None,
        execution_id: str | None = None,
    ) -> None:
        """Mark `(scope, request_id)` COMPLETED after optional worker fencing verification."""
        now_iso = datetime.now(timezone.utc).isoformat()
        async with self._store.transaction() as conn:
            if agent_id is not None and execution_id is not None:
                cur = await conn.execute(
                    "SELECT active_execution_id FROM agents WHERE agent_id = ?", (agent_id,)
                )
                arow = await cur.fetchone()
                if arow is None or arow["active_execution_id"] != execution_id:
                    raise FencingViolationError(
                        f"Stale worker {execution_id!r} blocked from completing "
                        f"({scope}, {request_id}) for agent {agent_id}"
                    )
            cur_k = await conn.execute(
                "SELECT owner_execution_id FROM idempotency_keys WHERE scope = ? AND request_id = ?",
                (scope, request_id),
            )
            krow = await cur_k.fetchone()
            if (
                krow is not None
                and execution_id is not None
                and krow["owner_execution_id"] not in (None, execution_id)
            ):
                raise FencingViolationError(
                    f"Worker {execution_id!r} does not own lease for ({scope}, {request_id}); "
                    f"owner is {krow['owner_execution_id']!r}"
                )
            await conn.execute(
                """
                UPDATE idempotency_keys
                SET status = 'COMPLETED', result_ref = ?, updated_at = ?
                WHERE scope = ? AND request_id = ?
                """,
                (result_ref, now_iso, scope, request_id),
            )

    async def fail(
        self,
        *,
        scope: str,
        request_id: str,
        execution_id: str | None = None,
        error_ref: str | None = None,
    ) -> None:
        now_iso = datetime.now(timezone.utc).isoformat()
        async with self._store.transaction() as conn:
            if execution_id is not None:
                await conn.execute(
                    """
                    UPDATE idempotency_keys
                    SET status = 'FAILED', result_ref = ?, updated_at = ?
                    WHERE scope = ? AND request_id = ?
                      AND status = 'IN_PROGRESS'
                      AND (owner_execution_id IS NULL OR owner_execution_id = ?)
                    """,
                    (error_ref, now_iso, scope, request_id, execution_id),
                )
            else:
                await conn.execute(
                    """
                    UPDATE idempotency_keys
                    SET status = 'FAILED', result_ref = ?, updated_at = ?
                    WHERE scope = ? AND request_id = ? AND status = 'IN_PROGRESS'
                    """,
                    (error_ref, now_iso, scope, request_id),
                )

    async def execute_idempotent(
        self,
        *,
        scope: str,
        request_id: str,
        operation: Callable[[], Awaitable[str | None]],
        agent_id: str | None = None,
        execution_id: str | None = None,
        lease_s: float | None = None,
    ) -> tuple[bool, str | None]:
        """Run `operation` at most once for `(scope, request_id)`.

        Returns `(was_cached, result_ref)`.
        """
        claim = await self.claim(
            scope=scope,
            request_id=request_id,
            execution_id=execution_id,
            lease_s=lease_s,
        )
        if claim.already_completed:
            return True, claim.result_ref
        try:
            result_ref = await operation()
        except BaseException:
            await self.fail(scope=scope, request_id=request_id, execution_id=execution_id)
            raise
        await self.complete(
            scope=scope,
            request_id=request_id,
            result_ref=result_ref,
            agent_id=agent_id,
            execution_id=execution_id,
        )
        return False, result_ref
