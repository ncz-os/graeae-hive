"""Transaction boundary for versioned control-plane actions which own a bus database write."""

from __future__ import annotations

import json
from contextlib import AsyncExitStack, asynccontextmanager
from contextvars import ContextVar

from fastapi import HTTPException

current = ContextVar("bus_operation", default=None)


class Completed(Exception):
    """Another request already committed this operation."""

    def __init__(self, response):
        self.response = response


class BorrowedTransaction:
    """The enclosing operation owns commit. Domain SQL and savepoints use the actual handle."""

    def __init__(self, raw):
        self.raw = raw

    def __getattr__(self, name):
        return getattr(self.raw, name)

    async def commit(self):
        pass

    async def rollback(self):
        # A domain operation cannot discard the outer receipt and then report success.
        raise HTTPException(409, "operation_rolled_back")


class Operation:
    def __init__(self, repo, key, fingerprint, guard):
        self.repo = repo
        self.key = key
        self.fingerprint = fingerprint
        self.guard = guard
        self.tx = None
        self.stack = AsyncExitStack()
        self.frames = []
        self.after_commit = []

    def __getattr__(self, name):
        return getattr(self.repo, name)

    @asynccontextmanager
    async def connection(self):
        if self.tx is None:
            async with self.repo.connection() as tx:
                yield tx
        else:
            yield self.tx

    async def receipt(self):
        async with self.repo.connection() as tx:
            return await self.read_receipt(tx)

    async def read_receipt(self, tx):
        async with tx.execute(
            "SELECT request_hash,response_json FROM job_requeue_receipts WHERE operation_id=?", (self.key,)
        ) as cur:
            row = await cur.fetchone()
        if row is not None:
            if row[0] != self.fingerprint:
                raise HTTPException(409, "operation_request_conflict")
            return json.loads(row[1])
        return None

    async def begin(self):
        if self.tx is not None:
            return
        raw = await self.stack.enter_async_context(self.repo.connection())
        try:
            # First DML starts SQLite's outer transaction. On PostgreSQL the unique
            # key waits for any uncommitted winner before succeeding or conflicting.
            await raw.execute(
                "INSERT INTO job_requeue_receipts (operation_id,request_hash,response_json) VALUES (?,?,?)",
                (self.key, self.fingerprint, "{}"),
            )
        except Exception:
            await raw.rollback()
            prior = await self.read_receipt(raw)
            if prior is not None:
                raise Completed(prior) from None
            raise
        self.tx = BorrowedTransaction(raw)
        for guard in self.guard:
            job_id = guard["job_id"]
            # Acquire the actual row before rechecking any observed head/attempt.
            await raw.execute("UPDATE jobs SET retry_count=retry_count WHERE id=?", (job_id,))
            async with raw.execute(
                "SELECT status,retry_count,repo,base_branch,head_branch,result FROM jobs WHERE id=?", (job_id,)
            ) as cur:
                row = await cur.fetchone()
            if row is None:
                raise HTTPException(409, "stale_operation_subject")
            observed = dict(zip(("status", "retry_count", "repo", "base_branch", "head_branch"), row[:5], strict=True))
            result = json.loads(row[5]) if isinstance(row[5], (str, bytes)) and row[5] else row[5] or {}
            observed["head_sha"] = (
                (result.get("head_sha") or result.get("remote_sha")) if isinstance(result, dict) else None
            )
            from hive.core.operations import digest

            observed["result_hash"] = digest(result)
            if any(observed.get(k) != v for k, v in guard.items() if k != "job_id"):
                raise HTTPException(409, "stale_operation_subject")

    async def finish(self, response):
        from hive.bus import event_relay
        from hive.bus.domain.review_dispatch import run_after_commit

        if self.tx is None:
            raise RuntimeError("operation never entered its mutation transaction")
        await self.tx.raw.execute(
            "UPDATE job_requeue_receipts SET response_json=? WHERE operation_id=?",
            (json.dumps(response, allow_nan=False), self.key),
        )
        with event_relay.pending_inline(self.frames):
            await self.tx.raw.commit()
            for frame in self.frames:
                await event_relay.publish_inline(frame)
        await run_after_commit(self.after_commit)


async def begin():
    op = current.get()
    if op is not None:
        await op.begin()
