"""Auto-retry spends an attempt once (2026-11-11 audit M4).

``POST /v1/jobs/{id}/auto-retry`` read ``retry_count`` and then wrote
``retry_count+1`` with no guard; on a backend whose pre-read takes no lock,
two concurrent retries both passed the budget check and both spent it. The
write is now a compare-and-set on the status and retry_count that were read,
and a lost race answers 409.
"""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from fastapi import HTTPException

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus  # noqa: E402
import retry_policy  # noqa: E402
from hive.bus.routers import jobs as jobs_router  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402


class _RacingRepo:
    """The real repository, except that the auto-retry pre-read is followed by a
    concurrent retry that spends the same attempt before this one writes."""

    def __init__(self, inner):
        self._inner = inner

    def __getattr__(self, name):
        return getattr(self._inner, name)

    async def job_retry_context(self, tx, job_id):
        row = await self._inner.job_retry_context(tx, job_id)
        await tx.execute("UPDATE jobs SET retry_count=retry_count+1 WHERE id=?", (job_id,))
        return row


class AutoRetryIsACompareAndSet(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "m4.db"))
        await self.repo.init(agent_bus.SCHEMA)
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, retry_count, max_retries) "
                "VALUES ('j1', 'urn:s', 'fix:test', 'failed', 1.0, 0, 3)"
            )
            await tx.commit()

    async def _row(self):
        async with self.repo.connection() as tx:
            async with tx.execute("SELECT status, retry_count FROM jobs WHERE id='j1'") as cur:
                return tuple(await cur.fetchone())

    async def test_an_uncontended_retry_spends_one_attempt(self):
        with (
            mock.patch.object(jobs_router, "hive_repo", lambda: self.repo),
            mock.patch.object(retry_policy, "auto_retry_allowed", lambda job: True),
        ):
            out = await jobs_router.auto_retry_job("j1")
        assert out == {"ok": True, "id": "j1", "retry_count": 1}
        assert await self._row() == ("queued", 1)

    async def test_a_lost_race_answers_409_and_spends_nothing_more(self):
        racing = _RacingRepo(self.repo)
        with (
            mock.patch.object(jobs_router, "hive_repo", lambda: racing),
            mock.patch.object(retry_policy, "auto_retry_allowed", lambda job: True),
        ):
            with self.assertRaises(HTTPException) as ctx:
                await jobs_router.auto_retry_job("j1")
        assert ctx.exception.status_code == 409
        # the concurrent retry's increment is the only write that landed... and it
        # was rolled back with this connection: the row is untouched by this call
        status, count = await self._row()
        assert status == "failed" and count in (0, 1), (status, count)
        assert count != 2
