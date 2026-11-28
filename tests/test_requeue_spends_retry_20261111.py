"""An admin requeue spends one retry (2026-11-11 audit H3).

``REQUEUE_RESET_SETS`` wrote ``retry_count=0`` on every requeue, so a row that
was requeued and failed again came back with a fresh budget and
``_retry_budget_exhausted`` never tripped: an operator (or a loop) could
requeue the same dead row for ever. A requeue is an attempt, like the
``job_result_history.attempt`` it archives: the counter advances and the
budget rule sees it.
"""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus  # noqa: E402
from hive.bus.routers import admin as admin_router  # noqa: E402
from hive.persistence import sqlite as sqlite_mod  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

ACTOR = "urn:agent:claude-code:host:audit"


class RequeueSpendsARetry(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "h3.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _insert(self, job_id: str, *, max_retries: int, retry_count: int = 0) -> None:
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, retry_count, max_retries, result) "
                "VALUES (?, ?, ?, 'failed', 1.0, ?, ?, ?)",
                (job_id, "urn:submitter", "fix:test", retry_count, max_retries, '{"error": "boom"}'),
            )
            await tx.commit()

    async def _fail(self, job_id: str) -> None:
        async with self.repo.connection() as tx:
            await tx.execute("UPDATE jobs SET status='failed', result=? WHERE id=?", ('{"error": "again"}', job_id))
            await tx.commit()

    async def _row(self, job_id: str) -> tuple:
        async with self.repo.connection() as tx:
            async with tx.execute("SELECT status, retry_count FROM jobs WHERE id=?", (job_id,)) as cur:
                return tuple(await cur.fetchone())

    async def _requeue(self, job_id: str):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_requeue_jobs(
                agent_bus.RequeueRequest(job_ids=[job_id], reason="audit"), actor=ACTOR
            )

    def test_reset_sets_do_not_zero_the_counter(self):
        assert sqlite_mod.REQUEUE_RESET_SETS.get("retry_count") != 0

    async def test_requeue_advances_retry_count(self):
        await self._insert("j1", max_retries=3, retry_count=1)
        result = await self._requeue("j1")
        assert result["ok"] == ["j1"], result
        assert await self._row("j1") == ("queued", 2)

    async def test_requeued_then_failed_job_exhausts_its_budget(self):
        await self._insert("j2", max_retries=1)
        first = await self._requeue("j2")
        assert first["ok"] == ["j2"], first
        await self._fail("j2")
        second = await self._requeue("j2")
        assert second["ok"] == [], second
        assert second["skipped_retry_budget"] == ["j2"], second
        assert await self._row("j2") == ("failed", 1)

    async def test_override_still_counts_the_attempt(self):
        await self._insert("j3", max_retries=1, retry_count=1)
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            result = await admin_router.admin_requeue_jobs(
                agent_bus.RequeueRequest(
                    job_ids=["j3"], reason="audit", override_max_retries=True, override_reason="operator"
                ),
                actor=ACTOR,
            )
        assert result["ok"] == ["j3"], result
        assert await self._row("j3") == ("queued", 2)
