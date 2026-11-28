"""INBOX 42: one job's dedup conflict is that job's skip, not the batch's 500.

Live 2026-11-05: requeueing ``[01a1ad6e-16f9, 01a1adaa-0455]`` in one call
answered HTTP 500. Each alone was fine. The bus journal shows
``oracledb.IntegrityError ORA-00001 ... MNEMOS.HIVE_JOBS_ACTIVE_DEDUP_UQ`` from
``archive_and_requeue_job``: two jobs of one batch shared a dedup hash, and the
active-only unique index refuses the second one becoming active while the first
is. The endpoint already has ``skipped_conflict`` for exactly this answer
(``changed != 1``); it just never gets there, because the storage error leaves
the per-job loop as an unhandled exception and the whole batch 500s -- losing
the jobs that would have succeeded.
"""

from __future__ import annotations

import unittest
from unittest import mock

import agent_bus
from hive.bus.routers import admin as admin_router

ACTOR = "urn:agent:opencode:operator:1"


class OracleIntegrityError(Exception):
    """The oracledb shape :func:`hive.bus.domain.jobs.is_dedup_violation` reads."""


class _Cursor:
    def __init__(self, row):
        self._row = row

    async def fetchone(self):
        return self._row


class _Exec:
    def __init__(self, row):
        self._row = row

    async def __aenter__(self):
        return _Cursor(self._row)

    async def __aexit__(self, *exc):
        return False

    def __await__(self):
        # ``await tx.execute(...)`` (the event INSERT) works like a real cursor.
        async def _done():
            return _Cursor(self._row)

        return _done().__await__()


class _Tx:
    def __init__(self, rows):
        self.rows = rows
        self.committed = False

    def execute(self, _sql, params=()):
        return _Exec(self.rows.get(params[0] if params else None))

    async def commit(self):
        self.committed = True


class _Repo:
    """A repository whose second job answers ORA-00001 on the requeue UPDATE."""

    def __init__(self, rows, conflict_ids, *, error=None):
        self.rows = rows
        self.conflict_ids = set(conflict_ids)
        self.error = error
        self.tx = None  # the FIRST transaction (the requeue); later ones are event writes
        self.requeued: list[str] = []

    def connection(self):
        repo = self

        class _Ctx:
            async def __aenter__(self_inner):
                tx = _Tx(repo.rows)
                if repo.tx is None:
                    repo.tx = tx
                return tx

            async def __aexit__(self_inner, *exc):
                return False

        return _Ctx()

    async def archive_and_requeue_job(self, tx, *, job_id, **_kwargs):
        if self.error is not None and job_id in self.conflict_ids:
            raise self.error
        if job_id in self.conflict_ids:
            raise OracleIntegrityError("ORA-00001: unique constraint (MNEMOS.HIVE_JOBS_ACTIVE_DEDUP_UQ) violated")
        self.requeued.append(job_id)
        return 1


class RequeueDedupConflictTests(unittest.IsolatedAsyncioTestCase):
    ROWS = {
        "job-a": ("failed", 5, 0, None),
        "job-b": ("failed", 5, 0, None),
        "job-c": ("failed", 5, 0, None),
    }

    async def _requeue(self, repo, job_ids):
        with mock.patch.object(admin_router, "hive_repo", lambda: repo):
            return await admin_router.admin_requeue_jobs(agent_bus.RequeueRequest(job_ids=list(job_ids)), actor=ACTOR)

    async def test_a_dedup_conflict_skips_that_job_and_keeps_the_batch(self):
        repo = _Repo(self.ROWS, {"job-b"})

        results = await self._requeue(repo, ["job-a", "job-b", "job-c"])

        self.assertEqual(results["ok"], ["job-a", "job-c"])
        self.assertEqual(results["skipped_conflict"], ["job-b"])
        self.assertEqual(repo.requeued, ["job-a", "job-c"])
        self.assertTrue(repo.tx.committed, "the jobs that could be requeued are committed")

    async def test_a_failure_that_is_not_the_dedup_index_still_raises(self):
        repo = _Repo(
            self.ROWS, {"job-b"}, error=RuntimeError("ORA-00001: unique constraint (MNEMOS.HIVE_JOBS_PK) violated")
        )

        with self.assertRaises(RuntimeError):
            await self._requeue(repo, ["job-a", "job-b"])


class _RecordingTx(_Tx):
    def __init__(self, rows):
        super().__init__(rows)
        self.statements: list[str] = []

    def execute(self, sql, params=()):
        self.statements.append(" ".join(str(sql).split()))
        return super().execute(sql, params)


class _PgRepo(_Repo):
    """Postgres shape (2026-11-11): asyncpg names the index jobs_active_dedup_uq and aborts the transaction."""

    def connection(self):
        repo = self

        class _Ctx:
            async def __aenter__(self_inner):
                tx = _RecordingTx(repo.rows)
                if repo.tx is None:
                    repo.tx = tx
                return tx

            async def __aexit__(self_inner, *exc):
                return False

        return _Ctx()

    async def archive_and_requeue_job(self, tx, *, job_id, **_kwargs):
        if job_id in self.conflict_ids:
            raise RuntimeError(
                'duplicate key value violates unique constraint "jobs_active_dedup_uq"'
                "\nDETAIL:  Key (dedup_hash)=(abc) already exists."
            )
        self.requeued.append(job_id)
        return 1


class RequeuePostgresConflictTests(unittest.IsolatedAsyncioTestCase):
    ROWS = RequeueDedupConflictTests.ROWS

    async def _requeue(self, repo, job_ids):
        with mock.patch.object(admin_router, "hive_repo", lambda: repo):
            return await admin_router.admin_requeue_jobs(agent_bus.RequeueRequest(job_ids=list(job_ids)), actor=ACTOR)

    def test_the_postgres_index_name_is_a_dedup_conflict(self):
        from hive.bus.domain.jobs import is_dedup_violation

        pg = 'duplicate key value violates unique constraint "jobs_active_dedup_uq"'
        self.assertTrue(is_dedup_violation(RuntimeError(pg)))
        self.assertFalse(is_dedup_violation(RuntimeError('duplicate key value violates unique constraint "jobs_pkey"')))

    async def test_each_requeue_runs_in_its_own_savepoint_and_a_conflict_rolls_back_to_it(self):
        repo = _PgRepo(self.ROWS, {"job-b"})

        results = await self._requeue(repo, ["job-a", "job-b", "job-c"])

        self.assertEqual(results["ok"], ["job-a", "job-c"])
        self.assertEqual(results["skipped_conflict"], ["job-b"])
        sp = [s for s in repo.tx.statements if "SAVEPOINT" in s]
        self.assertEqual(
            sp,
            [
                "SAVEPOINT admin_requeue",
                "RELEASE SAVEPOINT admin_requeue",
                "SAVEPOINT admin_requeue",
                "ROLLBACK TO SAVEPOINT admin_requeue",
                "SAVEPOINT admin_requeue",
                "RELEASE SAVEPOINT admin_requeue",
            ],
        )
