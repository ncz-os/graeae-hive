"""Incident 2026-11-03: the bus reaper logged
``reaper error: name 'DEP_PURGED_STATUS' is not defined`` every 30 s.

Merge a31a3db (2026-10-27) took the retention-sweep dependency release from
one side and the ``hive.bus.deps`` import block from the other, so
``hive/bus/app.py`` used ``DEP_PURGED_STATUS`` without importing it. The name
is only evaluated once the retention sweep actually deletes a row, and the
NameError then rolled the whole sweep back before its commit, so the same old
rows were found (and the same error logged) on every pass, and the capacity
ledger flush after it never ran.

The existing tests drive the repository helpers and ``release_dependencies``
directly; none ran ``reaper_task`` itself through a sweep that deletes, which
is the only place the missing import is evaluated. This one does.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

# These defaults must be present when the app is imported, but pytest collects
# all modules before running tests. Defer them until this module starts.
_TOKEN_DEFAULTS = {"HIVE_BUS_TOKEN": "test-bus-token", "HIVE_BUS_ADMIN_TOKEN": "test-admin-token"}
_previous_tokens = {}
_previous_doctor_tokens = {}


def setUpModule():
    global agent_bus, hive_bus_app, sqlite_mod
    _previous_tokens.update({name: os.environ.get(name) for name in _TOKEN_DEFAULTS})
    doctor = sys.modules.get("hive.core.doctor_core")
    if doctor is not None:
        _previous_doctor_tokens.update({name: getattr(doctor, name) for name in _TOKEN_DEFAULTS})
    for name, value in _TOKEN_DEFAULTS.items():
        os.environ.setdefault(name, value)
    try:
        import agent_bus
        from hive.bus import app as hive_bus_app
        from hive.persistence import sqlite as sqlite_mod
    except BaseException:
        tearDownModule()
        raise


def tearDownModule():
    # The app imports doctor_core, which caches both tokens at import time.
    doctor = sys.modules.get("hive.core.doctor_core")
    if doctor is not None:
        for name in _TOKEN_DEFAULTS:
            setattr(doctor, name, _previous_doctor_tokens.get(name, _previous_tokens.get(name) or ""))
    _previous_doctor_tokens.clear()
    for name, value in _previous_tokens.items():
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value
    _previous_tokens.clear()


class ReaperRetentionSweepReleaseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.repo = sqlite_mod.SqliteHiveRepository(str(Path(td.name) / "reaper.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _mk(self, job_id, *, status, started_at, ended_at=None, deps=None):
        async with self.repo.connection() as db:
            await db.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, description, status, started_at, "
                "ended_at, depends_on, max_retries) VALUES (?, 'urn:submitter', 'build', 'real work', "
                "?, ?, ?, ?, 0)",
                (job_id, status, started_at, ended_at, json.dumps(deps) if deps else None),
            )
            await db.commit()

    async def _row(self, job_id):
        async with self.repo.connection() as db:
            async with db.execute("SELECT status, depends_on FROM jobs WHERE id=?", (job_id,)) as cur:
                row = await cur.fetchone()
        return tuple(row) if row else None

    async def _run_one_reaper_pass(self) -> str:
        """Run exactly one iteration of the real ``reaper_task`` loop."""
        sleeps = 0

        async def one_pass_sleep(_seconds):
            nonlocal sleeps
            sleeps += 1
            if sleeps > 1:
                raise asyncio.CancelledError

        @contextlib.asynccontextmanager
        async def connect_db():
            async with self.repo.connection() as db:
                yield db

        with (
            mock.patch.object(hive_bus_app.asyncio, "sleep", one_pass_sleep),
            mock.patch.object(hive_bus_app, "hive_repo", return_value=self.repo),
            mock.patch.object(hive_bus_app, "connect_db", connect_db),
            self.assertLogs(hive_bus_app.log, level="DEBUG") as logs,
        ):
            with self.assertRaises(asyncio.CancelledError):
                await hive_bus_app.reaper_task(hive_bus_app.app)
        self.assertEqual(sleeps, 2, "the loop body must have run exactly once")
        return "\n".join(logs.output)

    async def test_retention_sweep_purges_and_settles_dependents_without_error(self):
        old = time.time() - (hive_bus_app.RETAIN_DONE_JOBS_DAYS + 3) * 86400
        await self._mk("old-dep", status="failed", started_at=old, ended_at=old)
        await self._mk("young", status="done", started_at=old, ended_at=time.time())
        await self._mk("dependent", status="queued", started_at=time.time(), deps=["old-dep"])
        async with self.repo.connection() as db:
            await db.execute("INSERT INTO job_audit_log (job_id, ts, patch) VALUES ('old-dep', ?, '{}')", (old,))
            await db.execute(
                "INSERT INTO job_result_history (id, job_id, attempt, archived_at, payload) "
                "VALUES ('history', 'old-dep', 1, ?, '{}')",
                (old,),
            )
            await db.execute(
                "INSERT INTO job_codex_authorizations (job_id, model, actor_urn, created_at) "
                "VALUES ('old-dep', 'model', 'urn:operator', ?)",
                (old,),
            )
            await db.commit()

        output = await self._run_one_reaper_pass()

        self.assertNotIn("reaper error", output)
        self.assertIn("job retention sweep: removed 1 terminal jobs", output)
        self.assertEqual(output.count("job retention sweep:"), 1)
        self.assertIsNone(await self._row("old-dep"), "the old terminal job is purged")
        self.assertEqual(await self._row("young"), ("done", None))
        async with self.repo.connection() as db:
            for table in ("job_audit_log", "job_result_history", "job_codex_authorizations"):
                async with db.execute(f"SELECT 1 FROM {table} WHERE job_id='old-dep'") as cur:
                    self.assertIsNone(await cur.fetchone(), table)
        status, depends_on = await self._row("dependent")
        # 2026-11-07: the purged dep had FAILED, so its dependent is cancelled
        # (dependency_failed), never released as runnable; the edge is kept.
        self.assertEqual(status, "cancelled")
        self.assertIn("old-dep", json.loads(depends_on or "[]"))

        self.assertNotIn("removed 1 terminal jobs", await self._run_one_reaper_pass())

    async def test_job_finishing_during_sweep_is_not_expired(self):
        now = time.time()
        old = now - (hive_bus_app.RETAIN_DONE_JOBS_DAYS + 3) * 86400
        await self._mk("old", status="done", started_at=old, ended_at=old)
        await self._mk("running", status="running", started_at=old)
        cascade = hive_bus_app._cascade_delete_jobs

        async def finish_during_sweep(db, ids):
            swept = await cascade(db, ids)
            await db.execute("UPDATE jobs SET status='done', ended_at=? WHERE id='running'", (now + 1,))
            return swept

        with mock.patch.object(hive_bus_app, "_cascade_delete_jobs", side_effect=finish_during_sweep):
            async with self.repo.connection() as db:
                await hive_bus_app._step_retention(db, self.repo)
        self.assertIsNone(await self._row("old"))
        self.assertEqual(await self._row("running"), ("done", None))

    async def test_retention_invariant_detects_an_expired_job_on_an_empty_sweep(self):
        old = time.time() - (hive_bus_app.RETAIN_DONE_JOBS_DAYS + 3) * 86400
        await self._mk("old", status="done", started_at=old)
        with mock.patch.object(
            self.repo,
            "select_sweepable_terminal_job_ids",
            wraps=self.repo.select_sweepable_terminal_job_ids,
            side_effect=[[], mock.DEFAULT],
        ):
            async with self.repo.connection() as db:
                with self.assertRaisesRegex(RuntimeError, "expired terminal jobs remain"):
                    await hive_bus_app._step_retention(db, self.repo)

    async def test_retention_invariant_rolls_back_when_dependents_are_unsettled(self):
        now = time.time()
        old = now - (hive_bus_app.RETAIN_DONE_JOBS_DAYS + 3) * 86400
        await self._mk("old", status="done", started_at=old)
        await self._mk("dependent", status="queued", started_at=now, deps=["old"])
        with mock.patch.object(hive_bus_app, "release_dependencies", new_callable=mock.AsyncMock):
            async with self.repo.connection() as db:
                with self.assertLogs(hive_bus_app.log, level="ERROR") as logs:
                    outcome = await hive_bus_app.reaper_pass(db, self.repo)
        self.assertFalse(outcome["retention"])
        self.assertIn("job dependent still waits on a purged dependency", "\n".join(logs.output))
        self.assertEqual(await self._row("old"), ("done", None))
        self.assertEqual(await self._row("dependent"), ("queued", '["old"]'))

        await self._run_one_reaper_pass()
        self.assertIsNone(await self._row("old"))
        self.assertEqual(await self._row("dependent"), ("queued", None))

    async def test_retention_invariant_detects_a_leftover_artifact(self):
        old = time.time() - (hive_bus_app.RETAIN_DONE_JOBS_DAYS + 3) * 86400
        await self._mk("old", status="done", started_at=old)
        async with self.repo.connection() as db:
            await db.execute("INSERT INTO job_audit_log (job_id, ts, patch) VALUES ('old', ?, '{}')", (old,))
            await db.execute(
                "CREATE TRIGGER keep_audit BEFORE DELETE ON job_audit_log BEGIN SELECT RAISE(IGNORE); END"
            )
            await db.commit()
            with self.assertRaisesRegex(RuntimeError, "purged job old still has rows"):
                await hive_bus_app._step_retention(db, self.repo)

    async def test_bus_app_module_has_no_undefined_names(self):
        """The reaper's purge release names a status the module must define."""
        from hive.bus.deps import DEP_PURGED_STATUS

        self.assertEqual(getattr(hive_bus_app, "DEP_PURGED_STATUS", None), DEP_PURGED_STATUS)


if __name__ == "__main__":
    unittest.main()
