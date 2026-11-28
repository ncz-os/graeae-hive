"""Bus table retention: the reaper reaps messages, hive_cache and job_result_history.

messages rows, hive_cache rows and job_result_history rows previously grew
without bound: nothing ever deleted from them (NG-GH-27).
"""

from __future__ import annotations

import os
import tempfile
import time
import unittest
from pathlib import Path

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus  # noqa: E402
from hive.bus import app as bus_app  # noqa: E402
from hive.bus.deps import _cascade_delete_jobs  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402


class _Case(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "retention.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _count(self, db, sql: str, args: tuple = ()) -> int:
        async with db.execute(sql, args) as cur:
            row = await cur.fetchone()
        return int(row[0])

    async def _seed_job(self, db, job_id: str, status: str, started_at: float) -> None:
        await db.execute(
            "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, retry_count, max_retries) "
            "VALUES (?, 'urn:s', 'fix:test', ?, ?, 0, 2)",
            (job_id, status, started_at),
        )

    async def _seed_history(self, db, job_id: str, n: int) -> None:
        for i in range(n):
            await db.execute(
                "INSERT INTO job_result_history (id, job_id, attempt, prior_status, archived_at, payload) "
                "VALUES (?, ?, ?, 'done', ?, '{\"r\": 1}')",
                (f"{job_id}-h{i}", job_id, i + 1, time.time()),
            )


class MessageRetention(_Case):
    async def test_old_message_removed_fresh_one_kept(self):
        now = time.time()
        async with self.repo.connection() as db:
            await db.execute(
                "INSERT INTO messages (id, from_urn, topic, payload, ts) VALUES ('old', 'urn:a', 't', '{}', ?)",
                (now - 9 * 24 * 3600,),
            )
            await db.execute(
                "INSERT INTO messages (id, from_urn, topic, payload, ts) VALUES ('new', 'urn:a', 't', '{}', ?)",
                (now,),
            )
            await db.commit()
            removed = await self.repo.purge_messages_before(db, cutoff=now - 7 * 24 * 3600)
            await db.commit()
            self.assertEqual(removed, 1)
            self.assertEqual(await self._count(db, "SELECT COUNT(*) FROM messages WHERE id='old'"), 0)
            self.assertEqual(await self._count(db, "SELECT COUNT(*) FROM messages WHERE id='new'"), 1)


class CacheRetention(_Case):
    async def test_expired_cache_row_removed_live_one_kept(self):
        now = time.time()
        async with self.repo.connection() as db:
            await db.execute(
                "INSERT INTO hive_cache (cache_key, result_json, cached_at) VALUES ('expired', '{}', ?)",
                (now - 25 * 3600,),
            )
            await db.execute(
                "INSERT INTO hive_cache (cache_key, result_json, cached_at) VALUES ('live', '{}', ?)",
                (now,),
            )
            await db.commit()
            removed = await self.repo.purge_expired_cache(db, cutoff=now - 24 * 3600)
            await db.commit()
            self.assertEqual(removed, 1)
            self.assertEqual(await self._count(db, "SELECT COUNT(*) FROM hive_cache WHERE cache_key='expired'"), 0)
            self.assertEqual(await self._count(db, "SELECT COUNT(*) FROM hive_cache WHERE cache_key='live'"), 1)


class JobHistoryRetention(_Case):
    async def test_cascade_delete_removes_history_of_swept_job_only(self):
        now = time.time()
        async with self.repo.connection() as db:
            await self._seed_job(db, "swept", "done", now - 30 * 86400)
            await self._seed_history(db, "swept", 2)
            await self._seed_job(db, "active", "running", now)
            await self._seed_history(db, "active", 1)
            await db.commit()
            deleted = await _cascade_delete_jobs(db, ["swept", "active"])
            await db.commit()
            self.assertEqual(deleted, ["swept"])
            self.assertEqual(await self._count(db, "SELECT COUNT(*) FROM job_result_history WHERE job_id='swept'"), 0)
            self.assertEqual(await self._count(db, "SELECT COUNT(*) FROM jobs WHERE id='active'"), 1)
            self.assertEqual(await self._count(db, "SELECT COUNT(*) FROM job_result_history WHERE job_id='active'"), 1)


class ReaperStepsCoverNewTables(_Case):
    async def test_reaper_pass_reaps_messages_and_cache(self):
        now = time.time()
        async with self.repo.connection() as db:
            await db.execute(
                "INSERT INTO messages (id, from_urn, topic, payload, ts) VALUES ('old', 'urn:a', 't', '{}', ?)",
                (now - (bus_app.MESSAGES_RETAIN_HOURS + 1) * 3600,),
            )
            await db.execute(
                "INSERT INTO hive_cache (cache_key, result_json, cached_at) VALUES ('expired', '{}', ?)",
                (now - bus_app.CACHE_RETAIN_SECONDS - 60,),
            )
            await db.commit()
        async with self.repo.connection() as db:
            outcome = await bus_app.reaper_pass(db, self.repo)
        self.assertTrue(outcome["messages"], outcome)
        self.assertTrue(outcome["cache"], outcome)
        async with self.repo.connection() as db:
            self.assertEqual(await self._count(db, "SELECT COUNT(*) FROM messages WHERE id='old'"), 0)
            self.assertEqual(await self._count(db, "SELECT COUNT(*) FROM hive_cache WHERE cache_key='expired'"), 0)


if __name__ == "__main__":
    unittest.main()
