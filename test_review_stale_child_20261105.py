"""Brief item 3: a dangling auto_review_job_id must not block a review.

Live 2026-11-05: eleven needs-review rows stayed 4–23 hours because
result.auto_review_job_id named a purged job. The doctor's in-flight guard and
the bus dispatch both trusted the id; each now verifies the child exists (404 =
absent, any other unreadable answer = still in flight).
"""

from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus
from hive.bus.domain import review_intent
from hive.bus.domain.review_dispatch import dispatch_needs_review
from hive.persistence.sqlite import SqliteHiveRepository
from hive.workers import doctor


class StaleChildDispatchTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "d.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _parent(self, result):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, result, head_branch, repo) "
                "VALUES ('p1', 'urn:s', 'fix:test', 'needs-review', ?, ?, 'hv/x', 'graeae-hive')",
                (time.time(), json.dumps(result)),
            )
            await tx.commit()

    async def test_a_dangling_marker_gets_a_real_child(self):
        await self._parent({"head_sha": "a" * 40, "auto_review_job_id": "gone-forever"})
        async with self.repo.connection() as tx:
            child = await dispatch_needs_review(tx, self.repo, "p1", now=time.time())
            await tx.commit()
        self.assertIsNone(child)
        key = review_intent.identity("graeae-hive", "graeae-hive", "hv/x", "a" * 40)
        with mock.patch("hive.bus.domain.review_preflight.measure", return_value={"state": "ready"}):
            await review_intent.probe(self.repo, key)
        await review_intent.resume_dispatches(self.repo)
        async with self.repo.connection() as tx:
            child = await dispatch_needs_review(tx, self.repo, "p1", now=time.time())
        self.assertIsNotNone(child)
        self.assertNotEqual(child, "gone-forever")
        async with self.repo.connection() as tx:
            _t, rows = await self.repo.list_jobs(tx, limit=10)
        parent = next(r for r in rows if r["id"] == "p1")
        result = parent["result"] if isinstance(parent["result"], dict) else json.loads(parent["result"])
        self.assertEqual(result["auto_review_job_id"], child)

    async def test_a_live_marker_is_still_reused(self):
        await self._parent({"head_sha": "a" * 40})
        key = review_intent.identity("graeae-hive", "graeae-hive", "hv/x", "a" * 40)
        with mock.patch("hive.bus.domain.review_preflight.measure", return_value={"state": "ready"}):
            await review_intent.prepare(self.repo, key, None)
        async with self.repo.connection() as tx:
            first = await dispatch_needs_review(tx, self.repo, "p1", now=time.time())
            await tx.commit()
        async with self.repo.connection() as tx:
            same = await dispatch_needs_review(tx, self.repo, "p1", now=time.time())
            await tx.commit()
        self.assertIsNotNone(first)
        self.assertEqual(first, same)


class DoctorGuardTests(unittest.TestCase):
    def test_a_404_child_is_absence(self):
        with mock.patch.object(doctor, "_http", lambda *a, **k: (404, None)):
            self.assertFalse(doctor._review_child_exists("gone"))

    def test_an_unreadable_bus_is_not_absence(self):
        def _answer(code):
            return lambda *a, **k: (code, None)

        for code in (200, 500, 0, 503):
            with mock.patch.object(doctor, "_http", _answer(code)):
                self.assertTrue(doctor._review_child_exists("maybe"), code)

    def test_a_stale_recorded_id_is_not_in_flight(self):
        job = {"id": "p1"}
        with mock.patch.object(doctor, "_http", lambda *a, **k: (404, None)):
            with mock.patch.object(doctor, "_needs_review_child_review_jobs", lambda _job: []):
                self.assertEqual(doctor._in_flight_review_job_id(job, {"auto_review_job_id": "gone"}), "")

    def test_a_live_recorded_id_is_in_flight(self):
        job = {"id": "p1"}
        with mock.patch.object(doctor, "_http", lambda *a, **k: (200, {"status": "claimed"})):
            self.assertEqual(doctor._in_flight_review_job_id(job, {"auto_review_job_id": "alive"}), "alive")
