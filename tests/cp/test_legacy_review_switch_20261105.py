"""INBOX 33: the cp reviewer loop replaces the bus's automatic needs-review dispatch.

``HIVE_LEGACY_REVIEW_DISPATCH=off`` stops the two bus call sites that created a
review child when a row entered ``needs-review`` (the job PATCH and the admin
reclassify). The cp reviewer's own endpoint (POST /v1/admin/jobs/review) is
unaffected, so the switch-over cannot lose a review.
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
from hive.bus.domain import review_dispatch
from hive.bus.routers import admin as admin_router
from hive.persistence.sqlite import SqliteHiveRepository

ACTOR = "urn:agent:opencode:operator:1"


class SwitchHelperTests(unittest.TestCase):
    def test_default_is_on(self):
        self.assertTrue(review_dispatch.legacy_review_dispatch_enabled({}))
        self.assertTrue(review_dispatch.legacy_review_dispatch_enabled({"HIVE_LEGACY_REVIEW_DISPATCH": ""}))
        self.assertTrue(review_dispatch.legacy_review_dispatch_enabled({"HIVE_LEGACY_REVIEW_DISPATCH": "on"}))

    def test_off_values(self):
        for value in ("off", "OFF", "0", "false", "no", " off "):
            self.assertFalse(review_dispatch.legacy_review_dispatch_enabled({"HIVE_LEGACY_REVIEW_DISPATCH": value}), value)


class ReclassifySwitchTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "sw.db"))
        await self.repo.init(agent_bus.SCHEMA)
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, repo, result) "
                "VALUES ('j1','urn:s','fix:test','failed',?, 'qwen38','graeae-hive',?)",
                (time.time(), json.dumps({"exit_code": 1})),
            )
            await tx.commit()

    async def _to_needs_review(self):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_reclassify_jobs(
                agent_bus.ReclassifyRequest(job_ids=["j1"], status="needs-review", reason="t"), actor=ACTOR
            )

    async def _children(self):
        async with self.repo.connection() as tx:
            _t, rows = await self.repo.list_jobs(tx, parent_job_id="j1", limit=20)
        return rows

    async def test_switch_on_dispatches_a_review_child(self):
        with mock.patch.dict(os.environ, {"HIVE_LEGACY_REVIEW_DISPATCH": "on"}):
            out = await self._to_needs_review()
        self.assertEqual(out["ok"], ["j1"])
        self.assertEqual(len(await self._children()), 1)

    async def test_switch_off_creates_no_child_but_moves_the_row(self):
        with mock.patch.dict(os.environ, {"HIVE_LEGACY_REVIEW_DISPATCH": "off"}):
            out = await self._to_needs_review()
        self.assertEqual(out["ok"], ["j1"])
        self.assertEqual(await self._children(), [])
