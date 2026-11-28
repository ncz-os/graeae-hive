"""A reroute pins the name the WORKER's zoder config serves, not the roster model id (2026-11-09).

Live: 8 review children were pinned to ``gpt-oss-20b``; no host serves that id (the configured reviewer is
``cerberus-reviewer``), so zoder answered "reviewer pin no real provider is configured" (exit 40,
reviewer_unavailable) on every claim. The roster entry ``cerberus-reviewer`` carries
roles=[cerberus-reviewer, cerberus-narrator] and model_id gpt-oss-20b; the launch name is roles[0].
"""

import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus
from hive.bus.routers import admin as admin_router
from hive.bus.schemas import ReviewRerouteRequest
from hive.persistence.sqlite import SqliteHiveRepository


class RerouteLaunchPinTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "r.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _insert(self, job_id, kind, status, pref=None, parent=None, claimed_model=None):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, parent_job_id, "
                "preferred_models, eligible_hosts, placement_reason) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (job_id, "urn:s", kind, status, time.time(), claimed_model, parent, json.dumps(pref), json.dumps([]), None),
            )
            await tx.commit()

    def test_the_roster_entry_launches_by_its_first_role_not_its_model_id(self):
        route = admin_router._roster_route("cerberus-reviewer")
        self.assertEqual(route["model_id"], "muse-glimmer-30b")
        self.assertEqual(route["launch"], "cerberus-reviewer")

    async def test_a_reroute_to_the_gpt_oss_route_pins_the_launch_name(self):
        await self._insert("parent", "build:zeroclaw", "needs-review", claimed_model="qwen38")
        await self._insert("child", "review:build:zeroclaw", "queued", pref=["minimax-m3"], parent="parent")
        with mock.patch.object(admin_router, "hive_repo", return_value=self.repo):
            out = await admin_router.admin_reroute_review(
                ReviewRerouteRequest(job_id="child", reviewer_route="cerberus-reviewer"), actor="urn:agent:opencode:op:1"
            )
        self.assertTrue(out["ok"])
        async with (
            self.repo.connection() as tx,
            tx.execute("SELECT preferred_models FROM jobs WHERE id='child'") as cur,
        ):
            (pref,) = await cur.fetchone()
        self.assertEqual(json.loads(pref), ["cerberus-reviewer"])
        self.assertNotIn("gpt-oss-20b", json.loads(pref))
