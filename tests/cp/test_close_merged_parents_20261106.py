"""Delivering rows whose branch already merged are closed as done, with the proof (2026-11-06).

Live: build jobs 01a1b1a9-e18d (fleet-ops main 63705d15) and 01a1b18d-6384 (graeae-hive integrate
88966115) stayed needs-review after the merge train fast-forwarded them. The doctor already has the
rule (superseded_by_merged -> close_with_evidence) but production never supplied the ancestry fact
and the action had no live handler.
"""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from fastapi import HTTPException

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus
from hive.bus.routers import admin as admin_router
from hive.cp import live_registry, runner
from hive.persistence.sqlite import SqliteHiveRepository

ACTOR = "urn:agent:opencode:operator:1"
SHA = "a" * 40


def _row(**over):
    row = {
        "job_id": "job-1",
        "state": "awaiting_review",
        "status": "needs-review",
        "kind": "build:zeroclaw",
        "repo": "fleet-ops",
        "head_branch": "hv/x",
        "target_branch": "main",
        "head_sha": SHA,
    }
    row.update(over)
    return row


class SupersededFactTests(unittest.TestCase):
    def test_merged_branch_sets_the_fact(self):
        rows = asyncio.run(runner.with_superseded([_row()], branch_merged={("fleet-ops", "hv/x", "main"): True}))
        self.assertIs(rows[0]["head_merged_into_target"], True)
        self.assertEqual(runner.triage_class(rows[0]), "superseded_by_merged")

    def test_unmerged_branch_never_closes(self):
        rows = asyncio.run(runner.with_superseded([_row()], branch_merged={("fleet-ops", "hv/x", "main"): False}))
        self.assertIs(rows[0]["head_merged_into_target"], False)
        self.assertNotEqual(runner.triage_class(rows[0]), "superseded_by_merged")

    def test_unknown_branch_stays_unknown(self):
        rows = asyncio.run(runner.with_superseded([_row()], branch_merged={}))
        self.assertNotIn("head_merged_into_target", rows[0])

    def test_review_and_verify_children_are_not_considered(self):
        keys = runner.branch_merge_candidates([_row(kind="review:build:zeroclaw"), _row(kind="verify:build:zeroclaw")])
        self.assertEqual(keys, [])

    def test_candidates_are_needs_review_or_failed_build_rows(self):
        keys = runner.branch_merge_candidates(
            [_row(), _row(job_id="j2", status="claimed"), _row(job_id="j3", status="failed")]
        )
        self.assertEqual(keys, [("fleet-ops", "hv/x", "main")])


class HandlerTests(unittest.TestCase):
    def test_close_with_evidence_closes_as_done_with_the_proof(self):
        client = mock.Mock()
        client.reclassify.return_value = {"ok": ["job-1"]}
        entry = {"job_id": "job-1", "rule": "superseded", "outcome": {"evidence": {"head_merged_into_target": True}}}
        row = _row()
        handler = live_registry.HANDLERS["disposition"]["close_with_evidence"]
        out = (
            asyncio.run(handler(client, entry, row))
            if asyncio.iscoroutinefunction(handler)
            else handler(client, entry, row)
        )
        self.assertEqual(out, {"ok": ["job-1"]})
        args, kwargs = client.reclassify.call_args
        self.assertEqual(args[0], ["job-1"])
        self.assertEqual(args[1], "done")
        evidence = kwargs["fields"]["closure_evidence"]
        self.assertEqual(evidence["merged_into"], "main")
        self.assertEqual(evidence["head_sha"], SHA)

    def test_handler_refuses_without_proof(self):
        client = mock.Mock()
        handler = live_registry.HANDLERS["disposition"]["close_with_evidence"]
        with self.assertRaises(live_registry.Refused):
            r = handler(client, {"job_id": "job-1", "outcome": {}}, _row())
            if asyncio.iscoroutine(r):
                asyncio.run(r)
        client.reclassify.assert_not_called()


class BusDoneTargetTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "close.db"))
        await self.repo.init(agent_bus.SCHEMA)
        async with self.repo.connection() as tx:
            for jid, st in (("job-1", "needs-review"), ("job-2", "queued")):
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, repo, result) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (jid, "urn:s", "build:zeroclaw", st, time.time(), "fleet-ops", json.dumps({"head_sha": SHA})),
                )
            await tx.commit()

    async def _reclassify(self, ids, fields=None):
        req = agent_bus.ReclassifyRequest(job_ids=ids, status="done", reason="merged", fields=fields)
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_reclassify_jobs(req, actor=ACTOR)

    async def _status(self, jid):
        async with self.repo.connection() as tx:
            async with tx.execute("SELECT status, result FROM jobs WHERE id=?", (jid,)) as cur:
                return await cur.fetchone()

    async def test_done_needs_merge_proof(self):
        with self.assertRaises(HTTPException) as ctx:
            await self._reclassify(["job-1"])
        self.assertEqual(ctx.exception.status_code, 422)
        self.assertEqual((await self._status("job-1"))[0], "needs-review")

    async def test_done_with_proof_closes_the_row(self):
        out = await self._reclassify(["job-1"], {"closure_evidence": {"merged_into": "main", "head_sha": SHA}})
        self.assertEqual(out["ok"], ["job-1"])
        status, raw = await self._status("job-1")
        self.assertEqual(status, "done")
        self.assertEqual(json.loads(raw)["closure_evidence"]["merged_into"], "main")

    async def test_done_never_closes_a_queued_row(self):
        out = await self._reclassify(["job-2"], {"closure_evidence": {"merged_into": "main", "head_sha": SHA}})
        self.assertEqual(out["ok"], [])
        self.assertEqual((await self._status("job-2"))[0], "queued")


if __name__ == "__main__":
    unittest.main()
