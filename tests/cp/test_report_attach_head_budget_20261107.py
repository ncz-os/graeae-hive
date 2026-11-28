"""Bus side of the review timers (2026-11-07): the dead-review cap is per HEAD, and a report attaches.

* three dead reviews of an OLDER head locked a newly delivered head out of review for ever
  (``MAX_DEAD_REVIEW_RETRIES`` counted every dead child of the row);
* a review child that finished needs-review WITH a verdict was never read: completing it through
  ``reclassify`` (``closure_evidence.reason = report_attach``) runs the bus's own reconcile.
"""

from __future__ import annotations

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
from hive.bus.domain.review_dispatch import dead_reviews_for_head
from hive.bus.routers import admin as admin_router
from hive.persistence.sqlite import SqliteHiveRepository

ACTOR = "urn:agent:opencode:operator:1"
ROUTE = "cerberus-reviewer"
HEAD = "a" * 40
OLD = "b" * 40


def _brief(head):
    return f"READ-ONLY review. Review branch hv/x at HEAD {head} against base main."


class HeadBudgetTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "b.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _row(self, job_id, *, status, parent=None, kind="fix:test", result=None, desc=None, key=None):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, description, status, started_at, "
                "claimed_model, repo, result, dedup_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    "urn:s",
                    parent,
                    kind,
                    desc,
                    status,
                    time.time() - 7200,
                    "qwen38",
                    "graeae-hive",
                    json.dumps(result) if result is not None else None,
                    key,
                ),
            )
            await tx.commit()

    async def _parent(self, heads):
        await self._row("job-1", status="needs-review", result={"head_sha": HEAD, "commits": [{"sha": HEAD}]})
        for i, head in enumerate(heads):
            await self._row(
                f"c{i}", status="failed", parent="job-1", kind="review:fix:test", desc=_brief(head), key=f"k{i}"
            )

    async def _submit(self):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_submit_review(
                agent_bus.ReviewRequest(job_id="job-1", reviewer_route=ROUTE, reason="review_ttl_expired"), actor=ACTOR
            )

    async def test_dead_reviews_of_an_older_head_do_not_block_the_new_head(self):
        await self._parent([OLD, OLD, OLD])
        out = await self._submit()
        self.assertNotIn(out["review_job_id"], {"c0", "c1", "c2"})

    async def test_three_dead_reviews_of_the_delivered_head_still_cap_it(self):
        from unittest import mock

        from hive.bus.routers import admin as admin_router

        await self._parent([HEAD, HEAD, HEAD])
        with mock.patch.object(admin_router, "MAX_DEAD_REVIEW_RETRIES", 3), self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")

    def test_an_unattributable_dead_review_counts_against_the_head(self):
        kids = [{"kind": "review:x", "status": "failed", "description": ""}, {"kind": "review:x", "status": "done"}]
        self.assertEqual(len(dead_reviews_for_head(kids, HEAD)), 1)


class ReportAttachTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "a.db"))
        await self.repo.init(agent_bus.SCHEMA)
        async with self.repo.connection() as tx:
            rows = (
                ("job-1", None, "build:zeroclaw", "needs-review", {"head_sha": HEAD, "auto_review_job_id": "rv-1"}),
                (
                    "rv-1",
                    "job-1",
                    "review:build:zeroclaw",
                    "needs-review",
                    {
                        "verdict": {
                            "verdict": "approve",
                            "head_sha": HEAD,
                            "reviewers": [{"model": "gemma4-31b", "verdict": "approve"}],
                        },
                        "head_sha": HEAD,
                    },
                ),
                ("work-2", None, "build:zeroclaw", "needs-review", {"head_sha": HEAD}),
            )
            for jid, parent, kind, status, result in rows:
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, status, started_at, repo, result) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (jid, "urn:s", parent, kind, status, time.time(), "graeae-hive", json.dumps(result)),
                )
            await tx.commit()

    async def _reclassify(self, ids, reason="report_attach"):
        req = agent_bus.ReclassifyRequest(
            job_ids=ids, status="done", reason=reason, fields={"closure_evidence": {"reason": reason}}
        )
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_reclassify_jobs(req, actor=ACTOR)

    async def _row(self, jid):
        async with self.repo.connection() as tx:
            async with tx.execute("SELECT status, result FROM jobs WHERE id=?", (jid,)) as cur:
                status, raw = await cur.fetchone()
        return status, json.loads(raw or "{}")

    async def test_attach_completes_the_review_child_and_the_parent_reads_its_verdict(self):
        out = await self._reclassify(["rv-1"])
        self.assertEqual(out["ok"], ["rv-1"])
        status, result = await self._row("rv-1")
        self.assertEqual(status, "done")
        self.assertEqual(result["closure_evidence"]["reason"], "report_attach")
        _pstatus, parent = await self._row("job-1")
        self.assertEqual((parent.get("review_evidence") or {}).get("review_job_id"), "rv-1")

    async def test_attach_never_completes_work_without_a_merge_proof(self):
        out = await self._reclassify(["work-2"])
        self.assertEqual(out["skipped_conflict"], ["work-2"])
        self.assertEqual((await self._row("work-2"))[0], "needs-review")

    async def test_any_other_done_reason_still_needs_the_merge_proof(self):
        with self.assertRaises(HTTPException) as ctx:
            await self._reclassify(["rv-1"], reason="report_dead")
        self.assertEqual(ctx.exception.status_code, 422)


if __name__ == "__main__":
    unittest.main()
