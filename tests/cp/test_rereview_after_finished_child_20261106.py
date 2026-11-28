"""A re-review that finished without covering the head does not lock the row for ever (2026-11-06).

Live: rows 01a1b2a4-3934, 01a1b294-98c0, 01a1b286-c774, 01a1b274-8bc3, 01a1b19d-6b66 had a re-review
for their delivered head (re_review_head set) whose child was DONE but whose evidence still named
another head (the review job had advanced the branch). The 'one re-review per (row, head)' rule kept
answering review_exists while that finished child existed, so no review could ever happen again.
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
from hive.bus.routers import admin as admin_router
from hive.persistence.sqlite import SqliteHiveRepository

ACTOR = "urn:agent:opencode:operator:1"
ROUTE = "cerberus-reviewer"
HEAD = "a" * 40
OLD = "b" * 40


class RereviewTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "rr.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _insert(self, jid, status, *, parent=None, kind="fix:test", result=None, age_s=0.0, key=None):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, status, started_at, claimed_model, repo, result, dedup_hash) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    jid,
                    "urn:s",
                    parent,
                    kind,
                    status,
                    time.time() - age_s,
                    "qwen38",
                    "graeae-hive",
                    json.dumps(result) if result is not None else None,
                    key,
                ),
            )
            await tx.commit()

    async def _parent(self, marker, child_status, *, extra_children=0):
        result = {
            "head_sha": HEAD,
            "commits": [{"sha": HEAD}],
            "review_evidence": {"reviewed_head": OLD},
            "re_review_head": HEAD,
            "auto_review_job_id": marker,
        }
        await self._insert("job-1", "needs-review", result=result)
        from hive import review_verdict
        from hive.bus.domain.review_dispatch import dedup_key

        await self._insert(
            marker,
            child_status,
            parent="job-1",
            kind="review:fix:test",
            age_s=7200,
            key=dedup_key(idempotency_key=review_verdict.rereview_key("job-1", HEAD)),
        )
        for i in range(extra_children):
            await self._insert(f"old-{i}", "done", parent="job-1", kind="review:fix:test", age_s=9000 + i, key=f"k{i}")

    async def _submit(self):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_submit_review(
                agent_bus.ReviewRequest(job_id="job-1", reviewer_route=ROUTE, reason="head_match"), actor=ACTOR
            )

    async def test_finished_rereview_that_missed_the_head_allows_another(self):
        await self._parent("rr-1", "done")
        out = await self._submit()
        self.assertNotEqual(out["review_job_id"], "rr-1")

    async def test_rereview_still_running_is_refused(self):
        await self._parent("rr-1", "claimed")
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")

    async def test_review_count_is_capped(self):
        from unittest import mock

        from hive.bus.routers import admin as admin_router

        await self._parent("rr-1", "done", extra_children=5)
        with mock.patch.object(admin_router, "MAX_REVIEWS_PER_ROW", 6), self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")


if __name__ == "__main__":
    unittest.main()
