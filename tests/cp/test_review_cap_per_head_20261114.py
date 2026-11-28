"""The review cap counts reviews of the delivered head, not every review the row ever had (2026-11-14).

Live 2026-11-14: 28 of the 42 rows in WAITING FOR REVIEW / REVIEW AGAIN held exactly 24 review children
(``MAX_REVIEWS_PER_ROW``), most of them DONE reviews of older heads (one row: 22 done, 2 cancelled).  Each
author fix round moves the head and earns a new review, so a row that is being worked is locked out of review
for good after its 24th review: the dispatch answers ``None``, the bus answers 409 ``review_exists`` on every
tick and no loop owns the row.  The lifetime count stays as a runaway backstop (raised); the cap that ends a
head's reviewing is per delivered head.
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
from hive.bus.domain import review_dispatch as rd
from hive.bus.routers import admin as admin_router
from hive.persistence.sqlite import SqliteHiveRepository

ACTOR = "urn:agent:opencode:operator:1"
ROUTE = "cerberus-reviewer"
HEAD = "a" * 40
OLD = "b" * 40


def _child(status, head, kind="review:build:zeroclaw"):
    return {"kind": kind, "status": status, "description": f"review at HEAD {head}"}


class ReviewsForHeadTests(unittest.TestCase):
    def test_counts_only_reviews_naming_the_head(self):
        kids = [_child("done", OLD)] * 30 + [_child("done", HEAD)] * 2
        self.assertEqual(len(rd.reviews_for_head(kids, HEAD)), 2)

    def test_cancelled_children_are_queue_churn_not_reviews(self):
        kids = [_child("cancelled", HEAD)] * 9 + [_child("failed", HEAD), _child("claimed", HEAD)]
        self.assertEqual(len(rd.reviews_for_head(kids, HEAD)), 2)

    def test_a_child_naming_no_head_anywhere_counts_against_no_head(self):
        # doctor_core briefs say "at HEAD (resolve and report)": counted against every head, 12 of them locked a row
        # on all future heads (the per-head cap became a lifetime cap); the row cap still counts them
        kids = [{"kind": "review:build:zeroclaw", "status": "done", "description": "at HEAD (resolve and report)"}]
        self.assertEqual(rd.reviews_for_head(kids, HEAD), [])

    def test_a_child_whose_brief_names_no_head_but_whose_verdict_does_counts_for_that_head(self):
        verdict = {"reviewer": {"verdict": "approve", "model": "m"}, "head_sha": HEAD, "remote_verified": False}
        kid = {"kind": "review:build:zeroclaw", "status": "done", "description": "no head", "result": verdict}
        self.assertEqual(len(rd.reviews_for_head([kid], HEAD)), 1)
        self.assertEqual(rd.reviews_for_head([kid], OLD), [])

    def test_a_row_with_no_delivered_head_counts_every_review(self):
        kids = [_child("done", OLD), {"kind": "review:build:zeroclaw", "status": "done", "description": "x"}]
        self.assertEqual(len(rd.reviews_for_head(kids, "")), 2)

    def test_non_review_children_are_ignored(self):
        self.assertEqual(rd.reviews_for_head([_child("done", HEAD, kind="fix:test")], HEAD), [])

    def test_caps_are_tunable_and_the_row_backstop_is_above_the_old_lifetime_cap(self):
        self.assertGreaterEqual(rd.MAX_REVIEWS_PER_HEAD, 12)
        self.assertGreater(rd.MAX_REVIEWS_PER_ROW, 24)


class AdminCapTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "cap.db"))
        await self.repo.init(agent_bus.SCHEMA)
        result = {"head_sha": HEAD, "commits": [{"sha": HEAD}]}
        await self._insert("job-1", "needs-review", kind="build:zeroclaw", result=result)

    async def _insert(self, jid, status, *, parent=None, kind, result=None, age_s=0.0, key=None, description=None):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, status, started_at, claimed_model, repo,"
                " result, dedup_hash, description) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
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
                    description,
                ),
            )
            await tx.commit()

    async def _children(self, n, head, status="done"):
        for i in range(n):
            await self._insert(
                f"{head[:1]}-{status}-{i}",
                status,
                parent="job-1",
                kind="review:build:zeroclaw",
                age_s=9000 + i,
                key=f"k-{head[:1]}-{status}-{i}",
                description=f"READ-ONLY review. Review branch x at HEAD {head} against base main.",
            )

    async def _submit(self):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_submit_review(
                agent_bus.ReviewRequest(job_id="job-1", reviewer_route=ROUTE, reason="head_match"), actor=ACTOR
            )

    async def test_thirty_done_reviews_of_older_heads_do_not_lock_a_new_head(self):
        await self._children(30, OLD)
        out = await self._submit()
        self.assertTrue(out["ok"])
        self.assertTrue(out["review_job_id"])

    async def test_reviews_of_the_current_head_are_still_capped(self):
        await self._children(5, HEAD)
        with (
            mock.patch.object(rd, "MAX_REVIEWS_PER_HEAD", 5),
            mock.patch.object(admin_router, "MAX_REVIEWS_PER_HEAD", 5),
            self.assertRaises(HTTPException) as ctx,
        ):
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")

    async def test_the_row_backstop_still_stops_a_runaway(self):
        await self._children(8, OLD)
        with mock.patch.object(admin_router, "MAX_REVIEWS_PER_ROW", 8), self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")

    async def test_dispatch_asks_again_when_older_heads_filled_the_old_cap(self):
        await self._children(30, OLD)
        async with self.repo.connection() as tx:
            child_id = await rd.dispatch_needs_review(
                tx, self.repo, "job-1", now=time.time(), emit_event=None, judged_head=HEAD
            )
            await tx.commit()
        self.assertTrue(child_id)


    async def test_dispatch_records_typed_evidence_for_each_cap(self):
        for cap in ("row", "head", "dead"):
            with self.subTest(cap=cap):
                async with self.repo.connection() as tx:
                    await tx.execute("DELETE FROM jobs WHERE parent_job_id = ?", ("job-1",))
                    await tx.execute("UPDATE jobs SET result = ? WHERE id = ?", (json.dumps({"head_sha": HEAD}), "job-1"))
                    await tx.commit()
                await self._children(2, OLD if cap == "row" else HEAD, status="failed" if cap == "dead" else "done")
                with mock.patch.object(rd, "MAX_REVIEWS_PER_ROW", 2 if cap == "row" else 100), \
                     mock.patch.object(rd, "MAX_REVIEWS_PER_HEAD", 2 if cap == "head" else 100), \
                     mock.patch.object(rd, "MAX_DEAD_REVIEW_RETRIES", 2 if cap == "dead" else 100):
                    async with self.repo.connection() as tx:
                        self.assertIsNone(await rd.dispatch_needs_review(tx, self.repo, "job-1", now=time.time(), judged_head=HEAD))
                        async with tx.execute("SELECT result FROM jobs WHERE id = ?", ("job-1",)) as cur:
                            result = json.loads((await cur.fetchone())[0])
                        self.assertEqual(result["review_cap"]["cap"], cap)
                        self.assertEqual(result["review_cap"]["count"], 2)
                        await tx.commit()


if __name__ == "__main__":
    unittest.main()
