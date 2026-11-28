"""INBOX 40: a stale approval earns a re-review, at the head that was delivered.

Live 2026-11-05: eight rows carry an approve whose ``review_evidence`` names an
older head (``head_matches: false``, or a reviewed sha that differs from the
delivered one). The reviewer loop could never re-review them: the endpoint
answered 409 ``review_exists`` on the parent's old ``auto_review_job_id``, and
the shared dispatch refused any row whose result already carried
``review_evidence`` at all.

The rule is the doctor's own (``review_evidence_gap``), applied where both
dispatch paths can see it: evidence that does not cover the delivered head is a
RE-REVIEW, keyed ``needs-review-followup:<job>:<head12>`` -- the doctor's key,
so the two paths cannot create two children for one head. Evidence that covers
the head, and a review job that advanced the branch (a person's call), stay
refused.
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
from hive.bus.domain import review_dispatch
from hive.bus.routers import admin as admin_router
from hive.persistence.sqlite import SqliteHiveRepository
from queue_logic import dedup_key

ACTOR = "urn:agent:opencode:operator:1"
ROUTE = "cerberus-reviewer"  # roster id
AUTHOR_MODEL = "qwen38"  # alibaba: a different family from the route's

HEAD = "a" * 40  # what the row delivered
OLDER = "b" * 40  # what the stale approval reviewed


def _evidence(*, reviewed=OLDER, head_matches=False, child_advanced_branch=None):
    evidence = {"review_job_id": "child-job-1", "reviewed_head": reviewed, "verdict": "approve", "head_matches": head_matches}
    if child_advanced_branch is not None:
        evidence["child_advanced_branch"] = child_advanced_branch
    return evidence


class StaleReviewTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "review.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _job(self, job_id: str = "job-1", *, result: dict | None = None) -> str:
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, repo, result) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    "urn:submitter",
                    "fix:test",
                    "needs-review",
                    time.time(),
                    AUTHOR_MODEL,
                    "graeae-hive",
                    json.dumps(result) if result is not None else None,
                ),
            )
            await tx.commit()
        return job_id

    async def _child(self, job_id: str = "job-1", *, status: str = "done", age_s: float = 7200.0):
        """The old review child: done, and well outside the review_exists window."""
        child_id = f"child-{job_id}"
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, status, started_at) VALUES (?, ?, ?, ?, ?, ?)",
                (child_id, "urn:doctor", job_id, "review:fix:test", status, time.time() - age_s),
            )
            await tx.commit()
        return child_id

    async def _submit(self, job_id: str = "job-1"):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_submit_review(
                agent_bus.ReviewRequest(job_id=job_id, reviewer_route=ROUTE, reason="stale head"),
                actor=ACTOR,
            )

    async def _children(self, job_id: str = "job-1") -> list[dict]:
        async with self.repo.connection() as tx:
            _total, rows = await self.repo.list_jobs(tx, parent_job_id=job_id, limit=50)
        return rows

    async def _parent_result(self, job_id: str = "job-1") -> dict:
        async with self.repo.connection() as tx:
            _total, rows = await self.repo.list_jobs(tx, limit=1000)
        row = next(row for row in rows if row["id"] == job_id)
        result = row["result"]
        return json.loads(result) if isinstance(result, str) else dict(result or {})

    # ── the defect ─────────────────────────────────────────────────────────

    async def test_a_stale_approval_earns_a_re_review_keyed_by_the_delivered_head(self):
        await self._job(result={"head_sha": HEAD, "auto_review_job_id": "child-job-1", "review_evidence": _evidence()})
        await self._child()

        out = await self._submit()

        children = await self._children()
        self.assertEqual(len(children), 2, "the old child is kept, one re-review is added")
        new = next(child for child in children if child["id"] != "child-job-1")
        self.assertEqual(out["review_job_id"], new["id"])
        async with self.repo.connection() as tx:
            cursor = await tx.execute("SELECT dedup_hash, description FROM jobs WHERE id=?", (new["id"],))
            dedup_hash, description = await cursor.fetchone()
        self.assertEqual(
            dedup_hash,
            dedup_key(idempotency_key=f"needs-review-followup:job-1:{HEAD[:12]}"),
            "the re-review is keyed by the delivered head, the doctor's own key",
        )
        self.assertIn("This is a re-review", description)
        result = await self._parent_result()
        self.assertEqual(result["auto_review_job_id"], new["id"])
        self.assertEqual(result["re_review_head"], HEAD)
        self.assertIn("older head", result["doctor_reason"])

    async def test_the_stale_evidence_stays_readable_for_the_dashboard(self):
        """The row must still say WHY it needed a re-review after it got one."""
        await self._job(result={"head_sha": HEAD, "auto_review_job_id": "child-job-1", "review_evidence": _evidence()})
        await self._child()

        await self._submit()

        result = await self._parent_result()
        self.assertEqual(result["review_evidence"]["reviewed_head"], OLDER)
        self.assertEqual(result["review_evidence"]["verdict"], "approve")

    async def test_a_second_submit_for_the_same_head_is_refused(self):
        await self._job(result={"head_sha": HEAD, "auto_review_job_id": "child-job-1", "review_evidence": _evidence()})
        await self._child()
        await self._submit()

        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertEqual(ctx.exception.detail, "review_exists")
        self.assertEqual(len(await self._children()), 2, "one re-review per (row, head)")

    async def test_one_re_review_per_head_survives_a_fresh_sweep(self):
        """The child is old now, so only the re_review_head fact can stop a repeat."""
        await self._job(result={"head_sha": HEAD, "auto_review_job_id": "child-job-1", "review_evidence": _evidence()})
        await self._child()
        first = await self._submit()
        async with self.repo.connection() as tx:
            await tx.execute("UPDATE jobs SET started_at=? WHERE id=?", (time.time() - 7200.0, first["review_job_id"]))
            await tx.commit()

        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")
        self.assertEqual(len(await self._children()), 2)

    async def test_the_bus_transition_reuses_a_live_review_child_of_a_stale_row(self):
        """A review already in flight is the answer: the transition must not add a second."""
        await self._job(result={"head_sha": HEAD, "auto_review_job_id": "child-job-1", "review_evidence": _evidence()})
        await self._child(status="running", age_s=600.0)

        async with self.repo.connection() as tx:
            child_id = await review_dispatch.dispatch_needs_review(tx, self.repo, "job-1", now=time.time())
            await tx.commit()

        self.assertEqual(child_id, "child-job-1")
        self.assertEqual(len(await self._children()), 1)

    async def test_a_reused_live_child_does_not_count_as_the_re_review(self):
        """The live child reviews the OLDER head: after it, the real re-review still runs."""
        await self._job(result={"head_sha": HEAD, "auto_review_job_id": "child-job-1", "review_evidence": _evidence()})
        await self._child(status="running", age_s=600.0)
        async with self.repo.connection() as tx:
            child_id = await review_dispatch.dispatch_needs_review(tx, self.repo, "job-1", now=time.time())
            await tx.commit()
        self.assertEqual(child_id, "child-job-1")
        self.assertNotIn("re_review_head", await self._parent_result(), "not the re-review of the delivered head")

        async with self.repo.connection() as tx:
            await tx.execute(
                "UPDATE jobs SET status='done', started_at=? WHERE id=?", (time.time() - 7200.0, "child-job-1")
            )
            await tx.commit()

        out = await self._submit()
        self.assertNotEqual(out["review_job_id"], "child-job-1")
        self.assertEqual((await self._parent_result())["re_review_head"], HEAD)

    async def test_head_matches_true_does_not_cover_a_later_delivered_head(self):
        """head_matches was computed when the review landed; a newer head outranks it."""
        await self._job(
            result={
                "head_sha": HEAD,
                "auto_review_job_id": "child-job-1",
                "review_evidence": _evidence(reviewed=OLDER, head_matches=True),
            }
        )
        await self._child()

        out = await self._submit()

        self.assertNotEqual(out["review_job_id"], "child-job-1")

    async def test_a_purged_re_review_child_earns_a_new_one(self):
        """The per-head fact is only good while the child it named still exists."""
        await self._job(
            result={
                "head_sha": HEAD,
                "auto_review_job_id": "child-gone",
                "re_review_head": HEAD,
                "review_evidence": _evidence(),
            }
        )
        await self._child()  # the old review of the OLDER head

        out = await self._submit()

        self.assertNotIn(out["review_job_id"], ("child-job-1", "child-gone"))
        self.assertEqual((await self._parent_result())["re_review_head"], HEAD)

    # ── what must stay refused ─────────────────────────────────────────────

    async def test_an_approval_at_the_delivered_head_is_not_re_reviewed(self):
        await self._job(
            result={
                "head_sha": HEAD,
                "auto_review_job_id": "child-job-1",
                "review_evidence": _evidence(reviewed=HEAD, head_matches=True),
            }
        )
        await self._child()

        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")
        self.assertEqual(len(await self._children()), 1)

    async def test_a_review_child_that_advanced_the_branch_is_a_persons_call(self):
        """The doctor's own policy: that row is not auto-re-reviewed (INBOX 40(2))."""
        await self._job(
            result={
                "head_sha": HEAD,
                "auto_review_job_id": "child-job-1",
                "review_evidence": _evidence(child_advanced_branch=True),
            }
        )
        await self._child()

        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")

    async def test_a_live_child_still_wins_over_a_stale_approval(self):
        await self._job(result={"head_sha": HEAD, "auto_review_job_id": "child-job-1", "review_evidence": _evidence()})
        await self._child(status="running", age_s=30.0)

        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")
        self.assertEqual(len(await self._children()), 1)
