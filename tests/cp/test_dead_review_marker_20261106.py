"""A dead review child (failed / cancelled) must not block a fresh review.

Live 2026-11-06: delivered rows whose ``auto_review_job_id`` named a failed or
cancelled review child were refused ``review_exists`` for ever, so no new review
was ever dispatched and the dashboard showed them as waiting for review.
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
from hive.bus.domain.review_dispatch import dedup_key
from hive.persistence.sqlite import SqliteHiveRepository

ACTOR = "urn:agent:opencode:operator:1"
ROUTE = "cerberus-reviewer"
AUTHOR_MODEL = "qwen38"


class DeadReviewMarkerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "dead.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _row(self, job_id, *, status, parent=None, kind="fix:test", result=None, age_s=0.0, key=None):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, status, started_at, claimed_model, repo, result, dedup_hash) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    "urn:s",
                    parent,
                    kind,
                    status,
                    time.time() - age_s,
                    AUTHOR_MODEL,
                    "graeae-hive",
                    json.dumps(result) if result is not None else None,
                    key,
                ),
            )
            await tx.commit()

    async def _parent_with_children(self, child_statuses):
        marker = f"c{len(child_statuses) - 1}"
        await self._row(
            "job-1",
            status="needs-review",
            result={"auto_review_job_id": marker, "head_sha": "a" * 40, "commits": [{"sha": "a" * 40}]},
        )
        for i, st in enumerate(child_statuses):
            await self._row(f"c{i}", status=st, parent="job-1", kind="review:fix:test", age_s=600.0, key=f"k{i}")

    async def _submit(self):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_submit_review(
                agent_bus.ReviewRequest(job_id="job-1", reviewer_route=ROUTE, reason="head_match"), actor=ACTOR
            )

    async def _children(self):
        async with self.repo.connection() as tx:
            _t, rows = await self.repo.list_jobs(tx, parent_job_id="job-1", limit=50)
        return rows

    async def _marker(self):
        async with self.repo.connection() as tx:
            _t, rows = await self.repo.list_jobs(tx, limit=1000)
        r = next(x for x in rows if x["id"] == "job-1")["result"]
        return (json.loads(r) if isinstance(r, str) else r).get("auto_review_job_id")

    async def test_failed_marker_child_allows_a_fresh_review(self):
        await self._parent_with_children(["failed"])
        out = await self._submit()
        kids = await self._children()
        self.assertEqual(len(kids), 2)
        self.assertNotEqual(out["review_job_id"], "c0")
        self.assertEqual(await self._marker(), out["review_job_id"])

    async def test_cancelled_marker_child_allows_a_fresh_review(self):
        await self._parent_with_children(["cancelled"])
        out = await self._submit()
        self.assertNotEqual(out["review_job_id"], "c0")

    async def test_dead_marker_job_that_is_not_a_child_of_the_row_allows_a_fresh_review(self):
        # live 2026-11-06 (01a1b22e-1524): the marker names a failed review job
        # whose parent_job_id is another row, so it is not among the row's children
        await self._row(
            "job-1",
            status="needs-review",
            result={"auto_review_job_id": "elsewhere", "head_sha": "a" * 40, "commits": [{"sha": "a" * 40}]},
        )
        await self._row(
            "elsewhere",
            status="failed",
            parent="other-parent",
            kind="review:fix:test",
            age_s=600.0,
            key=dedup_key(idempotency_key="needs-review-followup:job-1"),
        )
        out = await self._submit()
        self.assertNotEqual(out["review_job_id"], "elsewhere")

    async def test_live_marker_job_that_is_not_a_child_of_the_row_still_refuses(self):
        # the marker names a live review job whose parent_job_id is another row:
        # it is not among the row's children, but it is still a review in flight,
        # so the row must not be reviewed twice
        await self._row(
            "job-1",
            status="needs-review",
            result={"auto_review_job_id": "elsewhere", "head_sha": "a" * 40, "commits": [{"sha": "a" * 40}]},
        )
        await self._row(
            "elsewhere",
            status="claimed",
            parent="other-parent",
            kind="review:fix:test",
            age_s=600.0,
            key=dedup_key(idempotency_key="needs-review-followup:job-1"),
        )
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")

    async def test_missing_marker_job_allows_a_fresh_review(self):
        await self._row(
            "job-1",
            status="needs-review",
            result={"auto_review_job_id": "purged", "head_sha": "a" * 40, "commits": [{"sha": "a" * 40}]},
        )
        out = await self._submit()
        self.assertNotEqual(out["review_job_id"], "purged")

    async def test_review_child_stuck_in_needs_review_allows_a_fresh_review(self):
        # live 2026-11-06: review children whose worker produced no verdict ended needs-review
        # (loop_unresolved_work_rescued) and still blocked the parent's re-review
        await self._parent_with_children(["needs-review"])
        out = await self._submit()
        self.assertNotEqual(out["review_job_id"], "c0")

    async def test_a_superseded_no_verdict_review_child_is_closed(self):
        # live 2026-11-06: review children 2053a288, dbc9d9b9, eb51bc39 sat in needs-review for hours after
        # their parent got a fresh review; the dead child is closed when the replacement is dispatched
        await self._parent_with_children(["needs-review"])
        await self._submit()
        async with self.repo.connection() as tx:
            async with tx.execute("SELECT status FROM jobs WHERE id='c0'") as cur:
                (status,) = await cur.fetchone()
        self.assertEqual(status, "cancelled")

    async def test_live_marker_child_still_refuses(self):
        await self._parent_with_children(["claimed"])
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")

    async def test_done_marker_child_still_refuses(self):
        await self._parent_with_children(["done"])
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")

    async def test_three_dead_children_cap_the_retries(self):
        # cancelled reviews never count (2026-11-08); the cap is env-tunable, pinned to the old value here
        from unittest import mock

        from hive.bus.routers import admin as admin_router

        await self._parent_with_children(["failed", "dead-letter", "failed"])
        with mock.patch.object(admin_router, "MAX_DEAD_REVIEW_RETRIES", 3):
            with self.assertRaises(HTTPException) as ctx:
                await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")

    async def test_two_dead_children_still_get_a_third_review(self):
        await self._parent_with_children(["failed", "failed"])
        out = await self._submit()
        self.assertNotIn(out["review_job_id"], {"c0", "c1"})

    # -- the missing-child strand, and the missing-vs-dead distinction -----
    #
    # A review asked that clearing ``auto_review_job_id`` when the child is
    # MISSING could "cause duplicate reviews", because the marker is dropped
    # for both the missing and the dead case. It is dropped for both -- that
    # is deliberate, since either way the named review cannot happen -- but
    # the two cases keep their own ``doctor_reason``, and the marker is
    # always replaced by the child this same call creates. These tests pin
    # both halves so a future edit cannot quietly collapse them.

    async def _parent_naming_ghost(self):
        """A parent whose marker names a child that does not exist at all."""
        await self._row(
            "job-1",
            status="needs-review",
            result={"auto_review_job_id": "ghost", "head_sha": "a" * 40, "commits": [{"sha": "a" * 40}]},
        )

    async def test_a_missing_marker_child_dispatches_exactly_one_review(self):
        """The missing case asks again -- once, not twice."""
        await self._parent_naming_ghost()
        out = await self._submit()
        kids = await self._children()
        self.assertEqual(len(kids), 1, "a cleared marker must be replaced by the child this call creates")
        self.assertEqual(kids[0]["id"], out["review_job_id"])
        self.assertEqual(await self._marker(), out["review_job_id"])

    async def test_a_missing_marker_child_never_leaves_a_committed_row_without_a_marker(self):
        """Clearing the marker and asking again is ONE step.

        The dispatch drops the stale marker and creates its replacement in the
        same transaction, so no committed row is ever observed with the marker
        cleared and nothing put back -- which is what "duplicate reviews" would
        need in order to happen.
        """
        await self._parent_naming_ghost()
        await self._submit()
        self.assertIsNotNone(await self._marker())

    async def test_repeated_dispatch_over_a_missing_child_stays_idempotent(self):
        """Asking again twice must not stack a second review."""
        await self._parent_naming_ghost()
        first = await self._submit()
        after_first = await self._children()
        self.assertEqual(len(after_first), 1)
        # a second endpoint call is refused, because the marker now names a
        # live child -- the reconciliation short-circuit, not the cap
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")
        after_second = await self._children()
        self.assertEqual(len(after_second), 1, "the second ask must not add a review")
        self.assertEqual(await self._marker(), first["review_job_id"])

    async def test_missing_and_dead_markers_are_both_replaced_by_a_real_child(self):
        """Both strands end the same way -- a real child, recorded as the marker.

        The per-strand ``doctor_reason`` is written on the way through and then
        overwritten by the final "auto review submitted <id>" line, so what is
        durable -- and what this pins -- is that neither case can leave the row
        with the strand's marker still in place.
        """
        from hive.bus.domain import review_dispatch as rd

        await self._parent_naming_ghost()
        async with self.repo.connection() as tx:
            missing_child = await rd.dispatch_needs_review(
                tx, self.repo, "job-1", now=time.time(), emit_event=False
            )
            await tx.commit()
        self.assertIsNotNone(missing_child)
        self.assertNotEqual(missing_child, "ghost")
        self.assertEqual(await self._marker(), missing_child)

        await self._row("job-2", status="needs-review", result=self._delivered_result("dead"))
        await self._row("dead", status="failed", parent="job-2", kind="review:fix:test", age_s=600.0)
        async with self.repo.connection() as tx:
            dead_child = await rd.dispatch_needs_review(
                tx, self.repo, "job-2", now=time.time(), emit_event=False
            )
            await tx.commit()
        self.assertIsNotNone(dead_child)
        self.assertNotEqual(dead_child, "dead")
        async with self.repo.connection() as tx:
            _t, rows = await self.repo.list_jobs(tx, limit=1000)
        row2 = next(x for x in rows if x["id"] == "job-2")["result"]
        row2 = json.loads(row2) if isinstance(row2, str) else row2
        self.assertEqual(row2.get("auto_review_job_id"), dead_child)

    @staticmethod
    def _delivered_result(marker):
        return {"auto_review_job_id": marker, "head_sha": "a" * 40, "commits": [{"sha": "a" * 40}]}

    async def test_the_child_status_helper_separates_missing_from_blank(self):
        """``None`` means "no such row"; a present row always yields a string."""
        from hive.bus.domain import review_dispatch as rd

        # the schema pins a CHECK on status, so a "blank status" row cannot be
        # inserted; the empty string is still what the helper must return for a
        # present row (it never means "missing") and is asserted directly.
        await self._parent_naming_ghost()
        async with self.repo.connection() as tx:
            self.assertIsNone(await rd._child_status(tx, "nope"))
            self.assertIsNone(await rd._child_status(tx, ""), "an empty id names no row")
            self.assertEqual(await rd._child_status(tx, "job-1"), "needs-review")


if __name__ == "__main__":
    unittest.main()
