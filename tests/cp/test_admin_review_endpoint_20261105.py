"""POST /v1/admin/jobs/review: the bus side of the live reviewer (INBOX 21).

The endpoint is the only way a control-plane loop asks for a review, and it
must run the SAME dispatch the doctor's needs-review path runs
(``hive.bus.domain.review_dispatch.dispatch_needs_review``): one review child,
one idempotency key, the parent marker written atomically. What this endpoint
adds is the reviewer ROUTE: the child is pinned to the model the reviewer loop
picked from the routes ledger, and a route in the author's family (or Anthropic
or MiMo) is refused here as well as in the loop.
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
ROUTE = "cerberus-reviewer"  # roster id
MODEL = "muse-glimmer-30b"  # the model the review job must be pinned to (roster model_id)
AUTHOR_MODEL = "qwen38"  # alibaba: a different family from the route's


class ReviewSubmitTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "review.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _job(
        self,
        job_id: str = "job-1",
        *,
        status: str = "needs-review",
        claimed_model: str = AUTHOR_MODEL,
        repo: str = "graeae-hive",
        kind: str = "fix:test",
        result: dict | None = None,
    ) -> str:
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, repo, result) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    "urn:submitter",
                    kind,
                    status,
                    time.time(),
                    claimed_model,
                    repo,
                    json.dumps(result) if result is not None else None,
                ),
            )
            await tx.commit()
        return job_id

    async def _child(self, job_id: str, *, status: str = "queued", kind: str = "review:fix:test", age_s: float = 0.0):
        child_id = f"child-{job_id}"
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, status, started_at) VALUES (?, ?, ?, ?, ?, ?)",
                (child_id, "urn:doctor", job_id, kind, status, time.time() - age_s),
            )
            await tx.commit()
        return child_id

    async def _submit(self, job_id: str = "job-1", route: str = ROUTE):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_submit_review(
                agent_bus.ReviewRequest(job_id=job_id, reviewer_route=route, reason="head_match"),
                actor=ACTOR,
            )

    async def _parent(self, job_id: str = "job-1") -> dict:
        async with self.repo.connection() as tx:
            _total, rows = await self.repo.list_jobs(tx, limit=1000)
        return next(row for row in rows if row["id"] == job_id)

    async def _children(self, job_id: str) -> list[dict]:
        async with self.repo.connection() as tx:
            _total, rows = await self.repo.list_jobs(tx, parent_job_id=job_id, limit=50)
        return rows

    # ── success ────────────────────────────────────────────────────────────

    async def test_empty_delivery_closure_survives_conflict_response(self):
        head = "a" * 40
        await self._job(result={"commits": [], "files_changed": [], "head_sha": head, "base_sha": head})
        with self.assertRaises(HTTPException) as refusal:
            await self._submit()
        self.assertEqual(refusal.exception.detail, "not_reviewable")
        parent = await self._parent()
        self.assertEqual(parent["status"], "done")
        self.assertEqual(parent["result"]["closure_evidence"]["head_sha"], head)
        self.assertEqual(await self._children("job-1"), [])

    async def test_submit_creates_the_review_child_pinned_to_the_route_model(self):
        await self._job()
        out = await self._submit()
        children = await self._children("job-1")
        self.assertEqual(len(children), 1)
        child = children[0]
        self.assertTrue(child["kind"].startswith("review:"), child["kind"])
        self.assertEqual(child["parent_job_id"], "job-1")
        # pinned to the name the worker's zoder config serves for this route (roles[0], else the model id)
        from hive import review_queue

        entry = next(e for e in review_queue.load_roster() if e["id"] == ROUTE)
        launch = ([str(r).strip() for r in (entry.get("roles") or []) if str(r or "").strip()] or [MODEL])[0]
        self.assertEqual(child["preferred_models"], [launch])
        self.assertEqual(out["review_job_id"], child["id"])
        self.assertEqual(out["reviewer_route"], ROUTE)
        parent = await self._parent()
        parent_result = parent["result"]
        if isinstance(parent_result, str):
            parent_result = json.loads(parent_result)
        self.assertEqual(parent_result["auto_review_job_id"], child["id"])

    # ── refusals ───────────────────────────────────────────────────────────

    async def test_a_second_submit_is_refused_review_exists(self):
        await self._job()
        await self._submit()
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertEqual(ctx.exception.detail, "review_exists")

    async def test_a_live_review_child_from_the_doctor_is_refused(self):
        await self._job()
        await self._child("job-1", status="claimed")
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")

    async def test_a_review_submitted_by_the_doctor_in_the_last_hour_is_refused(self):
        await self._job()
        await self._child("job-1", status="done", age_s=60.0)
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")

    async def test_an_author_family_route_is_refused(self):
        await self._job(claimed_model=MODEL)
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertEqual(ctx.exception.detail, "author_family_route")

    async def test_an_unknown_route_is_refused(self):
        await self._job()
        with self.assertRaises(HTTPException) as ctx:
            await self._submit(route="no-such-route")
        self.assertEqual(ctx.exception.status_code, 400)
        self.assertEqual(ctx.exception.detail, "unknown_reviewer_route")

    async def test_a_concurrent_submit_is_review_exists_not_a_500(self):
        await self._job()

        async def _conflict(*args, **kwargs):
            raise RuntimeError("UNIQUE constraint failed: jobs.dedup_hash")

        with mock.patch.object(admin_router, "dispatch_needs_review", _conflict):
            with self.assertRaises(HTTPException) as ctx:
                await self._submit()
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertEqual(ctx.exception.detail, "review_exists")

    async def test_a_done_branch_is_reviewable(self):
        """2026-11-06: delivered `done` branches (not merged yet) enter review; the lifecycle decides which."""
        await self._job(status="done")
        await self._submit()
        self.assertEqual(len(await self._children("job-1")), 1)

    async def test_a_row_that_is_not_awaiting_review_is_refused(self):
        await self._job(status="failed")
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertEqual(ctx.exception.detail, "not_reviewable")

    async def test_a_lane_b_row_is_never_reviewed(self):
        await self._job(repo="riskyeats")
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertEqual(ctx.exception.detail, "not_reviewable")
        self.assertEqual(await self._children("job-1"), [])


class DoneMarkerWithoutVerdictTests(ReviewSubmitTests):
    """2026-11-12: a ``done`` marker child that produced no verdict is not the row's review.

    Live: 40 rows a tick were refused ``review_exists`` while nothing reviewed them. Their
    ``auto_review_job_id`` named a review child that ended ``done`` with ``failure_reason:
    review_unverified`` and no structured verdict (``fixtures/reviewer_gates_20261112.json``);
    the marker check read "done" as "that IS this row's review" and the dispatch never asked again.
    """

    FIXTURE = Path(__file__).parent / "fixtures" / "reviewer_gates_20261112.json"

    def _live_marker_child(self) -> dict:
        case = json.loads(self.FIXTURE.read_text())["review_exists_rows"]["01a1ca33-9834-7662-80c2-77ceda01c171"]
        marker = case["parent"]["result"]["auto_review_job_id"]
        child = next(c for c in case["children"] if c["id"] == marker)
        self.assertEqual(child["status"], "done")
        self.assertEqual(child["result"]["failure_reason"], "review_unverified")
        self.assertIsNone(child["result"].get("verdict"))
        return child

    async def _marker(self, job_id: str, child_result: dict, *, status: str = "done", age_s: float = 7200.0) -> str:
        child_id = f"marker-{job_id}"
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, status, started_at, result) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    child_id,
                    "urn:doctor",
                    job_id,
                    "review:fix:test",
                    status,
                    time.time() - age_s,
                    json.dumps(child_result),
                ),
            )
            await tx.commit()
        return child_id

    async def test_a_done_marker_child_without_a_verdict_does_not_stand_for_the_review(self):
        live = self._live_marker_child()
        head = "0917f29ce864afe3101f2df8a75f824db928d400"
        await self._job(result={"head_sha": head, "auto_review_job_id": "marker-job-1"})
        await self._marker("job-1", {**live["result"], "head_sha": live["result"]["head_sha"]})
        out = await self._submit()
        children = await self._children("job-1")
        new = [c for c in children if c["id"] != "marker-job-1"]
        self.assertEqual(len(new), 1, "a fresh review child is created past the dead marker")
        self.assertEqual(out["review_job_id"], new[0]["id"])
        parent = await self._parent()
        result = parent["result"] if isinstance(parent["result"], dict) else json.loads(parent["result"])
        self.assertEqual(result["auto_review_job_id"], new[0]["id"])

    async def test_a_done_marker_child_with_a_structured_verdict_still_is_the_review(self):
        head = "0917f29ce864afe3101f2df8a75f824db928d400"
        await self._job(result={"head_sha": head, "auto_review_job_id": "marker-job-1"})
        await self._marker(
            "job-1",
            {
                "head_sha": head,
                "reviewer": {"model": "muse-spark-1.3-contributor", "verdict": "approve"},
                "verdict": None,
            },
        )
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")

    async def test_a_done_marker_child_whose_verdict_names_another_head_does_not_stand(self):
        """Live 01a1aab4: the marker (a doctor-era review child) approved its OWN push head, not the delivered one;
        nothing reconciled it onto the parent, and the marker check still read it as the row's review."""
        head = "295cabbcb5f3310d3f9933a34ae1f12ac52bcb2e"
        await self._job(status="done", result={"head_sha": head, "auto_review_job_id": "marker-job-1"})
        await self._marker(
            "job-1",
            {
                "head_sha": "78eb555e944c0000000000000000000000000000",
                "pushed": True,
                "reviewer": {"model": "nvidia/nemotron-3-ultra-550b-a55b", "verdict": "approve"},
                "verdict": None,
            },
        )
        out = await self._submit()
        new = [c for c in await self._children("job-1") if c["id"] != "marker-job-1"]
        self.assertEqual(len(new), 1)
        self.assertEqual(out["review_job_id"], new[0]["id"])
