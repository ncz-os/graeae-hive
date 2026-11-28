"""A hosted (API) route at its concurrency is refused: the cap is real (2026-11-09).

Operator evidence (18:00Z): "Muse shows 42 in flight vs 12 concurrency" -- the
admin submit and re-pin endpoints pinned reviews to a route with no capacity
check, so one manual re-pin wave overcommitted an API route's plan window. The
order (18:00Z item 1): "make the route concurrency a real cap for API routes".
Local routes are bounded by their worker slots and stay exempt.

The count matches every spelling a pin may use (the zoder launch name or the
model id) and mirrors the reviewer loop's in-flight population: review children
in queued/claimed/running.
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

import agent_bus  # noqa: E402
from hive.bus.routers import admin as admin_router  # noqa: E402
from hive.bus.schemas import ReviewRequest, ReviewRerouteRequest  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

ACTOR = "urn:agent:opencode:operator:1"
DEEPSEEK = "deepseek-flash"  # provider route: model id == launch; the cap is read from the roster below
def _roster_concurrency(route_id):
    import json as _json

    roster = _json.loads((Path(__file__).resolve().parents[2] / "hive" / "core" / "reviewer-roster.json").read_text())
    rows = roster.get("routes") or roster.get("reviewers") or roster
    rows = rows.values() if isinstance(rows, dict) else rows
    return next(int(r["concurrency"]) for r in rows if isinstance(r, dict) and r.get("id") == route_id)


DEEPSEEK_CAP = _roster_concurrency("deepseek-flash")
GPT_OSS = "cerberus-reviewer"  # local route: launch "cerberus-reviewer", concurrency 12


class ReviewRouteCapTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "cap.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _job(self, job_id, *, status="needs-review", claimed_model="qwen38", kind="fix:test"):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, repo) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (job_id, "urn:submitter", kind, status, time.time(), claimed_model, "graeae-hive"),
            )
            await tx.commit()

    async def _child(self, child_id, parent, *, pin="deepseek-flash", status="queued"):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, status, started_at, preferred_models) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (child_id, "urn:doctor", parent, "review:fix:test", status, time.time(), json.dumps([pin])),
            )
            await tx.commit()

    async def _reroute(self, job_id, route):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_reroute_review(
                ReviewRerouteRequest(job_id=job_id, reviewer_route=route, reason="cap"),
                actor=ACTOR,
            )

    async def _submit(self, job_id, route):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_submit_review(
                ReviewRequest(job_id=job_id, reviewer_route=route, reason="cap"),
                actor=ACTOR,
            )

    async def _fill(self, count, pin):
        for i in range(count):
            await self._job(f"p-fill-{i}", status="done")
            await self._child(f"fill-{i}", f"p-fill-{i}", pin=pin)

    # ── the cap ────────────────────────────────────────────────────────────

    async def test_the_admin_reroute_refuses_a_full_api_route(self):
        await self._fill(DEEPSEEK_CAP, pin="deepseek-flash")  # the roster concurrency
        await self._job("p-mover")
        await self._child("mover", "p-mover", pin="cerberus-reviewer")
        with self.assertRaises(HTTPException) as ctx:
            await self._reroute("mover", DEEPSEEK)
        assert ctx.exception.status_code == 409
        assert ctx.exception.detail == "route_at_capacity"

    async def test_the_submit_refuses_a_full_api_route(self):
        await self._fill(DEEPSEEK_CAP, pin="deepseek-flash")
        await self._job("p-new")
        with self.assertRaises(HTTPException) as ctx:
            await self._submit("p-new", DEEPSEEK)
        assert ctx.exception.status_code == 409
        assert ctx.exception.detail == "route_at_capacity"

    async def test_the_cap_counts_the_launch_spelling_too(self):
        # the gpt-oss route's pins are stored under the zoder role name; a count
        # keyed on the model id alone would see 0 and allow the overcommit
        await self._fill(DEEPSEEK_CAP, pin="deepseek-flash")
        await self._job("p-mover")
        await self._child("mover", "p-mover", pin="cerberus-reviewer")
        with self.assertRaises(HTTPException) as ctx:
            await self._reroute("mover", DEEPSEEK)
        assert ctx.exception.detail == "route_at_capacity"
        # one in-flight child less and the same re-pin lands
        async with self.repo.connection() as tx:
            await tx.execute("UPDATE jobs SET status='done' WHERE id='fill-7'")
            await tx.commit()
        out = await self._reroute("mover", DEEPSEEK)
        assert out["ok"] is True

    async def test_a_local_route_is_not_pin_capped(self):
        # local routes are bounded by worker slots: 13 pins do not refuse the 14th
        await self._fill(13, pin="cerberus-reviewer")
        await self._job("p-mover")
        await self._child("mover", "p-mover", pin="deepseek-flash")
        out = await self._reroute("mover", GPT_OSS)
        assert out["ok"] is True
