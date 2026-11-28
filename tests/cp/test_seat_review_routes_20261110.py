"""STUDIO seat reviewer routes (2026-11-10): agy and Freebuff review children that count on the bus.

Operator 2026-11-10: "keep the backlog review queue full with agy and freebuff". The two seats run on STUDIO
(the Antigravity CLI on Gemini 3.8 Flash, and the single Freebuff TUI seat), driven by a seat daemon that
claims their review children and completes them with the same result contract a fleet worker sends.

Pinned here:

* the roster carries both routes, named by host+role (``studio-agy-reviewer``, ``studio-freebuff-reviewer``)
  with the true model ids and families, and the launch name a child is pinned to is the route name;
* a child pinned to a seat route carries ``hard:review-seat:<seat>``, so no fleet worker can claim it (a pool
  host used to claim an unservable pin and fail it ``reviewer_route_unavailable``) and the seat daemon can;
* the bus never refuses a seat submit over the row's tier floor (2026-11-11): the
  strength floor is ADVISORY at consumption -- a below-floor approve never closes
  the row and never counts toward ``approvals_meet``, so the seats take the whole
  backlog and the strong review they trigger closes it;
* the author-family rule and the route concurrency cap hold for seats as for every hosted route;
* a reroute moves the seat label with the route (dropped off a seat, added onto one);
* no automatic pick (doctor ``pick_reviewers``, the cp reviewer) ever chooses a seat route.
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
from hive import review_policy, review_queue
from hive.bus.domain.eligibility import job_agent_eligible
from hive.bus.routers import admin as admin_router
from hive.bus.schemas import BoundedReviewRequest, ReviewRerouteRequest
from hive.persistence.sqlite import SqliteHiveRepository

ACTOR = "urn:agent:claude-code:studio:seat"
AGY = "studio-agy-reviewer"
FREEBUFF = "studio-freebuff-reviewer"
LIGHT_RESULT = {"files_changed": ["docs/notes.md"], "head_sha": "a" * 40, "commits": ["a" * 40]}
STANDARD_RESULT = {"files_changed": ["hive/thing.py"], "head_sha": "b" * 40, "commits": ["b" * 40]}

#: a small strength snapshot: Gemini 3.8 Flash is measured below the standard floor (0.64), DeepSeek V4.1 Flash above
STRENGTH = {
    "schema_version": 1,
    "aliases": {},
    "models": {
        "gemini-3.8-flash": {"score": 0.535},
        "deepseek-v4.1-flash": {"score": 0.71},
        "muse-glimmer-30b": {"score": 0.64},
    },
}


def _route(route_id: str) -> dict:
    return next(entry for entry in review_queue.load_roster() if entry["id"] == route_id)


class SeatRosterTests(unittest.TestCase):
    def test_both_seat_routes_are_in_the_roster_with_their_true_models(self):
        agy, freebuff = _route(AGY), _route(FREEBUFF)
        self.assertEqual((agy["model_id"], agy["family"], agy["location"]), ("gemini-3.8-flash", "google", "seat"))
        self.assertEqual(
            (freebuff["model_id"], freebuff["family"], freebuff["location"]),
            ("deepseek-v4.1-flash", "deepseek", "seat"),
        )
        self.assertEqual(freebuff["concurrency"], 1)  # one Freebuff instance, one review at a time
        self.assertGreater(agy["concurrency"], 1)

    def test_a_child_is_pinned_to_the_route_name_not_the_model(self):
        # the launch name (roles[0]) is the route name: the daemon finds its children by it, and no fleet
        # zoder config serves it (a model id would read as an API route on any host with that provider)
        for route_id in (AGY, FREEBUFF):
            self.assertEqual(admin_router._roster_route(route_id)["launch"], route_id)

    def test_the_seat_label_comes_from_the_roster(self):
        self.assertEqual(admin_router._seat_label(_route(AGY)), "hard:review-seat:agy")
        self.assertEqual(admin_router._seat_label(_route(FREEBUFF)), "hard:review-seat:freebuff")
        self.assertEqual(admin_router._seat_label(_route("cerberus-reviewer")), "")

    def test_a_seat_without_a_capability_is_refused_not_dispatched_unlabelled(self):
        broken = {"id": "x", "model_id": "gemini-3.8-flash", "location": "seat", "flags": {"seat": {}}}
        with self.assertRaises(HTTPException) as ctx:
            admin_router._seat_route_ok(broken, {})
        self.assertEqual(ctx.exception.detail, "seat_route_misconfigured")

    def test_no_automatic_pick_chooses_a_seat(self):
        roster = review_queue.load_roster()
        for author in ("qwen38", "deepseek-flash", "mimo-v2.6-flash"):
            picked = review_queue.pick_reviewers(author, roster, repo="graeae-hive")
            self.assertFalse([p["id"] for p in picked if p["id"] in (AGY, FREEBUFF)], author)
        self.assertFalse(review_queue._reviewable(_route(AGY), repo="graeae-hive", author_routes=set()))
        # the cp reviewer skips opt_in routes; both seats are opt_in
        self.assertTrue(_route(AGY)["flags"].get("opt_in") and _route(FREEBUFF)["flags"].get("opt_in"))


class SeatClaimTests(unittest.TestCase):
    def _child(self, label: str) -> dict:
        return {
            "id": "c1",
            "kind": "review:build:zeroclaw",
            "required_capabilities": [label],
            "eligible_kinds": [],
            "eligible_hosts": [],
            "max_cost_tier": "C",
            "preferred_models": [AGY],
        }

    def test_a_fleet_worker_cannot_claim_a_seat_child(self):
        worker = {
            "host": "hydra",
            "kind": "zeroclaw",
            "runtime": "zeroclaw",
            "capabilities": {"linux-compile", "heavy-repo", "llm-qwen38"},
            "eligible_aliases": {"zeroclaw"},
            "cost_tier": "A",
        }
        ok, reason = job_agent_eligible(self._child("hard:review-seat:agy"), worker)
        self.assertFalse(ok)
        self.assertIn("review-seat:agy", reason)

    def test_the_seat_daemon_can_and_only_for_its_own_seat(self):
        seat = {
            "host": "studio",
            "kind": "claude-code",
            "runtime": "claude-code",
            "capabilities": {"review-seat:agy"},
            "eligible_aliases": {"claude-code"},
            "cost_tier": "C",
        }
        self.assertTrue(job_agent_eligible(self._child("hard:review-seat:agy"), seat)[0])
        self.assertFalse(job_agent_eligible(self._child("hard:review-seat:freebuff"), seat)[0])


class SeatSubmitTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        strength = Path(self.temp.name) / "model-strength.json"
        strength.write_text(json.dumps(STRENGTH))
        env = mock.patch.dict(os.environ, {"HIVE_MODEL_STRENGTH": str(strength)})
        env.start()
        self.addCleanup(env.stop)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "seat.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _job(self, job_id: str, *, result: dict, claimed_model: str = "qwen38") -> str:
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, repo, head_branch, "
                "base_branch, result) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    "urn:submitter",
                    "build:zeroclaw",
                    "needs-review",
                    time.time(),
                    claimed_model,
                    "graeae-hive",
                    f"hv/{job_id}",
                    "deploy/integrate-20261017",
                    json.dumps(result),
                ),
            )
            await tx.commit()
        return job_id

    async def _submit(self, job_id: str, route: str):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_submit_review(
                agent_bus.ReviewRequest(job_id=job_id, reviewer_route=route, reason="seat"), actor=ACTOR
            )

    async def _reroute(self, child_id: str, route: str):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_reroute_review(
                ReviewRerouteRequest(job_id=child_id, reviewer_route=route, reason="seat"), actor=ACTOR
            )

    async def _row(self, job_id: str) -> dict:
        async with self.repo.connection() as tx:
            _total, rows = await self.repo.list_jobs(tx, limit=1000)
        return next(row for row in rows if row["id"] == job_id)

    @mock.patch.dict(os.environ, HIVE_PAID_REVIEW_ADMISSION="0", HIVE_REQUIRE_UNMETERED_REVIEW="0")
    async def test_ordinary_direct_review_needs_no_allowance_or_new_worker(self):
        await self._job("legacy-paid", result=LIGHT_RESULT)
        req = agent_bus.ReviewRequest(job_id="legacy-paid", reviewer_route="deepseek-flash", automatic=True)
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            response = await admin_router.admin_submit_review(req, actor=ACTOR)
        child = await self._row(response["review_job_id"])
        self.assertEqual(child["preferred_models"], ["deepseek-flash"])
        self.assertFalse(child.get("required_capabilities"))
        worker = {"host": "cerberus", "kind": "zeroclaw", "runtime": "zeroclaw", "eligible_aliases": {"zeroclaw"},
                  "cost_tier": "A", "capabilities": {"linux-compile"}}
        self.assertTrue(job_agent_eligible(child, worker)[0])

    @mock.patch.dict(os.environ, HIVE_PAID_REVIEW_ADMISSION="1")
    async def test_automatic_direct_child_requires_recent_cap_and_cannot_be_claimed_by_an_ordinary_worker(self):
        await self._job("budgeted-parent", result=LIGHT_RESULT)
        request = BoundedReviewRequest(job_id="budgeted-parent", reviewer_route="deepseek-flash",
                                       reason="included routes exhausted")
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            with self.assertRaises(HTTPException) as refused:
                await admin_router.admin_bounded_review(request, actor=ACTOR)
            self.assertEqual(refused.exception.detail, "weekly_spend_reservation_required")
            now = time.time()
            async with self.repo.connection() as tx:
                await tx.execute("INSERT INTO agents(urn,kind,host,session_id,status,capabilities,started_at,last_heartbeat) "
                                 "VALUES(?,?,?,?,?,?,?,?)", ("fixture", "zeroclaw", "cerberus", "session", "online",
                                 json.dumps(["budgeted-review-deepseek"]), now, now))
                await tx.commit()
            out = await admin_router.admin_bounded_review(request, actor=ACTOR)
        child = await self._row(out["review_job_id"])
        self.assertEqual(child["required_capabilities"], ["hard:budgeted-review-deepseek"])
        self.assertEqual(child["preferred_models"], ["deepseek-flash"])
        worker = {"host": "cerberus", "kind": "zeroclaw", "runtime": "zeroclaw", "eligible_aliases": {"zeroclaw"},
                  "cost_tier": "A", "capabilities": {"linux-compile"}}
        self.assertFalse(job_agent_eligible(child, worker)[0])
        worker["capabilities"].add("budgeted-review-deepseek")
        self.assertTrue(job_agent_eligible(child, worker)[0])
        await self._reroute(child["id"], "cerberus-reviewer")
        self.assertFalse((await self._row(child["id"])).get("required_capabilities"))
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            await admin_router.admin_bounded_review(
                BoundedReviewRequest(job_id=child["id"], reviewer_route="deepseek-flash", reroute=True), actor=ACTOR
            )
        self.assertEqual((await self._row(child["id"]))["required_capabilities"], ["hard:budgeted-review-deepseek"])

    @mock.patch.dict(os.environ, {"HIVE_REQUIRE_UNMETERED_REVIEW": "1"})
    async def test_automatic_free_pin_requires_a_safe_worker_and_manual_reroute_releases_that_requirement(self):
        await self._job("included-parent", result=LIGHT_RESULT)
        req = agent_bus.ReviewRequest(job_id="included-parent", reviewer_route="cerberus-reviewer",
                                     automatic=True, reason="automatic review")
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            out = await admin_router.admin_submit_review(req, actor=ACTOR)
        child = await self._row(out["review_job_id"])
        self.assertIn("hard:unmetered-review", child["required_capabilities"])
        fleet = {"host": "cerberus", "kind": "zeroclaw", "runtime": "zeroclaw", "eligible_aliases": {"zeroclaw"},
                 "cost_tier": "A", "capabilities": {"linux-compile"}}
        historical = {**child, "required_capabilities": []}
        self.assertFalse(job_agent_eligible(historical, fleet)[0])
        with mock.patch.dict(os.environ, {"HIVE_REQUIRE_UNMETERED_REVIEW": "0"}):
            self.assertTrue(job_agent_eligible(historical, fleet)[0])
            self.assertTrue(job_agent_eligible(child, fleet)[0])
        fleet["capabilities"].add("unmetered-review")
        self.assertTrue(job_agent_eligible(historical, fleet)[0])
        await self._reroute(child["id"], "deepseek-flash")
        explicit = await self._row(child["id"])
        self.assertFalse(explicit.get("required_capabilities"))
        self.assertTrue(explicit["description"].startswith(review_policy.MANUAL_REVIEW_BRIEF))
        fleet["capabilities"].remove("unmetered-review")
        self.assertTrue(job_agent_eligible(explicit, fleet)[0])

    async def test_default_automatic_submit_and_reroute_allow_legacy_workers(self):
        with mock.patch.dict(os.environ):
            os.environ.pop("HIVE_REQUIRE_UNMETERED_REVIEW", None)
            await self._job("legacy-worker", result=LIGHT_RESULT)
            req = agent_bus.ReviewRequest(
                job_id="legacy-worker", reviewer_route="cerberus-reviewer", automatic=True, reason="review"
            )
            with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
                out = await admin_router.admin_submit_review(req, actor=ACTOR)
                child = await self._row(out["review_job_id"])
                self.assertFalse(child.get("required_capabilities"))
                await self._reroute(child["id"], AGY)
                await admin_router.admin_reroute_review(
                    ReviewRerouteRequest(job_id=child["id"], reviewer_route="cerberus-reviewer",
                                         automatic=True, reason="retry"),
                    actor=ACTOR,
                )
            child = await self._row(child["id"])
            self.assertFalse(child.get("required_capabilities"))
            worker = {"host": "cerberus", "kind": "zeroclaw", "runtime": "zeroclaw",
                      "eligible_aliases": {"zeroclaw"}, "cost_tier": "A", "capabilities": {"linux-compile"}}
            self.assertTrue(job_agent_eligible(child, worker)[0])

    async def test_a_seat_child_carries_the_seat_label_and_the_route_pin(self):
        await self._job("light-1", result=LIGHT_RESULT)
        out = await self._submit("light-1", AGY)
        child = await self._row(out["review_job_id"])
        self.assertEqual(child["preferred_models"], [AGY])
        self.assertEqual(child["required_capabilities"], ["hard:review-seat:agy"])
        self.assertEqual(out["reviewer_model"], "gemini-3.8-flash")

    async def test_a_fleet_route_child_carries_no_seat_label(self):
        await self._job("light-2", result=LIGHT_RESULT)
        out = await self._submit("light-2", "cerberus-reviewer")
        child = await self._row(out["review_job_id"])
        self.assertFalse(child.get("required_capabilities"))

    async def test_a_seat_below_the_rows_tier_floor_submits_and_is_advisory(self):
        # 2026-11-11: the 409 refusal is gone -- the floor is advisory at
        # consumption, so the seat takes the row and its approve is advice
        await self._job("std-1", result=STANDARD_RESULT)
        out = await self._submit("std-1", AGY)  # 0.535 < standard floor 0.64
        self.assertTrue(out["ok"])
        self.assertTrue(review_policy.advisory("gemini-3.8-flash", review_policy.STANDARD))
        await self._job("std-1b", result=STANDARD_RESULT)
        out = await self._submit("std-1b", FREEBUFF)  # 0.71 meets it
        self.assertTrue(out["ok"])

    async def test_the_advisory_rule_is_not_a_switch(self):
        # there is no env that turns the floor back into a refusal: the consume
        # rule (hive.bus.domain.review_dispatch) decides the approve's weight
        await self._job("std-2", result=STANDARD_RESULT)
        with mock.patch.dict(os.environ, {"HIVE_SEAT_REVIEW_FLOORS": "0"}):
            out = await self._submit("std-2", AGY)
        self.assertTrue(out["ok"])
        await self._job("std-2b", result=STANDARD_RESULT)
        with mock.patch.dict(os.environ, {"HIVE_SEAT_REVIEW_FLOORS": "1"}):
            out = await self._submit("std-2b", AGY)
        self.assertTrue(out["ok"])

    async def test_the_author_family_rule_holds_for_a_seat(self):
        await self._job("ds-1", result=LIGHT_RESULT, claimed_model="deepseek-flash")
        with self.assertRaises(HTTPException) as ctx:
            await self._submit("ds-1", FREEBUFF)
        self.assertEqual(ctx.exception.detail, "author_family_route")

    async def test_the_freebuff_seat_takes_one_review_at_a_time(self):
        await self._job("light-3", result=LIGHT_RESULT)
        await self._job("light-4", result=LIGHT_RESULT)
        await self._submit("light-3", FREEBUFF)
        with self.assertRaises(HTTPException) as ctx:
            await self._submit("light-4", FREEBUFF)
        self.assertEqual(ctx.exception.detail, "route_at_capacity")

    async def test_a_reroute_moves_the_seat_label_with_the_route(self):
        await self._job("light-5", result=LIGHT_RESULT)
        out = await self._submit("light-5", AGY)
        child_id = out["review_job_id"]
        await self._reroute(child_id, "cerberus-reviewer")
        child = await self._row(child_id)
        self.assertEqual(child["preferred_models"], ["cerberus-reviewer"])
        self.assertFalse(child.get("required_capabilities"))
        await self._reroute(child_id, FREEBUFF)
        child = await self._row(child_id)
        self.assertEqual(child["preferred_models"], [FREEBUFF])
        self.assertEqual(child["required_capabilities"], ["hard:review-seat:freebuff"])

    async def test_a_reroute_onto_a_seat_is_never_refused_by_a_floor(self):
        await self._job("std-3", result=STANDARD_RESULT)
        out = await self._submit("std-3", "cerberus-reviewer")
        await self._reroute(out["review_job_id"], AGY)  # 0.535 < standard floor: advisory, never a 409
        child = await self._row(out["review_job_id"])
        self.assertEqual(child["preferred_models"], [AGY])


if __name__ == "__main__":
    unittest.main()
