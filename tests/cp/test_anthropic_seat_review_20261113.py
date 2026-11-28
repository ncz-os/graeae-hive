"""Anthropic as a STUDIO seat reviewer (operator 2026-11-13: "Anthropic can review backlog").

``HIVE_ALLOW_ANTHROPIC_REVIEW=off|seat`` (default off). Pinned here:

* off (and unset, and any other value): an explicit submit to the Claude seat route is refused, like every
  anthropic route before this change;
* seat: allowed ONLY for the explicit seat route ``studio-claude-reviewer`` (``hard:review-seat:claude``, so no
  fleet worker can claim its child); a non-seat route in the anthropic family is still refused;
* the author-family rule still holds: a claude-authored row is never routed to it;
* no automatic pick (reviewer loop, doctor ``pick_reviewers``) ever chooses anthropic, in any mode;
* the roster row is valid: family matches the table, opt_in, seat capability, concurrency 4.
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
from hive import review_queue
from hive.bus.domain.eligibility import job_agent_eligible
from hive.bus.routers import admin as admin_router
from hive.bus.schemas import ReviewRerouteRequest
from hive.persistence.sqlite import SqliteHiveRepository

ACTOR = "urn:agent:claude-code:studio:seat"
CLAUDE = "studio-claude-reviewer"
RESULT = {"files_changed": ["hive/thing.py"], "head_sha": "b" * 40, "commits": ["b" * 40]}


def _route(route_id: str) -> dict:
    return next(entry for entry in review_queue.load_roster() if entry["id"] == route_id)


class RosterTests(unittest.TestCase):
    def test_the_claude_seat_row_is_valid_and_named_honestly(self):
        route = _route(CLAUDE)
        self.assertEqual((route["family"], route["location"], route["host"]), ("anthropic", "seat", "studio"))
        self.assertEqual(route["model_id"], "claude-sonnet-5-5")
        self.assertEqual(review_queue.family_of(route["model_id"]), "anthropic")  # load_roster enforces this too
        self.assertEqual(route["concurrency"], 4)
        self.assertTrue(route["flags"]["opt_in"])
        self.assertEqual(admin_router._seat_label(route), "hard:review-seat:claude")
        self.assertEqual(admin_router._roster_route(CLAUDE)["launch"], CLAUDE)

    def test_no_fleet_worker_can_claim_a_claude_seat_child(self):
        child = {
            "id": "c1",
            "kind": "review:build:zeroclaw",
            "required_capabilities": ["hard:review-seat:claude"],
            "eligible_kinds": [],
            "eligible_hosts": [],
            "max_cost_tier": "C",
            "preferred_models": [CLAUDE],
        }
        worker = {
            "host": "hydra",
            "kind": "zeroclaw",
            "runtime": "zeroclaw",
            "capabilities": {"linux-compile", "llm-qwen38"},
            "eligible_aliases": {"zeroclaw"},
            "cost_tier": "C",
        }
        self.assertFalse(job_agent_eligible(child, worker)[0])
        seat = dict(worker, host="studio", kind="claude-code", runtime="claude-code")
        seat.update(capabilities={"review-seat:claude"}, eligible_aliases={"claude-code"})
        self.assertTrue(job_agent_eligible(child, seat)[0])


class AutomaticPickTests(unittest.TestCase):
    def test_no_automatic_pick_chooses_anthropic_in_any_mode(self):
        for mode in ("off", "seat", "unset"):
            env = {} if mode == "unset" else {"HIVE_ALLOW_ANTHROPIC_REVIEW": mode}
            with mock.patch.dict(os.environ, env):
                if mode == "unset":
                    os.environ.pop("HIVE_ALLOW_ANTHROPIC_REVIEW", None)
                roster = review_queue.load_roster()
                for author in ("qwen38", "deepseek-flash", "muse-spark-1.3-contributor"):
                    picked = review_queue.pick_reviewers(author, roster, repo="graeae-hive")
                    self.assertNotIn(CLAUDE, [p["id"] for p in picked], (mode, author))
                    self.assertFalse([p for p in picked if p.get("family") == "anthropic"], (mode, author))
                self.assertFalse(review_queue._reviewable(_route(CLAUDE), repo="graeae-hive", author_routes=set()))

    def test_the_family_stays_forbidden_for_every_automatic_consumer(self):
        self.assertIn("anthropic", review_queue.FORBIDDEN_FAMILIES)


class SubmitTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "claude.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _job(self, job_id: str, *, claimed_model: str = "qwen38", result: dict | None = None) -> str:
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
                    json.dumps(result if result is not None else RESULT),
                ),
            )
            await tx.commit()
        return job_id

    async def _submit(self, job_id: str, route: str, mode: str | None):
        env = {} if mode is None else {"HIVE_ALLOW_ANTHROPIC_REVIEW": mode}
        with mock.patch.dict(os.environ, env):
            if mode is None:
                os.environ.pop("HIVE_ALLOW_ANTHROPIC_REVIEW", None)
            with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
                return await admin_router.admin_submit_review(
                    agent_bus.ReviewRequest(job_id=job_id, reviewer_route=route, reason="claude seat"), actor=ACTOR
                )

    async def _child(self, child_id: str) -> dict:
        async with self.repo.connection() as tx:
            _total, rows = await self.repo.list_jobs(tx, limit=1000)
        return next(row for row in rows if row["id"] == child_id)

    async def test_off_unset_and_unknown_modes_still_refuse_the_claude_seat(self):
        for i, mode in enumerate((None, "off", "on", "all", "")):
            job = await self._job(f"off-{i}")
            with self.assertRaises(HTTPException, msg=str(mode)) as ctx:
                await self._submit(job, CLAUDE, mode)
            self.assertEqual(ctx.exception.detail, "author_family_route")

    async def test_seat_mode_allows_the_explicit_seat_pin_with_the_seat_label(self):
        job = await self._job("seat-1")
        out = await self._submit(job, CLAUDE, "seat")
        self.assertEqual((out["ok"], out["reviewer_model"]), (True, "claude-sonnet-5-5"))
        child = await self._child(out["review_job_id"])
        self.assertEqual(child["preferred_models"], [CLAUDE])
        self.assertEqual(child["required_capabilities"], ["hard:review-seat:claude"])

    async def test_seat_mode_does_not_open_a_non_seat_anthropic_route(self):
        route = {"id": "api-claude", "model_id": "claude-sonnet-5-5", "family": "anthropic", "location": "provider"}
        with mock.patch.dict(os.environ, {"HIVE_ALLOW_ANTHROPIC_REVIEW": "seat"}):
            self.assertFalse(admin_router._reviewer_family_ok(route, "qwen38"))
            self.assertTrue(admin_router._reviewer_family_ok(_route(CLAUDE), "qwen38"))
        # a seat row that lost its capability label is not a seat for this purpose
        broken = dict(_route(CLAUDE), flags={"seat": {}})
        with mock.patch.dict(os.environ, {"HIVE_ALLOW_ANTHROPIC_REVIEW": "seat"}):
            self.assertFalse(admin_router._reviewer_family_ok(broken, "qwen38"))

    async def test_a_claude_authored_row_is_never_routed_to_the_claude_seat(self):
        for i, author in enumerate(("claude-sonnet-5-5", "claude-opus-5-5", "anthropic/claude-haiku-5-5")):
            job = await self._job(f"own-{i}", claimed_model=author)
            with self.assertRaises(HTTPException) as ctx:
                await self._submit(job, CLAUDE, "seat")
            self.assertEqual(ctx.exception.detail, "author_family_route")

    async def test_an_unknown_author_still_parks_the_row(self):
        job = await self._job("unk-1", claimed_model="")
        # an unnamed author is never 'cross-family' (M12), whatever the mode
        with self.assertRaises(HTTPException):
            await self._submit(job, CLAUDE, "seat")

    async def test_the_claude_seat_takes_four_at_a_time(self):
        for i in range(5):
            await self._job(f"cap-{i}")
        for i in range(4):
            await self._submit(f"cap-{i}", CLAUDE, "seat")
        with self.assertRaises(HTTPException) as ctx:
            await self._submit("cap-4", CLAUDE, "seat")
        self.assertEqual(ctx.exception.detail, "route_at_capacity")


#: every spelling of an anthropic author Opus (lane B) found the family table does not map (2026-11-13, M1)
ANTHROPIC_SPELLINGS = (
    "anthropic",
    "opus",
    "sonnet",
    "haiku",
    "fable",
    "Claude-Opus-5-5",
    "anthropic.claude-sonnet-5-5",
    "anthropic:claude-opus-5-5",
    "us.anthropic.claude-opus-5-5-v1:0",
    "bedrock/us.anthropic.claude-sonnet-5-5-v1:0",
    "openrouter/anthropic/claude-haiku-5-5",
    "vertex/claude-sonnet-5-5",
    "claude-sonnet-5-5",
    "anthropic/claude-haiku-5-5",
)
#: real authors on the backlog: none of them may be mistaken for anthropic
OTHER_AUTHORS = (
    "qwen38",
    "deepseek-flash",
    "mimo-v2.6-flash",
    "cerberus-reviewer",
    "muse-spark-1.3-contributor",
    "MiniMax-M3.1-Flash",
    "tydeus-reviewer",
)


class AuthorHoleTests(unittest.IsolatedAsyncioTestCase):
    """M1/M2/L1/L2 from the lane B review of 41eb7416."""

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "claude.db"))
        await self.repo.init(agent_bus.SCHEMA)
        self.helper = SubmitTests("run")
        self.helper.repo = self.repo

    def test_m1_no_anthropic_spelling_passes_the_seat_author_check(self):
        with mock.patch.dict(os.environ, {"HIVE_ALLOW_ANTHROPIC_REVIEW": "seat"}):
            for author in ANTHROPIC_SPELLINGS:
                self.assertFalse(admin_router._reviewer_family_ok(_route(CLAUDE), author), author)
            for author in OTHER_AUTHORS:
                self.assertTrue(admin_router._reviewer_family_ok(_route(CLAUDE), author), author)

    def test_m1_an_author_the_table_does_not_know_is_refused_for_the_claude_seat_only(self):
        with mock.patch.dict(os.environ, {"HIVE_ALLOW_ANTHROPIC_REVIEW": "seat"}):
            self.assertFalse(admin_router._reviewer_family_ok(_route(CLAUDE), "totally-unknown-model-x"))
            self.assertTrue(admin_router._reviewer_family_ok(_route("cerberus-reviewer"), "totally-unknown-model-x"))

    async def test_m1_a_row_authored_under_an_anthropic_spelling_is_refused_on_submit(self):
        for i, author in enumerate(ANTHROPIC_SPELLINGS):
            await self.helper._job(f"sp-{i}", claimed_model=author)
            with self.assertRaises(HTTPException, msg=author) as ctx:
                await self.helper._submit(f"sp-{i}", CLAUDE, "seat")
            self.assertEqual(ctx.exception.detail, "author_family_route")

    async def test_m2_every_author_field_the_row_records_is_checked(self):
        cases = (
            {"models": {"author": "claude-opus-5-5"}},
            {"models": {"author": ["qwen38", "claude-sonnet-5-5"]}},
            {"models": {"authors": ["qwen38", "anthropic/claude-haiku-5-5"]}},
            {"author_model": "claude-sonnet-5-5"},
            {"author": "us.anthropic.claude-opus-5-5-v1:0"},
            {"author": ["qwen38", "opus"]},
        )
        for i, extra in enumerate(cases):
            await self.helper._job(f"co-{i}", claimed_model="qwen38", result={**RESULT, **extra})
            with self.assertRaises(HTTPException, msg=str(extra)) as ctx:
                await self.helper._submit(f"co-{i}", CLAUDE, "seat")
            self.assertEqual(ctx.exception.detail, "author_family_route")
        # a clean co-author list does not block it
        await self.helper._job("co-ok", claimed_model="qwen38", result={**RESULT, "models": {"author": ["qwen38"]}})
        out = await self.helper._submit("co-ok", CLAUDE, "seat")
        self.assertTrue(out["ok"])

    async def test_m2_the_other_routes_keep_their_first_author_rule(self):
        # not widened for the fleet routes: a co-author field never newly refuses a non-anthropic route
        await self.helper._job(
            "co-fleet", claimed_model="qwen38", result={**RESULT, "models": {"author": "claude-opus-5-5"}}
        )
        out = await self.helper._submit("co-fleet", "cerberus-reviewer", "seat")
        self.assertTrue(out["ok"])

    async def _reroute(self, child_id: str, route: str, mode: str):
        with mock.patch.dict(os.environ, {"HIVE_ALLOW_ANTHROPIC_REVIEW": mode}):
            with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
                return await admin_router.admin_reroute_review(
                    ReviewRerouteRequest(job_id=child_id, reviewer_route=route, reason="claude seat"), actor=ACTOR
                )

    async def test_l1_a_fleet_child_is_never_moved_onto_the_claude_seat(self):
        await self.helper._job("rr-1")
        out = await self.helper._submit("rr-1", "cerberus-reviewer", "seat")
        with self.assertRaises(HTTPException) as ctx:
            await self._reroute(out["review_job_id"], CLAUDE, "seat")
        self.assertEqual(ctx.exception.detail, "author_family_route")
        child = await self.helper._child(out["review_job_id"])
        self.assertEqual(child["preferred_models"], ["cerberus-reviewer"])

    async def test_l1_a_child_already_on_a_seat_may_be_moved_onto_the_claude_seat(self):
        await self.helper._job("rr-2")
        out = await self.helper._submit("rr-2", "studio-agy-reviewer", "seat")
        await self._reroute(out["review_job_id"], CLAUDE, "seat")
        child = await self.helper._child(out["review_job_id"])
        self.assertEqual(child["preferred_models"], [CLAUDE])
        self.assertEqual(child["required_capabilities"], ["hard:review-seat:claude"])

    async def test_l1_the_reroute_checks_every_author_and_the_mode(self):
        await self.helper._job("rr-3", result={**RESULT, "models": {"author": "claude-opus-5-5"}})
        out = await self.helper._submit("rr-3", "studio-agy-reviewer", "seat")
        with self.assertRaises(HTTPException) as ctx:
            await self._reroute(out["review_job_id"], CLAUDE, "seat")
        self.assertEqual(ctx.exception.detail, "author_family_route")
        await self.helper._job("rr-4")
        out = await self.helper._submit("rr-4", "studio-agy-reviewer", "seat")
        with self.assertRaises(HTTPException):
            await self._reroute(out["review_job_id"], CLAUDE, "off")

    async def test_l2_the_mode_is_case_and_whitespace_insensitive_and_nothing_else_opens_it(self):
        for i, mode in enumerate(("seat", "SEAT", " seat ", "Seat\n")):
            await self.helper._job(f"m-ok-{i}")
            out = await self.helper._submit(f"m-ok-{i}", CLAUDE, mode)
            self.assertTrue(out["ok"], repr(mode))
            async with self.repo.connection() as tx:  # free the 4-slot cap for the next case
                await tx.execute("UPDATE jobs SET status='cancelled' WHERE id=?", (out["review_job_id"],))
                await tx.commit()
        for i, mode in enumerate((None, "off", "on", "1", "true", "", "seat,other", "seat other", "seats", "all")):
            await self.helper._job(f"m-no-{i}")
            with self.assertRaises(HTTPException, msg=repr(mode)) as ctx:
                await self.helper._submit(f"m-no-{i}", CLAUDE, mode)
            self.assertEqual(ctx.exception.detail, "author_family_route")


if __name__ == "__main__":
    unittest.main()
