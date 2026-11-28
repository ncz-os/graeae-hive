"""Advisory approvals (operator 2026-11-11 00:00Z): below-floor reviews count as advice.

A review whose reviewer model is below the row's tier ``review`` floor
(``hive.review_policy.TIERS``) is recorded as ADVISORY:

* its ``request_changes`` is still a real verdict (the row goes to fix as today);
* its approve never closes the row and never counts toward ``approvals_meet``
  (which already floor-filters) -- the row stays ``needs-review``, marked as
  having an advisory approve, waiting for a reviewer at or above the floor;
* the reviewer loop then submits that strong review, and no weak review is
  asked twice for the same head.

The seats and the first-pass routes therefore take the whole backlog: a route
whose ``flags.first_pass`` names the row's tier may be picked below the floor as
the cheap first pass ("Glimmer first pass on heavy and critical; tydeus only on
light and standard"), and the seat route's 409 ``reviewer_below_tier_floor``
refusal is replaced by this rule (advisory at consumption, never a refusal).
Lane B is never touched.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus
from hive import review_policy, review_queue
from hive.bus.domain import review_dispatch
from hive.core import paid_review
from hive.cp import reviewer
from hive.cp.routes import Route
from hive.persistence.sqlite import SqliteHiveRepository
from tests import engine_acceptance_fixtures as signed_review

HEAD = "a" * 40
NOW = 1_800_000_000.0

#: a small strength snapshot: the seats and the first-pass rungs below the
#: heavy/critical floors, one paid reviewer above every floor
STRENGTH = {
    "schema_version": 1,
    "aliases": {},
    "models": {
        "gemini-3.8-flash": {"score": 0.535},
        "deepseek-v4.1-flash": {"score": 0.71},
        "muse-glimmer-30b": {"score": 0.64},
        "gemma-weak-26b": {"score": 0.43},
        "frontier-x": {"score": 0.92},
    },
}


def _strength(tmp_path, monkeypatch):
    path = Path(tmp_path) / "model-strength.json"
    path.write_text(json.dumps(STRENGTH))
    monkeypatch.setenv("HIVE_MODEL_STRENGTH", str(path))
    return path


# ── the policy rule ────────────────────────────────────────────────────────


def test_an_approve_below_the_tier_floor_is_advisory(tmp_path, monkeypatch):
    _strength(tmp_path, monkeypatch)
    assert review_policy.advisory("gemini-3.8-flash", review_policy.STANDARD) is True  # 0.535 < 0.64
    assert review_policy.advisory("deepseek-v4.1-flash", review_policy.STANDARD) is False  # 0.71 >= 0.64
    assert review_policy.advisory("deepseek-v4.1-flash", review_policy.HEAVY) is True  # 0.71 < 0.80
    assert review_policy.advisory("muse-glimmer-30b", review_policy.CRITICAL) is True  # 0.64 < 0.80
    assert review_policy.advisory("frontier-x", review_policy.CRITICAL) is False  # 0.92 >= 0.80


def test_policy_off_is_never_advisory(tmp_path, monkeypatch):
    _strength(tmp_path, monkeypatch)
    assert review_policy.advisory("gemini-3.8-flash", review_policy.CRITICAL, env={review_policy.POLICY_ENV: "off"}) is False


def test_an_unscored_model_keeps_todays_completion_behaviour(tmp_path, monkeypatch):
    _strength(tmp_path, monkeypatch)
    # an unknown score is NOT "below the floor": rows complete on it as today
    assert review_policy.advisory("no-such-model", review_policy.LIGHT) is False


def test_first_pass_flags_name_the_tiers_they_serve():
    flags = {"first_pass": ["heavy", "critical"]}
    assert review_policy.is_first_pass(flags, "heavy") is True
    assert review_policy.is_first_pass(flags, "CRITICAL") is True
    assert review_policy.is_first_pass(flags, "light") is False
    assert review_policy.is_first_pass({}, "heavy") is False
    assert review_policy.is_first_pass(None, "heavy") is False


# ── the picks: first pass before the paid reviewer, never twice ────────────


def _roster():
    return [
        {"id": "paid-route", "model_id": "frontier-x", "family": "openai", "location": "provider",
         "concurrency": 4, "flags": {}, "roles": ["paid-route"]},
        {"id": "heavy-first-pass", "model_id": "muse-glimmer-30b", "family": "meta", "location": "local",
         "concurrency": 8, "flags": {"first_pass": ["heavy", "critical"]}, "roles": ["heavy-first-pass"]},
        {"id": "light-first-pass", "model_id": "gemma-weak-26b", "family": "google", "location": "local",
         "concurrency": 8, "flags": {"first_pass": ["light", "standard"]}, "roles": ["light-first-pass"]},
    ]


def _reviewable(monkeypatch):
    monkeypatch.setattr(review_queue, "_reviewable", lambda entry, repo=None, author_routes=None: True)


def test_the_first_pass_rung_takes_the_row_below_the_floor_before_the_paid_reviewer(tmp_path, monkeypatch):
    _strength(tmp_path, monkeypatch)
    _reviewable(monkeypatch)
    picked = review_queue.pick_reviewers("qwen38", _roster(), tier="heavy")
    # 0.64 < heavy floor 0.80: kept only as the flagged first pass, and first
    assert [p["id"] for p in picked] == ["heavy-first-pass", "paid-route"]


def test_after_an_advisory_approve_no_weak_route_is_asked_again_for_that_head(tmp_path, monkeypatch):
    _strength(tmp_path, monkeypatch)
    _reviewable(monkeypatch)
    picked = review_queue.pick_reviewers("qwen38", _roster(), tier="heavy", strong_only=True)
    assert [p["id"] for p in picked] == ["paid-route"]


def test_first_pass_flags_do_not_cross_tiers(tmp_path, monkeypatch):
    _strength(tmp_path, monkeypatch)
    _reviewable(monkeypatch)
    picked = [p["id"] for p in review_queue.pick_reviewers("qwen38", _roster(), tier="critical")]
    # the light rung (0.43) is below the critical floor and not flagged for it
    assert "light-first-pass" not in picked
    assert picked[0] == "heavy-first-pass"


def test_the_cp_pick_offers_the_first_pass_rung_before_the_paid_one(tmp_path, monkeypatch):
    _strength(tmp_path, monkeypatch)
    monkeypatch.setenv("HIVE_CP_REVIEW_POLICY", "on")
    monkeypatch.setattr(reviewer.review_queue, "_reviewable", lambda entry, repo=None, author_routes=None: True)
    routes = [
        Route(id="paid-route", model="frontier-x", family="openai", concurrency=4, price_in=2.0, price_out=4.0),
        Route(id="heavy-first-pass", model="muse-glimmer-30b", family="meta", concurrency=8,
              price_in=0.0, price_out=0.0, flags={"first_pass": ["heavy", "critical"]}),
    ]
    out = reviewer.candidate_routes(routes, authors=["qwen38"], now=NOW, tier="heavy")
    assert [r.id for r in out] == ["heavy-first-pass", "paid-route"]


def test_the_cp_pick_stops_offering_weak_first_passes_after_the_advisory_approve(tmp_path, monkeypatch):
    _strength(tmp_path, monkeypatch)
    monkeypatch.setenv("HIVE_CP_REVIEW_POLICY", "on")
    monkeypatch.setattr(reviewer.review_queue, "_reviewable", lambda entry, repo=None, author_routes=None: True)
    routes = [
        Route(id="paid-route", model="frontier-x", family="openai", concurrency=4, price_in=2.0, price_out=4.0),
        Route(id="heavy-first-pass", model="muse-glimmer-30b", family="meta", concurrency=8,
              price_in=0.0, price_out=0.0, flags={"first_pass": ["heavy", "critical"]}),
    ]
    out = reviewer.candidate_routes(routes, authors=["qwen38"], now=NOW, tier="heavy", strong_only=True)
    assert [r.id for r in out] == ["paid-route"]


# ── the quorum: advisory approves never close a row ────────────────────────


def _v(model, family, verdict="approve", head=HEAD):
    return reviewer.Verdict(family=family, verdict=verdict, head_sha=head, reviewer=model)


def test_advisory_approves_alone_never_meet_the_quorum(tmp_path, monkeypatch):
    _strength(tmp_path, monkeypatch)
    monkeypatch.setenv("HIVE_CP_REVIEW_POLICY", "on")
    out = reviewer.quorum(
        [_v("gemini-3.8-flash", "google"), _v("muse-glimmer-30b", "meta")], HEAD, tier="heavy"
    )
    assert out.met is False


def test_a_strong_approve_after_an_advisory_one_meets_the_quorum(tmp_path, monkeypatch):
    _strength(tmp_path, monkeypatch)
    monkeypatch.setenv("HIVE_CP_REVIEW_POLICY", "on")
    out = reviewer.quorum(
        [_v("gemini-3.8-flash", "google"), _v("frontier-x", "openai")], HEAD, tier="heavy"
    )
    assert out.met is True


def test_a_glimmer_request_changes_is_still_a_real_verdict(tmp_path, monkeypatch):
    _strength(tmp_path, monkeypatch)
    monkeypatch.setenv("HIVE_CP_REVIEW_POLICY", "on")
    out = reviewer.quorum(
        [_v("muse-glimmer-30b", "meta", verdict="request_changes"), _v("frontier-x", "openai")],
        HEAD,
        tier="heavy",
    )
    assert out.met is False
    assert out.changes_requested is True


# ── the consume rule: reconcile never completes on an advisory approve ─────


def _parent_result(head=HEAD):
    return {
        "head_sha": head,
        "commits": [head],
        "files_changed": ["hive/thing.py"],  # a standard-tier row
        "worktree_clean": True,
    }


def _child_result(model, verdict="approve", head=HEAD):
    return {
        "reviewer": {"verdict": verdict, "model": model},
        "head_sha": head,
        "base_sha": head,
        "remote_verified": True,
        "remote_sha": head,
    }


class AdvisoryReconcileTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        strength = Path(self.temp.name) / "model-strength.json"
        strength.write_text(json.dumps(STRENGTH))
        env = mock.patch.dict(os.environ, {"HIVE_MODEL_STRENGTH": str(strength)})
        env.start()
        self.addCleanup(env.stop)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "advisory.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _parent(self, job_id: str, *, result: dict | None = None) -> str:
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
                    "qwen38",
                    "graeae-hive",
                    f"hv/{job_id}",
                    "deploy/integrate-20261017",
                    json.dumps(result if result is not None else _parent_result()),
                ),
            )
            await tx.commit()
        return job_id

    async def _child(self, job_id: str, parent: str, *, model: str, verdict: str = "approve") -> str:
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, parent_job_id, claimed_by, "
                "result) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    "urn:submitter",
                    "review:build:zeroclaw",
                    "done",
                    time.time(),
                    parent,
                    "urn:worker",
                    json.dumps(_child_result(model, verdict)),
                ),
            )
            # the dispatch hands the row to its newest review child
            await tx.execute(
                "UPDATE jobs SET result = ? WHERE id = ?",
                (json.dumps({**_parent_result(), "auto_review_job_id": job_id}), parent),
            )
            await tx.commit()
        return job_id

    async def _reconcile(self, child_id: str) -> str | None:
        async with self.repo.connection() as tx:
            out = await review_dispatch.reconcile_review_parent(tx, self.repo, child_id, now=NOW)
            await tx.commit()
        return out

    async def _row(self, job_id: str) -> dict:
        async with self.repo.connection() as tx:
            _total, rows = await self.repo.list_jobs(tx, limit=100)
        return next(row for row in rows if row["id"] == job_id)

    @staticmethod
    def _evidence(row: dict) -> dict:
        result = row["result"]
        return (result if isinstance(result, dict) else json.loads(result))["review_evidence"]

    async def test_an_advisory_approve_leaves_the_row_open_and_is_marked(self):
        await self._parent("p1")
        await self._child("c1", "p1", model="gemini-3.8-flash")  # 0.535 < standard floor 0.64
        assert await self._reconcile("c1") == "p1"
        row = await self._row("p1")
        self.assertEqual(row["status"], "needs-review")
        evidence = self._evidence(row)
        self.assertTrue(evidence["advisory"])
        self.assertIn("floor", evidence["reason"])

    async def test_an_advisory_request_changes_still_routes_to_fix(self):
        await self._parent("p2")
        await self._child("c2", "p2", model="gemini-3.8-flash", verdict="request_changes")
        await self._reconcile("c2")
        row = await self._row("p2")
        self.assertEqual(row["status"], "needs-review")
        evidence = self._evidence(row)
        self.assertEqual(evidence["verdict"]["verdict"], "request_changes")

    async def test_reconcile_records_unsigned_and_ineligible_credit_as_unusable(self):
        credit = paid_review.BY_PIN["openai-credit-o3"]
        for signed, refusal in [(False, "no_envelope"), (True, "credit_review_ineligible")]:
            with self.subTest(signed=signed):
                parent = await self._parent(f"p-{refusal}")
                child = await self._child(f"c-{refusal}", parent, model=credit.model)
                result = _child_result(credit.model)
                if signed:
                    result["review_envelope"] = signed_review.mint_review_envelope(
                        job_id=child, head=HEAD, model=credit.model
                    )
                async with self.repo.connection() as tx:
                    await tx.execute(
                        "UPDATE jobs SET repo=?, claimed_provider=?, claimed_model=?, required_capabilities=?, "
                        "result=? WHERE id=?",
                        (
                            signed_review.REPO,
                            credit.provider,
                            credit.model,
                            json.dumps(["hard:" + credit.capability]),
                            json.dumps(result),
                            child,
                        ),
                    )
                    # A signed verdict from the author's family still lacks independence.
                    await tx.execute("UPDATE jobs SET claimed_model=? WHERE id=?", (credit.model, parent))
                    assert (
                        await review_dispatch.reconcile_review_parent(
                            tx,
                            self.repo,
                            child,
                            now=NOW,
                            judged_head=HEAD,
                            gate_keys=signed_review.KEYS,
                            after_commit=[],
                        )
                        == parent
                    )
                    await tx.commit()
                row = await self._row(parent)
                assert row["status"] == "needs-review"
                assert self._evidence(row) == {
                    "review_job_id": child,
                    "verdict": None,
                    "reason": review_dispatch.NO_USABLE_VERDICT,
                }
                check = (await self._row(child))["result"]["review_envelope_check"]
                assert check["class"] == refusal
                assert check["valid"] is False

    async def test_a_strong_approve_after_an_advisory_approve_closes_it(self):
        await self._parent("p3")
        await self._child("c3", "p3", model="gemini-3.8-flash")
        await self._reconcile("c3")
        self.assertEqual((await self._row("p3"))["status"], "needs-review")
        await self._child("c4", "p3", model="frontier-x")  # 0.92 >= 0.64
        await self._reconcile("c4")
        self.assertEqual((await self._row("p3"))["status"], "done")

    async def test_a_strong_approve_closes_without_any_advisory_review(self):
        await self._parent("p4")
        await self._child("c5", "p4", model="deepseek-v4.1-flash")  # 0.71 >= 0.64
        await self._reconcile("c5")
        row = await self._row("p4")
        self.assertEqual(row["status"], "done")
        self.assertNotIn("advisory", self._evidence(row))


# ── lane B is never touched ────────────────────────────────────────────────


def test_lane_b_is_never_touched_by_the_advisory_rule():
    from hive.cp import bus_client

    assert bus_client.LANE_B_REASON == "lane_b_excluded"
    assert {"riskyeats", "etlantis", "calliope"} <= set(bus_client.DEFAULT_EXCLUDE_REPOS)
    # the advisory helpers are pure policy: they know nothing about repos
    assert review_policy.advisory("gemini-3.8-flash", review_policy.STANDARD, env={review_policy.POLICY_ENV: "off"}) is False
