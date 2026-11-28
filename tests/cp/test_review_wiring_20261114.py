"""The 2026-11-14 review rules, proved through their callers (not through the helpers they call).

Each test drives the real entry point -- ``dispatch_needs_review``, ``admin_submit_review``, ``decide_reviewer``,
``backfill_lifecycle`` -- so a rule that is defined but not wired (a cap that is never read, a preference that is never
applied, a block that is never called) fails here.  The numbers are literals on purpose: the per-head cap is 12.
"""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

import pytest
from fastapi import HTTPException

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus
from hive import review_policy
from hive.bus.domain import review_dispatch as rd
from hive.bus.routers import admin as admin_router
from hive.cp import routes as cp_routes
from hive.cp import runner
from hive.cp.merge_lanes import Lane
from hive.persistence.sqlite import SqliteHiveRepository

ACTOR = "urn:agent:opencode:operator:1"
HEAD = "a" * 40
OLD = "b" * 40


# ── the per-head cap, through the bus dispatch and the admin path ─────────────────────────────────────────────


class _CapBase(unittest.IsolatedAsyncioTestCase):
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

    async def _children(self, n, head, status="done", *, tag="", brief=True):
        for i in range(n):
            await self._insert(
                f"{tag}{head[:1]}-{status}-{i}",
                status,
                parent="job-1",
                kind="review:build:zeroclaw",
                age_s=9000 + i,
                key=f"k-{tag}{head[:1]}-{status}-{i}",
                description=(
                    f"READ-ONLY review. Review branch x at HEAD {head} against base main."
                    if brief
                    else "READ-ONLY review. Review branch x at HEAD (resolve and report) against base main."
                ),
            )

    async def _dispatch(self):
        async with self.repo.connection() as tx:
            child_id = await rd.dispatch_needs_review(
                tx, self.repo, "job-1", now=time.time(), emit_event=None, judged_head=HEAD
            )
            await tx.commit()
        return child_id

    async def _submit(self):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_submit_review(
                agent_bus.ReviewRequest(job_id="job-1", reviewer_route="cerberus-reviewer", reason="head_match"),
                actor=ACTOR,
            )


class DispatchCapTests(_CapBase):
    async def test_twelve_reviews_of_the_head_stop_the_dispatch(self):
        await self._children(12, HEAD)
        self.assertIsNone(await self._dispatch())

    async def test_eleven_reviews_of_the_head_still_get_a_twelfth(self):
        await self._children(11, HEAD)
        self.assertTrue(await self._dispatch())

    async def test_cancelled_churn_is_not_a_review_of_the_head(self):
        await self._children(20, HEAD, status="cancelled")
        self.assertTrue(await self._dispatch())

    async def test_reviews_of_an_older_head_do_not_stop_a_new_head(self):
        await self._children(30, OLD)
        self.assertTrue(await self._dispatch())

    async def test_children_that_name_no_head_never_lock_a_new_head(self):
        await self._children(30, HEAD, brief=False)
        self.assertTrue(await self._dispatch())

    async def test_the_row_backstop_is_ninety_six_reviews_of_older_heads(self):
        await self._children(95, OLD)
        self.assertTrue(await self._dispatch())  # 95 < 96: a new head is still reviewable (the old cap was 24)

    async def test_ninety_six_reviews_end_the_row_whatever_the_head(self):
        await self._children(96, OLD)
        self.assertIsNone(await self._dispatch())


class AdminCapTests(_CapBase):
    async def test_twelve_reviews_of_the_head_answer_review_exists(self):
        await self._children(12, HEAD)
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")

    async def test_eleven_reviews_of_the_head_are_still_accepted(self):
        await self._children(11, HEAD)
        self.assertTrue((await self._submit())["ok"])

    async def test_children_that_name_no_head_do_not_lock_the_head(self):
        await self._children(30, HEAD, brief=False)
        self.assertTrue((await self._submit())["ok"])


# ── the answered-family preference and its fallback, through decide_reviewer ─────────────────────────────────

NOW = 1_794_071_247.0
REPO = "graeae-hive"
STRENGTH = {
    "schema_version": 1,
    "aliases": {},
    "models": {"qwen38": {"score": 0.763}, "muse-spark-1.3": {"score": 0.80}},
}


class _Bus:
    jobs_ok = True

    def __init__(self, rows):
        self.rows = rows


def _roster(muse_concurrency=4):
    return [
        {"id": "r-qwen", "model_id": "qwen38", "family": "alibaba", "location": "local", "concurrency": 4},
        {
            "id": "r-muse",
            "model_id": "muse-spark-1.3",
            "family": "meta",
            "location": "hosted",
            "concurrency": muse_concurrency,
        },
    ]


def _awaiting():
    return {
        "job_id": "P1",
        "state": "awaiting_review",
        "entered_at": NOW - 600,
        "repo": REPO,
        "kind": "build:zeroclaw",
        "head_branch": "hv/P1",
        "head_sha": HEAD,
        "claimed_model": "deepseek-flash",
    }


def _parent_job():
    return {
        "id": "P1",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": REPO,
        "head_branch": "hv/P1",
        "result": {"head_sha": HEAD, "review_state": {"state": "awaiting_review", "author": "deepseek-flash"}},
    }


def _answered(model, word="comment"):
    return {
        "id": "01a1b600-0000-7000-8000-000000000001",
        "kind": "review:build:zeroclaw",
        "status": "done",
        "parent_job_id": "P1",
        "claimed_by": "urn:agent:zeroclaw:tydeus:x",
        "claimed_model": model,
        "repo": REPO,
        "description": f"READ-ONLY review. Review branch hv/P1 at HEAD {HEAD} against base main.",
        "result": {
            "reviewer": {"model": model, "models": [model], "verdict": word},
            "head_sha": HEAD,
            "remote_sha": HEAD,
            "remote_verified": True,
        },
    }


def _decide(tmp_path, roster, jobs):
    from hive.cp.store import cp_connection

    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            with (
                mock.patch.object(
                    cp_routes,
                    "routes_from_roster",
                    lambda *a, **k: [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in roster],
                ),
                mock.patch.object(runner, "_roster_hosts", lambda: {"r-qwen": "tydeus", "r-muse": ""}),
            ):
                return await runner.decide_reviewer(conn, [_awaiting()], now=NOW, bus=_Bus(jobs))

    decisions, _reason = asyncio.run(go())
    return [d for d in decisions if d["job_id"] == "P1"]


@pytest.fixture
def _strength(tmp_path, monkeypatch):
    path = tmp_path / "model-strength.json"
    path.write_text(json.dumps(STRENGTH))
    monkeypatch.setenv(review_policy.STRENGTH_ENV, str(path))
    review_policy._CACHE["key"] = None
    yield
    review_policy._CACHE["key"] = None


def test_the_reviewer_asks_a_family_that_has_not_answered_the_head(tmp_path, _strength):
    # without the preference the local qwen38 route is the first pick (the row asked for no floor)
    (baseline,) = _decide(tmp_path, _roster(), [_parent_job()])
    assert baseline["action"] == "submit_review" and baseline["inputs"]["route"] == "r-qwen"
    (decision,) = _decide(tmp_path, _roster(), [_parent_job(), _answered("qwen38")])
    assert decision["action"] == "submit_review"
    assert decision["inputs"]["route"] == "r-muse"
    assert decision["inputs"]["review_timers"]["answered_families"] == ["alibaba"]


def test_the_reviewer_falls_back_to_the_answered_family_when_no_other_route_can_take_the_review(tmp_path, _strength):
    # the other family's only route is saturated (zero concurrency): the preference must not leave the row unreviewed
    (decision,) = _decide(tmp_path, _roster(muse_concurrency=0), [_parent_job(), _answered("qwen38")])
    assert decision["action"] == "submit_review"
    assert decision["inputs"]["route"] == "r-qwen"
    assert decision["inputs"]["review_timers"]["answered_families"] == ["alibaba"]


# ── the strong block, through backfill_lifecycle ─────────────────────────────────────────────────────────────

TIP = "c" * 40
ROW_STRENGTH = {
    "schema_version": 1,
    "aliases": {},
    "models": {"cerberus-reviewer": {"score": 0.64}, "deepseek-flash": {"score": 0.864}},
}


def _review_child(cid, model, word, *, started, head=TIP):
    return {
        "id": cid,
        "kind": "review:build:zeroclaw",
        "status": "done",
        "parent_job_id": "j1",
        "started_at": started,
        "ended_at": started + 1,
        "result": {
            "reviewer": {"model": model, "models": [model], "verdict": word},
            "head_sha": head,
            "remote_sha": head,
            "remote_verified": True,
        },
    }


def _backfill(tmp_path, monkeypatch, children):
    from tests.cp.test_live_verifier_20261105 import NOW as T0
    from tests.cp.test_live_verifier_20261105 import _row

    path = tmp_path / "model-strength.json"
    path.write_text(json.dumps(ROW_STRENGTH))
    monkeypatch.setenv(review_policy.STRENGTH_ENV, str(path))
    review_policy._CACHE["key"] = None

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "bf.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()

            async def _load_lanes(_c):
                return {REPO: Lane(name=REPO, target="main", targets=("main",))}

            monkeypatch.setattr(runner, "_load_lanes", _load_lanes)
            monkeypatch.setattr(
                runner, "_delivered_unmerged_sync", lambda checks, _now: {k: (True, TIP) for k in checks}
            )
            row = _row(
                status="needs-review",
                kind="build:zeroclaw",
                head_sha=TIP,
                result={"head_sha": TIP, "commits": [{"sha": TIP}]},
            )
            await runner.backfill_lifecycle(conn, [row, *children], now=T0)
            await conn.commit()
            rows = await runner.lifecycle_rows(conn)
            return next(r for r in rows if r["job_id"] == "j1")

    try:
        return asyncio.run(work())
    finally:
        review_policy._CACHE["key"] = None


def _weak_speaks_over_strong():
    # the weak approve is the newest done child, so it is the one that speaks for the row
    return [
        _review_child("r-strong", "deepseek-flash", "request_changes", started=10.0),
        _review_child("r-weak", "cerberus-reviewer", "approve", started=20.0),
    ]


def test_without_the_switch_the_weak_approve_speaks_for_the_row(tmp_path, monkeypatch):
    monkeypatch.delenv("HIVE_CP_STRONG_CHANGES_BLOCK", raising=False)
    facts = _backfill(tmp_path, monkeypatch, _weak_speaks_over_strong())
    assert facts["state"] == "merge_ready"
    assert facts["review_verdict"] == "approve" and facts["review_model"] == "cerberus-reviewer"


def test_the_switch_withdraws_the_weak_approve_in_the_state_and_in_the_facts(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_STRONG_CHANGES_BLOCK", "on")
    facts = _backfill(tmp_path, monkeypatch, _weak_speaks_over_strong())
    assert facts["state"] != "merge_ready"
    # the row's facts name the objector, not the weak approve the state just withdrew
    assert facts["review_verdict"] == "request_changes"
    assert facts["review_model"] == "deepseek-flash"
    assert facts["review_child"] == "r-strong"
    assert facts["verdict_head"] == TIP
