"""``mark_merge_ready`` has a live handler (2026-11-11).

Live 14:55Z: 29 lifecycle rows sat in ``awaiting_review`` with bus status ``done`` and
``review_child_status`` ``cancelled``; the reviewer loop's latest decision for each was rule
``quorum`` / action ``mark_merge_ready`` / basis ``one_strong_approve`` at the exact head, refused
``action_not_allowed:mark_merge_ready`` (example 01a1b8bb-e42f: delivered_head == verdict_head).
The lifecycle derived the review marker from the ONE child that speaks for the row -- the child
the parent recorded, a later review cancelled ``report_consumed`` -- so the exact-head approve
earned nothing and nothing moved the row.

The handler settles the quorum (no bus write: a ``done`` bus row cannot be written) and the next
backfill derives ``merge_ready`` while the row is judged at that head.  The same rules as the merge
gate decide: ``approve_models_at_head`` over all review children and ``_merge_approvals_meet``
(a CRITICAL row needs two families).
"""

from __future__ import annotations

import asyncio
import json
import uuid
from pathlib import Path
from unittest import mock

import pytest

from hive import review_policy
from hive.cp import live_registry, live_reviewer, reviewer, runner
from hive.cp import routes as cp_routes
from hive.cp.merge_lanes import Lane

NOW = 1_800_000_000.0
HEAD = "b247e5a0" + "1" * 32
MOVED = "c" * 40
JOB = "01a1b8bb-e42f-7000-8000-000000000001"

STRENGTH = {
    "schema_version": 1,
    "aliases": {},
    "models": {
        "deepseek-flash": {"score": 0.864},
        "nemotron-3-ultra-550b-a55b": {"score": 0.80},
        "qwen38": {"score": 0.763},
        # 2026-11-12: the reviewer loop asks a held row only a reviewer whose approve can complete its tier, and an
        # unscored route never can, so the one roster route carries a score at the critical counting floor
        "gemma4-31b": {"score": 0.80},
    },
}

ROSTER = [
    {
        "id": "r-google",
        "model_id": "gemma4-31b",
        "family": "google",
        "location": "local",
        "provider_id": "local",
        "concurrency": 4,
        "flags": {"priority": 0},
    },
]


@pytest.fixture(autouse=True)
def strength(tmp_path, monkeypatch):
    path = Path(tmp_path) / "model-strength.json"
    path.write_text(json.dumps(STRENGTH))
    monkeypatch.setenv(review_policy.STRENGTH_ENV, str(path))
    review_policy._CACHE["key"] = None
    monkeypatch.delenv(live_reviewer.MERGE_READY_ENV, raising=False)
    yield path
    review_policy._CACHE["key"] = None


def _parent(**extra):
    row = {
        "id": JOB,
        "status": "done",
        "kind": "build:zeroclaw",
        "repo": "graeae-hive",
        "head_branch": "hv/x",
        "base_branch": "main",
        "claimed_model": "qwen38",
        "started_at": 1.0,
        "result": {"head_sha": HEAD, "auto_review_job_id": "c-late", "models": {"author": "qwen38"}},
    }
    row.update(extra)
    return row


def _review(cid, *, status, started, verdict=None, failure_reason=None):
    result = {"verdict": verdict} if verdict else {}
    child = {
        "id": cid,
        "kind": "review:build:zeroclaw",
        "status": status,
        "parent_job_id": JOB,
        "started_at": started,
        "result": result,
    }
    if failure_reason:
        child["failure_reason"] = failure_reason
    return child


def _live_children(model="deepseek-flash", extra_models=()):
    """The live shape: an older done review with no verdict, the recorded later child cancelled
    ``report_consumed`` carrying the exact-head approve."""
    children = [
        _review("c-early", status="done", started=2.0),
        _review(
            "c-late",
            status="cancelled",
            started=3.0,
            verdict={"verdict": "approve", "head": HEAD, "model": model},
            failure_reason="report_consumed",
        ),
    ]
    for i, other in enumerate(extra_models):
        children.append(
            _review(
                f"c-extra{i}",
                status="cancelled",
                started=2.5,
                verdict={"verdict": "approve", "head": HEAD, "model": other},
                failure_reason="report_consumed",
            )
        )
    return children


def _patch_ports(monkeypatch, tip=HEAD):
    async def _load_lanes(_c):
        return {"graeae-hive": Lane(name="graeae-hive", target="main", targets=("main",))}

    monkeypatch.setattr(runner, "_load_lanes", _load_lanes)
    monkeypatch.setattr(runner, "_delivered_unmerged_sync", lambda checks, _now: {key: (True, tip) for key in checks})


async def _row_of(conn):
    return next(r for r in await runner.lifecycle_rows(conn) if r["job_id"] == JOB)


async def _decide_reviewer(conn, row):
    with mock.patch.object(
        cp_routes,
        "routes_from_roster",
        lambda *a, **k: [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in ROSTER],
    ):
        decisions, _ = await runner.decide_reviewer(conn, [row], now=NOW, bus=None)
    return next(d for d in decisions if d["job_id"] == JOB)


async def _record_live(conn, decision, response):
    """What the live executor writes for an executed handler (mode live, executed true, the response)."""
    await conn.execute(
        "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) "
        "VALUES (?, ?, 'reviewer', ?, ?, ?, 'live', ?, ?, ?)",
        (
            uuid.uuid4().hex,
            decision["job_id"],
            decision["rule"],
            decision["action"],
            decision["tier"],
            json.dumps(decision["inputs"]),
            json.dumps({"executed": True, "response": response}),
            NOW,
        ),
    )
    await conn.commit()


def test_the_live_shape_settles_into_merge_ready_and_a_moved_head_voids_it(tmp_path, monkeypatch):
    _patch_ports(monkeypatch)

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            jobs = [_parent(), *_live_children()]
            await runner.backfill_lifecycle(conn, jobs, now=NOW)
            await conn.commit()
            before = await _row_of(conn)
            decision = await _decide_reviewer(conn, before)
            response = await live_reviewer.mark_merge_ready(object(), decision, before)
            await _record_live(conn, decision, response)
            await runner.backfill_lifecycle(conn, jobs, now=NOW + 60)
            await conn.commit()
            after = await _row_of(conn)
            # the branch moves on: the settlement names the old head and holds nothing
            _patch_ports(monkeypatch, tip=MOVED)
            runner._UNMERGED_CACHE.clear()
            await runner.backfill_lifecycle(conn, jobs, now=NOW + 120)
            await conn.commit()
            moved = await _row_of(conn)
            return before, decision, response, after, moved

    before, decision, response, after, moved = asyncio.run(work())
    # the stuck shape, pinned
    assert before["state"] == "awaiting_review"
    assert before["review_child_status"] == "cancelled"
    assert before["delivered_head"] == before["verdict_head"] == HEAD
    assert before["approve_models_at_head"] == ["deepseek-flash"]
    assert (decision["rule"], decision["action"]) == ("quorum", "mark_merge_ready")
    assert decision["inputs"]["basis"] == "one_strong_approve"
    assert decision["tier"] == "automatic"
    # the handler settles, the backfill derives merge_ready
    assert response == {
        "merge_ready_settled": True,
        "head": HEAD,
        "approve_models": ["deepseek-flash"],
        "basis": "one_strong_approve",
    }
    assert after["state"] == "merge_ready"
    assert moved["state"] != "merge_ready"


def test_without_the_settlement_the_row_stays_awaiting_review(tmp_path, monkeypatch):
    """Control arm: only an EXECUTED settlement moves the row (a dry-run decision does not)."""
    _patch_ports(monkeypatch)

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            jobs = [_parent(), *_live_children()]
            await runner.backfill_lifecycle(conn, jobs, now=NOW)
            await conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, "
                "created_at) VALUES ('d1', ?, 'reviewer', 'quorum', 'mark_merge_ready', 'automatic', 'dry_run', "
                "'{}', ?, ?)",
                (JOB, json.dumps({"dry_run": True, "live_refused": "action_not_allowed:mark_merge_ready"}), NOW),
            )
            await runner.backfill_lifecycle(conn, jobs, now=NOW + 60)
            await conn.commit()
            return await _row_of(conn)

    assert asyncio.run(work())["state"] == "awaiting_review"


def test_a_critical_row_needs_two_families_on_both_sides(tmp_path, monkeypatch):
    _patch_ports(monkeypatch)

    async def work(extra):
        path = tmp_path / f"cp-{len(extra)}.db"
        async with runner.sqlite_connection(str(path)) as conn:
            await runner.ensure_schema(conn)
            jobs = [_parent(), *_live_children(extra_models=extra)]
            await runner.backfill_lifecycle(conn, jobs, now=NOW)
            await conn.commit()
            row = {**(await _row_of(conn)), "complexity": "critical"}
            return row, await _decide_reviewer(conn, row)

    one_row, one = asyncio.run(work(()))
    assert one["action"] == "submit_review", one
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(
            live_reviewer.mark_merge_ready(
                object(),
                {"job_id": JOB, "inputs": {"delivered_head": HEAD, "verdict_head": HEAD}},
                one_row,
            )
        )
    assert str(exc.value) == "approvals_below_tier"
    two_row, two = asyncio.run(work(("nemotron-3-ultra-550b-a55b",)))
    assert sorted(two_row["approve_models_at_head"]) == ["deepseek-flash", "nemotron-3-ultra-550b-a55b"]
    assert (two["rule"], two["action"]) == ("quorum", "mark_merge_ready"), two
    out = asyncio.run(live_reviewer.mark_merge_ready(object(), two, two_row))
    assert out["merge_ready_settled"] is True


def _entry(**inputs):
    base = {"delivered_head": HEAD, "verdict_head": HEAD, "basis": "one_strong_approve"}
    base.update(inputs)
    return {"job_id": JOB, "rule": "quorum", "action": "mark_merge_ready", "tier": "automatic", "inputs": base}


def _lrow(**facts):
    row = {
        "job_id": JOB,
        "state": "awaiting_review",
        "repo": "graeae-hive",
        "kind": "build:zeroclaw",
        "head_branch": "hv/x",
        "head_sha": HEAD,
        "delivered_head": HEAD,
        "verdict_head": HEAD,
        "review_verdict": "approve",
        "review_model": "deepseek-flash",
        "approve_models_at_head": ["deepseek-flash"],
        "author_model": "qwen38",
    }
    row.update(facts)
    return row


def _refusal(entry, row):
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_reviewer.mark_merge_ready(object(), entry, row))
    return str(exc.value)


def test_the_handler_is_registered_for_the_reviewer_loop():
    assert live_registry.handler_for("reviewer", reviewer.ACT_MERGE_READY) is live_reviewer.mark_merge_ready


def test_the_handler_settles_without_any_bus_call():
    class NoCalls:
        def __getattr__(self, name):
            raise AssertionError(f"mark_merge_ready must not call the bus ({name})")

    out = asyncio.run(live_reviewer.mark_merge_ready(NoCalls(), _entry(), _lrow()))
    assert out["merge_ready_settled"] is True and out["head"] == HEAD


@pytest.mark.parametrize(
    ("entry", "row", "reason"),
    [
        (_entry(), _lrow(repo="riskyeats"), "lane_b_excluded"),
        (_entry(), _lrow(lane_b_excluded=True), "lane_b_excluded"),
        (_entry(), _lrow(kind="review:build:zeroclaw"), "not_a_work_row"),
        (_entry(), _lrow(state="merge_ready"), "already_merge_ready"),
        (_entry(delivered_head="b247e5a0"), _lrow(), "no_delivered_head"),
        (_entry(), _lrow(delivered_head=MOVED, head_sha=MOVED), "head_moved"),
        (_entry(verdict_head=MOVED), _lrow(), "verdict_not_at_head"),
        (_entry(), _lrow(approve_models_at_head=[]), "no_exact_head_approve"),
        # the author's own family never counts (the merge gate's rule)
        (
            _entry(),
            _lrow(approve_models_at_head=["deepseek-flash"], author_model="deepseek-flash"),
            "approvals_below_tier",
        ),
    ],
)
def test_the_handler_refuses_what_the_merge_gate_would_not_take(entry, row, reason):
    assert _refusal(entry, row) == reason


def test_the_kill_switch_silences_the_handler(monkeypatch):
    monkeypatch.setenv(live_reviewer.MERGE_READY_ENV, "0")
    assert _refusal(_entry(), _lrow()) == "merge_ready_disabled"


def test_the_settlement_marker_rules():
    rule = runner.settled_review_marker
    # settled at the judged head: an unfinished later child never overrides it
    assert rule(None, child_marker=None, child_verdict_head=None, settled_head=HEAD, judged_head=HEAD) == (
        "approved_mergeable"
    )
    assert rule("awaiting_review", child_marker=None, child_verdict_head=None, settled_head=HEAD, judged_head=HEAD) == (
        "approved_mergeable"
    )
    # head-keyed: a moved head is not settled
    assert rule(None, child_marker=None, child_verdict_head=None, settled_head=HEAD, judged_head=MOVED) is None
    # a finished request for changes AT the head blocks, at an older head it does not
    blocked = rule(
        "changes_requested",
        child_marker="changes_requested",
        child_verdict_head=HEAD,
        settled_head=HEAD,
        judged_head=HEAD,
    )
    assert blocked == "changes_requested"
    older = rule(
        "changes_requested",
        child_marker="changes_requested",
        child_verdict_head=MOVED,
        settled_head=HEAD,
        judged_head=HEAD,
    )
    assert older == "approved_mergeable"
    # the bus row's own truncated / changes_requested marker stands
    assert (
        rule("truncated", child_marker=None, child_verdict_head=None, settled_head=HEAD, judged_head=HEAD)
        == "truncated"
    )
    # nothing settled: unchanged
    assert rule("awaiting_review", child_marker=None, child_verdict_head=None, settled_head=None, judged_head=HEAD) == (
        "awaiting_review"
    )


def test_a_model_listed_twice_is_one_reviewer_in_the_quorum(tmp_path):
    """Review 2026-11-11 (muse): the exact-head list feeds the quorum once per model."""
    row = {
        **_lrow(review_model="", review_verdict=""),
        "approve_models_at_head": ["deepseek-flash", "deepseek-flash"],
        "entered_at": NOW,
    }
    captured = {}
    real = reviewer.ReviewRow.from_job

    def spy(job):
        captured["job"] = job
        return real(job)

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            with mock.patch.object(reviewer.ReviewRow, "from_job", side_effect=spy):
                return await _decide_reviewer(conn, row)

    decision = asyncio.run(work())
    models = [r["model"] for r in captured["job"]["result"]["review_evidence"]["reviewers"]]
    assert models.count("deepseek-flash") == 1
    assert decision["action"] == "mark_merge_ready"
