"""The review timers inside the reviewer and disposition ticks, and the close handler (2026-11-07)."""

from __future__ import annotations

import asyncio
from unittest import mock

import pytest

from hive.cp import live_registry, runner
from hive.cp import review_timers as rt
from hive.cp import routes as cp_routes
from hive.cp.loops import _insert_decision

NOW = 1_794_071_247.0
HEAD = "c0ffee1" + "0" * 33
REPO = "graeae-hive"
ROSTER = [
    {"id": "r-qwen", "model_id": "qwen38", "family": "alibaba", "location": "local", "concurrency": 4},
    {"id": "r-muse", "model_id": "muse-spark-1.3", "family": "meta", "location": "hosted", "concurrency": 4},
]


class _Bus:
    jobs_ok = True

    def __init__(self, rows):
        self.rows = rows


def _awaiting(job_id="P1", entered=NOW - 600):
    return {
        "job_id": job_id,
        "state": "awaiting_review",
        "entered_at": entered,
        "repo": REPO,
        "kind": "build:zeroclaw",
        "head_branch": f"hv/{job_id}",
        "head_sha": HEAD,
        "claimed_model": "deepseek-flash",
    }


def _parent_job(job_id="P1"):
    return {
        "id": job_id,
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": REPO,
        "head_branch": f"hv/{job_id}",
        "result": {"head_sha": HEAD, "review_state": {"state": "awaiting_review", "author": "deepseek-flash"}},
    }


def _child(i, *, status="cancelled", parent="P1", age=4000.0, model="qwen38"):
    return {
        "id": f"01a1b6{i:02d}-0000-7000-8000-0000000000{i:02d}",
        "kind": "review:build:zeroclaw",
        "status": status,
        "parent_job_id": parent,
        "claimed_at": NOW - age,
        "claimed_by": "urn:agent:zeroclaw:tydeus:x",
        "claimed_model": model,
        "preferred_models": [model],
        "repo": REPO,
        "description": f"READ-ONLY review. Review branch hv/{parent} at HEAD {HEAD} against base main.",
        "result": {"failure_reason": "review_ttl_expired"} if status == "cancelled" else {},
    }


def _review(tmp_path, rows, jobs, *, asked=(), asked_rule=None):
    from hive.cp.store import cp_connection

    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            for job_id, head in asked:
                await _insert_decision(
                    conn,
                    job_id=job_id,
                    loop="reviewer",
                    rule=asked_rule or rt.RULE_EXHAUSTED,
                    action="ask_human",
                    tier="needs_approval",
                    mode="dry_run",
                    inputs={"head": head},
                    outcome={},
                    timestamp=NOW - 60,
                )
            await conn.commit()
            with (
                mock.patch.object(
                    cp_routes,
                    "routes_from_roster",
                    lambda *a, **k: [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in ROSTER],
                ),
                mock.patch.object(runner, "_roster_hosts", lambda: {"r-qwen": "tydeus", "r-muse": ""}),
            ):
                return await runner.decide_reviewer(conn, rows, now=NOW, bus=_Bus(jobs))

    decisions, _reason = asyncio.run(go())
    return [d for d in decisions if d["job_id"] == "P1"]


def test_three_dead_reviews_of_the_head_ask_a_person_once(tmp_path):
    jobs = [_parent_job(), *(_child(i) for i in range(3))]
    (decision,) = _review(tmp_path, [_awaiting()], jobs)
    assert decision["rule"] == rt.RULE_EXHAUSTED and decision["action"] == "ask_human"
    assert decision["inputs"]["attempts"] == 3 and decision["inputs"]["revisit_at"] == NOW + rt.DEFAULT_HOLD_S
    assert "3 dead review children" in decision["outcome"]["question"]


def test_an_asked_head_is_held_with_no_decision_row(tmp_path):
    jobs = [_parent_job(), *(_child(i) for i in range(3))]
    assert _review(tmp_path, [_awaiting()], jobs, asked=[("P1", HEAD)]) == []


def test_review_cap_exhaustion_asks_once_across_ten_ticks(tmp_path, monkeypatch):
    from hive.bus.domain import review_dispatch

    monkeypatch.setattr(review_dispatch, "MAX_REVIEWS_PER_HEAD", 2)
    children = [
        {
            **_child(i, status="done"),
            "description": f"review at HEAD {HEAD}",
            "result": {"reviewer": {"model": f"m{i}", "verdict": "comment"}, "head_sha": HEAD},
        }
        for i in range(2)
    ]
    jobs = [_parent_job(), *children]
    decision, = _review(tmp_path, [_awaiting()], jobs)
    assert decision["rule"] == runner.RULE_REVIEW_CAP_EXHAUSTED
    assert decision["action"] == "ask_human"
    assert decision["outcome"]["owner"] == "operator"
    assert decision["outcome"]["human"] == "operator"
    assert decision["inputs"]["counted"] == 2
    assert decision["inputs"]["verdicts"] == {"comment": 2}
    assert all(item["verdict"] == "comment" for item in decision["inputs"]["counted_children"])
    for tick in range(9):
        repeated = _review(
            tmp_path / str(tick), [_awaiting()], jobs, asked=[("P1", HEAD)],
            asked_rule=runner.RULE_REVIEW_CAP_EXHAUSTED,
        )
        assert not any(item["action"] == "ask_human" for item in repeated)
        assert not any(item["action"] == "submit_review" for item in repeated)


def test_changed_head_after_cap_can_be_reviewed_again(tmp_path, monkeypatch):
    from hive.bus.domain import review_dispatch

    monkeypatch.setattr(review_dispatch, "MAX_REVIEWS_PER_HEAD", 2)
    children = [
        {
            **_child(i, status="done"),
            "description": f"review at HEAD {HEAD}",
            "result": {"reviewer": {"model": f"m{i}", "verdict": "comment"}, "head_sha": HEAD},
        }
        for i in range(2)
    ]
    new_head = "d" * 40
    row = {**_awaiting(), "head_sha": new_head}
    parent = {**_parent_job(), "result": {"head_sha": new_head, "review_state": {"state": "awaiting_review"}}}
    decisions = _review(tmp_path, [row], [parent, *children], asked=[("P1", HEAD)])
    assert decisions and decisions[0]["action"] == "submit_review"


def test_a_ttl_expired_live_child_does_not_hold_the_parent_and_its_route_is_avoided(tmp_path):
    jobs = [_parent_job(), _child(0, status="claimed", age=rt.DEFAULT_TTL_S + 5)]
    row = {**_awaiting(), "review_child_status": "claimed"}
    with mock.patch.object(runner, "reviewer_row_facts", lambda r: {"review_child_status": "claimed"}):
        (decision,) = _review(tmp_path, [row], jobs)
    assert decision["action"] == "submit_review"
    assert decision["inputs"]["route"] == "r-muse"  # away from the qwen38/tydeus review that timed out
    assert decision["inputs"]["review_timers"]["avoid_models"] == ["qwen38"]


def test_a_live_child_inside_its_ttl_still_holds_the_parent(tmp_path):
    jobs = [_parent_job(), _child(0, status="claimed", age=60)]
    with mock.patch.object(runner, "reviewer_row_facts", lambda r: {"review_child_status": "claimed"}):
        (decision,) = _review(tmp_path, [_awaiting()], jobs)
    assert decision["rule"] == "review_in_flight"


def test_a_parent_waiting_two_hours_is_named_awaiting_review_stale(tmp_path):
    (decision,) = _review(tmp_path, [_awaiting(entered=NOW - rt.DEFAULT_AWAITING_MAX_S - 1)], [_parent_job()])
    assert decision["action"] == "submit_review" and decision["rule"] == rt.RULE_STALE


def test_the_disposition_tick_closes_reports_from_the_bus_snapshot(tmp_path):
    from hive.cp.store import cp_connection

    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}
    jobs = [_child(0, status="claimed", age=rt.DEFAULT_TTL_S + 5)]

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            return await runner.decide_disposition(conn, [], now=NOW, bus=_Bus(jobs))

    decisions, _reason = asyncio.run(go())
    assert [(d["rule"], d["action"]) for d in decisions] == [(rt.RULE_TTL, "close_with_evidence")]


# ── the live handler ──────────────────────────────────────────────────────


class _Client:
    def __init__(self):
        self.calls = []

    def reclassify(self, job_ids, status, reason, *, fields=None):
        self.calls.append((list(job_ids), status, fields))
        return {"ok": list(job_ids)}


def _entry(reason, *, kind="review:build:zeroclaw", repo=REPO):
    return {
        "job_id": "C1",
        "rule": reason,
        "action": "close_with_evidence",
        "inputs": {"kind": kind, "repo": repo},
        "outcome": {"evidence": {"close_reason": reason, "age_s": 4000, "model": "qwen38", "host": "tydeus"}},
    }


@pytest.mark.parametrize("reason", ["review_ttl_expired", "report_dead", "report_consumed"])
def test_a_report_close_cancels_the_row_with_its_evidence(reason):
    client = _Client()
    live_registry.close_with_evidence(client, _entry(reason), {})
    ((ids, status, fields),) = client.calls
    assert ids == ["C1"] and status == "cancelled"
    assert fields["closure_evidence"]["reason"] == reason and fields["closure_evidence"]["host"] == "tydeus"


def test_an_attach_completes_the_review_child():
    client = _Client()
    live_registry.close_with_evidence(client, _entry("report_attach"), {})
    assert client.calls[0][1] == "done"


def test_the_handler_refuses_lane_b_and_non_reports():
    with pytest.raises(live_registry.Refused):
        live_registry.close_with_evidence(_Client(), _entry("report_dead", repo="riskyeats"), {})
    with pytest.raises(live_registry.Refused):
        live_registry.close_with_evidence(_Client(), _entry("report_dead", kind="build:zeroclaw"), {})


def test_a_merge_close_still_needs_its_proof():
    entry = {"job_id": "J", "rule": "superseded", "outcome": {"evidence": {}}}
    with pytest.raises(live_registry.Refused):
        live_registry.close_with_evidence(_Client(), entry, {})


def test_a_malformed_outcome_is_read_as_empty_not_a_crash():
    entry = {**_entry("report_dead"), "outcome": "junk"}
    entry["outcome"] = "junk"
    # no evidence block: the merge-proof path refuses it cleanly
    with pytest.raises(live_registry.Refused):
        live_registry.close_with_evidence(_Client(), entry, {})
    client = _Client()
    live_registry.close_report(client, {**_entry("report_dead"), "outcome": ["x"]}, {"close_reason": "report_dead"})
    assert client.calls[0][1] == "cancelled"


def test_asked_heads_survive_a_malformed_stamp(tmp_path):
    from hive.cp.store import cp_connection

    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, "
                "created_at) VALUES ('d1', 'P1', 'reviewer', ?, 'ask_human', 'needs_approval', 'dry_run', ?, '{}', 'x')",
                (rt.RULE_EXHAUSTED, '{"head": "ABC"}'),
            )
            await conn.commit()
            return await runner._asked_review_heads(conn)

    assert asyncio.run(go()) == {("P1", "abc"): 0.0}


import pytest


@pytest.fixture(autouse=True)
def _explicit_review_budgets(monkeypatch):
    """The head budget and refused-stall timers are off by default (operator 2026-11-08); these tests cover the mechanism when enabled."""
    monkeypatch.setenv("HIVE_REVIEW_HEAD_ATTEMPTS", "3")
    monkeypatch.setenv("HIVE_REVIEW_REFUSED_MAX_S", "7200")
