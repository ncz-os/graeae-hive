"""The decision logic inside the tick, and the audit fixes it depends on (2026-11-07).

* the tick decides the stored questions (the backfill) and records no new resting question;
* a reviewer ``retry`` decision releases a spent head budget for ONE more review;
* the reviewer reads the legacy author fallbacks (result.models.author ...), so the row gets a reviewer;
* the verifier reads the head the reviewer reads and binds a verification to the full sha and the target;
* a review whose base is the head branch itself is never asked for.
"""

from __future__ import annotations

import asyncio
from unittest import mock

import pytest

from hive.cp import decision_logic as dl
from hive.cp import live_registry, live_reviewer, live_verifier, runner
from hive.cp import review_timers as rt
from hive.cp import routes as cp_routes
from hive.cp.loops import _insert_decision

NOW = 1_794_090_000.0
HEAD = "c0ffee1" + "0" * 33
REPO = "graeae-hive"


class _Open:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *exc):
        return False


def test_the_tick_decides_stored_questions_and_records_no_resting_question(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_DECISION_LOGIC", "on")
    monkeypatch.setenv("HIVE_DECISION_LLM", "off")
    jobs = [
        {"id": "J-cancelled", "kind": "build:zeroclaw", "status": "cancelled", "repo": REPO, "head_branch": "hv/a"},
        {
            "id": "J-lane-b",
            "kind": "build:zeroclaw",
            "status": "needs-review",
            "repo": "riskyeats",
            "head_branch": "riskyeats/x",
        },
    ]

    async def go():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            for loop, job, rule, outcome in [
                (
                    "verifier",
                    "J-cancelled",
                    "verification_exhausted",
                    {"human": f"Verification for J-cancelled at {HEAD} exhausted 3 builds. Repair or abandon?"},
                ),
                ("disposition", "J-lane-b", "unknown", {"question": "lane b?"}),
            ]:
                await _insert_decision(
                    conn,
                    job_id=job,
                    loop=loop,
                    rule=rule,
                    action="ask_human",
                    tier="automatic",
                    mode="live",
                    inputs={},
                    outcome=outcome,
                    timestamp=NOW - 86400,
                )
            await conn.execute(
                "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) VALUES ('disposition', 'dry_run', 10, 0, ?)",
                (NOW,),
            )
            await conn.commit()
            report = await runner.tick_async(
                connection=_Open(conn), bus_url="", fetcher=lambda: {"jobs": jobs}, now=NOW
            )
            remaining = await dl.open_questions(conn)
            cursor = await conn.execute(
                "SELECT loop, rule, action FROM decisions WHERE job_id = 'J-cancelled' ORDER BY created_at"
            )
            rows = await cursor.fetchall()
            cursor = await conn.execute(
                "SELECT COUNT(*) FROM decisions WHERE job_id = 'J-lane-b' AND rule LIKE 'decision_logic:%'"
            )
            lane_b = (await cursor.fetchall())[0][0]
            return report, remaining, rows, lane_b

    report, remaining, rows, lane_b = asyncio.run(go())
    assert report["loops"]["disposition"]["decision_logic"]["by_rule"]["job_closed"] == 1
    assert report["loops"]["disposition"]["decision_logic"]["by_rule"]["lane_b_excluded"] == 1
    assert lane_b == 0  # lane B is never decided here (an observation in the tick report only)
    assert all(q.job_id == "J-lane-b" for q in remaining)
    assert ("verifier", "decision_logic:job_closed", "decided") in [tuple(r) for r in rows]


def test_decision_logic_failure_records_the_loop_unchanged(tmp_path):
    entries = [{"job_id": "J1", "rule": "r", "action": "ask_human", "tier": "automatic", "inputs": {}, "outcome": {}}]

    async def go():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            with mock.patch.object(dl, "intake", side_effect=RuntimeError("boom")):
                entry: dict = {}
                out = await runner.run_decision_logic(conn, "verifier", entries, [], bus=None, now=NOW, entry=entry)
            return out, entry

    out, entry = asyncio.run(go())
    assert out == entries and "boom" in entry["decision_logic_error"]


# ---------------------------------------------------------------------------
# The reviewer: retry grants, the author fallback.
# ---------------------------------------------------------------------------

ROSTER = [
    {"id": "r-qwen", "model_id": "qwen38", "family": "alibaba", "location": "local", "concurrency": 4},
    {"id": "r-muse", "model_id": "muse-spark-1.3", "family": "meta", "location": "hosted", "concurrency": 4},
]


class _Bus:
    jobs_ok = True

    def __init__(self, rows):
        self.rows = rows


def _awaiting(claimed="deepseek-flash"):
    return {
        "job_id": "P1",
        "state": "awaiting_review",
        "entered_at": NOW - 600,
        "repo": REPO,
        "kind": "build:zeroclaw",
        "head_branch": "hv/P1",
        "head_sha": HEAD,
        "claimed_model": claimed,
    }


def _parent(result_extra=None, claimed="deepseek-flash"):
    result = {"head_sha": HEAD, "review_state": {"state": "awaiting_review"}, **(result_extra or {})}
    return {
        "id": "P1",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": REPO,
        "head_branch": "hv/P1",
        "claimed_model": claimed,
        "result": result,
    }


def _dead(i, started):
    return {
        "id": f"01a1b6{i:02d}-0000-7000-8000-0000000000{i:02d}",
        "kind": "review:build:zeroclaw",
        "status": "cancelled",
        "parent_job_id": "P1",
        "claimed_at": started,
        "claimed_by": "urn:agent:zeroclaw:tydeus:x",
        "claimed_model": "qwen38",
        "preferred_models": ["qwen38"],
        "repo": REPO,
        "description": f"READ-ONLY review. Review branch hv/P1 at HEAD {HEAD} against base main.",
        "result": {"failure_reason": "review_ttl_expired"},
    }


def _review(tmp_path, rows, jobs, seed=()):
    from hive.cp.store import cp_connection

    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            for args in seed:
                await _insert_decision(conn, **args)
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

    decisions, _ = asyncio.run(go())
    return [d for d in decisions if d["job_id"] == "P1"]


def _grant(at):
    return {
        "job_id": "P1",
        "loop": "reviewer",
        "rule": "decision_logic:judge_retry",
        "action": "decided",
        "tier": "automatic",
        "mode": "live",
        "inputs": {},
        "outcome": {"decision": "retry"},
        "timestamp": at,
    }


def test_a_retry_decision_releases_the_spent_head_budget_once(tmp_path):
    jobs = [_parent(), *(_dead(i, NOW - 5000 + i) for i in range(3))]
    (asked,) = _review(tmp_path / "a", [_awaiting()], jobs)
    assert asked["action"] == "ask_human" and asked["rule"] == rt.RULE_EXHAUSTED
    (fresh,) = _review(tmp_path / "b", [_awaiting()], jobs, seed=[_grant(NOW - 100)])
    assert fresh["action"] == "submit_review"
    # a review that started after the grant also died: the budget is spent again
    again = [*jobs, _dead(9, NOW - 50)]
    (asked,) = _review(tmp_path / "c", [_awaiting()], again, seed=[_grant(NOW - 100)])
    assert asked["action"] == "ask_human"


def test_a_pending_head_question_still_holds_the_parent(tmp_path):
    jobs = [_parent(), *(_dead(i, NOW - 5000 + i) for i in range(3))]
    seed = [
        {
            "job_id": "P1",
            "loop": "reviewer",
            "rule": rt.RULE_EXHAUSTED,
            "action": "decision_pending",
            "tier": "automatic",
            "mode": "dry_run",
            "inputs": {"head": HEAD},
            "outcome": {},
            "timestamp": NOW - 60,
        }
    ]
    assert _review(tmp_path, [_awaiting()], jobs, seed=seed) == []


def test_the_reviewer_reads_the_legacy_author_fallback():
    assert (
        runner.review_author({"claimed_model": ""}, _parent({"models": {"author": "qwen38"}}, claimed=None)) == "qwen38"
    )
    assert (
        runner.review_author({"claimed_model": ""}, _parent({"author_model": "deepseek-flash"}, claimed=None))
        == "deepseek-flash"
    )
    assert runner.review_author({"claimed_model": "m3"}, _parent({"author": "x"})) == "m3"


def test_a_row_with_only_a_legacy_author_gets_a_review_route(tmp_path):
    parent = _parent({"models": {"author": "deepseek-flash"}}, claimed=None)
    (decision,) = _review(tmp_path, [_awaiting(claimed=None)], [parent])
    assert decision["action"] == "submit_review"


# ---------------------------------------------------------------------------
# The verifier's head identity; the reviewer's base check.
# ---------------------------------------------------------------------------


def test_verifier_reads_the_delivered_head_like_the_reviewer():
    row = {"delivered_head": "a" * 40, "head_sha": "b" * 40}
    assert live_verifier.delivered_head(row) == "a" * 40


def test_a_verification_is_a_fact_about_the_full_head_and_the_target():
    a = {"repo": REPO, "target_branch": "main", "job_id": "A"}
    b = {"repo": REPO, "target_branch": "deploy/integrate-20261017", "job_id": "B"}
    assert live_verifier.head_key(a, HEAD) != live_verifier.head_key(b, HEAD)
    assert live_verifier.head_key(a, HEAD) != live_verifier.head_key(a, HEAD[:12] + "f" * 28)


def test_a_review_against_its_own_branch_is_refused():
    entry = {
        "job_id": "K1",
        "action": "submit_review",
        "inputs": {"route": "r-muse", "route_family": "meta", "authors": ["qwen38"]},
    }
    row = {
        "job_id": "K1",
        "repo": "amd64-kernel-t2",
        "head_branch": "followup/port74",
        "target_branch": "followup/port74",
    }

    class Client:
        def submit_review(self, *a):
            raise AssertionError("no call")

    with pytest.raises(live_registry.Refused, match="review_base_is_head"):
        asyncio.run(live_reviewer.submit_review(Client(), entry, row))


import pytest


@pytest.fixture(autouse=True)
def _explicit_review_budgets(monkeypatch):
    """The head budget and refused-stall timers are off by default (operator 2026-11-08); these tests cover the mechanism when enabled."""
    monkeypatch.setenv("HIVE_REVIEW_HEAD_ATTEMPTS", "3")
    monkeypatch.setenv("HIVE_REVIEW_REFUSED_MAX_S", "7200")
