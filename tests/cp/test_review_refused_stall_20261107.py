"""A review the bus keeps refusing ``review_exists`` is review capacity gone: the reviewer asks once (2026-11-07).

Live 2026-11-07: ``01a1af43-6371`` (zoder hv/fb96-review-20261104) sat 14 h in ``stale_approval``; every
reviewer tick decided ``awaiting_review_stale -> submit_review`` and the bus answered 409 ``review_exists``
(its per-row review cap, ``MAX_REVIEWS_PER_ROW`` / ``MAX_DEAD_REVIEW_RETRIES``). The tick's job listing did not
hold the old review children, so the head budget never counted them, nothing escalated and the decision was
deduplicated into silence: the dashboard showed the retired doctor's "S1 attempted 3 time(s), cap 3: needs a
person" and no loop owned it. Now the recorded refusals are the evidence: refused past
``HIVE_REVIEW_REFUSED_MAX_S`` (default 2 h) with no executed submit since, the reviewer asks the head-budget
question ONCE, which the decision logic decides (retry / abandon / escalate to a named person with a deadline).
"""

from __future__ import annotations

import asyncio
from unittest import mock

from hive.cp import review_timers as rt
from hive.cp import routes as cp_routes
from hive.cp import runner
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
        "state": "stale_approval",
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


def _decide(tmp_path, recorded, *, env=None):
    from hive.cp.store import cp_connection

    store_env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}

    async def go():
        async with cp_connection(store_env) as conn:
            await runner.ensure_schema(conn)
            for at, outcome in recorded:
                await _insert_decision(
                    conn,
                    job_id="P1",
                    loop="reviewer",
                    rule="head_match",
                    action="submit_review",
                    tier="automatic",
                    mode="live" if outcome.get("executed") else "dry_run",
                    inputs={"delivered_head": HEAD},
                    outcome=outcome,
                    timestamp=at,
                )
            await conn.commit()
            with (
                mock.patch.object(
                    cp_routes,
                    "routes_from_roster",
                    lambda *a, **k: [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in ROSTER],
                ),
                mock.patch.object(runner, "_roster_hosts", lambda: {"r-qwen": "tydeus", "r-muse": ""}),
                mock.patch.dict("os.environ", env or {}, clear=False),
            ):
                return await runner.decide_reviewer(conn, [_awaiting()], now=NOW, bus=_Bus([_parent_job()]))

    decisions, _reason = asyncio.run(go())
    return [d for d in decisions if d["job_id"] == "P1"]


REFUSED = {"dry_run": True, "live_refused": "review_exists"}


def test_refused_review_exists_past_two_hours_asks_the_decision_logic_once(tmp_path):
    (decision,) = _decide(tmp_path, [(NOW - 3 * 3600, REFUSED)])
    assert decision["rule"] == rt.RULE_EXHAUSTED and decision["action"] == "ask_human"
    assert decision["inputs"]["review_refused_since"] == NOW - 3 * 3600
    assert "review_exists" in decision["outcome"]["question"]


def test_a_recent_refusal_is_still_the_normal_review(tmp_path):
    (decision,) = _decide(tmp_path, [(NOW - 1800, REFUSED)])
    assert decision["action"] == "submit_review"


def test_an_executed_review_after_the_refusal_resets_the_clock(tmp_path):
    executed = {"dry_run": False, "executed": True, "response": {"ok": True}}
    (decision,) = _decide(tmp_path, [(NOW - 5 * 3600, REFUSED), (NOW - 600, executed)])
    assert decision["action"] != "ask_human"


def test_the_timer_number_zero_turns_it_off(tmp_path):
    (decision,) = _decide(tmp_path, [(NOW - 9 * 3600, REFUSED)], env={rt.REFUSED_MAX_ENV: "0"})
    assert decision["action"] == "submit_review"


def test_refused_since_is_pure_over_decision_rows():
    rows = [
        {"job_id": "A", "outcome": REFUSED, "created_at": 100.0},
        {"job_id": "A", "outcome": REFUSED, "created_at": 200.0},
        {"job_id": "B", "outcome": REFUSED, "created_at": 50.0},
        {"job_id": "B", "outcome": {"executed": True}, "created_at": 60.0},
        {"job_id": "C", "outcome": {"live_refused": "cooldown"}, "created_at": 10.0},
    ]
    assert rt.refused_since(rows) == {"A": 100.0}
    cfg = rt.Config(refused_max_s=7200.0)
    assert rt.refused_stalled(100.0, 100.0 + 7201, cfg) and not rt.refused_stalled(100.0, 100.0 + 60, cfg)
    assert not rt.refused_stalled(None, 1e12, cfg)


def test_a_decision_logic_retry_grant_restarts_the_refusal_clock(tmp_path, monkeypatch):
    async def grants(_conn):
        return {"P1": NOW - 3600}

    monkeypatch.setattr(runner, "_review_retry_grants", grants)
    (decision,) = _decide(tmp_path, [(NOW - 5 * 3600, REFUSED)])
    assert decision["action"] == "submit_review"  # one more window after the grant


import pytest


@pytest.fixture(autouse=True)
def _explicit_review_budgets(monkeypatch):
    """The head budget and refused-stall timers are off by default (operator 2026-11-08); these tests cover the mechanism when enabled."""
    monkeypatch.setenv("HIVE_REVIEW_HEAD_ATTEMPTS", "3")
    monkeypatch.setenv("HIVE_REVIEW_REFUSED_MAX_S", "7200")
