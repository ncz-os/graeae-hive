"""A failed fix-round child is an attempt, not a spent round; retries are keyed, cooled down and capped; the burst is limited.

Live 2026-11-15, the first tick after RV-HV-003 went live: 28 fix rounds filed at once, 18 of them failed (14
``no_commits_author`` from the provider's rate limit, 4 ``reviewer_unavailable``). The first version counted every
non-live fix child as a completed round, so the next tick filed round 2 for the same rows on the same exhausted route
and the cap would have been spent on a rate limit.
"""

from __future__ import annotations

import asyncio
import json

from hive.cp import live_reviewer, reviewer
from hive.cp import routes as cp_routes
from hive.cp import runner
from hive.cp.store import cp_connection

HEAD = "a" * 40
NOW = 1_000_000.0

ROSTER = [
    {
        "id": "r-deepseek",
        "model_id": "deepseek-flash",
        "family": "deepseek",
        "location": "api",
        "provider_id": "deepseek",
        "concurrency": 8,
        "flags": {"priority": 0},
    }
]


def _row(**over):
    row = {
        "job_id": "j1",
        "state": "review_changes_requested",
        "delivered_head": HEAD,
        "verdict_head": HEAD,
        "review_verdict": "request_changes",
        "review_model": "deepseek-flash",
        "head_branch": "hv/x",
        "repo": "graeae-hive",
    }
    row.update(over)
    return row


def _fix(i, status, *, round_no=1, ended=None, parent="j1"):
    child = {
        "id": f"f{i}",
        "kind": "build:zeroclaw",
        "status": status,
        "head_branch": "hv/x",
        "base_branch": "hv/x",
        "parent_job_id": parent,
        "description": f"FIX ROUND {round_no}/2 on branch hv/x",
    }
    if ended is not None:
        child["ended_at"] = ended
    return child


# --- what counts ------------------------------------------------------------------------------------------


def test_a_failed_fix_child_does_not_spend_the_round():
    kids = [_fix(1, "failed", ended=NOW - 3600)]
    assert runner.unowned_fix_rounds(_row(), kids, now=NOW) == 0


def test_a_delivered_fix_child_spends_the_round():
    for status in ("done", "needs-review"):
        assert runner.unowned_fix_rounds(_row(), [_fix(1, status)], now=NOW) == 1, status


def test_attempts_are_counted_per_round():
    kids = [_fix(1, "done", round_no=1), _fix(2, "failed", round_no=2, ended=NOW - 3600)]
    assert [c["id"] for c in runner.fix_round_attempts(kids, 1)] == ["f2"]
    assert runner.fix_round_attempts(kids, 0) == []  # the failed child belongs to round 2, not round 1


# --- cooldown and cap -------------------------------------------------------------------------------------


def test_a_retry_waits_for_the_cooldown_after_a_failed_attempt():
    kids = [_fix(1, "failed", ended=NOW - 60)]
    assert runner.unowned_fix_rounds(_row(), kids, now=NOW) is None
    later = NOW + runner.FIX_ROUND_RETRY_COOLDOWN_S
    assert runner.unowned_fix_rounds(_row(), kids, now=later) == 0


def test_after_the_attempt_cap_the_row_is_left_to_the_escalation_question():
    kids = [_fix(i, "failed", ended=NOW - 7200) for i in range(runner.FIX_ROUND_MAX_ATTEMPTS)]
    assert runner.unowned_fix_rounds(_row(), kids, now=NOW) is None


def test_a_live_child_still_owns_the_row_whatever_failed_before():
    kids = [_fix(1, "failed", ended=NOW - 7200), _fix(2, "running")]
    assert runner.unowned_fix_rounds(_row(), kids, now=NOW) is None


def test_the_round_cap_still_holds_for_delivered_rounds():
    kids = [_fix(i, "done", round_no=i) for i in range(1, reviewer.max_rounds() + 1)]
    assert runner.unowned_fix_rounds(_row(), kids, now=NOW) is None


# --- the idempotency key ----------------------------------------------------------------------------------


def _spec(inputs):
    entry = {"job_id": "j1", "inputs": {"delivered_head": HEAD, "next_round": 1, "max_rounds": 2, "branch": "hv/x", **inputs}}
    row = {"job_id": "j1", "repo": "graeae-hive", "head_branch": "hv/x", "target_branch": "main", "kind": "build:zeroclaw"}
    return live_reviewer.fix_round_spec(entry, row)


def test_attempt_zero_keeps_the_original_key_so_escalation_still_deduplicates():
    assert _spec({})["idempotency_key"] == f"cp-fix-round:j1:{HEAD[:12]}:r1"
    assert _spec({"attempt": 0})["idempotency_key"] == f"cp-fix-round:j1:{HEAD[:12]}:r1"


def test_a_retry_after_a_failed_attempt_gets_its_own_key():
    assert _spec({"attempt": 1})["idempotency_key"] == f"cp-fix-round:j1:{HEAD[:12]}:r1:a1"
    assert _spec({"attempt": 2})["idempotency_key"] == f"cp-fix-round:j1:{HEAD[:12]}:r1:a2"


# --- the loop ---------------------------------------------------------------------------------------------


class _Bus:
    jobs_ok = True

    def __init__(self, rows):
        self.rows = rows


def _decide(tmp_path, monkeypatch, job_ids, kids, *, now=NOW, tag="a"):
    original = cp_routes.routes_from_roster
    monkeypatch.setattr(cp_routes, "routes_from_roster", lambda *a, **k: original(ROSTER, price_for=lambda m: None))
    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / f"cp-{tag}.db")}
    facts = {
        "status": "done",
        "repo": "graeae-hive",
        "delivered_head": HEAD,
        "verdict_head": HEAD,
        "review_verdict": "request_changes",
        "review_model": "deepseek-flash",
        "review_child": "c1",
        "review_child_status": "done",
        "claimed_model": "qwen38",
        "head_branch": "hv/x",
    }
    parents = [
        {"id": j, "kind": "build:zeroclaw", "status": "done", "repo": "graeae-hive", "head_branch": "hv/x",
         "claimed_model": "qwen38", "result": {"head_sha": HEAD}}
        for j in job_ids
    ]

    async def run():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            for index, job_id in enumerate(job_ids):
                await conn.execute(
                    "INSERT INTO lifecycle (job_id, state, owner, waiting_for, entered_at, target_branch, inputs_json, "
                    "updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (job_id, "review_changes_requested", "worker", "a fix round", float(index + 1), "main",
                     json.dumps(facts), 1.0),
                )
            rows = await runner.lifecycle_rows(conn)
            return await runner.decide_reviewer(conn, rows, now=now, bus=_Bus([*parents, *kids]))

    return asyncio.run(run())


def test_at_most_the_per_tick_limit_of_new_fix_rounds_are_filed_oldest_first(tmp_path, monkeypatch):
    ids = [f"j{i:02d}" for i in range(12)]
    decisions, reason = _decide(tmp_path, monkeypatch, ids, [])
    assert reason is None
    fixes = [d for d in decisions if d["action"] == reviewer.ACT_FIX_ROUND]
    assert len(fixes) == runner.DEFAULT_FIX_ROUNDS_PER_TICK == 6
    assert [d["job_id"] for d in fixes] == ids[:6], "the oldest rows first"


def test_the_limit_is_tunable_and_zero_files_none(tmp_path, monkeypatch):
    monkeypatch.setenv(runner.FIX_ROUNDS_PER_TICK_ENV, "2")
    decisions, _ = _decide(tmp_path, monkeypatch, ["j1", "j2", "j3", "j4"], [])
    assert len([d for d in decisions if d["action"] == reviewer.ACT_FIX_ROUND]) == 2
    monkeypatch.setenv(runner.FIX_ROUNDS_PER_TICK_ENV, "0")
    decisions, _ = _decide(tmp_path, monkeypatch, ["j1"], [], tag="b")
    assert [d for d in decisions if d["action"] == reviewer.ACT_FIX_ROUND] == []


def test_a_row_with_one_old_failed_attempt_is_retried_as_round_one_with_attempt_one(tmp_path, monkeypatch):
    kids = [_fix(1, "failed", ended=NOW - 7200)]
    decisions, reason = _decide(tmp_path, monkeypatch, ["j1"], kids)
    assert reason is None and len(decisions) == 1, decisions
    decision = decisions[0]
    assert decision["action"] == reviewer.ACT_FIX_ROUND
    assert decision["inputs"]["next_round"] == 1
    assert decision["inputs"]["attempt"] == 1
    row = {"job_id": "j1", "repo": "graeae-hive", "head_branch": "hv/x", "target_branch": "main", "kind": "build:zeroclaw"}
    assert live_reviewer.fix_round_spec(decision, row)["idempotency_key"].endswith(":r1:a1")


def test_a_row_whose_attempt_just_failed_is_not_asked_again_this_tick(tmp_path, monkeypatch):
    kids = [_fix(1, "failed", ended=NOW - 30)]
    decisions, reason = _decide(tmp_path, monkeypatch, ["j1"], kids)
    assert reason is None
    assert decisions == []


# --- retired children: the other loops cancel after the fact (live 2026-11-15) -----------------------------


def _cancelled(i, reason, *, round_no=1, ended=None):
    child = _fix(i, "cancelled", round_no=round_no, ended=ended)
    child["result"] = {"failure_reason": reason}
    return child


def test_a_delivered_round_the_reviewer_closed_as_superseded_still_counts_as_a_round():
    kids = [_cancelled(1, "superseded")]
    assert runner.unowned_fix_rounds(_row(), kids, now=NOW) == 1
    assert runner.fix_round_attempts(kids, 0) == []


def test_two_closed_delivered_rounds_reach_the_cap():
    kids = [_cancelled(i, "superseded", round_no=i) for i in range(1, reviewer.max_rounds() + 1)]
    assert runner.unowned_fix_rounds(_row(), kids, now=NOW) is None


def test_a_failed_round_the_disposition_loop_cancelled_is_still_an_attempt():
    kids = [_cancelled(1, "failed_row_superseded", ended=NOW - 7200)]
    assert runner.unowned_fix_rounds(_row(), kids, now=NOW) == 0
    assert len(runner.fix_round_attempts(kids, 0)) == 1


def test_the_retry_after_a_disposition_cancelled_attempt_gets_a_fresh_key(tmp_path, monkeypatch):
    kids = [_cancelled(1, "failed_row_superseded", ended=NOW - 7200)]
    decisions, reason = _decide(tmp_path, monkeypatch, ["j1"], kids, tag="v2")
    assert reason is None and len(decisions) == 1, decisions
    assert decisions[0]["inputs"]["attempt"] == 1
    row = {"job_id": "j1", "repo": "graeae-hive", "head_branch": "hv/x", "target_branch": "main", "kind": "build:zeroclaw"}
    assert live_reviewer.fix_round_spec(decisions[0], row)["idempotency_key"].endswith(":r1:a1")


def test_two_disposition_cancelled_attempts_leave_the_row_to_the_escalation_question():
    kids = [_cancelled(i, "failed_row_superseded", ended=NOW - 7200) for i in range(runner.FIX_ROUND_MAX_ATTEMPTS)]
    assert runner.unowned_fix_rounds(_row(), kids, now=NOW) is None


def test_a_cancelled_child_with_no_recorded_reason_is_an_attempt():
    kids = [_fix(1, "cancelled", ended=NOW - 7200)]
    assert len(runner.fix_round_attempts(kids, 0)) == 1


# --- the limit covers every path (the first live tick filed 23 rounds from the ordinary path) --------------


def test_the_limit_applies_to_the_ordinary_awaiting_review_path_too(tmp_path, monkeypatch):
    original = cp_routes.routes_from_roster
    monkeypatch.setattr(cp_routes, "routes_from_roster", lambda *a, **k: original(ROSTER, price_for=lambda m: None))
    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp-ord.db")}
    facts = {"status": "done", "repo": "graeae-hive", "delivered_head": HEAD, "verdict_head": HEAD,
             "review_verdict": "request_changes", "review_model": "deepseek-flash", "review_child": "c1",
             "review_child_status": "done", "claimed_model": "qwen38", "head_branch": "hv/x"}
    ids = [f"o{i:02d}" for i in range(10)]
    parents = [{"id": j, "kind": "build:zeroclaw", "status": "done", "repo": "graeae-hive", "head_branch": "hv/x",
                "claimed_model": "qwen38", "result": {"head_sha": HEAD}} for j in ids]

    async def run():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            for index, job_id in enumerate(ids):
                await conn.execute(
                    "INSERT INTO lifecycle (job_id, state, owner, waiting_for, entered_at, target_branch, inputs_json, "
                    "updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (job_id, "awaiting_review", "reviewer", "a review verdict", float(index + 1), "main",
                     json.dumps(facts), 1.0),
                )
            rows = await runner.lifecycle_rows(conn)
            return await runner.decide_reviewer(conn, rows, now=NOW, bus=_Bus(parents))

    decisions, reason = asyncio.run(run())
    assert reason is None
    fixes = [d for d in decisions if d["action"] == reviewer.ACT_FIX_ROUND]
    waits = [d for d in decisions if d["rule"] == runner.RULE_FIX_ROUND_TICK_LIMIT]
    assert len(fixes) == runner.DEFAULT_FIX_ROUNDS_PER_TICK
    assert len(waits) == 10 - runner.DEFAULT_FIX_ROUNDS_PER_TICK
    assert [d["job_id"] for d in fixes] == ids[:6], "oldest first"
    assert all(d["action"] == "wait" and d["inputs"]["deferred_action"] == "fix_round_same_branch" for d in waits)


def test_limit_fix_rounds_keeps_everything_else_untouched():
    entries = [
        {"job_id": "a", "rule": "head_match", "action": "submit_review", "tier": "automatic", "inputs": {}, "outcome": {}},
        {"job_id": "b", "rule": "review_convergence", "action": "fix_round_same_branch", "tier": "automatic", "inputs": {"next_round": 1}, "outcome": {}},
        {"job_id": "c", "rule": "review_convergence", "action": "fix_round_same_branch", "tier": "automatic", "inputs": {"next_round": 1}, "outcome": {}},
    ]
    out = runner._limit_fix_rounds(entries, 1)
    assert [e["action"] for e in out] == ["submit_review", "fix_round_same_branch", "wait"]
    assert out[2]["rule"] == runner.RULE_FIX_ROUND_TICK_LIMIT and out[2]["inputs"]["next_round"] == 1
    assert [e["action"] for e in runner._limit_fix_rounds(entries, 0)] == ["submit_review", "wait", "wait"]
