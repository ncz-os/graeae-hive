"""A ``review_changes_requested`` row nobody is fixing goes back to the reviewer loop (RV-HV-003, 2026-11-15).

Live 2026-11-15: the verifier held 43 rows at ``verify_awaiting_approval``; 18 of the 23 the reviewer loop had not
decided for 2-46 h were in ``review_changes_requested`` (owner: the worker, "a fix round on the same branch") with
NO fix-round child. The reviewer loop only reads the reviewable states, so a verdict that landed between two ticks
left the row with no owner, and the escalation ladder that would ask a person is dry_run.
"""

from __future__ import annotations

import asyncio
import json

from hive.cp import reviewer
from hive.cp import routes as cp_routes
from hive.cp import runner
from hive.cp.store import cp_connection

HEAD = "a" * 40
OLDER = "b" * 40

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


def _fix_child(status="done", **over):
    child = {
        "id": "f1",
        "kind": "build:zeroclaw",
        "status": status,
        "head_branch": "hv/x",
        "base_branch": "hv/x",
        "parent_job_id": "j1",
        "description": "FIX ROUND 1/2 on branch hv/x",
    }
    child.update(over)
    return child


# --- the predicate -----------------------------------------------------------------------------------------


def test_an_exact_head_request_for_changes_with_no_fixer_is_unowned():
    assert runner.unowned_fix_rounds(_row(), []) == 0


def test_a_live_fix_round_child_owns_the_row():
    for status in ("queued", "offered", "claimed", "running"):
        assert runner.unowned_fix_rounds(_row(), [_fix_child(status)]) is None, status


def test_delivered_fix_rounds_count_and_the_cap_leaves_the_row_to_the_escalation_question():
    one = [_fix_child("done")]
    assert runner.unowned_fix_rounds(_row(), one) == 1
    cap = reviewer.max_rounds()
    many = [_fix_child("done", id=f"f{i}") for i in range(cap)]
    assert runner.unowned_fix_rounds(_row(), many) is None


def test_a_review_child_is_not_a_fix_round():
    review = {"id": "r1", "kind": "review:build:zeroclaw", "status": "running", "parent_job_id": "j1"}
    assert runner.unowned_fix_rounds(_row(), [review]) == 0


def test_only_an_exact_head_request_for_changes_in_that_state_counts():
    assert runner.unowned_fix_rounds(_row(review_verdict="approve"), []) is None
    assert runner.unowned_fix_rounds(_row(verdict_head=OLDER), []) is None, "a stale verdict is the re-review path's"
    assert runner.unowned_fix_rounds(_row(verdict_head=""), []) is None
    assert runner.unowned_fix_rounds(_row(state="awaiting_review"), []) is None
    assert runner.unowned_fix_rounds(_row(lane_b_excluded=True), []) is None


# --- the loop ---------------------------------------------------------------------------------------------


def _decide(tmp_path, monkeypatch, *, state="review_changes_requested", extra=None):
    original = cp_routes.routes_from_roster
    monkeypatch.setattr(cp_routes, "routes_from_roster", lambda *a, **k: original(ROSTER, price_for=lambda m: None))
    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}
    facts = {
        "status": "done",
        "delivered_head": HEAD,
        "verdict_head": HEAD,
        "review_verdict": "request_changes",
        "review_model": "deepseek-flash",
        "review_child": "c1",
        "review_child_status": "done",
        "claimed_model": "qwen38",
        "head_branch": "hv/x",
    }
    facts.update(extra or {})

    async def run():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO lifecycle (job_id, state, owner, waiting_for, entered_at, target_branch, inputs_json, "
                "updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                ("j1", state, "worker", "a fix round", 1.0, "main", json.dumps(facts), 1.0),
            )
            rows = await runner.lifecycle_rows(conn)
            return await runner.decide_reviewer(conn, rows, now=2.0)

    return asyncio.run(run())


def test_the_loop_decides_a_fix_round_for_a_row_nobody_is_fixing(tmp_path, monkeypatch):
    decisions, reason = _decide(tmp_path, monkeypatch)
    assert reason is None
    assert len(decisions) == 1, decisions
    decision = decisions[0]
    assert decision["job_id"] == "j1"
    assert decision["action"] == reviewer.ACT_FIX_ROUND
    assert decision["inputs"]["next_round"] == 1
    assert decision["inputs"]["branch"] == "hv/x"


def test_the_loop_leaves_a_row_in_another_state_alone(tmp_path, monkeypatch):
    decisions, reason = _decide(tmp_path, monkeypatch, state="merged")
    assert reason is None
    assert decisions == []


def test_the_decision_builds_a_valid_same_branch_fix_job_through_the_live_executor_spec(tmp_path, monkeypatch):
    """Astra's note (Q1-D5): the missing piece is a fix PRODUCER, so a visit alone is not enough. The decision the loop
    now makes for an unowned row must produce the fix-round job the live executor would submit."""
    from hive.cp import live_reviewer

    original = cp_routes.routes_from_roster
    monkeypatch.setattr(cp_routes, "routes_from_roster", lambda *a, **k: original(ROSTER, price_for=lambda m: None))
    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}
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

    async def run():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO lifecycle (job_id, state, owner, waiting_for, entered_at, target_branch, inputs_json, "
                "updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                ("j1", "review_changes_requested", "worker", "a fix round", 1.0, "main", json.dumps(facts), 1.0),
            )
            rows = await runner.lifecycle_rows(conn)
            decisions, reason = await runner.decide_reviewer(conn, rows, now=2.0)
            return rows[0], decisions, reason

    row, decisions, reason = asyncio.run(run())
    assert reason is None and len(decisions) == 1
    entry = decisions[0]
    assert entry["action"] == reviewer.ACT_FIX_ROUND
    spec = live_reviewer.fix_round_spec(entry, row)
    assert spec["head_branch"] == spec["base_branch"] == "hv/x"
    assert spec["parent_job_id"] == "j1"
    assert spec["repo"] == "graeae-hive"
    assert spec["description"].startswith("FIX ROUND 1/")
    assert spec["idempotency_key"] == f"cp-fix-round:j1:{HEAD[:12]}:r1"
