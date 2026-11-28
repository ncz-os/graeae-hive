"""The round numbering at the cap boundary for an unowned changes-requested row (deepseek-flash findings on c59fe1cd).

``review_convergence(round, ...)`` reads ``round`` as the rounds COMPLETED: ``done = round``; below the cap it files round
``done + 1``. ``unowned_fix_rounds`` returns the fix rounds already filed, so count and meaning agree and the cap test
``rounds < max_rounds()`` is the convergence rule's own ``done < cap``.
"""

import asyncio
import json

from hive.cp import reviewer
from hive.cp import routes as cp_routes
from hive.cp import runner
from hive.cp.store import cp_connection

HEAD = "a" * 40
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


class _Bus:
    jobs_ok = True

    def __init__(self, rows):
        self.rows = rows


def _fix_child(i):
    return {
        "id": f"f{i}",
        "kind": "build:zeroclaw",
        "status": "done",
        "head_branch": "hv/x",
        "base_branch": "hv/x",
        "parent_job_id": "j1",
        "description": f"FIX ROUND {i}/2 on branch hv/x",
    }


def _decide(tmp_path, monkeypatch, fix_children, *, record_and_repeat=False):
    original = cp_routes.routes_from_roster
    monkeypatch.setattr(cp_routes, "routes_from_roster", lambda *a, **k: original(ROSTER, price_for=lambda m: None))
    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}
    parent = {"id": "j1", "kind": "build:zeroclaw", "status": "done", "repo": "graeae-hive", "head_branch": "hv/x",
              "claimed_model": "qwen38", "result": {"head_sha": HEAD}}
    facts = {"status": "done", "repo": "graeae-hive", "delivered_head": HEAD, "verdict_head": HEAD,
             "review_verdict": "request_changes", "review_model": "deepseek-flash", "review_child": "c1",
             "review_child_status": "done", "claimed_model": "qwen38", "head_branch": "hv/x"}

    async def run():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO lifecycle (job_id, state, owner, waiting_for, entered_at, target_branch, inputs_json, "
                "updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                ("j1", "review_changes_requested", "worker", "a fix round", 1.0, "main", json.dumps(facts), 1.0),
            )
            rows = await runner.lifecycle_rows(conn)
            bus = _Bus([parent, *fix_children])
            result = await runner.decide_reviewer(conn, rows, now=2.0, bus=bus)
            if record_and_repeat:
                await runner.record_decisions(
                    conn, "reviewer", result[0], now=2.0, budget=100, used=0, window_start=2.0
                )
                repeated, reason = await runner.decide_reviewer(conn, rows, now=3.0, bus=bus)
                assert reason is None
                assert repeated == []
            return result

    return asyncio.run(run())


def test_the_last_allowed_round_is_filed_and_numbered_as_the_last(tmp_path, monkeypatch):
    cap = reviewer.max_rounds()
    decisions, reason = _decide(tmp_path, monkeypatch, [_fix_child(i) for i in range(1, cap)])
    assert reason is None and len(decisions) == 1, decisions
    assert decisions[0]["action"] == reviewer.ACT_FIX_ROUND
    assert decisions[0]["inputs"]["next_round"] == cap
    assert decisions[0]["inputs"]["max_rounds"] == cap


def test_at_the_cap_no_round_is_filed_and_the_row_has_one_owned_question(tmp_path, monkeypatch):
    """The cap bounds fix rounds; the reviewer now owns the terminal operator question instead of deferring it."""
    cap = reviewer.max_rounds()
    decisions, reason = _decide(
        tmp_path, monkeypatch, [_fix_child(i) for i in range(1, cap + 1)], record_and_repeat=True
    )
    assert reason is None
    assert len(decisions) == 1
    decision = decisions[0]
    assert decision["job_id"] == "j1"
    assert decision["rule"] == runner.RULE_REVIEW_CAP_EXHAUSTED
    assert decision["action"] == "ask_human"
    assert decision["inputs"]["head"] == HEAD
    assert decision["outcome"]["owner"] == "operator"


def test_every_ordinary_row_takes_the_empty_rounds_hint():
    """The third finding: a row that is not unowned is the normal case, so the empty hint is not a silent drop."""
    assert runner._rounds_so_far({}, {"job_id": "any"}) == {}
    assert runner._rounds_so_far({"j1": 1}, {"job_id": "j1"}) == {"review_rounds": 1}
