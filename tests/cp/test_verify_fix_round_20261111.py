"""A failed verification becomes ONE fix round (2026-11-11).

A review-approved ``merge_ready`` row whose verification at its exact head failed more tests than its
base sat in merge_ready for ever (the merge gate's standing refusal ``verification_not_passed``); the
orchestrator dispatched 17 fix jobs by hand. The verifier loop now decides ``submit_verify_fix``: one
same-branch fix job per (row, head), naming the tests failing on head and not on base, bounded per
branch, never for lane B, inert until the action joins ``HIVE_CP_LIVE_ACTIONS_VERIFIER``.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
from pathlib import Path

import pytest

from hive import review_policy
from hive.cp import branch_items, live_registry, live_verify_fix, merge_lanes, runner
from hive.cp.lifecycle import DDL

NOW = 1_800_000_000.0
HEAD = "e" * 40
OTHER = "f" * 40
JOB = "01a1c458-5bb1-7000-8000-000000000001"
FIXTURE = Path(__file__).resolve().parent.parent / "fixtures" / "model-strength.json"


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv(review_policy.STRENGTH_ENV, str(FIXTURE))
    review_policy._CACHE["key"] = None
    for name in (
        live_verify_fix.DECIDE_ENV,
        live_verify_fix.HANDLER_ENV,
        live_verify_fix.MAX_ROUNDS_ENV,
        live_verify_fix.API_MODEL_ENV,
        live_verify_fix.GIT_BASE_ENV,
    ):
        monkeypatch.delenv(name, raising=False)
    yield
    review_policy._CACHE["key"] = None


def _row(**facts):
    row = {
        "job_id": JOB,
        "state": "merge_ready",
        "kind": "build:zeroclaw",
        "repo": "graeae-hive",
        "head_branch": "freebuff/FB914-20261107",
        "target_branch": "deploy/integrate-20261017",
        "head_sha": HEAD,
        "delivered_head": HEAD,
        "verdict_head": HEAD,
        "review_verdict": "approve",
        "review_model": "deepseek-flash",
        "approve_models_at_head": ["deepseek-flash"],
        "author_model": "qwen38",
        "verified_head": HEAD,
        "tests_base": {"passed": 100, "failed": 2, "failures": ["t::base_a", "t::base_b"]},
        "tests_head": {"passed": 99, "failed": 4, "failures": ["t::base_a", "t::base_b", "t::new_c", "t::new_d"]},
    }
    row.update(facts)
    return row


def _decide(rows, *, history=None, approved=lambda r: True, holders=None, env=None):
    return live_verify_fix.decide(
        rows, now=NOW, history=history or live_verify_fix.History(), approved=approved, holders=holders, env=env
    )


def _executed(job_id=JOB, head=HEAD, branch="freebuff/FB914-20261107", fix_id="fix-1"):
    return (
        job_id,
        json.dumps({"repo": "graeae-hive", "head_branch": branch, "head": head}),
        json.dumps({"executed": True, "response": {"id": fix_id, "verify_fix_submitted": True, "head": head}}),
    )


# -- the decision ------------------------------------------------------------


def test_a_regressed_approved_row_gets_one_fix_decision_with_the_new_failures():
    (entry,) = _decide([_row()])
    assert (entry["rule"], entry["action"], entry["tier"]) == (
        "verification_regression",
        "submit_verify_fix",
        "automatic",
    )
    inputs = entry["inputs"]
    assert inputs["new_failures"] == ["t::new_c", "t::new_d"]
    assert inputs["names_recorded"] is True
    assert inputs["head"] == HEAD and inputs["base_branch"] == "deploy/integrate-20261017"
    assert (inputs["round"], inputs["max_rounds"]) == (1, 2)
    # a standard row's first round climbs the worker ladder from the local coder: unpinned
    assert inputs["preferred_models"] is None


def test_counts_without_names_still_submit_and_say_so():
    row = _row(tests_base={"passed": 10, "failed": 2}, tests_head={"passed": 9, "failed": 9})
    (entry,) = _decide([row])
    assert entry["action"] == "submit_verify_fix"
    assert entry["inputs"]["names_recorded"] is False and entry["inputs"]["new_failures"] == []
    assert "names not recorded" in live_verify_fix.fix_spec(entry)["description"]


@pytest.mark.parametrize(
    "row",
    [
        _row(state="awaiting_review"),
        _row(state="checking"),
        _row(tests_head={"passed": 99, "failed": 2}),  # not worse than the base
        _row(tests_head={"passed": 0, "failed": 9}),  # ran nothing: proves nothing
        _row(verified_head=OTHER),  # verified at another head
        _row(tests_head=None),
        _row(repo="riskyeats"),  # lane B
        _row(lane_b_excluded=True),
        _row(kind="verify:build:zeroclaw"),
    ],
)
def test_no_decision_without_an_approved_measured_regression_at_the_head(row):
    assert _decide([row]) == []


def test_a_row_the_merge_gate_does_not_count_approved_waits():
    (entry,) = _decide([_row()], approved=lambda r: False)
    assert (entry["rule"], entry["action"]) == ("verify_fix_awaits_approval", "wait")


def test_a_branch_another_row_is_writing_waits():
    holder = branch_items.Holder("01other", "authoring", True)
    (entry,) = _decide([_row()], holders={JOB: holder})
    assert (entry["rule"], entry["action"]) == (branch_items.RULE_IN_FLIGHT, "wait")


def test_one_fix_per_row_and_head():
    history = live_verify_fix.history_from_records([_executed()])
    (entry,) = _decide([_row()], history=history)
    assert (entry["rule"], entry["action"]) == ("verify_fix_submitted", "wait")
    assert entry["outcome"] == {"fix_job": "fix-1"}
    # a refusal or a failed call submitted nothing
    refused = (JOB, json.dumps({"head": HEAD}), json.dumps({"live_refused": "cooldown"}))
    failed = (JOB, json.dumps({"head": HEAD}), json.dumps({"executed": False, "error": "x"}))
    history = live_verify_fix.history_from_records([refused, failed])
    assert _decide([_row()], history=history)[0]["action"] == "submit_verify_fix"


def test_rounds_are_bounded_per_branch_and_the_cap_asks_once():
    # the fix job of round 1 delivered a new head (it is the work row now); its head regressed again
    history = live_verify_fix.history_from_records([_executed(job_id="01first", head=OTHER)])
    row = _row(job_id="01fixjob")
    (entry,) = _decide([row], history=history)
    assert entry["action"] == "submit_verify_fix" and entry["inputs"]["round"] == 2
    # a second round starts on the first API rung
    assert entry["inputs"]["preferred_models"] == [live_verify_fix.DEFAULT_API_MODEL]
    history = live_verify_fix.history_from_records(
        [_executed(job_id="01first", head=OTHER), _executed(job_id="01second", head="a" * 40)]
    )
    (entry,) = _decide([row], history=history)
    assert (entry["rule"], entry["action"], entry["tier"]) == ("verify_fix_cap", "ask_human", "needs_approval")
    assert "fix round" in entry["outcome"]["question"]


def test_the_cap_is_configurable(monkeypatch):
    monkeypatch.setenv(live_verify_fix.MAX_ROUNDS_ENV, "1")
    history = live_verify_fix.history_from_records([_executed(job_id="01first", head=OTHER)])
    assert _decide([_row()], history=history)[0]["rule"] == "verify_fix_cap"


def test_a_heavy_or_critical_row_starts_on_the_api_rung(monkeypatch):
    critical = _decide([_row(complexity="critical")])[0]
    assert critical["inputs"]["preferred_models"] == ["MiniMax-M3.1-Flash"]
    monkeypatch.setenv(live_verify_fix.API_MODEL_ENV, "deepseek-flash")
    heavy = _decide([_row(complexity="heavy")])[0]
    assert heavy["inputs"]["preferred_models"] == ["deepseek-flash"]


def test_the_kill_switch_records_no_fix_decision(monkeypatch, tmp_path):
    monkeypatch.setenv(live_verify_fix.DECIDE_ENV, "0")

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            return await runner.verify_fix_decisions(conn, [_row()], now=NOW)

    assert asyncio.run(work()) == []


# -- the handler -------------------------------------------------------------


class Client:
    actor_urn = "urn:agent:test:cp"

    def __init__(self):
        self.specs = []

    def submit_job(self, spec):
        self.specs.append(dict(spec))
        return {"id": "fix-9"}


def _entry():
    (entry,) = _decide([_row()])
    return entry


def test_the_handler_is_registered_for_the_verifier_loop():
    assert live_registry.handler_for("verifier", live_verify_fix.ACT_VERIFY_FIX) is live_verify_fix.submit_verify_fix


def test_the_handler_submits_the_same_branch_fix_job():
    client = Client()
    out = asyncio.run(live_verify_fix.submit_verify_fix(client, _entry(), _row()))
    assert out == {"id": "fix-9", "verify_fix_submitted": True, "head": HEAD}
    spec = client.specs[0]
    assert spec["kind"] == "build:zeroclaw" and spec["eligible_kinds"] == ["zeroclaw"]
    assert spec["head_branch"] == "freebuff/FB914-20261107"
    assert spec["base_branch"] == "deploy/integrate-20261017"
    assert spec["parent_job_id"] == JOB
    assert spec["idempotency_key"] == f"verify-fix:{JOB}:{HEAD[:12]}"
    assert spec["submitter_urn"] == "urn:agent:test:cp"
    assert "preferred_models" not in spec  # the worker ladder from the local coder
    text = spec["description"]
    assert live_verify_fix.MARKER in text
    assert "  - t::new_c\n  - t::new_d" in text and "t::base_a" not in text.split("Tests failing on head")[1]
    assert "push to ARGONAS only" in text and "Do not merge" in text
    assert "NOT a regression" in text


@pytest.mark.parametrize(
    ("row", "reason"),
    [
        (_row(repo="riskyeats"), "lane_b_excluded"),
        (_row(lane_b_excluded=True), "lane_b_excluded"),
        (_row(kind="review:build:zeroclaw"), "not_a_work_row"),
        (_row(state="merged"), "not_merge_ready"),
        (_row(tests_head={"passed": 100, "failed": 2}), "no_regression_at_head"),
        (_row(delivered_head=OTHER, head_sha=OTHER, verified_head=OTHER), "head_moved"),
        (_row(head_branch="hv/other"), "branch_mismatch"),
    ],
)
def test_the_handler_refuses_a_row_that_changed(row, reason):
    client = Client()
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_verify_fix.submit_verify_fix(client, _entry(), row))
    assert str(exc.value) == reason
    assert client.specs == []


def test_the_handler_refuses_past_the_cap_and_when_switched_off(monkeypatch):
    entry = _entry()
    entry["inputs"] = {**entry["inputs"], "round": 3}
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_verify_fix.submit_verify_fix(Client(), entry, _row()))
    assert str(exc.value) == "verify_fix_cap"
    monkeypatch.setenv(live_verify_fix.HANDLER_ENV, "0")
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_verify_fix.submit_verify_fix(Client(), _entry(), _row()))
    assert str(exc.value) == "verify_fix_disabled"


# -- the runner: the merge gate's approval, the durable history --------------


def _prepare(path, facts):
    conn = sqlite3.connect(path)
    try:
        conn.executescript(DDL)
        conn.execute("ALTER TABLE lifecycle ADD COLUMN inputs_json TEXT")
        lane = merge_lanes.Lane("graeae-hive", "deploy/integrate-20261017", ("deploy/integrate-20261017",))
        merge_lanes.sync_lanes(conn, {"graeae-hive": lane}, mode="live")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS lifecycle_repo (job_id TEXT PRIMARY KEY, repo TEXT NOT NULL, updated_at REAL NOT NULL)"
        )
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, inputs_json, updated_at) "
            "VALUES (?, 'merge_ready', ?, 'deploy/integrate-20261017', ?, ?)",
            (JOB, NOW, json.dumps(facts), NOW),
        )
        conn.execute("INSERT INTO lifecycle_repo VALUES (?, 'graeae-hive', ?)", (JOB, NOW))
        conn.commit()
    finally:
        conn.close()


def _runner_fixes(path, *, live_record=False):
    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            if live_record:
                job_id, inputs_json, outcome_json = _executed()
                await conn.execute(
                    "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, "
                    "created_at) VALUES ('d1', ?, 'verifier', 'verification_regression', 'submit_verify_fix', "
                    "'automatic', 'live', ?, ?, ?)",
                    (job_id, inputs_json, outcome_json, NOW - 60),
                )
                await conn.commit()
            rows = await runner.lifecycle_rows(conn)
            entries, _ = await runner.decide_verifier_live(conn, rows, now=NOW)
            return [
                e for e in entries if e["job_id"] == JOB and e["rule"].startswith(("verification_reg", "verify_fix"))
            ]

    return asyncio.run(work())


def _facts(**extra):
    facts = {k: v for k, v in _row().items() if k not in ("job_id", "state", "repo", "target_branch")}
    facts.update(extra)
    return facts


def test_the_verifier_tick_decides_the_fix_and_then_waits_on_it(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, _facts())
    (entry,) = _runner_fixes(path)
    assert entry["action"] == "submit_verify_fix"
    (entry,) = _runner_fixes(path, live_record=True)
    assert (entry["rule"], entry["action"]) == ("verify_fix_submitted", "wait")


def test_the_tick_uses_the_merge_gates_approval(tmp_path):
    path = str(tmp_path / "cp.db")
    # a Gemma-strength approve on a heavy row is advisory: the strong review comes before any fix
    _prepare(
        path, _facts(review_model="tydeus-reviewer", approve_models_at_head=["tydeus-reviewer"], complexity="heavy")
    )
    (entry,) = _runner_fixes(path)
    assert (entry["rule"], entry["action"]) == ("verify_fix_awaits_approval", "wait")


def test_the_brief_names_a_remote_only_when_the_deployment_sets_one(monkeypatch):
    """The public package names no fleet address (tests/test_public_source_guard_20261108.py)."""
    assert "REPO: graeae-hive\n" in live_verify_fix.fix_spec(_entry())["description"]
    monkeypatch.setenv(live_verify_fix.GIT_BASE_ENV, "ssh://git.example/git/")
    assert (
        "REPO: graeae-hive ssh://git.example/git/graeae-hive.git\n" in live_verify_fix.fix_spec(_entry())["description"]
    )


def test_a_failing_fix_rule_never_stops_the_verifier_tick(monkeypatch, tmp_path):
    """Review 2026-11-11 (muse): the kill-switch read and the decide sit inside the guard."""

    def boom(env=None):
        raise RuntimeError("unreadable switch")

    monkeypatch.setattr(live_verify_fix, "enabled", boom)

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            return await runner.verify_fix_decisions(conn, [_row()], now=NOW)

    assert asyncio.run(work()) == []
