"""The merge train names who clears every refusal, and the lane's ``last_pass.mode`` says what it means
(W2 drain, 2026-11-15).

Live, 02:35Z: of the 52 merge_ready rows' newest merge_train decisions, 14 zeroclaw rows said
``standing_not_verified_at_head: waiting for the verifier`` while the verifier's own newest decision for every one
of them was ``verify_not_applicable: no verification suite is declared for this repo``. The standing check read only
the operator's ``HIVE_CP_NO_SUITE_REPOS`` list; the verifier read the suite table too, so each loop waited for the
other for ever (the oldest row for 13 h). The click path for ten more (``review_not_at_head``,
``not_review_approved``) said ``nobody was asked`` for 9 h.

``last_pass.mode`` read the ``mode`` column of one decision of the lane's newest tick; that column is "was THIS
decision executed live", so every tick of a live lane that only observed (waits, refusals) read ``dry_run``.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3

import pytest

from hive.cp import approvals, board_view, merge_lanes, runner
from hive.cp.lifecycle import DDL

NOW = 1_800_000_000.0
HEAD = "e" * 40
TARGET = "master"

AT_HEAD = {
    "delivered_head": HEAD,
    "head_sha": HEAD,
    "head_branch": "hv/feature",
    "verdict_head": HEAD,
    "review_verdict": "approve",
    "verified_head": None,
    "tests_base": None,
    "tests_head": None,
}


def _prepare(path, *, repo, facts, policy="auto"):
    conn = sqlite3.connect(path)
    try:
        conn.executescript(DDL)
        conn.execute("ALTER TABLE lifecycle ADD COLUMN inputs_json TEXT")
        lane = merge_lanes.Lane(repo, TARGET, (TARGET,), apply=True, merge_policy=policy)
        merge_lanes.sync_lanes(conn, {repo: lane}, mode="live", allow_policy_auto=[repo])
        conn.execute(
            "CREATE TABLE IF NOT EXISTS lifecycle_repo (job_id TEXT PRIMARY KEY, repo TEXT NOT NULL, updated_at REAL NOT NULL)"
        )
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, inputs_json, updated_at) "
            "VALUES ('j1', 'merge_ready', ?, ?, ?, ?)",
            (NOW, TARGET, json.dumps({**AT_HEAD, **facts}), NOW),
        )
        conn.execute("INSERT INTO lifecycle_repo VALUES ('j1', ?, ?)", (repo, NOW))
        conn.commit()
    finally:
        conn.close()


def _decide(path):
    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            rows = await runner.lifecycle_rows(conn)
            return await runner.decide_merge_lanes(conn, rows, now=NOW)

    return {d["job_id"]: d for d in asyncio.run(work())[0]}["j1"]


@pytest.fixture(autouse=True)
def _suite_table(tmp_path, monkeypatch):
    """One repo with a declared suite, one without (zeroclaw is in neither the verifier's table nor the file)."""
    path = tmp_path / "verification.json"
    path.write_text(json.dumps({"repos": {"graeae-hive": {"kind": "python", "justification": "pytest"}}}))
    monkeypatch.setenv("HIVE_VERIFICATION_KINDS_FILE", str(path))
    monkeypatch.delenv("HIVE_CP_NO_SUITE_REPOS", raising=False)


def test_a_repo_with_no_declared_suite_is_not_told_to_wait_for_a_verifier_that_will_never_run(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, repo="unlisted-repo", facts={})
    d = _decide(path)
    assert d["inputs"]["standing_refused"] == "no_verification_suite"
    assert d["rule"] != "merge_train:standing_not_verified_at_head"
    assert d["outcome"]["owner"] == "operator"
    assert "verification.json" in d["outcome"]["next_action"] and "approve" in d["outcome"]["next_action"]


def test_a_repo_with_a_suite_still_waits_for_the_verifier_and_says_so(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, repo="graeae-hive", facts={})
    d = _decide(path)
    assert d["rule"] == "merge_train:standing_not_verified_at_head" and d["action"] == "wait"
    assert d["outcome"]["owner"].startswith("verifier")
    assert d["outcome"]["next_action"]


@pytest.mark.parametrize(
    ("facts", "owner"),
    [
        ({"verdict_head": "1" * 40}, "reviewer"),
        ({"review_verdict": "request_changes"}, "reviewer"),
    ],
)
def test_a_review_wording_refusal_names_the_reviewer_not_a_silent_click(tmp_path, facts, owner):
    path = str(tmp_path / "cp.db")
    _prepare(
        path,
        repo="graeae-hive",
        facts={
            **facts,
            "verified_head": HEAD,
            "tests_base": {"passed": 1, "failed": 0},
            "tests_head": {"passed": 2, "failed": 0},
        },
    )
    d = _decide(path)
    assert d["tier"] == "needs_approval" and d["action"] == "merge", "the click path stays for a person"
    assert d["outcome"]["owner"] == owner
    assert "review" in d["outcome"]["next_action"]


def test_an_approval_policy_lane_names_the_operator(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, repo="graeae-hive", facts={}, policy="approval")
    d = _decide(path)
    assert d["tier"] == "needs_approval" and d["outcome"]["owner"] == "operator"


def test_every_standing_refusal_the_gate_can_return_has_an_owner_and_a_next_action():
    reasons = [
        "lane_auto_off",
        "auto_approve_off",
        "lane_b_excluded",
        "lane_not_applied",
        "not_review_approved",
        "no_delivered_head",
        "review_not_at_head",
        "advisory_approve_needs_strong_review",
        "no_verification_suite",
        "not_verified_at_head",
        "verification_not_passed",
        "policy_approval",
        "policy_never",
        "engine_needs_approval",
    ]
    for reason in reasons:
        owner, nxt = approvals.standing_owner(reason)
        assert owner and nxt, reason
    assert approvals.standing_owner("something_new")[0] == "operator", "an unknown reason is a person's"


# ---- last_pass.mode ----------------------------------------------------------------------------------


async def _lane_facts(tmp_path, decisions, *, loop_mode="live"):
    async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
        await runner.ensure_schema(conn)
        await conn.execute(
            "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
            "VALUES ('merge_train', ?, 100000, 0, ?) ON CONFLICT(loop) DO UPDATE SET mode = excluded.mode",
            (loop_mode, NOW),
        )
        for i, (action, mode) in enumerate(decisions):
            await conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) "
                "VALUES (?, ?, 'merge_train', 'r', ?, 'automatic', ?, ?, '{}', ?)",
                (f"d{i}", f"j{i}", action, mode, json.dumps({"lane": "mnemos", "repo": "mnemos"}), NOW - 5),
            )
        await conn.commit()
        return await board_view.read_lane_facts(conn, now=NOW, target_tips={})


def test_a_live_lane_that_only_observed_does_not_read_dry_run(tmp_path):
    facts = asyncio.run(_lane_facts(tmp_path, [("wait", "dry_run")] * 3))
    last = facts["mnemos"]["last_pass"]
    assert last["mode"] == "live", "the lane's loop is live; a wait is recorded dry_run because it is not an action"
    assert last["executed_live"] == 0 and last["observed"] == 3
    assert last["decision_mode"] == "dry_run", "the old reading stays, under a name that says what it is"


def test_a_pass_that_acted_counts_what_it_executed(tmp_path):
    facts = asyncio.run(_lane_facts(tmp_path, [("wait", "dry_run"), ("merge", "live"), ("merge", "dry_run")]))
    last = facts["mnemos"]["last_pass"]
    assert (last["mode"], last["executed_live"], last["observed"]) == ("live", 1, 2)


def test_a_dry_run_loop_reads_dry_run_whatever_a_decision_says(tmp_path):
    facts = asyncio.run(_lane_facts(tmp_path, [("merge", "live")], loop_mode="dry_run"))
    assert facts["mnemos"]["last_pass"]["mode"] == "dry_run"


def test_an_unreadable_loop_mode_falls_back_to_the_decision_reading(tmp_path):
    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute("DROP TABLE loop_control")
            await conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) "
                "VALUES ('d', 'j', 'merge_train', 'r', 'merge', 'automatic', 'live', ?, '{}', ?)",
                (json.dumps({"lane": "mnemos"}), NOW - 5),
            )
            await conn.commit()
            return await board_view.read_lane_facts(conn, now=NOW, target_tips={})

    assert asyncio.run(work())["mnemos"]["last_pass"]["mode"] == "live"
