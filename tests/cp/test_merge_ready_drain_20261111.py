"""Merge-ready drain, item 1 (orchestrator 2026-11-11 05:30Z): the review
evidence decides -- and a weak approve goes back to the reviewer loop.

The 18 ``not_review_approved`` rows are a CONTRADICTION: each carries the
author loop's stale ``final_verdict`` (``request_changes``) beside a review
child's ``approve`` at the exact delivered head, and the stale word vetoes the
approve against the code's own comment ("the state is authoritative").  Fix:
the review evidence decides (child approve at the exact delivered head), but
``review_policy.approvals_meet`` is required for the row's tier (strength
floor, non-author family, advisory approves do not count) -- a weak approve on
a heavy row must not merge; it goes back to the reviewer loop for the strong
review, not to the merge train.  And the dispatch/screen must owe such a row
that strong review instead of answering "already_reviewed".
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import time

import pytest

from hive import review_policy
from hive.bus.domain import review_dispatch
from hive.cp import approvals, lifecycle, lifecycle_view, merge_lanes, runner
from hive.cp.lifecycle import DDL

NOW = 1_800_000_000.0
HEAD = "e" * 40
OLD = "a" * 40
TARGET = "main"

#: Fully approved + verified at head (the lane-policy fixture's shape).
AT_HEAD = {
    "base_branch": "main",
    "author_model": "qwen38",
    "review_model": "deepseek-flash",
    "structured_approve": True,
    "review_child_status": "done",
    "delivered_head": HEAD,
    "head_sha": HEAD,
    "head_branch": "hv/feature",
    "verdict_head": HEAD,
    "review_verdict": "approve",
    "verified_head": HEAD,
    "tests_base": {"passed": 10, "failed": 1},
    "tests_head": {"passed": 11, "failed": 1},
}

FIXTURE = __import__("pathlib").Path(__file__).resolve().parent.parent.parent / "tests" / "fixtures" / "model-strength.json"


@pytest.fixture(autouse=True)
def _fleet_strength_snapshot(monkeypatch):
    monkeypatch.setenv(review_policy.STRENGTH_ENV, str(FIXTURE))
    review_policy._CACHE["key"] = None


@pytest.fixture(autouse=True)
def _verify_kind(tmp_path, monkeypatch):
    """This synthetic repo has a suite, so the suite-table lookup does not call it suiteless."""
    path = tmp_path / "verification.json"
    path.write_text(json.dumps({"repos": {"repo": {"kind": "python", "justification": "test repo"}}}))
    monkeypatch.setenv("HIVE_VERIFICATION_KINDS_FILE", str(path))


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.setenv("HIVE_AUTO_MERGE", "1")
    for name in (approvals.LANE_AUTO_ENV, approvals.AUTO_APPROVE_ENV, approvals.LANE_MERGE_CAP_ENV):
        monkeypatch.delenv(name, raising=False)


def _prepare(path, *, facts=None):
    conn = sqlite3.connect(path)
    try:
        conn.executescript(DDL)
        conn.execute("ALTER TABLE lifecycle ADD COLUMN inputs_json TEXT")
        lane = merge_lanes.Lane("graeae-hive", TARGET, (TARGET,), apply=True, merge_policy="auto")
        merge_lanes.sync_lanes(conn, {"graeae-hive": lane}, mode="live", allow_policy_auto=["graeae-hive"])
        conn.execute(
            "CREATE TABLE IF NOT EXISTS lifecycle_repo (job_id TEXT PRIMARY KEY, repo TEXT NOT NULL, updated_at REAL NOT NULL)"
        )
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, inputs_json, updated_at) "
            "VALUES ('j1', 'merge_ready', ?, ?, ?, ?)",
            (NOW, TARGET, json.dumps({**AT_HEAD, "head_branch": "hv/j1", **(facts or {})}), NOW),
        )
        conn.execute("INSERT INTO lifecycle_repo VALUES ('j1', 'graeae-hive', ?)", (NOW,))
        conn.commit()
    finally:
        conn.close()


def _decide(path):
    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            rows = await runner.lifecycle_rows(conn)
            return await runner.decide_merge_lanes(conn, rows, now=NOW)

    return {d["job_id"]: d for d in asyncio.run(work())[0]}


# -- both ways: the stale author verdict vs the child approve ----------------


def test_the_author_loops_final_verdict_never_vetoes_the_child_approve(tmp_path):
    """The 18-row contradiction (supersedes the old ``final_verdict: blocked`` pin).

    ``final_verdict`` is ``loop_result.teardown.final_verdict`` -- the AUTHOR
    loop's bookkeeping ("reviewer_unavailable" on most delivered rows), a
    different thing from the review child's verdict at the delivered head.
    """
    path = str(tmp_path / "cp.db")
    _prepare(path, facts={"final_verdict": "request_changes"})
    d = _decide(path)["j1"]
    assert d["action"] == "merge" and d["tier"] == "automatic"
    assert d["inputs"]["standing_approval"] is True


def test_a_strong_approve_at_the_head_merges_on_a_heavy_row(tmp_path):
    """Arm A of "tests both ways": the child approve decides when it meets the tier."""
    path = str(tmp_path / "cp.db")
    # deepseek-flash 0.864 meets the heavy floor 0.80; the author (qwen38, alibaba) is a different family
    _prepare(path, facts={"final_verdict": "request_changes", "review_model": "deepseek-flash", "complexity": "heavy",
                          "claimed_model": "qwen38"})
    d = _decide(path)["j1"]
    assert d["action"] == "merge" and d["tier"] == "automatic"
    assert d["inputs"]["standing_approval"] is True


def test_a_weak_approve_at_the_head_never_merges_and_goes_back_to_review(tmp_path):
    """Arm B of "tests both ways": a Gemma-strength approve on a heavy row goes
    back to the reviewer loop for the strong review, NOT to the merge train."""
    path = str(tmp_path / "cp.db")
    # tydeus-reviewer 0.431 (gemma-4-26B) is below the heavy review floor 0.80
    _prepare(path, facts={"final_verdict": "request_changes", "review_model": "tydeus-reviewer",
                          "complexity": "heavy", "claimed_model": "qwen38"})
    d = _decide(path)["j1"]
    assert d["action"] == "wait", "a weak approve must not sit on the merge train waiting for a click"
    assert d["rule"] == "merge_train:needs_strong_review"
    assert d["inputs"]["standing_refused"] == "advisory_approve_needs_strong_review"


def test_an_approve_from_the_author_family_does_not_meet(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, facts={"review_model": "deepseek-flash", "complexity": "heavy",
                          "author_model": "deepseek-v3", "claimed_model": "deepseek-v3", "final_verdict": "request_changes"})
    d = _decide(path)["j1"]
    assert d["rule"] == "merge_train:needs_strong_review"
    assert d["inputs"]["standing_refused"] == "advisory_approve_needs_strong_review"


def test_an_unscored_approver_keeps_todays_behaviour(tmp_path):
    """No score = not advisory (review_policy's own convention): the state stands."""
    path = str(tmp_path / "cp.db")
    _prepare(path, facts={"review_model": "gemma-3-27b-it", "complexity": "heavy"})
    d = _decide(path)["j1"]
    assert d["action"] == "merge" and d["tier"] == "automatic"


def test_the_author_loops_reject_word_still_refuses_when_the_review_says_nothing(tmp_path):
    """The state fallback never overrides an explicit child non-approve."""
    path = str(tmp_path / "cp.db")
    _prepare(path, facts={"review_verdict": "request_changes", "verdict_head": None})
    d = _decide(path)["j1"]
    assert d["inputs"]["standing_refused"] == "not_review_approved"


# -- the strong review is owed: the advisory cover is not "already reviewed" --


def _advisory_result(model="tydeus-reviewer", *, advisory_flag=True):
    evidence = {
        "review_job_id": "rev1",
        "verdict": {"verdict": "approve", "model": model, "head_sha": HEAD},
        "head_matches": True,
        "artifact_valid": True,
        "reason": "advisory approve: it never closed the row; waiting for a reviewer that meets the tier",
    }
    if advisory_flag:
        evidence["advisory"] = True
    return {"review_evidence": evidence, "head_sha": HEAD, "complexity": "heavy"}


def test_an_advisory_cover_still_owes_the_row_its_strong_review():
    """The dispatch and the cp screen gate on ``stale_review_reason``: an
    advisory approve never closes the row, so it is not the row's review."""
    advisory = review_dispatch.stale_review_reason(_advisory_result(), judged_head=HEAD)
    assert advisory, "an advisory cover must not answer 'nothing stale to re-review'"
    # the flag is not required: the model x tier recomputation agrees (pre-flag evidence)
    unflagged = review_dispatch.stale_review_reason(
        _advisory_result(advisory_flag=False), judged_head=HEAD
    )
    assert unflagged
    # a strong approve at the same head is the row's review: still nothing to re-review
    strong = _advisory_result(model="deepseek-flash", advisory_flag=False)
    assert review_dispatch.stale_review_reason(strong, judged_head=HEAD) is None


def test_the_screen_lets_the_merge_ready_advisory_row_through_to_the_loop():
    row = {"job_id": "j1", "state": "merge_ready", "review_verdict": "approve", "verdict_head": HEAD,
           "review_model": "tydeus-reviewer", "complexity": "heavy", "claimed_model": "qwen38"}
    parent = {"id": "j1", "kind": "build:zeroclaw", "status": "done", "result": _advisory_result()}
    assert runner.not_reviewable_reason(parent, row, delivered_head=HEAD) == ""
    strong = {"id": "j1", "kind": "build:zeroclaw", "status": "done",
              "result": _advisory_result(model="deepseek-flash", advisory_flag=False)}
    assert runner.not_reviewable_reason(strong, row, delivered_head=HEAD) == "already_reviewed"


def test_the_reviewer_intake_picks_the_row_back_up():
    weak = {"job_id": "j1", "state": "merge_ready", "review_verdict": "approve", "verdict_head": HEAD,
            "review_model": "tydeus-reviewer", "complexity": "heavy", "claimed_model": "qwen38"}
    strong = dict(weak, review_model="deepseek-flash")
    other_state = dict(weak, state="awaiting_review")
    assert runner.needs_strong_review(weak)
    assert not runner.needs_strong_review(strong), "a strong approve at the head has nothing to ask"
    assert not runner.needs_strong_review(other_state), "awaiting_review rows the loop already owns"
    assert not runner.needs_strong_review(dict(weak, review_model=None)), "state-derived approves defer to the state"


# ── sub-item 4: the drain the digest reports (merge_ready in/out per hour) ──


def test_a_state_change_records_a_transition_for_any_writer(tmp_path):
    """The triggers log every writer's state change, and only a real change (05:30Z item 4)."""
    conn = sqlite3.connect(str(tmp_path / "cp.db"))
    try:
        lifecycle.create_schema(conn)
        now = time.time()
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, entered_at, updated_at) VALUES ('j1', 'awaiting_review', ?, ?)",
            (now, now),
        )
        conn.execute("UPDATE lifecycle SET state = 'merge_ready', updated_at = ? WHERE job_id = 'j1'", (now,))
        # a write that does NOT change the state records nothing
        conn.execute("UPDATE lifecycle SET updated_at = ? WHERE job_id = 'j1'", (now,))
        conn.execute("UPDATE lifecycle SET state = 'merged', updated_at = ? WHERE job_id = 'j1'", (now,))
        rows = conn.execute("SELECT from_state, to_state FROM lifecycle_transitions ORDER BY at, rowid").fetchall()
    finally:
        conn.close()
    assert [(f or "", t) for f, t in rows] == [
        ("", "awaiting_review"),
        ("awaiting_review", "merge_ready"),
        ("merge_ready", "merged"),
    ]


def test_the_runner_migration_installs_the_log_and_the_triggers(tmp_path):
    """``ensure_schema`` (the production writer path) creates the log and fires it."""
    path = str(tmp_path / "cp.db")

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            assert await lifecycle_view.read_transitions(conn) == []
            now = time.time()
            await conn.execute(
                "INSERT INTO lifecycle (job_id, state, entered_at, updated_at) VALUES ('j1', 'awaiting_review', ?, ?)",
                (now, now),
            )
            await conn.execute("UPDATE lifecycle SET state = 'merge_ready', updated_at = ? WHERE job_id = 'j1'", (now,))
            return await lifecycle_view.read_transitions(conn)

    rows = asyncio.run(work())
    assert [(r["from_state"] or "", r["to_state"]) for r in rows] == [
        ("", "awaiting_review"),
        ("awaiting_review", "merge_ready"),
    ]
    assert all(r["at"] > 0 for r in rows)


def test_the_merge_ready_drain_counts_in_and_out_per_hour():
    hour = 3600.0
    transitions = [
        # the current rolling hour (bucket -1): one in, one out
        {"to_state": "merge_ready", "from_state": "awaiting_review", "at": NOW - 60},
        {"to_state": "merged", "from_state": "merge_ready", "at": NOW - 300},
        # the hour before it (bucket -2): one in
        {"to_state": "merge_ready", "from_state": "checking", "at": NOW - 4200},
        # two hours back (bucket -3): one in, one out
        {"to_state": "merge_ready", "from_state": "checking", "at": NOW - 7800},
        {"to_state": "stale_approval", "from_state": "merge_ready", "at": NOW - 7860},
        # outside the 24 h window: never counted
        {"to_state": "merge_ready", "from_state": "checking", "at": NOW - 25 * hour},
    ]
    drain = lifecycle_view.merge_ready_drain(transitions, now=NOW)
    assert drain["hours"] == 24
    assert drain["in_1h"] == 1 and drain["out_1h"] == 1
    assert drain["in_per_hour"] == [0] * 21 + [1, 1, 1]
    assert drain["out_per_hour"] == [0] * 21 + [1, 0, 1]


def test_the_drain_reads_zero_when_the_store_predates_the_log():
    empty = {"hours": 24, "in_per_hour": [0] * 24, "out_per_hour": [0] * 24, "in_1h": 0, "out_1h": 0}
    assert lifecycle_view.merge_ready_drain(None, now=NOW) == empty
    assert lifecycle_view.merge_ready_drain([], now=NOW) == empty


def test_a_merge_counts_as_drain_out_through_the_real_triggers(tmp_path):
    """The counter reads the lifecycle merged transitions (orchestrator 09:00Z).

    End to end through the store's own triggers: a merge is a merge_ready -> merged
    state change, and out_per_hour counts FROM merge_ready, so merged rows drain."""
    path = str(tmp_path / "cp.db")

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            now = time.time()
            await conn.execute(
                "INSERT INTO lifecycle (job_id, state, entered_at, updated_at) VALUES ('j1', 'merge_ready', ?, ?)",
                (now, now),
            )
            await conn.execute("UPDATE lifecycle SET state = 'merged', updated_at = ? WHERE job_id = 'j1'", (now,))
            transitions = await lifecycle_view.read_transitions(conn)
            return lifecycle_view.merge_ready_drain(transitions, now=now)

    drain = asyncio.run(work())
    assert drain["in_1h"] == 1, "the arrival is the insert trigger's row"
    assert drain["out_1h"] == 1, "the merge is the update trigger's row"


# ── the review findings on the drain diff (nemotron 2026-11-11) ────────────


def test_a_bookkeeping_verdict_word_cannot_authorize_auto_merge(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, facts={"review_verdict": "reviewer_unavailable", "final_verdict": "reviewer_unavailable",
                          "review_model": "deepseek-flash", "complexity": "heavy", "claimed_model": "qwen38"})
    d = _decide(path)["j1"]
    assert d["tier"] == "needs_approval"
    assert d["inputs"]["standing_refused"] == "not_review_approved"


def test_an_author_family_approve_is_advisory_to_the_dispatch_too():
    """Finding 4: the dispatch's advisory detection must agree with the merge gate's
    approvals_meet (floor AND non-author family), or a family approve deadlocks:
    the gate refuses the merge while the dispatch calls the row reviewed."""
    result = {"head_sha": HEAD, "review_evidence": {"head_sha": HEAD, "head_matches": True,
                                                   "reviewers": [{"model": "deepseek-flash", "verdict": "approve"}]}}
    family = review_dispatch.stale_review_reason(result, judged_head=HEAD, author_model="deepseek-v3")
    assert family is not None, "the author's own family is not the row's review"
    assert review_dispatch.stale_review_reason(result, judged_head=HEAD, author_model="qwen38") is None


def test_the_dispatch_recomputation_sees_the_heavy_tier_from_the_result():
    """Nemotron round 3 re-raised the tier_of shape: {"result": result} is tier_of's
    canonical input and it reads the tier inputs out of the result (its own source:
    result.files_changed / result.complexity). 12 files = HEAVY (floor 0.80), and
    qwen38 (0.763) is advisory there -- at STANDARD (0.64) it would close the row,
    so this pin fails exactly if the structure were misread."""
    result = {"head_sha": HEAD,
              "files_changed": [f"pkg/mod_{i:02d}.py" for i in range(12)],
              "review_evidence": {"head_sha": HEAD, "head_matches": True,
                                  "reviewers": [{"model": "qwen38", "verdict": "approve"}]}}
    assert review_dispatch.stale_review_reason(result, judged_head=HEAD, author_model="deepseek-v3") is not None


def test_a_heavy_diff_gets_the_heavy_floor_even_without_a_complexity_fact(tmp_path):
    """Finding 1: the tier inputs live in result.* and never landed on the lifecycle row,
    so every row read STANDARD and the heavy/critical floors never applied."""
    heavy_files = [f"pkg/mod_{i:02d}.py" for i in range(12)]
    facts = runner.delivered_run_facts({"result": {"files_changed": heavy_files}})
    assert facts.get("files_changed") == heavy_files, "delivered_run_facts must land the tier inputs"
    path = str(tmp_path / "cp.db")
    _prepare(path, facts={"review_verdict": "approve", "review_model": "qwen38",
                          "claimed_model": "deepseek-v3", **facts})
    d = _decide(path)["j1"]
    # 12 files compute HEAVY (hive.cp.complexity.classify_diff); qwen38 0.763 is below the 0.80 floor
    assert d["rule"] == "merge_train:needs_strong_review"
    assert d["inputs"]["standing_refused"] == "advisory_approve_needs_strong_review"


def test_the_family_arm_sees_the_legacy_author_too(tmp_path):
    """Nemotron round 2 finding 1: the family arm must see an author recorded only in
    result.models.author (the legacy line) -- the row lands claimed_model but not the
    legacy fallbacks, so without a landed author the arm went blind and merged the
    author's own family."""
    facts = runner.delivered_run_facts({"result": {"models": {"author": "deepseek-v3"}}})
    assert facts.get("author_model") == "deepseek-v3", "the resolved author must land on the row"
    path = str(tmp_path / "cp.db")
    _prepare(path, facts={"review_verdict": "approve", "review_model": "deepseek-flash",
                          "complexity": "heavy", **facts})
    d = _decide(path)["j1"]
    assert d["rule"] == "merge_train:needs_strong_review", "deepseek-flash is the author's own family"


def test_a_merge_ready_advisory_row_is_processed_by_the_reviewer_loop(tmp_path):
    """Finding 3: the loop admits the merge_ready row that owes the strong review and
    processes it exactly like an awaiting one. No loop-side state handling is needed:
    the state machine moves the row to in_review when the strong review starts
    (IN_FLIGHT_STATES); the loop decides, it never writes state."""
    from unittest import mock

    from hive.cp import routes as cp_routes
    from hive.cp.store import cp_connection

    row = {"job_id": "j1", "state": "merge_ready", "entered_at": 900.0, "repo": "graeae-hive",
           "head_branch": "hv/j1", "head_sha": HEAD, "delivered_head": HEAD, "claimed_model": "qwen38",
           "review_verdict": "approve", "verdict_head": HEAD, "review_model": "tydeus-reviewer",
           "complexity": "heavy"}
    roster = [{"id": "r-deepseek", "model_id": "deepseek-flash", "family": "deepseek",
               "location": "hosted", "provider_id": "deepseek", "concurrency": 8,
               "flags": {"priority": 1}}]
    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            with mock.patch.object(
                cp_routes,
                "routes_from_roster",
                lambda *a, **k: [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in roster],
            ):
                return await runner.decide_reviewer(conn, [row], now=1000.0, bus=None)

    decisions, _ = asyncio.run(go())
    got = {d["job_id"]: (d["rule"], d["action"]) for d in decisions}
    assert got["j1"][1] == "submit_review", got
