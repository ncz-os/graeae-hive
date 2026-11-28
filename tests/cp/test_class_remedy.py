"""Class remedies: a stuck class (>= 3 rows, same state + triage, past
timeout) gets the first remedy from a data catalogue, in dry_run by default,
with rows_before/rows_after recorded and a drained / next remedy / escalate
verdict after the next sweep.
"""

from __future__ import annotations

import json
import os
import sqlite3
from unittest import mock

import pytest

from hive.cp import class_remedy as cr
from hive.cp.lifecycle import create_schema as create_lifecycle_schema

NOW = 1_800_000_000.0
MIN = 60.0


def _db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE jobs (id TEXT PRIMARY KEY, status TEXT, repo TEXT, result TEXT, started_at REAL)")
    create_lifecycle_schema(conn)
    return conn


def _seed(conn, job_ids, *, state="merge_ready", triage="target_mismatch", repo="org/app", age_min=200.0):
    for job_id in job_ids:
        conn.execute(
            "INSERT INTO jobs (id, status, repo, started_at) VALUES (?, 'needs-review', ?, ?)",
            (job_id, repo, NOW - age_min * MIN),
        )
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, triage_class, entered_at, updated_at) VALUES (?, ?, ?, ?, ?)",
            (job_id, state, triage, NOW - age_min * MIN, NOW),
        )
    conn.commit()


def _rows(n, **kw):
    base = dict(state="merge_ready", triage_class="target_mismatch", repo="org/app", entered_at=NOW - 200 * MIN)
    base.update(kw)
    return [dict(base, job_id=f"j{i}") for i in range(n)]


# ---- schema -----------------------------------------------------------------


def test_schema_is_additive_and_idempotent():
    conn = _db()
    cr.create_schema(conn)
    cr.create_schema(conn)
    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert "class_remedy" in tables
    cols = {r[1] for r in conn.execute("PRAGMA table_info(class_remedy)")}
    assert {
        "state",
        "triage_class",
        "repo",
        "remedy",
        "tier",
        "mode",
        "attempt",
        "rows_before",
        "rows_after",
        "drained",
        "outcome",
        "applied_at",
        "measured_at",
    } <= cols
    assert {"lifecycle", "decisions", "jobs"} <= tables  # existing tables untouched


def test_mode_defaults_off_and_rejects_unknown_values():
    assert cr.mode_from_env({}) == "off"
    assert cr.mode_from_env({cr.MODE_ENV: "dry_run"}) == "dry_run"
    assert cr.mode_from_env({cr.MODE_ENV: "live"}) == "live"
    assert cr.mode_from_env({cr.MODE_ENV: "yes please"}) == "off"


# ---- catalogue is data --------------------------------------------------------


def test_catalogue_remedies_are_all_defined_and_every_ladder_ends_in_a_human():
    for key, ladder in {**cr.LADDERS, **cr.STATE_LADDERS, "default": cr.DEFAULT_LADDER}.items():
        assert ladder, key
        for name in ladder:
            assert name in cr.REMEDIES, (key, name)
        assert ladder[-1] in ("ask_one_question", "close_with_evidence"), key
    for name, spec in cr.REMEDIES.items():
        assert spec["tier"] in ("automatic", "needs_approval"), name
        assert spec["row_action"], name


def test_ladder_lookup_prefers_triage_then_state_then_default():
    assert cr.ladder_for("merge_ready", "target_mismatch")[0] == "retarget_all"
    assert cr.ladder_for("merge_ready", "stale_base")[0] == "rebase_all_by_cherry_pick"
    assert cr.ladder_for("queued", "actionable")[0] == "reoffer_elsewhere"
    assert cr.ladder_for("awaiting_review", "unknown") == cr.DEFAULT_LADDER
    custom = {"ladders": {"target_mismatch": ("ask_one_question",)}}
    assert cr.ladder_for("merge_ready", "target_mismatch", catalogue=custom) == ("ask_one_question",)


def test_remedy_spec_reads_the_catalogue_and_accepts_an_override():
    assert cr.remedy_spec("retarget_all")["row_action"] == "retarget_to_configured_branch"
    custom = {"remedies": {"retarget_all": {"tier": "needs_approval", "row_action": "merge", "description": "x"}}}
    assert cr.remedy_spec("retarget_all", catalogue=custom)["tier"] == "needs_approval"
    with pytest.raises(KeyError):
        cr.remedy_spec("no_such_remedy")


def test_timeouts_match_the_disposition_engine(engine):
    assert {s.value: t for s, (_o, t) in engine.OWNERSHIP.items()} == cr.STATE_TIMEOUT_MIN


# ---- detection ---------------------------------------------------------------


def test_awaiting_review_is_never_a_stuck_class_no_matter_the_age():
    rows = [
        {"job_id": f"a{i}", "state": "awaiting_review", "triage_class": "awaiting_review", "entered_at": NOW - 48 * 3600.0}
        for i in range(4)
    ]
    assert cr.detect_stuck_classes(rows, NOW, min_rows=1) == []


def test_three_rows_same_state_and_class_past_timeout_are_a_stuck_class():
    stuck = cr.detect_stuck_classes(_rows(3), now=NOW)
    assert len(stuck) == 1
    assert (stuck[0].state, stuck[0].triage_class, stuck[0].repo) == ("merge_ready", "target_mismatch", "org/app")
    assert stuck[0].job_ids == ("j0", "j1", "j2")


def test_two_rows_or_young_rows_are_not_stuck():
    assert cr.detect_stuck_classes(_rows(2), now=NOW) == []
    assert cr.detect_stuck_classes(_rows(5, entered_at=NOW - 10 * MIN), now=NOW) == []  # 10 min < 60 min timeout


def test_classes_split_by_repo_and_only_rows_past_timeout_count():
    rows = _rows(3) + _rows(3, repo="org/other") + [dict(_rows(1, entered_at=NOW - MIN)[0], job_id="young")]
    stuck = cr.detect_stuck_classes(rows, now=NOW)
    assert sorted(s.repo for s in stuck) == ["org/app", "org/other"]
    assert all("young" not in s.job_ids for s in stuck)


# ---- picking -----------------------------------------------------------------


def test_pick_first_then_next_then_exhausted():
    ladder = cr.ladder_for("merge_ready", "target_mismatch")
    assert cr.pick_remedy(ladder, history=[]) == "retarget_all"
    tried_once = [{"remedy": "retarget_all", "outcome": "next_remedy"}]
    assert cr.pick_remedy(ladder, history=tried_once) == "ask_one_question"
    exhausted = tried_once + [{"remedy": "ask_one_question", "outcome": "next_remedy"}]
    assert cr.pick_remedy(ladder, history=exhausted) is None


def test_remedy_that_drained_last_time_is_tried_first():
    ladder = ("retarget_all", "rebase_all_by_cherry_pick", "ask_one_question")
    history = [
        {"remedy": "retarget_all", "outcome": "next_remedy"},
        {"remedy": "rebase_all_by_cherry_pick", "outcome": "drained"},
    ]
    assert cr.pick_remedy(ladder, history=history) == "rebase_all_by_cherry_pick"


# ---- sweep -------------------------------------------------------------------


def test_sweep_is_off_by_default_and_writes_nothing():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    with mock.patch.dict(os.environ, {}, clear=False):
        os.environ.pop(cr.MODE_ENV, None)
        report = cr.sweep(conn, now=NOW)
    assert report["mode"] == "off" and report["applied"] == [] and report["measured"] == []
    assert conn.execute("SELECT count(*) FROM sqlite_master WHERE name='class_remedy'").fetchone()[0] == 0
    assert conn.execute("SELECT count(*) FROM decisions").fetchone()[0] == 0


def test_dry_run_records_first_remedy_with_rows_before_and_changes_no_lifecycle_row():
    conn = _db()
    _seed(conn, ["a", "b", "c", "d"])
    before = conn.execute("SELECT * FROM lifecycle ORDER BY job_id").fetchall()
    report = cr.sweep(conn, now=NOW, mode="dry_run")
    assert report["dry_run"] is True
    assert len(report["applied"]) == 1
    applied = report["applied"][0]
    assert applied["remedy"] == "retarget_all" and applied["rows_before"] == 4 and applied["attempt"] == 1
    assert applied["tier"] == "automatic" and applied["row_action"] == "retarget_to_configured_branch"
    row = conn.execute("SELECT * FROM class_remedy").fetchone()
    assert row["mode"] == "dry_run" and row["rows_before"] == 4 and row["rows_after"] is None
    assert row["drained"] is None and row["outcome"] == "pending"
    assert json.loads(row["job_ids_json"]) == ["a", "b", "c", "d"]
    assert conn.execute("SELECT * FROM lifecycle ORDER BY job_id").fetchall() == before
    decision = conn.execute("SELECT * FROM decisions").fetchone()
    assert decision["loop"] == "class_remedy" and decision["rule"] == "retarget_all" and decision["mode"] == "dry_run"
    # a pending remedy is not re-applied on the very next tick
    again = cr.sweep(conn, now=NOW + MIN, mode="dry_run")
    assert again["applied"] == [] and conn.execute("SELECT count(*) FROM class_remedy").fetchone()[0] == 1


def test_class_that_drained_after_one_window_is_recorded_drained():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run")
    conn.execute("UPDATE lifecycle SET state='merging', entered_at=? WHERE job_id IN ('a','b','c')", (NOW + 50 * MIN,))
    conn.commit()
    report = cr.sweep(conn, now=NOW + 61 * MIN, mode="dry_run")
    assert len(report["measured"]) == 1
    measured = report["measured"][0]
    assert measured["rows_after"] == 0 and measured["drained"] is True and measured["outcome"] == "drained"
    row = conn.execute("SELECT * FROM class_remedy").fetchone()
    assert row["rows_before"] == 3 and row["rows_after"] == 0 and row["drained"] == 1 and row["outcome"] == "drained"
    assert report["applied"] == []


def test_class_that_did_not_drain_gets_the_next_remedy_then_escalates():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    cr.sweep(conn, now=NOW, mode="dry_run")
    second = cr.sweep(conn, now=NOW + 61 * MIN, mode="dry_run")
    assert second["measured"][0]["outcome"] == "next_remedy" and second["measured"][0]["drained"] is False
    assert second["applied"][0]["remedy"] == "ask_one_question" and second["applied"][0]["attempt"] == 2
    assert second["applied"][0]["question"] and "org/app" in second["applied"][0]["question"]
    assert second["applied"][0]["tier"] == "needs_approval"
    third = cr.sweep(conn, now=NOW + 122 * MIN, mode="dry_run")
    assert third["measured"][0]["outcome"] == "next_remedy"
    assert third["escalated"][0]["remedy"] == "escalate"
    rows = conn.execute("SELECT remedy, outcome, attempt FROM class_remedy ORDER BY applied_at").fetchall()
    assert [tuple(r) for r in rows] == [
        ("retarget_all", "next_remedy", 1),
        ("ask_one_question", "next_remedy", 2),
        ("escalate", "escalate", 3),
    ]
    # an escalated class is not escalated again every tick
    fourth = cr.sweep(conn, now=NOW + 200 * MIN, mode="dry_run")
    assert fourth["applied"] == [] and fourth["escalated"] == []
    assert conn.execute("SELECT count(*) FROM class_remedy").fetchone()[0] == 3


def test_live_mode_returns_per_row_actions_for_the_runner_without_touching_lifecycle():
    conn = _db()
    _seed(conn, ["a", "b", "c"], state="queued", triage="actionable", age_min=45)
    report = cr.sweep(conn, now=NOW, mode="live")
    assert report["dry_run"] is False
    applied = report["applied"][0]
    assert applied["remedy"] == "reoffer_elsewhere"
    assert applied["row_actions"] == [{"job_id": j, "action": "place_on_other_host"} for j in ("a", "b", "c")]
    assert conn.execute("SELECT mode FROM class_remedy").fetchone()[0] == "live"
    assert {r[0] for r in conn.execute("SELECT state FROM lifecycle")} == {"queued"}


def test_catalogue_can_be_injected_as_data():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    catalogue = {"ladders": {"target_mismatch": ("close_with_evidence",)}}
    report = cr.sweep(conn, now=NOW, mode="dry_run", catalogue=catalogue)
    assert report["applied"][0]["remedy"] == "close_with_evidence"


@pytest.mark.parametrize("bad", ["", "x", "LIVE "])
def test_sweep_rejects_an_unknown_mode(bad):
    with pytest.raises(ValueError):
        cr.sweep(_db(), now=NOW, mode=bad)


def test_terminal_states_with_zero_timeout_are_never_stuck():
    from hive.cp.class_remedy import detect_stuck_classes

    rows = [
        {"job_id": f"j{i}", "state": state, "entered_at": 0.0, "repo": "r", "triage_class": "x"}
        for i in range(5)
        for state in ("deployed", "closed")
    ]
    assert detect_stuck_classes(rows, now=10_000_000.0) == []
