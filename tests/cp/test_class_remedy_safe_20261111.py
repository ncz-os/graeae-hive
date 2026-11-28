"""Class remedies are safe to run live (retirement row 18, 2026-11-11).

The doctor's failure-cluster scan is retired; ``hive.cp.class_remedy`` is the
only class-level remedy left and is ``off`` live. These pin what makes
``HIVE_CLASS_REMEDY_MODE=live`` safe: lane B is never part of a class, a
remedy that issues live row actions runs at most once per class per hour for at
most a handful of rows, a tick remedies a bounded number of classes, an
escalation's hold is released once the class drains, and every applied remedy
says whether it executes at all.
"""

from __future__ import annotations

import sqlite3

import pytest

from hive.cp import class_remedy as cr
from hive.cp import remedy_tick
from hive.cp.lifecycle import create_schema as create_lifecycle_schema

NOW = 1_800_000_000.0
MIN = 60.0


def _db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE jobs (id TEXT PRIMARY KEY, status TEXT, repo TEXT, result TEXT, started_at REAL)")
    create_lifecycle_schema(conn)
    return conn


def _seed(conn, job_ids, *, state="queued", triage="actionable", repo="org/app", age_min=45.0, now=NOW):
    for job_id in job_ids:
        conn.execute(
            "INSERT OR REPLACE INTO jobs (id, status, repo, started_at) VALUES (?, 'needs-review', ?, ?)",
            (job_id, repo, now - age_min * MIN),
        )
        conn.execute(
            "INSERT OR REPLACE INTO lifecycle (job_id, state, triage_class, entered_at, updated_at) VALUES (?, ?, ?, ?, ?)",
            (job_id, state, triage, now - age_min * MIN, now),
        )
    conn.commit()


def _rows(n, **kw):
    base = dict(state="queued", triage_class="actionable", repo="org/app", entered_at=NOW - 45 * MIN)
    base.update(kw)
    return [dict(base, job_id=f"j{i}") for i in range(n)]


# ---- lane B ------------------------------------------------------------------------


@pytest.mark.parametrize("repo", ["riskyeats", "owner/etlantis.git", "git@host:owner/calliope.git"])
def test_lane_b_rows_are_never_part_of_a_class(repo):
    assert cr.detect_stuck_classes(_rows(4, repo=repo), NOW) == []


def test_the_backfill_fact_and_the_runtime_list_exclude_too(monkeypatch):
    assert cr.detect_stuck_classes(_rows(4, lane_b_excluded=True), NOW) == []
    monkeypatch.setenv("HIVE_CP_LIVE_EXCLUDE_REPOS", "app")  # matched on the repo name
    assert cr.detect_stuck_classes(_rows(4), NOW) == []


def test_a_lane_b_row_does_not_make_up_the_numbers():
    rows = _rows(2) + [dict(_rows(1)[0], job_id="b1", repo="riskyeats")]
    assert cr.detect_stuck_classes(rows, NOW) == []  # two ordinary rows are below MIN_ROWS


def test_a_live_sweep_over_lane_b_writes_nothing():
    conn = _db()
    _seed(conn, ["a", "b", "c"], repo="riskyeats")
    report = cr.sweep(conn, now=NOW, mode="live")
    assert report["applied"] == [] and report["escalated"] == []
    assert conn.execute("SELECT count(*) FROM class_remedy").fetchone()[0] == 0


# ---- per class per hour ---------------------------------------------------------------


def test_an_executing_remedy_runs_at_most_once_per_class_per_hour():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    first = cr.sweep(conn, now=NOW, mode="live")
    assert [a["remedy"] for a in first["applied"]] == ["reoffer_elsewhere"]
    # the class drains (the rows were placed) ...
    conn.execute("UPDATE lifecycle SET state='authoring', entered_at=? WHERE job_id IN ('a','b','c')", (NOW,))
    conn.commit()
    measured = cr.sweep(conn, now=NOW + 31 * MIN, mode="live")
    assert measured["measured"][0]["outcome"] == "drained"
    # ... and sticks again inside the hour: the drained remedy would go first, but it is throttled
    _seed(conn, ["a", "b", "c"], now=NOW + 40 * MIN)
    held = cr.sweep(conn, now=NOW + 40 * MIN, mode="live")
    assert held["applied"] == []
    assert held["throttled"] == [{"class": "queued/actionable/org/app", "reason": "per_class_hour", "recent": 1}]
    # a throttled class does not advance its ladder: nothing was recorded for it
    assert conn.execute("SELECT count(*) FROM class_remedy").fetchone()[0] == 1
    later = cr.sweep(conn, now=NOW + 61 * MIN, mode="live")
    assert [a["remedy"] for a in later["applied"]] == ["reoffer_elsewhere"]


def test_the_hourly_bound_reads_the_env(monkeypatch):
    monkeypatch.setenv(cr.PER_CLASS_HOUR_ENV, "0")
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    report = cr.sweep(conn, now=NOW, mode="live")
    assert report["applied"] == [] and report["throttled"][0]["reason"] == "per_class_hour"


def test_dry_run_is_never_throttled_and_never_acts():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    report = cr.sweep(conn, now=NOW, mode="dry_run")
    assert report["applied"][0]["row_actions"] == [] and report["throttled"] == []


def test_a_record_only_remedy_is_not_bounded_by_the_hour():
    """``retarget_all`` executes nothing here (the merge train owns it): never throttled, says so."""
    conn = _db()
    _seed(conn, ["a", "b", "c"], state="merge_ready", triage="target_mismatch", age_min=200)
    applied = cr.sweep(conn, now=NOW, mode="live")["applied"][0]
    assert applied["remedy"] == "retarget_all"
    assert applied["executes_live"] is False


# ---- rows per remedy, classes per tick -------------------------------------------------


def test_a_live_remedy_acts_on_at_most_five_rows_oldest_first():
    conn = _db()
    ids = [f"j{i}" for i in range(8)]
    _seed(conn, ids)
    applied = cr.sweep(conn, now=NOW, mode="live")["applied"][0]
    assert applied["executes_live"] is True
    assert [r["job_id"] for r in applied["row_actions"]] == sorted(ids)[:5]
    assert applied["rows_capped"] == 3


def test_rows_per_remedy_reads_the_env(monkeypatch):
    monkeypatch.setenv(cr.ROWS_PER_REMEDY_ENV, "2")
    conn = _db()
    _seed(conn, ["a", "b", "c", "d"])
    applied = cr.sweep(conn, now=NOW, mode="live")["applied"][0]
    assert len(applied["row_actions"]) == 2 and applied["rows_capped"] == 2


def test_classes_per_tick_takes_the_largest_first(monkeypatch):
    monkeypatch.setenv(cr.CLASSES_PER_TICK_ENV, "1")
    conn = _db()
    _seed(conn, ["a", "b", "c"], repo="org/small")
    _seed(conn, ["d", "e", "f", "g"], repo="org/big")
    report = cr.sweep(conn, now=NOW, mode="dry_run")
    assert [a["class"] for a in report["applied"]] == ["queued/actionable/org/big"]
    assert report["throttled"] == [{"class": "queued/actionable/org/small", "reason": "classes_per_tick"}]


def test_bounds_keep_the_default_on_garbage():
    assert cr.bounds({cr.PER_CLASS_HOUR_ENV: "x", cr.ROWS_PER_REMEDY_ENV: "", cr.CLASSES_PER_TICK_ENV: "-3"}) == {
        "per_class_hour": cr.DEFAULT_PER_CLASS_HOUR,
        "rows_per_remedy": cr.DEFAULT_ROWS_PER_REMEDY,
        "classes_per_tick": 0,
    }


# ---- an escalation is held only while the class is stuck -------------------------------


def test_an_escalation_is_released_once_the_class_drains_and_a_restick_starts_again():
    conn = _db()
    _seed(conn, ["a", "b", "c"], state="merge_ready", triage="target_mismatch", age_min=200)
    cr.sweep(conn, now=NOW, mode="dry_run")
    cr.sweep(conn, now=NOW + 61 * MIN, mode="dry_run")
    third = cr.sweep(conn, now=NOW + 122 * MIN, mode="dry_run")
    assert third["escalated"]
    # still stuck: held, nothing new
    held = cr.sweep(conn, now=NOW + 130 * MIN, mode="dry_run")
    assert held["applied"] == [] and held["escalations_cleared"] == []
    # drained: the hold is released
    conn.execute("UPDATE lifecycle SET state='merging', entered_at=? WHERE job_id IN ('a','b','c')", (NOW + 131 * MIN,))
    conn.commit()
    cleared = cr.sweep(conn, now=NOW + 132 * MIN, mode="dry_run")
    assert [c["class"] for c in cleared["escalations_cleared"]] == ["merge_ready/target_mismatch/org/app"]
    # it sticks again later: a new episode, the ladder from its first rung
    _seed(conn, ["a", "b", "c"], state="merge_ready", triage="target_mismatch", age_min=200, now=NOW + 400 * MIN)
    again = cr.sweep(conn, now=NOW + 400 * MIN, mode="dry_run")
    assert [a["remedy"] for a in again["applied"]] == ["retarget_all"]
    assert again["applied"][0]["attempt"] == 1


# ---- one list of executing row actions --------------------------------------------------


def test_the_executed_row_actions_are_the_bounded_ones():
    assert set(remedy_tick.LIVE_ROW_ACTIONS) == set(cr.LIVE_ROW_ACTIONS)
    assert set(remedy_tick.LIVE_ROW_ACTIONS.values()) == {"requeue_elsewhere"}
