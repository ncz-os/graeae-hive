"""The drain SLO board, replayed on the live payloads of 2026-11-15 02:42Z (W2 drain).

The standing digest said ``RED loops live: 13/7``; the control plane had 14 known loops, 13 live and ``escalation``
deliberately in ``dry_run``. The board now derives the expectation and goes red only on real drift.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path

from hive.cp import drain_slo as slo

FIX = Path(__file__).parent / "fixtures"
LIVE = json.loads((FIX / "drain_slo_live_20261115.json").read_text())
REVIEWS = json.loads((FIX / "review_children_20261115.json").read_text())
NOW = float(LIVE["now"])


def _loops():
    return copy.deepcopy(LIVE["loops"])


def _lifecycle():
    return copy.deepcopy(LIVE["lifecycle"])


def _row(rows, name):
    return next(r for r in rows if r.name == name)


# ---- loops live ---------------------------------------------------------------------------------------


def test_the_live_payload_is_thirteen_of_thirteen_not_thirteen_of_seven():
    row = slo.loops_live_row(_loops())
    assert (row.value, row.ok) == ("13/13", True), row


def test_the_expectation_comes_from_the_known_loops_not_a_literal():
    loops = _loops()
    loops["known_loops"] = loops["known_loops"] + ["a_new_loop"]
    row = slo.loops_live_row(loops)
    assert row.ok is False and "a_new_loop" in row.why and row.value == "13/14"


def test_a_loop_that_stopped_being_live_is_red():
    loops = _loops()
    next(row for row in loops["loops"] if row["loop"] == "verifier")["mode"] = "dry_run"
    row = slo.loops_live_row(loops)
    assert row.ok is False and "verifier" in row.why


def test_a_stale_heartbeat_on_a_live_loop_is_red():
    loops = _loops()
    next(row for row in loops["loops"] if row["loop"] == "reviewer")["heartbeat_age_s"] = 5000.0
    assert "stale or missing heartbeat: reviewer" in slo.loops_live_row(loops).why


def test_a_live_loop_with_no_heartbeat_age_is_not_healthy():
    loops = _loops()
    for missing in (None, "never"):
        next(row for row in loops["loops"] if row["loop"] == "reviewer")["heartbeat_age_s"] = missing
        row = slo.loops_live_row(loops)
        assert row.ok is False and "reviewer" in row.why
    del next(row for row in loops["loops"] if row["loop"] == "reviewer")["heartbeat_age_s"]
    assert slo.loops_live_row(loops).ok is False


def test_an_empty_control_plane_answer_is_red_not_zero_of_zero():
    row = slo.loops_live_row({"known_loops": [], "loops": []})
    assert (row.value, row.ok) == ("0/0", False) and "no known loops" in row.why
    assert slo.loops_live_row({}).ok is False


def test_promoting_escalation_without_editing_the_table_is_red_not_silent():
    loops = _loops()
    next(row for row in loops["loops"] if row["loop"] == "escalation")["mode"] = "live"
    row = slo.loops_live_row(loops)
    assert row.ok is False and "escalation=dry_run" in row.why


# ---- statuses -----------------------------------------------------------------------------------------


def test_every_phase_with_a_limit_has_a_row_and_labelled_phases_are_ok():
    rows = slo.status_rows(_lifecycle())
    assert {r.name for r in rows} == {f"status {p}" for p in slo.STATUS_LIMIT_H}
    assert _row(rows, "status lane_b_hold").ok and "labelled by definition" in _row(rows, "status lane_b_hold").value
    assert _row(rows, "status queued").value == "0"


def test_the_live_awaiting_review_backlog_190_hours_old_is_red():
    row = _row(slo.status_rows(_lifecycle()), "status awaiting_review")
    assert row.ok is False and "unlabelled" in row.why


def test_old_rows_a_person_was_asked_about_are_labelled_not_red():
    lc = _lifecycle()
    stale = next(p for p in lc["phases"] if p["phase"] == "stale_approval")
    for job in stale["jobs"]:
        job["flow_state"] = "needs_you"
    stale["flow"] = {"needs_you": len(stale["jobs"])}
    assert _row(slo.status_rows(lc), "status stale_approval").ok is True


def test_a_phase_with_no_listing_falls_back_to_the_oldest_age_and_the_stuck_count():
    lc = {"phases": [{"phase": "queued", "count": 3, "oldest_age_s": 7200.0, "jobs": [], "flow": {"stuck": 2}}]}
    assert _row(slo.status_rows(lc), "status queued").ok is False
    lc["phases"][0]["flow"] = {"waiting": 3}
    assert _row(slo.status_rows(lc), "status queued").ok is True


def test_a_truncated_listing_cannot_hide_an_old_unlabelled_row():
    lc = {
        "phases": [
            {
                "phase": "queued",
                "count": 40,
                "oldest_age_s": 9000.0,
                "flow": {"stuck": 5},
                "jobs": [{"job_id": f"j{i}", "age_s": 60.0, "flow_state": "waiting"} for i in range(20)],
            }
        ]
    }
    assert _row(slo.status_rows(lc), "status queued").ok is False


# ---- merge_ready in/out -------------------------------------------------------------------------------


def test_the_live_merge_ready_intake_and_landing_are_nearly_level():
    row = slo.merge_ready_ratio_row(_lifecycle())
    assert row.ok is True and "ratio" in row.value, row


def test_a_lane_landing_half_its_intake_with_a_backlog_is_red():
    lc = _lifecycle()
    lc["merge_ready_drain"] = {"in_per_hour": [50] * 24, "out_per_hour": [20] * 24}
    lc["counts"]["merge_ready"] = 37
    row = slo.merge_ready_ratio_row(lc)
    assert row.ok is False and "under 90%" in row.why


def test_a_small_backlog_is_not_red_whatever_the_ratio():
    lc = _lifecycle()
    lc["merge_ready_drain"] = {"in_per_hour": [5] * 24, "out_per_hour": [0] * 24}
    lc["counts"]["merge_ready"] = 3
    assert slo.merge_ready_ratio_row(lc).ok is True


def test_a_feed_without_flow_data_is_red_not_silently_green():
    assert slo.merge_ready_ratio_row({"counts": {}}).ok is False


# ---- reviews ------------------------------------------------------------------------------------------


def _jobs(extra=()):
    jobs = []
    for child in REVIEWS["children"] + REVIEWS["alias_mismatch"]:
        job = copy.deepcopy(child)
        job["ended_at"] = NOW - 600
        jobs.append(job)
    jobs.extend(extra)
    return jobs


def test_the_live_review_children_show_the_alias_mismatch_and_the_unavailable_share():
    counts = slo.review_failure_counts(_jobs(), now=NOW)
    assert counts["failed"].get("route_alias_mismatch", 0) >= 1
    assert counts["failed"].get("reviewers_unavailable", 0) >= 4
    assert any("route_alias_mismatch" in c for c in counts["by_route"].values())
    rows = slo.review_rows(counts)
    assert _row(rows, "review route_alias_mismatch").ok is False
    assert "qwen38" in _row(rows, "review route_alias_mismatch").why


def test_without_the_alias_failures_that_row_is_green():
    jobs = [j for j in _jobs() if "provenance mismatch" not in json.dumps(j["result"])]
    rows = slo.review_rows(slo.review_failure_counts(jobs, now=NOW))
    assert _row(rows, "review route_alias_mismatch").ok is True


def test_reviews_outside_the_window_are_not_counted():
    jobs = _jobs()
    for job in jobs:
        job["ended_at"] = NOW - 7 * 3600
    assert slo.review_failure_counts(jobs, now=NOW)["finished"] == 0


def test_evaluate_is_one_table_and_the_cli_exit_follows_it():
    rows = slo.evaluate(_loops(), _lifecycle(), _jobs(), now=NOW)
    names = [r.name for r in rows]
    assert names[0] == "loops live" and "merge_ready in/out" in names and "review route_alias_mismatch" in names
    assert any(not r.ok for r in rows) and all(r.line().startswith(("OK  ", "RED ")) for r in rows)


# ---- merge_ready churn --------------------------------------------------------------------------------


def test_the_live_state_flaps_54_rows_an_hour_for_four_merges():
    row = slo.merge_ready_churn_row(_lifecycle(), 108)
    assert row is not None and row.ok is False and "flaps" in row.why, row


def test_a_lane_that_lands_what_leaves_is_not_churn():
    lc = _lifecycle()
    lc["merge_ready_drain"] = {"in_per_hour": [12] * 24, "out_per_hour": [12] * 24}
    assert slo.merge_ready_churn_row(lc, 12 * 24).ok is True


def test_churn_needs_the_lane_feed_and_stays_silent_without_it():
    assert slo.merge_ready_churn_row(_lifecycle(), None) is None
    assert slo.landed_24h(None) is None
    assert slo.landed_24h({"lanes": [{"counts": {"merged_24h": 3}}, {"counts": {"merged_24h": 5}}]}) == 8


def test_evaluate_adds_the_churn_row_when_it_has_the_lanes():
    lanes = {"lanes": [{"counts": {"merged_24h": 108}}]}
    rows = slo.evaluate(_loops(), _lifecycle(), _jobs(), now=NOW, lanes=lanes)
    assert any(r.name == "merge_ready churn" for r in rows)
