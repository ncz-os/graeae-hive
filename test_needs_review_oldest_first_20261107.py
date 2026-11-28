"""Every needs-review row is swept oldest-first within the per-sweep cap (operator 2026-11-07).

Live 2026-11-07 00:18 ET: the triage board said "doctor has not swept it yet" on rows a day old
(freebuff/fb25-20261029 01a1af13-3a61, FB78-20261031-r2 01a1af43-5de0, FB132 01a1af43-6223, ...). The bus lists
``GET /v1/jobs?status=needs-review`` NEWEST first, and ``fetch_needs_review_jobs`` handed that order straight to
the scenario sweep, whose mutating actions are capped per sweep (``HIVE_DOCTOR_SCENARIOS_MAX_PER_SWEEP``, 5) and
the stuck-row escalation (``NEEDS_REVIEW_ESCALATE_MAX_PER_SWEEP``): with more actionable rows than the cap, the
newest rows took every slot on every sweep and the oldest never reached the front.

The listing is now sorted oldest-first in ONE place, so every consumer (review queue, report, escalation,
scenario sweep, review follow-up) spends its cap on the longest-waiting rows first.
"""

from __future__ import annotations

import json

from hive.workers import doctor

NOW = 1_800_000_000.0
N_ROWS = 65


def _uuid7(at: float, n: int) -> str:
    ms = format(int(at * 1000), "012x")
    return f"{ms[:8]}-{ms[8:]}-7000-8000-{n:012d}"


def _row(n: int) -> dict:
    """Row ``n`` was created ``n`` minutes before the newest one (row 0 is the newest)."""
    at = NOW - n * 60
    return {
        "id": _uuid7(at, n),
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "graeae-hive",
        "project": "graeae-hive",
        "head_branch": f"hv/row-{n}",
        "base_branch": "deploy/integrate-20261017",
        "claimed_model": "deepseek-flash",
        "retry_count": 0,
        "max_retries": 2,
        "started_at": at,
        "result": {
            "head_sha": "a" * 40,
            "commits": ["a" * 40],
            "remote_verified": True,
            "failure_reason": "reviewer_unavailable",
            "reviewer_error": "503 endpoint busy",
        },
    }


def _listing() -> list[dict]:
    # the bus order: newest first
    return [_row(n) for n in range(N_ROWS)]


def test_the_listing_is_handed_over_oldest_first(monkeypatch):
    rows = _listing()
    monkeypatch.setattr(doctor, "_http", lambda method, path, **kw: (200, {"jobs": rows, "total": len(rows)}))
    got = doctor.fetch_needs_review_jobs()
    assert len(got) == N_ROWS
    assert [r["id"] for r in got] == [r["id"] for r in reversed(rows)]


def test_the_age_key_resolves_through_the_module_not_a_local_helper(monkeypatch):
    """The sort key reads ``doctor_closure.row_started_at``, so that sibling must be bound in the module.

    Review of the refresh merge (2026-11-07) reported this line as an undefined ``doctor_closure``
    reference (NameError). It is not: :mod:`hive.workers.doctor` imports the sibling in its
    ``from hive.workers import (...)`` block. Pinned here because the failure mode -- a listing that
    raises instead of sorting -- would show up as an unswept backlog, not as a bad order.
    """
    assert doctor.doctor_closure.row_started_at(_listing()[0]) is not None
    rows = _listing()
    monkeypatch.setattr(doctor, "_http", lambda method, path, **kw: (200, {"jobs": rows, "total": len(rows)}))
    # a NameError would escape here rather than the assertion: the whole call path must resolve
    assert [r["id"] for r in doctor.fetch_needs_review_jobs()] == [r["id"] for r in reversed(rows)]


def test_uuid4_rows_fall_back_to_their_start_time(monkeypatch):
    rows = [
        {"id": "ffffffff-0000-4000-8000-000000000001", "status": "needs-review", "started_at": NOW},
        {"id": "00000000-0000-4000-8000-000000000002", "status": "needs-review", "started_at": NOW - 7200},
    ]
    monkeypatch.setattr(doctor, "_http", lambda method, path, **kw: (200, {"jobs": rows}))
    assert [r["id"][-1] for r in doctor.fetch_needs_review_jobs()] == ["2", "1"]


def test_a_replayed_backlog_of_65_rows_is_swept_oldest_first_within_the_cap(monkeypatch):
    """65 actionable (S1 requeue) rows, cap 5: sweep k acts on rows 5k..5k+4 counted from the OLDEST, and
    after ceil(65/5) = 13 sweeps every row has been acted on exactly once."""
    rows = _listing()
    acted: list[str] = []
    monkeypatch.setenv("HIVE_DOCTOR_SCENARIOS", "1")
    monkeypatch.setenv("HIVE_DOCTOR_SCENARIOS_DRY_RUN", "0")
    monkeypatch.setenv("HIVE_DOCTOR_SCENARIOS_MAX_PER_SWEEP", "5")
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor, "_http", lambda method, path, **kw: (200, {"jobs": rows, "total": len(rows)}))
    monkeypatch.setattr(doctor, "_scenario_children", lambda job: [])
    monkeypatch.setattr(
        doctor,
        "_scenario_facts",
        lambda job: {
            "branch_head": "a" * 40,
            "branch_exists": True,
            "head_on_ref": True,
            "reviewed_head_on_ref": True,
            "is_ancestor_of_head": True,
            "branch_equals_branch_head": True,
            "branch_merged": False,
            "result_head_exists": True,
            "conflict": False,
        },
    )
    monkeypatch.setattr(doctor, "_served_models", lambda: None)
    monkeypatch.setattr(doctor, "_persist_triage_attempt", lambda decision, row: True)
    monkeypatch.setattr(
        doctor,
        "_resubmit_job_once",
        lambda job, fields, note: acted.append(str(job.get("id"))) or {"stdout": "resubmitted"},
    )
    oldest_first = [r["id"] for r in reversed(rows)]
    sweeps = 0
    while len(acted) < N_ROWS and sweeps < 20:
        before = len(acted)
        summary = doctor.run_scenario_sweep(dry_run=False)
        sweeps += 1
        assert summary["rows"] == N_ROWS  # the whole listing is classified every sweep
        assert len(acted) - before == 5 or len(acted) == N_ROWS
        assert acted == oldest_first[: len(acted)], "the cap must drain the oldest rows first"
    assert sweeps == 13
    assert sorted(acted) == sorted(oldest_first) and len(set(acted)) == N_ROWS
    assert all(json.dumps(r["result"]["triage"]) for r in rows)  # every row carries its sweep marker


# ── the board reads the sweep markers the doctor DOES write ──────────────
#
# Live 2026-11-07: the doctor runs with HIVE_DOCTOR_REMEDIATE=0, so the closure (the only writer of
# result.doctor_next) never runs and 20 of 20 needs-review rows had no doctor_next. The board read "no
# doctor_next" as "doctor has not swept it yet", although the scenario sweep had written result.triage on 11
# of them (S1 requeue, S6 escalate) and the review queue result.review_state on 5.


def _board(result: dict) -> dict:
    from hive.core import triage_view as tv

    row = {"id": _uuid7(NOW - 86400, 1), "status": "needs-review", "kind": "build:zeroclaw", "result": result}
    return tv.classify(row, now=NOW)


def test_a_scenario_escalation_is_an_owner_wait_not_unswept():
    t = _board(
        {
            "triage": {
                "scenario": "S6",
                "action": "escalate",
                "owner": "review-protocol-owner",
                "next_action": "S6 escalate: review child pushed to the author's branch (owner: review-protocol-owner)",
            }
        }
    )
    assert t["state"] != "unswept"
    assert t["category"] == "owner_wait" and t["state"] == "scenario_S6"
    assert "S6 escalate" in t["why"]


def test_a_scenario_requeue_reads_as_the_doctors_next_step():
    t = _board(
        {"triage": {"scenario": "S1", "action": "requeue", "next_action": "S1 requeue: reviewer could not answer"}}
    )
    assert (t["category"], t["state"]) == ("new", "scenario_S1")
    assert "requeue" in t["sub"]


def test_a_review_queue_row_reads_as_awaiting_review():
    t = _board(
        {"review_state": {"state": "awaiting_review", "attempt": 0, "max_attempts": 3, "last_failure": "review_busy"}}
    )
    assert (t["category"], t["state"]) == ("new", "awaiting_review")
    assert "review_busy" in t["sub"]


def test_a_row_with_no_marker_at_all_is_still_unswept():
    t = _board({"failure_reason": "loop_unresolved_work_rescued"})
    assert (t["category"], t["state"]) == ("new", "unswept")
