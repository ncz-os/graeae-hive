"""Gap 5 (doctor autonomy round 2): an empty delivery waited on its author for ever.

Live 2026-11-02, rows 01a19d43-0e2d (graeae-hive gh-codex-per-job-model-rebase)
and 01a19d03-1a89 (ncz-screensavers bh-telemetry-overlay, finalizer
``too_many_files``) sat in needs-review with ``doctor_next.owner = author`` and
every sweep logged ``empty_delivery ... already_fixed``. Two faults:

1. The empty-delivery plan has NO field change while the retry budget is not
   spent, and ``_fields_unchanged`` read a change-free plan as "the row is
   already in needs-review", i.e. already fixed -- so a needs-review empty row
   was never requeued at all. The plan's move is to ``queued``.
2. The idempotency key was (row, cause, head): an empty rerun has the SAME head
   (head == base), so a second empty run read as already fixed for 30 days.

Wanted: requeue automatically, at most ``MAX_AUTO_REMEDIATIONS`` times, then
park with owner=operator and the failure in doctor_next.
"""

from __future__ import annotations

import pytest

from hive.workers import doctor_closure as dc
from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

BASE_SHA = "8c750d76f3778f30597715b72f840a9f27948f37"
NOW = 1793644000.0


@pytest.fixture(autouse=True)
def enabled(monkeypatch):
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(dr, "DRY_RUN", False)


@pytest.fixture
def state():
    return DurableStateStore(MemoryBackend(), refresh_secs=0.0)


def live_row(started_at=1793640000.0, **over):
    """The live shape of 01a19d43-0e2d (trimmed)."""
    row = {
        "id": "01a19d43-0e2d-7968-bf13-ad158baa857b",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "graeae-hive",
        "project": "graeae-hive",
        "head_branch": "hv/gh-codex-per-job-model-rebase-20261031",
        "base_branch": "deploy/integrate-20261017",
        "max_retries": 2,
        "retry_count": 0,
        "started_at": started_at,
        "claimed_model": "MiniMax-M3",
        "result": {
            "failure_reason": "loop_unresolved",
            "error": "no commits on top of base 8c750d76f377; exit code 1",
            "head_sha": BASE_SHA,
            "base_sha": BASE_SHA,
            "commits": [],
            "files_changed": [],
            "remote_verified": True,
            "finalizer": {"status": "nothing_to_commit", "committed": False, "pushed": False},
        },
    }
    row.update(over)
    return row


def run(row, state, calls, now=NOW):
    def reclassify(jid, status, reason, override, override_reason):
        calls.append((jid, status, reason))
        return 200, {"ok": [jid]}

    return dr.remediate_one(
        row,
        state=state,
        apply_fields=lambda jid, changes, reason: (200, {}),
        reclassify=reclassify,
        escalate=lambda job, why: calls.append((job["id"], "escalated", why)),
        now=now,
    )


def test_a_needs_review_empty_delivery_is_requeued(state):
    calls = []
    outcome = run(live_row(), state, calls)
    assert outcome.status == dr.APPLIED, outcome
    assert calls and calls[0][1] == "queued"


def test_a_second_empty_run_on_the_same_head_is_requeued_again_then_parked(state):
    calls = []
    assert run(live_row(started_at=1793640000.0), state, calls).status == dr.APPLIED
    # the same listing read again: idempotent
    assert run(live_row(started_at=1793640000.0), state, calls, now=NOW + 60).status == dr.NO_CHANGE
    # the rerun delivered nothing again (same head, a new run)
    assert run(live_row(started_at=1793643000.0), state, calls, now=NOW + 3600).status == dr.APPLIED
    third = run(live_row(started_at=1793646000.0), state, calls, now=NOW + 7200)
    assert third.status == dr.ESCALATED  # the cap: never an infinite requeue
    assert [c[1] for c in calls].count("queued") == dr.MAX_AUTO_REMEDIATIONS


def test_after_the_cap_doctor_next_names_the_operator_and_the_failure(state):
    row = live_row(result={**live_row()["result"], "finalizer": {"status": "too_many_files"}})
    for _ in range(dr.MAX_AUTO_REMEDIATIONS):
        dr.record_attempt(state, row["id"], at=NOW)
    nxt = dc.doctor_next_for(row, {"empty_requeues": dr.attempts(state, row["id"])})
    assert nxt["owner"] == dc.OWNER_OPERATOR
    assert nxt["reason"] == "empty_delivery_exhausted"
    assert "too_many_files" in nxt["action"]


def test_before_the_cap_the_doctor_owns_the_requeue(state):
    nxt = dc.doctor_next_for(live_row(), {"empty_requeues": 1})
    assert nxt["owner"] == dc.OWNER_DOCTOR and nxt["reason"] == "empty_delivery"


def test_a_status_only_needs_review_plan_is_still_idempotent():
    """The old rule is kept where it was right: a plan that MOVES to needs-review."""
    plan = dr.Plan(cause=dr.Cause(dr.WAITING_REVIEW, "x"), changes={}, requeue=False, reason="r", detail="d")
    assert dr._fields_unchanged({"status": "needs-review"}, plan) is True
    requeue = dr.Plan(cause=dr.Cause(dr.EMPTY_DELIVERY, "x"), changes={}, requeue=True, reason="r", detail="d")
    assert dr._fields_unchanged({"status": "needs-review"}, requeue) is False
