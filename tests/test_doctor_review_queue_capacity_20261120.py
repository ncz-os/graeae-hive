"""INBOX item 56 (cycle 126): pin the review-queue CAPACITY-backpressure contract.

Live sweep 2026-11-20: 53 needs-review rows sit in ``awaiting_review`` with
``attempt: 0`` and ``next_attempt_at`` hours overdue (up to ~8h), last_failure
``review_busy``. This looks like a stuck retry, but it is the INTENDED capacity
backpressure in ``doctor.process_awaiting_review_row`` (hive/workers/doctor.py,
the ``return "capacity", state, None`` branch): when a cross-family reviewer
EXISTS but every route is at its concurrency cap, the row waits UNCHANGED for the
next sweep and costs NO attempt -- only a row with no cross-family reviewer at
all is parked (and spends an attempt). The doctor therefore correctly stays quiet
(``review_queue_stuck_owned``: attempts remain => the queue owns the row, operator
rule 2026-10-31) and the real bottleneck is reviewer saturation (Lane B), not a
worker/doctor defect.

The existing write-back characterisation (tests/cp/test_review_writeback_20261111.py)
covers approved / request_changes / retry / rearm / exhausted / refusals, but NOT
the capacity branch. These tests pin it so a future change cannot silently turn
capacity waiting into attempt-spending parks (which would exhaust the budget and
page owners for rows that are merely waiting for a busy reviewer to free up).

Test-only: no runtime change. The mutation proof (break the capacity branch to
spend an attempt -> these tests fail) is recorded in the cycle evidence.
"""

from __future__ import annotations

import json

import pytest

from hive import review_queue
from hive.core import doctor_core
from hive.workers import doctor, doctor_remediation

NOW = 1_795_158_000.0
HEAD = "d3d61ca0e34d45bc19c77cfa36bb5f961124b2e9"
PARENT = "01a1f713-3507-7000-8000-000000000000"
ROUTE = {"id": "cerberus-direct", "model_id": "cerberus-reviewer", "family": "openai"}


def _parent(**state_overrides) -> dict:
    state = {
        "state": "awaiting_review",
        "author": "qwen38",
        "author_family": "alibaba",
        "tried": [
            {"model_id": "cerberus-reviewer", "family": "openai", "failure": "review_busy", "at": NOW - 9000}
        ],
        "attempt": 0,
        "max_attempts": 3,
        "next_attempt_at": NOW - 100.0,  # backoff elapsed: the sweep may pick a route
        "last_failure": "review_busy",
        "review_job_id": None,  # no child in flight
        "updated_at": NOW - 8000.0,
    }
    state.update(state_overrides)
    return {
        "id": PARENT,
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/adr-d-dsh4-20261107",
        "base_branch": "deploy/integrate-20261017",
        "claimed_model": "qwen38",
        "updated_at": NOW - 7200.0,
        "result": {
            "head_sha": HEAD,
            "remote_sha": HEAD,
            "remote_verified": True,
            "pushed": True,
            "failure_reason": "reviewer_unavailable",
            "models": {"author": "qwen38", "reviewers": []},
            "review_state": state,
        },
    }


@pytest.fixture
def oracle(monkeypatch):
    """Run process_awaiting_review_row with bus writes captured (no HTTP/broadcast)."""
    patched: list[dict] = []
    children: list[dict] = []

    def _http(method, path, body=None, **_kw):
        assert method == "PATCH", (method, path)
        patched.append({"path": path, "body": json.loads(json.dumps(body))})
        return 200, {}

    monkeypatch.setattr(doctor, "_http", _http)
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **k: None)
    monkeypatch.setattr(doctor, "_needs_review_child_review_jobs", lambda job: list(children))
    monkeypatch.setattr(doctor, "_review_child_exists", lambda jid: any(c["id"] == jid for c in children))
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor_remediation, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(doctor, "REVIEW_REARM_MAX", 2)
    monkeypatch.setattr(doctor_core, "REVIEW_REARM_MAX", 2)

    def run(parent, *, now=NOW, load=None, pick=None):
        patched.clear()
        if pick is not None:
            monkeypatch.setattr(doctor, "_pick_routes", pick)
        outcome, state, verdict = doctor.process_awaiting_review_row(
            dict(parent), now=now, health={"ok": True}, load=load or (lambda _route: 99), roster=[ROUTE]
        )
        return outcome, state, verdict, list(patched)

    return run


def _saturated_pick(author, job, roster, health, load, co_authors, *, lane=review_queue.LANE_BULK):
    """A reviewer EXISTS (zero-load probe finds one) but every route is capped."""
    if load("probe") == 0:
        return [dict(ROUTE)]
    return []


def _no_reviewer_pick(author, job, roster, health, load, co_authors, *, lane=review_queue.LANE_BULK):
    """No cross-family reviewer exists at all (even the zero-load probe finds none)."""
    return []


def test_capacity_full_costs_no_attempt_and_writes_nothing(oracle):
    parent = _parent()
    before = json.loads(json.dumps(parent["result"]["review_state"]))
    outcome, state, verdict, patched = oracle(parent, pick=_saturated_pick)
    assert outcome == "capacity", (outcome, state)
    assert verdict is None
    assert patched == [], "a capacity wait must not write the row"
    # The state is returned unchanged: no attempt spent, no park, backoff preserved.
    assert state["attempt"] == before["attempt"] == 0
    assert state.get("parked_reason") is None
    assert state["next_attempt_at"] == before["next_attempt_at"]
    assert state["last_failure"] == "review_busy"


def test_capacity_wait_survives_repeated_sweeps_without_spending_attempts(oracle):
    parent = _parent()
    for offset in (0.0, 3600.0, 7200.0):  # three sweeps, hours apart, all past backoff
        outcome, state, _verdict, patched = oracle(parent, now=NOW + offset, pick=_saturated_pick)
        assert outcome == "capacity", (offset, outcome)
        assert state["attempt"] == 0, "capacity waiting must never spend the attempt budget"
        assert patched == []


def test_no_cross_family_reviewer_parks_and_spends_an_attempt(oracle):
    parent = _parent()
    outcome, state, _verdict, patched = oracle(parent, pick=_no_reviewer_pick)
    assert outcome == "parked", (outcome, state)
    assert state["attempt"] == 1, "a genuine park ages the row toward the owner"
    assert state["parked_reason"] == "no_cross_family_reviewer"
    assert len(patched) == 1, "a park writes the new state"


def test_backoff_not_elapsed_defers_without_touching_state(oracle):
    parent = _parent(next_attempt_at=NOW + 500.0)  # still inside the backoff window
    before = json.loads(json.dumps(parent["result"]["review_state"]))
    outcome, state, _verdict, patched = oracle(parent, pick=_saturated_pick)
    assert outcome == "deferred", (outcome, state)
    assert patched == []
    assert state["attempt"] == before["attempt"] == 0
    assert state["next_attempt_at"] == before["next_attempt_at"]
