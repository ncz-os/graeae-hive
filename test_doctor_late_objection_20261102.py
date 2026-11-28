"""A later strong objection revokes an earlier approval and restarts the fix path (round-12 review, 2026-11-02).

Two gaps the closure's withdrawal left open:

* the continuation grind still preferred the OLDER approve (``best_review``
  returns nothing while any approve exists) and its once-per-head GREEN marker
  stopped it re-evaluating, so a row marked ``changes_requested`` got no fix;
* the orphan settle treated a parent "resolved" by an approval as finished
  and cancelled a review child that finished LATER with a request for
  changes, before the closure could read it.
"""

from __future__ import annotations

import os

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend
from test_doctor_continuation_rounds_20261101 import continuation_row, table_only  # noqa: F401 -- autouse fixture
from test_doctor_grind_until_green_20261101 import Loop, approve_by, rc_with


def state():
    return DurableStateStore(MemoryBackend(), refresh_secs=0.0)


def test_a_newer_strong_objection_starts_a_fix_instead_of_green():
    row = continuation_row(1)
    approve = approve_by(row, "muse-spark-1.3")
    approve["ended_at"] = 1000.0
    objection = rc_with(row, "high", model="deepseek-flash")
    objection["ended_at"] = 2000.0
    fake = Loop({row["id"]: [approve, objection]})
    s = state()
    summary = fake.sweep([row], s)
    assert summary.get(dr.GREEN) is None, summary
    assert summary.get(dr.APPLIED) == 1 and ":fix:" in fake.specs[0]["idempotency_key"]


def test_an_approve_after_the_objection_still_turns_green():
    """The alternating-reviewer rule is unchanged."""
    row = continuation_row(1)
    objection = rc_with(row, "high", model="deepseek-flash")
    objection["ended_at"] = 1000.0
    approve = approve_by(row, "muse-spark-1.3")
    approve["ended_at"] = 2000.0
    fake = Loop({row["id"]: [objection, approve]})
    summary = fake.sweep([row], state())
    assert summary.get(dr.GREEN) == 1, summary


def _late_rc_child(parent_id):
    return {
        "id": "01a19e55-0000-7000-8000-000000000001",
        "kind": "review:build:zeroclaw-20261102",
        "status": "needs-review",
        "parent_job_id": parent_id,
        "claimed_model": "gpt-6-luna",
        "result": {
            "head_sha": "1" * 40,
            "reviewer": {"model": "gpt-6-luna", "models": ["gpt-6-luna"], "verdict": "request_changes"},
            "verdict": {"verdict": "request_changes", "head": "1" * 40},
        },
    }


def _run(child, parent):
    calls = []
    out = dr.remediate_one(
        child,
        state=state(),
        apply_fields=lambda *a: (200, {}),
        reclassify=lambda *a: calls.append(a) or (200, {"ok": [child["id"]]}),
        escalate=lambda *a: None,
        job_lookup=lambda _j: parent,
    )
    return out, calls


def test_a_late_objection_of_a_live_resolved_parent_is_not_cancelled():
    parent = {
        "id": "01a19e50-0000-7000-8000-000000000001",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "result": {"review_state": {"state": "awaiting_review", "approved": {"reviewers": ["muse-spark-1.3"]}}},
    }
    _out, calls = _run(_late_rc_child(parent["id"]), parent)
    assert [c for c in calls if c[1] == "cancelled"] == []


def test_a_late_objection_of_a_done_parent_is_still_settled():
    parent = {"id": "01a19e50-0000-7000-8000-000000000002", "kind": "build:zeroclaw", "status": "done", "result": {}}
    _out, calls = _run(_late_rc_child(parent["id"]), parent)
    assert calls and calls[0][1] == "cancelled"
