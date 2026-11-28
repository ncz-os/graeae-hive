"""Finished verify children of a purged or settled parent leave triage (live 2026-11-02).

Five ``verify:build:zeroclaw`` rows (01a19bb9-89a9, 01a19bb8-7aba,
01a19a07-4968, 01a19a05-3276, 01a19a00-5ec7) sat in needs-review forever:
their parents (01a19b59-c827, 01a19873-1871) had been PURGED (404), and the
verify record could not be read for the exact tip, so the settle path ("only a
READ record settles") never fired and nothing else would ever read them. A
record nobody can ask for again is settled with the record kept; one whose
parent is still open keeps its bounded re-requests.
"""

from __future__ import annotations

import pytest

from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

PARENT = "01a19b59-c827-7000-8000-000000000001"


def unreadable_verify(**over):
    row = {
        "id": "01a19bb9-89a9-7000-8000-000000000001",
        "kind": "verify:build:zeroclaw",
        "status": "needs-review",
        "project": "graeae-hive",
        "repo": "graeae-hive",
        "parent_job_id": PARENT,
        "base_branch": "hv/gh-doctor-verify-settle-r2-20261031",
        "comment": f"{dr.VERIFY_BASE_MARK}deploy/integrate-20261017",
        "result": {"tail": "no json here", "failure_reason": "completion_evidence_missing", "tip": "a" * 40},
    }
    row.update(over)
    return row


@pytest.fixture
def state():
    return DurableStateStore(MemoryBackend(), refresh_secs=0)


def run(row, state, lookup):
    calls = []
    out = dr.remediate_one(
        row,
        state=state,
        apply_fields=lambda *a: pytest.fail("never field-patched"),
        reclassify=lambda *a: calls.append(a) or (200, {"ok": [row["id"]]}),
        escalate=lambda *a: None,
        job_lookup=lookup,
    )
    return out, calls


def test_an_unreadable_verify_child_of_a_purged_parent_is_settled(state):
    out, calls = run(unreadable_verify(), state, lambda _j: None)
    assert out.status == dr.APPLIED
    assert calls[0][1] == "cancelled" and "missing" in calls[0][2] and "never readable" in calls[0][2]


@pytest.mark.parametrize("status", ["cancelled", "done"])
def test_an_unreadable_verify_child_of_a_settled_parent_is_settled(state, status):
    out, calls = run(unreadable_verify(), state, lambda _j: {"id": PARENT, "status": status})
    assert out.status == dr.APPLIED and calls[0][1] == "cancelled"


def test_an_unreadable_verify_child_of_an_open_parent_keeps_its_retries(state):
    out, calls = run(unreadable_verify(), state, lambda _j: {"id": PARENT, "status": "needs-review"})
    assert calls == []


def test_an_unreadable_parent_lookup_settles_nothing(state):
    def boom(_j):
        raise RuntimeError("bus down")

    out, calls = run(unreadable_verify(), state, boom)
    assert calls == []


def test_a_lane_b_parent_is_never_touched(state):
    out, calls = run(unreadable_verify(), state, lambda _j: {"id": PARENT, "status": "done", "project": "riskyeats"})
    assert calls == []
