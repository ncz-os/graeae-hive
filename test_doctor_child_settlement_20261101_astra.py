"""Finished report children are closed without discarding their evidence."""

import copy

import pytest

from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend


@pytest.fixture
def state():
    return DurableStateStore(MemoryBackend(), refresh_secs=0)


def child(kind="review:build:test", result=None):
    return {
        "id": "child",
        "parent_job_id": "parent",
        "kind": kind,
        "status": "needs-review",
        "result": result or {"verdict": {"verdict": "blocked", "head_sha": "a" * 40}},
    }


def run(row, state, calls, **kwargs):
    return dr.remediate_one(
        row,
        state=state,
        apply_fields=lambda *a: pytest.fail("must preserve result"),
        reclassify=lambda *a: calls.append(a) or (200, {"ok": [row["id"]]}),
        escalate=lambda *a: None,
        **kwargs,
    )


@pytest.mark.parametrize("kind", ["review:build:test", "triage:build:test"])
def test_finished_child_settles_once_and_preserves_result(state, kind):
    row = child(kind)
    before = copy.deepcopy(row)
    calls = []
    assert run(row, state, calls).status == dr.APPLIED
    assert calls[0][1] == "cancelled"
    assert "finished_child" in calls[0][2]
    assert row == before
    assert run(row, state, calls).status == dr.NO_CHANGE
    assert len(calls) == 1


def test_resolved_parent_settles_child_without_verdict(state):
    row = child(result={"tail": "unfinished prose"})
    calls = []
    parent = {"id": "parent", "kind": "build:test", "status": "done"}
    assert run(row, state, calls, job_lookup=lambda _: parent).status == dr.APPLIED


@pytest.mark.parametrize(
    "result", [{"verdict": "APPROVE"}, {"verdict": {"verdict": "nonsense"}}, {"tail": "VERDICT: APPROVE"}]
)
def test_no_settlement_from_prose_or_unknown_verdict(state, result):
    calls = []
    run(child(result=result), state, calls)
    assert not calls


@pytest.mark.parametrize("guard", ["dry_run", "disabled", "lane_b"])
def test_guards_do_not_settle(state, monkeypatch, guard):
    row = child()
    kwargs = {}
    if guard == "dry_run":
        kwargs["dry_run"] = True
    elif guard == "disabled":
        monkeypatch.setattr(dr, "REMEDIATE_ENABLED", False)
    else:
        row["project"] = "riskyeats"
        row["head_branch"] = "fix/example"
    calls = []
    run(row, state, calls, **kwargs)
    assert not calls


def test_refused_transition_does_not_mark_success(state):
    row = child()
    outcome = dr.remediate_one(
        row,
        state=state,
        apply_fields=lambda *a: None,
        reclassify=lambda *a: (200, {"ok": [], "skipped_conflict": ["child"]}),
        escalate=lambda *a: None,
    )
    assert outcome.status == dr.FAILED
    calls = []
    assert run(row, state, calls).status == dr.APPLIED


def test_settlement_sweep_cap_and_restart():
    backend = MemoryBackend()
    state = DurableStateStore(backend, refresh_secs=0)
    rows = [child(), {**child(), "id": "second"}]
    calls = []
    kwargs = dict(
        apply_fields=lambda *a: pytest.fail("must preserve result"),
        reclassify=lambda *a: calls.append(a) or (200, {"ok": [a[0]]}),
        escalate=lambda *a: None,
        max_per_sweep=1,
    )
    assert dr.sweep(rows, state=state, **kwargs)["applied"] == 1
    restarted = DurableStateStore(backend, refresh_secs=0)
    assert dr.sweep(rows, state=restarted, **kwargs)["applied"] == 1
    assert [c[0] for c in calls] == ["child", "second"]


def test_lane_b_parent_prevents_settlement(state):
    calls = []
    parent = {"id": "parent", "status": "done", "project": "riskyeats", "head_branch": "fix/test"}
    assert run(child(), state, calls, job_lookup=lambda _: parent).status == dr.SKIPPED
    assert not calls


def test_structured_nested_review_evidence_settles(state):
    # Shape of 69de2e7f-c5cb-4e07-a369-caa858f1314b in the captured child rows.
    row = child(result={"review_evidence": {"verdict": {"verdict": "request-changes", "head_sha": "a" * 40}}})
    assert run(row, state, []).status == dr.APPLIED


def test_global_dry_run_reaches_remediation(monkeypatch, state):
    from hive.workers import doctor

    monkeypatch.setattr(doctor, "STATE", state)
    monkeypatch.setattr(doctor, "DRY_RUN", True)
    monkeypatch.setattr(dr, "DRY_RUN", False)
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(doctor, "fetch_remediable_rows", lambda: [])
    monkeypatch.setattr(doctor.review_queue, "load_roster", lambda: [{"id": "test"}])
    monkeypatch.setattr(doctor, "_review_route_health", lambda: None)
    seen = []
    monkeypatch.setattr(dr, "sweep", lambda *a, **kw: seen.append(kw["dry_run"]) or {})
    monkeypatch.setattr(doctor, "run_continuation_sweep", lambda *a, **kw: {})
    # The sweep's summary broadcast is a bus write: never from a test.
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **kw: None)
    doctor.run_remediation_sweep(dry_run=False)
    assert seen == [True]


def test_a_missing_parent_settles_the_finished_child(state):
    """2026-11-02 fail-closed orphan rule: a 404 parent settles, record kept.

    This used to assert ``NO_CHANGE`` / ``finished_child_parent_unknown``: the
    row stayed in triage forever. A parent that does not exist will never read
    the child, so the child leaves the queue with its report intact."""
    row = child()
    before = copy.deepcopy(row)
    calls = []
    out = run(row, state, calls, job_lookup=lambda _: None)
    assert out.status == dr.APPLIED, out
    assert calls[0][1] == "cancelled"
    assert "missing" in calls[0][2]
    assert row == before, "the report record must be kept"


def test_rejected_settlement_writes_are_bounded(state):
    calls = []

    def refuse(*args):
        calls.append(args)
        return 200, {"ok": [], "skipped_conflict": ["child"]}

    for _ in range(dr.MAX_AUTO_REMEDIATIONS + 2):
        dr.remediate_one(
            child(), state=state, apply_fields=lambda *a: None, reclassify=refuse, escalate=lambda *a: None
        )
    assert len(calls) == dr.MAX_AUTO_REMEDIATIONS


def test_a_child_with_no_verdict_and_a_missing_parent_is_settled_anyway(state):
    """2026-11-02: a 404 parent settles even a verdict-less child, record kept.

    The old Muse guard stopped the unknown-parent SHORTCUT masking eligibility.
    The orphan rule is not that shortcut: it is grounded in the parent being
    gone, and no reachable parent exists to read this row ever again."""
    row = child(result={"tail": "prose only, no structured verdict"})
    before = copy.deepcopy(row)
    calls = []
    out = run(row, state, calls, job_lookup=lambda _id: None)
    assert out is not None and out.status == dr.APPLIED, out
    assert len(calls) == 1 and calls[0][1] == "cancelled"
    assert row == before


def test_an_unreadable_parent_lookup_still_reports_unknown(state):
    """The other half of the rule: a bus ERROR is not a 404 and settles nothing."""

    def broken(_id):
        raise RuntimeError("bus down")

    calls = []
    out = run(child(), state, calls, job_lookup=broken)
    assert not calls
    assert out is not None and out.reason == "finished_child_parent_unknown"


def test_a_malformed_review_state_never_raises_in_the_in_flight_guard():
    from hive.workers import doctor

    for bad in ("oops", ["x"], 7, True):
        job = {"id": "01a1b000-0000-7000-8000-000000000001", "kind": "build:zeroclaw", "status": "needs-review"}
        result = {"auto_review_job_id": "01a1b000-0000-7000-8000-0000000000aa", "review_state": bad}
        assert doctor._in_flight_review_job_id(job, result) == "01a1b000-0000-7000-8000-0000000000aa"
