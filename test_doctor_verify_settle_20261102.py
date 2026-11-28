"""A verify child the bus stamped needs-review IS a valid verifier record (2026-11-02).

Live evidence 2026-11-02 03:15Z on the bus: 7 ``verify:build:zeroclaw`` jobs
(verifier hydra, runner hive-verifier) all landed ``needs-review`` with
``failure_reason completion_evidence_missing`` and ``returncode`` 1 or -1. The
bus's commit gate files a commitless ``verify:`` row that way -- a verdict
about the BUS's evidence contract, not about the merged tree -- so the row is
the doctor's own child, not work waiting for a human.

Two defects followed from reading that status as a verdict:

1. ``read_verify_result`` refused a record whose bus status was anything but
   ``done``/``failed``, and refused any negative returncode. The verifier's
   ``-1`` is "could not verify", which ``suite_gate`` already reads as NOT
   clean, so it is a readable record and never a reason to drop the evidence.
   The pass/fail verdict must come from the record's own fields ONLY -- never
   from the bus status, and never from ``result.failure_reason``.
2. A finished verify child stayed in the triage queue: nothing settled it out,
   and ``remediate_one`` skipped it before its kind was judged, so it counted
   as a pending row on every sweep and the gate never became readable.

The fix: a readable record is accepted on ANY settled status (a verdict is
taken from its own ``returncode``/``summary``/``import_preflight``); a record
that is still unreadable (no ``runner`` field) keeps its bounded
re-requests and its ONE escalation; and a finished verify child the doctor has
read is settled through the SAME ``_settle_finished_child`` admin reclassify
path review children use -- cancelled, with a reason, keeping the record.
"""

# ruff: noqa: F811 -- `state` is an imported pytest fixture used as a parameter

from __future__ import annotations

import os

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import pytest

from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend
from test_doctor_continuation_rounds_20261101 import (  # noqa: F401 -- table_only is an autouse fixture
    NOW,
    TIP,
    table_only,
    work_row,
)
from test_doctor_gates_provider_20261101 import (  # noqa: F401, F811 -- state is a fixture
    BASE,
    REPO,
    Gated,
    state,
    strong,
    verify_job,
    verify_result,
)

#: The bus's stamp on a commitless ``verify:`` row (hive/bus/routers/jobs.py:
#: ``kind_requires_commit`` -> ``needs-review`` + ``completion_evidence_missing``).
BUS_STAMP = "completion_evidence_missing"

VERIFY_JOB_ID = "01a1d000-0000-7000-8000-000000000007"


def stamped(result: dict, *, status: str = "needs-review", jid: str = VERIFY_JOB_ID) -> dict:
    """The live shape: the verifier's own result, stamped by the bus.

    ``base_branch`` is the row's HEAD branch (the verifier clones it) and the
    merge base rides the job's ``comment``, exactly as :func:`dr.verify_spec`
    submits it."""
    return {
        **verify_job({**result, "failure_reason": BUS_STAMP}, status=status, jid=jid),
        "parent_job_id": work_row()["id"],
        "base_branch": "hv/fo-merge-pass-20261031",
        "comment": f"{dr.VERIFY_BASE_MARK}{BASE}",
    }


@pytest.fixture
def memory_state():
    return DurableStateStore(MemoryBackend(), refresh_secs=0)


def run_remediate(row, state, calls, **kwargs):
    """``remediate_one`` bound to recording side effects (and the real lookup)."""
    return dr.remediate_one(
        row,
        state=state,
        apply_fields=lambda *a: pytest.fail("a verify child must never be field-patched"),
        reclassify=lambda *a: calls.append(a) or (200, {"ok": [row["id"]]}),
        escalate=lambda *a: None,
        **kwargs,
    )


# ── 1a. the reader: the record's own fields, never the bus status ───────────


@pytest.mark.parametrize("status", ["needs-review", "done", "failed"])
def test_a_verifier_record_stamped_by_the_bus_is_still_a_valid_record(status):
    rec = dr.read_verify_result(stamped(verify_result()), repo=REPO, base=BASE, tip=TIP)
    assert rec is not None, status
    assert rec["suite"]["clean"] is True
    assert rec["import_preflight"]["clean"] is True
    assert rec["job_id"] == VERIFY_JOB_ID


@pytest.mark.parametrize("code", [-1, 1])
def test_a_non_zero_verifier_verdict_is_a_valid_RECORD_that_is_not_clean(code):
    """-1 ("could not verify") and 1 ("tests failed") are verdicts, not silence."""
    job = stamped({**verify_result(), "returncode": code, "summary": "3 failed, 809 passed"}, status="needs-review")
    rec = dr.read_verify_result(job, repo=REPO, base=BASE, tip=TIP)
    assert rec is not None
    assert rec["suite"]["clean"] is False, "a non-zero returncode is never clean"
    assert dr.green_blocker({"verdict": "approve", "strong": True, "gates": rec}) == dr.SUITE_NOT_CLEAN


def test_the_bus_failure_reason_never_decides_the_verdict():
    """Same result, two bus stamps: the gates are IDENTICAL."""
    plain = dr.read_verify_result(stamped(verify_result(), status="done"), repo=REPO, base=BASE, tip=TIP)
    stamped_bus = dr.read_verify_result(stamped(verify_result()), repo=REPO, base=BASE, tip=TIP)
    assert plain is not None and stamped_bus is not None
    assert (plain["suite"], plain["import_preflight"]) == (stamped_bus["suite"], stamped_bus["import_preflight"])


@pytest.mark.parametrize(
    "result",
    [
        {k: v for k, v in verify_result().items() if k != "runner"},
        {**verify_result(), "runner": "zeroclaw"},
        {"tail": "READ-ONLY verification ... returncode ...", "failure_reason": BUS_STAMP},
    ],
)
def test_a_genuinely_unreadable_record_is_still_refused_whatever_the_status(result):
    """No runner field is no verifier record: the bounded retries must survive."""
    for status in ("needs-review", "done", "failed"):
        assert dr.read_verify_result(stamped(result, status=status), repo=REPO, base=BASE, tip=TIP) is None, status


def test_the_provider_ingests_a_stamped_needs_review_record(memory_state):
    """The live 2026-11-02 shape read end to end: bus stamp in, clean gates out."""
    row = work_row()
    job = stamped(verify_result())
    memory_state.set_value(dr.verify_marker_key(row["id"], TIP), {"job_id": job["id"], "at": NOW}, ttl=dr.MARK_TTL_SEC)
    provider = dr.GateProvider(memory_state, job_lookup=lambda jid: job if jid == job["id"] else None)
    gates = provider.for_row(row, TIP)
    assert gates is not None and gates["suite"]["clean"] is True
    assert dr.gate_record(memory_state, repo=REPO, base=BASE, tip=TIP) is not None


# ── 1b. the sweep: the stamped record turns the row GREEN ───────────────────


def _finish(g: Gated, n: int, result=None, status="needs-review") -> str:
    jid = f"01a1d000-0000-7000-8000-{n:012d}"
    g.jobs[jid] = verify_job(verify_result() if result is None else result, status=status, jid=jid)
    return jid


def test_a_stamped_verify_record_can_turn_the_row_green(state):
    """Live 2026-11-02: the record was right there and the row could never go green."""
    row = work_row()
    g = Gated(state, strong(row))
    g.sweep([row])
    assert len(g.verifies) == 1
    _finish(g, 1, result={**verify_result(), "failure_reason": BUS_STAMP})
    summary = g.sweep([row])
    assert summary.get(dr.GREEN) == 1, summary
    assert len(g.mergeable) == 1 and g.escalated == []
    # And the gates were not re-asked: the record was read, not dropped.
    assert len(g.verifies) == 1


def test_a_stamped_record_with_a_failing_suite_is_read_and_never_re_requested(state):
    """A verdict of "not clean" is evidence: re-asking cannot change it."""
    row = work_row()
    g = Gated(state, strong(row))
    g.sweep([row])
    _finish(g, 1, result={**verify_result(returncode=1, summary="3 failed, 809 passed"), "failure_reason": BUS_STAMP})
    for _ in range(3):
        g.sweep([row])
        assert len(g.verifies) == 1, "a readable record is never re-requested"
    # The dirty verdict becomes a BLOCKING finding (the fix path), never an
    # "unreadable" escalation.
    assert not [why for _jid, why in g.escalated if "no valid verifier record" in why]
    rec = dr.gate_record(state, repo=REPO, base=BASE, tip=TIP)
    assert rec is not None and rec["suite"]["clean"] is False


def test_an_unreadable_verify_child_still_escalates_once_under_the_cap(state):
    """Task item 2, unchanged by the fix: no runner field -> bounded, then ONCE."""
    row = work_row()
    g = Gated(state, strong(row))
    g.sweep([row])
    for n in (1, 2, 3):
        _finish(g, n, result={"tail": "no json here", "failure_reason": BUS_STAMP})
        g.sweep([row])
    assert len(g.verifies) == 3, "1 request + VERIFY_UNREADABLE_RETRIES re-requests"
    assert len(g.escalated) == 1
    for _ in range(3):
        assert g.sweep([row]).get(dr.VERIFY_UNREADABLE) == 1
    assert len(g.verifies) == 3 and len(g.escalated) == 1
    assert dr.gate_record(state, repo=REPO, base=BASE, tip=TIP) is None
    assert g.mergeable == []


# ── 1c. settlement: a read verify child leaves the triage queue ─────────────


def test_a_read_verify_child_is_settled_out_of_the_queue(memory_state):
    """Same ``_settle_finished_child`` path as review children: reclassify cancelled."""
    row = stamped(verify_result())
    calls = []
    outcome = run_remediate(row, memory_state, calls)
    assert outcome.status == dr.APPLIED, outcome
    assert len(calls) == 1
    jid, status, reason, _override, _why = calls[0]
    assert jid == VERIFY_JOB_ID and status == "cancelled"
    assert "verify" in reason and "record" in reason


def test_settling_a_verify_child_keeps_its_record(memory_state):
    """The event is a status move, never a result rewrite: the evidence stays."""
    row = stamped(verify_result())
    before = {k: v for k, v in row.items()}
    calls = []
    assert run_remediate(row, memory_state, calls).status == dr.APPLIED
    assert row == before, "the verify record must survive settlement"
    # And the gates are still readable afterwards.
    assert dr.read_verify_result(row, repo=REPO, base=BASE, tip=TIP) is not None


def test_settlement_is_idempotent_across_sweeps_and_restarts():
    backend = MemoryBackend()
    state = DurableStateStore(backend, refresh_secs=0)
    row = stamped(verify_result())
    calls = []
    assert run_remediate(row, state, calls).status == dr.APPLIED
    assert run_remediate(row, state, calls).status == dr.NO_CHANGE
    restarted = DurableStateStore(backend, refresh_secs=0)
    assert run_remediate(row, restarted, calls).status == dr.NO_CHANGE
    assert len(calls) == 1


@pytest.mark.parametrize("guard", ["dry_run", "disabled"])
def test_verify_settlement_honours_the_guards(memory_state, monkeypatch, guard):
    row = stamped(verify_result())
    kwargs = {}
    if guard == "dry_run":
        kwargs["dry_run"] = True
    else:
        monkeypatch.setattr(dr, "REMEDIATE_ENABLED", False)
    calls = []
    run_remediate(row, memory_state, calls, **kwargs)
    assert calls == []


def test_an_unreadable_verify_child_is_not_settled(memory_state):
    """No runner field means the record was never read: the retries must run."""
    row = stamped({"tail": "no json here"})
    calls = []
    outcome = run_remediate(row, memory_state, calls)
    assert outcome.status != dr.APPLIED and calls == []


@pytest.mark.parametrize("status", ["queued", "claimed", "running"])
def test_a_running_verify_child_is_never_settled(memory_state, status):
    row = stamped(verify_result(), status=status)
    calls = []
    assert run_remediate(row, memory_state, calls).status != dr.APPLIED
    assert calls == []


def test_a_verify_child_never_reaches_the_review_hand_over(memory_state):
    """A verify row is gate EVIDENCE: it is never reviewed, never continued."""
    row = stamped(verify_result())
    calls = []
    outcome = run_remediate(row, memory_state, calls)
    assert outcome.cause != dr.REVIEW_JOB
    assert outcome.status == dr.APPLIED


def test_the_settled_verify_child_is_no_longer_a_pending_triage_row(memory_state):
    """The whole point: after the doctor read it, the sweep counts one action, not a row."""
    row = stamped(verify_result())
    calls = []
    summary = dr.sweep(
        [row],
        state=memory_state,
        apply_fields=lambda *a: pytest.fail("a verify child must never be field-patched"),
        reclassify=lambda *a: calls.append(a) or (200, {"ok": ["x" if a[0] == "x" else a[0]]}),
        escalate=lambda *a: None,
        now=NOW,
    )
    assert summary.get(dr.APPLIED) == 1, summary
    assert len(calls) == 1 and calls[0][1] == "cancelled"


def test_the_merge_base_is_the_spec_and_the_comment_is_only_a_fallback():
    """The spec's ``base`` wins over the comment marker, and the spec is JSON.

    The spec line is ``VERIFY_SPEC {...}`` and JSON contains spaces, so the
    spec is NOT a whitespace token: a token-split reader fails to decode it and
    silently falls through to the comment, which would key the settlement's
    re-read by the wrong base (live 2026-11-02: the row's merge base was read
    from the comment when the spec disagreed)."""
    spec = f'VERIFY_SPEC {{"repo": "repo/x", "head_branch": "hv/x", "base": "deploy/b", "tip": "{TIP}"}}'
    same = {"kind": "verify:build:zeroclaw", "description": spec, "comment": dr.VERIFY_BASE_MARK + "main"}
    assert dr.verify_job_base(same) == "deploy/b"
    # A comment-only row (an old or hand-made spec row) still resolves.
    only_comment = {
        "kind": "verify:build:zeroclaw",
        "description": "no spec here",
        "comment": dr.VERIFY_BASE_MARK + "main",
    }
    assert dr.verify_job_base(only_comment) == "main"
    # Nothing readable is "", never a guess.
    assert dr.verify_job_base({}) == ""
    assert dr.verify_job_base({"description": "VERIFY_SPEC {not json}"}) == ""
