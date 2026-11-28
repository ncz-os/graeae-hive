"""A FAILED review job is settled by the doctor, never left in triage (2026-11-03).

Live 2026-11-03: review jobs the doctor dispatched (``review:build:zeroclaw*``)
ended ``failed`` -- ``loop_unresolved``, ``review_unprovable``,
``delivery_integrity_check_failed`` -- and the remediation sweep answered every
one ``healthy_row`` / ``no_change``. They sat in the failed queue for about an
hour until the operator cancelled two by hand. A failed review job carries no
author work: its subject (the build row in ``needs-review``) is what matters,
and the subject is re-reviewed through the review queue.

The rule pinned here:

* the subject is still WAITING on this review job (its ``review_job_id``, an
  unconsumed ``auto_review_job_id`` or its strong review): the review queue
  owns it -- it records the failure and schedules the retry on its own pass --
  so the sweep leaves it, under a reason that says so (never ``healthy_row``);
* the subject is in ``needs-review`` with review-queue budget left, or its
  review already resolved on this job's verdict: the failed job is cancelled
  through the existing admin reclassify, with a reason that names its
  ``failure_reason``, the evidence logged and kept in the durable marker;
* the subject has NO other review path (parked for its owner, or the subject
  itself failed): never cancelled -- recorded ``needs_human``, escalated once;
* never a non-review row, never a lane-B row or a child of a lane-B parent,
  never while the parent lookup is unreadable; dry-run and the remediate
  switch honoured; bounded by the per-sweep cap and idempotent.
"""

from __future__ import annotations

import os

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import pytest

from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

NOW = 1_793_710_000.0
PARENT = "01a1a037-fd76-7325-9e03-53b81498e859"
CHILD = "01a1a0fb-9474-7960-b535-6729a3b7d622"
HEAD = "cdefc425e4aef9b2b2edec35758e39506cc03bf3"
DOCTOR = "urn:agent:doctor:pythia:56ddb3ff-1654-43cb-a959-37092b3c7275"


@pytest.fixture
def state():
    return DurableStateStore(MemoryBackend(), refresh_secs=0)


def failed_review(
    *, jid: str = CHILD, failure: str = "delivery_integrity_check_failed", verdict: str = "approve", **kw
):
    """The live 2026-11-03 shape: a doctor-dispatched review job that ended failed."""
    result = {
        "failure_reason": failure,
        "error": f"failed: {failure}",
        "exit_code": 0,
        "pushed": True,
        "commits": ["68df0ac94c38de3bf5692c60682c453e4a3b5e73"],
        "reviewer": {"model": "cerberus-reviewer", "models": ["cerberus-reviewer"], "verdict": verdict},
        "review_evidence": {
            "reviewers": [{"model": "cerberus-reviewer", "verdict": verdict, "ok": True}],
            "reviewer_model": "cerberus-reviewer",
        },
    }
    row = {
        "id": jid,
        "parent_job_id": PARENT,
        "kind": "review:build:zeroclaw-20261103",
        "status": "failed",
        "submitter_urn": DOCTOR,
        "repo": "graeae-hive",
        "project": "graeae-hive",
        "head_branch": "hv/ty-eligibility-20261102",
        "base_branch": "deploy/integrate-20261017",
        "retry_count": 2,
        "max_retries": 2,
        "ended_at": NOW - 3600,
        "result": result,
    }
    row.update(kw)
    return row


def review_state(**over):
    state = {
        "state": "awaiting_review",
        "author": "qwen38",
        "author_family": "alibaba",
        "tried": [{"model_id": "cerberus-reviewer", "family": "openai", "failure": "review_failed", "at": NOW - 900}],
        "attempt": 2,
        "max_attempts": 3,
        "review_job_id": None,
        "next_attempt_at": NOW + 600,
        "last_failure": "review_failed",
        "updated_at": NOW - 900,
    }
    state.update(over)
    return state


def subject(status: str = "needs-review", rs: dict | None = None, **extra):
    result = {"head_sha": HEAD, "commits": [HEAD]}
    if rs is not None:
        result["review_state"] = rs
    result.update(extra.pop("result_extra", {}))
    return {
        "id": PARENT,
        "kind": "build:zeroclaw",
        "status": status,
        "project": "graeae-hive",
        "repo": "graeae-hive",
        "head_branch": "hv/ty-eligibility-20261102",
        "result": result,
        **extra,
    }


def run(row, state, calls, parent_row, escalations=None, **kwargs):
    """``remediate_one`` with recording side effects and a stub parent lookup."""

    def lookup(_jid):
        if callable(parent_row):
            return parent_row(_jid)
        return parent_row

    return dr.remediate_one(
        row,
        state=state,
        apply_fields=lambda *a: pytest.fail("a failed review job is never field-patched by this rule"),
        reclassify=lambda *a: calls.append(a) or (200, {"ok": [a[0]]}),
        escalate=lambda job, why: (escalations if escalations is not None else []).append((job["id"], why)),
        job_lookup=lookup,
        now=NOW,
        **kwargs,
    )


def cancels(calls):
    return [c for c in calls if c[1] == "cancelled"]


# ── settled: the subject keeps a review path ────────────────────────────────


@pytest.mark.parametrize("failure", ["delivery_integrity_check_failed", "loop_unresolved", "review_unprovable"])
def test_a_failed_review_whose_subject_has_queue_budget_is_cancelled(state, failure):
    """The live 01a1a05c case: the queue already moved on and retries the subject."""
    calls = []
    row = failed_review(failure=failure)
    before = {k: v for k, v in row.items()}
    outcome = run(row, state, calls, subject(rs=review_state()))
    assert outcome.status == dr.APPLIED, outcome
    assert len(cancels(calls)) == 1 and len(calls) == 1, calls
    jid, move, reason, override, _why = calls[0]
    assert jid == CHILD and move == "cancelled" and override is False
    assert failure in reason, reason
    assert PARENT in reason, reason
    assert row == before, "the failed review record must be kept, never rewritten"


def test_the_existing_infrastructure_retry_keeps_precedence(state):
    """``reviewer_unavailable`` is an infrastructure cause: the existing retry
    logic requeues the review job (as before this rule), it is never cancelled."""
    calls, patched = [], []
    outcome = dr.remediate_one(
        failed_review(failure="reviewer_unavailable"),
        state=state,
        apply_fields=lambda *a: patched.append(a) or (200, {}),
        reclassify=lambda *a: calls.append(a) or (200, {"ok": [a[0]]}),
        escalate=lambda *a: None,
        job_lookup=lambda _jid: subject(rs=review_state()),
        now=NOW,
    )
    assert outcome.cause == dr.INFRA_RETRIES, outcome
    assert cancels(calls) == [] and [c[1] for c in calls] == ["queued"], calls


def test_the_failure_reason_list_is_named_when_there_is_no_single_reason(state):
    calls = []
    row = failed_review()
    row["result"].pop("failure_reason")
    row["result"]["failure_reasons"] = ["review_unprovable"]
    outcome = run(row, state, calls, subject(rs=review_state()))
    assert outcome.status == dr.APPLIED
    assert "review_unprovable" in calls[0][2]


def test_the_evidence_is_logged_and_kept_in_the_durable_marker(state):
    calls = []
    outcome = run(failed_review(), state, calls, subject(rs=review_state()))
    evidence = outcome.changes.get("failed_review_evidence")
    assert evidence, outcome
    assert evidence["failure_reason"] == "delivery_integrity_check_failed"
    assert evidence["parent_job_id"] == PARENT and evidence["parent_status"] == "needs-review"
    assert evidence["review_path"]
    assert '"failed_review_evidence"' in outcome.as_log()
    marked = state.value(f"{dr._KEY_MARK}:failed_review:{CHILD}", None)
    assert isinstance(marked, dict) and marked.get("evidence") == evidence


def test_a_failed_review_whose_verdict_the_subject_already_consumed_is_cancelled(state):
    """The live 01a1a120 case: the subject recorded this job's request for changes."""
    calls = []
    rs = review_state(
        request_changes={"reviewers": ["nvidia/nemotron-3-ultra-550b-a55b"], "review_job_id": CHILD, "at": NOW - 60}
    )
    row = failed_review(failure="loop_unresolved", verdict="request_changes")
    outcome = run(row, state, calls, subject(rs=rs))
    assert outcome.status == dr.APPLIED, outcome
    assert len(cancels(calls)) == 1
    assert "loop_unresolved" in calls[0][2]


def test_a_settled_failed_review_is_idempotent_across_sweeps_and_restarts():
    backend = MemoryBackend()
    calls = []
    row = failed_review()
    parent_row = subject(rs=review_state())
    assert run(row, DurableStateStore(backend, refresh_secs=0), calls, parent_row).status == dr.APPLIED
    assert run(row, DurableStateStore(backend, refresh_secs=0), calls, parent_row).status == dr.NO_CHANGE
    assert len(calls) == 1


def test_the_settle_is_bounded_per_sweep():
    rows = [failed_review(jid=f"01a1a0fb-9474-7960-b535-{n:012d}") for n in range(4)]
    calls = []
    summary = dr.sweep(
        rows,
        state=DurableStateStore(MemoryBackend(), refresh_secs=0),
        apply_fields=lambda *a: pytest.fail("never field-patched"),
        reclassify=lambda *a: calls.append(a) or (200, {"ok": [a[0]]}),
        escalate=lambda *a: None,
        job_lookup=lambda _jid: subject(rs=review_state()),
        now=NOW,
        max_per_sweep=2,
    )
    assert summary[dr.APPLIED] == 2, summary
    assert len(cancels(calls)) == 2


def test_a_refused_reclassify_is_a_failure_not_a_settle(state):
    calls = []
    outcome = dr.remediate_one(
        failed_review(),
        state=state,
        apply_fields=lambda *a: pytest.fail("never field-patched"),
        reclassify=lambda *a: calls.append(a) or (200, {"ok": [], "refused": [{"id": a[0], "reason": "status"}]}),
        escalate=lambda *a: None,
        job_lookup=lambda _jid: subject(rs=review_state()),
        now=NOW,
    )
    assert outcome.status == dr.FAILED, outcome
    assert state.value(f"{dr._KEY_MARK}:failed_review:{CHILD}", None) is None


# ── left alone: the review queue owns it, or nothing proves a path ──────────


@pytest.mark.parametrize(
    "parent_row",
    [
        subject(rs=review_state(review_job_id=CHILD)),
        subject(rs=review_state(), result_extra={"auto_review_job_id": CHILD}),
        subject(rs=review_state(strong_review={"job_id": CHILD})),
    ],
    ids=["review_job_id", "unconsumed_auto_review", "strong_review"],
)
def test_a_failed_review_the_subject_still_waits_on_is_left_to_the_review_queue(state, parent_row):
    calls = []
    outcome = run(failed_review(), state, calls, parent_row)
    assert calls == [], outcome
    assert outcome.status == dr.NO_CHANGE
    assert outcome.reason != "healthy_row" and "review_queue" in outcome.reason, outcome


def test_an_exhausted_subject_not_yet_rearmed_or_parked_is_left_to_the_queue(state):
    calls = []
    outcome = run(failed_review(), state, calls, subject(rs=review_state(attempt=3, max_attempts=3)))
    assert calls == [] and outcome.status == dr.NO_CHANGE, outcome
    assert outcome.reason != "healthy_row"


def test_a_subject_not_yet_adopted_by_the_queue_is_left(state):
    calls = []
    outcome = run(failed_review(), state, calls, subject(rs=None))
    assert calls == [] and outcome.status != dr.APPLIED, outcome


def test_an_unconsumed_request_for_changes_over_a_resolved_subject_is_left(state):
    """Another review resolved the subject; this job's objection was never read."""
    calls = []
    rs = review_state(approved={"reviewers": ["muse-spark-1.3"], "review_job_id": "01a1a0ff-other", "at": NOW})
    outcome = run(failed_review(verdict="request_changes"), state, calls, subject(rs=rs))
    assert cancels(calls) == [], outcome


@pytest.mark.parametrize("parent_status", ["queued", "offered", "claimed", "running"])
def test_a_failed_review_of_a_subject_being_reworked_is_never_settled(state, parent_status):
    calls = []
    outcome = run(failed_review(), state, calls, subject(status=parent_status, rs=review_state()))
    assert calls == [] and outcome.status != dr.APPLIED, outcome


def test_an_unreadable_parent_settles_nothing(state):
    def broken(_jid):
        raise RuntimeError("bus down")

    calls = []
    outcome = run(failed_review(), state, calls, broken)
    assert calls == [] and outcome.status != dr.APPLIED


# ── no other review path: needs_human, never cancelled ──────────────────────


@pytest.mark.parametrize(
    "parent_row",
    [
        subject(rs=review_state(attempt=3, parked_reason="attempts_exhausted_owner_wait")),
        subject(rs=review_state(attempt=0, parked_reason="no_cross_family_reviewer")),
        subject(status="failed", rs=review_state()),
        subject(status="dead-letter", rs=None),
    ],
    ids=["exhausted_owner_wait", "no_cross_family_reviewer", "subject_failed", "subject_dead_letter"],
)
def test_a_failed_review_with_no_other_review_path_is_needs_human(state, parent_row):
    calls, escalations = [], []
    outcome = run(failed_review(), state, calls, parent_row, escalations)
    assert cancels(calls) == [], outcome
    assert outcome.status == dr.NEEDS_HUMAN, outcome
    assert len(escalations) == 1 and escalations[0][0] == CHILD
    assert "delivery_integrity_check_failed" in escalations[0][1]
    again = run(failed_review(), state, calls, parent_row, escalations)
    assert again.status == dr.NO_CHANGE and len(escalations) == 1, "escalated once, not every sweep"


def test_needs_human_in_dry_run_does_not_escalate(state):
    escalations = []
    parent_row = subject(rs=review_state(parked_reason="attempts_exhausted_owner_wait"))
    outcome = run(failed_review(), state, [], parent_row, escalations, dry_run=True)
    assert escalations == [] and outcome.status != dr.APPLIED


# ── guards ──────────────────────────────────────────────────────────────────


def test_a_non_review_failed_row_is_never_cancelled_by_this_rule(state):
    calls = []
    row = failed_review(kind="build:zeroclaw")
    outcome = run(row, state, calls, subject(rs=review_state()))
    assert cancels(calls) == [], outcome
    assert "failed_review" not in (outcome.reason or "")


def test_a_needs_review_review_job_is_not_this_rule(state):
    calls = []
    outcome = run(failed_review(status="needs-review"), state, calls, subject(rs=review_state()))
    assert "failed_review" not in (outcome.reason or ""), outcome


def test_a_lane_b_review_job_is_never_touched(state):
    calls = []
    outcome = run(failed_review(project="riskyeats"), state, calls, subject(rs=review_state()))
    assert calls == [] and outcome.status == dr.SKIPPED


def test_the_rule_itself_refuses_a_lane_b_review_job(state):
    """The rule's own guard, not only its caller's."""
    calls = []
    outcome = dr._settle_failed_review(
        failed_review(project="riskyeats"),
        state=state,
        reclassify=lambda *a: calls.append(a) or (200, {"ok": [a[0]]}),
        escalate=lambda *a: pytest.fail("never escalated"),
        job_lookup=lambda _jid: subject(rs=review_state()),
        now=NOW,
        dry_run=False,
    )
    assert calls == [] and outcome is not None and outcome.status == dr.SKIPPED


def test_a_review_job_of_a_lane_b_parent_is_never_touched(state):
    calls = []
    outcome = run(failed_review(), state, calls, subject(rs=review_state(), project="riskyeats"))
    assert calls == [] and outcome.status == dr.SKIPPED


@pytest.mark.parametrize("switch", ["dry_run", "env_dry_run", "disabled", "rule_off"])
def test_the_doctor_switches_are_honoured(state, monkeypatch, switch):
    kwargs = {}
    if switch == "dry_run":
        kwargs["dry_run"] = True
    elif switch == "env_dry_run":
        monkeypatch.setattr(dr, "DRY_RUN", True)
    elif switch == "disabled":
        monkeypatch.setattr(dr, "REMEDIATE_ENABLED", False)
    else:
        monkeypatch.setattr(dr, "SETTLE_FAILED_REVIEWS", False)
    calls = []
    outcome = run(failed_review(), state, calls, subject(rs=review_state()), **kwargs)
    assert cancels(calls) == [], outcome
    if switch in ("dry_run", "env_dry_run"):
        assert outcome.status == dr.DRY_WOULD_APPLY
        assert "delivery_integrity_check_failed" in outcome.reason


def test_without_a_lookup_this_rule_never_acts(state):
    """No lookup wired: nothing proves the subject's state, so the rule stays out
    (the older finished-child rule keeps its own behaviour)."""
    calls = []
    outcome = dr.remediate_one(
        failed_review(),
        state=state,
        apply_fields=lambda *a: (200, {}),
        reclassify=lambda *a: calls.append(a) or (200, {"ok": [a[0]]}),
        escalate=lambda *a: None,
        now=NOW,
    )
    assert "failed_review" not in (outcome.reason or ""), outcome
