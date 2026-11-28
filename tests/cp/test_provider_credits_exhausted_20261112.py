"""A provider whose credit is spent is a retryable ROUTE fault, routed around (2026-11-12).

Live 09:18Z: 16 of the last 17 failures were ``build:zeroclaw`` rows claimed on
``zai-org/glm-5.3`` (the ``arcee`` ladder rung) that ended ``no_commits_author``
after the provider answered HTTP 402 Payment Required ("Insufficient credits ...
``billing.insufficient_credits``"). The zeroclaw daemon reports that to the loop
as "The selected model provider rejected the request", so those rows carry only
that sentence (``tests/cp/fixtures/provider_credits_20261112.json``: two of the
real rows). The worker line now writes ``failure_reason=provider_credits_exhausted``
with ``author_error_kind=insufficient_credits`` and names the provider; zoder's
direct review path prints the 402 body itself. Every shape is the same fact: the
route, not the author, failed, and the next attempt must not be claimed on that
model (``avoid_models``).
"""

from __future__ import annotations

import json
from pathlib import Path

from hive.cp import failure_classes as fc
from hive.cp import orphan_failures
from hive.workers import loop_outcome

FIXTURE = Path(__file__).parent / "fixtures" / "provider_credits_20261112.json"
JOBS: list[dict] = json.loads(FIXTURE.read_text())["jobs"]
BY_PREFIX = {job["id"][:13]: job for job in JOBS}
NOW = max(float(job["ended_at"]) for job in JOBS) + 2 * 3600.0
MODEL = "zai-org/glm-5.3"
REJECTED = "The selected model provider rejected the request. Check the provider configuration and request."
BODY_402 = (
    '{"error":{"message":"Insufficient credits. Required: 0.133411, available: 0.009869.",'
    '"type":"insufficient_quota","param":null,"code":"billing.insufficient_credits"}}'
)
REVIEW_402 = (
    "review incomplete: review chunk 1/1: reviewer zai-org/glm-5.3: provider HTTP 402 Payment Required: "
    '{"error":{"message":"Insufficient credits. Required: 0.100760, available: 0.009869.",'
    '"type":"insufficient_quota","param":null,"code":"billing.insufficient_credits"}}'
)


def real(prefix: str) -> dict:
    return json.loads(json.dumps(BY_PREFIX[prefix]))


def worker_row(reason: str, *, retry_count: int = 0, **result) -> dict:
    """A row as the worker line writes it after the fix (the fields the classifiers read)."""
    base = real("01a1cdd3-b36d")
    base["retry_count"] = retry_count
    base["result"].update({"failure_reason": reason, **result})
    base["result"]["error"] = f"{reason}: {result.get('error', base['result']['error'])}"
    return base


# --- the rows from before the worker fix: the daemon's sentence on a no_commits_author row ---------------


def test_the_real_rows_are_the_shape_of_the_incident():
    for job in JOBS:
        assert job["kind"] == "build:zeroclaw" and job["status"] == "failed"
        assert job["claimed_model"] == MODEL
        assert job["result"]["failure_reason"] == "no_commits_author"
        assert job["result"]["author_error"] == REJECTED
        assert job["result"]["loop_result"]["teardown"]["reason"] == "author_failed"
        assert job["result"]["commits"] == [] and job["result"]["total_cost"] == 0.0
        assert "author_error_kind" not in job["result"]  # the kind did not exist yet


def test_a_pre_fix_row_is_a_route_fault_resubmitted_away_from_the_model():
    row = real("01a1cdd3-b36d")  # retry 1/2: budget left
    assert orphan_failures.cause_of(row) == loop_outcome.PROVIDER_FAILED
    decision = orphan_failures.orphan_failure_decision(row, now=NOW)
    assert decision["action"] == orphan_failures.ACT_RESUBMIT
    assert decision["rule"] == "orphan_failure:provider_failed"
    assert decision["evidence"]["avoid_models"] == [MODEL]
    assert decision["evidence"]["route_change"] is True
    assert decision["failed_hosts"] == [orphan_failures.failed_host(row)]


def test_a_pre_fix_row_whose_budget_is_spent_is_asked_about_as_a_route_fault():
    row = real("01a1cdac-a180")  # retry 2/2: the submitter's budget is spent
    assert orphan_failures.cause_of(row) == loop_outcome.PROVIDER_FAILED
    decision = orphan_failures.orphan_failure_decision(row, now=NOW)
    assert decision["action"] == orphan_failures.ACT_ASK
    assert "retry budget spent" in decision["reason"]
    assert decision["evidence"]["loop_class"] == loop_outcome.PROVIDER_FAILED


def test_the_daemon_rejection_sentence_is_a_provider_failure_for_loop_outcome():
    res = {"commits": [], "finalizer": {"committed": False}}
    assert loop_outcome.proven_cause(res, f"last recorded reason: {REJECTED}".lower()) == loop_outcome.PROVIDER_FAILED
    assert loop_outcome.classify(real("01a1cdac-a180"), events_fetcher=lambda _id: None) == loop_outcome.PROVIDER_FAILED


# --- the worker line's new label and kinds -------------------------------------------------------------


def test_provider_credits_exhausted_is_a_class_in_both_classifiers():
    assert loop_outcome.PROVIDER_CREDITS_EXHAUSTED == "provider_credits_exhausted"
    assert loop_outcome.PROVIDER_CREDITS_EXHAUSTED in loop_outcome.PROVEN_CLASSES
    assert fc.PROVIDER_CREDITS_EXHAUSTED == "provider_credits_exhausted"
    assert fc.PROVIDER_CREDITS_EXHAUSTED in fc.FAILURE_CLASSES
    assert fc.STRUCTURED_REASONS["provider_credits_exhausted"] == fc.PROVIDER_CREDITS_EXHAUSTED
    assert (
        orphan_failures.WORKER_REASON_CLASSES["provider_credits_exhausted"] == loop_outcome.PROVIDER_CREDITS_EXHAUSTED
    )
    assert loop_outcome.PROVIDER_CREDITS_EXHAUSTED in orphan_failures.REQUEUE_CLASSES


def test_a_worker_labelled_row_is_resubmitted_on_another_route():
    row = worker_row(
        "provider_credits_exhausted",
        retry_count=1,
        author_error_kind="insufficient_credits",
        provider="arcee",
        author_model=MODEL,
        provider_credit_error=f"Custom API error (402 Payment Required): {BODY_402}",
        error=f"provider arcee (model {MODEL}) answered HTTP 402 Payment Required (Insufficient credits.)",
    )
    assert orphan_failures.cause_of(row) == loop_outcome.PROVIDER_CREDITS_EXHAUSTED
    decision = orphan_failures.orphan_failure_decision(row, now=NOW)
    assert decision["action"] == orphan_failures.ACT_RESUBMIT
    assert decision["rule"] == "orphan_failure:provider_credits_exhausted"
    assert decision["evidence"]["avoid_models"] == [MODEL]
    assert decision["evidence"]["route_change"] is True
    assert decision["evidence"]["doctor_verdict"] == "requeue"
    assert fc.classify(row) == fc.PROVIDER_CREDITS_EXHAUSTED
    remedy = fc.remedy(fc.failure_of(row))
    assert remedy.action == "retry_author" and remedy.tier == "automatic"
    assert "provider_credits_exhausted" in remedy.reason


def test_a_no_commits_author_row_with_the_insufficient_credits_kind_is_the_same_fact():
    row = worker_row("no_commits_author", retry_count=0, author_error_kind="insufficient_credits")
    assert orphan_failures.cause_of(row) == loop_outcome.PROVIDER_CREDITS_EXHAUSTED
    assert fc.classify(row) == fc.PROVIDER_CREDITS_EXHAUSTED
    decision = orphan_failures.orphan_failure_decision(row, now=NOW)
    assert decision["action"] == orphan_failures.ACT_RESUBMIT
    assert decision["evidence"]["avoid_models"] == [MODEL]
    # the daemon's sentence as a kind is a route fault too (the trace had no 402 for the run)
    rejected = worker_row("no_commits_author", retry_count=0, author_error_kind="provider_rejected")
    assert orphan_failures.cause_of(rejected) == loop_outcome.PROVIDER_FAILED
    assert orphan_failures.orphan_failure_decision(rejected, now=NOW)["evidence"]["avoid_models"] == [MODEL]


def test_the_review_paths_402_body_in_the_tail_is_credit_exhaustion_without_commits():
    row = real("01a1cdd3-b36d")
    row["result"]["failure_reason"] = "reviewer_unavailable"
    row["result"]["loop_result"]["teardown"]["reason"] = "reviewer_unavailable"
    row["result"]["author_error"] = ""
    row["result"]["error"] = f"exit code 20: {REVIEW_402}"
    assert loop_outcome.classify(row, events_fetcher=lambda _id: None) == loop_outcome.PROVIDER_CREDITS_EXHAUSTED
    assert loop_outcome.decide(loop_outcome.PROVIDER_CREDITS_EXHAUSTED, 0) == "requeue"
    assert (
        loop_outcome.decide(loop_outcome.PROVIDER_CREDITS_EXHAUSTED, loop_outcome.MAX_AUTO_REQUEUES) == "needs_review"
    )


def test_other_classes_are_unchanged():
    row = worker_row("no_commits_author", retry_count=0, author_error_kind="provider_failed")
    assert orphan_failures.cause_of(row) == loop_outcome.PROVIDER_FAILED
    assert fc.classify(row) == fc.NO_COMMITS_AUTHOR
    prose = worker_row("no_commits_author", retry_count=0, author_error="the author wrote prose instead of a diff")
    prose["result"].pop("author_error_kind", None)
    assert orphan_failures.cause_of(prose) == loop_outcome.AUTHOR_FAILED
    assert fc.remedy(fc.failure_of(worker_row("push_rejected"))).action == "redo_same_branch"
