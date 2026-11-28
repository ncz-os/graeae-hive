"""Failed rows are classified by the cause their result proves, not by the loop's label (2026-11-11).

Characterised against the 64 ``status=failed`` rows of the bus on 2026-11-11
(``tests/cp/fixtures/failed_backlog_20261111.json``): 40 rows labelled
``reviewer_unavailable`` whose tails said the author's model provider failed (or
was unreachable, or refused the context), the finalizer could not commit, or
the review diff was over zoder's limit. ``loop_outcome`` read them as
``author_failed`` or ``empty_diff`` and nothing ever acted on them. The worker
line now also writes the cause as a structured ``failure_reason``; the record
is read first, the tail is the fallback for the rows written before it.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from hive.cp import failure_classes as fc
from hive.cp import orphan_failures
from hive.workers import loop_outcome

FIXTURE = Path(__file__).parent / "fixtures" / "failed_backlog_20261111.json"
JOBS: list[dict] = json.loads(FIXTURE.read_text())["jobs"]


def job(prefix: str) -> dict:
    hits = [j for j in JOBS if j["id"].startswith(prefix)]
    assert len(hits) == 1, f"{prefix}: {len(hits)} rows"
    return hits[0]


def test_the_backlog_has_the_measured_shape():
    assert len(JOBS) == 64
    labels = {}
    for j in JOBS:
        labels[j["result"].get("failure_reason")] = labels.get(j["result"].get("failure_reason"), 0) + 1
    assert labels["reviewer_unavailable"] == 41
    assert sum(1 for j in JOBS if j.get("parent_job_id")) >= 23 + 10


@pytest.mark.parametrize(
    ("prefix", "expected"),
    [
        ("01a1cc65-3aba", loop_outcome.PROVIDER_FAILED),  # "The selected model provider failed"
        ("01a1cc3a-f6d1", loop_outcome.PROVIDER_FAILED),  # "returned a server error"
        ("01a1cc1f-3f69", loop_outcome.PROVIDER_FAILED),  # "Cannot reach the model provider"
        ("01a1cc7a-b732", loop_outcome.PROVIDER_FAILED),  # "exceeds the selected model's context window"
        ("01a1cc8f-5c31", loop_outcome.PROVIDER_FAILED),  # reviewer model configured on multiple engine agents
        ("01a1cc61-aa68", loop_outcome.FINALIZER_ERROR),  # finalizer=finalizer_error (secret_content skipped)
        ("01a1cc15-a2d4", loop_outcome.REVIEW_TOO_LARGE),  # review diff is 894527 bytes, above the limit
        ("01a1cc67-d46f", loop_outcome.REVIEWER_UNAVAILABLE),  # reviewer request timeout: a real reviewer fault
        ("01a1cbda-eeca", loop_outcome.REVIEWER_UNAVAILABLE),  # review diff truncated during acquisition
    ],
)
def test_a_reviewer_unavailable_label_is_classified_by_what_the_tail_proves(prefix, expected):
    row = job(prefix)
    assert row["result"]["failure_reason"] == "reviewer_unavailable"
    assert loop_outcome.classify(row, events_fetcher=lambda _job_id: None) == expected
    assert orphan_failures.cause_of(row) == expected


def test_no_labelled_row_whose_tail_names_the_provider_is_read_as_empty_diff():
    """The bug: 'no commits on top of base' in the error made every such row ``empty_diff`` (parked for ever)."""
    provider = [
        j
        for j in JOBS
        if j["result"].get("failure_reason") == "reviewer_unavailable"
        and loop_outcome._PROVIDER_FAILED_RE.search(j["result"].get("tail") or "")
    ]
    assert len(provider) >= 25
    for j in provider:
        assert loop_outcome.classify(j, events_fetcher=lambda _job_id: None) == loop_outcome.PROVIDER_FAILED, j["id"]


def test_a_genuine_empty_diff_still_reads_as_empty_diff():
    row = {
        "id": "e1",
        "kind": "build:zeroclaw",
        "status": "failed",
        "result": {
            "error": "no commits on top of base abc; exit code 20",
            "commits": [],
            "loop_result": {"teardown": {"reason": "reviewer_unavailable"}},
        },
    }
    assert loop_outcome.classify(row, events_fetcher=lambda _job_id: None) == loop_outcome.EMPTY_DIFF


def test_a_daemon_fault_needs_no_author_outcome_and_a_zero_cost():
    text = 'exit code 50: session cancel not confirmed; daemon did not acknowledge session/cancel "total_cost_usd": 0.0'
    fault = {"id": "d1", "kind": "build:zeroclaw", "status": "failed", "result": {"error": text, "commits": []}}
    assert loop_outcome.classify(fault, events_fetcher=lambda _job_id: None) == loop_outcome.DAEMON_FAULT
    spent = {**fault, "result": {**fault["result"], "error": text.replace("0.0", "0.42")}}
    assert loop_outcome.classify(spent, events_fetcher=lambda _job_id: None) != loop_outcome.DAEMON_FAULT
    delivered = {**fault, "result": {**fault["result"], "error": text + " finalizer=committed_pushed"}}
    assert loop_outcome.classify(delivered, events_fetcher=lambda _job_id: None) != loop_outcome.DAEMON_FAULT


def test_push_rejected_needs_commits_to_push():
    """A no-commit run whose tail mentions a rejected push had nothing to push: not push_rejected."""
    text = "error: failed to push some refs; ! [rejected] hv/x -> hv/x (fetch first)"
    with_commits = {
        "id": "p1",
        "kind": "build:zeroclaw",
        "status": "failed",
        "result": {"error": text, "commits": ["a" * 40]},
    }
    assert loop_outcome.classify(with_commits, events_fetcher=lambda _job_id: None) == loop_outcome.PUSH_REJECTED
    without = {"id": "p2", "kind": "build:zeroclaw", "status": "failed", "result": {"error": text, "commits": []}}
    assert loop_outcome.classify(without, events_fetcher=lambda _job_id: None) != loop_outcome.PUSH_REJECTED


def test_the_proven_classes_decide_like_the_doctor_table():
    for cls in (loop_outcome.PROVIDER_FAILED, loop_outcome.DAEMON_FAULT):
        assert loop_outcome.decide(cls, 0) == "requeue"
        assert loop_outcome.decide(cls, loop_outcome.MAX_AUTO_REQUEUES) == "needs_review"
    for cls in (loop_outcome.FINALIZER_ERROR, loop_outcome.PUSH_REJECTED, loop_outcome.REVIEW_TOO_LARGE):
        assert loop_outcome.decide(cls, 0) == "needs_review"


CLEANUP_TAIL = 'session cancel not confirmed; daemon did not acknowledge session/cancel "total_cost_usd": 0.0'


def _worker_row(reason: str, **result) -> dict:
    return {
        "id": "w1",
        "kind": "build:zeroclaw",
        "status": "failed",
        "repo": "graeae-hive",
        "retry_count": 0,
        "max_retries": 2,
        "result": {"failure_reason": reason, "error": f"{reason}; {CLEANUP_TAIL}", "tail": CLEANUP_TAIL, **result},
    }


@pytest.mark.parametrize(
    ("reason", "extra", "stage_class", "alert_class"),
    [
        (
            "no_commits_author",
            {"author_error_kind": "provider_failed"},
            loop_outcome.PROVIDER_FAILED,
            fc.NO_COMMITS_AUTHOR,
        ),
        (
            "no_commits_author",
            {"author_error_kind": "context_window"},
            loop_outcome.PROVIDER_FAILED,
            fc.NO_COMMITS_AUTHOR,
        ),
        (
            "no_commits_author",
            {"author_error_kind": "rate_limited"},
            loop_outcome.PROVIDER_FAILED,
            fc.NO_COMMITS_AUTHOR,
        ),
        ("no_commits_author", {}, loop_outcome.AUTHOR_FAILED, fc.NO_COMMITS_AUTHOR),
        (
            "finalizer_error",
            {"command": "git commit", "stderr": "hook refused"},
            loop_outcome.FINALIZER_ERROR,
            fc.FINALIZER_ERROR,
        ),
        ("push_rejected", {}, loop_outcome.PUSH_REJECTED, fc.PUSH_REJECTED),
        ("zoder_daemon_fault", {}, loop_outcome.DAEMON_FAULT, fc.ZODER_DAEMON_FAULT),
        ("review_diff_too_large", {}, loop_outcome.REVIEW_TOO_LARGE, fc.REVIEW_DIFF_TOO_LARGE),
    ],
)
def test_a_structured_worker_reason_is_read_before_the_tail(reason, extra, stage_class, alert_class):
    """The tail carries zoder's cleanup chatter ("cancel not confirmed"): the record names the cause."""
    row = _worker_row(reason, **extra)
    assert orphan_failures.cause_of(row) == stage_class
    assert fc.classify(row) == alert_class
    assert fc.classify(row) != fc.SESSION_CANCEL_UNCONFIRMED


def test_the_structured_reasons_have_bounded_remedies():
    def remedy(cls, attempts=0):
        return fc.remedy(fc.Failure("w1", "build:zeroclaw", "failed", cls, cls), attempts=attempts)

    assert remedy(fc.FINALIZER_ERROR).action == "retry_once"
    assert remedy(fc.FINALIZER_ERROR, 1).action == "needs_human"
    assert remedy(fc.PUSH_REJECTED).action == "redo_same_branch"
    assert remedy(fc.PUSH_REJECTED, 1).action == "needs_human"
    assert remedy(fc.ZODER_DAEMON_FAULT).action == "requeue_elsewhere"
    assert remedy(fc.REVIEW_DIFF_TOO_LARGE).action == "needs_human"
    assert set(fc.STRUCTURED_REASONS.values()) <= set(fc.FAILURE_CLASSES)


def test_an_unlabelled_row_still_falls_back_to_the_tail():
    row = _worker_row("reviewer_unavailable", commits=[])
    row["result"]["tail"] = "last recorded reason: The selected model provider failed."
    row["result"]["error"] = "no commits on top of base abc"
    assert orphan_failures.cause_of(row) == loop_outcome.PROVIDER_FAILED


def test_no_changes_has_a_non_retrying_remedy():
    failure = fc.failure_of(_worker_row("no_changes"))
    assert failure.cls == fc.NO_CHANGES
    assert fc.STRUCTURED_REASONS["no_changes"] == fc.NO_CHANGES
    decision = fc.remedy(failure)
    assert (decision.action, decision.tier) == ("needs_human", "needs_approval")
