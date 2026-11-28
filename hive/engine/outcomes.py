"""Typed outcomes of an engine run.

Every engine step ends in exactly one code from this table. The code is what the
bus and the loops act on; the free text beside it is for people. ``failure_reason``
is the bus-facing class the worker writes today, kept where a name already exists
(``empty_diff``, ``review_push_failed``, ``ai_attribution_trailer`` ...) so the
control plane's placer, reviewer and doctor keep reading rows the same way, and
honest where the old label lied: an author turn that produced no commits is
``no_delivery``, never ``reviewer_unavailable``; a zoder daemon exit-path fault is
``daemon_fault``.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Outcome:
    code: str
    status: str  # done | failed | needs-review
    failure_reason: str | None
    retryable: bool
    about: str  # job | host | reviewer | remote


_TABLE: tuple[Outcome, ...] = (
    Outcome("done", "done", None, False, "job"),
    # review pipeline
    Outcome("empty_diff", "failed", "empty_diff", False, "job"),
    Outcome("head_unreadable", "failed", "review_unprovable", True, "host"),
    Outcome("no_merge_base", "failed", "review_unprovable", False, "job"),
    Outcome("diff_failed", "failed", "review_unprovable", True, "host"),
    Outcome("reviewer_unavailable", "failed", "reviewer_unavailable", True, "reviewer"),
    Outcome("reviewer_timeout", "failed", "timeout", True, "reviewer"),
    Outcome(
        "verdict_schema_invalid", "failed", "reviewer_unavailable", True, "reviewer"
    ),
    Outcome("findings_unlocated", "failed", "review_fabricated", True, "reviewer"),
    Outcome("reviewer_same_family", "failed", "reviewer_same_family", True, "reviewer"),
    Outcome("verdict_write_failed", "failed", "review_push_failed", True, "host"),
    Outcome("verdict_commit_failed", "failed", "review_push_failed", True, "host"),
    Outcome("verdict_push_rejected", "failed", "review_push_failed", True, "remote"),
    Outcome("verdict_ref_replaced", "done", None, False, "job"),
    Outcome("remote_sha_mismatch", "failed", "review_push_failed", True, "remote"),
    # delivery gates (authoring)
    Outcome("no_delivery", "failed", "no_delivery", True, "job"),
    Outcome("empty_delivery", "failed", "no_delivery", True, "job"),
    Outcome("attribution_trailer", "failed", "ai_attribution_trailer", False, "job"),
    Outcome(
        "uncommitted_tracked_changes",
        "failed",
        "delivery_integrity_check_failed",
        True,
        "job",
    ),
    Outcome("push_rejected", "failed", "delivery_push_failed", True, "remote"),
    Outcome("remote_branch_missing", "failed", "delivery_push_failed", True, "remote"),
    Outcome(
        "delivery_sha_mismatch",
        "failed",
        "delivery_integrity_check_failed",
        True,
        "remote",
    ),
    Outcome(
        "finalizer_error", "failed", "delivery_integrity_check_failed", True, "host"
    ),
    Outcome("daemon_fault", "failed", "daemon_fault", True, "host"),
    Outcome("driver_timeout", "failed", "timeout", True, "host"),
    Outcome("delivered", "done", None, False, "job"),
    # verify jobs
    Outcome("suite_unmeasurable", "failed", "suite_unmeasurable", True, "host"),
    Outcome("tests_failed", "failed", "tests_failed", False, "job"),
    Outcome("tests_passed", "done", None, False, "job"),
)

OUTCOMES: dict[str, Outcome] = {o.code: o for o in _TABLE}
CODES: frozenset[str] = frozenset(OUTCOMES)


def outcome(code: str) -> Outcome:
    """The table row for ``code``; raises ``KeyError`` for a code the table does not know."""
    return OUTCOMES[code]


def is_terminal_success(code: str) -> bool:
    return OUTCOMES[code].status == "done"


def failure_reason_for(code: str) -> str | None:
    return OUTCOMES[code].failure_reason
