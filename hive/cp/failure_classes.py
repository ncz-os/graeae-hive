"""Classify closed failures and name the doctor remedy (operator 2026-11-08 17:15Z).

A cancelled/failed/dead-letter row used to disappear into ``closed`` with no
retry. This module is the deterministic half: one class per failure cause and
one bounded remedy. The running loops choose the route/family and write the
decision; nothing here talks to the bus.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

UNROUTABLE_REVIEWER = "unroutable_reviewer"
REVIEWER_COOLDOWN = "reviewer_cooldown"
FAMILY_MATCHES_AUTHOR = "family_matches_author"
FILE_EXISTS = "file_exists"
NO_COMMITS_AUTHOR = "no_commits_author"
NO_CHANGES = "no_changes"
SESSION_CANCEL_UNCONFIRMED = "session_cancel_unconfirmed"
READONLY_REVIEW_AS_BUILD = "readonly_review_as_build"
NO_REASON = "no_reason"
ATTRIBUTION_TRAILER = "attribution_trailer"
#: A review that found nothing to review (03:30Z): NOT a failure of anything.
EMPTY_DIFF_REVIEW = "empty_diff_review"
#: The worker line's structured causes (2026-11-11): written as ``failure_reason`` by a worker that could
#: name the cause, read from the record first (the tail is the fallback for older rows).
FINALIZER_ERROR = "finalizer_error"
PUSH_REJECTED = "push_rejected"
ZODER_DAEMON_FAULT = "zoder_daemon_fault"
REVIEW_DIFF_TOO_LARGE = "review_diff_too_large"
#: The author's provider answered HTTP 402 Payment Required (2026-11-12: the arcee rung's prepaid balance
#: was spent and 16 of 17 failures ended there as ``no_commits_author``). Written by the worker as
#: ``failure_reason``, or as ``author_error_kind=insufficient_credits`` on a no_commits_author row.
#: Remedy: retry on another route (the worker cools the provider's rungs itself).
PROVIDER_CREDITS_EXHAUSTED = "provider_credits_exhausted"
OTHER = "other"
#: The worker line's ``delivery_integrity_check_failed`` on a REAL delivery (2026-11-12): the zoder author
#: committed and pushed itself, the worker's finalizer had nothing to do, and the integrity check read the
#: finalizer's empty commit list against the evidence commits as a contradiction. The row's shape is read by
#: :func:`false_integrity_evidence`; the class is claimed only by a stage that ALSO proved the remote tip
#: (:mod:`hive.cp.orphan_failures`), never from the record alone.
FALSE_INTEGRITY_FAILURE = "false_integrity_failure"
DELIVERY_INTEGRITY_CHECK_FAILED = "delivery_integrity_check_failed"

REVIEW_CLASSES = frozenset({UNROUTABLE_REVIEWER, REVIEWER_COOLDOWN, FAMILY_MATCHES_AUTHOR, SESSION_CANCEL_UNCONFIRMED})
FAILURE_CLASSES = (
    UNROUTABLE_REVIEWER,
    REVIEWER_COOLDOWN,
    FAMILY_MATCHES_AUTHOR,
    FILE_EXISTS,
    NO_COMMITS_AUTHOR,
    NO_CHANGES,
    SESSION_CANCEL_UNCONFIRMED,
    READONLY_REVIEW_AS_BUILD,
    NO_REASON,
    ATTRIBUTION_TRAILER,
    EMPTY_DIFF_REVIEW,
    FINALIZER_ERROR,
    PUSH_REJECTED,
    ZODER_DAEMON_FAULT,
    REVIEW_DIFF_TOO_LARGE,
    PROVIDER_CREDITS_EXHAUSTED,
    OTHER,
)
#: ``failure_reason`` -> class: the loop record decides before any tail text is read.
STRUCTURED_REASONS = {
    NO_COMMITS_AUTHOR: NO_COMMITS_AUTHOR,
    NO_CHANGES: NO_CHANGES,
    FINALIZER_ERROR: FINALIZER_ERROR,
    PUSH_REJECTED: PUSH_REJECTED,
    ZODER_DAEMON_FAULT: ZODER_DAEMON_FAULT,
    REVIEW_DIFF_TOO_LARGE: REVIEW_DIFF_TOO_LARGE,
    ATTRIBUTION_TRAILER: ATTRIBUTION_TRAILER,
    PROVIDER_CREDITS_EXHAUSTED: PROVIDER_CREDITS_EXHAUSTED,
}
#: the ``author_error_kind`` that turns a ``no_commits_author`` record into the provider's spent account
_CREDIT_KINDS = frozenset({"insufficient_credits"})
#: Classes that name a non-event: the failure-class rate SLO never counts them
#: and a route circuit never opens on them (operator 2026-11-11 03:30Z).
NON_FAILURE_CLASSES = frozenset({EMPTY_DIFF_REVIEW})

#: at most this many automatic attempts per row before a person is told
MAX_ATTEMPTS = 2

#: The bus statuses that are terminal failures (the rows that sink into ``closed``).
#: Mirrors :data:`hive.cp.lifecycle.CLOSED_STATUSES`; kept here so this module
#: stays free of hive imports.
TERMINAL_STATUSES = frozenset({"failed", "failed_completion", "cancelled", "dead-letter"})


@dataclass(frozen=True)
class Failure:
    job_id: str
    kind: str
    status: str
    cls: str
    reason: str
    lane_b: bool = False
    parent_job_id: str | None = None


@dataclass(frozen=True)
class Remedy:
    action: str
    tier: str
    reason: str


def _text(job: Mapping[str, Any]) -> str:
    res = job.get("result") if isinstance(job.get("result"), Mapping) else {}
    if isinstance(job.get("result"), str):
        res = {}
    pieces = [job.get("description"), job.get("error")]
    for key in ("error", "failure_reason", "reason", "tail", "detail", "description"):
        pieces.append(res.get(key))
    return " ".join(str(p or "") for p in pieces).lower()


#: The empty-diff markers, copied from the one definition
#: (``hive.review_queue.EMPTY_DIFF_MARKERS``) so this module stays free of hive
#: imports -- the same practice as ``hive.cp.disposition._NO_REVIEW_CHUNKS``.
_EMPTY_DIFF_MARKERS = (
    "no review chunks were generated",
    "review incomplete: no review chunks",
    "no commits on top of base",
    "(empty_diff)",
)
#: The dispatch-side close reasons that say the same thing (review_queue's
#: ``empty_diff_close_reason`` and this loop's own empty-diff close).
_EMPTY_DIFF_CLOSE_REASONS = frozenset({"nothing_to_review", "merged_into_target", "empty_diff"})


def is_empty_diff_outcome(job: Mapping[str, Any]) -> bool:
    """Whether a REVIEW job's ending says there was nothing to review (03:30Z).

    The measured class: zoder exits in ~1.4 s with "no review chunks were
    generated" (or the worker records ``review_direct == "empty_diff"``), on a
    row whose branch has no diff against its base. Such an ending says nothing
    about the route and is not a failure; the control-plane close settles the
    PARENT with git-proven evidence instead.
    """
    if not isinstance(job, Mapping):
        return False
    if not str(job.get("kind") or "").startswith("review:"):
        return False
    res = job.get("result") if isinstance(job.get("result"), Mapping) else {}
    if isinstance(job.get("result"), str):
        res = {}
    if str(res.get("review_direct") or "").strip().lower() == "empty_diff":
        return True
    loop_result = res.get("loop_result") if isinstance(res.get("loop_result"), Mapping) else {}
    if str(loop_result.get("classification") or "").strip().lower() == "empty_diff":
        return True
    evidence = res.get("closure_evidence") if isinstance(res.get("closure_evidence"), Mapping) else {}
    if str(evidence.get("reason") or "") in _EMPTY_DIFF_CLOSE_REASONS:
        return True
    if str(res.get("close_reason") or "") in _EMPTY_DIFF_CLOSE_REASONS:
        return True
    blob = " ".join(
        str(res.get(k) or "") for k in ("error", "failure_reason", "tail", "raw", "note", "verdict")
    ).lower()
    return any(marker in blob for marker in _EMPTY_DIFF_MARKERS)


#: ``result.delivery_integrity_errors`` of the false failure, exactly as the worker writes them (2026-11-11
#: rows): the attribution contradiction names both lists, the second line repeats the evidence list. The list
#: bodies are python reprs of commit shas. Any other error on the row (an invalid commit subject, a dirty
#: tree, an attribution violation) is a real finding and the shape does not hold.
_INTEGRITY_ERRORS_KEY = "delivery_integrity_errors"
_CONTRADICTION_RE = re.compile(
    r"^integrity contradiction: attribution=nothing_delivered; evidence commits=\[(?P<evidence>[^\]]*)\]"
    r"[,;] finalizer commits=\[(?P<finalizer>[^\]]*)\]$"
)
_FINALIZER_NO_SHAS_RE = re.compile(
    r"^integrity contradiction: evidence commits=\[(?P<evidence>[^\]]*)\]; finalizer recorded no commit SHAs$"
)
_FULL_SHA_RE = re.compile(r"^[0-9a-f]{40}$")


def _sha_list(body: str) -> list[str] | None:
    """The shas of one ``[...]`` body (``'a', 'b'``); ``None`` when an item is not a full sha."""
    out: list[str] = []
    for item in body.split(","):
        sha = item.strip().strip("'\"").strip().lower()
        if not sha:
            continue
        if not _FULL_SHA_RE.match(sha):
            return None
        out.append(sha)
    return out


def false_integrity_evidence(job: Mapping[str, Any]) -> str:
    """The evidence commit of a ``delivery_integrity_check_failed`` row whose ONLY finding is an empty finalizer.

    The shape (the 27 real rows of 2026-11-11/12, pinned by test): ``failure_reason`` is
    ``delivery_integrity_check_failed``, the run exited 0, every integrity error is the finalizer-empty
    contradiction naming the same non-empty evidence commits and an empty finalizer list, the attribution
    status is ``nothing_delivered`` with no violation, the finalizer recorded no commit, the tree was clean
    and the row's own ``commits`` / ``head_sha`` / ``remote_sha`` name the same newest commit. Returns that
    commit (full sha, lowercase), or ``""`` when any part does not hold -- the shape alone is never a verdict:
    the stage that reads it must also prove the commit is the branch tip on the remote.
    """
    if not isinstance(job, Mapping):
        return ""
    res = job.get("result") if isinstance(job.get("result"), Mapping) else {}
    reason = str(res.get("failure_reason") or job.get("failure_reason") or "").strip().lower()
    if reason != DELIVERY_INTEGRITY_CHECK_FAILED:
        return ""
    try:
        if int(res.get("exit_code")) != 0:
            return ""
    except (TypeError, ValueError):
        return ""  # no recorded exit: not the shape
    errors = res.get(_INTEGRITY_ERRORS_KEY)
    if not isinstance(errors, list) or not errors:
        return ""
    evidence: list[str] | None = None
    saw_contradiction = False
    for raw in errors:
        text = str(raw or "").strip()
        match = _CONTRADICTION_RE.match(text)
        if match is not None:
            saw_contradiction = True
            if match.group("finalizer").strip():
                return ""  # the finalizer DID commit: a real contradiction
        else:
            match = _FINALIZER_NO_SHAS_RE.match(text)
            if match is None:
                return ""  # any other finding is real
        listed = _sha_list(match.group("evidence"))
        if not listed:
            return ""
        if evidence is None:
            evidence = listed
        elif listed != evidence:
            return ""
    if not saw_contradiction or not evidence:
        return ""
    attribution = res.get("attribution") if isinstance(res.get("attribution"), Mapping) else {}
    if str(attribution.get("status") or "").strip().lower() != "nothing_delivered" or attribution.get("violations"):
        return ""
    finalizer = res.get("finalizer") if isinstance(res.get("finalizer"), Mapping) else {}
    if finalizer.get("commits") or finalizer.get("committed") is True or finalizer.get("pushed") is True:
        return ""
    if res.get("worktree_clean") is False or res.get("tracked_worktree_clean") is False or res.get("untracked_files"):
        return ""
    newest = evidence[0]
    commits = res.get("commits")
    if not isinstance(commits, list) or [str(c or "").strip().lower() for c in commits] != evidence:
        return ""  # the row's own commit list must be the evidence list (an empty list is no delivery)
    for key in ("head_sha", "remote_sha"):
        recorded = str(res.get(key) or "").strip().lower()
        if recorded and recorded != newest:
            return ""
    return newest


def _structured_reason(job: Mapping[str, Any]) -> str:
    """The class the worker's own ``failure_reason`` names, or ``""`` (a loop label such as reviewer_unavailable)."""
    res = job.get("result") if isinstance(job.get("result"), Mapping) else {}
    reason = str(res.get("failure_reason") or job.get("failure_reason") or "").strip().lower()
    if reason == NO_COMMITS_AUTHOR and str(res.get("author_error_kind") or "").strip().lower() in _CREDIT_KINDS:
        # a row from before the worker named the class: the kind says the provider's credit was spent
        return PROVIDER_CREDITS_EXHAUSTED
    return STRUCTURED_REASONS.get(reason, "")


def classify(job: Mapping[str, Any]) -> str:
    """The failure class of one terminal row (cancelled/failed/dead-letter)."""
    kind = str(job.get("kind") or "")
    status = str(job.get("status") or "")
    text = _text(job)
    if is_empty_diff_outcome(job):
        # First: the measured rows carry daemon-teardown noise too ("cancel not
        # confirmed" is zoder's routine cleanup line), and the class names the
        # root -- there was nothing to review (03:30Z).
        return EMPTY_DIFF_REVIEW
    structured = _structured_reason(job)
    if structured:
        # the worker named the cause (2026-11-11): the record beats the tail, whose cleanup chatter
        # ("cancel not confirmed") used to be matched before the no-commits rule
        return structured
    if "fileexistserror" in text or "file exists" in text:
        return FILE_EXISTS
    if "reviewer_family_matches_author" in text:
        return FAMILY_MATCHES_AUTHOR
    if "no real provider is configured" in text or "unknown_reviewer_route" in text:
        return UNROUTABLE_REVIEWER
    if "provider_cooldown" in text or "provider_rate_limited" in text:
        return REVIEWER_COOLDOWN
    if "cancel not confirmed" in text or "cancel_unconfirmed" in text:
        return SESSION_CANCEL_UNCONFIRMED
    if kind.startswith("build:") and "read-only review" in text:
        return READONLY_REVIEW_AS_BUILD
    if kind.startswith("build:") and ("no commits on top of base" in text or "nothing_delivered" in text):
        return NO_COMMITS_AUTHOR
    if "ai_attribution_trailer" in text:
        return ATTRIBUTION_TRAILER
    result = job.get("result") if isinstance(job.get("result"), Mapping) else {}
    if status == "cancelled" and not str(result.get("failure_reason") or result.get("error") or "").strip():
        # The empty cancels: no reason anywhere, but still a real failure.
        return NO_REASON
    return OTHER


def failure_of(job: Mapping[str, Any]) -> Failure:
    result = job.get("result") if isinstance(job.get("result"), Mapping) else {}
    return Failure(
        job_id=str(job.get("id") or ""),
        kind=str(job.get("kind") or ""),
        status=str(job.get("status") or ""),
        cls=classify(job),
        reason=str(result.get("failure_reason") or result.get("error") or "")[:200],
        lane_b=bool(job.get("lane_b_excluded")),
        parent_job_id=str(job.get("parent_job_id") or "") or None,
    )


def remedy(failure: Failure, *, attempts: int = 0, parent_unresolved: bool = False) -> Remedy:
    """The deterministic next action; never touches lane B."""
    if failure.lane_b:
        return Remedy("leave", "needs_approval", "lane B: never acted on")
    if attempts >= MAX_ATTEMPTS:
        return Remedy("needs_human", "needs_approval", f"retry budget spent ({attempts}/{MAX_ATTEMPTS})")
    if failure.cls == EMPTY_DIFF_REVIEW:
        # Not a failure of the route or the author: the parent is settled with
        # git-proven evidence (03:30Z); there is nothing to retry here.
        return Remedy("leave", "automatic", "empty_diff_review: nothing to review; not a failure")
    if failure.cls in REVIEW_CLASSES:
        if not parent_unresolved:
            return Remedy("leave", "automatic", "parent already settled; no review to resubmit")
        return Remedy("resubmit_review", "automatic", f"{failure.cls}: review the parent on another healthy family")
    if failure.cls == FILE_EXISTS:
        if attempts >= 1:
            return Remedy("needs_human", "needs_approval", "file_exists: the one workspace retry already ran")
        return Remedy("retry_once", "automatic", "file_exists: workspace collision fixed; retry the row once")
    if failure.cls == NO_CHANGES:
        # A clean, empty author turn can repeat on every route; ask a person to decide what to do.
        return Remedy("needs_human", "needs_approval", "no_changes: author produced no changes")
    if failure.cls == NO_COMMITS_AUTHOR:
        return Remedy("retry_author", "automatic", "no_commits_author: retry once on another coder route")
    if failure.cls == PROVIDER_CREDITS_EXHAUSTED:
        return Remedy(
            "retry_author",
            "automatic",
            "provider_credits_exhausted: the route's provider has no credit; retry on another route",
        )
    if failure.cls == ATTRIBUTION_TRAILER:
        return Remedy("rework_attribution", "automatic", "attribution_trailer: strip/rework per the attribution rule")
    if failure.cls == FINALIZER_ERROR:
        if attempts >= 1:
            return Remedy("needs_human", "needs_approval", "finalizer_error: the one same-branch retry already ran")
        return Remedy(
            "retry_once", "automatic", "finalizer_error: retry once on the same branch (the work is in the workspace)"
        )
    if failure.cls == PUSH_REJECTED:
        if attempts >= 1:
            return Remedy("needs_human", "needs_approval", "push_rejected: the one same-branch redo already ran")
        return Remedy("redo_same_branch", "automatic", "push_rejected: redo on the same branch once")
    if failure.cls == ZODER_DAEMON_FAULT:
        return Remedy(
            "requeue_elsewhere", "automatic", "zoder_daemon_fault: the daemon never ran the session; re-offer elsewhere"
        )
    if failure.cls == REVIEW_DIFF_TOO_LARGE:
        return Remedy(
            "needs_human", "needs_approval", "review_diff_too_large: split the branch; never retry the same review"
        )
    if failure.cls == READONLY_REVIEW_AS_BUILD:
        return Remedy("leave", "needs_approval", "read-only review submitted as a build: report only, never acted on")
    if failure.cls == NO_REASON:
        return Remedy("needs_human", "needs_approval", "cancelled with no recorded reason; evidence missing")
    return Remedy("leave", "needs_approval", "unclassified failure; a person decides")
