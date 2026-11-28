"""Doctor remediation — the doctor FIXES jobs, it does not only report them.

Operator 2026-10-31: *"the doctor has to review everything in the triage queue,
that is the point of the doctor. it needs to actually fix jobs to alter the
fields to make them run correctly and get completed jobs reviewed if the auto
reviewer is busy."*

This module owns that second half. The doctor's sweeps already CLASSIFY rows
(``doctor.py`` report/follow-up, ``remediation.py`` unknown signatures,
``doctor_v2.py`` rules); this one changes the FIELDS that made a row
unrunnable and re-enters it through the existing admin reclassify path
(``POST /v1/admin/jobs/reclassify``), recording every change with its
before/after values and a reason.

Scope, and what it must never do:

* it never changes a review VERDICT, never approves anything, never merges and
  never deletes a branch;
* it never acts on a row another lane owns (``is_lane_b_owned``) — RiskyEats,
  the ``test/ refactor/ fix/ docs/ perf/ ops/ feat/`` branch lanes and the two
  chains the sibling review-adoption job owns;
* it acts on a row at most ``MAX_AUTO_REMEDIATIONS`` (2) times, durably, and
  then escalates with ``doctor.needs_review_stuck``;
* it is idempotent across sweeps: a row whose fields are already correct is a
  no-op, and a row it already re-entered carries its own marker.

Causes (one classifier row each — see :func:`classify`):

======================  ==============================================  ===========
cause                   meaning                                         field fix
======================  ==============================================  ===========
``unresolvable_ref``    a review/verify job names a baseline or head    resolve the
                        that is NOT a commit (a 36-char composite        real head
                        ``head_sha[:28] + workspace_uuid[-8:]`` named    from the
                        no commit; ``git merge-base --is-ancestor``      pushed
                        exited 128 and aborted the delivery check)      branch
``missing_branch``      ``base_branch``/``head_branch`` absent, or the   set from the
                        base branch does not exist on ARGONAS; a head   repo registry;
                        branch missing on the remote is pushed from     never requeued
                        the preserved workspace HEAD                    onto a missing
                                                                        head
``host_pinned``         ``eligible_hosts`` pinned to the host that      clear the pin
                        already failed the job
``infra_retries``       retry budget spent by infrastructure causes     requeue with
                        only (reviewer_unavailable, exit 143, provider  override
                        cooldown, 503, quota)                           retries
``unavailable_model``   ``preferred_models``/``max_cost_tier`` names    switch to a
                        a route that cannot serve the job               healthy
                                                                        roster route
``stranded_wip``        the workspace still holds unpushed commits      push and mark
``waiting_review``      finished work whose review failed because the   hand to the
                        auto reviewer was busy                          review queue
``review_job``          a needs-review row that IS a review job (kind   none: a
                        ``review:``) -- never itself reviewed           review job is
                        (PYTHIA 2026-11-01: a ten-deep review-of-        never
                        review chain)                                   reviewed; at
                                                                        most one
                                                                        escalation
                                                                        note
======================  ==============================================  ===========
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from hive import delivery_ref, job_priority, review_policy, review_queue
from hive.core import verification
from hive.workers import doctor_decline_paths, doctor_head_match

log = logging.getLogger("hive.doctor.remediation")

# ── Tunables (env-overridable) ──────────────────────────────────────────────

#: Rows one sweep may remediate. A cap, not a queue limit: the next sweep
#: picks up where this one stopped, and no single pass can rewrite the board.
MAX_REMEDIATIONS_PER_SWEEP = int(os.environ.get("HIVE_DOCTOR_REMEDIATE_MAX_PER_SWEEP", "10"))

#: Automatic remediations per job id before the row is escalated to a human
#: (``doctor.needs_review_stuck``). Two is the operator's number.
MAX_AUTO_REMEDIATIONS = int(os.environ.get("HIVE_DOCTOR_REMEDIATE_MAX_ATTEMPTS", "2"))

#: The kill switch: on by default (operator rule 2026-10-31).
REMEDIATE_ENABLED = os.environ.get("HIVE_DOCTOR_REMEDIATE", "1") == "1"

#: When on, every action is logged/returned and nothing is written.
DRY_RUN = os.environ.get("HIVE_DOCTOR_REMEDIATE_DRY_RUN", os.environ.get("DRY_RUN", "0")) == "1"

#: Durable keys (same store as the doctor's other safety state).
_KEY_MARK = "remediation"
#: A remediation marker outlives an operator's attention: the row is not
#: re-fixed for 30 days unless its fields change again.
MARK_TTL_SEC = float(os.environ.get("HIVE_DOCTOR_REMEDIATE_TTL", str(30 * 86400)))

#: Rows past the attempt cap are escalated ONCE and then left alone.
ESCALATE_TTL_SEC = float(os.environ.get("HIVE_DOCTOR_REMEDIATE_ESCALATE_TTL", str(7 * 86400)))

#: ``0`` turns off the failed-review settle (:func:`_settle_failed_review`):
#: failed ``review:`` jobs of a live subject are then left as before.
SETTLE_FAILED_REVIEWS = os.environ.get("HIVE_DOCTOR_SETTLE_FAILED_REVIEW_JOBS", "1").strip().lower() not in (
    "0",
    "false",
    "no",
    "off",
)

#: Rows one sweep may settle as ALREADY MERGED. Its own bound (never the
#: remediation cap): a settle is a status move on rows the orchestrator already
#: merged, and the next sweep picks up where this one stopped.
SETTLE_MAX_PER_SWEEP = int(os.environ.get("HIVE_DOCTOR_SETTLE_MERGED_MAX_PER_SWEEP", "10"))

#: The result field the merged-row evidence is saved under, BEFORE the settle.
MERGED_EVIDENCE_KEY = "merged_evidence"

# ── Cause names ─────────────────────────────────────────────────────────────

UNRESOLVABLE_REF = "unresolvable_ref"
MISSING_BRANCH = "missing_branch"
HOST_PINNED = "host_pinned"
INFRA_RETRIES = "infra_retries"
UNAVAILABLE_MODEL = "unavailable_model"
STRANDED_WIP = "stranded_wip"
WAITING_REVIEW = "waiting_review"
#: A work row whose author delivered NOTHING: no commits, no changed files and
#: ``head_sha == base_sha`` (live 2026-11-01: 12 rows whose author died on the
#: zeroclaw 'Session limit reached' fault). It is an author failure: rerun the
#: author. Reviewing an empty diff only mints an approve of nothing.
EMPTY_DELIVERY = "empty_delivery"
#: A ``review:`` / ``triage:`` / ``verify:`` report row in triage. Never handed
#: to the review queue: reviewing it mints a review of the review, which ends
#: the same way (live 2026-11-01: ten deep, one new row per sweep). No field
#: fix and no status move (finished report children have their own settle).
REVIEW_JOB = "review_job"
#: A finished VERIFY child (the doctor's own ``verify:`` job) whose record was
#: read: it is gate EVIDENCE, so it is settled out of triage the same way a
#: finished review child is, and never handed to the review queue.
VERIFY_SETTLE = "verify_settle"
#: A delivered BUILD row whose every commit is already an ancestor of its base
#: branch on the authoritative git host: the orchestrator merged it and nothing
#: told the doctor (live 2026-11-02: 12 needs-review rows the operator had to
#: cancel by hand). Settled to ``cancelled`` with the base and the proving sha
#: named, never re-reviewed and never merged here.
MERGED_ALREADY = "merged_already"

CAUSES = (
    UNRESOLVABLE_REF,
    MISSING_BRANCH,
    HOST_PINNED,
    INFRA_RETRIES,
    UNAVAILABLE_MODEL,
    STRANDED_WIP,
    EMPTY_DELIVERY,
    WAITING_REVIEW,
    REVIEW_JOB,
    VERIFY_SETTLE,
    MERGED_ALREADY,
)

#: Causes whose plan hands the row to the review queue. A review job never
#: gets one (see :data:`REVIEW_JOB`).
_REVIEW_HANDOVER_CAUSES = frozenset({WAITING_REVIEW, STRANDED_WIP})

#: Work-row statuses that mean nobody is waiting on a review of it any more.
_SETTLED_STATUSES = frozenset({"done", "cancelled"})

#: Results of :func:`remediate_one`.
APPLIED = "applied"
DRY_WOULD_APPLY = "would_apply"
NO_CHANGE = "no_change"
SKIPPED = "skipped"
ESCALATED = "escalated"
CAPPED = "capped"
FAILED = "failed"
#: A row this pass WOULD have acted on and held back by its per-sweep cap.
DEFERRED = "deferred"
#: A failed review job whose subject has no other review path: recorded and
#: escalated once, never cancelled (see :func:`_settle_failed_review`).
NEEDS_HUMAN = "needs_human"

#: Statuses this module reads. A done/queued/claimed row is not its business.
SCAN_STATUSES = ("failed", "needs-review", "dead-letter")

#: Statuses the merged-row settle reads. Narrower than :data:`SCAN_STATUSES` on
#: purpose: a ``dead-letter`` row is parked work, not a review waiting on a
#: merged delivery, and it keeps its own recovery path.
MERGED_SETTLE_STATUSES = ("needs-review", "failed")

# ── Lane B: rows another lane owns (never touched) ──────────────────────────

#: The sibling job ``hv/gh-adopt-legacy-reviews-20261031`` (running now) adopts
#: legacy needs-review rows and submits cross-family review jobs. It owns these
#: rows; duplicating its work here would mint competing reviews.
#:
#: These names are re-exported for callers/tests that read them off THIS module;
#: the predicate itself is ``doctor_decline_paths.lane_b_row``. One definition,
#: so the doctor's follow-up, the bus dispatch and this sweep cannot disagree.
LANE_B_PROJECTS = doctor_decline_paths.LANE_B_PROJECTS
LANE_B_BRANCH_PREFIXES = doctor_decline_paths.LANE_B_BRANCH_PREFIXES
LANE_B_CHAIN_PREFIXES = doctor_decline_paths.LANE_B_JOB_ID_PREFIXES


def is_lane_b_owned(job: dict[str, Any]) -> bool:
    """Whether another lane owns this row, so the doctor must not touch it.

    Project ``riskyeats``, any of the listed branch prefixes on the HEAD branch
    (``head_branch`` in the row or in its result), or a job id inside one of the
    two chains (the row itself or its ``parent_job_id``).

    The BASE branch is deliberately NOT a lane-B signal (live 2026-11-02): a
    branch family says which branch a row is ON, and the base a row diverged
    from says nothing about its owner. Reading the family off ``base_branch``
    skipped four ordinary ``hv/...`` rows of project ``amd64-kernel-t2`` as
    ``lane_b_owned`` because their base was ``feat/amd64-7.3.1-r295-20261101``.
    Same rule as ``doctor_decline_paths.lane_b_row``, case-insensitively --
    and the same CODE for the row's own signals: the branch/project/id test is
    delegated, so the two guards cannot say different things about a row. The
    PARENT chain is added here because a remediation sweep also refuses a row
    whose parent is in one of the two owner-wait chains, which the review-path
    predicate (it sees the row itself) does not."""
    if doctor_decline_paths.lane_b_row(job):
        # Covers the row's OWN chain id too: ``lane_b_row`` tests
        # ``id.startswith(LANE_B_JOB_ID_PREFIXES)`` before anything else.
        return True
    ident = str((job or {}).get("id") or "").strip().lower()
    if ident.startswith(LANE_B_CHAIN_PREFIXES):
        # Kept explicit rather than left implicit in the delegation: the sweep
        # is the one caller that ACTS (it patches fields and reclassifies), so
        # its own protection must not depend on another module continuing to
        # check the id. Belt and braces on the same rule, not a second rule.
        return True
    # Only the PARENT chain is left: ``lane_b_row`` is handed the row itself and
    # never looks above it, but the sweep must refuse a child of the operator's
    # owner-wait chain as well. Lowercased like ``lane_b_row`` lowercases the
    # row's own id -- a job id is case-insensitive, so an ``01A18A8D-9FFA…``
    # parent is the same chain as its lowercase spelling.
    parent = str((job or {}).get("parent_job_id") or "").strip().lower()
    return parent.startswith(LANE_B_CHAIN_PREFIXES)


# ── Row shape helpers (the row shapes are the bus's, not invented) ──────────


def result_dict(job: dict[str, Any]) -> dict[str, Any]:
    """``job['result']`` as a dict, PRESERVING a payload it cannot merge into.

    The column is free-form TEXT. A value that does not decode to an object is
    kept under ``raw`` (the key ``doctor._job_result_dict`` and the loop
    finaliser already use) instead of being read as ``{}``: a discarded payload
    was invisible to classification, to ``_fields_unchanged`` and to the review
    hand-over, so the next patch would drop the evidence. An empty/null value is
    still ``{}`` -- there is nothing to preserve."""
    value = job.get("result")
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        if not value.strip():
            return {}
        try:
            decoded = json.loads(value)
        except (TypeError, ValueError):
            return {"raw": value}
        if decoded is None:
            # The text is the JSON literal ``null``: there is no payload to
            # preserve and no text to search, so this is empty -- the same
            # answer ``doctor._job_result_dict`` gives (see the parity test).
            return {}
        return decoded if isinstance(decoded, dict) else {"raw": value}
    if value is None:
        return {}
    # A list/number/bool stored on the column: keep its text, not its type, so
    # the preserved value is JSON-safe on the next write.
    return {"raw": json.dumps(value)}


def failure_blob(job: dict[str, Any]) -> str:
    """Every failure-ish field of a row, lowercased, for signature matching."""
    res = result_dict(job)
    parts = [
        res.get("error"),
        res.get("failure_reason"),
        res.get("worker_error"),
        res.get("last_decline_reason"),
        res.get("verification_error"),
        res.get("error_detail"),
        res.get("summary"),
        res.get("raw"),
        job.get("error"),
    ]
    return " ".join(str(p) for p in parts if p).lower()


# ── The composite baseline shape (cause a) ─────────────────────────────────

#: Positive evidence that the row failed because a ref did not RESOLVE: git's
#: own words (``git merge-base --is-ancestor`` exits 128 with one of these),
#: or the repair note this module leaves behind.
_UNRESOLVABLE_RE = re.compile(
    r"exit(ed)?\s*128|bad object|unknown revision|not a valid object|"
    r"unresolvable|not a resolvable commit|ambiguous argument|needed a single revision",
    re.IGNORECASE,
)

#: Fields that hold a baseline/verify ARGUMENT. ``head_sha``/``commits`` are
#: the delivered evidence (the WORKER writes them); the baseline the loop's
#: ``--verify-delivery`` gate is given lives in these.
BASELINE_FIELDS = ("baseline", "baseline_sha", "base_sha", "verify_baseline")


def composite_baseline_fields(job: dict[str, Any]) -> list[str]:
    """Field names carrying an unresolvable baseline on a row whose evidence
    says a ref did not resolve (empty when none).

    The composite shape is one such value; another is a 36-char hex span that
    is not a commit. Both are reported only when the row's own failure text is
    git's "that is not a revision" answer, so a field name colliding with a
    harmless value never triggers a rewrite."""
    if not _UNRESOLVABLE_RE.search(failure_blob(job)):
        return []
    res = result_dict(job)
    found = []
    for holder_name, holder in (("result", res), ("job", job)):
        for key in BASELINE_FIELDS:
            # The result carries the value the verify step actually read; the job
            # column is the fallback when the result has no such key at all.
            if holder_name == "job" and key in res:
                continue
            value = holder.get(key)
            text = str(value or "").strip().lower()
            if not text:
                continue
            if (
                delivery_ref.is_composite(text)
                or (re.fullmatch(r"[0-9a-f]{36}", text) and not delivery_ref.is_commit(text))
                or (text.startswith("composite:"))
            ):
                # Qualify with the holder the value was ACTUALLY found in. A
                # bare key resolves against the job columns, so a value read off
                # the result must say ``result.<key>`` and a value on the job
                # column must stay bare: qualifying it as ``result.`` would
                # record a "before" of None and patch a place the row does not
                # keep that value.
                found.append(f"result.{key}" if holder_name == "result" else key)
    return found


def repair_head(
    job: dict[str, Any],
    *,
    ref_exists: Callable[[str], bool] | None = None,
    resolve_ref: Callable[[str], str] | None = None,
) -> str:
    """The real head sha to repair an unresolvable baseline with.

    Order: the delivered head (``result.head_sha``, then the newest of
    ``result.commits``) when it is a commit; otherwise the resolver's answer
    for the pushed ``head_branch`` (injected — the sweep passes a git-backed
    one). Empty when nothing can be proven, so the row is escalated rather than
    pointed at a guess."""
    res = result_dict(job)
    candidates = [res.get("head_sha"), job.get("head_sha")]
    commits = res.get("commits") or []
    if isinstance(commits, list):
        for entry in reversed(commits):
            candidates.append(entry.get("sha") if isinstance(entry, dict) else entry)
    for candidate in candidates:
        text = str(candidate or "").strip().lower()
        if delivery_ref.is_commit(text, ref_exists=ref_exists):
            return text
    branch = str(job.get("head_branch") or "").strip()
    if branch and ref_exists is not None:
        ref = f"refs/heads/{branch}"
        # The resolver is a first-class argument; a ``resolve`` attribute on the
        # predicate is honoured only as a compatibility shim for older callers.
        resolved = resolve_ref if callable(resolve_ref) else getattr(ref_exists, "resolve", None)
        try:
            if ref_exists(ref) and callable(resolved):
                text = str(resolved(ref) or "").strip().lower()
                if delivery_ref.is_commit(text):
                    return text
        except Exception:  # noqa: BLE001 -- an unreadable resolver is not an answer
            return ""
    return ""


# ── Branch shape (cause b) ─────────────────────────────────────────────────


def _valid_branch(name: Any) -> bool:
    """A branch name git would accept, and none of the sentinel values a row
    may carry when nobody filled the field in."""
    text = str(name or "").strip()
    if not text or text.lower() in {"none", "null", "nil", "unknown", "default", "-"}:
        return False
    if text.startswith("-") or text.endswith("/") or " " in text:
        return False
    if ".." in text or "@{" in text or text.endswith(".lock"):
        return False
    return bool(re.match(r"^[A-Za-z0-9][A-Za-z0-9._/-]*$", text))


def missing_branch_fields(job: dict[str, Any]) -> list[str]:
    """The branch fields that are absent/invalid on this row."""
    out = []
    if not _valid_branch(job.get("base_branch")):
        out.append("base_branch")
    if not _valid_branch(job.get("head_branch")):
        out.append("head_branch")
    return out


# ── Host pin (cause c) ─────────────────────────────────────────────────────


def host_pin_fields(job: dict[str, Any]) -> list[str]:
    """Whether ``eligible_hosts`` pins a row no eligible host can be offered.

    The bus never re-offers a failed job to the host that failed it, so the pin
    is the reason the row cannot run ONLY when EVERY eligible host has already
    failed it (``host_failures``, plus the host named in ``claimed_by`` --
    ``urn:agent:<kind>:<host>:<session>`` -- which the bus also refuses). One
    failed host in a two-host pin does not strand the row: the other host is
    still offered it, and clearing that pin would widen a deliberate pin for no
    reason. Hence ``all``, never ``any`` (cross-family review, 2026-10-31)."""
    hosts = [str(h).strip().lower() for h in (job.get("eligible_hosts") or []) if str(h).strip()]
    if not hosts:
        return []
    failed = {str(h).strip().lower() for h in (job.get("host_failures") or {})}
    claimed = str(job.get("claimed_by") or "")
    m = re.search(r"urn:agent:[^:]+:([^:/]+)", claimed)
    if m:
        failed.add(m.group(1).lower())
    if not failed:
        return []
    if all(h in failed for h in hosts):
        return ["eligible_hosts"]
    return []


# ── Retry budget (cause d) ─────────────────────────────────────────────────


def retry_budget_spent(job: dict[str, Any]) -> bool:
    """Same rule as the doctor: no budget left (max 0, or count >= max)."""
    max_retries = job.get("max_retries")
    retry_count = job.get("retry_count")
    if isinstance(max_retries, bool) or isinstance(retry_count, bool):
        return True
    try:
        max_retries = int(max_retries)
        retry_count = 0 if retry_count is None else int(retry_count)
    except (TypeError, ValueError):
        return True
    return max_retries <= 0 or retry_count >= max_retries


#: Infrastructure causes, each an evidence shape found in the row's own text.
INFRA_PATTERNS: tuple[tuple[str, re.Pattern], ...] = (
    ("provider_cooldown", re.compile(r"provider[_ -]?cooldown|cooldown active")),
    ("quota", re.compile(r"\bquota\b|resource[_ -]?exhausted|insufficient[_ -]?quota")),
    ("http_503", re.compile(r"\b503\b|service unavailable|bad gateway|gateway time")),
    ("restart_killed", re.compile(r"exit(ed)?\s*143|sigterm|killed by restart|terminated by supervisor")),
    ("reviewer_unavailable", re.compile(r"reviewer[_ -]?unavailable")),
    ("timeout", re.compile(r"\btimed?\s*out\b|\btimeout\b")),
)

#: The generic loop-teardown reason. Alone it says the loop did not finish, NOT
#: why: a reviewer that answered 503 and a test run that failed both end here,
#: so ``loop_unresolved`` is classified by the failure EVIDENCE below it rather
#: than treated as a logic failure by itself.
LOOP_UNRESOLVED_RE = re.compile(r"\bloop_unresolved\b(?!_work_rescued)")

#: A logic failure is never retried on the doctor's say-so. ``loop_unresolved``
#: is deliberately NOT in this list: it is the teardown's catch-all reason.
LOGIC_FAILURE_RE = re.compile(
    r"push_failed|no_commits|dirty_worktree|"
    r"not_task_branch|codex_model_mismatch|attribution|integrity|"
    r"tests?[_ -]?fail|check_failed|assertion",
)


def infra_cause(job: dict[str, Any]) -> str | None:
    """The infrastructure cause on record, or None when it is not one.

    Logic failures win over infra text: a row that also says its tests failed
    is not an infrastructure casualty."""
    blob = failure_blob(job)
    if LOGIC_FAILURE_RE.search(blob):
        return None
    if LOOP_UNRESOLVED_RE.search(blob) and not any(p.search(blob) for _n, p in INFRA_PATTERNS):
        # The loop stopped without any infrastructure evidence: the submitter
        # decides whether that work gets another run.
        return None
    for name, pattern in INFRA_PATTERNS:
        if pattern.search(blob):
            return name
    return None


# Infrastructure causes that are only retried once the cause is PROVEN gone
# (orchestrator 2026-11-03): a clone that hit ENOSPC on a host that now has
# room, and a zoder session whose cancel the daemon never acknowledged (exit
# 20/50) on a run that delivered nothing ("no commits on top of base"). Work
# rows only: a review/verify/triage report is settled, never re-run.

#: ``host -> free GB`` (the bus's ``/v1/hosts`` ``srv_free_gb``), wired by the
#: doctor each sweep; None (or an unknown host) never proves the space is back.
HOST_FREE_GB: Callable[[str], float | None] | None = None
ENOSPC_MIN_FREE_GB = float(os.environ.get("HIVE_DOCTOR_INFRA_ENOSPC_MIN_FREE_GB", "20") or 20)
#: ``0`` turns both proven-fixed causes off (the rows stay for the operator).
FIXED_INFRA_RETRY = os.environ.get("HIVE_DOCTOR_FIXED_INFRA_RETRY", "1").strip().lower() not in (
    "0",
    "false",
    "no",
    "off",
)
_DISK_FULL_RE = re.compile(r"no space left on device|\benospc\b")
_CANCEL_UNCONFIRMED_RE = re.compile(r"cancel not confirmed.{0,200}daemon did not acknowledge")
_NO_COMMITS_ON_BASE_RE = re.compile(r"no commits on top of base")
_DAEMON_EXIT_RE = re.compile(r"exit code (20|50)\b")


def failing_host(job: dict[str, Any]) -> str:
    """The host the row failed on: ``claimed_host``, else the host part of ``claimed_by``."""
    host = str(job.get("claimed_host") or "").strip()
    if host:
        return host
    urn = str(job.get("claimed_by") or job.get("claimed_agent") or "")
    parts = urn.split(":")
    return parts[3] if len(parts) > 4 and parts[0] == "urn" else ""


def fixed_infra_cause(job: dict[str, Any]) -> str | None:
    """A retryable infrastructure cause whose fix is proven, or None."""
    if not FIXED_INFRA_RETRY or not isinstance(job, dict):
        return None
    kind = str(job.get("kind") or "")
    if review_queue.is_review_kind(job) or kind.startswith(("review:", "triage:", "verify:")):
        return None
    blob = failure_blob(job)
    if LOGIC_FAILURE_RE.search(blob):
        return None
    if _DISK_FULL_RE.search(blob):
        host = failing_host(job)
        try:
            free = HOST_FREE_GB(host) if HOST_FREE_GB is not None and host else None
        except Exception:  # noqa: BLE001 -- unreadable is unproven
            free = None
        if isinstance(free, (int, float)) and not isinstance(free, bool) and free >= ENOSPC_MIN_FREE_GB:
            return "disk_full_freed"
        return None
    res = result_dict(job)
    if (
        _CANCEL_UNCONFIRMED_RE.search(blob)
        and _NO_COMMITS_ON_BASE_RE.search(blob)
        and _DAEMON_EXIT_RE.search(blob)
        and not res.get("commits")
    ):
        return "daemon_cancel_unconfirmed"
    return None


# ── Model / tier (cause e) ─────────────────────────────────────────────────

#: Cost-class ordering, cheapest first. A job's ``max_cost_tier`` is its cost
#: CEILING: an alternative is only ever at or below it.
COST_CLASSES = ("A", "B", "C")


def _tier_index(value: Any) -> int | None:
    text = str(value or "").strip().upper()
    return COST_CLASSES.index(text) if text in COST_CLASSES else None


def roster_route_for(model: str, *, roster: list[dict] | None = None) -> dict | None:
    """The roster route a model/workload name resolves to (route id, model id,
    a listed role id, or a case-insensitive model id)."""
    wanted = str(model or "").strip()
    if not wanted:
        return None
    low = wanted.lower()
    for route in roster if roster is not None else review_queue.load_roster():
        names = {
            str(route.get("id") or "").lower(),
            str(route.get("model_id") or "").lower(),
            *(str(r).lower() for r in (route.get("roles") or [])),
        }
        if route.get("role_id"):
            names.add(str(route["role_id"]).lower())
        if low in names:
            return route
    return None


def model_problem(
    job: dict[str, Any],
    *,
    roster: list[dict] | None = None,
    health: Callable[[dict], bool] | None = None,
    capped: set[str] | None = None,
) -> str | None:
    """Why the row's model/tier fields cannot serve it, or None.

    ``unavailable_model`` (no roster route serves a preferred model),
    ``capped_model`` (the route is at its spend cap / marked capped by the
    caller) or ``tier_too_low`` (``max_cost_tier`` cannot pay for the only
    route that could serve the row)."""
    routes = roster if roster is not None else review_queue.load_roster()
    health = health or (lambda _r: True)
    capped = {str(c).lower() for c in (capped or set())}
    preferred = [str(m) for m in (job.get("preferred_models") or []) if str(m).strip()]
    for model in preferred:
        route = roster_route_for(model, roster=routes)
        if route is None:
            return "unavailable_model"
        if str(route.get("id") or "").lower() in capped or str(route.get("model_id") or "").lower() in capped:
            return "capped_model"
        # A probe that RAISES is not proof of health (``healthy_alternative``
        # treats it the same way); letting the exception escape would abort the
        # whole classify/sweep instead of classifying the row.
        try:
            healthy = health(route)
        except Exception:  # noqa: BLE001 -- an unreadable health check is not proof of health
            healthy = False
        if not healthy:
            return "capped_model"
    tier = _tier_index(job.get("max_cost_tier"))
    if tier is not None and not any(
        _tier_index(r.get("cost_class")) is not None and _tier_index(r.get("cost_class")) <= tier for r in routes
    ):
        return "tier_too_low"
    return None


def healthy_alternative(
    job: dict[str, Any],
    *,
    roster: list[dict] | None = None,
    health: Callable[[dict], bool] | None = None,
    capped: set[str] | None = None,
) -> dict | None:
    """The cheapest healthy roster route at or below the row's cost ceiling.

    Never the author's own route (a job does not run on the model it just
    proved cannot serve it) and never a forbidden family."""
    routes = roster if roster is not None else review_queue.load_roster()
    health = health or (lambda _r: True)
    capped = {str(c).lower() for c in (capped or set())}
    tier = _tier_index(job.get("max_cost_tier"))
    current = {str(m).lower() for m in (job.get("preferred_models") or [])}
    usable = []
    for route in routes:
        if str(route.get("id") or "").lower() in capped or str(route.get("model_id") or "").lower() in capped:
            continue
        if str(route.get("id") or "").lower() in current or str(route.get("model_id") or "").lower() in current:
            continue
        if str(route.get("family") or "") in review_queue.FORBIDDEN_FAMILIES:
            continue
        rank = _tier_index(route.get("cost_class"))
        # ``max_cost_tier`` is a ceiling: a route whose cost_class cannot be
        # read cannot be PROVEN to sit under it, so it is never chosen (the
        # previous fallback ranked it below every known class and let it win).
        if tier is not None and (rank is None or rank > tier):
            continue
        try:
            if not health(route):
                continue
        except Exception:  # noqa: BLE001 -- an unreadable health check is not proof of health
            continue
        usable.append((rank if rank is not None else len(COST_CLASSES), str(route.get("id") or ""), route))
    usable.sort(key=lambda item: (item[0], item[1]))
    return usable[0][2] if usable else None


# ── Stranded WIP (cause f) ─────────────────────────────────────────────────


def stranded_workspace(job: dict[str, Any]) -> str:
    """The workspace path a row recorded as preserved, or ``""``.

    The ROW is the evidence, not this process's filesystem: the doctor may run
    on a different host from the worker that preserved the workspace, so a
    local ``isdir`` probe would silently mark live WIP unfixable. The path
    shape is validated instead (absolute, no traversal) and the resucer itself
    refuses a path it cannot read."""
    res = result_dict(job)
    for holder in (res, job):
        for key in ("workspace_preserved", "workspace", "workspace_path"):
            text = str(holder.get(key) or "").strip()
            if not text or text.lower() in {"none", "null", "nil", "false"}:
                continue
            if not text.startswith("/") or ".." in text.split("/"):
                continue
            return text
    return ""


# ── Finished work (cause g) ────────────────────────────────────────────────


def author_model(job: dict[str, Any]) -> str:
    """The AUTHOR route of a row — the model whose family a reviewer must differ from.

    Same precedence the doctor uses: an existing ``result.review_state``, then
    ``result.models.author`` / ``result.author_model``, then the claim. The job
    KIND is never an author: ``fix:hive-review-queue-20261031`` names the task,
    not a model, and treating it as one would exclude nobody from reviewing."""
    state = review_queue.review_state(job) or {}
    res = result_dict(job)
    models = res.get("models") if isinstance(res.get("models"), dict) else {}
    for candidate in (
        state.get("author"),
        models.get("author"),
        res.get("author_model"),
        job.get("claimed_model"),
    ):
        if str(candidate or "").strip():
            return str(candidate).strip()
    # A row scheduled onto a model list was run as its first preference when no
    # claim recorded the author: that is the best evidence of who wrote it, and
    # an unknown author excludes nobody from reviewing.
    for preferred in job.get("preferred_models") or ():
        if str(preferred or "").strip():
            return str(preferred).strip()
    return ""


def review_busy_failure(job: dict[str, Any]) -> str | None:
    """The reviewer-busy cause on a delivered row, or None.

    Evidence is the worker's own structured record: ``result.review_state``
    with ``last_failure == reviewer_unavailable``, or a failure reason in the
    loop-teardown vocabulary. Prose-only, empty, truncated and 503 output are
    the same class: the reviewer could not answer."""
    state = review_queue.review_state(job) or {}
    if state and str(state.get("last_failure") or "").strip() == "reviewer_unavailable":
        return "reviewer_unavailable"
    blob = failure_blob(job)
    for name in ("reviewer_unavailable", "loop_unresolved"):
        if name in blob:
            return name
    return None


def delivery_verified(job: dict[str, Any]) -> bool:
    """Whether the row's own delivery check proved the work reached the branch.

    An explicit ``remote_verified: false`` is a NO; an absent field is also a
    no: ``waiting_review`` is only for work whose delivery is on record."""
    res = result_dict(job)
    value = res.get("remote_verified", job.get("remote_verified"))
    if isinstance(value, str):
        return value.strip().lower() in {"true", "yes", "1"}
    return value is True


def delivered_head(job: dict[str, Any]) -> str:
    """The delivered commit on a row: ``result.head_sha``, else the head commit."""
    res = result_dict(job)
    # Normalise each holder SEPARATELY: ``res.get(...) or job.get(...)`` picks the
    # result's placeholder over a valid job value, because the raw ``"none"``
    # string is truthy. The result wins only when it actually holds a head.
    head = _head_text(res.get("head_sha")) or _head_text(job.get("head_sha"))
    if head:
        return head
    commits = res.get("commits") or []
    if isinstance(commits, list) and commits:
        last = commits[-1]
        return _head_text(last.get("sha") if isinstance(last, dict) else last)
    return ""


def _head_text(value: Any) -> str:
    """A head sha as lowercase text, or ``""`` for no head.

    ``str(None)`` is the truthy string ``"none"``, so a row with no head used
    to satisfy every ``if delivered_head(job)`` guard and be handed to the
    review queue with a head of ``"none"``. The placeholder spellings a JSON
    round-trip leaves behind read as no head too."""
    if value is None:
        return ""
    text = str(value).strip().lower()
    return "" if text in {"", "none", "null"} else text


def preserved_held_ref(job: dict[str, Any]) -> str:
    """The ARGONAS holding ref a blocked delivery pushed, or ``""``.

    ORDER D1 (2026-11-19): a Codex delivery the review blocked is pushed to
    ``refs/hive-held/<job-id>`` (codex_delivery.push_held_ref), so the commits
    survive workspace reaping. Only a CONFIRMED push counts: ``held_ref_push``
    must carry ``pushed: true`` and a non-empty ref must be named. A failed or
    absent push proves nothing -- triage must keep treating that work as lost.
    """
    res = result_dict(job)
    delivery = res.get("codex_delivery")
    if not isinstance(delivery, dict):
        return ""
    push = delivery.get("held_ref_push")
    if not isinstance(push, dict) or push.get("pushed") is not True:
        return ""
    ref = delivery.get("held_ref") or push.get("held_ref")
    if not isinstance(ref, str) or not ref.strip():
        return ""
    return ref.strip()


# ── Classification ─────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Cause:
    """One classified cause for one row.

    ``name`` must be one of :data:`CAUSES`: the plan table in :func:`plan_for`
    and the audit records switch on it, so an invented name would classify a
    row into a branch that does not exist. ``detail`` is free text (it rides
    into the audit reason) and is not a cause name — e.g. ``capped_model`` and
    ``tier_too_low`` are model_problem DETAILS under ``unavailable_model``."""

    name: str
    detail: str = ""
    fields: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.name not in CAUSES:
            raise ValueError(f"unknown cause name {self.name!r}; expected one of {CAUSES}")


def row_has_verdict(job: dict[str, Any]) -> bool:
    """Whether the row already carries a review verdict.

    A verdict — whatever it says — is a decision already made about this work.
    Remediation never re-reviews or overturns one, so it is a no-op on such a
    row. ``has_verdict`` lets a caller supply a stricter check (e.g. one that
    also consults the review queue); this is the floor every caller gets."""
    res = result_dict(job)
    evidence = res.get("review_evidence") or job.get("review_evidence")
    if isinstance(evidence, dict) and evidence.get("verdict"):
        return True
    if isinstance(evidence, str) and evidence.strip():
        return True
    return bool(str(res.get("verdict") or job.get("verdict") or "").strip())


def is_empty_delivery(job: dict[str, Any]) -> bool:
    """Whether a WORK row delivered nothing: the branch is the base, untouched.

    All of: no commits, no changed files, and a recorded ``head_sha`` that
    equals the recorded ``base_sha``. A row missing either sha is NOT called
    empty (absence of proof is not proof), and a review/verify/triage row never
    is. Defined once in :func:`hive.review_queue.is_empty_delivery`."""
    return review_queue.is_empty_delivery(job)


def classify(
    job: dict[str, Any],
    *,
    has_verdict: Callable[[dict], bool] | None = None,
    roster: list[dict] | None = None,
    health: Callable[[dict], bool] | None = None,
    capped: set[str] | None = None,
) -> Cause | None:
    """The FIRST cause the row has, in fix-priority order, or None.

    Order matters: a row must be pointed at a real commit before its budget
    matters, and a row whose review was lost is only handed over once its
    delivery is proven. A row with no recognised cause is a no-op."""
    verdict_fn = has_verdict or row_has_verdict
    # The doctor's own verify job is gate EVIDENCE with deliberately no
    # head_branch: "fixing" its branch fields and requeueing it would turn a
    # read-only check into a commit-producing job. Its result is read as it is.
    if is_verify_kind(job):
        return None
    if composite_baseline_fields(job):
        return Cause(UNRESOLVABLE_REF, "composite_baseline", tuple(composite_baseline_fields(job)))
    status = str(job.get("status") or "")
    # An author that delivered NOTHING is rerun whatever its branch fields say
    # (live 2026-11-03: three failed ``followup:`` rows -- submitted with no
    # head_branch by design -- classified missing_branch, found "no provable
    # fix" and sat failed for hours; there was nothing to push or re-point).
    # A host pin is still cleared first (the rerun must be able to land elsewhere).
    if status in ("needs-review", "failed", "dead-letter") and is_empty_delivery(job) and not host_pin_fields(job):
        return Cause(EMPTY_DELIVERY, "no_commits_head_equals_base", ("retry_count",))
    # (b) only for a row whose branch fields are genuinely absent: a needs-review
    # row keeps the branch it delivered.
    fields = missing_branch_fields(job)
    if fields and status in ("failed", "dead-letter"):
        return Cause(MISSING_BRANCH, "branch_field:" + ",".join(fields), tuple(fields))
    pins = host_pin_fields(job)
    if pins:
        return Cause(HOST_PINNED, "eligible_hosts_pin", tuple(pins))
    # (g) before (d): FINISHED work is finished whether or not a re-run budget is
    # left. The proof is the row's own delivery check (``remote_verified``): the
    # commits are on the branch, only the review never ran, so spending a retry
    # on it would re-run work already done. A row whose delivery was never
    # verified has no such proof and is an infrastructure retry instead.
    # A review job is never itself reviewed: the causes that HAND a row to the
    # review queue (g, f) are skipped for it, and a review job with no field
    # fix to make is classified ``review_job`` (no action) instead of healthy,
    # so the audit names why the sweep left it alone.
    # An author that delivered nothing is rerun, never reviewed (see
    # EMPTY_DELIVERY). Placed before the review hand-over causes on purpose.
    if status in ("needs-review", "failed", "dead-letter") and is_empty_delivery(job):
        return Cause(EMPTY_DELIVERY, "no_commits_head_equals_base", ("retry_count",))
    review_job = review_queue.is_review_kind(job)
    busy = review_busy_failure(job)
    if busy and not review_job and delivered_head(job) and delivery_verified(job) and not verdict_fn(job):
        return Cause(WAITING_REVIEW, busy)
    if retry_budget_spent(job) and not verdict_fn(job):
        # A row that already carries a review verdict is not retryable at all:
        # re-running it would mint a second, competing review of work that has
        # been judged. The verdict is a human (or review-queue) decision.
        infra = infra_cause(job) or fixed_infra_cause(job)
        if infra:
            return Cause(INFRA_RETRIES, infra, ("max_retries",))
    if status in ("failed", "dead-letter") and stranded_workspace(job) and not review_job:
        return Cause(STRANDED_WIP, "workspace_preserved")
    # The HEALTH probe and the caller's cap set must reach the classifier: an
    # unavailable route is only visible through the probe, and reading it here
    # without them would classify a row against a roster nobody checked.
    problem = model_problem(
        job,
        roster=roster,
        health=health,
        capped={str(c).lower() for c in (job.get("capped_routes") or [])} | {str(c).lower() for c in (capped or ())},
    )
    if problem:
        return Cause(UNAVAILABLE_MODEL, problem, ("preferred_models", "max_cost_tier"))
    if review_job and status == "needs-review":
        return Cause(REVIEW_JOB, "needs-review")
    return None


# ── Markers, attempts and escalation (durable) ─────────────────────────────


def mark_key(job_id: str, cause: Cause | None = None, head: str = "") -> str:
    """The durable "already fixed for this shape" key for one row.

    The cause AND the head are in the key, so a row whose fields move again
    (a new head, a new cause) is a new remediation — and a re-read of the SAME
    row across sweeps hits the same key and is a no-op."""
    base = f"{_KEY_MARK}:{job_id}"
    if cause is None:
        return base
    tail = f":{head[:12]}" if head else ""
    return f"{base}:{cause.name}:{cause.detail}{tail}"


def _run_stamp(job: dict[str, Any]) -> str:
    """The row's current run (its claim/start time), '' when the bus recorded none."""
    for name in ("started_at", "claimed_at"):
        value = job.get(name)
        if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0:
            return str(int(value))
    return ""


def _attempt_key(job_id: str) -> str:
    return f"{_KEY_MARK}:attempts:{job_id}"


def escalation_key(job_id: str) -> str:
    return f"{_KEY_MARK}:escalated:{job_id}"


def attempts(state: Any, job_id: str) -> int:
    """How many automatic remediations this row has had (durable)."""
    value = state.value(_attempt_key(job_id), 0)
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def record_attempt(state: Any, job_id: str, at: float | None = None) -> int:
    """Count one remediation for this row and return the new total."""
    total = attempts(state, job_id) + 1
    state.set_value(_attempt_key(job_id), total, ttl=MARK_TTL_SEC)
    return total


def _marked_within(state: Any, key: str, ttl: float, now: float | None) -> bool:
    """Whether ``key`` was marked within ``ttl`` of ``now``.

    The MARKER carries its own stamp (``{"at": <module clock>}``) because the
    durable store records retention on ITS clock: the sweep runs on an injected
    clock, and a marker written with that clock's ``at`` would look decades old
    to the store and be pruned on the next write. The store therefore keeps the
    marker for its own TTL window, while freshness — the thing idempotency turns
    on — is judged here, on the clock that wrote it.

    A marker with no stamp (written by an older build) falls back to the store's
    own so it is never treated as infinitely fresh."""
    raw = state.value(key, None)
    if isinstance(raw, dict) and "at" in raw:
        stamped = raw.get("at")
    elif hasattr(state, "last_mark"):
        stamped = state.last_mark(key)
    else:
        stamped = raw if isinstance(raw, (int, float)) else None
    if stamped is None:
        return False
    # ``now`` unset must mean the REAL clock, never the marker's own stamp: a
    # marker compared against itself has an age of 0 and reads as fresh
    # forever. The marker carries its own stamp because it was written on the
    # module clock; only its AGE is judged here.
    reference = time.time() if now is None else float(now)
    try:
        age = reference - float(stamped)
    except (TypeError, ValueError):
        return False
    # A stamp in the FUTURE is not a recent fix: it is a clock that moved
    # backwards (or a forged stamp), and accepting it would suppress this
    # row's remediation until the wall clock caught up. Same rule as
    # ``recent_audit``: only a non-negative age inside the TTL counts.
    return 0 <= age <= ttl


def already_fixed(state: Any, key: str, *, now: float | None = None) -> bool:
    """Whether ``key`` was marked inside the module's TTL."""
    return _marked_within(state, key, MARK_TTL_SEC, now)


def mark_fixed(state: Any, key: str, *, at: float | None = None) -> None:
    """Record ``key`` as fixed, stamping the module clock it happened on."""
    stamp = time.time() if at is None else float(at)
    state.set_value(key, {"at": stamp}, ttl=MARK_TTL_SEC)


# ── The "second copy" of mutable fields on the row (``result.remediation``) ─
# The admin reclassify route archives and CLEARS the result when it requeues a
# row (FB51), so the audit trail also lives in the row's own reclassification
# reason — which the bus keeps — and in these keys on the CURRENT result.

AUDIT_KEY = "remediation"


def audit_events(job: dict[str, Any]) -> list[dict[str, Any]]:
    """The remediation audit trail recorded on the row (newest last)."""
    res = result_dict(job)
    block = res.get(AUDIT_KEY)
    if isinstance(block, dict):
        events = block.get("events")
        if isinstance(events, list):
            return [e for e in events if isinstance(e, dict)]
    if isinstance(block, list):
        return [e for e in block if isinstance(e, dict)]
    return []


def _audit_entry(cause: Cause, changes: dict[str, Any], reason: str, applied_at: float, action: str) -> dict:
    """One audit event: before/after per field plus the reason.

    Every entry is JSON-safe (it is written into the row's result and could be
    the only record of the change once the bus archives the old result)."""
    before = {name: change.get("before") for name, change in changes.items()}
    after = {name: change.get("after") for name, change in changes.items()}
    return {
        "at": float(applied_at),
        "cause": cause.name,
        "detail": cause.detail,
        "action": action,
        "reason": reason,
        "before": before,
        "after": after,
    }


# ── Field-fix plans (pure: testable without a bus) ─────────────────────────


@dataclass(frozen=True)
class Plan:
    """One remediation plan: the field changes to write and where the row goes.

    ``changes`` is ``{field: {"before": ..., "after": ...}}`` on the row's own
    result (the reclassify route takes no field patch), so the operator sees
    the exact edit. ``requeue`` says the row must go back to ``queued`` (which
    is what spends a retry); ``needs_review`` hands it to the review queue
    instead. ``reason`` is the audit reason, ``detail`` the human one-liner."""

    cause: Cause
    changes: dict[str, dict[str, Any]] = field(default_factory=dict)
    requeue: bool = False
    needs_review: bool = False
    override: bool = False
    override_reason: str = ""
    reason: str = ""
    detail: str = ""
    #: Push the preserved workspace HEAD to ``head_branch`` before the status
    #: move (a head branch missing on the remote; stranded WIP always does).
    push_workspace: bool = False

    @property
    def changed(self) -> bool:
        return bool(self.changes)


def _change(before: Any, after: Any) -> dict[str, Any]:
    return {"before": before, "after": after}


def plan_for(
    job: dict[str, Any],
    cause: Cause,
    *,
    default_branch: str | None,
    branch_exists: Callable[[str], bool] | None = None,
    roster: list[dict] | None = None,
    health: Callable[[dict], bool] | None = None,
    capped: set[str] | None = None,
    ref_exists: Callable[[str], bool] | None = None,
    resolve_ref: Callable[[str], str] | None = None,
    now: float | None = None,
) -> Plan | None:
    """The field fix for one classified cause, or None when it cannot apply.

    None means "escalate": a cause with no provable fix is never papered over
    with a guess (a branch nobody proved exists, a model nobody serves).

    A review job never gets a plan that hands it to the review queue, whatever
    cause a caller names: that is how a review of a review is minted. A verify
    child is gate EVIDENCE with no field fix of its own: its settlement is a
    status move (``_settle_finished_child``), never a plan."""
    if cause.name in (REVIEW_JOB, VERIFY_SETTLE):
        return None
    if cause.name in _REVIEW_HANDOVER_CAUSES and review_queue.is_review_kind(job):
        log.warning(
            "remediation: refused to hand review job %s (%s) to the review queue",
            str(job.get("id") or "")[:12],
            job.get("kind"),
        )
        return None
    if cause.name == UNRESOLVABLE_REF:
        head = repair_head(job, ref_exists=ref_exists, resolve_ref=resolve_ref)
        if not head:
            return None
        changes = {}
        for field_name in cause.fields:
            # ``result.<key>`` lives on the result dict; a bare ``<key>`` is a job
            # column (base_branch, head_branch, ...). Reading the wrong holder
            # yields a None "before" and patches the wrong place.
            holder = result_dict(job) if field_name.startswith("result.") else job
            key = field_name.split(".", 1)[-1]
            # The plan is keyed by the row's own field name: the qualifier is
            # how the CAUSE points at the holder, not part of the edit.
            changes[key] = _change(holder.get(key), head)
        # ONE key for the head: ``head_sha``, the row field the worker writes and
        # ``delivered_head`` reads. The executor takes ``{field: {before,
        # after}}`` and cannot parse a ``result.`` prefix, so the write must
        # never be qualified -- and the readers (``_fields_unchanged``, the
        # ``remediate_one`` harvest) assume that same name.
        changes["head_sha"] = _change(result_dict(job).get("head_sha"), head)
        return Plan(
            cause=cause,
            changes=changes,
            requeue=True,
            reason=f"unresolvable_baseline:{','.join(cause.fields)}->resolved_head:{head[:12]}",
            detail=f"replaced {','.join(cause.fields)} with the real head {head[:12]}",
        )
    if cause.name == MISSING_BRANCH:
        base = str(default_branch or "").strip()
        if not base or not _valid_branch(base):
            return None
        if branch_exists is not None:
            try:
                if not branch_exists(base):
                    return None
            except Exception:  # noqa: BLE001 -- an unreadable probe is not proof
                return None
        changes = {}
        for field_name in cause.fields:
            current = job.get(field_name)
            if field_name == "base_branch":
                changes[field_name] = _change(current, base)
            else:
                # A missing head branch on a failed job: the repo's default is
                # the only branch proven to exist, and the worker checks out a
                # fresh branch from it per the delivery policy.
                changes[field_name] = _change(current, base if not _valid_branch(current) else current)
        # A head branch that is well-formed but ABSENT on the remote is as
        # missing as an empty one: requeueing onto it re-fails the same way.
        # Repair it from the preserved workspace HEAD (pushed before the
        # requeue), or decline -- an unreadable probe is not proof either.
        head = str(job.get("head_branch") or "").strip()
        push = False
        if "head_branch" not in cause.fields and branch_exists is not None:
            try:
                head_present = bool(branch_exists(head))
            except Exception:  # noqa: BLE001 -- an unreadable probe is not proof
                return None
            if not head_present:
                if not stranded_workspace(job):
                    return None
                push = True
                changes["workspace_pushed"] = _change(False, True)
        return Plan(
            cause=cause,
            changes=changes,
            requeue=True,
            push_workspace=push,
            reason=f"missing_branch:{','.join(cause.fields)}->base_branch:{base}"
            + (f";head_branch:{head}->pushed_from_workspace" if push else ""),
            detail=f"set {','.join(cause.fields)} from the repo registry ({base}, verified on ARGONAS)"
            + (f"; pushed the preserved workspace HEAD to the missing {head}" if push else ""),
        )
    if cause.name == HOST_PINNED:
        hosts = list(job.get("eligible_hosts") or [])
        return Plan(
            cause=cause,
            changes={"eligible_hosts": _change(hosts, [])},
            requeue=True,
            reason=f"host_pinned:{','.join(str(h) for h in hosts)}->unpinned",
            detail=f"cleared the eligible_hosts pin ({', '.join(str(h) for h in hosts)} already failed this job)",
        )
    if cause.name == EMPTY_DELIVERY:
        spent = retry_budget_spent(job)
        changes: dict[str, dict[str, Any]] = {}
        override = False
        reason = f"empty_delivery:{cause.detail}"
        if spent:
            try:
                raised = int(job.get("max_retries") or 0) + 1
            except (TypeError, ValueError):
                raised = 1
            raised = max(raised, 1)
            changes["max_retries"] = _change(job.get("max_retries"), raised)
            override = True
        return Plan(
            cause=cause,
            changes=changes,
            requeue=True,
            override=override,
            override_reason=reason if override else "",
            reason=reason,
            detail="author delivered nothing (no commits, head == base): requeued to rerun the author, not reviewed",
        )
    if cause.name == INFRA_RETRIES:
        max_retries = job.get("max_retries")
        try:
            raised = max(int(max_retries or 0), 1)
        except (TypeError, ValueError):
            raised = 1
        reason = f"infra_retry:{cause.detail}"
        return Plan(
            cause=cause,
            changes={"max_retries": _change(max_retries, raised)},
            requeue=True,
            override=True,
            override_reason=reason,
            reason=reason,
            detail=f"requeued with override_max_retries ({cause.detail})",
        )
    if cause.name == UNAVAILABLE_MODEL:
        route = healthy_alternative(job, roster=roster, health=health, capped=capped)
        if route is None:
            return None
        # pin the launch name the worker zoder config serves (2026-11-09 06:20Z)
        model = review_queue.launch_name(route) or str(route.get("id") or route.get("model_id") or "")
        changes = {"preferred_models": _change(list(job.get("preferred_models") or []), [model])}
        current_tier = job.get("max_cost_tier")
        new_tier = route.get("cost_class")
        if (
            new_tier
            and _tier_index(new_tier) is not None
            and (_tier_index(current_tier) is None or _tier_index(current_tier) < _tier_index(new_tier))
        ):
            changes["max_cost_tier"] = _change(current_tier, new_tier)
        return Plan(
            cause=cause,
            changes=changes,
            requeue=True,
            reason=f"unavailable_model:{cause.detail}->{model}",
            detail=f"switched preferred_models to the healthy route {route.get('id')} ({model})",
        )
    if cause.name == STRANDED_WIP:
        workspace = stranded_workspace(job)
        branch = str(job.get("head_branch") or "").strip()
        if not workspace or not _valid_branch(branch):
            return None
        return Plan(
            cause=cause,
            changes={"workspace_pushed": _change(False, True)},
            needs_review=True,
            reason=f"stranded_wip:{branch}",
            detail=f"pushed the preserved workspace {workspace} to {branch}; handing the row to review",
        )
    if cause.name == WAITING_REVIEW:
        head = delivered_head(job)
        state = review_queue.review_state(job) or {}
        if state:
            # The worker already left the row in the review queue's shape; only
            # its status needs to follow.
            return Plan(
                cause=cause,
                changes={},
                needs_review=True,
                reason=f"review_busy:{cause.detail}",
                detail=f"handed to the review queue ({cause.detail})",
            )
        new_state = review_queue.make_review_state(
            author_model(job),
            [],
            last_failure=cause.detail,
            now=now,
        )
        return Plan(
            cause=cause,
            changes={"review_state": _change(None, new_state)},
            needs_review=True,
            reason=f"review_busy:{cause.detail}",
            detail=f"marked awaiting_review and handed to the review queue ({cause.detail}, head {head[:12]})",
        )
    return None


# ── Executors (injected side effects) ──────────────────────────────────────


def _fields_unchanged(job: dict[str, Any], plan: Plan) -> bool:
    """Whether every planned field already holds its target value.

    A row whose fields are correct is a no-op even if its marker expired: this
    is the idempotency's second line of defence, and it is what makes a second
    sweep over an already-fixed row cost nothing."""
    if not plan.changes:
        # A status-only move: idempotent when the status is already right. The
        # target is the plan's own (live 2026-11-02: an empty delivery's plan
        # moves to QUEUED and has no field change while the retry budget
        # holds; reading it as "already in needs-review" left two rows unrequeued).
        return str(job.get("status") or "") == ("queued" if plan.requeue else "needs-review")
    if plan.override:
        # The infra-retry plan only lifts ``max_retries`` to at least 1 (usually
        # leaving it as it is): the budget is spent and the OVERRIDE is the fix,
        # so "the field already holds its value" is not evidence of a fix.
        return False
    for field_name, change in plan.changes.items():
        key = field_name.split(".", 1)[-1]
        if field_name.startswith("result."):
            # ``result.<key>`` is the result dict, full stop.
            current = result_dict(job).get(key)
        elif key in result_dict(job):
            # The executor writes every bare row field onto the RESULT
            # (``plan_for``: "changes is {field: {before, after}} on the row's
            # own result"), so a result copy of the key is the one this plan
            # just wrote -- and the one that decides whether the write landed.
            #
            # It must be checked BEFORE the job column: a row fixed once can
            # still carry a stale copy of the same name on its column (the
            # legacy shape keeps ``baseline`` there), and reading that stale
            # copy reported a fixed row as unfixed -- so every sweep re-fixed
            # it until the 2-attempt cap escalated a healthy row.
            current = result_dict(job).get(key)
        elif key in job:
            # Not on the result: ``base_branch``/``head_branch``/... live on
            # the job column, and the plan's target for them is written there.
            current = job.get(key)
        else:
            current = None
        target = change.get("after")
        if current != target:
            return False
    return True


def recent_audit(job: dict[str, Any], cause: Cause, *, within: float = 3600.0, now: float | None = None) -> bool:
    """Whether the row already carries an audit event for this cause/head pair."""
    now = time.time() if now is None else float(now)
    for event in audit_events(job):
        if event.get("cause") != cause.name or event.get("detail") != cause.detail:
            continue
        try:
            age = now - float(event.get("at") or 0)
        except (TypeError, ValueError):
            continue
        # ``now - at < within`` is also true for every stamp in the FUTURE: a
        # clock-skewed (or forged) stamp would block the row's own fix for as
        # long as it sat ahead of the clock. A future stamp is not evidence of
        # a recent fix, so it is treated as stale.
        if 0 <= age < within:
            return True
    return False


@dataclass
class Outcome:
    """What :func:`remediate_one` did with one row (one structured log line)."""

    job_id: str
    status: str
    cause: str = ""
    detail: str = ""
    reason: str = ""
    changes: dict[str, Any] = field(default_factory=dict)
    attempts: int = 0
    error: str = ""

    def as_log(self) -> str:
        return json.dumps(
            {
                "event": "doctor.remediation",
                "job_id": self.job_id,
                "status": self.status,
                "cause": self.cause,
                "detail": self.detail,
                "reason": self.reason,
                "changes": self.changes,
                "attempts": self.attempts,
                "error": self.error or None,
            },
            sort_keys=True,
        )


def _handover_result(job: dict[str, Any], plan: Plan) -> dict[str, Any]:
    """The result dict the review hand-over hands over: the row's own result
    plus every planned ``after`` value.

    Production ``plan_for`` emits BARE row field names (``review_state``,
    ``head_sha``, ``baseline``), not ``result.<key>`` qualified ones; each is
    written straight onto the result dict. A qualified ``result.<key>`` key is
    nonetheless unpacked to its ``<key>`` before it is merged, so a future plan
    that spells the holder explicitly cannot leak a literal
    ``"result.review_state"`` key into the payload: ``doctor._remediate_apply_fields``
    posts ``{name: after}`` verbatim, and ``review_queue.review_state`` reads
    ``result["review_state"]``, not ``result["result.review_state"]``. The bare
    dialect is exercised end to end by
    ``test_r6_the_production_plan_key_is_bare_and_reaches_the_review_queue``;
    the qualified branch by ``test_r6_a_qualified_result_key_is_unpacked_into_the_handover``."""
    merged = dict(result_dict(job))
    for name, change in plan.changes.items():
        text = str(name)
        key = text.split(".", 1)[1] if text.startswith("result.") else text
        if key:
            merged[key] = change.get("after")
    return merged


#: The per-row lists ``POST /v1/admin/jobs/reclassify`` files a row under when
#: it did NOT move it (``hive/bus/routers/admin.py``).
_RECLASSIFY_REFUSALS = ("not_found", "skipped_done", "skipped_retry_budget", "skipped_conflict")


def _refusal(resp: Any, jid: str) -> str:
    """The refusal list the reclassify response filed ``jid`` under, or ``""``.

    Only an explicit refusal counts: a body without per-row lists is judged by
    its HTTP code alone."""
    if not isinstance(resp, dict):
        return ""
    for name in _RECLASSIFY_REFUSALS:
        listed = resp.get(name)
        if isinstance(listed, list) and jid in listed:
            return name
    ok = resp.get("ok")
    if isinstance(ok, list) and jid not in ok and any(isinstance(resp.get(n), list) for n in _RECLASSIFY_REFUSALS):
        return "not_ok"
    return ""


def _settled_work_parent(job: dict[str, Any], job_lookup: Callable[[str], dict | None] | None) -> dict | None:
    """The work row a review job reviewed, when that row is already settled.

    None when there is no lookup, no parent, the parent is unreadable, is itself
    a review job, or is still open: in each case no note is owed."""
    parent_id = str(job.get("parent_job_id") or "").strip()
    if not parent_id or job_lookup is None:
        return None
    try:
        parent = job_lookup(parent_id)
    except Exception:  # noqa: BLE001 -- an unreadable parent is no evidence it settled
        return None
    if not isinstance(parent, dict) or review_queue.is_review_kind(parent):
        return None
    if str(parent.get("status") or "") in _SETTLED_STATUSES:
        return parent
    return None


#: Why a finished child's parent no longer needs it, as the word the settlement
#: reason carries (live 2026-11-02: ~25 finished review/verify/triage children
#: stayed open forever because their parent was cancelled, merged away or
#: purged, and the old rule only ever named the gap and left the row alone).
_PARENT_GONE_CANCELLED = "cancelled"
_PARENT_GONE_DONE = "done"
_PARENT_GONE_MISSING = "missing"

#: The kinds a finished child report can have (the doctor's own children).
_CHILD_KIND_PREFIXES = ("review:", "triage:")
#: Child statuses this rule reads: it is in the queue or it failed there.
_CHILD_STATUSES = ("needs-review", "failed")
#: Verdicts that are a final report. Anything else is prose or a partial write.
_TERMINAL_VERDICTS = frozenset({"approve", "request_changes", "blocked", "reject"})


def _is_review_child(job: dict[str, Any]) -> bool:
    """Whether ``job`` is a review/triage child report (``needs-review`` or ``failed``).

    ``failed`` is included beside ``needs-review`` on purpose (live 2026-11-02:
    finished triage children land in both). This is only the SHAPE test -- the
    parent's state is what decides whether the child may be settled."""
    return str(job.get("status") or "") in _CHILD_STATUSES and str(job.get("kind") or "").startswith(
        _CHILD_KIND_PREFIXES
    )


def _child_result_terminal(job: dict[str, Any]) -> bool:
    """Whether the child's result carries a FINAL verdict (the record to keep).

    The bus's own normalisation (``review_verdict.child_verdict``) and the
    nested ``review_evidence.verdict`` are the same review. Prose, a verdict
    that is not one of :data:`_TERMINAL_VERDICTS`, and an empty result are not
    terminal: such a child has nothing to preserve and is left to the ordinary
    review-job handling."""
    from hive import review_verdict

    res = result_dict(job)
    evidence = res.get("review_evidence")
    verdict = review_verdict.child_verdict(res)
    if verdict is None and isinstance(evidence, dict) and isinstance(evidence.get("verdict"), dict):
        verdict = evidence["verdict"]
    return isinstance(verdict, dict) and review_verdict.normalize_verdict(verdict.get("verdict")) in _TERMINAL_VERDICTS


def _child_parent(job: dict[str, Any], job_lookup: Callable[[str], dict | None] | None) -> tuple[dict | None, bool]:
    """The parent row and whether the lookup ANSWERED (``(None, True)`` is a 404).

    ``(None, False)`` is "could not be read": an unreadable lookup is never
    evidence that the parent is gone, so a caller must fail closed on it."""
    if job_lookup is None:
        return None, False
    try:
        parent = job_lookup(str(job.get("parent_job_id") or ""))
    except Exception:  # noqa: BLE001 -- an unreadable parent is not a missing one
        return None, False
    if parent is not None and not isinstance(parent, dict):
        return None, False
    return parent, True


def _parent_settled_state(parent: dict[str, Any]) -> str:
    """The gone-parent word for a parent row, or ``""`` while it is still live.

    ``cancelled`` and ``done`` are the parent's own status; a parent that
    carries a FINISHED review (``review_state`` approved or request_changes)
    whose verdict was consumed is ``done`` too -- nothing is waiting on the
    child. Anything else is LIVE: a ``queued``/``offered``/``claimed``/
    ``running`` parent is waiting on exactly this child, so the child is work,
    never an orphan."""
    status = str(parent.get("status") or "").strip().lower()
    if status == _PARENT_GONE_CANCELLED:
        return _PARENT_GONE_CANCELLED
    if status == _PARENT_GONE_DONE or review_queue.is_resolved(review_queue.review_state(parent)):
        return _PARENT_GONE_DONE
    return ""


def _orphan_settle_reason(jid: str, parent_id: str, gone: str, kind: str = "") -> str:
    """The settle reason for an orphaned child: it names the parent state.

    A verify child keeps the word ``verify`` in its reason so an operator can
    tell a settled gate record from a settled review report at a glance."""
    what = "verify child" if str(kind or "").startswith("verify:") else "child"
    return (
        f"finished_child: orphan {what} settled with the existing admin reclassify -- parent {parent_id} is "
        f"{gone}; nobody is waiting on this child any more, record kept, no parent approval implied"
    )


def _child_requests_changes(job: dict[str, Any]) -> bool:
    """The child's own structured verdict is a request for changes."""
    word, _head = _review_word_and_head(result_dict(job))
    return word == "request_changes"


def _settle_finished_child(job, *, state, reclassify, job_lookup, now, dry_run):
    """Close a finished report through reclassify; cancellation preserves evidence.

    This does not approve the work parent. Only structured verdicts or a
    parent that is itself finished qualify; prose and unreadable lookups never
    do. A parent still OPEN (queued/offered/claimed/running) is the one thing
    this child exists for: it is never settled out from under it.

    A finished VERIFY child (the doctor's own ``verify:`` job) takes the same
    path once its record has been READ (:func:`read_verify_result`): live
    2026-11-02 every verify row the bus stamped ``needs-review`` /
    ``completion_evidence_missing`` stayed in triage forever and counted as a
    pending row on every sweep, long after its gates had been recorded. A
    record that is still unreadable is NOT settled: it keeps its bounded
    re-requests and its one escalation (``_request_verify``).

    Fail-closed orphan settlement (operator rule 2026-11-02): a finished
    ``review:`` / ``triage:`` child -- ``needs-review`` or ``failed``, with a
    TERMINAL result -- whose parent is ``cancelled``, ``done`` or a 404 is
    settled the same way; live 2026-11-02 ~25 such children sat in triage
    forever. Lane-B rows and lane-B parents are still never touched.
    """
    cause = REVIEW_JOB
    jid = str(job.get("id") or "")
    if is_verify_kind(job):
        cause = VERIFY_SETTLE
        reason = _read_verify_child_reason(job, job_lookup)
        if reason is None:
            return None
        if isinstance(reason, Outcome):
            return reason
    elif _is_review_child(job):
        if not job.get("parent_job_id"):
            return None
        parent, known = _child_parent(job, job_lookup)
        if isinstance(parent, dict) and is_lane_b_owned(parent):
            return Outcome(jid, SKIPPED, cause=REVIEW_JOB, reason="lane_b_owned_parent")
        if parent is not None and review_queue.is_review_kind(parent):
            # A review-kind parent carries its own commits: it is never waiting
            # on a child report, so the ordinary handling owns the row.
            return None
        if job_lookup is None:
            # No lookup wired: the report's own terminal verdict is the only
            # ground, exactly as before this rule existed. The parent could not
            # have answered, so it is not evidence of anything here.
            if not _child_result_terminal(job):
                return None
            reason = "finished_child: structured verdict retained; no parent approval implied"
        else:
            if not known:
                return Outcome(jid, NO_CHANGE, cause=REVIEW_JOB, reason="finished_child_parent_unknown")
            gone = _parent_settled_state(parent) if isinstance(parent, dict) else _PARENT_GONE_MISSING
            if not gone:
                # The parent is still open: it is waiting on exactly this
                # child, so the child is live work and never an orphan.
                return None
            if (
                isinstance(parent, dict)
                and str(parent.get("status") or "").strip().lower() not in _SETTLED_STATUSES
                and _child_requests_changes(job)
            ):
                # The parent is LIVE and only "resolved" by an earlier review: a
                # request for changes that finished later is an objection the
                # closure must still read (round-12 review), never an orphan.
                return None
            # The parent is gone, so nothing will ever read this child again:
            # settled out of the queue with the record kept, whether or not the
            # report is terminal. A terminal report is this rule's main target
            # (2026-11-02 ~25 rows); a non-terminal one was already settled
            # over a resolved parent long before it, and a purged parent keeps
            # the row settleable (see the verify path below).
            reason = _orphan_settle_reason(jid, str(job["parent_job_id"]), gone, str(job.get("kind") or ""))
    else:
        return None

    key = f"{_KEY_MARK}:finished_child:{jid}"
    if _marked_within(state, key, MARK_TTL_SEC, now):
        return Outcome(jid, NO_CHANGE, cause=cause, reason="finished_child_already_settled")
    if not REMEDIATE_ENABLED:
        return Outcome(jid, SKIPPED, cause=cause, reason="HIVE_DOCTOR_REMEDIATE=0")
    if dry_run or DRY_RUN:
        return Outcome(jid, DRY_WOULD_APPLY, cause=cause, reason=reason)
    if attempts(state, jid) >= MAX_AUTO_REMEDIATIONS:
        return Outcome(jid, CAPPED, cause=cause, reason="finished_child_attempt_cap")
    record_attempt(state, jid, at=now)
    code, resp = reclassify(jid, "cancelled", reason, False, "")
    if (
        code not in (200, 201, 204)
        or not isinstance(resp, dict)
        or jid not in resp.get("ok", [])
        or _refusal(resp, jid)
    ):
        return Outcome(jid, FAILED, cause=cause, reason=reason, error=f"finished_child_reclassify_http={code}")
    state.set_value(key, {"at": now}, ttl=MARK_TTL_SEC)
    return Outcome(jid, APPLIED, cause=cause, reason=reason)


def _read_verify_child_reason(job, job_lookup) -> str | Outcome | None:
    """The settle reason for a finished verify child, or None / an outcome.

    ``None`` means "not settleable, fall through untouched" -- the common case
    for a record that was never read, which the bounded re-requests and the one
    escalation own. An :class:`Outcome` is a decision already made (an unknown
    parent, a lane-B parent). A string is the reason a settlement may carry.

    Settling never rewrites the result: the verify record is gate EVIDENCE, and
    the status move is all that changes."""
    jid = str(job.get("id") or "")
    status = str(job.get("status") or "")
    if status not in _VERIFY_SETTLED or not job.get("parent_job_id"):
        return None
    repo, row_base = _row_gate_ids(job)
    payload = result_dict(job)
    base = verify_job_base(job) or str(payload.get("base") or row_base)
    tip = str(payload.get("tip") or delivered_head(job) or "")
    if not repo or not base:
        return None
    if read_verify_result(job, repo=repo, base=base, tip=tip) is None:
        # Never read: the bounded re-requests (and the one escalation) own it --
        # while its parent can still ask for them. A parent that was PURGED or
        # has settled will never re-request or read this record again (live
        # 2026-11-02: five verify rows of purged parents sat in triage
        # forever), so the row is settled with its record kept.
        if job_lookup is None:
            return None
        parent, known = _child_parent(job, job_lookup)
        if not known:
            return None
        if isinstance(parent, dict) and is_lane_b_owned(parent):
            return Outcome(jid, SKIPPED, cause=VERIFY_SETTLE, reason="lane_b_owned_parent")
        gone = _PARENT_GONE_MISSING if parent is None else _parent_settled_state(parent)
        if not gone:
            return None
        return _orphan_settle_reason(jid, str(job["parent_job_id"]), gone, str(job.get("kind") or "")) + (
            "; the record was never readable"
        )
    parent, known = _child_parent(job, job_lookup)
    if job_lookup is not None and not known:
        # An unreadable lookup is not evidence the parent is gone.
        return Outcome(jid, NO_CHANGE, cause=VERIFY_SETTLE, reason="finished_child_parent_unknown")
    if isinstance(parent, dict) and is_lane_b_owned(parent):
        return Outcome(jid, SKIPPED, cause=VERIFY_SETTLE, reason="lane_b_owned_parent")
    if parent is None:
        # A purged parent keeps the child settleable: its record is already read.
        return _orphan_settle_reason(jid, str(job["parent_job_id"]), _PARENT_GONE_MISSING, str(job.get("kind") or ""))
    gone = _parent_settled_state(parent)
    if gone:
        return _orphan_settle_reason(jid, str(job["parent_job_id"]), gone, str(job.get("kind") or ""))
    # The parent is still open: it asked for this verify and is waiting on it.
    return None


def _review_job_outcome(
    job: dict[str, Any],
    cause: Cause,
    *,
    state: Any,
    escalate: Callable[[dict, str], None],
    job_lookup: Callable[[str], dict | None] | None,
    now: float,
    dry_run: bool = False,
) -> Outcome:
    """A review job in triage: no field change, no status move, no hand-over.

    At most ONE escalation note per :data:`ESCALATE_TTL_SEC`, and only when the
    work row it reviewed is already settled (nothing is waiting on this review
    any more, so a human should close it)."""
    jid = str(job.get("id") or "")
    if _marked_within(state, escalation_key(jid), ESCALATE_TTL_SEC, now):
        return Outcome(job_id=jid, status=NO_CHANGE, cause=cause.name, detail=cause.detail, reason="review_job")
    parent = _settled_work_parent(job, job_lookup)
    if parent is None:
        return Outcome(job_id=jid, status=NO_CHANGE, cause=cause.name, detail=cause.detail, reason="review_job")
    why = (
        f"review job {jid} ({job.get('kind')}) is in needs-review but its work row "
        f"{parent.get('id')} is already {parent.get('status')}; a review job is never itself reviewed"
    )
    if dry_run:
        # A dry-run sweep must not broadcast, nor spend the once-per-TTL marker
        # the live sweep needs.
        return Outcome(job_id=jid, status=NO_CHANGE, cause=cause.name, detail=cause.detail, reason="review_job_dry_run")
    escalate(job, why)
    state.set_value(escalation_key(jid), {"at": now}, ttl=ESCALATE_TTL_SEC)
    return Outcome(job_id=jid, status=ESCALATED, cause=cause.name, detail=cause.detail, reason="review_job_settled")


#: Subject statuses that mean the subject is being worked on again: its next
#: head gets its own review, and a child of it is never settled here.
_SUBJECT_IN_PROGRESS = frozenset({"queued", "offered", "claimed", "running"})
#: Subject statuses with no review path at all: nothing will review it again.
_SUBJECT_NO_REVIEW = frozenset({"failed", "dead-letter"})


def _failed_review_reason(job: dict[str, Any]) -> str:
    """The failure word a failed review job carries (``failure_reason`` first)."""
    res = result_dict(job)
    word = str(res.get("failure_reason") or "").strip()
    if not word and isinstance(res.get("failure_reasons"), list):
        word = ",".join(str(w).strip() for w in res["failure_reasons"] if str(w or "").strip())
    if not word:
        word = str(res.get("loop_teardown") or "").strip()
    return (word or "unknown")[:120]


def _subject_waits_on(parent: dict[str, Any], jid: str) -> bool:
    """Whether the subject still treats ``jid`` as its in-flight review.

    The review queue's ``review_job_id``, the closure's strong review, and the
    worker's own ``auto_review_job_id`` until the queue consumed it: the same
    set :func:`doctor_closure.superseded_child_reason` treats as waiting."""
    res = result_dict(parent)
    pstate = res.get("review_state") if isinstance(res.get("review_state"), dict) else {}
    strong = pstate.get("strong_review") if isinstance(pstate.get("strong_review"), dict) else {}
    waiting = {str(pstate.get("review_job_id") or ""), str(strong.get("job_id") or "")}
    auto = str(res.get("auto_review_job_id") or "")
    if auto and auto != str(pstate.get("consumed_auto_review_job_id") or ""):
        waiting.add(auto)
    waiting.discard("")
    return jid in waiting


def _failed_review_decision(job: dict[str, Any], parent: dict[str, Any]) -> tuple[str, str]:
    """``(action, why)`` for a failed review job of a live, readable subject.

    ``action`` is ``cancel`` (the subject keeps a review path; ``why`` names
    it), ``needs_human`` (no other review path) or ``leave`` (the review queue
    still owns the decision; ``why`` is the outcome reason)."""
    jid = str(job.get("id") or "")
    status = str(parent.get("status") or "").strip().lower()
    if status in _SUBJECT_NO_REVIEW:
        return "needs_human", f"subject is {status}; nothing will review it again"
    if status in _SUBJECT_IN_PROGRESS:
        return "leave", "failed_review_subject_in_progress"
    if status != "needs-review":
        return "leave", "failed_review_subject_not_in_review"
    if _subject_waits_on(parent, jid):
        # The queue reads this child's outcome itself on its next pass: it
        # records the failure and schedules the retry (``_schedule_retry``).
        return "leave", "failed_review_owned_by_review_queue"
    state = review_queue.usable_review_state(parent)
    if state is None:
        # Not (yet) adopted by the queue: its next pass adopts the subject, and
        # this rule answers then. Nothing proves a review path before that.
        return "leave", "failed_review_subject_not_in_review_queue"
    if review_queue.is_resolved(state):
        consumed = {
            str((state.get(word) or {}).get("review_job_id") or "")
            for word in ("approved", "request_changes")
            if isinstance(state.get(word), dict)
        }
        if jid in consumed:
            return "cancel", "the subject already recorded this job's verdict"
        if _child_requests_changes(job):
            # Same guard as the finished-child rule: an objection that finished
            # after another review resolved the subject is left for the closure.
            return "leave", "failed_review_unconsumed_objection"
        return "cancel", "the subject's review already resolved on another review job"
    if state.get("parked_reason"):
        return "needs_human", f"subject is parked ({state.get('parked_reason')})"
    if review_queue.attempts_remain(state):
        return "cancel", (
            f"the review queue retries the subject (attempt {state.get('attempt')}/{state.get('max_attempts')})"
        )
    # Budget spent but not parked yet: the queue's next pass re-arms or parks it.
    return "leave", "failed_review_review_queue_deciding"


def _settle_failed_review(
    job: dict[str, Any],
    *,
    state: Any,
    reclassify: Callable[[str, str, str, bool, str], tuple[int, Any]],
    escalate: Callable[[dict, str], None],
    job_lookup: Callable[[str], dict | None] | None,
    now: float,
    dry_run: bool,
) -> Outcome | None:
    """Settle a FAILED ``review:`` job of a live subject (live 2026-11-03).

    Doctor-dispatched review jobs that ended ``failed`` (``loop_unresolved``,
    ``reviewer_unavailable``, ``review_unprovable``,
    ``delivery_integrity_check_failed``) were classified ``healthy_row`` and
    sat in the failed queue until the operator cancelled them by hand. A failed
    review job carries no author work; its SUBJECT is what matters, and the
    subject is re-reviewed through the review queue.

    ``None`` means "not this rule" (not a failed review job, no parent, no
    lookup wired, a review-kind parent, the switch off): the caller carries on
    exactly as before. Otherwise an :class:`Outcome`:

    * the subject still waits on this job, or nothing proves a review path yet
      (not adopted, budget spent but not parked, a subject being reworked, an
      unconsumed objection): ``no_change`` under a reason that says so;
    * the subject keeps a review path: cancelled through the existing admin
      reclassify, the reason naming the ``failure_reason``, the evidence
      logged on the outcome and kept in the durable marker;
    * the subject has no other review path: never cancelled, ``needs_human``,
      escalated once per :data:`ESCALATE_TTL_SEC`.

    Lane-B rows and lane-B parents are refused before this runs (the row by
    :func:`remediate_one`, the parent by :func:`_settle_finished_child`) and
    once more here; an unreadable parent never settles anything."""
    if not SETTLE_FAILED_REVIEWS:
        return None
    if str(job.get("status") or "") != "failed" or not review_queue.is_review_kind(job):
        return None
    parent_id = str(job.get("parent_job_id") or "").strip()
    if not parent_id or job_lookup is None:
        return None
    jid = str(job.get("id") or "")
    if is_lane_b_owned(job):
        # Already refused by ``remediate_one``; repeated so this rule never
        # depends on its caller for the lane-B guard.
        return Outcome(jid, SKIPPED, cause=REVIEW_JOB, reason="lane_b_owned")
    parent, known = _child_parent(job, job_lookup)
    if not known:
        return Outcome(jid, NO_CHANGE, cause=REVIEW_JOB, reason="failed_review_parent_unknown")
    if parent is None:
        return None  # a purged subject: the finished-child rule owns it
    if is_lane_b_owned(parent):
        return Outcome(jid, SKIPPED, cause=REVIEW_JOB, reason="lane_b_owned_parent")
    if review_queue.is_review_kind(parent):
        return None  # a review of a review: the ordinary review-job handling owns it
    action, why = _failed_review_decision(job, parent)
    if action == "leave":
        return Outcome(jid, NO_CHANGE, cause=REVIEW_JOB, reason=why)
    failure = _failed_review_reason(job)
    res = result_dict(job)
    evidence = {
        "failure_reason": failure,
        "kind": str(job.get("kind") or ""),
        "parent_job_id": parent_id,
        "parent_status": str(parent.get("status") or ""),
        "review_path": why if action == "cancel" else "",
        "error": str(res.get("error") or "")[:300],
        "head_sha": str(res.get("head_sha") or ""),
        "retry_count": job.get("retry_count"),
        "max_retries": job.get("max_retries"),
        "at": now,
    }
    if action == "needs_human":
        note = (
            f"failed review job {jid} ({job.get('kind')}) failed ({failure}) and its subject {parent_id} has no "
            f"other review path: {why}; not cancelled, a human decides"
        )
        if _marked_within(state, escalation_key(jid), ESCALATE_TTL_SEC, now):
            return Outcome(jid, NO_CHANGE, cause=REVIEW_JOB, reason="failed_review_needs_human")
        if not REMEDIATE_ENABLED:
            return Outcome(jid, SKIPPED, cause=REVIEW_JOB, reason="HIVE_DOCTOR_REMEDIATE=0")
        if dry_run or DRY_RUN:
            return Outcome(jid, NO_CHANGE, cause=REVIEW_JOB, reason="failed_review_needs_human_dry_run")
        escalate(job, note)
        state.set_value(escalation_key(jid), {"at": now, "evidence": evidence}, ttl=ESCALATE_TTL_SEC)
        return Outcome(jid, NEEDS_HUMAN, cause=REVIEW_JOB, reason=note, changes={"failed_review_evidence": evidence})
    reason = (
        f"failed_review: review job {jid} failed ({failure}); its subject {parent_id} keeps a review path "
        f"({why}); record kept, no approval implied"
    )
    key = f"{_KEY_MARK}:failed_review:{jid}"
    if _marked_within(state, key, MARK_TTL_SEC, now):
        return Outcome(jid, NO_CHANGE, cause=REVIEW_JOB, reason="failed_review_already_settled")
    if not REMEDIATE_ENABLED:
        return Outcome(jid, SKIPPED, cause=REVIEW_JOB, reason="HIVE_DOCTOR_REMEDIATE=0")
    if dry_run or DRY_RUN:
        return Outcome(jid, DRY_WOULD_APPLY, cause=REVIEW_JOB, reason=reason, changes={"status": "cancelled"})
    if attempts(state, jid) >= MAX_AUTO_REMEDIATIONS:
        return Outcome(jid, CAPPED, cause=REVIEW_JOB, reason="failed_review_attempt_cap")
    record_attempt(state, jid, at=now)
    code, resp = reclassify(jid, "cancelled", reason, False, "")
    if (
        code not in (200, 201, 204)
        or not isinstance(resp, dict)
        or jid not in resp.get("ok", [])
        or _refusal(resp, jid)
    ):
        return Outcome(jid, FAILED, cause=REVIEW_JOB, reason=reason, error=f"failed_review_reclassify_http={code}")
    state.set_value(key, {"at": now, "reason": reason, "evidence": evidence}, ttl=MARK_TTL_SEC)
    return Outcome(
        jid,
        APPLIED,
        cause=REVIEW_JOB,
        reason=reason,
        changes={"status": "cancelled", "failed_review_evidence": evidence},
    )


def remediate_one(
    job: dict[str, Any],
    *,
    state: Any,
    apply_fields: Callable[[str, dict[str, dict[str, Any]], str], tuple[int, Any]],
    reclassify: Callable[[str, str, str, bool, str], tuple[int, Any]],
    escalate: Callable[[dict, str], None],
    advance_review: Callable[[dict], Any] | None = None,
    rescue_workspace: Callable[[dict, str], tuple[bool, str]] | None = None,
    default_branch: Callable[[dict], str | None] | None = None,
    branch_exists: Callable[[str], bool] | None = None,
    ref_exists: Callable[[str], bool] | None = None,
    resolve_ref: Callable[[str], str] | None = None,
    roster: list[dict] | None = None,
    health: Callable[[dict], bool] | None = None,
    capped: set[str] | None = None,
    now: float | None = None,
    dry_run: bool = False,
    job_capped: Any = None,
    has_verdict: Callable[[dict], bool] | None = None,
    job_lookup: Callable[[str], dict | None] | None = None,
    mirror_probe: Callable[[dict[str, Any], str], str | None] | None = None,
) -> Outcome:
    """Classify and FIX one row. Never approves, merges or deletes.

    The three side effects are injected so the whole decision is testable
    without a bus: ``apply_fields`` writes the result fields on the row,
    ``reclassify`` performs the admin transition and ``escalate`` posts
    ``doctor.needs_review_stuck``. The attempt counter and the per-(row, cause,
    head) marker are durable, so two sweeps — or a restarted doctor — act once.

    ``job_lookup(job_id)`` (optional) reads another row; it is used only to see
    whether the work row a ``review_job`` reviewed is already settled, for the
    one escalation note such a row may get.

    ``mirror_probe(row, base)`` (optional) returns a workspace holding the row's
    delivered commits: it is what proves an ALREADY MERGED row before the row
    is settled. Unset, no row is settled on that ground (an older call site
    that never wired the mirror settles nothing).
    """
    jid = str(job.get("id") or "")
    # ``job_capped`` is the same caller-supplied set under its older name;
    # accepted so both call sites read naturally and neither silently drops it.
    capped = {str(c).lower() for c in (capped or ())} | {str(c).lower() for c in (job_capped or ())}
    now = time.time() if now is None else float(now)
    if not jid:
        return Outcome(job_id="", status=SKIPPED, reason="no_job_id")
    if is_lane_b_owned(job):
        return Outcome(job_id=jid, status=SKIPPED, reason="lane_b_owned")
    if str(job.get("status") or "") not in SCAN_STATUSES:
        return Outcome(job_id=jid, status=SKIPPED, reason="status_out_of_scope")
    settlement = _settle_finished_child(
        job, state=state, reclassify=reclassify, job_lookup=job_lookup, now=now, dry_run=dry_run
    )
    if settlement is not None:
        return settlement
    # A delivered row the orchestrator already merged is FINISHED: settle it
    # before any cause is classified, so it is neither re-reviewed nor re-queued.
    merged = _settle_merged_row(
        job,
        state=state,
        apply_fields=apply_fields,
        reclassify=reclassify,
        now=now,
        dry_run=dry_run,
        mirror_probe=mirror_probe,
        default_branch=default_branch,
    )
    if merged is not None:
        return merged
    cause = classify(
        job,
        has_verdict=has_verdict,
        roster=roster,
        health=health,
        capped={str(c).lower() for c in (job.get("capped_routes") or [])} | capped,
    )
    if cause is None:
        # A FAILED review job of a live subject (live 2026-11-03: it was
        # answered ``healthy_row`` and sat in the failed queue until cancelled
        # by hand). Only where no cause above applies: a fix the existing
        # retry logic can make (an infrastructure requeue, a host pin) keeps
        # precedence, exactly as before.
        failed_review = _settle_failed_review(
            job,
            state=state,
            reclassify=reclassify,
            escalate=escalate,
            job_lookup=job_lookup,
            now=now,
            dry_run=dry_run,
        )
        if failed_review is not None:
            return failed_review
        return Outcome(job_id=jid, status=NO_CHANGE, reason="healthy_row")
    if cause.name == REVIEW_JOB:
        return _review_job_outcome(
            job, cause, state=state, escalate=escalate, job_lookup=job_lookup, now=now, dry_run=dry_run
        )
    spent = attempts(state, jid)
    if spent >= MAX_AUTO_REMEDIATIONS:
        if not _marked_within(state, escalation_key(jid), ESCALATE_TTL_SEC, now):
            escalate(job, f"auto-remediation cap reached ({spent}/{MAX_AUTO_REMEDIATIONS}) for cause {cause.name}")
            state.set_value(escalation_key(jid), {"at": now}, ttl=ESCALATE_TTL_SEC)
            return Outcome(job_id=jid, status=ESCALATED, cause=cause.name, detail=cause.detail, attempts=spent)
        return Outcome(
            job_id=jid, status=SKIPPED, cause=cause.name, detail=cause.detail, reason="cap_reached", attempts=spent
        )
    plan = plan_for(
        job,
        cause,
        default_branch=default_branch(job) if default_branch else None,
        branch_exists=branch_exists,
        roster=roster,
        health=health,
        capped={str(c).lower() for c in (job.get("capped_routes") or [])} | capped,
        ref_exists=ref_exists,
        resolve_ref=resolve_ref,
        now=now,
    )
    if plan is None:
        return Outcome(job_id=jid, status=NO_CHANGE, cause=cause.name, detail=cause.detail, reason="no_provable_fix")
    key = mark_key(jid, cause, delivered_head(job))
    if cause.name == EMPTY_DELIVERY:
        # An empty rerun has the SAME head (head == base): the run's own start
        # stamp tells a new empty run from the one already requeued. The per-row
        # attempt cap above still bounds it (then the row escalates and parks).
        key += f":run{_run_stamp(job)}"
    if already_fixed(state, key, now=now) or recent_audit(job, cause, now=now) or _fields_unchanged(job, plan):
        return Outcome(job_id=jid, status=NO_CHANGE, cause=cause.name, detail=cause.detail, reason="already_fixed")
    event = _audit_entry(cause, plan.changes, plan.reason, now, "requeue" if plan.requeue else "needs_review")
    if dry_run:
        # ``changes`` on a dry-run outcome is the SHAPE the row would receive
        # (the same mapping ``apply_fields`` gets), not the audit before/after
        # wrapper: a dry run is the preview of the write, so it must read like
        # the write. Live outcomes keep the audit entry's shape.
        applied = {name: change.get("after") for name, change in plan.changes.items()}
        return Outcome(
            job_id=jid,
            status=DRY_WOULD_APPLY,
            cause=cause.name,
            detail=plan.detail,
            reason=plan.reason,
            changes=applied,
            attempts=spent,
        )
    # Side effect 1 (stranded WIP, or a head branch missing on the remote):
    # push the preserved workspace BEFORE anything is written. The plan records
    # ``workspace_pushed: True``; written ahead of a push that then failed (or
    # had no rescuer), that claim made ``_fields_unchanged`` read the row as
    # already fixed on every later sweep, so it was never pushed or moved again.
    if cause.name == STRANDED_WIP or plan.push_workspace:
        if rescue_workspace is None:
            return Outcome(
                job_id=jid,
                status=FAILED,
                cause=cause.name,
                detail=plan.detail,
                error="no_workspace_rescuer",
                attempts=spent,
            )
        pushed, note = rescue_workspace(job, str(job.get("head_branch") or ""))
        if not pushed:
            return Outcome(
                job_id=jid,
                status=FAILED,
                cause=cause.name,
                detail=plan.detail,
                reason=plan.reason,
                error=note[:200],
                attempts=spent,
            )
    # Side effect 2: the field changes on the row's result (audit trail included).
    code, resp = apply_fields(jid, plan.changes, plan.reason)
    if code not in (200, 201, 204):
        return Outcome(
            job_id=jid,
            status=FAILED,
            cause=cause.name,
            detail=plan.detail,
            reason=plan.reason,
            error=f"field_patch_http={code}",
            attempts=spent,
        )
    # Side effect 3: the status move, through the existing admin reclassify.
    target = "queued" if plan.requeue else "needs-review"
    code, resp = reclassify(jid, target, plan.reason, plan.override, plan.override_reason)
    if code not in (200, 201, 204):
        return Outcome(
            job_id=jid,
            status=FAILED,
            cause=cause.name,
            detail=plan.detail,
            reason=plan.reason,
            error=f"reclassify_http={code}",
            attempts=spent,
        )
    refused = _refusal(resp, jid)
    if refused:
        # The admin route answers 200 for a batch it partly REFUSED (no retry
        # budget without an override, a concurrent status change): the row
        # did not move, so this is not a fix and spends no attempt.
        return Outcome(
            job_id=jid,
            status=FAILED,
            cause=cause.name,
            detail=plan.detail,
            reason=plan.reason,
            error=f"reclassify_refused={refused}",
            attempts=spent,
        )
    total = record_attempt(state, jid, at=now)
    mark_fixed(state, key, at=now)
    if plan.needs_review and advance_review is not None:
        try:
            advance_review(
                {
                    **job,
                    "status": "needs-review",
                    # EVERY planned change, not just the bare row fields: the
                    # plan for a review hand-over writes the result field
                    # ``review_state`` (the block the review queue consumes), so
                    # filtering the ``result.*`` keys handed the queue a row
                    # whose state the fix had never delivered -- the remediation
                    # landed on the row and the review queue never saw it.
                    # ``_handover_result`` also unpacks a qualified
                    # ``result.<key>`` into its holder, so the hand-over can
                    # never produce a literal ``"result.review_state"`` key.
                    "result": _handover_result(job, plan),
                }
            )
        except Exception as exc:  # noqa: BLE001 -- the hand-over is retried by the queue sweep
            log.warning("remediation: review hand-over failed job=%s: %s", jid[:12], exc)
    return Outcome(
        job_id=jid,
        status=APPLIED,
        cause=cause.name,
        detail=plan.detail,
        reason=plan.reason,
        changes={k: v for k, v in event["after"].items() if k != "review_state"},
        attempts=total,
    )


# ── The sweep ──────────────────────────────────────────────────────────────


def _would_act(row: dict[str, Any], *, state: Any) -> bool:
    """Whether the sweep would attempt a fix on ``row`` (cheap, no side effects).

    Used only past the per-sweep cap, to tell a row that is being DEFERRED from
    one the sweep would never have touched anyway."""
    if is_lane_b_owned(row):
        return False
    if str(row.get("status") or "") not in SCAN_STATUSES:
        return False
    jid = str(row.get("id") or "")
    if jid and attempts(state, jid) >= MAX_AUTO_REMEDIATIONS:
        return False
    cause = classify(row)
    return cause is not None and cause.name != REVIEW_JOB


def remediation_revision(row: dict[str, Any]) -> str:
    """The remediate half's external inputs for ``row``: whether its failing host has room again.

    (Codex round 1: a cached ``no_change`` for an ENOSPC row must not outlive
    the host reporting free space.)"""
    if not _DISK_FULL_RE.search(failure_blob(row)):
        return ""
    host = failing_host(row)
    try:
        free = HOST_FREE_GB(host) if HOST_FREE_GB is not None and host else None
    except Exception:  # noqa: BLE001 -- unreadable: its own value
        free = None
    if not isinstance(free, (int, float)) or isinstance(free, bool):
        return "free:unknown"
    return f"free:{free >= ENOSPC_MIN_FREE_GB}"


def _skip_extra(skip_extra: Callable[[dict], str] | None, row: dict[str, Any]) -> str:
    """The half's external revision for ``row`` ('' when none or unreadable)."""
    if skip_extra is None:
        return ""
    try:
        return str(skip_extra(row) or "")
    except Exception as exc:  # noqa: BLE001 -- unreadable: a unique value, so nothing is skipped
        log.warning("eval skip: external revision of %s unreadable: %s", str(row.get("id") or "")[:12], exc)
        return f"unreadable:{time.time()}"


def sweep(
    rows: list[dict[str, Any]],
    *,
    state: Any,
    apply_fields: Callable[[str, dict[str, dict[str, Any]], str], tuple[int, Any]],
    reclassify: Callable[[str, str, str, bool, str], tuple[int, Any]],
    escalate: Callable[[dict, str], None],
    advance_review: Callable[[dict], Any] | None = None,
    rescue_workspace: Callable[[dict, str], tuple[bool, str]] | None = None,
    default_branch: Callable[[dict], str | None] | None = None,
    branch_exists: Callable[[str], bool] | None = None,
    ref_exists: Callable[[str], bool] | None = None,
    resolve_ref: Callable[[str], str] | None = None,
    roster: list[dict] | None = None,
    health: Callable[[dict], bool] | None = None,
    capped: set[str] | None = None,
    now: float | None = None,
    dry_run: bool = False,
    max_per_sweep: int | None = None,
    job_capped: Any = None,
    job_lookup: Callable[[str], dict | None] | None = None,
    skip: Any = None,
    skip_extra: Callable[[dict], str] | None = None,
) -> dict[str, Any]:
    """Remediate every fixable row in ``rows``, capped.

    ``skip`` (a :class:`doctor_idle.EvalSkip`) answers an unchanged row with
    its last ``no_change`` outcome instead of evaluating it again
    (``skipped_unchanged`` in the summary); ``skip_extra(row)`` adds the
    half's external revision to the row's fingerprint.

    Oldest first (the longest-stuck row drains first) and at most
    ``max_per_sweep`` APPLIED rows per pass; the rest are counted ``deferred``
    and picked up by the next sweep. One bad row never stops the pass."""
    now = time.time() if now is None else float(now)
    cap = MAX_REMEDIATIONS_PER_SWEEP if max_per_sweep is None else int(max_per_sweep)
    ordered = sorted(
        [r for r in rows or [] if isinstance(r, dict)],
        key=lambda r: (
            r.get("ended_at") or r.get("last_update_at") or r.get("started_at") or 0,
            str(r.get("id") or ""),
        ),
    )
    summary: dict[str, Any] = {
        "scanned": len(ordered),
        APPLIED: 0,
        "dry_run": bool(dry_run),
        "capped": cap,
    }
    #: Rows already handled in THIS pass. A caller that lists the same row twice
    #: must not remediate it twice: the durable marker covers the next sweep, and
    #: this covers the rest of this one.
    handled: set[str] = set()
    for row in ordered:
        row_id = str(row.get("id") or "")
        if row_id and row_id in handled:
            continue
        if row_id:
            handled.add(row_id)
        if summary[APPLIED] >= cap:
            # Only a row the sweep WOULD have acted on is deferred; a healthy or
            # out-of-scope row is counted by its own outcome, cap or no cap.
            if _would_act(row, state=state):
                summary["deferred"] = summary.get("deferred", 0) + 1
            else:
                summary["skipped"] = summary.get("skipped", 0) + 1
            continue
        extra = _skip_extra(skip_extra, row) if skip is not None else ""
        cached = skip.lookup("remediate", row, extra=extra, now=now) if skip is not None else None
        try:
            outcome = (
                cached
                if cached is not None
                else remediate_one(
                    row,
                    state=state,
                    apply_fields=apply_fields,
                    reclassify=reclassify,
                    escalate=escalate,
                    advance_review=advance_review,
                    rescue_workspace=rescue_workspace,
                    default_branch=default_branch,
                    branch_exists=branch_exists,
                    ref_exists=ref_exists,
                    resolve_ref=resolve_ref,
                    roster=roster,
                    health=health,
                    capped=capped,
                    now=now,
                    dry_run=dry_run,
                    job_capped=job_capped,
                    job_lookup=job_lookup,
                )
            )
        except Exception as exc:  # noqa: BLE001 -- one row must not stop the sweep
            summary["errors"] = summary.get("errors", 0) + 1
            log.error("remediation failed job=%s: %s", str(row.get("id"))[:12], exc)
            continue
        if cached is not None:
            summary["skipped_unchanged"] = summary.get("skipped_unchanged", 0) + 1
        elif skip is not None and not dry_run:
            skip.remember("remediate", row, outcome, extra=extra, now=now)
        # One counter per outcome, and ``applied`` IS the APPLIED counter: it is
        # what the cap is measured against, so counting it twice would let the
        # cap through at half the configured size.
        if outcome.status == QUOTA_WAIT:
            summary[WAITING_FOR_QUOTA] = summary.get(WAITING_FOR_QUOTA, 0) + 1
        if outcome.status == FOLLOW_UP and outcome.attempts:
            # One row can record SEVERAL non-blocking findings: the count is
            # the findings written, not the rows that wrote them.
            summary[FOLLOW_UP] = summary.get(FOLLOW_UP, 0) + int(outcome.attempts)
        else:
            summary[outcome.status] = summary.get(outcome.status, 0) + 1
        summary.setdefault("causes", {})
        if outcome.cause:
            summary["causes"][outcome.cause] = summary["causes"].get(outcome.cause, 0) + 1
        if cached is None:
            log.info(outcome.as_log())
    return summary


# ── Continuation rounds: GRIND UNTIL GREEN (operator 2026-11-01, amended) ───
# The orchestrator ran this loop by hand: a cross-family review asked for
# changes, a fix job carried the findings onto the branch, and the new head
# went back to the review queue like any other delivery. The doctor now runs
# it, BOUNDED, with alternating fix-in-place reviewers.
#
# GREEN is objective: the merged-tree suite is clean AND the import preflight
# is clean AND a STRONG reviewer family returns a structured APPROVE on the
# exact head. Only high/critical findings block; medium/low are recorded as a
# follow-up row and never re-open the loop. Each round reviews the DELTA since
# the last reviewed head plus whether the prior blocking findings were
# resolved. Hard limits (rounds, spend, hourly brake, stall by fingerprint)
# each escalate ONCE with the evidence and stop.
#
# Conflicts and merged-tree FAILURES are NOT repaired here: they belong to the
# merge-pass tool (fleet-ops). Only the review-driven path lives in this module.

#: Hard cap on rounds per work row (``HIVE_DOCTOR_GRIND_MAX_ROUNDS``). Past it
#: the row is escalated ONCE with its round count, findings and spend.
GRIND_MAX_ROUNDS_DEFAULT = 6


def _env_count(name: str, default: int) -> int:
    """A non-negative count from the environment; an unreadable value is the default."""
    try:
        return max(int(str(os.environ.get(name, "")).strip()), 0)
    except ValueError:
        return default


GRIND_MAX_ROUNDS = _env_count("HIVE_DOCTOR_GRIND_MAX_ROUNDS", GRIND_MAX_ROUNDS_DEFAULT)

#: Where the pre-2026-11-01 build read the old two-round rule; unused by the
#: grind loop, kept only so an operator env file that still sets it is not a
#: silent no-op (``docs/DOCTOR_REMEDIATION.md``).
_CONTINUATION_MAX_ROUNDS_ENV = "HIVE_DOCTOR_CONTINUATION_MAX_ROUNDS"

#: New continuation jobs one sweep may submit (a dry run previews as many).
CONTINUATION_MAX_PER_SWEEP = int(os.environ.get("HIVE_DOCTOR_CONTINUATION_MAX_PER_SWEEP", "3"))


#: The global brake: continuation jobs the doctor may create per rolling hour
#: across ALL rows. Counted in its own durable record, so it holds when every
#: per-row record (lineage, rounds, markers) has been lost. ``0`` creates none.
CONTINUE_MAX_PER_HOUR = _env_count("HIVE_DOCTOR_CONTINUE_MAX_PER_HOUR", 6)
HOURLY_WINDOW_SEC = 3600.0

#: Outcomes of the continuation guards. ``refused``: the doctor will not create
#: a job for this row (lineage unknown, store not durable); ``throttled``: the
#: hourly brake is reached.
REFUSED = "refused"
THROTTLED = "throttled"
LINEAGE_UNKNOWN = "lineage_unknown"
DURABLE_STATE_UNAVAILABLE = "durable_state_unavailable"

#: The standing instruction every continuation brief carries, verbatim.
CONTINUATION_INSTRUCTION = (
    "verify every finding against source first; failing test first when it holds; "
    "pinning test and a note when it does not; never change correct code to satisfy a "
    "disproved claim; push your final HEAD and confirm with git ls-remote"
)

#: ``idempotency_key`` prefix of a continuation job: ``<prefix>:<root>:r<N>:<tip12>``.
CONTINUATION_KEY_PREFIX = "doctor-continuation"
_CONTINUATION_KEY_RE = re.compile(r"^doctor-continuation:(?P<root>[^:]+):r(?P<round>\d+):")
_ROUND_SUFFIX_RE = re.compile(r"-r\d+$")

#: ``idempotency_key`` prefix of a GRIND job (operator 2026-11-01): the fix or
#: the follow-up review of one round, ``<prefix>:<root>:<fix|review>:r<N>:<tip12>``.
GRIND_KEY_PREFIX = "doctor-grind"
#: ``idempotency_key`` prefix of a follow-up row for a NON-BLOCKING finding:
#: ``<prefix>:<work row>:<fingerprint digest>:<reviewed head12>``.
FOLLOW_UP_KEY_PREFIX = "doctor:followup"

#: Severity order for picking the BEST request_changes review (most severe first).
_SEVERITY_RANK = {"critical": 0, "blocker": 0, "high": 1, "medium": 2, "moderate": 2, "low": 3, "info": 4, "nit": 5}

_APPROVE_WORDS = frozenset({"approve", "approved", "pass", "lgtm"})
_CHANGES_WORDS = frozenset({"request_changes", "changes_requested", "reject", "fail", "blocked"})

#: Severities that BLOCK green and re-open the loop. Every other severity is
#: recorded as a follow-up row and never blocks (operator 2026-11-01).
BLOCKING_SEVERITIES = frozenset({"critical", "blocker", "high"})

#: The STRONG reviewer families (operator 2026-11-01): muse (meta), deepseek,
#: Codex review-only per its ladder (openai) and opus. A local route
#: (cerberus-reviewer/gpt-oss-20b, qwen38, gemma, nemotron) may review and
#: request changes, but its approve never counts toward green. Both Astra
#: versions are reserved for explicitly authorized Codex jobs.
STRONG_REVIEW_FAMILIES = ("deepseek", "meta", "openai", "opus")
STRONG_NEVER_MODELS = frozenset({"gpt-6-astra", "gpt-6.2-astra"})
#: Families the fleet-ops merge-pass quorum ALSO counts as strong (2026-11-02:
#: minimax, nvidia-nemotron-ultra, glm). For these the quorum's own reading of
#: the model name decides, model by model: ``MiniMax-M3`` and Nemotron Ultra
#: are strong there, a local ``nemotron35`` is not, and a GLM spelling the
#: quorum does not alias (``z-ai/glm-5.3``) is not either -- so the doctor never
#: counts an approve the merge pass would refuse, and never refuses one it
#: would count. MiMo (``xiaomi``) is never a reviewer and is not listed.
#: ``anthropic`` and ``xai`` (2026-11-02, the doctor's Anthropic and xAI review
#: routes) are decided the same way: strong only once the quorum names them.
QUORUM_DECIDES_FAMILIES = ("minimax", "nvidia", "zhipu", "anthropic", "xai")
#: Opus is a model, not something the family table names: it answers
#: ``model:claude-opus-...`` (or ``anthropic``), neither of which is a family
#: the operator's strong list can be spelled with. It is recognised here, and
#: ONLY here, so the strong list stays the operator list.
_OPUS_RE = re.compile(r"claude[-_.]?opus|^opus", re.IGNORECASE)
#: The codex ladder is review-only: ``codex_job_allowed`` decides the rest.
CODEX_STRONG_ROUTE = review_queue.CODEX_ROUTE_ID

#: Per-row spend cap (USD) across the grind loop. 0/negative disables the cap;
#: an unreadable value is the default.
GRIND_MAX_SPEND_DEFAULT = 12.0


def _env_float(name: str, default: float) -> float:
    """A float from the environment; an unreadable value is the default."""
    try:
        return float(str(os.environ.get(name, "")).strip())
    except ValueError:
        return default


GRIND_MAX_SPEND_USD = _env_float("HIVE_DOCTOR_GRIND_MAX_SPEND_USD", GRIND_MAX_SPEND_DEFAULT)
#: Lines a fix round may add before it is rejected (``HIVE_DOCTOR_GRIND_DIFF_BUDGET``).
GRIND_DIFF_BUDGET = _env_count("HIVE_DOCTOR_GRIND_DIFF_BUDGET", 400)

#: Outcomes of the grind loop beyond the field-fix ones.
GREEN = "green"  # green proved on the head: nothing left to fix
STALLED = "stalled"  # the same finding fingerprint in two rounds
QUOTA_WAIT = "waiting_for_quota"  # every route answered a provider quota wall
WAITING_FOR_QUOTA = QUOTA_WAIT  # the sweep summary key for the same wait
REJECTED = "rejected"  # a fix commit failed the test-integrity guard
FOLLOW_UP = "follow_up"  # a non-blocking finding recorded as its own row
FIX = "fix"  # a blocking finding handed to a fix job
REVIEW = "review"  # the follow-up review of that fix (a different family)
#: Why a row is not green (``green_verdict``'s ``why``).
SUITE_NOT_CLEAN = "suite_not_clean"
PREFLIGHT_NOT_CLEAN = "import_preflight_not_clean"
GATES_UNKNOWN = "gates_unknown"
NO_STRONG_APPROVE = "no_strong_approve"


def _text(value: Any) -> str:
    return value.strip() if isinstance(value, str) else ("" if value is None else str(value).strip())


def _finding_location(finding: dict[str, Any]) -> str:
    """``path:line`` (or ``path``) of a finding, '' when it names no place.

    Three producer spellings: a ``location`` string, a ``location`` object
    (``path``/``file`` + ``line``) and top-level ``file``/``path`` + ``line``."""
    loc = finding.get("location")
    if isinstance(loc, str) and loc.strip():
        return loc.strip()
    holder = loc if isinstance(loc, dict) else finding
    path = _text(holder.get("path") or holder.get("file"))
    if not path:
        return ""
    line = _text(holder.get("line") or holder.get("start_line"))
    return f"{path}:{line}" if line else path


def _normalise_finding(raw: Any) -> dict[str, str] | None:
    """One located finding as ``{severity, location, title, body}`` -- or None.

    Values are carried VERBATIM (stripped only): the brief quotes them. A
    finding with no location, or with neither a title nor a body, is not
    actionable and is dropped."""
    if not isinstance(raw, dict):
        return None
    location = _finding_location(raw)
    title = _text(raw.get("title") or raw.get("summary"))
    body = _text(
        raw.get("body") or raw.get("detail") or raw.get("description") or raw.get("message") or raw.get("note")
    )
    if not location or not (title or body):
        return None
    severity = _text(raw.get("severity") or raw.get("level")).lower() or "unspecified"
    return {"severity": severity, "location": location, "title": title, "body": body}


def _finding_lists(result: Any, depth: int = 0) -> list[list]:
    """Every list of findings a review result carries, in a stable order.

    Read where the producers write them: the result itself, the legacy
    ``verdict`` dict, the worker's ``reviewer`` record, ``review_evidence`` (and
    its per-reviewer entries -- an APPROVING reviewer's notes are not requested
    changes), the loop log's last iteration, and a JSON ``tail``/``stdout``."""
    if not isinstance(result, dict) or depth > 1:
        return []
    out: list[list] = []

    def add(value: Any) -> None:
        if isinstance(value, list):
            out.append(value)

    def from_reviewers(entries: Any) -> None:
        for entry in entries if isinstance(entries, list) else []:
            if not isinstance(entry, dict):
                continue
            word = _text(entry.get("verdict")).lower().replace("-", "_")
            if word in _APPROVE_WORDS:
                continue
            add(entry.get("findings"))

    add(result.get("findings"))
    from_reviewers(result.get("reviewers"))
    for key in ("verdict", "reviewer", "review_evidence"):
        holder = result.get(key)
        if not isinstance(holder, dict):
            continue
        add(holder.get("findings"))
        from_reviewers(holder.get("reviewers"))
        inner = holder.get("verdict")
        if isinstance(inner, dict):
            add(inner.get("findings"))
    iterations = result.get("log") or result.get("iterations")
    if isinstance(iterations, list) and iterations and isinstance(iterations[-1], dict):
        add(iterations[-1].get("findings") or iterations[-1].get("unresolved_findings"))
    for key in ("tail", "stdout"):
        text = result.get(key)
        if isinstance(text, str) and text.strip()[:1] == "{":
            try:
                parsed = json.loads(text)
            except ValueError:
                continue
            out.extend(_finding_lists(parsed, depth + 1))
    return out


def located_findings(result: Any) -> list[dict[str, str]]:
    """The located findings of one review result, normalised and de-duplicated."""
    found: list[dict[str, str]] = []
    seen: set[tuple[str, str, str, str]] = set()
    for entries in _finding_lists(result):
        for raw in entries:
            finding = _normalise_finding(raw)
            if finding is None:
                continue
            key = (finding["severity"], finding["location"], finding["title"], finding["body"])
            if key not in seen:
                seen.add(key)
                found.append(finding)
    return found


def blocking_findings(findings: list[dict[str, str]]) -> list[dict[str, str]]:
    """The findings that BLOCK green: ``high`` and ``critical`` only.

    Operator 2026-11-01: "Only high and critical findings block; medium/low
    findings are recorded as a follow-up row and never re-open the loop." An
    unlabelled severity (``unspecified``) is not a claim of severity, so it is
    recorded and does not block; it never reads as high."""
    return [f for f in findings if str(f.get("severity") or "").strip().lower() in BLOCKING_SEVERITIES]


def finding_fingerprint(finding: dict[str, str]) -> str:
    """A stable identity for one finding: its location and its normalized title.

    Severity is NOT part of it: a reviewer that re-raises the same defect at a
    lower severity has still not fixed it, and the stall detector must see one
    fingerprint, not two."""
    location = str(finding.get("location") or "").strip().lower()
    title = " ".join(str(finding.get("title") or finding.get("body") or "").lower().split())
    return f"{location}|{title}"


def finding_fingerprints(findings: list[dict[str, str]]) -> list[str]:
    """The fingerprints of ``findings``, de-duplicated, in order."""
    out: list[str] = []
    for finding in findings:
        fingerprint = finding_fingerprint(finding)
        if fingerprint not in out:
            out.append(fingerprint)
    return out


def is_strong_reviewer(model: Any, *, job: dict | None = None) -> bool:
    """Whether ``model`` is a STRONG reviewer family (operator 2026-11-01).

    Strong: muse (``meta``), ``deepseek``, Codex on its own ladder (review-only,
    ``openai``), ``opus``, and every model the merge-pass quorum counts in the
    families it adds (``QUORUM_DECIDES_FAMILIES``: MiniMax, Nemotron Ultra,
    GLM). Local routes -- ``gpt-oss-20b`` on CERBERUS, ``qwen38``, gemma, a
    local nemotron -- may review but never count; either Astra version
    never counts, authorized or not (it is the codex authorization model, not
    a reviewer). An unknown model is its own family and is not strong."""
    name = str(model or "").strip()
    if not name or name.lower() in STRONG_NEVER_MODELS:
        return False
    if review_policy.enabled():
        # Operator 2026-11-09 "strength floors": with the work in hand, a reviewer is strong for it only when
        # its SWE/Elo strength (zoder corpus) meets the work's tier floor. TYDEUS qwen38 is a strong local
        # reviewer for the tiers it meets (the merge pass counts the qwen family); never without a job.
        if job is not None and not review_policy.reviewer_eligible(name, review_policy.tier_of(job)):
            return False
        if review_queue.family_of(name) == "alibaba":
            return job is not None
        if name.lower().startswith(("gemini", "google/gemini")):
            # Gemini (operator 2026-11-09): strong for the work whose floor it clears (checked above)
            return job is not None
    if _OPUS_RE.search(name):
        return True
    if name.lower() == CODEX_STRONG_ROUTE or name.lower().startswith("codex"):
        # Review-only per the ladder: the ladder model, not the authorization
        # model and not an operator-authorized one.
        return review_queue.codex_job_allowed(None, name, job=job or {})
    family = review_queue.family_of(name)
    if family in QUORUM_DECIDES_FAMILIES:
        from hive.workers import doctor_closure

        return doctor_closure.quorum_strong(name)
    if family not in STRONG_REVIEW_FAMILIES:
        return False
    if family == "openai":
        # An OPENAI-family local route (cerberus gpt-oss-20b, or any other
        # ``gpt-oss`` build) is a LOCAL reviewer: it reviews, it never greens.
        return name.lower().startswith(("gpt-6", "codex")) and review_queue.codex_job_allowed(None, name)
    return True


def fixer_families(models: list[str]) -> list[str]:
    """The families of reviewers that REQUESTED CHANGES (branch authors of fixes).

    A reviewer that asked for changes on a head caused a fix commit to be
    written for it: it is a FIXER, and its approve of the resulting head can
    never carry the row to green."""
    return sorted({review_queue.family_of(m) for m in models if review_queue.family_of(m)})


def _review_models(review: dict[str, Any], res: dict[str, Any]) -> list[str]:
    """The reviewer models of one review row (verdict record first, then the claim).

    The CLAIM always rides along when it names a model: a row run by a LOCAL
    route must never be re-read as strong because its verdict record named only
    a provider ladder model, and a local reviewer must never count as a fixer's
    cross-family partner (operator 2026-11-01)."""
    from hive import review_record

    names: list[str] = []
    reviewer = res.get("reviewer")
    if isinstance(reviewer, dict):
        for name in [reviewer.get("model"), *(reviewer.get("models") or [])]:
            text = review_record._named(name)
            if text and text not in names:
                names.append(text)
    for holder in (res.get("review_evidence"), res):
        for name in review_record.evidence_reviewers(holder):
            if name not in names:
                names.append(name)
    verdict = res.get("verdict")
    if isinstance(verdict, dict):
        for name in review_record.evidence_reviewers(verdict):
            if name not in names:
                names.append(name)
    if not names:
        claimed = review_record._named(review.get("claimed_model"))
        if claimed:
            names.append(claimed)
    elif review.get("claimed_model"):
        # The CLAIM rides along: a row run by a LOCAL route must never be
        # re-read as strong because its verdict record named only a provider
        # ladder model, and a local reviewer must never count as a fixer's
        # cross-family partner (operator 2026-11-01).
        claimed = review_record._named(review.get("claimed_model"))
        if claimed and claimed not in names:
            names.append(claimed)
    return names


def _review_word_and_head(res: dict[str, Any]) -> tuple[str, str]:
    """``(verdict, reviewed head)`` of one review result ('' when unknown)."""
    from hive import review_verdict

    read = review_verdict.child_verdict(res)
    word = review_verdict.normalize_verdict(read.get("verdict")) if read else ""
    head = _text(read.get("head") or read.get("head_sha")) if read else ""
    if not word:
        evidence = res.get("review_evidence") if isinstance(res.get("review_evidence"), dict) else {}
        words = [
            review_verdict.normalize_verdict(e.get("verdict"))
            for e in evidence.get("reviewers") or []
            if isinstance(e, dict) and e.get("verdict")
        ]
        if any(w in _CHANGES_WORDS for w in words):
            word = "request_changes"
        elif words and all(w in _APPROVE_WORDS for w in words):
            word = "approve"
    if not head:
        heads = review_verdict.reviewed_heads(res)
        head = (
            heads[0]
            if heads
            else _text(res.get("remote_sha") if res.get("remote_verified") else "") or _text(res.get("head_sha"))
        )
    if word in _APPROVE_WORDS:
        word = "approve"
    elif word in _CHANGES_WORDS:
        word = "request_changes"
    return word, head


def read_review(
    row: dict[str, Any],
    review: dict[str, Any],
    *,
    tip: str,
    head_is_verdict_only: Callable[[dict, dict, str, str], bool] | None = None,
) -> dict[str, Any] | None:
    """One NON-AUTHOR review of ``row`` on its current tip, read -- or None.

    None for: an overreaching review (its verdict covers the reviewer's own
    edits), no verdict, an author whose family is unknown (non-author cannot be
    proven), a reviewer in the author's family, and a head that is neither the
    tip nor -- proven by ``head_is_verdict_only`` -- a verdict-only descendant
    of it (live 2026-11-01: the reviewer reports the commit that adds its
    verdict artifact). An unproven descendant is NOT the tip."""
    res = result_dict(review)
    if res.get("review_overreach") or res.get("failure_reason") == "review_overreach":
        return None
    word, head = _review_word_and_head(res)
    if word not in ("approve", "request_changes"):
        return None
    author = author_model(row)
    author_family = review_queue.family_of(author) if author else ""
    if not author_family:
        return None
    models = _review_models(review, res)
    families = sorted({review_queue.family_of(m) for m in models if review_queue.family_of(m)})
    if not families:
        return None
    # An APPROVE from the author's own family proves nothing -- the author is
    # not an independent reviewer of its own commit. A REQUEST_CHANGES from it
    # still names a real defect and must drive a fix: the family that raised it
    # is then excluded from BOTH the fixer and the reviewer rotation.
    if word == "approve" and author_family in families:
        return None
    from hive import review_verdict

    if not head or not tip:
        return None
    if review_verdict.same_sha(head, tip):
        basis = "exact"
    elif head_is_verdict_only is not None and head_is_verdict_only(row, review, tip, head):
        basis = "verdict_only"
    else:
        return None
    findings = located_findings(res) if word == "request_changes" else []
    return {
        "verdict": word,
        "reviewers": models,
        "families": families,
        # A structured APPROVE from a strong family is what green needs; a
        # local route may approve and never counts (operator 2026-11-01). Any
        # named reviewer model that is strong makes the approve strong: the
        # claim rides along with the verdict record and either may be the
        # strong one.
        "strong": any(is_strong_reviewer(m) for m in models) if word == "approve" else False,
        "head": head,
        "basis": basis,
        "findings": findings,
        "blocking": blocking_findings(findings),
        "fingerprints": finding_fingerprints(findings),
        "fixers": fixer_families(models),
        "review_job_id": str(review.get("id") or ""),
        "ended_at": review.get("ended_at") or 0,
    }


def _review_rank(review: dict[str, Any]) -> tuple:
    findings = review.get("findings") or []
    worst = min((_SEVERITY_RANK.get(f["severity"], 9) for f in findings), default=9)
    try:
        newest = -float(review.get("ended_at") or 0)
    except (TypeError, ValueError):
        newest = 0.0
    return (worst, -len(findings), newest, review.get("review_job_id") or "")


def best_review(
    row: dict[str, Any],
    reviews: list[dict[str, Any]],
    *,
    head_is_verdict_only: Callable[[dict, dict, str, str], bool] | None = None,
) -> dict[str, Any] | None:
    """The BEST non-author review of the row's current tip, or None.

    An approve outranks every request_changes (there is nothing to continue).
    Among request_changes reviews with located findings the most severe wins,
    then the most findings, then the newest. The families of EVERY
    request_changes review on the tip ride along (``requested_by``): the
    ladder must avoid all of them, not just the best one's."""
    tip = delivered_head(row)
    readings = [
        r
        for r in (read_review(row, review, tip=tip, head_is_verdict_only=head_is_verdict_only) for review in reviews)
        if r is not None
    ]
    if any(r["verdict"] == "approve" for r in readings):
        return None
    changes = [r for r in readings if r["verdict"] == "request_changes" and r["findings"]]
    if not changes:
        return None
    best = dict(sorted(changes, key=_review_rank)[0])
    best["requested_by"] = sorted({f for r in readings if r["verdict"] == "request_changes" for f in r["families"]})
    return best


def green_verdict(reviews: list[dict[str, Any]]) -> dict[str, Any]:
    """Whether a row is GREEN from its reviews, and why not when it is not.

    GREEN is objective (operator 2026-11-01): the merged-tree suite is clean,
    the import preflight is clean, and a STRONG reviewer family returns a
    structured APPROVE on the exact head. A strong approve whose gates were
    never run is not green: absence of proof is not proof. A strong approve
    from a FIXER family is not green either -- a fixer never approves its own
    commit; that exclusion is applied by the grind sweep (it drops readings from
    the row's fixer families before asking ``green_blocker``), not by this pure
    helper, which only sees one review at a time. The newest strong approve wins
    when several qualify."""
    reasons: list[str] = []
    for review in reviews or []:
        if not isinstance(review, dict) or review.get("verdict") != "approve":
            continue
        why = green_blocker(review)
        if why:
            reasons.append(why)
            continue
        return {"green": True, "why": "", "review": review}
    why = reasons[0] if reasons else NO_STRONG_APPROVE
    return {"green": False, "why": why, "review": None}


def green_blocker(review: dict[str, Any]) -> str:
    """Why one approving review is not GREEN: '' when it is."""
    if not review.get("strong"):
        return NO_STRONG_APPROVE
    gates = review.get("gates")
    if not isinstance(gates, dict) or "suite" not in gates or "import_preflight" not in gates:
        return GATES_UNKNOWN
    if suite_text(gates.get("suite")) is None:
        return SUITE_NOT_CLEAN
    if not _preflight_clean(gates.get("import_preflight")):
        return PREFLIGHT_NOT_CLEAN
    return ""


#: The shape a gate result has: ``{"clean": bool, "detail": str}``.
def _gate(clean: bool, detail: str = "") -> dict[str, Any]:
    return {"clean": bool(clean), "detail": str(detail or "")}


_PASSED_RE = re.compile(r"(?P<count>\d+)\s+passed")
_BAD_SUMMARY_RE = re.compile(r"\b(\d+)\s+(failed|error|errors|skipped|xfailed|xpassed|deselected|warnings?)\b")
_NO_TESTS_RE = re.compile(r"no tests ran|collected 0 items|collecting\s*\.\.\.\s*$", re.IGNORECASE)


def suite_gate(run: dict[str, Any] | None) -> dict[str, Any]:
    """The merged-tree suite gate from a finished run.

    ``run`` is ``{"returncode": int, "summary": str}`` -- what the runner
    printed. Clean means exit 0, at least one test PASSED, and nothing failed,
    errored, was skipped/xfailed or was deselected: a skipped test is a test
    that did not run, and a grind that accepts one can hide a real failure
    behind ``pytest.skip``."""
    if not isinstance(run, dict):
        return _gate(False, "no run")
    code = run.get("returncode")
    if code != 0:
        return _gate(False, f"returncode={code}")
    summary = str(run.get("summary") or "").strip()
    if not summary:
        return _gate(False, "no summary")
    if _NO_TESTS_RE.search(summary):
        return _gate(False, "no tests ran")
    bad = _BAD_SUMMARY_RE.search(summary)
    if bad:
        return _gate(False, summary)
    if not _PASSED_RE.search(summary):
        return _gate(False, summary)
    return _gate(True, summary)


def suite_text(value: Any) -> str | None:
    """The suite summary ``value`` when it reads CLEAN, else None.

    Accepts a gate dict (``{"clean", "detail"}``), the word ``clean``/``ok``,
    or the runner's own summary line (``"812 passed in 41.20s"``). Anything
    that does not read clean -- a failure, an error, a skip, no run at all --
    is None, so a caller can never treat "unreadable" as "clean"."""
    if isinstance(value, dict):
        if "clean" in value and "returncode" not in value:
            # An already-evaluated gate ({"clean": bool, "detail": str}): trust
            # only a literal True, so a malformed value never reads clean.
            return (str(value.get("detail") or "") or "clean") if value.get("clean") is True else None
        gate = suite_gate(value)
        return gate["detail"] if gate["clean"] else None
    text = str(value or "").strip()
    if not text:
        return None
    if text.lower() in {"clean", "ok", "pass", "passed"}:
        return text
    gate = suite_gate({"returncode": 0, "summary": text})
    return gate["detail"] if gate["clean"] else None


def _preflight_clean(value: Any) -> bool:
    """Whether an import-preflight result reads clean. Fails closed."""
    if isinstance(value, dict):
        return value.get("clean") is True
    text = str(value or "").strip().lower()
    return text in {"clean", "ok", "pass", "passed"}


# ── Auto-settle merged rows (operator 2026-10-31, live 2026-11-02) ─────────
# A delivered row whose work the orchestrator already merged is finished: the
# review it waits for can only re-open work that is on the base branch, and a
# human had to cancel these by hand (12 live rows). The doctor settles them
# itself -- through the existing admin reclassify, with the evidence saved on
# the row first -- and only when the read-only git mirror PROVES every
# delivered commit is an ancestor of the row's base branch.


def _is_report_kind(job: dict[str, Any]) -> bool:
    """Whether the row IS a report (review/triage/verify), not delivered work.

    The same shape ``is_empty_delivery`` refuses: a report row carries the
    commits of what it reviewed, so "its commits are merged" says nothing
    about the report itself."""
    if review_queue.is_review_kind(job):
        return True
    return str(job.get("kind") or "").startswith(("review:", "triage:", "verify:"))


def delivered_commits(job: dict[str, Any]) -> list[str]:
    """Every delivered commit sha on the row, lowercased, in order (may be empty).

    ``result.commits`` is the worker's own delivery record and the only field
    this rule reads: a bare ``head_sha`` is a single commit, not the delivery
    (``01a19872-e9ad`` delivered several) and a row whose list is absent,
    empty or malformed has nothing to prove, so it is never settled."""
    res = result_dict(job)
    raw = res.get("commits")
    if not isinstance(raw, list):
        return []
    out: list[str] = []
    for entry in raw:
        sha = _head_text(entry.get("sha") if isinstance(entry, dict) else entry)
        if sha and sha not in out:
            out.append(sha)
    return out


def merged_settle_base(job: dict[str, Any], *, default_branch: str | None) -> str:
    """The branch the row's delivery must be merged INTO: ``base_branch``, else the repo default.

    Empty when neither is a usable branch name: the rule then never asks the
    mirror (an empty base is not "the default", it is "unknown")."""
    base = str(job.get("base_branch") or "").strip() if isinstance(job, dict) else ""
    if base and _valid_branch(base):
        return base
    fallback = str(default_branch or "").strip()
    return fallback if fallback and _valid_branch(fallback) else ""


def merged_settle_evidence(
    job: dict[str, Any], *, base: str, proving_sha: str, commits: list[str], at: float
) -> dict[str, Any]:
    """The proof saved on the row before the status move (JSON-safe)."""
    return {
        "settled_by": "doctor",
        "base_branch": base,
        "proving_sha": proving_sha,
        "commits": list(commits),
        "head_branch": str(job.get("head_branch") or ""),
        "at": float(at),
    }


def _merged_settle_reason(base: str, proving_sha: str, count: int) -> str:
    """The audit reason: names the base and the sha that proved it."""
    return f"merged_already: all {count} delivered commit(s) are ancestors of {base} (proven at {proving_sha})"


def _settle_merged_row(
    job: dict[str, Any],
    *,
    state: Any,
    apply_fields: Callable[[str, dict[str, dict[str, Any]], str], tuple[int, Any]],
    reclassify: Callable[[str, str, str, bool, str], tuple[int, Any]],
    now: float,
    dry_run: bool,
    mirror_probe: Callable[[dict[str, Any], str], str | None] | None,
    default_branch: Callable[[dict[str, Any]], str | None] | None,
    allow_apply: bool = True,
) -> Outcome | None:
    """Settle an ALREADY MERGED row, or None when this rule does not apply.

    Order of the guards matters: lane B and the row's shape are decided BEFORE
    the mirror is asked anything, so a row another lane owns never costs a git
    call. Nothing here is a guess -- a missing commit, an unreadable base or a
    mirror that cannot answer leaves the row exactly as it was (fail closed)."""
    jid = str(job.get("id") or "")
    if str(job.get("status") or "") not in MERGED_SETTLE_STATUSES:
        return None
    if is_lane_b_owned(job):
        return Outcome(job_id=jid, status=SKIPPED, cause=MERGED_ALREADY, reason="lane_b_owned")
    if _is_report_kind(job):
        return None
    commits = delivered_commits(job)
    if not commits:
        return None
    if mirror_probe is None:
        return None
    # The repo default is only looked up when the row names no base of its own
    # (live 2026-11-02: asking the catalog for EVERY row logged one "repo
    # catalog lookup failed" warning per row per sweep on a host without the
    # catalog, burying the lines that mattered).
    base = merged_settle_base(job, default_branch=None)
    if not base and default_branch is not None:
        base = merged_settle_base(job, default_branch=default_branch(job))
    if not base:
        return None
    key = f"{_KEY_MARK}:merged_settle:{jid}:{commits[-1]}"
    if _marked_within(state, key, MARK_TTL_SEC, now):
        return Outcome(job_id=jid, status=NO_CHANGE, cause=MERGED_ALREADY, reason="merged_settle_done")
    try:
        repo = mirror_probe(job, base)
    except Exception as exc:  # noqa: BLE001 -- an unreadable mirror is not proof
        log.warning("merged settle: mirror probe failed job=%s: %s", jid[:12], exc)
        return None
    if not repo:
        return None
    # Fail CLOSED on the first thing that is not proven: a commit the mirror
    # does not hold, or one that is NOT an ancestor of the base branch.
    for sha in commits:
        if not doctor_head_match.has_commit(str(repo), sha):
            return Outcome(
                job_id=jid,
                status=NO_CHANGE,
                cause=MERGED_ALREADY,
                detail=base,
                reason=f"merged_settle_unproven:commit_missing:{sha[:12]}",
            )
        if not doctor_head_match.is_ancestor_or_same(str(repo), sha, base):
            return Outcome(
                job_id=jid,
                status=NO_CHANGE,
                cause=MERGED_ALREADY,
                detail=base,
                reason=f"merged_settle_unproven:not_on_base:{sha[:12]}",
            )
    proving = commits[-1]
    reason = _merged_settle_reason(base, proving, len(commits))
    if not REMEDIATE_ENABLED:
        return Outcome(job_id=jid, status=SKIPPED, cause=MERGED_ALREADY, reason="HIVE_DOCTOR_REMEDIATE=0")
    if dry_run or DRY_RUN:
        return Outcome(job_id=jid, status=DRY_WOULD_APPLY, cause=MERGED_ALREADY, detail=base, reason=reason)
    if not allow_apply:
        # The caller's per-sweep cap is spent: the row IS proved merged, but
        # this pass writes nothing for it (the next pass takes it first).
        return Outcome(job_id=jid, status=DEFERRED, cause=MERGED_ALREADY, detail=base, reason=reason)
    evidence = merged_settle_evidence(job, base=base, proving_sha=proving, commits=commits, at=now)
    code, resp = apply_fields(jid, {MERGED_EVIDENCE_KEY: evidence}, reason)
    if code not in (200, 201, 204):
        return Outcome(
            job_id=jid,
            status=FAILED,
            cause=MERGED_ALREADY,
            detail=base,
            reason=reason,
            error=f"field_patch_http={code}",
        )
    code, resp = reclassify(jid, "cancelled", reason, False, "")
    refused = _refusal(resp, jid) if code in (200, 201, 204) else f"http={code}"
    if refused:
        # A refused move is not a settle and spends no marker: the next sweep
        # tries again (the evidence patch already saved is idempotent).
        return Outcome(
            job_id=jid,
            status=FAILED,
            cause=MERGED_ALREADY,
            detail=base,
            reason=reason,
            error=f"reclassify_refused={refused}",
        )
    state.set_value(key, {"at": now, "base": base, "proving_sha": proving}, ttl=MARK_TTL_SEC)
    return Outcome(
        job_id=jid,
        status=APPLIED,
        cause=MERGED_ALREADY,
        detail=base,
        reason=reason,
        changes={MERGED_EVIDENCE_KEY: evidence},
    )


def settle_merged_sweep(
    rows: list[dict[str, Any]],
    *,
    state: Any,
    apply_fields: Callable[[str, dict[str, dict[str, Any]], str], tuple[int, Any]],
    reclassify: Callable[[str, str, str, bool, str], tuple[int, Any]],
    mirror_probe: Callable[[dict[str, Any], str], str | None] | None = None,
    default_branch: Callable[[dict[str, Any]], str | None] | None = None,
    now: float | None = None,
    dry_run: bool = False,
    max_per_sweep: int | None = None,
    skip: Any = None,
    skip_extra: Callable[[dict], str] | None = None,
) -> dict[str, Any]:
    """Settle every ALREADY MERGED row in ``rows``, bounded by its own cap.

    ``skip``/``skip_extra``: see :func:`sweep` (an unchanged row is answered
    with its last ``no_change`` outcome).

    Separate from :func:`sweep` on purpose: this pass makes no field fix and
    spends no remediation attempt -- the row is finished, not broken. Oldest
    first, ``max_per_sweep`` settled rows per pass, and one bad row never stops
    the pass. ``deferred`` counts the rows proved merged but held back by the
    cap, so the next pass takes them first. Refused when the kill switch says
    no or the durable store is unavailable (same rule as :func:`sweep`)."""
    now = time.time() if now is None else float(now)
    cap = SETTLE_MAX_PER_SWEEP if max_per_sweep is None else int(max_per_sweep)
    dry_run = bool(dry_run) or bool(DRY_RUN)
    summary: dict[str, Any] = {
        "enabled": False,
        "dry_run": dry_run,
        "capped": cap,
        APPLIED: 0,
        "scanned": 0,
        "deferred": 0,
    }
    # Same kill switch and durable-store rule as the field-fix sweep: the
    # markers that make a settle idempotent live in that store, and a disabled
    # pass must not read the bus to learn it has nothing to do.
    #
    # The switch is read ONCE, on this guard line, and that read is the answer
    # the summary reports. A snapshot taken when the dictionary was built (a
    # few lines up) describes an instant that has already passed by the time
    # the guard decides, so the pass could act under one value and report
    # another.
    if not REMEDIATE_ENABLED:
        summary["refused"] = "HIVE_DOCTOR_REMEDIATE=0"
        return summary
    summary["enabled"] = True
    if not state_durable(state):
        summary["refused"] = DURABLE_STATE_UNAVAILABLE
        log.error(
            "merged settle refused: durable state unavailable (%s)",
            getattr(state, "unavailable_reason", None) or "loaded_ok/persist_ok false",
        )
        return summary
    ordered = sorted(
        [r for r in rows or [] if isinstance(r, dict)],
        key=lambda r: (
            r.get("ended_at") or r.get("last_update_at") or r.get("started_at") or 0,
            str(r.get("id") or ""),
        ),
    )
    settled = 0  # the cap is measured against SETTLES, never against rows looked at
    summary["scanned"] = len(ordered)
    handled: set[str] = set()
    for row in ordered:
        row_id = str(row.get("id") or "")
        if row_id and row_id in handled:
            continue
        if row_id:
            handled.add(row_id)
        at_cap = settled >= cap
        extra = _skip_extra(skip_extra, row) if skip is not None else ""
        cached = skip.lookup("merged_settle", row, extra=extra, now=now) if skip is not None else None
        try:
            outcome = (
                cached
                if cached is not None
                else _settle_merged_row(
                    row,
                    state=state,
                    apply_fields=apply_fields,
                    reclassify=reclassify,
                    now=now,
                    dry_run=dry_run,
                    mirror_probe=mirror_probe,
                    default_branch=default_branch,
                    allow_apply=not at_cap,
                )
            )
        except Exception as exc:  # noqa: BLE001 -- one row must not stop the pass
            summary["errors"] = summary.get("errors", 0) + 1
            log.error("merged settle failed job=%s: %s", str(row.get("id"))[:12], exc)
            continue
        if outcome is None:
            continue
        if cached is not None:
            summary["skipped_unchanged"] = summary.get("skipped_unchanged", 0) + 1
        elif skip is not None and not dry_run:
            skip.remember("merged_settle", row, outcome, extra=extra, now=now)
        summary.setdefault("causes", {})
        if outcome.status == APPLIED:
            settled += 1
            summary[APPLIED] += 1
        elif at_cap and outcome.status in (DEFERRED, DRY_WOULD_APPLY, SKIPPED):
            # Past the cap a row that WOULD be settled is deferred, never
            # skipped: it was proved merged and only the bound held it.
            summary["deferred"] = summary.get("deferred", 0) + 1
        else:
            summary[outcome.status] = summary.get(outcome.status, 0) + 1
        if outcome.cause:
            summary["causes"][outcome.cause] = summary["causes"].get(outcome.cause, 0) + 1
        if cached is None:
            log.info(outcome.as_log())
    return summary


def import_preflight(path: str | Path, *, base: str, head: str, timeout: float = 300.0) -> dict[str, Any]:
    """Compile every Python file the head changes against ``base``.

    The floor under "import preflight clean": a file that does not even
    COMPILE cannot be imported, and a suite that never imports it (an
    unreachable module, a missing guard) would otherwise call the tree clean.
    Fails closed: an unreadable base/head or a git failure is NOT clean. The
    detail is bounded and carries paths only, never file contents."""
    import subprocess

    root = str(path)
    try:
        names = subprocess.run(
            ["git", "-C", root, "diff", "--name-only", "--diff-filter=d", f"{base}..{head}", "--", "*.py"],
            capture_output=True,
            text=True,
            check=True,
            timeout=timeout,
        ).stdout
    except (subprocess.SubprocessError, OSError) as exc:
        return _gate(False, f"preflight cannot read the diff: {type(exc).__name__}")
    failed: list[str] = []
    for name in [line.strip() for line in names.splitlines() if line.strip()]:
        try:
            source = subprocess.run(
                ["git", "-C", root, "show", f"{head}:{name}"],
                capture_output=True,
                check=True,
                timeout=timeout,
            ).stdout
        except (subprocess.SubprocessError, OSError) as exc:
            failed.append(f"{name}: unreadable ({type(exc).__name__})")
            continue
        try:
            compile(source, name, "exec")
        except SyntaxError as exc:
            failed.append(f"{name}: SyntaxError line {exc.lineno}")
    if failed:
        return _gate(False, "; ".join(failed)[:500])
    return _gate(True, f"{len(names.splitlines())} file(s) compiled")


#: A test file by name: ``test_*.py``, ``*_test.py``, or under ``tests/``.
_TEST_FILE_RE = re.compile(r"(^|/)(test_[^/]*|[^/]*_test)\.py$|(^|/)tests/")


def _is_test_file(name: str) -> bool:
    return bool(_TEST_FILE_RE.search(str(name or "")))


#: Assertion mentions (for the weak/removed assertion guard).
_ASSERT_RE = re.compile(r"^\s*(assert\b|self\.assert\w+|pytest\.raises\b|self\.fail\b)", re.MULTILINE)
#: Skips, xfails and unconditional deselects a fix must never ADD.
_SKIP_RE = re.compile(
    r"pytest\.skip|pytest\.xfail|@pytest\.mark\.(skip|xfail)|\bskip_test\b|unittest\.skip|\bxfail\b",
    re.IGNORECASE,
)
_HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+\d+(?:,\d+)? @@", re.MULTILINE)


def _not_ok(why: str, **extra: Any) -> dict[str, Any]:
    return {"ok": False, "why": why, "lines": 0, **extra}


def test_integrity(
    path: str | Path, *, base: str, head: str, budget: int | None = None, timeout: float = 300.0
) -> dict[str, Any]:
    """The test-integrity guard on ONE fix commit range.

    A fix commit that DELETES a test file, removes or weakens an assertion,
    ADDS a skip/xfail, or grows the diff past ``budget`` lines is rejected: the
    round fails, nothing merges and the operator is told. Reject, never repair
    -- the guard is what stops a fixer from turning a red suite green by
    editing the tests. Fails closed: an unreadable diff is a rejection."""
    import subprocess

    limit = GRIND_DIFF_BUDGET if budget is None else int(budget)
    root = str(path)

    def git(*args: str) -> str:
        out = subprocess.run(
            ["git", "-C", root, *args], capture_output=True, text=True, check=True, timeout=timeout
        ).stdout
        return out

    try:
        name_status = git("diff", "--name-status", "-M", f"{base}..{head}")
        numstat = git("diff", "--numstat", f"{base}..{head}")
    except (subprocess.SubprocessError, OSError) as exc:
        return _not_ok(f"cannot read the fix diff: {type(exc).__name__}")
    deleted = [line.split("\t", 1)[1] for line in name_status.splitlines() if line.startswith(("D\t", "D "))]
    for name in deleted:
        if _is_test_file(name):
            return _not_ok(f"deleted: {name}")
    lines = 0
    for row in numstat.splitlines():
        parts = row.split("\t")
        if len(parts) < 3:
            continue
        try:
            lines += int(parts[0]) + int(parts[1])
        except ValueError:  # a binary file: "-\t-\tpath"
            continue
    if lines > limit:
        return _not_ok(f"over the diff budget: {lines} > {limit}", lines=lines)
    try:
        diff = git("diff", "-U0", "-M", f"{base}..{head}")
    except (subprocess.SubprocessError, OSError) as exc:
        return _not_ok(f"cannot read the fix patch: {type(exc).__name__}")
    current = ""
    added_asserts = removed_asserts = 0
    for line in diff.splitlines():
        if line.startswith("+++ "):
            current = line[4:].strip()
            if current.startswith("b/"):
                current = current[2:]
            added_asserts = removed_asserts = 0
            continue
        if line.startswith(("--- ", "@@", "diff ", "index ", "new file", "similarity", "rename", "deleted file")):
            continue
        if not line.startswith(("+", "-")):
            continue
        body = line[1:]
        if line.startswith("+"):
            if _SKIP_RE.search(body):
                return _not_ok(f"skip added: {current}")
            if _ASSERT_RE.search(body):
                added_asserts += 1
                continue
        elif _ASSERT_RE.search(body):
            removed_asserts += 1
            continue
        # Only a test file's non-assert LINE removal counts, and only when no
        # assertion replaced it: a refactor that keeps the coverage is not a
        # weakening.
        if (
            _is_test_file(current)
            and line.startswith("-")
            and body.strip()
            and not body.lstrip().startswith("#")
            and removed_asserts > added_asserts
        ):
            return _not_ok(f"assertion removed: {current}", lines=lines)
    if removed_asserts > added_asserts:
        return _not_ok(f"assertion removed: {current}", lines=lines)
    return {"ok": True, "why": "", "lines": lines}


def green_marker_key(job_id: str, head: str) -> str:
    """The durable GREEN record for one (work row, head)."""
    return f"{_KEY_MARK}:grind:green:{job_id}:{str(head or '')[:12]}"


def green_marker(state: Any, job_id: str) -> dict[str, Any] | None:
    """The GREEN record of ``job_id`` (newest head), or None."""
    keys = getattr(state, "keys", None)
    if not callable(keys):
        return None
    for key in reversed(keys(f"{_KEY_MARK}:grind:green:{job_id}:")):
        value = state.value(key, None)
        if isinstance(value, dict) and value.get("head"):
            return value
    return None


# ── The objective gates, from durable verify-job evidence (2026-11-01) ──────
# ``continue_one`` asks for the gates of a (row, exact tip). In production the
# answer is a GATE RECORD in the durable store, keyed by repo + base + tip and
# written ONLY from the result of a ``verify:build:zeroclaw`` job the doctor
# requested for that tip AND that the deterministic verifier
# (hive/workers/hive_verifier.py, no LLM) completed. Absent, stale (another
# tip/base/repo), malformed or LLM-produced is None -- GATES_UNKNOWN, never clean.

#: The Hive job kind that produces gate evidence.
VERIFY_KIND = "verify:build:zeroclaw"
#: The agent class that runs it: ONLY the deterministic verifier (no host pin).
#: Live 2026-11-01: run by a zeroclaw LLM agent, the job never produced a
#: readable result, so no gate was ever recorded.
VERIFY_ELIGIBLE_KINDS = ("verifier",)
#: The ``runner`` a verify result must name to become a gate record.
VERIFY_RUNNER = "hive-verifier"
#: First description line of a verify job: ``VERIFY_SPEC {json}`` (machine-readable).
VERIFY_SPEC_PREFIX = "VERIFY_SPEC "
#: A finished verify job with no valid record is re-requested at most this
#: many times for one (row, tip), then escalated once.
VERIFY_UNREADABLE_RETRIES = 2
VERIFY_KEY_PREFIX = "doctor-verify"
#: Verify requests per sweep and per hour (separate from the fix brake, same shape).
VERIFY_MAX_PER_SWEEP = _env_count("HIVE_DOCTOR_VERIFY_MAX_PER_SWEEP", 3)
VERIFY_MAX_PER_HOUR = _env_count("HIVE_DOCTOR_VERIFY_MAX_PER_HOUR", 6)
VERIFY_HOURLY_KEY = f"{_KEY_MARK}:verify_hourly"
#: Outcomes of the verify half of :func:`continue_one`.
VERIFY_REQUESTED = "verify_requested"
VERIFY_PENDING = "verify_pending"
VERIFY_UNREADABLE = "verify_unreadable"
#: The repo has no verification kind at all (not in hive/core/verification.json
#: and no hive-verifier suite): the verifier can only ever answer "no suite
#: known", so no verify job is spent on it (live 2026-11-03, 01a19873: three
#: identical jobs, then "escalated already" for 45 h). Escalated once.
VERIFY_NO_SUITE = "verify_no_suite"
#: The requested tip is no longer the branch tip ("tip mismatch"): the (row,
#: tip) is stale and is never re-requested for that tip. The normal head logic
#: re-reads the row's current head and asks for THAT.
VERIFY_STALE = "verify_stale"
#: The audit reason recorded on a stale marker.
VERIFY_STALE_REASON = "verify_tip_stale"
#: The verifier's VALID record for a stale tip: ``outcome == "stale_tip"`` with
#: the tip the branch is at (``current_tip``) and no test run.
STALE_TIP_OUTCOME = "stale_tip"
#: The doctor re-pointed a stale row at the tip the branch is AT (``current_tip``
#: descends from the requested one, or is a verdict-only descendant of it).
VERIFY_RETARGETED = "verify_retargeted"
#: The branch moved to a tip the requested one does NOT descend from (a force
#: push, a rebuild): nothing can be re-pointed, the new head is re-reviewed.
VERIFY_FORCED = "verify_tip_forced"
#: A full 40-hex object name (never a ref name or an abbreviation).
_SHA_RE = re.compile(r"^[0-9a-f]{40}$")
#: Statuses whose result is final enough to read. A commitless verify run of a
#: repo-bound kind ends ``needs-review`` (``completion_evidence_missing``) on
#: the bus's commit gate; its result JSON is still the evidence.
_VERIFY_SETTLED = frozenset({"done", "needs-review", "failed"})
#: Statuses after which a verify job will never produce a result.
_VERIFY_FINISHED = _VERIFY_SETTLED | {"dead-letter", "cancelled", "failed_completion"}
#: Statuses whose row is still live: a verify job there has not finished yet.
_VERIFY_IN_FLIGHT = frozenset({"queued", "offered", "claimed", "running"})
#: The verifier's prefix for "the suite was never run" (a timeout, a clone or
#: merge failure, a crashed base run) on ``detail`` and on the preflight detail.
_VERIFY_NO_RUN = "not run:"

#: The verify job's brief, for humans (kept short; ``str.format`` fields only).
#: The verifier reads only the ``VERIFY_SPEC`` line above it.
VERIFY_BRIEF = (
    "READ-ONLY deterministic verification for doctor gates (hive-verifier, no LLM); nothing is committed "
    "or pushed.\n"
    "Repo {repo}, work job {job_id}. Check out branch {head_branch} at EXACTLY commit {tip} "
    "(refused if the branch tip differs), then merge origin/{base} into it without committing.\n"
    "1. Run the repo's full test suite on the merged tree; keep its exit code and final summary line.\n"
    "2. Import preflight: every .py file changed between origin/{base} and {tip} must compile; "
    "clean only if all do.\n"
    "Result fields: returncode, summary, import_preflight {{clean, detail}}, base={base}, tip={tip}, "
    "repo, runner=hive-verifier, host."
)


def is_verify_kind(job: Any) -> bool:
    """Whether ``job`` is a doctor verify job (never reviewed, never continued)."""
    return isinstance(job, dict) and str(job.get("kind") or "").strip().startswith("verify:")


def gate_record_key(repo: str, base: str, tip: str) -> str:
    """The durable gate record for one (repo, base, exact tip)."""
    return f"{_KEY_MARK}:gate:{repo}:{base}:{str(tip or '').strip().lower()}"


def verify_marker_key(job_id: str, tip: str) -> str:
    """The durable "verify requested" marker for one (row, tip)."""
    return f"{_KEY_MARK}:verify:{job_id}:{str(tip or '')[:12] or 'nohead'}"


def verify_tip_stale(job: Any) -> bool:
    """Whether a settled verify job's evidence is "the tip is stale".

    The verifier will never verify a commit the branch has moved past; its
    record for that is a verdict about the TIP (operator 2026-11-02), stated by
    ``outcome == "stale_tip"`` and naming the tip the branch is at
    (``current_tip``). Live 2026-11-01 the doctor re-requested the SAME stale
    tip up to ``VERIFY_UNREADABLE_RETRIES`` times and escalated, which can never
    succeed; a stale (row, tip) is recorded as such (:data:`VERIFY_STALE_REASON`)
    and never re-asked.

    The verifier's older shape -- ``returncode -1``, ``summary "tip mismatch"``,
    a ``detail`` that starts with ``tip mismatch`` -- is still read as stale, so
    rows filed before the record existed are not re-requested either.

    Fails closed to False (not stale): another kind, an unsettled row, an
    outcome that is not ``stale_tip`` without ``current_tip`` and without the
    older shape is just an unreadable job, and keeps its ordinary retries."""
    if not is_verify_kind(job) or str(job.get("status") or "") not in _VERIFY_SETTLED:
        return False
    payload = result_dict(job)
    if str(payload.get("outcome") or "").strip() == STALE_TIP_OUTCOME and stale_tip_current(payload):
        return True
    code = payload.get("returncode")
    if isinstance(code, bool) or not isinstance(code, int) or code != -1:
        return False
    if str(payload.get("summary") or "").strip() != "tip mismatch":
        return False
    return str(payload.get("detail") or "").startswith("tip mismatch")


def stale_tip_current(payload: Any) -> str:
    """The tip a stale-tip record says the branch is AT, or ``""``.

    Only a full 40-hex sha counts: an abbreviation or a ref name cannot be
    compared to (or fetched for) the requested tip, and an unreadable answer is
    never a re-point target."""
    if not isinstance(payload, dict):
        return ""
    current = str(payload.get("current_tip") or "").strip().lower()
    if not _SHA_RE.fullmatch(current):
        return ""
    requested = str(payload.get("tip") or payload.get("requested_tip") or "").strip().lower()
    if requested and current == requested:
        # Not stale at all: a record that says "the branch is at the tip we
        # asked for" with a stale outcome is contradictory, never a re-point.
        return ""
    return current


def _mark_tip_stale(
    state: Any,
    row: dict[str, Any],
    tip: str,
    *,
    now: float,
    detail: str = "",
    current: str = "",
    retargeted: str = "",
    forced: bool = False,
) -> None:
    """Persist "this (row, tip) is stale" so no later sweep asks for it again.

    ``current`` is the tip the branch is at ("" when unreadable), and
    ``retargeted`` is the sha the ROW was re-pointed to ("" when nothing was)."""
    key = verify_marker_key(str(row.get("id") or ""), tip)
    marker = state.value(key, None)
    marker = dict(marker) if isinstance(marker, dict) else {}
    state.set_value(
        key,
        {
            **marker,
            "tip": tip,
            "stale": True,
            "reason": VERIFY_STALE_REASON,
            "detail": detail[:500],
            "at": now,
            **({"current_tip": current} if current else {}),
            **({"forced": True} if forced else {}),
            **({"retargeted": retargeted} if retargeted else {}),
        },
        ttl=MARK_TTL_SEC,
    )


def _row_gate_ids(row: dict[str, Any]) -> tuple[str, str]:
    return str(row.get("repo") or "").strip(), str(row.get("base_branch") or "").strip()


#: Prefix of the bookkeeping ``comment`` a verify job carries. The spec's
#: ``base`` is already on the first description line, and ``base_branch`` is
#: deliberately the row's HEAD branch (it is what the verifier clones), so the
#: row's merge base -- the one a gate record is keyed by -- is carried here: the
#: settlement of a finished verify child must re-read its record by the SAME
#: (repo, base, tip) the provider wrote it under.
VERIFY_BASE_MARK = "doctor-verify-base="


def verify_job_base(job: dict[str, Any]) -> str:
    """The merge base a verify job was asked for: the spec's, else the comment's.

    A verify child row carries no ``base_branch`` of its own for the merge base:
    the job's ``base_branch`` is the HEAD branch the verifier clones, so the
    row's merge base is only recoverable from the spec line or the comment
    marker. An unreadable job is ``""`` -- the caller then falls back to the
    result's own ``base`` field."""
    if not isinstance(job, dict):
        return ""
    # The spec is JSON and JSON contains spaces, so it is NOT a whitespace
    # token: scan the description for the prefix and decode the balanced object
    # that follows it.
    at = str(job.get("description") or "").find(VERIFY_SPEC_PREFIX)
    if at >= 0:
        try:
            spec, _ = json.JSONDecoder().raw_decode(str(job["description"])[at + len(VERIFY_SPEC_PREFIX) :].lstrip())
        except (TypeError, ValueError):
            spec = None
        if isinstance(spec, dict) and spec.get("base"):
            return str(spec["base"]).strip()
    comment = str(job.get("comment") or "")
    at = comment.find(VERIFY_BASE_MARK)
    if at < 0:
        return ""
    marked = comment[at + len(VERIFY_BASE_MARK) :].split()
    return marked[0] if marked else ""


def _strict_gate(value: Any) -> dict[str, Any] | None:
    """``{"clean": bool, "detail": str}`` exactly, or None."""
    if not isinstance(value, dict) or not isinstance(value.get("clean"), bool):
        return None
    detail = value.get("detail", "")
    if not isinstance(detail, str):
        return None
    return {"clean": value["clean"], "detail": detail}


def _gates_from_record(raw: Any, *, repo: str, base: str, tip: str) -> dict[str, Any] | None:
    """The ``{"suite", "import_preflight"}`` of a record for exactly (repo, base, tip)."""
    if not isinstance(raw, dict):
        return None
    if raw.get("repo") != repo or raw.get("base") != base:
        return None
    if str(raw.get("tip") or "").strip().lower() != tip:
        return None
    suite = _strict_gate(raw.get("suite"))
    preflight = _strict_gate(raw.get("import_preflight"))
    if suite is None or preflight is None:
        return None
    return {"suite": suite, "import_preflight": preflight}


def gate_record(state: Any, *, repo: str, base: str, tip: str) -> dict[str, Any] | None:
    """The gates recorded for (repo, base, exact tip), or None (unknown)."""
    tip = _head_text(tip)
    if not (repo and base and tip):
        return None
    return _gates_from_record(state.value(gate_record_key(repo, base, tip), None), repo=repo, base=base, tip=tip)


def save_gate_record(state: Any, record: dict[str, Any], *, now: float | None = None) -> None:
    """Write a gate record produced by :func:`read_verify_result`."""
    stamp = time.time() if now is None else float(now)
    key = gate_record_key(record["repo"], record["base"], record["tip"])
    state.set_value(key, {**record, "at": stamp}, ttl=MARK_TTL_SEC)


def read_verify_result(job: Any, *, repo: str, base: str, tip: str) -> dict[str, Any] | None:
    """The gate record a settled verify job proves for (repo, base, tip), or None.

    Fails closed: another kind, an UNFINISHED row, a job eligible for anything
    but the verifier, a result not produced by the verifier
    (``runner == VERIFY_RUNNER``), a result for another repo/tip/base, a
    non-int returncode, or a preflight without a literal boolean is None -- the
    gates stay unknown and nothing reads clean.

    The BUS STATUS is never the verdict (live 2026-11-02: the verifier's own
    ``needs-review`` / ``completion_evidence_missing`` rows were dropped as
    unreadable, so no gate was ever recorded). The commit-evidence gate only
    says the bus wanted a commit this read-only job cannot make; whether the
    merged tree is clean is decided by the record's OWN fields, and by nothing
    else -- a negative returncode included: the verifier's ``-1`` ("could not
    verify") and its ``1`` ("tests failed") are verdicts about that tip, and
    :func:`suite_gate` reads both as NOT clean. ``result.failure_reason`` is
    the bus's stamp, never evidence, and never consulted.

    Only the result's own top-level fields count. JSON inside ``tail`` or
    ``stdout`` is model output (live 2026-11-01 it was the ECHOED BRIEF) and is
    never evidence."""
    status = str(job.get("status") or "") if isinstance(job, dict) else ""
    if not is_verify_kind(job) or status in _VERIFY_IN_FLIGHT or status not in _VERIFY_FINISHED:
        return None
    tip = _head_text(tip)
    if not (repo and base and tip):
        return None
    if str(job.get("repo") or repo).strip() != repo:
        return None
    kinds = job.get("eligible_kinds")
    if kinds is not None and (
        not isinstance(kinds, list) or not kinds or not {str(k) for k in kinds} <= set(VERIFY_ELIGIBLE_KINDS)
    ):
        return None
    payload = result_dict(job)
    if payload.get("runner") != VERIFY_RUNNER or payload.get("repo") != repo:
        return None
    code = payload.get("returncode")
    summary = payload.get("summary")
    if isinstance(code, bool) or not isinstance(code, int) or not isinstance(summary, str):
        return None
    preflight = _strict_gate(payload.get("import_preflight"))
    if preflight is None:
        return None
    if code == -1 and str(preflight["detail"]).startswith(_VERIFY_NO_RUN) and not payload.get("tests_run"):
        # The verifier could not RUN the suite (a timeout, a clone or merge
        # failure, a crashed base run): there is no verdict about the tree, and
        # "not run" is not a dirty suite. Its preflight detail says so and it
        # ran no tests, so it stays an unreadable job with its bounded
        # re-requests, never a gate record. A record that DID run tests is a
        # verdict whatever its returncode (see the -1/1 case above).
        return None
    if str(payload.get("tip") or "").strip().lower() != tip or payload.get("base") != base:
        return None
    return {
        "repo": repo,
        "base": base,
        "tip": tip,
        "suite": suite_gate({"returncode": code, "summary": summary}),
        "import_preflight": preflight,
        "runner": VERIFY_RUNNER,
        "host": str(payload.get("host") or ""),
        "job_id": str(job.get("id") or ""),
    }


class GateProvider:
    """The production ``gates`` for :func:`continue_one`.

    ``for_row(row, tip)`` returns the durable gate record for the row's repo +
    base + exact tip; when there is none it reads the verify job requested for
    (row, tip) -- ``job_lookup(job_id)`` -- and copies a settled result into
    the record first. Called with a bare tip (no row, no repo/base) the gates
    are unknown."""

    def __init__(
        self,
        state: Any,
        *,
        job_lookup: Callable[[str], dict | None] | None = None,
        head_probe: Callable[[str, str], str | None] | None = None,
        now: float | None = None,
    ) -> None:
        self.state = state
        self.job_lookup = job_lookup
        # ``head_probe(stale_tip, current_tip) -> workspace | None``: where the
        # descent between the two may be proven (the doctor's read-only mirror
        # in production). Absent, a stale tip is never re-pointed -- it is
        # re-reviewed, which needs no git at all.
        self.head_probe = head_probe
        self.now = now

    def __call__(self, tip: str) -> dict[str, Any] | None:
        return None

    def for_row(self, row: dict[str, Any], tip: str) -> dict[str, Any] | None:
        repo, base = _row_gate_ids(row)
        kind, why = verification.kind_for(repo)
        if kind == verification.NONE:
            # Part E (2026-11-02): a repo with no unit suite (kernel patch
            # series) is declared ``none`` with a justification in
            # hive/core/verification.json; its gates are NOT APPLICABLE, stated
            # as such, never "unknown" forever on "no suite known".
            return verification.not_applicable_gates(why)
        gates = gate_record(self.state, repo=repo, base=base, tip=tip)
        if gates is not None or self.job_lookup is None:
            return gates
        marker = self.state.value(verify_marker_key(str(row.get("id") or ""), tip), None)
        job_id = str(marker.get("job_id") or "") if isinstance(marker, dict) else ""
        if not job_id:
            return None
        try:
            job = self.job_lookup(job_id)
        except Exception as exc:  # noqa: BLE001 -- an unreadable bus is unknown gates
            log.warning("gates: verify job %s unreadable: %s", job_id[:12], exc)
            return None
        status = str(job.get("status") or "") if isinstance(job, dict) else ""
        if status in _VERIFY_FINISHED and verify_tip_stale(job):
            # Staleness is a verdict about the TIP, decided BEFORE the reader:
            # a "tip mismatch" record is not evidence about the tree ("not run:
            # tip mismatch" is not a dirty suite), and asking again can only
            # fail the same way. Never re-requested. The tip the branch IS at
            # rides on the marker: the doctor re-points the row at it (when it
            # descends from this one) and asks for THAT.
            payload = result_dict(job)
            log.warning("gates: verify job %s refused a stale tip %s", job_id[:12], tip[:12])
            _mark_tip_stale(
                self.state,
                row,
                tip,
                now=time.time() if self.now is None else self.now,
                detail=str(payload.get("detail") or ""),
                current=stale_tip_current(payload),
            )
            return None
        record = read_verify_result(job, repo=repo, base=base, tip=tip)
        if record is None:
            if status in _VERIFY_FINISHED and not marker.get("unreadable"):
                # Finished, yet no valid record: never clean, never pending
                # forever. ``_request_verify`` re-requests (bounded) or escalates.
                log.warning("gates: verify job %s finished %s with no valid record", job_id[:12], status)
                self.state.set_value(
                    verify_marker_key(str(row.get("id") or ""), tip),
                    {**marker, "unreadable": True, "status": status},
                    ttl=MARK_TTL_SEC,
                )
            return None
        save_gate_record(self.state, record, now=self.now)
        return gate_record(self.state, repo=repo, base=base, tip=tip)


def _tip_is_stale(state: Any, row: dict[str, Any], tip: str) -> bool:
    """Whether (row, tip) was recorded stale -- the branch is not at it any more."""
    marker = state.value(verify_marker_key(str(row.get("id") or ""), tip), None)
    return isinstance(marker, dict) and bool(marker.get("stale"))


def _gates_for(gates: Callable[..., Any], row: dict[str, Any], tip: str) -> dict[str, Any] | None:
    """Ask ``gates`` for (row, tip): a provider with ``for_row`` gets the row."""
    for_row = getattr(gates, "for_row", None)
    return for_row(row, tip) if callable(for_row) else gates(tip)


def verify_spec(row: dict[str, Any], tip: str) -> dict[str, Any]:
    """The ``verify:build:zeroclaw`` job proving the gates of (row, tip).

    Claimable only by the deterministic verifier (``VERIFY_ELIGIBLE_KINDS``);
    its first description line is ``VERIFY_SPEC {repo, head_branch, base,
    tip}`` (JSON), the human brief follows. Clones the row's head branch (``base_branch`` of the job: there is no
    output branch, so no ``head_branch``), merges the row's base, runs the
    suite and the import preflight. No host pin. Raises ValueError for a review
    row or a row without a branch/base/tip."""
    if review_queue.is_review_kind(row) or str(row.get("kind") or "").startswith(("review:", "triage:", "verify:")):
        raise ValueError(f"refused verify: {row.get('id')} is not a work row")
    jid = str(row.get("id") or "")
    head = str(row.get("head_branch") or "").strip()
    repo, base = _row_gate_ids(row)
    tip = _head_text(tip)
    if not (jid and head and repo and base and tip):
        raise ValueError(f"refused verify: {jid} lacks repo/head_branch/base_branch/tip")
    machine = json.dumps({"repo": repo, "head_branch": head, "base": base, "tip": tip}, sort_keys=True)
    return {
        "kind": VERIFY_KIND,
        "description": VERIFY_SPEC_PREFIX
        + machine
        + "\n"
        + VERIFY_BRIEF.format(repo=repo, job_id=jid, head_branch=head, tip=tip, base=base),
        "repo": repo,
        "project": row.get("project"),
        "base_branch": head,
        "eligible_kinds": list(VERIFY_ELIGIBLE_KINDS),
        "priority": row.get("priority") or 0,
        "parent_job_id": jid,
        "comment": f"{VERIFY_BASE_MARK}{base}",
        "idempotency_key": f"{VERIFY_KEY_PREFIX}:{jid}:{tip[:12]}",
    }


#: Synthetic findings for a strong approve whose gates came back dirty.
_GATE_FINDING_TITLES = {
    "suite": "merged-tree test suite is not clean",
    "import_preflight": "import preflight is not clean",
}


def gate_review(reading: dict[str, Any], gates: dict[str, Any]) -> dict[str, Any]:
    """A request_changes reading built from DIRTY gates, for the fix path.

    The objective gates are the requester here, not a reviewer family: no
    family is excluded from fixing because of them."""
    findings = []
    for name, title in _GATE_FINDING_TITLES.items():
        gate = gates.get(name) if isinstance(gates, dict) else None
        if isinstance(gate, dict) and gate.get("clean") is True:
            continue
        detail = str((gate or {}).get("detail") or "") if isinstance(gate, dict) else ""
        findings.append({"severity": "high", "location": name, "title": title, "body": detail[:500]})
    return {
        "verdict": "request_changes",
        "reviewers": ["doctor-gates"],
        "families": [],
        "requested_by": [],
        "strong": False,
        "head": reading.get("head") or "",
        "basis": "gates",
        "findings": findings,
        "blocking": blocking_findings(findings),
        "fingerprints": finding_fingerprints(findings),
        "fixers": [],
        "review_job_id": str(reading.get("review_job_id") or ""),
        "ended_at": reading.get("ended_at") or 0,
    }


#: ``review_state`` tag recorded on a row whose stale evidence could not be
#: re-pointed (a force push): the new head needs its own review.
RETARGET_FORCED_STATE = "verify_tip_forced"
#: ``result["review_state"]`` key naming the sha a row's evidence was re-pointed
#: from a stale one: ``{head, previous, reason}``.
RETARGET_FIELD = "verify_retarget"


def _retarget_target(
    row: dict[str, Any],
    stale_tip: str,
    current_tip: str,
    *,
    head_probe: Callable[[str, str], str | None] | None,
    head_is_verdict_only: Callable[[dict, dict, str, str], bool] | None,
) -> tuple[str, str, bool]:
    """``(sha to re-point at, why, forced)``; ``("", why not, forced)`` when none.

    Operator 2026-10-31/2026-11-02: the verifier reports "origin/<branch> is at
    X, requested Y". Only two moves are safe:

    * X descends from Y and Y is a VERDICT-ONLY descendant of X by the doctor's
      own head-match rule (:func:`doctor_head_match.classify_descendant` --
      ``T..R`` touches only review verdict artifacts). Then an approval of Y
      covers X exactly: that is the ``head_is_verdict_only`` predicate;
    * X descends from Y as ordinary code (a reviewer's fix commit, a
      continuation commit): the evidence is simply older than the branch. Still
      "descends from Y", so the row is re-pointed at X and the gates are
      verified FOR X -- once, by the same (repo, base, tip) marker and cap as
      any other verify request. Nothing about Y is carried over.

    Anything else -- a force push onto an unrelated commit, a rewrite, a graph
    that cannot be read -- is neither: what was proven about Y says nothing
    about X (and never will, Y is not on the branch any more), so the evidence
    is NOT re-pointed, X is re-reviewed, and Y is never marked green. That is
    ``forced=True``. A probe that simply could not answer is NOT a rewrite: it
    is reported as ``forced=False`` so the caller may ask again later, bounded
    by the ordinary per-(row, tip) retry cap.

    ``head_probe(stale_tip, current_tip)`` is the workspace holding both
    commits (git answers ancestry there); ``head_is_verdict_only`` is the
    doctor's own wired classifier (it may reach a child workspace or the mirror
    by itself). Either may be absent; an absent probe is "not proven", which is
    the safe answer."""
    if not stale_tip or not current_tip:
        return "", "tip mismatch: the branch's current tip is unreadable", False
    if current_tip == stale_tip:
        # The tip did not move: anything that was proven about it still holds,
        # so nothing is re-pointed and nothing is re-reviewed.
        return "", "tip mismatch: the branch is still at the requested tip", False
    if head_is_verdict_only is not None:
        try:
            if head_is_verdict_only(row, row, stale_tip, current_tip):
                return (
                    current_tip,
                    (
                        f"retargeted {stale_tip[:12]}->{current_tip[:12]}: a verdict-only descendant (an approval of "
                        f"{stale_tip[:12]} covers it)"
                    ),
                    False,
                )
        except Exception as exc:  # noqa: BLE001 -- an unreadable graph is not proof of a descent
            log.warning("verify: verdict-only check for %s failed: %s", str(row.get("id") or "")[:12], exc)
    if head_probe is not None:
        try:
            repo = head_probe(stale_tip, current_tip)
        except Exception as exc:  # noqa: BLE001 -- an unreadable graph is not proof of a descent
            log.warning("verify: no workspace for %s..%s: %s", stale_tip[:12], current_tip[:12], exc)
            repo = None
        if repo and doctor_head_match.is_ancestor_or_same(str(repo), stale_tip, current_tip):
            return current_tip, f"retargeted {stale_tip[:12]}->{current_tip[:12]}: a descendant of it", False
        if not repo:
            # git was never asked: no answer is NOT the answer "not a descendant".
            return (
                "",
                (
                    f"tip mismatch: no workspace holds both {stale_tip[:12]} and {current_tip[:12]}, so the descent "
                    "cannot be proven yet; not re-pointed"
                ),
                False,
            )
    elif head_is_verdict_only is None:
        return "", "tip mismatch: no way to prove a descent, so the new head is not re-pointed", False
    return (
        "",
        (
            f"tip mismatch: {current_tip[:12]} is not a descendant of {stale_tip[:12]} (or git could not prove it); "
            "the stale evidence is not re-pointed, the new head needs its own review"
        ),
        True,
    )


def _retarget_row(row: dict[str, Any], retargeted: str, reason: str) -> bool:
    """Point a stale row's evidence at ``retargeted``; ``False`` when it could not.

    Rewrites the delivered head (``head_sha`` and the result's own copy) and
    records why in ``result["review_state"]``. The row's status and its earlier
    reviews stay untouched, and NOTHING is inherited: an approve or a gate
    record names a sha, so one recorded for the old tip does not cover this one
    and the gates must be verified for ``retargeted`` itself."""
    if not retargeted or not isinstance(row.get("result"), dict):
        return False
    result = row["result"]
    previous = str(result.get("head_sha") or row.get("head_sha") or "").strip()
    result["head_sha"] = retargeted
    review_state = result.get("review_state")
    review_state = dict(review_state) if isinstance(review_state, dict) else {}
    review_state[RETARGET_FIELD] = {"head": retargeted, "previous": previous, "reason": reason}
    result["review_state"] = review_state
    return True


def _stale_verify(
    row: dict[str, Any],
    tip: str,
    marker: dict[str, Any],
    *,
    state: Any,
    now: float,
    dry_run: bool,
    escalate: Callable[[dict, str], None] | None,
    request_verify: Callable[[dict], tuple[int, Any]],
    allow: bool,
    head_probe: Callable[[str, str], str | None] | None,
    head_is_verdict_only: Callable[[dict, dict, str, str], bool] | None,
) -> Outcome | tuple[Outcome, dict | None]:
    """Decide a stale (row, tip) ONCE: re-point and verify, or re-review.

    The stale tip is never re-requested (the same refusal would come back), and
    it is never marked green: a gate record or approve of ``tip`` says nothing
    about the commit the branch is at now."""
    jid = str(row.get("id") or "")
    current = stale_tip_current(marker) or stale_tip_current(result_dict(row))
    target, why, forced = _retarget_target(
        row,
        tip,
        current,
        head_probe=head_probe,
        head_is_verdict_only=head_is_verdict_only,
    )
    if not target:
        # The graph is unreadable (a PROBE failure, not a rewrite): asking again
        # could succeed once git answers, so this keeps the ordinary cap. The
        # "escalated already" tag below is what makes the FIRST call escalate.
        if not forced:
            return Outcome(jid, VERIFY_STALE, "verify", f"stale {tip[:12]}: {why}", reason=VERIFY_STALE_REASON), None
        # The branch was REWRITTEN (or its current tip is unreadable): nothing
        # that was proven about ``tip`` carries over, so the row must be REVIEWED
        # at the new head. Recorded once; the row's continuation is refused until
        # a review names that head (never a silent loop on the old evidence).
        # ``forced`` is passed through, never assumed: the durable marker is
        # read by later sweeps and must record WHY the tip went stale.
        _mark_tip_stale(state, row, tip, now=now, detail=why, current=current, forced=forced)
        key = f"{verify_marker_key(jid, tip)}:forced"
        first = isinstance(state.value(key, None), dict)
        if not first and not dry_run:
            state.set_value(key, {"at": now, "current_tip": current}, ttl=MARK_TTL_SEC)
        if first:
            return Outcome(jid, VERIFY_FORCED, "verify", "escalated already", reason=why), None
        if dry_run:
            return Outcome(jid, DRY_WOULD_APPLY, "verify", f"would re-review {current[:12]}"), None
        if escalate is not None:
            escalate(row, f"verify: {why}; the row needs a review of {current[:12]}")
        return Outcome(jid, VERIFY_FORCED, "verify", f"rewritten branch, re-review {current[:12]}", reason=why), None
    if marker.get("retargeted") == target:
        return Outcome(jid, VERIFY_RETARGETED, "verify", f"already re-pointed at {target[:12]}"), None
    if gate_record(state, repo=_row_gate_ids(row)[0], base=_row_gate_ids(row)[1], tip=target) is not None:
        # The gates of the target were already proven (a verify that finished
        # after an earlier sweep): re-point the row's evidence without spending
        # another verify request. Only the EVIDENCE moves -- the record was made
        # for ``target`` itself, nothing of ``tip``'s is inherited.
        _retarget_row(row, target, why)
        _mark_tip_stale(state, row, tip, now=now, detail=why, current=current, retargeted=target)
        return Outcome(jid, VERIFY_RETARGETED, "verify", f"{why} (gates already recorded)"), None
    detail = f"verify {target[:12]} (re-pointed from the stale {tip[:12]}) merged with {_row_gate_ids(row)[1]}"
    if dry_run:
        return Outcome(jid, DRY_WOULD_APPLY, "verify", why), None
    spec_row = json.loads(json.dumps(row))
    if not _retarget_row(spec_row, target, why):
        return Outcome(jid, SKIPPED, "verify", "row has no result to re-point"), None
    try:
        spec = verify_spec(spec_row, target)
    except ValueError as exc:
        return Outcome(jid, SKIPPED, "verify", str(exc)), None
    if not allow:
        return Outcome(jid, "deferred", "verify", f"per-sweep cap ({VERIFY_MAX_PER_SWEEP})"), None
    if len(_hourly_stamps(state, now, VERIFY_HOURLY_KEY)) >= VERIFY_MAX_PER_HOUR:
        return Outcome(jid, THROTTLED, "verify", f"hourly brake ({VERIFY_MAX_PER_HOUR} per hour)"), None
    if not state_durable(state):
        return Outcome(jid, REFUSED, "verify", DURABLE_STATE_UNAVAILABLE), None
    _reserve_hourly(state, now, VERIFY_HOURLY_KEY)
    if not state_durable(state):
        return Outcome(jid, REFUSED, "verify", DURABLE_STATE_UNAVAILABLE), None
    code, resp = request_verify(spec)
    new_id = resp.get("id") if isinstance(resp, dict) else None
    if code not in (200, 201) or not new_id:
        return Outcome(jid, FAILED, "verify", detail, error=f"submit http={code}"), spec
    _retarget_row(row, target, why)
    _mark_tip_stale(state, row, tip, now=now, detail=why, current=current, retargeted=target)
    state.set_value(
        verify_marker_key(jid, target),
        {"job_id": str(new_id), "tip": target, "at": now, "attempt": 1},
        ttl=MARK_TTL_SEC,
    )
    return Outcome(jid, VERIFY_RETARGETED, "verify", f"{detail} (job {str(new_id)[:12]})", reason=why), spec


def _request_verify(
    row: dict[str, Any],
    tip: str,
    *,
    state: Any,
    request_verify: Callable[[dict], tuple[int, Any]],
    now: float,
    dry_run: bool,
    allow: bool,
    escalate: Callable[[dict, str], None] | None = None,
    head_probe: Callable[[str, str], str | None] | None = None,
    head_is_verdict_only: Callable[[dict, dict, str, str], bool] | None = None,
) -> tuple[Outcome, dict | None]:
    """Submit the verify job for (row, tip) once; capped and durable.

    A requested job that finished with no valid record (the provider marks it
    ``unreadable``) is re-requested at most ``VERIFY_UNREADABLE_RETRIES``
    times, each under a fresh idempotency key; after that the row is escalated
    ONCE and the gates stay unknown -- never a loop, never clean.

    A STALE tip (the branch moved past it, operator 2026-11-02) is decided once
    per (row, tip): the row's evidence is re-pointed at the tip the branch is
    AT and verify is requested for THAT tip once (bounded by the same marker +
    retry cap per (repo, base, tip) as any other request), or -- when the new
    tip does not descend from the stale one -- the row is left for its own
    review (it is no longer continued here until a review names the new head)
    and the stale tip is never marked green."""
    jid = str(row.get("id") or "")
    key = verify_marker_key(jid, tip)
    marker = state.value(key, None)
    attempt = 1
    repo_kind, _why = verification.kind_for(_row_gate_ids(row)[0])
    if not repo_kind:
        # No suite the verifier could run: every request would come back "no
        # suite known" (a verify job that can never pass). Ask nothing; the
        # repo needs a declared kind (a suite, or ``none`` with a justification
        # in hive/core/verification.json). Escalated ONCE per (row, tip).
        why = (
            f"gates: repo {_row_gate_ids(row)[0]!r} has no verification kind (no hive-verifier suite and no "
            "entry in hive/core/verification.json); no verify job is requested until one is declared"
        )
        esc_key = f"{key}:no_suite"
        if dry_run or isinstance(state.value(esc_key, None), dict) or escalate is None:
            return Outcome(jid, VERIFY_NO_SUITE, "verify", "escalated already", reason=why), None
        escalate(row, why)
        state.set_value(esc_key, {"at": now}, ttl=MARK_TTL_SEC)
        return Outcome(jid, ESCALATED, "verify", VERIFY_NO_SUITE, reason=why), None
    if isinstance(marker, dict):
        if marker.get("stale"):
            return _stale_verify(
                row,
                tip,
                marker,
                state=state,
                now=now,
                dry_run=dry_run,
                escalate=escalate,
                request_verify=request_verify,
                allow=allow,
                head_probe=head_probe,
                head_is_verdict_only=head_is_verdict_only,
            )
        if not marker.get("unreadable"):
            return Outcome(jid, VERIFY_PENDING, "verify", f"gates pending on {tip[:12]}"), None
        attempt = max(int(marker.get("attempt") or 1), 1)
        if attempt > VERIFY_UNREADABLE_RETRIES:
            why = (
                f"gates: {attempt} verify job(s) for {tip[:12]} finished with no valid verifier record "
                f"(last {str(marker.get('job_id') or '')[:12]} {marker.get('status') or '?'}); "
                "gates stay unknown, not re-requesting"
            )
            esc_key = f"{key}:escalated"
            if dry_run or isinstance(state.value(esc_key, None), dict) or escalate is None:
                return Outcome(jid, VERIFY_UNREADABLE, "verify", "escalated already", reason=why), None
            escalate(row, why)
            state.set_value(esc_key, {"at": now}, ttl=MARK_TTL_SEC)
            return Outcome(jid, ESCALATED, "verify", VERIFY_UNREADABLE, reason=why), None
    try:
        spec = verify_spec(row, tip)
    except ValueError as exc:
        return Outcome(jid, SKIPPED, "verify", str(exc)), None
    suffix = str(marker.get("key_suffix") or "") if isinstance(marker, dict) else ""
    if isinstance(marker, dict):
        # A re-request: the bus would answer the original key with the old job.
        spec["idempotency_key"] = f"{spec['idempotency_key']}:r{attempt}" + (f":{suffix}" if suffix else "")
    if not allow:
        return Outcome(jid, "deferred", "verify", f"per-sweep cap ({VERIFY_MAX_PER_SWEEP})"), None
    if len(_hourly_stamps(state, now, VERIFY_HOURLY_KEY)) >= VERIFY_MAX_PER_HOUR:
        return Outcome(jid, THROTTLED, "verify", f"hourly brake ({VERIFY_MAX_PER_HOUR} per hour)"), None
    detail = f"verify {tip[:12]} merged with {_row_gate_ids(row)[1]}"
    if isinstance(marker, dict):
        detail += f" (re-request {attempt}/{VERIFY_UNREADABLE_RETRIES} after an unreadable result)"
    if dry_run:
        return Outcome(jid, DRY_WOULD_APPLY, "verify", detail), spec
    if not state_durable(state):
        return Outcome(jid, REFUSED, "verify", DURABLE_STATE_UNAVAILABLE), None
    _reserve_hourly(state, now, VERIFY_HOURLY_KEY)
    if not state_durable(state):
        return Outcome(jid, REFUSED, "verify", DURABLE_STATE_UNAVAILABLE), None
    code, resp = request_verify(spec)
    new_id = resp.get("id") if isinstance(resp, dict) else None
    if code not in (200, 201) or not new_id:
        return Outcome(jid, FAILED, "verify", detail, error=f"submit http={code}"), spec
    state.set_value(
        key,
        {
            "job_id": str(new_id),
            "tip": tip,
            "at": now,
            "attempt": attempt + (1 if isinstance(marker, dict) else 0),
            # A doctor reset (author gap, 2026-11-02) keeps its own key family.
            **({"key_suffix": suffix} if suffix else {}),
        },
        ttl=MARK_TTL_SEC,
    )
    return Outcome(jid, VERIFY_REQUESTED, "verify", f"{detail} (job {str(new_id)[:12]})"), spec


def record_spend(state: Any, job_id: str, usd: float, *, now: float | None = None) -> float:
    """Add ``usd`` to the row's grind spend and return the total."""
    key = f"{_KEY_MARK}:grind:spend:{job_id}"
    spent = 0.0
    raw = state.value(key, None)
    if isinstance(raw, dict):
        try:
            spent = float(raw.get("usd") or 0.0)
        except (TypeError, ValueError):
            spent = 0.0
    total = max(spent, 0.0) + max(float(usd or 0.0), 0.0)
    stamp = time.time() if now is None else float(now)
    state.set_value(key, {"usd": round(total, 6), "at": stamp}, ttl=MARK_TTL_SEC)
    return total


def grind_spend(state: Any, job_id: str) -> float:
    """What the row's grind has spent so far (USD)."""
    raw = state.value(f"{_KEY_MARK}:grind:spend:{job_id}", None)
    try:
        return max(float((raw or {}).get("usd") or 0.0), 0.0) if isinstance(raw, dict) else 0.0
    except (TypeError, ValueError):
        return 0.0


def _grind_key(job_id: str) -> str:
    return f"{_KEY_MARK}:grind:state:{job_id}"


def grind_state(row: dict[str, Any], state: Any) -> dict[str, Any]:
    """The row's durable grind state: rounds, reviewed heads, fingerprints, fixers."""
    raw = state.value(_grind_key(str(row.get("id") or "")), None)
    base = {
        "rounds": 0,
        "lineage_round": 0,
        "reviewed": [],
        "unresolved": [],
        "fingerprints": [],
        "fixers": [],
        "fix_pending": None,
        "rejections": 0,
        # Quota walls (operator 2026-10-31, live 2026-11-02): a round that
        # never ran learns nothing, is not a stall, and does not spend the cap.
        "walled_round": None,
        "walled_rounds": 0,
    }
    if isinstance(raw, dict):
        for name, default in base.items():
            value = raw.get(name, default)
            base[name] = value if isinstance(value, type(default)) or default is None else default
    return base


def save_grind_state(job_id: str, state: Any, data: dict[str, Any], *, now: float) -> None:
    """Persist the grind state (durable: every guard on the loop reads it)."""
    state.set_value(_grind_key(job_id), {**data, "at": now}, ttl=MARK_TTL_SEC)


def continuation_lineage(row: dict[str, Any], state: Any = None) -> tuple[str, int]:
    """``(root work row id, round)`` of a row: ``(own id, 0)`` for an original.

    The doctor records each continuation it submits (durable, keyed on the new
    job id) and also spells it in the job's ``idempotency_key``; either is
    enough, so a row whose key the bus dropped still counts its rounds."""
    jid = str(row.get("id") or "")
    if state is not None and jid:
        recorded = state.value(_lineage_key(jid), None)
        if isinstance(recorded, dict) and recorded.get("root"):
            try:
                return str(recorded["root"]), int(recorded.get("round") or 0)
            except (TypeError, ValueError):
                pass
    match = _CONTINUATION_KEY_RE.match(str(row.get("idempotency_key") or ""))
    if match:
        return match.group("root"), int(match.group("round"))
    return jid, 0


def _lineage_key(job_id: str) -> str:
    return f"{_KEY_MARK}:continuation:lineage:{job_id}"


def _rounds_key(root: str) -> str:
    return f"{_KEY_MARK}:continuation:rounds:{root}"


def continuation_escalation_key(root: str) -> str:
    return f"{_KEY_MARK}:continuation:escalated:{root}"


#: The hourly brake's own durable record: ``{"stamps": [module-clock seconds]}``.
HOURLY_KEY = f"{_KEY_MARK}:continuation_hourly"


def lineage_unknown_key(job_id: str) -> str:
    return f"{_KEY_MARK}:continuation_lineage_unknown:{job_id}"


def state_durable(state: Any) -> bool:
    """Whether the store is durable: loaded AND persisting. Missing flags are a no."""
    try:
        return bool(state.loaded_ok) and bool(state.persist_ok)
    except Exception:  # noqa: BLE001 -- an unreadable store is not a durable one
        return False


def _hourly_stamps(state: Any, now: float, key: str = HOURLY_KEY) -> list[float]:
    """Creation stamps still inside the hour. A stamp in the FUTURE (a clock that
    moved backwards) still counts: the brake never loosens on a clock jump."""
    raw = state.value(key, None)
    stamps = raw.get("stamps") if isinstance(raw, dict) else None
    out = []
    for stamp in stamps if isinstance(stamps, list) else []:
        try:
            value = float(stamp)
        except (TypeError, ValueError):
            continue
        if now - value <= HOURLY_WINDOW_SEC:
            out.append(value)
    return out


def continuations_last_hour(state: Any, now: float | None = None) -> int:
    """Continuation jobs the doctor created (or tried to) in the last hour."""
    return len(_hourly_stamps(state, time.time() if now is None else float(now)))


def _reserve_hourly(state: Any, now: float, key: str = HOURLY_KEY) -> None:
    """Count one creation BEFORE submitting: a submit that timed out may still
    have created the job, so a failure is counted too (fail closed)."""
    stamps = _hourly_stamps(state, now, key) + [now]
    state.set_value(key, {"stamps": stamps}, ttl=max(MARK_TTL_SEC, 2 * HOURLY_WINDOW_SEC))


#: The first line of every continuation brief (see :func:`continuation_brief`).
_BRIEF_MARKER_RE = re.compile(r"\bContinuation round \d+ of \d+ for work job\b")
_BRIEF_FIELDS = ("description", "brief", "prompt", "task")


class LineageLookupError(RuntimeError):
    """The parent chain could not be read: lineage is neither proven nor disproven."""


def _own_continuation_markers(row: dict[str, Any]) -> str:
    """The continuation marker the row itself carries, '' when none."""
    if str(row.get("idempotency_key") or "").startswith(CONTINUATION_KEY_PREFIX + ":"):
        return "idempotency_key"
    res = result_dict(row)
    for holder in (row, res):
        for name in _BRIEF_FIELDS:
            text = holder.get(name)
            if isinstance(text, str) and (_BRIEF_MARKER_RE.search(text) or CONTINUATION_INSTRUCTION in text):
                return "brief_marker"
    if _ROUND_SUFFIX_RE.search(str(row.get("head_branch") or "").strip()):
        return "round_branch"
    return ""


def _doctor_continued(state: Any, job_id: str) -> bool:
    """Whether the store shows the doctor continued ``job_id`` or it is a continuation."""
    if state is None or not job_id:
        return False
    if isinstance(state.value(_lineage_key(job_id), None), dict):
        return True
    if state.value(_rounds_key(job_id), None):
        return True
    keys = getattr(state, "keys", None)
    return bool(callable(keys) and keys(f"{_KEY_MARK}:continuation:{job_id}:"))


def continuation_evidence(
    row: dict[str, Any],
    state: Any = None,
    *,
    job_lookup: Callable[[str], dict | None] | None = None,
    max_hops: int = 8,
) -> str:
    """Why ``row`` looks like a continuation, '' when nothing says so.

    Read independently of the lineage record and of a well-formed key, so a row
    that lost both is still recognised: a ``doctor-continuation:`` key prefix,
    the brief's marker in its description, a ``-rN`` head branch, a parent the
    store shows the doctor continued, or (with ``job_lookup``) a parent chain in
    which a work row's head is this row's base or carries a marker itself.
    Raises :class:`LineageLookupError` when the chain cannot be read."""
    own = _own_continuation_markers(row)
    if own:
        return own
    current = row
    seen = {str(row.get("id") or "")}
    for _hop in range(max_hops):
        pid = str(current.get("parent_job_id") or "").strip()
        if not pid or pid in seen:
            return ""
        seen.add(pid)
        if _doctor_continued(state, pid):
            return "parent_continued"
        if job_lookup is None:
            return ""
        try:
            parent = job_lookup(pid)
        except Exception as exc:  # noqa: BLE001 -- unreadable is not "no parent"
            raise LineageLookupError(f"parent {pid} unreadable: {exc}") from exc
        if not isinstance(parent, dict):
            return ""
        if review_queue.is_review_kind(parent) or str(parent.get("kind") or "").startswith(("review:", "triage:")):
            return ""
        base = str(current.get("base_branch") or "").strip()
        if base and base == str(parent.get("head_branch") or "").strip():
            return "parent_chain"
        if _own_continuation_markers(parent):
            return "parent_chain"
        current = parent
    return ""


def _lineage_recorded(row: dict[str, Any], state: Any) -> bool:
    """Whether :func:`continuation_lineage` reads a real record (not the fallback)."""
    jid = str(row.get("id") or "")
    recorded = state.value(_lineage_key(jid), None) if jid else None
    if isinstance(recorded, dict) and recorded.get("root"):
        try:
            int(recorded.get("round") or 0)
            return True
        except (TypeError, ValueError):
            pass
    return bool(_CONTINUATION_KEY_RE.match(str(row.get("idempotency_key") or "")))


def continuation_key(job_id: str, tip: str, round_no: int) -> str:
    """The durable "already continued" marker for one (row, tip, round)."""
    return f"{_KEY_MARK}:continuation:{job_id}:{str(tip or '')[:12] or 'nohead'}:r{int(round_no)}"


def rounds_spent(row: dict[str, Any], state: Any) -> tuple[str, int]:
    """``(root, rounds already submitted for the lineage)``."""
    root, own = continuation_lineage(row, state)
    try:
        recorded = int(state.value(_rounds_key(root), 0) or 0)
    except (TypeError, ValueError):
        recorded = 0
    return root, max(own, recorded)


def delivered_branch(row: dict[str, Any]) -> str:
    """The branch the row's work is ON: ``head_branch``, else the ref it delivered to.

    A ``followup:`` row is submitted with no ``head_branch`` and its author
    picks the branch, recorded only in ``result.remote_ref`` (``refs/heads/<b>``)
    or ``result.branch``. Never invented: a review ref, ``main``/``master``, the
    row's own base and an invalid name are not delivered branches ("")."""
    head = str(row.get("head_branch") or "").strip()
    if head:
        return head
    res = result_dict(row)
    ref = str(res.get("remote_ref") or "").strip()
    if ref:
        branch = ref[len("refs/heads/") :] if ref.startswith("refs/heads/") else ""
    else:
        branch = str(res.get("branch") or "")
    branch = branch.strip().strip("/")
    if not branch or branch.startswith("review/") or branch in ("main", "master"):
        return ""
    if branch == str(row.get("base_branch") or "").strip() or not _valid_branch(branch):
        return ""
    return branch


#: HCP-03 (2026-11-07): ``1`` restores the legacy ``<branch>-rN`` continuation
#: siblings. Unset (the default) a continuation is a new head on the row's OWN
#: branch, the rule the control plane's reviewer already follows.
SIBLING_BRANCHES_ENV = "HIVE_DOCTOR_SIBLING_BRANCHES"


def sibling_branches_enabled(env: Any = None) -> bool:
    """Whether continuations still cut ``-rN`` siblings (read on every call; default off)."""
    source = os.environ if env is None else env
    return str(source.get(SIBLING_BRANCHES_ENV) or "").strip().lower() in ("1", "true", "yes", "on")


def continuation_branch(row: dict[str, Any], round_no: int, state: Any = None) -> str:
    """The branch a continuation of ``row`` runs on; "" when the row names no branch.

    Default (HCP-03): the delivered branch itself
    (:func:`hive.cp.reviewer.same_branch`), so a fix round or refresh is a new
    head on the same branch. A legacy sibling row (``x-r2``) is continued on
    its own branch, never on a new ``x-r3``.

    With ``HIVE_DOCTOR_SIBLING_BRANCHES=1`` (rollback): ``<slug>-rN``, the slug
    being the delivered branch without a previous ``-rN`` (stripped only from a
    row that IS a continuation). A row that names no branch gets "": a bare
    ``-rN`` is not a branch (live 2026-11-03, 01a19f7b: the bus refused ``-r1``
    with 422 on every sweep)."""
    head = delivered_branch(row)
    if not head:
        return ""
    if not sibling_branches_enabled():
        from hive.cp import reviewer as cp_reviewer

        return cp_reviewer.same_branch(head)
    _root, own = continuation_lineage(row, state)
    slug = _ROUND_SUFFIX_RE.sub("", head) if own else head
    return f"{slug}-r{int(round_no)}"


def _hard_lane_routes(roster: list[dict]) -> list[dict]:
    flags = lambda r: r.get("flags") if isinstance(r.get("flags"), dict) else {}  # noqa: E731
    hard = [r for r in roster if review_queue._int_flag(flags(r).get("hard_lane_priority")) > 0]
    return sorted(hard, key=lambda r: review_queue._bulk_key(r, review_queue.LANE_HARD))


def _author_family(row: dict[str, Any]) -> str:
    author = author_model(row)
    return review_queue.family_of(author) if author else ""


# ── Provider quota memory (operator 2026-10-31, live 2026-11-02) ────────────
# The incident: the MiniMax Token Plan 5h window was exhausted (6 % left), and
# every continuation fixer still ran on MiniMax-M3. Each fix round died
# ``provider_rate_limited`` before it could change a line, the SAME finding
# fingerprint came back, and the stall guard escalated the row -- six rows
# stuck for an operator. The roster's health mechanism already models "this
# route must not receive more work" (``REVIEW_QUEUE_ROUTE_HEALTH``); what it
# lacked was the fleet's own knowledge that a provider answered 429.
#
# This is that knowledge, in ONE process-global map: ``{key: {"at": observed,
# "reset_at": known reset or None, "model": model}}``. Keys are a route id, a
# model id and a family, so the roster's health check answers for every spelling
# a route carries. It is filled from
#   * the worker's host-local cooldown marker (``deploy/hive_worker.py`` writes
#     it on a Token Plan 429), and
#   * the bus rows themselves (``result.failure_reason ==
#     provider_rate_limited`` / ``result.provider_cooldown``), which is how one
#     host's 429 reaches every host's doctor.
# The pick makes NO network call: an unlisted key is unknown, not limited.
RECENT_PROVIDER_LIMITS: dict[str, dict[str, Any]] = {}

#: How long a 429 is remembered when the row names no reset (a Token Plan
#: 5-hour window is the longest provider window the fleet sees).
PROVIDER_QUOTA_MEMORY_SEC = _env_count("HIVE_DOCTOR_PROVIDER_QUOTA_MEMORY_SEC", 5 * 3600)

#: How many recent rows one sweep reads for the marks (the bus listing is
#: bounded anyway; this only keeps the per-sweep cost flat).
QUOTA_MARK_SCAN_LIMIT = 200

#: The worker's own vocabulary: the failure reason it reports on a 429, and the
#: marker ``report_provider_cooldown`` leaves on the result.
PROVIDER_RATE_LIMITED = "provider_rate_limited"
_LIMIT_TEXT_RE = re.compile(r"provider_rate_limited|provider[_ -]?cooldown|usage limit|rate[-_ ]?limit|\b429\b", re.I)


def _quota_now(now: float | None) -> float:
    return time.time() if now is None else float(now)


def _quota_keys(name: Any) -> list[str]:
    """Every spelling a route/model answer may arrive under (all lowercase)."""
    text = str(name or "").strip().lower()
    if not text:
        return []
    keys = [text]
    family = review_queue.family_of(text)
    if family and family not in keys:
        keys.append(family)
    return keys


def remember_provider_limit(
    name: Any, *, now: float | None = None, reset_at: float | None = None, model: str | None = None
) -> dict[str, Any]:
    """Remember that ``name``'s provider answered a quota wall (idempotent).

    A still-live entry is only ever EXTENDED (the later reset wins), never
    shortened: a second host's 429 must not cut the hold-off short."""
    at = _quota_now(now)
    until = float(reset_at) if isinstance(reset_at, (int, float)) and reset_at > at else at + PROVIDER_QUOTA_MEMORY_SEC
    entry = {"at": at, "reset_at": until, "model": str(model or name or "")}
    for key in _quota_keys(name):
        current = RECENT_PROVIDER_LIMITS.get(key)
        if isinstance(current, dict) and float(current.get("reset_at") or 0) >= until:
            continue
        RECENT_PROVIDER_LIMITS[key] = entry
    return entry


def quota_limited(name: Any, *, now: float | None = None) -> bool:
    """Whether ``name`` (route id, model id or family) answered a wall recently."""
    at = _quota_now(now)
    for key in _quota_keys(name):
        entry = RECENT_PROVIDER_LIMITS.get(key)
        if not isinstance(entry, dict):
            continue
        until = float(entry.get("reset_at") or 0)
        window = PROVIDER_QUOTA_MEMORY_SEC
        if until <= at and at - float(entry.get("at") or 0) >= window:
            continue  # lapsed: the window and the reset have both passed
        if until > at and at - float(entry.get("at") or 0) < window:
            return True
    return False


def quota_reset_for(name: Any, *, now: float | None = None) -> float | None:
    """The KNOWN reset of ``name``'s wall (None when the fleet did not learn one)."""
    at = _quota_now(now)
    best: float | None = None
    for key in _quota_keys(name):
        entry = RECENT_PROVIDER_LIMITS.get(key)
        if not isinstance(entry, dict):
            continue
        until = float(entry.get("reset_at") or 0)
        # ``remember`` defaults the reset to the memory window; only a reset the
        # row itself named is "known", so anything inside the window is one.
        if until > at and (best is None or until < best):
            best = until
    return best


def _every_rung_walled(
    row: dict[str, Any],
    review: dict[str, Any],
    gs: dict[str, Any],
    *,
    round_no: int,
    roster: list[dict] | None,
    now: float | None,
) -> bool:
    """Whether the next round has NO usable route because every one is walled."""
    at = _quota_now(now)
    fixers = [str(f) for f in (gs.get("fixers") or [])]
    pending = gs.get("fix_pending") if isinstance(gs.get("fix_pending"), dict) else None
    if pending and str(pending.get("head") or ""):
        candidates: list[dict] = list(_reviewer_candidates(row, review, fixers=fixers, roster=roster))
    else:
        candidates = list(fixer_candidates(row, review, fixers=fixers, round_no=round_no, roster=roster, now=at))
    if not candidates:
        return False
    for cand in candidates:
        model = str(cand.get("model") or cand.get("model_id") or "")
        route = cand.get("route") if isinstance(cand.get("route"), dict) else cand
        if not _route_quota_walled(route, model, now=at):
            return False
    return True


def _last_round_died_on_a_wall(children: list[dict], gs: dict[str, Any]) -> bool:
    """Whether this row's most recent grind round died on a provider quota wall.

    The round is the child recorded in ``gs["fix_pending"]`` (a FIX that was
    submitted); its own result names the wall. A row with no pending round is
    judged by its newest child, so a round the store forgot still counts. A
    round that RAN (done, with commits) is never "walled", even if its prose
    mentions a rate limit."""
    pending = gs.get("fix_pending") if isinstance(gs.get("fix_pending"), dict) else None
    wanted_head = str((pending or {}).get("head") or "")
    rounds = [c for c in (children or []) if isinstance(c, dict) and _is_grind_round(c)]
    if not rounds:
        return False
    if wanted_head:
        rounds = [
            c for c in rounds if str(result_dict(c).get("head_sha") or c.get("head_branch") or "") == wanted_head
        ] or rounds
    latest = max(rounds, key=lambda c: float(c.get("ended_at") or c.get("started_at") or 0))
    res = result_dict(latest)
    # A round the worker never CLAIMED did not run: it is still waiting in the
    # queue (the alternate protocol), so the same fingerprint is not "the fix
    # failed". Escalating here would kill a row for a queue wait.
    if not _round_was_claimed(latest):
        return True
    if str(res.get("failure_reason") or "").strip().lower() != PROVIDER_RATE_LIMITED and not isinstance(
        res.get("provider_cooldown"), dict
    ):
        return False
    # A round that produced commits ran: whatever it reported, it was not dead.
    return not (res.get("commits") or str(res.get("head_sha") or "").strip())


def _last_round_awaits_a_worker(children: list[dict], gs: dict[str, Any]) -> bool:
    """Whether this row's most recent grind round is still queued/unclaimed."""
    rounds = [c for c in (children or []) if isinstance(c, dict) and _is_grind_round(c)]
    if not rounds:
        return False
    latest = max(rounds, key=lambda c: float(c.get("ended_at") or c.get("started_at") or 0))
    return not _round_was_claimed(latest)


def _round_was_claimed(job: dict) -> bool:
    """Whether the worker ever picked up this round (claimed it) or started it."""
    # A queued/pending/submitted round is still waiting for a worker, whatever
    # model the spec named: it never ran, so it proves nothing about the fix.
    status = str(job.get("status") or "").strip().lower()
    return status not in {"queued", "pending", "submitted"}


def _is_grind_round(job: dict) -> bool:
    """Whether ``job`` is a grind ROUND this doctor submitted (not a review)."""
    key = str(job.get("idempotency_key") or "")
    return key.startswith(GRIND_KEY_PREFIX + ":")


def _row_quota_mark(row: dict[str, Any], *, now: float) -> dict[str, Any] | None:
    """The quota wall one ROW's own result records, or None.

    Only a row that says so: ``failure_reason == provider_rate_limited`` or a
    ``provider_cooldown`` marker. A row that merely mentions a rate limit in
    prose is not proof that the provider is walled (a 503 from a proxy reads
    "rate limit" too)."""
    res = result_dict(row)
    reason = str(res.get("failure_reason") or "").strip().lower()
    marker = res.get("provider_cooldown")
    if reason != PROVIDER_RATE_LIMITED and not isinstance(marker, dict):
        return None
    if not isinstance(marker, dict):
        marker = {}
    model = str(marker.get("model") or row.get("claimed_model") or "").strip()
    reset_at = marker.get("expires_at")
    if not isinstance(reset_at, (int, float)):
        reset_at = None
    entry = remember_provider_limit(model or marker.get("provider"), now=now, reset_at=reset_at, model=model)
    return entry


def learn_quota_marks(rows: list[dict[str, Any]], *, now: float | None = None) -> int:
    """Record every quota wall ``rows`` themselves report; returns the count."""
    at = _quota_now(now)
    seen = 0
    for row in list(rows or [])[-QUOTA_MARK_SCAN_LIMIT:]:
        if not isinstance(row, dict):
            continue
        entry = _row_quota_mark(row, now=at)
        if entry is not None:
            seen += 1
    return seen


def learn_worker_cooldowns(*, now: float | None = None) -> int:
    """Learn from this host's worker cooldown markers (no provider call).

    ``deploy/hive_worker`` writes ``<state>/cooldowns/<provider>.json`` on a
    Token Plan 429; reading the file is the same kind of host-local read the
    route-health loop already does. A marker missing from this host (the usual
    doctor host) or unreadable is simply not learned: unknown, never "healthy
    walled"."""
    at = _quota_now(now)
    root = str(os.environ.get("HIVE_DOCTOR_COOLDOWN_DIR") or "").strip()
    if not root:
        base = str(os.environ.get("HIVE_WORKER_STATE_DIR") or "").strip() or os.path.join(
            str(os.environ.get("XDG_STATE_HOME") or "").strip() or os.path.expanduser("~/.local/state"),
            "hive-worker",
        )
        root = os.path.join(base, "cooldowns")
    learned = 0
    try:
        names = sorted(os.listdir(root))
    except OSError:
        return 0
    for name in names:
        if not name.endswith(".json"):
            continue
        try:
            with open(os.path.join(root, name), encoding="utf-8") as fh:
                marker = json.load(fh)
            expires = float(marker.get("expires_at") or 0)
        except (OSError, ValueError, TypeError, AttributeError):
            continue
        if expires <= at:
            continue
        remember_provider_limit(
            marker.get("provider") or marker.get("model"),
            now=at,
            reset_at=expires,
            model=str(marker.get("model") or ""),
        )
        learned += 1
    return learned


def fixer_pick(
    row: dict[str, Any],
    review: dict[str, Any],
    *,
    fixers: list[str] | None = None,
    round_no: int = 1,
    roster: list[dict] | None = None,
    now: float | None = None,
) -> dict[str, Any] | None:
    """The model a FIX round runs on (in place, on the row's own branch).

    Alternation (operator 2026-11-01): the fixer's family differs from the
    branch author's, from every reviewer that requested changes, and from every
    family that already fixed this row. Round 1 prefers the author's own
    route (the author knows its own code and is not a reviewer), later rounds
    take the strongest hard-lane route outside every one of those families.

    QUOTA-AWARE (operator 2026-10-31, live 2026-11-02): a provider the fleet
    saw answer a 429 / "Token Plan usage limit reached" / ``provider_rate_limited``
    inside the memory window (``quota_limited``) is SKIPPED, exactly like a
    route the roster's health check marks down. When that leaves no route the
    row does not escalate: ``continue_one`` distinguishes "walled" from "no
    cross-family fixer" and WAITS (``waiting_for_quota``).

    ``{"model", "route"}`` or None (the row escalates: no cross-family fixer)."""
    blocked = {f for f in [*(review.get("requested_by") or []), *(review.get("families") or []), *(fixers or [])] if f}
    blocked |= set(review_queue.FORBIDDEN_FAMILIES) | set(review_queue.NEVER_REVIEW_FAMILIES)
    author_family = _author_family(row)
    # Round 1 fixes in the AUTHOR's own family: the author knows its own code
    # and is not a reviewer, so it is never "a fixer approving its own commit"
    # -- the REVIEWER of the next round is what must differ from the fixer.
    if int(round_no) <= 1:
        author = author_model(row)
        if not author or not author_family:
            return None
        if author_family in blocked:
            return None
        route = roster_route_for(author, roster=roster) if roster else None
        if _route_quota_walled(route, author, now=now):
            # The author's own provider is walled: the alternate protocol is the
            # next healthy rung, never the same dead route again.
            return _next_healthy_fixer(roster, blocked, author_family, now=now)
        return {"model": author, "route": route}
    # Later rounds take the strongest hard-lane route outside every family that
    # reviewed, fixed, or authored this row: the fixer must be cross-family
    # from the reviewer, and a fixer never approves its own commit.
    return _next_healthy_fixer(roster, blocked, author_family, now=now)


def _route_quota_walled(route: dict | None, model: str = "", *, now: float | None = None) -> bool:
    """Whether ``route`` (or the bare ``model``) answered a quota wall recently."""
    if quota_limited(model, now=now):
        return True
    if isinstance(route, dict):
        for key in (route.get("id"), route.get("model_id"), route.get("family"), route.get("role_id")):
            if quota_limited(key, now=now):
                return True
    return False


def _next_healthy_fixer(
    roster: list[dict] | None, blocked: set[str], author_family: str, *, now: float | None = None
) -> dict[str, Any] | None:
    """The strongest hard-lane fixer whose provider is not quota-walled.

    The ladder is the documented one (docs/DOCTOR_REMEDIATION.md): round 2+ is
    the strongest HARD-LANE route outside the reviewer's and the author's
    families. Quota memory only SKIPS a walled hard-lane route; it never widens
    the ladder to the whole roster, and a hard lane with nothing left still
    escalates (the row's own wait is decided by ``_every_rung_walled``)."""
    routes = list(roster if roster is not None else review_queue.load_roster())
    hard = _hard_lane_routes(routes)
    # The documented ladder comes first: the strongest HARD-LANE route whose
    # provider is not quota-walled.
    for route in hard:
        family = str(route.get("family") or "")
        if not family or family in blocked or family == author_family:
            continue
        if _route_quota_walled(route, now=now):
            continue
        return {"model": str(route.get("model_id") or ""), "route": route}
    # ALTERNATE PROTOCOL (operator 2026-10-31: "roster = every local and
    # provider model; always have an alternate review protocol"). This branch is
    # reached ONLY when the hard lane had a family that qualified but every such
    # route answered a quota wall. That is not "no cross-family fixer" -- the
    # lane exists and is walled -- so the rotation moves to the rest of the
    # roster instead of parking the row (live 2026-11-02: codex is the only
    # hard-lane route and its gate fails closed, so every hard-lane fix parked).
    # With NO quota wall in memory the documented verdict stands unchanged: no
    # qualifying hard-lane family means no cross-family fixer, and the row
    # escalates (``test_round_two_with_no_hard_lane_route...``).
    if not _quota_known(now=now):
        return None
    # A wall IS in memory: the lane is not absent, it is unavailable, so the
    # roster is tried before the row is parked.
    return _alternate_fixer(routes, blocked, author_family, now=now)


def _quota_known(*, now: float | None = None) -> bool:
    """Whether the fleet knows of any live provider quota wall."""
    at = _quota_now(now)
    return any(isinstance(entry, dict) and quota_limited(key, now=at) for key, entry in RECENT_PROVIDER_LIMITS.items())


def _alternate_fixer(
    routes: list[dict], blocked: set[str], author_family: str, *, now: float | None = None
) -> dict[str, Any] | None:
    """The roster's next cross-family fixer after a walled hard lane.

    STRONG families first (a weak route is what died in the incident), then a
    provider-class route over a local one, then the route the quota memory does
    not name -- so a walled provider cannot hand its work to its own sibling."""
    at = _quota_now(now)

    def rank(route: dict) -> tuple[bool, bool, bool, str]:
        model = str(route.get("model_id") or "")
        return (
            _route_quota_walled(route, model, now=at),
            not is_strong_reviewer(model),
            str(route.get("location") or "") != "provider",
            model,
        )

    for route in sorted(routes, key=rank):
        family = str(route.get("family") or "")
        if not family or family in blocked or family == author_family:
            continue
        if isinstance(route.get("flags"), dict) and route["flags"].get("review_only"):
            # a review-only route (the shared-key TokenLab routes, 2026-11-12) never authors a fix round
            continue
        if _route_quota_walled(route, str(route.get("model_id") or ""), now=at):
            continue
        return {"model": str(route.get("model_id") or ""), "route": route}
    return None


def fixer_candidates(
    row: dict[str, Any],
    review: dict[str, Any],
    *,
    fixers: list[str] | None = None,
    round_no: int = 1,
    roster: list[dict] | None = None,
    now: float | None = None,
) -> list[dict[str, Any]]:
    """Every fixer the rotation would allow, walled or not (the wall is why a
    row waits rather than escalates: ``continue_one`` asks this before saying
    "no cross-family fixer")."""
    blocked = {f for f in [*(review.get("requested_by") or []), *(review.get("families") or []), *(fixers or [])] if f}
    blocked |= set(review_queue.FORBIDDEN_FAMILIES) | set(review_queue.NEVER_REVIEW_FAMILIES)
    author_family = _author_family(row)
    out: list[dict[str, Any]] = []
    if int(round_no) <= 1:
        author = author_model(row)
        if author and author_family and author_family not in blocked:
            out.append({"model": author, "route": roster_route_for(author, roster=roster) if roster else None})
        return out
    for route in _hard_lane_routes(list(roster if roster is not None else review_queue.load_roster())):
        family = str(route.get("family") or "")
        if not family or family in blocked or family == author_family:
            continue
        out.append({"model": str(route.get("model_id") or ""), "route": route})
    return out


def ladder_pick(
    row: dict[str, Any], review: dict[str, Any], round_no: int, *, roster: list[dict] | None = None
) -> dict[str, Any] | None:
    """The model a continuation round runs on, or None (the row escalates).

    Round 1: the AUTHOR's own model -- same family as the author, which must
    not be a family that requested changes. Round 2+: the strongest hard-lane
    route (``hard_lane_priority``, ``review_queue``'s hard-lane order) whose
    family requested no changes and is not forbidden. ``{"model", "route"}``."""
    blocked = {f for f in [*(review.get("requested_by") or []), *(review.get("families") or [])] if f}
    if int(round_no) <= 1:
        author = author_model(row)
        family = review_queue.family_of(author) if author else ""
        if not family or family in blocked or family in review_queue.FORBIDDEN_FAMILIES:
            return None
        route = roster_route_for(author, roster=roster) if roster else None
        return {"model": author, "route": route}
    for route in _hard_lane_routes(list(roster if roster is not None else review_queue.load_roster())):
        family = str(route.get("family") or "")
        if not family or family in blocked or family in review_queue.FORBIDDEN_FAMILIES:
            continue
        return {"model": str(route.get("model_id") or ""), "route": route}
    return None


def _walled_rounds(gs: dict[str, Any]) -> int:
    """Rounds that ran into a quota wall (not counted against the round cap)."""
    try:
        return max(0, int(gs.get("walled_rounds") or 0))
    except (TypeError, ValueError):
        return 0


def _quota_walled_candidates(
    row: dict[str, Any],
    review: dict[str, Any],
    *,
    fixers: list[str] | None,
    round_no: int,
    roster: list[dict] | None,
    kind: str,
    now: float | None = None,
) -> dict[str, str] | None:
    """The walled providers that blocked ``kind``, or None when nothing is walled.

    None means the pick failed for the ordinary reason (no cross-family fixer,
    no strong review family): that still escalates. A non-empty mapping means
    every allowed rung is walled and the row must WAIT."""
    if kind == FIX:
        candidates = fixer_candidates(row, review, fixers=fixers, round_no=round_no, roster=roster, now=now)
    else:
        candidates = _reviewer_candidates(row, review, fixers=fixers, roster=roster)
    at = _quota_now(now)
    walled: dict[str, str] = {}
    for cand in candidates:
        model = str(cand.get("model") or cand.get("model_id") or "")
        route = cand.get("route") if isinstance(cand.get("route"), dict) else cand
        if _route_quota_walled(route, model, now=at):
            for key in _quota_keys(model) or ([model] if model else []):
                entry = RECENT_PROVIDER_LIMITS.get(key)
                if isinstance(entry, dict) and quota_limited(key, now=at):
                    walled[str(entry.get("provider") or key)] = str(entry.get("reset_at") or entry.get("reset") or "")
                elif model or key:
                    walled.setdefault(str(model or key), "")
    if not walled and not candidates:
        # The ladder came back EMPTY because a quota wall removed the only rung
        # that was eligible (e.g. round 2's hard-lane route). A wall is not
        # "no cross-family fixer": the row waits for the reset instead of
        # escalating. Only rungs the rotation would otherwise allow count.
        walled = _walled_ladder_rungs(review, fixers=fixers, round_no=round_no, roster=roster, kind=kind, now=at)
    return walled or None


def _walled_ladder_rungs(
    review: dict[str, Any],
    *,
    fixers: list[str] | None,
    round_no: int,
    roster: list[dict] | None,
    kind: str,
    now: float,
) -> dict[str, str]:
    """Walled models that the ladder would allow but a recent 429 removed.

    Same rotation rules as the pick (blocked families, forbidden reviewers),
    but a wall does NOT disqualify a rung from counting here: that is the
    whole point. ``kind`` only decides which route pool to walk."""
    blocked = {f for f in [*(review.get("requested_by") or []), *(review.get("families") or []), *(fixers or [])] if f}
    blocked |= set(review_queue.FORBIDDEN_FAMILIES) | set(review_queue.NEVER_REVIEW_FAMILIES)
    out: dict[str, str] = {}
    if kind == FIX and int(round_no) <= 1:
        return out
    for route in list(roster if roster is not None else review_queue.load_roster()):
        model = str(route.get("model_id") or "")
        if not model:
            continue
        family = str(route.get("family") or "")
        if family and family in blocked:
            continue
        if _route_quota_walled(route, model, now=now):
            entry = next(
                (
                    RECENT_PROVIDER_LIMITS[k]
                    for k in (_quota_keys(model) or [model])
                    if isinstance(RECENT_PROVIDER_LIMITS.get(k), dict)
                ),
                None,
            )
            out[family or model] = str((entry or {}).get("reset_at") or (entry or {}).get("reset") or "")
    return out


def _earliest_quota_reset(walled: dict[str, str]) -> float | None:
    """The earliest known reset among the walled providers, as an epoch float."""
    epochs: list[float] = []
    for value in walled.values():
        if not value:
            continue
        try:
            epochs.append(float(value))
        except (TypeError, ValueError):
            continue
    return min(epochs) if epochs else None


def _waiting_for_quota_note(
    row: dict[str, Any],
    review: dict[str, Any],
    walled: dict[str, str],
    *,
    kind: str,
    round_no: int,
    now: float | None = None,
) -> str:
    """The ONE operator-facing note for a row waiting on a quota window."""
    resets = [r for r in walled.values() if r]
    earliest = min(resets) if resets else ""
    providers = ", ".join(sorted(walled))
    note = f"waiting_for_quota: {providers} hit a provider quota wall (round {round_no} {kind})"
    if earliest:
        note += f"; earliest reset {earliest}"
    return note


def _reviewer_pick(
    row: dict[str, Any],
    review: dict[str, Any],
    *,
    fixers: list[str] | None,
    roster: list[dict] | None,
    now: float | None = None,
) -> dict[str, Any] | None:
    """The model a FOLLOW-UP REVIEW round runs on: a STRONG family only.

    The reviewer's family differs from the author's, from the fixers' and from
    every family that requested changes (it is the next, independent round).
    Only a strong family can carry a row to green, so a round that no strong
    route can review does not run: the row escalates instead of burning a
    round on a reviewer whose approve would not count.

    QUOTA-AWARE (operator 2026-10-31, live 2026-11-02): a strong route whose
    provider answered a 429 inside the memory window is skipped, and a row
    whose every strong route is walled WAITS (``waiting_for_quota``) rather
    than escalating -- the next rung answers when the window resets."""
    for route in _reviewer_candidates(row, review, fixers=fixers, roster=roster):
        if not _route_quota_walled(route, str(route.get("model_id") or ""), now=now):
            return {"model": str(route.get("model_id") or ""), "route": route}
    return None


def _reviewer_candidates(
    row: dict[str, Any],
    review: dict[str, Any],
    *,
    fixers: list[str] | None,
    roster: list[dict] | None,
) -> list[dict]:
    """Every STRONG, cross-family review route the rotation allows, walled or not."""
    # ``fixers`` holds MODEL ids, not families: resolve them, or a fixer is
    # offered its own commit to approve (which could never count).
    fixer_families = [review_queue.family_of(str(m)) for m in (fixers or []) if m]
    blocked = {f for f in [*(review.get("requested_by") or []), *(review.get("families") or []), *fixer_families] if f}
    blocked |= set(review_queue.FORBIDDEN_FAMILIES)
    author_family = _author_family(row)
    routes = list(roster if roster is not None else review_queue.load_roster())
    # Hard-lane routes first (the strongest), then any other STRONG route: a
    # reviewer only has to be strong and cross-family, not hard-lane.
    hard = _hard_lane_routes(routes)
    ordered = hard + [r for r in routes if r not in hard]
    out: list[dict] = []
    for route in ordered:
        model = str(route.get("model_id") or "")
        family = str(route.get("family") or "")
        if not family or family in blocked or family == author_family:
            continue
        if not is_strong_reviewer(model):
            continue
        out.append(route)
    return out


def _job_route(pick: dict[str, Any]) -> tuple[str, dict | None]:
    """``(model, route)`` from a pick (a bare model string is a pick too)."""
    if isinstance(pick, str):
        return pick, None
    route = pick.get("route") if isinstance(pick.get("route"), dict) else None
    return str(pick.get("model") or ""), route


def _ceil_tier(row: dict[str, Any], route: dict | None) -> str | None:
    """The row's cost ceiling, raised to the route's class when that is higher."""
    tier = str(row.get("max_cost_tier") or "").strip().upper()
    route_tier = str((route or {}).get("cost_class") or "").strip().upper()
    if route_tier in COST_CLASSES and (
        tier not in COST_CLASSES or COST_CLASSES.index(route_tier) > COST_CLASSES.index(tier)
    ):
        tier = route_tier
    return tier or None


def _confine_to_codex(spec: dict[str, Any], route: dict | None) -> dict[str, Any]:
    """A codex route's job is claimable by the local codex worker only."""
    if route and review_queue.is_codex_route(route):
        spec["eligible_kinds"] = [review_queue.CODEX_WORKER_KIND]
        spec["max_concurrency"] = 1
    return spec


def continuation_brief(row: dict[str, Any], review: dict[str, Any], round_no: int, *, base: str, head: str) -> str:
    """The continuation job's description: context, findings verbatim, the rule."""
    tip = delivered_head(row) or "(unrecorded)"
    lines = [
        f"Continuation round {int(round_no)} of {GRIND_MAX_ROUNDS} for work job {row.get('id')} "
        f"({row.get('kind') or 'work'}) in {row.get('repo') or '(see job)'}.",
        f"Start from branch {base} at commit {tip}; create the NEW branch {head} from it, commit your fixes "
        f"there and push {head}. Never push to {base}.",
        f"A cross-family review ({', '.join(review.get('reviewers') or []) or 'reviewer'}; "
        f"families {', '.join(review.get('families') or []) or 'unknown'}) requested changes on {review.get('head') or tip}"
        f"{' (a verdict-only descendant of the tip)' if review.get('basis') == 'verdict_only' else ''}. "
        "Its findings, verbatim:",
        "",
    ]
    for index, finding in enumerate(review.get("findings") or [], start=1):
        lines.append(f"{index}. [{finding['severity']}] {finding['location']} -- {finding['title']}")
        if finding.get("body"):
            lines.append(f"   {finding['body']}")
    lines += ["", f"Standing instruction: {CONTINUATION_INSTRUCTION}."]
    return "\n".join(lines)


def fix_brief(row: dict[str, Any], review: dict[str, Any], round_no: int, *, head: str) -> str:
    """The FIX job's description: the blocking findings verbatim, the mandatory rule.

    Verify before fixing is not advice here, it is the instruction: the fixer
    first reproduces each finding against source with a failing test; when it
    cannot, it adds a pinning test and a note and the finding is closed as
    disproved, and correct code is never changed to satisfy a disproved claim.
    The test-integrity guard rejects a fix that deletes or weakens a test."""
    tip = delivered_head(row) or "(unrecorded)"
    blocking = review.get("blocking") or []
    lines = [
        f"Fix round {int(round_no)} of {GRIND_MAX_ROUNDS} for work job {row.get('id')} "
        f"({row.get('kind') or 'work'}) in {row.get('repo') or '(see job)'}.",
        f"Fix IN PLACE on branch {head} at commit {tip}: commit the fix as a continuation commit on {head} "
        f"and push {head}. Do not open a new branch and never push to {row.get('base_branch') or '(the base)'}.",
        f"A cross-family review ({', '.join(review.get('reviewers') or []) or 'reviewer'}; families "
        f"{', '.join(review.get('families') or []) or 'unknown'}) found {len(blocking)} BLOCKING finding(s) "
        f"on {review.get('head') or tip}. Only these are in scope; medium and low findings are "
        "recorded for follow-up and must not be chased here:",
        "",
    ]
    for index, finding in enumerate(blocking, start=1):
        lines.append(f"{index}. [{finding['severity']}] {finding['location']} -- {finding['title']}")
        if finding.get("body"):
            lines.append(f"   {finding['body']}")
    lines += [
        "",
        f"Standing instruction: {CONTINUATION_INSTRUCTION}.",
        "Do not delete or weaken an existing assertion or test, and never add a skip or xfail: "
        f"such a commit is rejected and the round fails (diff budget +{GRIND_DIFF_BUDGET} lines).",
    ]
    return "\n".join(lines)


def review_brief(row: dict[str, Any], review: dict[str, Any], *, head: str, gate: dict[str, Any]) -> str:
    """The follow-up REVIEW job's description: the DELTA and the prior findings.

    Each round reviews the DELTA since the last reviewed head plus whether the
    prior blocking findings were resolved -- not a fresh full review."""
    prior = review.get("blocking") or []
    last = review.get("head") or delivered_head(row) or "(unrecorded)"
    lines = [
        "READ-ONLY review. Do not modify any file, branch, or commit. No commits expected.",
        f"Grind round review for work job {row.get('id')} on branch {head or '(see job)'} at HEAD {last}.",
        f"Review the DELTA since the last reviewed head {last} and whether each prior blocking finding "
        "was resolved; do not repeat a fresh full review. Return a structured verdict JSON with a "
        "'verdict' field (approve | request_changes | blocked), a 'head_sha' field with the exact reviewed "
        "commit, a 'reason' and located findings.",
        "",
        "Prior blocking findings:",
    ]
    if prior:
        for index, finding in enumerate(prior, start=1):
            lines.append(f"{index}. [{finding['severity']}] {finding['location']} -- {finding['title']}")
    else:
        lines.append("(none: this is the first round)")
    lines += [
        "",
        f"This round's objective gates: suite={gate.get('suite')}, import_preflight={gate.get('import_preflight')}.",
        f"Reviewed job id: {row.get('id')}.",
    ]
    return "\n".join(lines)


def follow_up_spec(
    row: dict[str, Any], finding: dict[str, str], review: dict[str, Any], *, state: Any = None
) -> dict[str, Any]:
    """One follow-up row for a NON-BLOCKING finding (operator 2026-11-01).

    ``parent_job_id`` is the WORK row, never a review job: the finding rides
    with the work it came from, it never re-opens the grind loop and it never
    blocks a merge. The key is per (row, finding fingerprint, reviewed head) so
    the same finding is written once."""
    if review_queue.is_review_kind(row) or str(row.get("kind") or "").startswith(("review:", "triage:")):
        raise ValueError(f"refused follow-up: {row.get('id')} is not a work row")
    jid = str(row.get("id") or "")
    # The key carries the SEVERITY, which the stall fingerprint deliberately
    # does not: a medium and a low raised at the same place are two rows to
    # write, while a re-raised finding in the stall detector is still one.
    fingerprint = f"{finding_fingerprint(finding)}|{str(finding.get('severity') or '').strip().lower()}"
    digest = hashlib.sha1(fingerprint.encode("utf-8")).hexdigest()[:12]
    base_kind = str(row.get("kind") or "work")
    base_kind = re.sub(r"^(review|triage):", "", base_kind)
    head = str(review.get("head") or delivered_head(row) or "")
    lines = [
        f"FOLLOW-UP (non-blocking) from a cross-family review of work job {jid} on {head or '(unrecorded)'}.",
        f"[{finding['severity']}] {finding['location']} -- {finding['title']}",
    ]
    if finding.get("body"):
        lines.append(finding["body"])
    lines += [
        "",
        "This finding is medium/low: it did NOT block the merge and is recorded here so it is not "
        "lost. Fix it on its own branch; do not touch the reviewed branch for it.",
    ]
    return {
        "kind": f"followup:{base_kind}",
        "description": "\n".join(lines),
        "repo": row.get("repo"),
        "project": row.get("project"),
        "base_branch": row.get("base_branch"),
        "priority": 0,
        "parent_job_id": jid,
        "idempotency_key": (
            f"{FOLLOW_UP_KEY_PREFIX}:{jid}:{digest}:{head[:12] or 'nohead'}"
            f":{str(review.get('review_job_id') or '')[:12]}"
        ),
    }


def grind_spec(
    row: dict[str, Any],
    review: dict[str, Any],
    round_no: int,
    pick: dict[str, Any] | str,
    *,
    state: Any = None,
    kind: str = FIX,
    gate: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """The fix (in place) or follow-up-review job for ``row``'s next round.

    A FIX job commits on the row's OWN branch (``head_branch``): the fix is a
    continuation commit on the branch under review, never a new branch, so the
    next round sees the delta. A follow-up REVIEW job is read-only on that
    branch. Raises ValueError for a review row: the parent is always the WORK
    row, never a review job."""
    if review_queue.is_review_kind(row) or str(row.get("kind") or "").startswith(("review:", "triage:")):
        raise ValueError(f"refused continuation: {row.get('id')} is not a work row")
    model, route = _job_route(pick)
    head = str(row.get("head_branch") or "").strip()
    if not head:
        raise ValueError(f"refused continuation: {row.get('id')} has no head_branch")
    root, _own = continuation_lineage(row, state)
    tip = delivered_head(row)
    is_fix = kind == FIX
    if is_fix:
        description = fix_brief(row, review, round_no, head=head)
    else:
        description = review_brief(row, review, head=head, gate=gate or {})
    spec: dict[str, Any] = {
        "kind": row.get("kind"),
        "description": description,
        "repo": row.get("repo"),
        "project": row.get("project"),
        "head_branch": head,
        # In place: the job checks the row's OWN branch out and commits onto
        # it, so the base of that work is the same branch (the worker only
        # consults base_branch when head_branch is absent upstream).
        "base_branch": head if is_fix else str(row.get("base_branch") or head),
        "eligible_kinds": list(row.get("eligible_kinds") or []),
        # the launch name the worker zoder config serves (2026-11-09 06:20Z)
        "preferred_models": [review_queue.launch_name(route) or model],
        "max_cost_tier": _ceil_tier(row, route),
        "priority": row.get("priority") or 0,
        "parent_job_id": str(row.get("id") or ""),
        "idempotency_key": f"{GRIND_KEY_PREFIX}:{root}:{kind}:r{int(round_no)}:{(tip or 'nohead')[:12]}",
    }
    if not is_fix:
        spec["review_head_sha"] = tip
        spec["kind"] = f"review:{re.sub(r'^(review|triage):', '', str(row.get('kind') or 'work'))}"
        # a review round is queued ahead of verifications and new work (operator 2026-11-07)
        spec["priority"] = job_priority.review_priority(row.get("priority"))
    return _confine_to_codex(spec, route)


def continuation_spec(
    row: dict[str, Any], review: dict[str, Any], round_no: int, pick: dict[str, Any] | str, *, state: Any = None
) -> dict[str, Any]:
    """The continuation job for ``row`` (a NEW ``-rN`` branch cut from its head).

    Kept for the ``missing_branch``/``stranded_wip`` style repair path; the
    grind loop fixes IN PLACE and uses :func:`grind_spec`."""
    if review_queue.is_review_kind(row) or str(row.get("kind") or "").startswith(("review:", "triage:")):
        raise ValueError(f"refused continuation: {row.get('id')} is not a work row")
    model, route = _job_route(pick)
    base = str(row.get("head_branch") or "").strip()
    if not base:
        raise ValueError(f"refused continuation: {row.get('id')} has no head_branch")
    head = continuation_branch(row, round_no, state)
    root, _own = continuation_lineage(row, state)
    tip = delivered_head(row)
    spec: dict[str, Any] = {
        "kind": row.get("kind"),
        "description": continuation_brief(row, review, round_no, base=base, head=head),
        "repo": row.get("repo"),
        "project": row.get("project"),
        "head_branch": head,
        "base_branch": base,
        "eligible_kinds": list(row.get("eligible_kinds") or []),
        # the launch name the worker zoder config serves (2026-11-09 06:20Z)
        "preferred_models": [review_queue.launch_name(route) or model],
        "max_cost_tier": _ceil_tier(row, route),
        "priority": row.get("priority") or 0,
        "parent_job_id": str(row.get("id") or ""),
        "idempotency_key": f"{CONTINUATION_KEY_PREFIX}:{root}:r{int(round_no)}:{(tip or 'nohead')[:12]}",
    }
    return _confine_to_codex(spec, route)


def _continuation_candidate(row: dict[str, Any]) -> bool:
    """Cheap, side-effect free: a needs-review WORK row the doctor may continue."""
    if not isinstance(row, dict) or str(row.get("status") or "") != "needs-review":
        return False
    if is_lane_b_owned(row) or review_queue.is_review_kind(row):
        return False
    kind = str(row.get("kind") or "")
    return not kind.startswith(("review:", "triage:", "verify:")) and bool(str(row.get("head_branch") or "").strip())


def _reading_at(reading: dict[str, Any]) -> float:
    try:
        return float(reading.get("ended_at") or 0)
    except (TypeError, ValueError):
        return 0.0


def newest_strong_objection(readings: list[dict[str, Any]]) -> float | None:
    """When the newest STRONG request for changes with a blocking finding ended (None when none)."""
    times = [
        _reading_at(r)
        for r in readings
        if r.get("verdict") == "request_changes"
        and r.get("blocking")
        and any(is_strong_reviewer(m) for m in r.get("reviewers") or [])
    ]
    return max(times) if times else None


def continue_one(
    row: dict[str, Any],
    *,
    state: Any,
    children: Callable[[dict], list[dict]],
    submit: Callable[[dict], tuple[int, Any]],
    escalate: Callable[[dict, str], None],
    roster: list[dict] | None = None,
    now: float | None = None,
    dry_run: bool = False,
    allow_submit: bool = True,
    head_is_verdict_only: Callable[[dict, dict, str, str], bool] | None = None,
    job_lookup: Callable[[str], dict | None] | None = None,
    gates: Callable[[str], dict[str, Any] | None] | None = None,
    integrity: Callable[..., dict[str, Any]] | None = None,
    add_followup: Callable[[dict], tuple[int, Any]] | None = None,
    request_verify: Callable[[dict], tuple[int, Any]] | None = None,
    mark_mergeable: Callable[[dict, dict], bool] | None = None,
    allow_verify: bool = True,
    head_probe: Callable[[str, str], str | None] | None = None,
    note_quota: Callable[[dict, dict], None] | None = None,
) -> tuple[Outcome, dict | None]:
    """Continue ONE row, or say why not. Returns ``(outcome, spec or None)``.

    Operator 2026-11-01: doctor reviews GRIND UNTIL GREEN with ALTERNATING
    FIX-IN-PLACE reviewers, under hard limits. This is the bounded loop that
    replaces "two automatic rounds then escalate":

    1. GREEN first: a STRONG-family structured APPROVE on the exact head, with
       the merged-tree suite and import preflight clean, ends the row and is
       recorded durably (``green_marker``).
    2. Non-blocking findings (medium/low) are recorded as follow-up rows
       (``parent_job_id`` = this work row) and never re-open the loop.
    3. A blocking finding (high/critical) gets a FIX job IN PLACE: a
       continuation commit on the row's own branch, from a family that is
       neither the author's nor a requesting reviewer's.
    4. A fix commit that fails the test-integrity guard fails the round and
       escalates once -- it is never merged.
    5. The same finding fingerprint surviving a fix is a stall: escalate once.
    6. ``GRIND_MAX_ROUNDS`` and the per-row spend cap escalate ONCE and stop.
    """
    now = time.time() if now is None else float(now)
    jid = str(row.get("id") or "")
    if not _continuation_candidate(row):
        return Outcome(jid, SKIPPED, "continuation", "not a needs-review work row"), None
    tip = delivered_head(row)
    gs = grind_state(row, state)
    # A row that already IS round N of a grind seeds its round count from its
    # lineage: the cap must hold for a row whose grind state was never written
    # (a restarted doctor, a dropped record), not just for one it watched.
    # ``rounds`` counts grind rounds already ATTEMPTED for this row. A row that
    # IS continuation round N was produced by the escalation round that
    # preceded it, so N-1 grind rounds have run: the next one is round N.
    # The root itself (round 0) starts at zero.
    _root, lineage_round = continuation_lineage(row, state)
    lineage_spent = max(int(lineage_round or 0) - 1, 0)
    if lineage_spent > int(gs.get("rounds") or 0):
        gs["rounds"] = lineage_spent
    # The row's own lineage round is what the CAP counts: continuation round N
    # is the Nth round of this grind, whether or not its grind state survived.
    gs["lineage_round"] = max(int(lineage_round or 0), int(gs.get("lineage_round") or 0))
    # ── 1. GREEN is objective: gates clean AND a strong approve on the head ──
    marker = green_marker(state, jid)
    if marker is not None and str(marker.get("head") or "") == tip:
        return Outcome(jid, NO_CHANGE, "continuation", f"green already recorded on {tip[:12]}"), None
    from hive.workers import doctor_author_gap

    if doctor_author_gap.author_gap_open(state, row):
        # The doctor's own author-gap fix is working on this head (2026-11-02):
        # one fixer per branch at a time, never a second job racing it.
        return Outcome(jid, NO_CHANGE, "continuation", f"doctor author-gap fix in flight on {tip[:12]}"), None
    reviews = children(row)
    readings = [
        r
        for r in (read_review(row, review, tip=tip, head_is_verdict_only=head_is_verdict_only) for review in reviews)
        if r is not None
    ]
    objection_at = newest_strong_objection(readings)
    if objection_at is not None:
        # A STRONG request for changes NEWER than an approve on the same head
        # revokes that approve (round-12 review): the older approve neither
        # turns the row green nor outranks the objection in ``best_review``.
        # An approve that came AFTER the request still counts (the
        # alternating-reviewer rule).
        stale = {
            r.get("review_job_id") for r in readings if r.get("verdict") == "approve" and _reading_at(r) < objection_at
        }
        readings = [r for r in readings if r.get("review_job_id") not in stale]
        reviews = [rv for rv in reviews if str(rv.get("id") or "") not in stale]
    #: A strong, non-fixer approve whose gates are unknown (-> verify) or dirty (-> fix).
    unverified: dict[str, Any] | None = None
    dirty: dict[str, Any] | None = None
    if gates is not None:
        # A FIXER never approves its own commit: an approve from a family that
        # fixed this row is not green, however clean the gates are.
        fixer_families_now = {review_queue.family_of(str(m)) for m in (gs.get("fixers") or []) if m}
        tip_gates: Any = None
        asked = False
        for reading in readings:
            if reading.get("verdict") != "approve":
                continue
            if fixer_families_now & set(reading.get("families") or []):
                continue
            if not asked:
                tip_gates, asked = _gates_for(gates, row, tip), True
            candidate = {**reading, "gates": tip_gates}
            why = green_blocker(candidate)
            if why == GATES_UNKNOWN:
                unverified = unverified or reading
            elif why in (SUITE_NOT_CLEAN, PREFLIGHT_NOT_CLEAN):
                dirty = dirty or gate_review(reading, tip_gates)
            if why:
                continue
            if dry_run:
                return Outcome(jid, DRY_WOULD_APPLY, "continuation", f"would be green on {tip[:12]}"), None
            if mark_mergeable is not None:
                green = {
                    "head": tip,
                    "reviewers": list(reading.get("reviewers") or []),
                    "families": list(reading.get("families") or []),
                    "review_job_id": reading.get("review_job_id") or "",
                    "basis": reading.get("basis") or "",
                    "gates": tip_gates,
                }
                # Only the merge pass merges: the doctor RECORDS the row as
                # approved_mergeable. A failed record is retried next sweep
                # (no GREEN marker yet), never assumed.
                if not mark_mergeable(row, green):
                    return Outcome(jid, FAILED, "continuation", f"green on {tip[:12]}", error="mergeable record"), None
            state.set_value(
                green_marker_key(jid, tip),
                {"head": tip, "round": int(gs.get("rounds") or 0), "at": now},
                ttl=MARK_TTL_SEC,
            )
            return Outcome(jid, GREEN, "continuation", f"green on {tip[:12]}"), None
    if unverified is not None and dirty is None and request_verify is not None:
        return _request_verify(
            row,
            tip,
            state=state,
            request_verify=request_verify,
            now=now,
            dry_run=dry_run,
            allow=allow_verify,
            escalate=escalate,
            head_probe=head_probe,
            head_is_verdict_only=head_is_verdict_only,
        )
    if gates is not None and _tip_is_stale(state, row, tip):
        # The branch moved past this tip and the row was already re-pointed (or
        # must be re-reviewed): the approve and any gates on THIS tip are about a
        # commit the branch no longer has. Never GREEN on it.
        return Outcome(
            jid, VERIFY_STALE, "verify", f"stale tip {tip[:12]}: not green", reason=VERIFY_STALE_REASON
        ), None
    # ── 2. Only a BLOCKING finding continues the loop ─────────────────────────
    # A FIXER never reviews its own commit: drop any review whose families
    # include a family that fixed this row (operator 2026-11-01).
    fixer_families = {review_queue.family_of(str(m)) for m in (gs.get("fixers") or []) if m}
    if fixer_families:
        readings = [r for r in readings if not (set(r.get("families") or []) & fixer_families)]
    # ``best_review`` re-reads what it is given, so it must see ONLY the
    # surviving reviews: passing the raw ``reviews`` would put a fixer's back.
    # Review job ids are not unique in a live bus replay, so the pairing is
    # by family rather than by id.
    pool = reviews
    if fixer_families:
        pool = [
            review
            for review in reviews
            if not (
                set(
                    review_queue.family_of(m)
                    for m in _review_models(review, result_dict(review))
                    if review_queue.family_of(m)
                )
                & fixer_families
            )
        ]
    review = best_review(row, pool, head_is_verdict_only=head_is_verdict_only)
    # Findings come from EVERY review on the tip, not just the best one: a
    # medium from one reviewer and a low from another are two follow-up rows
    # (operator 2026-11-01), and a blocking finding anywhere still blocks.
    findings = [f for r in readings for f in (r.get("findings") or [])]
    blocking = blocking_findings(findings)
    if dirty is not None and dirty["blocking"] and (review is None or not blocking):
        # A strong approve on a tip whose suite/preflight is NOT clean: the
        # gates are the blocking finding and the row takes the fix path.
        review, blocking = dirty, list(dirty["blocking"])
    soft = [f for f in findings if f not in blocking]
    recorded = 0
    if soft and add_followup is not None:
        # One follow-up row per (review, finding): two reviewers raising the
        # same soft finding are two rows, and a finding is written once.
        for reading in readings:
            for finding in reading.get("findings") or []:
                if finding in blocking:
                    continue
                spec = follow_up_spec(row, finding, reading, state=state)
                if dry_run or already_fixed(state, spec["idempotency_key"], now=now):
                    continue
                code, _resp = add_followup(spec)
                if code in (200, 201):
                    mark_fixed(state, spec["idempotency_key"], at=now)
                    recorded += 1
    if review is None or not blocking:
        if recorded:
            return (
                Outcome(
                    jid, FOLLOW_UP, "continuation", f"{recorded} non-blocking finding(s) recorded", attempts=recorded
                ),
                None,
            )
        return Outcome(jid, NO_CHANGE, "continuation", "no blocking finding on the tip"), None
    if not dry_run and recorded:
        log.info("continuation: job=%s recorded %d non-blocking finding(s)", jid[:12], recorded)
    if not _lineage_recorded(row, state):
        # Guard 1 (DeepSeek HIGH 2026-11-01): with the lineage record AND the
        # key both gone the fallback reads round 0, and a row that already IS a
        # continuation would start a fresh round-1 chain on every loss. A row
        # that shows any continuation marker is refused instead.
        refused = _refuse_unknown_lineage(row, state, escalate, now=now, dry_run=dry_run, job_lookup=job_lookup)
        if refused is not None:
            return refused, None
    # Idempotency is per (row, tip, ROUND): a second sweep on the same tip is
    # the same round and creates nothing, while the round after a fix (a NEW
    # tip) is a different round and must run.
    next_round = int(gs.get("rounds") or 0) + 1
    # A round that died on a quota wall RAN NOTHING: it does not advance the
    # cap, so the retry is the SAME round on the next rung, not the following
    # one (operator 2026-10-31 / live 2026-11-02: rows burned their cap on
    # rounds the provider never started).
    walled_spent = _walled_rounds(gs)
    if not walled_spent and _last_round_died_on_a_wall(reviews, gs):
        # A wall recorded only on the round's own result still frees its number.
        walled_spent = 1
    if walled_spent:
        next_round = max(1, next_round - walled_spent)
    if already_fixed(state, continuation_key(jid, tip, next_round), now=now):
        return Outcome(jid, NO_CHANGE, "continuation", "already continued on this tip"), None
    # ── 3. A fix already committed on this head must pass test integrity ──────
    pending = gs.get("fix_pending")
    pending_head = str((pending or {}).get("head") or "") if isinstance(pending, dict) else ""
    if pending_head and integrity is not None:
        base_head = pending_head if pending_head != tip else str((pending or {}).get("base") or pending_head)
        check = integrity(str(row.get("repo") or ""), base=base_head, head=tip)
        if not (isinstance(check, dict) and check.get("ok")):
            why = (
                f"continuation: test_integrity -- the fix on {tip[:12]} changed tests it must not "
                f"({(check or {}).get('why') or 'unreadable'}); the round failed and is not merged"
            )
            key = continuation_escalation_key(jid)
            if dry_run or _marked_within(state, key, ESCALATE_TTL_SEC, now):
                return Outcome(jid, REJECTED, "continuation", "test_integrity", reason=why), None
            escalate(row, why)
            state.set_value(key, {"at": now}, ttl=MARK_TTL_SEC)
            return Outcome(jid, REJECTED, "continuation", "test_integrity", reason=why), None
    # ── 3b. Learn the walls this row's own rounds already reported ────────────
    # A round that died ``provider_rate_limited`` (or left a provider_cooldown
    # marker) is the fleet's most recent evidence that a provider is walled;
    # without recording it here the pick below re-selects the walled rung and
    # the row escalates "no cross-family fixer" on a wall it cannot beat. This
    # reads result records already in hand -- no network call per pick.
    if not dry_run:
        learn_quota_marks([row, *(reviews or [])], now=now)
    # ── 4. Stall: the same fingerprint survived a fix ─────────────────────────
    prints = finding_fingerprints(blocking)
    prior = [str(p) for p in (gs.get("fingerprints") or [])]
    # A row blocked by a DEAD round taught us nothing: no round ran, so it is
    # NOT a stall. The next rung retries instead of escalating on a finding
    # that never got a fix. The proof is the round's OWN result (a
    # ``provider_rate_limited`` failure or a ``provider_cooldown`` marker), not
    # a guess from the pick -- live 2026-11-02, the fix round died on MiniMax
    # before it could change a line and six rows escalated as "the same
    # fingerprint survived the fix".
    dead_round = _last_round_died_on_a_wall(reviews, gs)
    walled_last = dead_round and set(prints) <= set(prior)
    # The queue is the alternate protocol: a round still waiting for a worker
    # has not failed, so the row is not stalled and nothing new is submitted --
    # the queued round IS that round.
    if not dry_run and _last_round_awaits_a_worker(reviews, gs):
        return Outcome(jid, NO_CHANGE, "continuation", "queued: the round has not been claimed yet"), None
    # A stall is only a stall when a NEXT round could run. Every rung walled
    # means nobody could have fixed it: the row waits (step 6 records the one
    # ``waiting_for_quota`` note) instead of escalating on a wall it cannot beat.
    all_walled = _every_rung_walled(row, review, gs, round_no=int(gs.get("rounds") or 0) + 1, roster=roster, now=now)
    if prints and set(prints) <= set(prior) and not walled_last and not all_walled:
        why = (
            f"continuation: stall -- the same finding fingerprint survived the fix on {tip[:12]} "
            f"(round {int(gs.get('rounds') or 0)}): {', '.join(sorted(set(prints))[:3])}"
        )
        key = continuation_escalation_key(jid)
        if dry_run or _marked_within(state, key, ESCALATE_TTL_SEC, now):
            return Outcome(jid, STALLED, "continuation", "stall", reason=why), None
        escalate(row, why)
        state.set_value(key, {"at": now}, ttl=MARK_TTL_SEC)
        return Outcome(jid, STALLED, "continuation", "stall", reason=why), None
    # ── 5. Hard limits: rounds, then spend -- escalate ONCE and stop ──────────
    spent = int(gs.get("rounds") or 0)
    # QUOTA WALLS do not consume the round cap: a round nobody ran is not a
    # round spent (live 2026-11-02: fix rounds died provider_rate_limited and
    # the rows burned their cap without a single fix attempt).
    capped = spent - _walled_rounds(gs)
    limit = _grind_limit_reason(jid, state, max(capped, int(gs.get("lineage_round") or 0)), now)
    if limit is not None:
        why = limit
        key = continuation_escalation_key(jid)
        if dry_run or _marked_within(state, key, ESCALATE_TTL_SEC, now):
            return Outcome(jid, ESCALATED, "continuation", "limit reached", reason=why), None
        escalate(row, why)
        state.set_value(key, {"at": now}, ttl=MARK_TTL_SEC)
        return Outcome(jid, ESCALATED, "continuation", "limit reached", reason=why), None
    # ── 6. The next round: a fixer, or the review of that fix ─────────────────
    fixers = [str(f) for f in (gs.get("fixers") or [])]
    # Retry the round the walled attempt never ran (see ``next_round``): a wall
    # spends no round, so the retry carries the SAME number on the next rung.
    round_no = spent + 1
    if walled_spent:
        round_no = max(1, round_no - walled_spent)
    if not pending_head:
        pick = fixer_pick(row, review, fixers=fixers, round_no=round_no, roster=roster, now=now)
        kind, missing = FIX, "no cross-family fixer"
    else:
        pick = _reviewer_pick(row, review, fixers=fixers, roster=roster, now=now)
        kind, missing = REVIEW, "no strong reviewer family outside the fixer's"
    if pick is None:
        # Every rung the rotation allows answered a quota wall recently: the
        # row WAITS for the window to reset. It does not escalate, it learns no
        # fingerprint, and it consumes no round -- the next sweep retries.
        walled = _quota_walled_candidates(
            row, review, fixers=fixers, round_no=round_no, roster=roster, kind=kind, now=now
        )
        if walled is not None:
            note = _waiting_for_quota_note(row, review, walled, kind=kind, round_no=round_no, now=now)
            why = f"continuation: waiting_for_quota -- {note} (round {round_no} on {tip[:12]})"
            if dry_run:
                return Outcome(jid, DRY_WOULD_APPLY, "continuation", note, reason=why), None
            # ONE note per WAIT: the previous wait's note still stands while its
            # wall is live (same providers, same reset), so a sweep that repeats
            # the same wait says nothing new. A NEW wall (or the reset passing)
            # is a new wait and gets its own note.
            previous = gs.get("walled_round") if isinstance(gs.get("walled_round"), dict) else None
            reset_at = _earliest_quota_reset(walled)
            same_wait = (
                isinstance(previous, dict)
                and previous.get("providers") == note
                and (reset_at is None or float(previous.get("reset_at") or 0) > now)
            )
            gs["walled_round"] = {
                "at": now,
                "round": round_no,
                "kind": kind,
                "providers": note,
                "reset_at": reset_at,
            }
            gs["walled_rounds"] = _walled_rounds(gs) + 1
            save_grind_state(jid, state, gs, now=now)
            if note_quota is not None and not same_wait:
                note_quota(row, {"reason": QUOTA_WAIT, "note": note, "reset_at": reset_at})
            return Outcome(jid, QUOTA_WAIT, "continuation", note, reason=why), None
        why = f"continuation: {missing} for round {round_no} on {tip[:12]}"
        key = continuation_escalation_key(jid)
        if dry_run or _marked_within(state, key, ESCALATE_TTL_SEC, now):
            return Outcome(jid, SKIPPED, "continuation", "escalated already", reason=why), None
        escalate(row, why)
        state.set_value(key, {"at": now}, ttl=MARK_TTL_SEC)
        return Outcome(jid, ESCALATED, "continuation", missing, reason=why), None
    if not allow_submit:
        return Outcome(jid, "deferred", "continuation", f"per-sweep cap ({CONTINUATION_MAX_PER_SWEEP})"), None
    # Guard 2: the global hourly brake, independent of every per-row record.
    if continuations_last_hour(state, now) >= CONTINUE_MAX_PER_HOUR:
        return Outcome(jid, THROTTLED, "continuation", f"hourly brake ({CONTINUE_MAX_PER_HOUR} per hour)"), None
    spec = grind_spec(row, review, round_no, pick, state=state, kind=kind)
    spec.update(_confine_to_codex(spec, _job_route(pick)[1]))
    model = _job_route(pick)[0]
    detail = f"round {round_no} {kind} on {model}: {spec['head_branch']}"
    if dry_run:
        return Outcome(jid, DRY_WOULD_APPLY, "continuation", detail), spec
    # Guard 3: nothing is created unless the store is durable, before AND after
    # the brake's own write -- a counter that did not persist is no brake.
    if not state_durable(state):
        return Outcome(jid, REFUSED, "continuation", DURABLE_STATE_UNAVAILABLE), None
    _reserve_hourly(state, now)
    if not state_durable(state):
        return Outcome(jid, REFUSED, "continuation", DURABLE_STATE_UNAVAILABLE), None
    code, resp = submit(spec)
    new_id = resp.get("id") if isinstance(resp, dict) else None
    if code not in (200, 201) or not new_id:
        return Outcome(jid, FAILED, "continuation", detail, error=f"submit http={code}"), spec
    mark_fixed(state, continuation_key(jid, tip, round_no), at=now)
    state.set_value(_lineage_key(str(new_id)), {"root": _grind_root(row, state), "round": round_no}, ttl=MARK_TTL_SEC)
    # Rounds ATTEMPTED. The round just submitted is round ``round_no``; the
    # next sweep asks for ``round_no + 1``.
    gs["rounds"] = round_no
    gs["walled_round"] = None
    # ``rounds`` is rounds ATTEMPTED; the next sweep asks for ``rounds + 1``.
    gs["fingerprints"] = sorted(set(prints) | set(prior))
    if kind == FIX:
        gs["fix_pending"] = {"head": tip, "round": round_no}
        gs["fixers"] = sorted({*fixers, model})
    else:
        gs["reviewed"] = sorted({*[str(h) for h in (gs.get("reviewed") or [])], tip})
        gs["fix_pending"] = None
    save_grind_state(jid, state, gs, now=now)
    return Outcome(jid, APPLIED, "continuation", f"{detail} (job {str(new_id)[:12]})", attempts=round_no), spec


def _grind_root(row: dict[str, Any], state: Any) -> str:
    """The root work row of ``row`` (itself when it is not a continuation)."""
    return continuation_lineage(row, state)[0]


def _grind_limit_reason(job_id: str, state: Any, spent: int, now: float) -> str | None:
    """Why the row's grind must stop and escalate, or None while it may run."""
    if spent >= GRIND_MAX_ROUNDS:
        return (
            f"continuation: grind cap -- {spent} round(s) spent (max {GRIND_MAX_ROUNDS}, "
            f"HIVE_DOCTOR_GRIND_MAX_ROUNDS); escalation with the evidence"
        )
    used = grind_spend(state, job_id)
    if used >= GRIND_MAX_SPEND_USD:
        return f"continuation: spend cap -- ${used:.2f} spent (max ${GRIND_MAX_SPEND_USD:.2f}); escalation"
    return None


def _refuse_unknown_lineage(
    row: dict[str, Any],
    state: Any,
    escalate: Callable[[dict, str], None],
    *,
    now: float,
    dry_run: bool,
    job_lookup: Callable[[str], dict | None] | None,
) -> Outcome | None:
    """The refusal for a continuation whose lineage is lost, or None for a root.

    Escalated (and logged) once per ``ESCALATE_TTL_SEC``; an unreadable parent
    chain creates nothing and escalates nothing (the next sweep reads again)."""
    jid = str(row.get("id") or "")
    try:
        evidence = continuation_evidence(row, state, job_lookup=job_lookup)
    except LineageLookupError as exc:
        return Outcome(jid, REFUSED, "continuation", "lineage_lookup_failed", error=str(exc))
    if not evidence:
        return None
    why = (
        f"continuation: {LINEAGE_UNKNOWN} -- {jid[:12]} is a continuation ({evidence}) but neither its "
        "lineage record nor its idempotency key survives; refusing to start a new round-1 chain"
    )
    key = lineage_unknown_key(jid)
    if dry_run or _marked_within(state, key, ESCALATE_TTL_SEC, now):
        return Outcome(jid, REFUSED, "continuation", LINEAGE_UNKNOWN, reason=why)
    escalate(row, why)
    state.set_value(key, {"at": now}, ttl=MARK_TTL_SEC)
    log.warning(why)
    return Outcome(jid, REFUSED, "continuation", LINEAGE_UNKNOWN, reason=why)


def continuation_sweep(
    rows: list[dict[str, Any]],
    *,
    state: Any,
    children: Callable[[dict], list[dict]],
    submit: Callable[[dict], tuple[int, Any]],
    escalate: Callable[[dict, str], None],
    roster: list[dict] | None = None,
    now: float | None = None,
    dry_run: bool | None = None,
    enabled: bool | None = None,
    max_per_sweep: int | None = None,
    head_is_verdict_only: Callable[[dict, dict, str, str], bool] | None = None,
    job_lookup: Callable[[str], dict | None] | None = None,
    gates: Callable[[str], dict[str, Any] | None] | None = None,
    integrity: Callable[..., dict[str, Any]] | None = None,
    add_followup: Callable[[dict], tuple[int, Any]] | None = None,
    request_verify: Callable[[dict], tuple[int, Any]] | None = None,
    mark_mergeable: Callable[[dict, dict], bool] | None = None,
    head_probe: Callable[[str, str], str | None] | None = None,
    head_probe_for_row: Callable[[dict], Callable[[str, str], str | None] | None] | None = None,
    note_quota: Callable[[dict, dict], None] | None = None,
    skip: Any = None,
    skip_extra: Callable[[dict], str] | None = None,
) -> dict[str, Any]:
    """One pass of the continuation loop over ``rows`` (oldest first, capped).

    ``skip``/``skip_extra``: see :func:`sweep`. The doctor passes the row's
    review children as the external revision: a new verdict re-evaluates it.

    ``HIVE_DOCTOR_REMEDIATE=0`` (``enabled``) stops it before any read; a dry
    run submits, marks and escalates nothing and lists what it would submit.
    A store that is not durable (``loaded_ok``/``persist_ok``) refuses the pass
    before any read, dry run or not. One bad row never stops the pass.

    ``request_verify`` submits a ``verify:build:zeroclaw`` job for a strong
    approve whose gates are unknown (at most ``VERIFY_MAX_PER_SWEEP`` per pass
    and ``VERIFY_MAX_PER_HOUR`` per hour); ``mark_mergeable`` records a GREEN
    row ``approved_mergeable`` on the bus (the merge pass merges, never the
    doctor). ``head_probe`` is where a STALE verify tip's descent is proven (see
    :func:`_retarget_target`); absent, a stale tip is re-reviewed, never
    re-pointed on a guess -- UNLESS ``head_probe_for_row(row)`` answers for the
    row being continued, which is what the doctor wires: the descent is proven
    in the row's own repo, not in a global cache. A row whose probe cannot be
    resolved falls back to ``head_probe``.

    ``note_quota`` records the ONE ``waiting_for_quota`` note a row gets while
    every rung it could run on is quota-walled (operator 2026-10-31; live
    2026-11-02). A wall is not a stall: the row waits and is retried, so the
    note is written once per wait, not once per sweep, and nothing escalates."""
    enabled = REMEDIATE_ENABLED if enabled is None else bool(enabled)
    dry_run = DRY_RUN if dry_run is None else bool(dry_run)
    cap = CONTINUATION_MAX_PER_SWEEP if max_per_sweep is None else int(max_per_sweep)
    summary: dict[str, Any] = {"enabled": enabled, "dry_run": dry_run, "capped": cap, APPLIED: 0, "scanned": 0}
    if not enabled:
        return summary
    if not state_durable(state):
        # Every guard on this path is a durable record; without the store the
        # doctor would re-create the same continuations on every sweep.
        summary["refused"] = DURABLE_STATE_UNAVAILABLE
        log.error(
            "continuation refused: durable state unavailable (%s)",
            getattr(state, "unavailable_reason", None) or "loaded_ok/persist_ok false",
        )
        return summary
    now = time.time() if now is None else float(now)
    ordered = sorted(
        [r for r in rows or [] if _continuation_candidate(r)],
        key=lambda r: (r.get("ended_at") or r.get("last_update_at") or r.get("started_at") or 0, str(r.get("id"))),
    )
    summary["scanned"] = len(ordered)
    used = 0
    verify_used = 0
    handled: set[str] = set()
    noted_quota: dict[str, dict] = {}

    def _note_quota_once(job: dict, payload: dict) -> None:
        """One note per row per WAIT: a repeated sweep is the same wait.

        A resolved wall (the recorded reset has passed, or the reset is unknown
        and the rungs answer again) starts a new wait and gets a new note."""
        jid = str(job.get("id") or "")
        if not jid:
            return
        seen = noted_quota.get(jid)
        reset = payload.get("reset_at")
        if seen is not None and (reset is None or (seen.get("reset_at") or 0) > now):
            return
        noted_quota[jid] = dict(payload)
        if note_quota is not None:
            note_quota(job, dict(payload))

    for row in ordered:
        jid = str(row.get("id") or "")
        if jid in handled:
            continue
        handled.add(jid)
        probe = head_probe
        if head_probe_for_row is not None:
            try:
                probe = head_probe_for_row(row) or head_probe
            except Exception as exc:  # noqa: BLE001 -- an unreadable probe is "not proven"
                log.warning("continuation: no head probe for %s: %s", jid[:12], exc)
        extra = _skip_extra(skip_extra, row) if skip is not None else ""
        cached = skip.lookup("continuation", row, extra=extra, now=now) if skip is not None else None
        try:
            outcome, spec = (
                (cached, None)
                if cached is not None
                else continue_one(
                    row,
                    state=state,
                    children=children,
                    submit=submit,
                    escalate=escalate,
                    roster=roster,
                    now=now,
                    dry_run=dry_run,
                    allow_submit=used < cap,
                    head_is_verdict_only=head_is_verdict_only,
                    job_lookup=job_lookup,
                    gates=gates,
                    integrity=integrity,
                    add_followup=add_followup,
                    request_verify=request_verify,
                    mark_mergeable=mark_mergeable,
                    allow_verify=verify_used < VERIFY_MAX_PER_SWEEP,
                    head_probe=probe,
                    note_quota=_note_quota_once,
                )
            )
        except Exception as exc:  # noqa: BLE001 -- one row must not stop the sweep
            summary["errors"] = summary.get("errors", 0) + 1
            log.error("continuation failed job=%s: %s", jid[:12], exc)
            continue
        if cached is not None:
            summary["skipped_unchanged"] = summary.get("skipped_unchanged", 0) + 1
        elif skip is not None and spec is None and not dry_run:
            skip.remember("continuation", row, outcome, extra=extra, now=now)
        if spec is not None and outcome.cause == "verify":
            if outcome.status in (VERIFY_REQUESTED, DRY_WOULD_APPLY, FAILED):
                verify_used += 1
        elif spec is not None and outcome.status in (APPLIED, DRY_WOULD_APPLY, FAILED):
            used += 1
        if outcome.status == DRY_WOULD_APPLY and spec is not None:
            summary.setdefault("would_submit", []).append(
                {k: spec.get(k) for k in ("parent_job_id", "head_branch", "base_branch", "preferred_models")}
            )
        if outcome.status == FOLLOW_UP and outcome.attempts:
            # One row can record SEVERAL non-blocking findings: the count is
            # the findings written, not the rows that wrote them.
            summary[FOLLOW_UP] = summary.get(FOLLOW_UP, 0) + int(outcome.attempts)
        else:
            summary[outcome.status] = summary.get(outcome.status, 0) + 1
        if outcome.status == REFUSED and outcome.detail == LINEAGE_UNKNOWN:
            # Logged once, with its escalation (``_refuse_unknown_lineage``);
            # a refusal repeated every sweep is not news.
            log.debug(outcome.as_log())
        elif cached is None:
            log.info(outcome.as_log())
    if summary.get(THROTTLED):
        log.warning(
            "continuation: hourly brake reached (%d per hour, HIVE_DOCTOR_CONTINUE_MAX_PER_HOUR); %d row(s) skipped",
            CONTINUE_MAX_PER_HOUR,
            summary[THROTTLED],
        )
    return summary


# ── Obsolete delivery (operator 2026-11-02: keep the triage queue empty) ────
# Production 2026-11-02, 13 approved_mergeable rows inspected on ARGONAS: rows
# sat in needs-review forever because the work they carry is already in the
# repo's REAL target (the row's base_branch is an intermediate branch, or the
# feature branch was deleted after the merge), because the only commit
# delivered is a "WIP: preserve uncommitted work" commit (nothing delivered),
# or because a REBASE of the same work was merged (patch-id equivalence). An
# orchestrator cancelled each one by hand. ``settle_obsolete_delivery`` does it
# itself, fail closed: a cancel needs git to prove the target already holds
# every byte the row would bring (the merge of the head into the target is the
# target's own tree), and anything unreadable or ambiguous changes nothing.

OBSOLETE_DELIVERY = "obsolete_delivery"
OBSOLETE_MERGED = "merged"
OBSOLETE_EMPTY = "empty"
OBSOLETE_SUPERSEDED = "superseded"
OBSOLETE_STAYS = "stays"
OBSOLETE_EVIDENCE_KEY = "obsolete_evidence"
OBSOLETE_MAX_PER_SWEEP = _env_count("HIVE_DOCTOR_OBSOLETE_MAX_PER_SWEEP", 10)
#: Requeues of a WIP-only row (nothing delivered) before it waits for its owner.
OBSOLETE_EMPTY_MAX_REQUEUES = _env_count("HIVE_DOCTOR_OBSOLETE_EMPTY_MAX_REQUEUES", 2)
WIP_PRESERVE_PREFIX = "WIP: preserve uncommitted work"

#: The branch work in each repo is finally merged INTO (operator 2026-11-02).
#: ``HIVE_DOCTOR_INTEGRATION_TARGETS`` (a JSON object ``{repo: branch}``)
#: overrides or extends it; ``HIVE_DOCTOR_KERNEL_RELEASE_BRANCHES`` (JSON) sets
#: the active r295 release branch of the two kernel repos.
DEFAULT_INTEGRATION_TARGETS: dict[str, str] = {
    "graeae-hive": "deploy/integrate-20261017",
    "zoder": "master",
    "mnemos": "master",
    "fleet-ops": "main",
    "cix-installer": "release/preview4-20261025",
    "ncz-screensavers": "release/0.8.19-20261029",
    "zeroclaw": "master",
}
DEFAULT_KERNEL_RELEASE_BRANCHES: dict[str, str] = {
    "amd64-kernel-t2": "feat/amd64-7.3.1-r295-20261101",
    "meta-cix": "feat/sky1-7.3.1-r295-20261101",
}

#: Branch families that are WORK branches, never a place work is merged into:
#: a row whose base is one of these is stacked on another row's branch, and
#: "already in my base" proves nothing about the target.
_WORK_BRANCH_PREFIXES = ("hv/", "sonnet/", "opus/", "codex/", "wip/", "review/", "stranded/")


def _json_env(name: str) -> dict[str, str]:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return {}
    try:
        value = json.loads(raw)
    except ValueError:
        log.warning("%s is not JSON; ignored", name)
        return {}
    if not isinstance(value, dict):
        log.warning("%s is not a JSON object; ignored", name)
        return {}
    return {str(k).strip(): str(v).strip() for k, v in value.items() if str(k).strip() and str(v).strip()}


def integration_targets() -> dict[str, str]:
    """``{repo: target branch}``: defaults, the kernel release branches, then the env override."""
    table = dict(DEFAULT_INTEGRATION_TARGETS)
    table.update(DEFAULT_KERNEL_RELEASE_BRANCHES)
    table.update(_json_env("HIVE_DOCTOR_KERNEL_RELEASE_BRANCHES"))
    table.update(_json_env("HIVE_DOCTOR_INTEGRATION_TARGETS"))
    return {k: v for k, v in table.items() if _valid_branch(v)}


def row_repo(job: dict[str, Any]) -> str:
    return str((job or {}).get("repo") or (job or {}).get("project") or "").strip()


def integration_target(job: dict[str, Any]) -> str:
    """The configured integration target of the row's repo ('' when unknown)."""
    return integration_targets().get(row_repo(job), "")


def is_work_branch(name: Any) -> bool:
    return str(name or "").strip().lower().startswith(_WORK_BRANCH_PREFIXES)


def obsolete_targets(job: dict[str, Any]) -> list[str]:
    """The branches the row's work may already be in, in proof order.

    The repo's integration target first; then the row's own ``base_branch``
    when it is a real line (a release or kernel-build branch), never when it is
    another row's work branch. Empty means "no known target": nothing is
    decided."""
    out: list[str] = []
    target = integration_target(job)
    if target:
        out.append(target)
    base = str(job.get("base_branch") or "").strip()
    if base and _valid_branch(base) and not is_work_branch(base) and base not in out:
        out.append(base)
    return out


def _approved_heads(job: dict[str, Any]) -> list[str]:
    """Every head an approval on the row names (delivered and approved shas)."""
    res = result_dict(job)
    state = res.get("review_state") if isinstance(res.get("review_state"), dict) else {}
    out: list[str] = []
    for block in (state.get("approved_mergeable"), state.get("approved")):
        # ``head_sha`` is the delivered head the approval covers. ``approved_sha``
        # may be a verdict-only DESCENDANT on a review ref that is never merged
        # anywhere, so it is not a head this row has to prove.
        if isinstance(block, dict):
            sha = _head_text(block.get("head_sha"))
            if sha and sha not in out:
                out.append(sha)
    # An approval the closure demoted (merge-pass quorum refused it) is kept in
    # ``tried[]``: its head is still one the row names.
    for entry in state.get("tried") if isinstance(state.get("tried"), list) else []:
        block = entry.get("approval") if isinstance(entry, dict) else None
        if isinstance(block, dict):
            sha = _head_text(block.get("head_sha"))
            if sha and sha not in out:
                out.append(sha)
    return out


def obsolete_heads(job: dict[str, Any]) -> list[str]:
    """The delivered head first, then every delivered commit and approved head."""
    out: list[str] = []
    for sha in [delivered_head(job), *delivered_commits(job), *_approved_heads(job)]:
        sha = _head_text(sha)
        if sha and sha not in out:
            out.append(sha)
    return out


@dataclass
class ObsoleteVerdict:
    """What git says about one row's delivery against one target (pure data)."""

    outcome: str  # merged | empty | superseded | stays
    target: str = ""
    reason: str = ""
    head: str = ""
    ahead: list[dict[str, str]] = field(default_factory=list)
    branch_deleted: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "outcome": self.outcome,
            "target": self.target,
            "reason": self.reason,
            "head": self.head,
            "ahead": list(self.ahead),
            "branch_deleted": self.branch_deleted,
        }


def _git_ok(repo: str, *args: str) -> tuple[bool, str]:
    code, out = doctor_head_match._git(repo, *args)
    return code == 0, out


def _branch_sha(repo: str, branch: str) -> str:
    ok, out = _git_ok(repo, "rev-parse", "--verify", "-q", f"refs/heads/{branch}^{{commit}}")
    sha = out.strip() if ok else ""
    return sha if doctor_head_match.is_full_sha(sha) else ""


def _ahead_commits(repo: str, base: str, head: str) -> list[dict[str, str]] | None:
    """``[{sha, subject, parents}]`` for ``base..head`` (oldest first), or None when git cannot say."""
    ok, out = _git_ok(repo, "log", "--reverse", "--format=%H%x1f%P%x1f%s", f"{base}..{head}")
    if not ok:
        return None
    rows = []
    for line in out.splitlines():
        parts = line.split("\x1f")
        if len(parts) != 3 or not doctor_head_match.is_full_sha(parts[0]):
            return None
        rows.append({"sha": parts[0], "parents": str(len(parts[1].split())), "subject": parts[2]})
    return rows


def _cherry_marks(repo: str, target: str, head: str) -> dict[str, str] | None:
    """``{sha: '+'|'-'}`` from ``git cherry target head``, or None when git cannot say."""
    ok, out = _git_ok(repo, "cherry", target, head)
    if not ok:
        return None
    marks: dict[str, str] = {}
    for line in out.splitlines():
        line = line.strip()
        if not line:
            continue
        mark, _, sha = line.partition(" ")
        if mark not in ("+", "-") or not doctor_head_match.is_full_sha(sha.strip()):
            return None
        marks[sha.strip()] = mark
    return marks


def _merge_adds_nothing(repo: str, target_sha: str, head: str) -> bool:
    """The hard guard: merging ``head`` into the target leaves the target's tree unchanged.

    ``git merge-tree --write-tree`` (git >= 2.38) answers without touching any
    ref or worktree. A conflict, an old git or any other failure is False --
    never "nothing to add"."""
    ok, out = _git_ok(repo, "merge-tree", "--write-tree", target_sha, head)
    merged = out.strip().splitlines()[0].strip() if ok and out.strip() else ""
    if not doctor_head_match.is_full_sha(merged):
        return False
    ok, tree = _git_ok(repo, "rev-parse", "--verify", "-q", f"{target_sha}^{{tree}}")
    return ok and tree.strip() == merged


def _is_wip(commit: dict[str, str]) -> bool:
    return str(commit.get("subject") or "").startswith(WIP_PRESERVE_PREFIX)


def classify_obsolete(repo: str, job: dict[str, Any], target: str) -> ObsoleteVerdict | None:
    """Classify one row against one target in ``repo``; None when git cannot answer.

    Fail closed everywhere: a target the mirror does not hold, a head it does
    not hold, or a git question that fails is None (no decision), never a
    guess. ``stays`` is a decision too: real work not in the target."""
    heads = obsolete_heads(job)
    if not heads or not target:
        return None
    head = heads[0]
    target_sha = _branch_sha(repo, target)
    if not target_sha:
        return None
    for sha in heads:
        if not doctor_head_match.has_commit(repo, sha):
            return None
    branch = str(job.get("head_branch") or "").strip()
    deleted = bool(branch) and _valid_branch(branch) and not _branch_sha(repo, branch)
    gone = " (feature branch deleted)" if deleted else ""
    # (a) MERGED: every head the row names is already in the target.
    if all(doctor_head_match.is_ancestor_or_same(repo, sha, target_sha) for sha in heads):
        return ObsoleteVerdict(
            OBSOLETE_MERGED,
            target,
            f"head {head[:12]} is an ancestor of {target}{gone}",
            head,
            branch_deleted=deleted,
        )
    ahead = _ahead_commits(repo, target_sha, head)
    if ahead is None:
        return None
    if not ahead:
        # The head is in the target but an approved/delivered sha is not:
        # those commits are not on this head at all -- not something to settle.
        return ObsoleteVerdict(
            OBSOLETE_STAYS,
            target,
            f"approved sha not on head {head[:12]} nor in {target}",
            head,
            branch_deleted=deleted,
        )
    # Every delivered/approved commit must be on the head or already in the
    # target: a recorded commit off both (a rewritten branch) is content this
    # proof never looked at (round-10 review), so the row stays.
    stray = [
        sha
        for sha in heads
        if not doctor_head_match.is_ancestor_or_same(repo, sha, head)
        and not doctor_head_match.is_ancestor_or_same(repo, sha, target_sha)
    ]
    if stray:
        return ObsoleteVerdict(
            OBSOLETE_STAYS,
            target,
            f"recorded commit(s) {', '.join(x[:12] for x in stray[:3])} are on neither the head nor {target}{gone}",
            head,
            ahead=ahead,
            branch_deleted=deleted,
        )
    real = [c for c in ahead if not _is_wip(c)]
    if not real:
        # (b) EMPTY: only WIP-preserve commits ahead -- nothing was delivered.
        return ObsoleteVerdict(
            OBSOLETE_EMPTY,
            target,
            f"nothing_delivered: the only commit(s) ahead of {target} are WIP-preserve commits ({len(ahead)})",
            head,
            ahead=ahead,
            branch_deleted=deleted,
        )
    marks = _cherry_marks(repo, target_sha, head)
    if marks is None:
        return None
    unmerged = [c for c in ahead if marks.get(c["sha"]) != "-"]
    plus_real = [c for c in real if marks.get(c["sha"]) != "-"]
    adds_nothing = _merge_adds_nothing(repo, target_sha, head)
    if not plus_real and adds_nothing:
        # (c) SUPERSEDED: every real commit has a patch-equivalent in the
        # target AND merging the head would add nothing (so no WIP commit
        # carries content the target lacks either).
        return ObsoleteVerdict(
            OBSOLETE_SUPERSEDED,
            target,
            f"all {len(real)} commit(s) ahead are patch-equivalent in {target}{gone}",
            head,
            ahead=ahead,
            branch_deleted=deleted,
        )
    if adds_nothing:
        # (c') LANDED UNDER OTHER SHAS: no single commit is patch-equivalent
        # (a squash merge, or a rebase that combined or re-split commits), yet
        # merging the head into the target leaves the target's tree unchanged:
        # the target already carries the content. Reachability alone never sees
        # this, so the row used to "stay" forever. Content, not shas, decides.
        return ObsoleteVerdict(
            OBSOLETE_SUPERSEDED,
            target,
            f"the content of {len(plus_real)} commit(s) ahead is already in {target} under other shas "
            f"(squashed or rebased: merging {head[:12]} leaves {target} unchanged){gone}",
            head,
            ahead=ahead,
            branch_deleted=deleted,
        )
    shown = ", ".join(f"{c['sha'][:12]} {c['subject'][:60]}" for c in (plus_real or unmerged)[:3])
    return ObsoleteVerdict(
        OBSOLETE_STAYS,
        target,
        f"{len(plus_real) or len(unmerged)} commit(s) not in {target}: {shown}{gone}",
        head,
        ahead=ahead,
        branch_deleted=deleted,
    )


def obsolete_verdict(repo: str, job: dict[str, Any]) -> ObsoleteVerdict | None:
    """The first DECISIVE answer over the row's targets (merged/superseded/empty), else the stay.

    A row merged into its real (non-work) base but not yet into the
    integration target is merged as far as this row is concerned; a stay on
    every target is reported against the integration target."""
    first_stay: ObsoleteVerdict | None = None
    for target in obsolete_targets(job):
        verdict = classify_obsolete(repo, job, target)
        if verdict is None:
            continue
        if verdict.outcome in (OBSOLETE_MERGED, OBSOLETE_SUPERSEDED):
            return verdict
        if verdict.outcome == OBSOLETE_EMPTY:
            return verdict
        first_stay = first_stay or verdict
    return first_stay


def obsolete_evidence(job: dict[str, Any], verdict: ObsoleteVerdict, *, at: float) -> dict[str, Any]:
    """The proof saved on the row before any status move (JSON-safe). The review
    evidence already on the row is untouched: the field merge only ADDS this key."""
    return {
        "settled_by": "doctor",
        "rule": "settle_obsolete_delivery",
        **verdict.as_dict(),
        "head_branch": str(job.get("head_branch") or ""),
        "base_branch": str(job.get("base_branch") or ""),
        "at": float(at),
    }


def _obsolete_candidate(job: dict[str, Any]) -> bool:
    """A delivered WORK row: report rows, empty deliveries and rows with no
    delivered commit are never this rule's business (live 2026-11-02: an empty
    delivery's head IS its base, so "the head is an ancestor of the target"
    would have cancelled work that was never done; the EMPTY_DELIVERY path
    reruns the author instead)."""
    if str(job.get("status") or "") not in MERGED_SETTLE_STATUSES:
        return False
    if _is_report_kind(job) or is_verify_kind(job) or is_empty_delivery(job):
        return False
    if not _commit_record_clean(job):
        return False
    return bool(delivered_commits(job)) and bool(obsolete_heads(job))


_HEX_SHA_RE = re.compile(r"[0-9a-f]{7,64}")


def _commit_record_clean(job: dict[str, Any]) -> bool:
    """Every entry of ``result.commits`` names a sha (round-4 review).

    ``delivered_commits`` skips an entry it cannot read; a cancel proven on the
    readable entries alone would ignore the rest of the delivery. One
    malformed entry makes the whole record unprovable: no decision."""
    raw = result_dict(job).get("commits")
    if not isinstance(raw, list):
        return False
    for entry in raw:
        sha = _head_text(entry.get("sha") if isinstance(entry, dict) else entry)
        if not _HEX_SHA_RE.fullmatch(sha):
            return False
    return True


def settle_obsolete_delivery(
    job: dict[str, Any],
    *,
    state: Any,
    apply_fields: Callable[[str, dict[str, dict[str, Any]], str], tuple[int, Any]],
    reclassify: Callable[[str, str, str, bool, str], tuple[int, Any]],
    mirror_probe: Callable[[dict[str, Any], str], str | None] | None,
    now: float,
    dry_run: bool,
    allow_apply: bool = True,
    cancel_with_fields: Callable[..., tuple[int, Any]] | None = None,
    job_lookup: Callable[[str], dict | None] | None = None,
) -> Outcome | None:
    """Settle ONE obsolete row, or say why it stays. None when the rule does not apply.

    ``job_lookup`` re-reads the row right before any write: the git proof is
    about the LISTED delivery, so a row whose status, head or commits changed
    since the listing is left alone (round-2 review: never cancel a delivery
    that was not the one proven).

    ``cancel_with_fields(jid, fields, reason)`` cancels and saves the evidence
    in one call (the doctor wires it); without it the evidence is written
    first and the row cancelled second.

    ``mirror_probe(row, head) -> repo path | None`` is the doctor's read-only
    mirror (the same transport the merged-row settle uses)."""
    jid = str(job.get("id") or "")
    if not _obsolete_candidate(job):
        return None
    if is_lane_b_owned(job):
        return Outcome(jid, SKIPPED, OBSOLETE_DELIVERY, reason="lane_b_owned")
    if mirror_probe is None or not obsolete_targets(job):
        return None
    heads = obsolete_heads(job)
    key = f"{_KEY_MARK}:obsolete:{jid}:{heads[0]}"
    if _marked_within(state, key, MARK_TTL_SEC, now):
        return Outcome(jid, NO_CHANGE, OBSOLETE_DELIVERY, reason="obsolete_settle_done")
    try:
        repo = mirror_probe(job, heads[0])
    except Exception as exc:  # noqa: BLE001 -- an unreadable mirror proves nothing
        log.warning("obsolete settle: mirror probe failed job=%s: %s", jid[:12], exc)
        return None
    if not repo:
        return Outcome(jid, NO_CHANGE, OBSOLETE_DELIVERY, reason="obsolete_unproven:no_mirror")
    verdict = obsolete_verdict(str(repo), job)
    if verdict is None:
        return Outcome(jid, NO_CHANGE, OBSOLETE_DELIVERY, reason="obsolete_unproven:git_unreadable")
    if verdict.outcome == OBSOLETE_STAYS:
        return Outcome(jid, NO_CHANGE, OBSOLETE_DELIVERY, detail=verdict.target, reason=f"stays: {verdict.reason}")
    if not REMEDIATE_ENABLED:
        return Outcome(jid, SKIPPED, OBSOLETE_DELIVERY, reason="HIVE_DOCTOR_REMEDIATE=0")
    if dry_run or DRY_RUN:
        return Outcome(jid, DRY_WOULD_APPLY, OBSOLETE_DELIVERY, detail=verdict.outcome, reason=verdict.reason)
    if not allow_apply:
        return Outcome(jid, DEFERRED, OBSOLETE_DELIVERY, detail=verdict.outcome, reason=verdict.reason)
    if job_lookup is not None and not _same_delivery_now(job, job_lookup):
        return Outcome(
            jid, NO_CHANGE, OBSOLETE_DELIVERY, detail=verdict.outcome, reason="obsolete_unproven:row_changed"
        )
    evidence = obsolete_evidence(job, verdict, at=now)
    if verdict.outcome == OBSOLETE_EMPTY:
        return _requeue_nothing_delivered(job, verdict, evidence, state=state, reclassify=reclassify, now=now, key=key)
    cancel_reason = f"{OBSOLETE_DELIVERY}:{verdict.outcome}: {verdict.reason}"
    if cancel_with_fields is not None:
        res = result_dict(job)
        proven = {
            "head_sha": res.get("head_sha"),
            "commits": res.get("commits"),
            "review_state": res.get("review_state"),
        }
        code, resp = cancel_with_fields(jid, {OBSOLETE_EVIDENCE_KEY: evidence}, cancel_reason, proven)
    else:
        code, _resp = apply_fields(jid, {OBSOLETE_EVIDENCE_KEY: evidence}, verdict.reason)
        if code not in (200, 201, 204):
            return Outcome(
                jid,
                FAILED,
                OBSOLETE_DELIVERY,
                detail=verdict.outcome,
                reason=verdict.reason,
                error=f"field_patch_http={code}",
            )
        code, resp = reclassify(jid, "cancelled", cancel_reason, False, "")
    refused = _refusal(resp, jid) if code in (200, 201, 204) else f"http={code}"
    if refused:
        return Outcome(
            jid,
            FAILED,
            OBSOLETE_DELIVERY,
            detail=verdict.outcome,
            reason=verdict.reason,
            error=f"reclassify_refused={refused}",
        )
    state.set_value(key, {"at": now, **verdict.as_dict()}, ttl=MARK_TTL_SEC)
    return Outcome(
        jid,
        APPLIED,
        OBSOLETE_DELIVERY,
        detail=verdict.outcome,
        reason=verdict.reason,
        changes={OBSOLETE_EVIDENCE_KEY: evidence},
    )


def _same_delivery_now(job: dict[str, Any], job_lookup: Callable[[str], dict | None]) -> bool:
    """The row as the bus holds it NOW has the listed status, head and commits (fail closed)."""
    jid = str(job.get("id") or "")
    try:
        current = job_lookup(jid)
    except Exception:  # noqa: BLE001 -- an unreadable row is not "unchanged"
        return False
    if not isinstance(current, dict):
        return False
    return (
        str(current.get("status") or "") == str(job.get("status") or "")
        and delivered_head(current) == delivered_head(job)
        and _commit_record_clean(current)
        and result_dict(current).get("commits") == result_dict(job).get("commits")
        and _approved_heads(current) == _approved_heads(job)
        # The proof's TARGETS come from the repo and the base (round-5 review).
        and row_repo(current) == row_repo(job)
        and str(current.get("base_branch") or "") == str(job.get("base_branch") or "")
        and str(current.get("head_branch") or "") == str(job.get("head_branch") or "")
    )


def _requeue_nothing_delivered(job, verdict, evidence, *, state, reclassify, now, key) -> Outcome:
    """(b) WIP-only: rerun the author as a continuation (the EMPTY_DELIVERY path), capped per row.

    Never a cancel: a WIP commit is unfinished work, and the rerun picks it up
    from the branch. Past the cap the row stays for its owner (doctor_next says so)."""
    jid = str(job.get("id") or "")
    count_key = f"{_KEY_MARK}:obsolete_empty_requeues:{jid}"
    raw = state.value(count_key) if hasattr(state, "value") else None
    done = int(raw.get("count") or 0) if isinstance(raw, dict) else 0
    if done >= OBSOLETE_EMPTY_MAX_REQUEUES:
        return Outcome(
            jid,
            CAPPED,
            OBSOLETE_DELIVERY,
            detail=OBSOLETE_EMPTY,
            reason=f"nothing_delivered: requeued {done}x already; waiting for the owner",
        )
    override = retry_budget_spent(job)
    reason = f"{OBSOLETE_DELIVERY}:{OBSOLETE_EMPTY}: {verdict.reason}; requeued as a continuation"
    code, resp = reclassify(jid, "queued", reason, override, reason if override else "")
    refused = _refusal(resp, jid) if code in (200, 201, 204) else f"http={code}"
    if refused:
        return Outcome(
            jid, FAILED, OBSOLETE_DELIVERY, detail=OBSOLETE_EMPTY, reason=verdict.reason, error=f"requeue={refused}"
        )
    state.set_value(count_key, {"count": done + 1, "at": now}, ttl=MARK_TTL_SEC)
    state.set_value(key, {"at": now, **verdict.as_dict()}, ttl=MARK_TTL_SEC)
    return Outcome(
        jid, APPLIED, OBSOLETE_DELIVERY, detail=OBSOLETE_EMPTY, reason=reason, changes={OBSOLETE_EVIDENCE_KEY: evidence}
    )


def settle_obsolete_sweep(
    rows: list[dict[str, Any]],
    *,
    state: Any,
    apply_fields: Callable[[str, dict[str, dict[str, Any]], str], tuple[int, Any]],
    reclassify: Callable[[str, str, str, bool, str], tuple[int, Any]],
    mirror_probe: Callable[[dict[str, Any], str], str | None] | None = None,
    now: float | None = None,
    dry_run: bool = False,
    max_per_sweep: int | None = None,
    cancel_with_fields: Callable[..., tuple[int, Any]] | None = None,
    job_lookup: Callable[[str], dict | None] | None = None,
    skip: Any = None,
    skip_extra: Callable[[dict], str] | None = None,
) -> dict[str, Any]:
    """One pass of :func:`settle_obsolete_delivery` (oldest first, own cap, kill switch, durable store).

    ``skip``/``skip_extra``: see :func:`sweep`; a skipped row still reports its
    (remembered) verdict, so the closure's ``doctor_next`` reads the same.

    ``verdicts`` maps each judged row id to its outcome and reason, so the
    triage listing (``doctor_next``) can explain a row that stays."""
    now = time.time() if now is None else float(now)
    cap = OBSOLETE_MAX_PER_SWEEP if max_per_sweep is None else int(max_per_sweep)
    dry_run = bool(dry_run) or bool(DRY_RUN)
    summary: dict[str, Any] = {"enabled": False, "dry_run": dry_run, "capped": cap, APPLIED: 0, "scanned": 0}
    if not REMEDIATE_ENABLED:
        summary["refused"] = "HIVE_DOCTOR_REMEDIATE=0"
        return summary
    summary["enabled"] = True
    if not state_durable(state):
        summary["refused"] = DURABLE_STATE_UNAVAILABLE
        return summary
    ordered = sorted(
        [r for r in rows or [] if isinstance(r, dict)],
        key=lambda r: (
            r.get("ended_at") or r.get("last_update_at") or r.get("started_at") or 0,
            str(r.get("id") or ""),
        ),
    )
    applied = 0
    handled: set[str] = set()
    verdicts: dict[str, dict[str, str]] = {}
    for row in ordered:
        jid = str(row.get("id") or "")
        if not jid or jid in handled:
            continue
        handled.add(jid)
        extra = _skip_extra(skip_extra, row) if skip is not None else ""
        cached = skip.lookup("obsolete_settle", row, extra=extra, now=now) if skip is not None else None
        try:
            outcome = (
                cached
                if cached is not None
                else settle_obsolete_delivery(
                    row,
                    state=state,
                    apply_fields=apply_fields,
                    reclassify=reclassify,
                    mirror_probe=mirror_probe,
                    now=now,
                    dry_run=dry_run,
                    allow_apply=applied < cap,
                    cancel_with_fields=cancel_with_fields,
                    job_lookup=job_lookup,
                )
            )
        except Exception as exc:  # noqa: BLE001 -- one row must not stop the pass
            summary["errors"] = summary.get("errors", 0) + 1
            log.error("obsolete settle failed job=%s: %s", jid[:12], exc)
            continue
        if outcome is None:
            continue
        if cached is not None:
            summary["skipped_unchanged"] = summary.get("skipped_unchanged", 0) + 1
        elif skip is not None and not dry_run:
            skip.remember("obsolete_settle", row, outcome, extra=extra, now=now)
        summary["scanned"] += 1
        if outcome.status == APPLIED:
            applied += 1
            summary[APPLIED] = applied
        else:
            summary[outcome.status] = summary.get(outcome.status, 0) + 1
        verdicts[jid] = {"status": outcome.status, "outcome": outcome.detail, "reason": outcome.reason}
        if cached is None:
            log.info(outcome.as_log())
    summary["verdicts"] = verdicts
    return summary
