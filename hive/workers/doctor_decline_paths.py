"""Deterministic decline-vocabulary paths (2026-10-27).

A clearly separated classifier for the decline reasons the doctor must decide
WITHOUT an LLM call, so the decision for every reason string the worker emits
is a testable function rather than a prompt. The main failure-matrix job owns
the execution-failure rows (integrity / dirty worktree / no-commits /
not_task_branch / SIGHUP / push_failed / model_mismatch / review-not-approved /
loop_unresolved); this module owns the DECLINE vocabulary none of those cover:

    no_workspace_for_repo:<repo>      -> canonical-id resubmit or needs-review
    no_workspace_for_kind:<kind>      -> routing signal; report-only, never escalated
    host_declines_kind:<host>         -> routing signal; report-only, never escalated
    released_by_host                  -> routing signal; report-only, never escalated
    invalid_head_branch               -> one resubmit with a sanitized branch
    attribution / gate-fail-closed    -> NEVER retried; needs-review + message
    dlq_protected rows                -> never acted; log only

The handler functions build a bounded decision; they make no bus calls
themselves. The executor (the doctor's triage loop) owns the HTTP and the
approval gates, so a test proves the decision without a live bus.

The contract is docs/DETERMINISTIC-PATHS.md: one table row per reason, and a
row that names a test which does not exist fails the suite.
"""

from __future__ import annotations

import os
import re
import time
from dataclasses import dataclass, field
from typing import Any

# Durable-key prefix for the routing-signal tally: one counter per signature,
# pruned at the routing-signal window. The tally is TELEMETRY ONLY — a pattern
# detector for logs and dashboards. It never drives a decision: the contract
# (module docstring, docs/DETERMINISTIC-PATHS.md) is that host routing signals
# are never counted toward a threshold and never acted on, so no threshold
# constant exists and `routing_signal_seen` has no escalation return value.
KEY_ROUTING_SIGNAL = "routing_signal"

ROUTING_SIGNAL_WINDOW_SEC = 6 * 3600

# Sanitized-branch ceiling (the kind slug eats most of the headroom).
_MAX_BRANCH_CHARS = 60

# ── Reason-shape prefixes (kept literal: the doctor is stdlib-only) ──────────
NO_WORKSPACE_FOR_REPO_PREFIX = "no_workspace_for_repo:"
NO_WORKSPACE_FOR_KIND_PREFIX = "no_workspace_for_kind:"
HOST_DECLINES_KIND_PREFIX = "host_declines_kind"
RELEASED_BY_HOST = "released_by_host"
INVALID_HEAD_BRANCH_PREFIX = "invalid_head_branch"
ATTRIBUTION_REASONS = ("attribution_check_failed", "ai_attribution_trailer", "gate_fail_closed")
ATTRIBUTION_EVIDENCE_RE = re.compile(
    r"attribution|co-?authored[-\s]by|generated[-\s]by|assisted[-\s]by|written[-\s]with", re.IGNORECASE
)
DLQ_PROTECTED = "dlq_protected"


def _result(job: dict[str, Any]) -> dict[str, Any]:
    value = job.get("result")
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value.strip():
        try:
            import json

            parsed = json.loads(value)
            return parsed if isinstance(parsed, dict) else {"raw": value}
        except (TypeError, ValueError):
            return {"raw": value}
    return {}


def _reason(job: dict[str, Any]) -> str:
    """The decline reason on record for one job, or "" when there is none.

    A decline row is what the DECLINE classifier owns: worker_error (the
    worker's release), last_decline_reason (the bus's thrash-guard record), or
    failure_reason (a terminal failure the doctor picked up). A plain failure
    row — an error string with no decline reason — is not a decline, and the
    v2 rules plus the LLM path keep deciding it, so this returns "" and the
    handler falls through rather than swallowing it.
    """
    res = _result(job)
    for key in ("worker_error", "last_decline_reason"):
        value = res.get(key) or job.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    failure = res.get("failure_reason") or job.get("failure_reason")
    if isinstance(failure, str) and failure.strip() in ATTRIBUTION_REASONS:
        return failure.strip()
    return ""


@dataclass(frozen=True)
class DeclineDecision:
    """The doctor's deterministic decision for one declined job.

    action is one of:
        no_action       routing signal — the bus requeues, the doctor does nothing
        no_action_log   same, but the first sighting of this signature is logged
        resubmit        resubmit once with the patched fields
        needs_review    hand to an operator (never requeue, never resubmit)
        log_only        protected row — never acted, only logged
    """

    action: str
    reason: str
    resubmit_fields: dict[str, Any] = field(default_factory=dict)
    needs_operator: bool = False
    message_topic: str | None = None
    message_payload: dict[str, Any] = field(default_factory=dict)


# ────────────────────────── classifier ──────────────────────────────────────


def is_routing_signal_reason(reason: str) -> bool:
    """The legitimate "not me" signals a matcher emits while it routes a job
    to a capable host. These must NEVER count toward the decline threshold
    (the bus already keeps them out of `is_unresolvable_release`) and the
    doctor must never act on them either."""
    r = (reason or "").strip()
    if not r:
        return False
    return r == RELEASED_BY_HOST or r.startswith(HOST_DECLINES_KIND_PREFIX)


def is_dlq_protected_reason(job: dict[str, Any] | None = None, reason: str = "") -> bool:
    """Whether a declined row is owned by another operator's protected lane.

    The reason string is the first answer; the job's kind/project is the
    second (the same rule `doctor.dlq_protected` enforces for dead-letter
    rows). Either one makes the row log-only: never acted, never requeued,
    never sent to an LLM."""
    r = (reason or _reason(job or {})).strip()
    if r == DLQ_PROTECTED or r.startswith(DLQ_PROTECTED + ":"):
        return True
    job = job or {}
    kind = str(job.get("kind") or "")
    prefixes = tuple(p.strip() for p in os.environ.get("DLQ_PROTECT_KIND_PREFIXES", "").split(",") if p.strip())
    if prefixes and kind.startswith(prefixes):
        return True
    protected_projects = frozenset(
        p.strip() for p in os.environ.get("DLQ_PROTECT_PROJECTS", "").split(",") if p.strip()
    )
    return str(job.get("project") or "") in protected_projects


# ── lane B / RiskyEats, and the two child kinds never reviewed (2026-10-31) ──
# One definition, two callers: the doctor's follow-up and the bus's dispatch.
# Both live in different processes (and the bus must stay importable without the
# doctor), so the vocabulary lives here, in this stdlib-only sibling.
LANE_B_JOB_ID_PREFIXES = ("01a18ab8-0a4f", "01a18a8d-9ffa")
LANE_B_BRANCH_PREFIXES = ("test/", "refactor/", "fix/", "docs/", "perf/", "ops/", "feat/")
LANE_B_PROJECTS = frozenset({"riskyeats"})
#: Operator 2026-11-03: "lane B never touches the Hive". Every Hive row except RiskyEats is
#: ours, so a ``fix/`` or ``test/`` head branch no longer marks a row lane B (our own fixers
#: name branches ``fix/...`` and the doctor was skipping them as "lane_b_owned"). Set
#: ``HIVE_DOCTOR_LANE_B_BRANCH_FAMILIES=1`` to bring the prefix rule back.
LANE_B_BRANCH_FAMILIES = os.environ.get("HIVE_DOCTOR_LANE_B_BRANCH_FAMILIES", "0").strip().lower() in (
    "1",
    "true",
    "yes",
    "on",
)


def lane_b_row(job: dict[str, Any]) -> bool:
    """Whether this row belongs to lane B / RiskyEats or a lane-B owner-wait chain.

    The operator's lane-B work (RiskyEats, and the ``test/`` ``refactor/``
    ``fix/`` ``docs/`` ``perf/`` ``ops/`` ``feat/`` branch families) has its own
    owner, as do two owner-wait chains whose jobs the operator is holding. No
    review path may adopt, submit for, or touch them: their verdict is the
    owner's. Matched case-insensitively -- ``RiskyEats`` is the same project.

    Only the HEAD branch is judged (live 2026-11-02). A branch family says which
    branch a row is ON; the BASE branch a row DIVERGED FROM is not where its
    work lives. Reading the family off ``base_branch`` (or any other branch
    field) marked ordinary ``hv/...`` rows of project ``amd64-kernel-t2`` lane B
    because their base was ``feat/amd64-7.3.1-r295-20261101``, and the doctor
    skipped four of them as ``lane_b_owned``.
    """
    if not isinstance(job, dict):
        return False
    jid = str(job.get("id") or "").strip().lower()
    if jid.startswith(LANE_B_JOB_ID_PREFIXES):
        return True
    if str(job.get("project") or "").strip().lower() in LANE_B_PROJECTS:
        return True
    repo = str(job.get("repo") or "").strip().lower()
    if repo.rsplit("/", 1)[-1] in LANE_B_PROJECTS:
        return True
    if not LANE_B_BRANCH_FAMILIES:
        return False
    result = _result(job)
    for value in (job.get("head_branch"), result.get("head_branch")):
        head = str(value or "").strip().lower()
        if head.startswith(LANE_B_BRANCH_PREFIXES):
            return True
    return False


def is_review_kind(job: Any) -> bool:
    """Whether ``job`` is itself a review job (``review:<kind>``), case-insensitively.

    The bus writes lowercase kinds, but a human or an agent can submit
    ``Review:``; the same child must not be reviewed twice over a capital R.
    """
    return isinstance(job, dict) and str(job.get("kind") or "").strip().lower().startswith("review:")


def is_verify_kind(job: Any) -> bool:
    """Whether ``job`` is a doctor verify job: gate evidence, never reviewed."""
    return isinstance(job, dict) and str(job.get("kind") or "").strip().lower().startswith("verify:")


def never_reviewed_row(job: dict[str, Any]) -> str:
    """Why this row must never get a NEW review child (``""``: it may).

    Audit F5 (2026-10-31): a review worker could steer the doctor onto its own
    host. Part of the fix is that lane B is the owner's, that a verify run is
    gate evidence and never work, and that a review child is never itself
    reviewed (the unbounded chain).

    Both callers -- the doctor's follow-up and the bus dispatch -- use this one
    answer, so the two can never disagree. A row that already HAS a review
    child reconciles through ``result.auto_review_job_id`` before this is
    consulted; this only stops the creation of a new one.
    """
    if lane_b_row(job):
        return "skipped_protected"
    if is_verify_kind(job):
        return "skipped_verify_job"
    if is_review_kind(job):
        return "skipped_review_job"
    return ""


def review_is_never_act(job: dict[str, Any]) -> bool:
    """Check every recorded reason, including nested errors, before review.

    A generic failure_reason must not hide a protected/routing-only reason in
    another field. Inspect diagnostic fields only, never task descriptions.
    """
    if is_dlq_protected_reason(job):
        return True
    fields = {"worker_error", "last_decline_reason", "last_release_reason", "failure_reason", "error", "reason"}
    pattern = re.compile(
        r"(?<![a-z0-9_])(?:dlq_protected|released_by_host|host_declines_kind|no_workspace_for_kind)(?=$|[^a-z0-9_])",
        re.IGNORECASE,
    )

    def contains(value):
        if isinstance(value, dict):
            return any(contains(v) for k, v in value.items() if k in fields or isinstance(v, dict))
        return isinstance(value, str) and bool(pattern.search(value))

    return contains(job) or contains(_result(job))


def _attribution_evidence(job: dict[str, Any]) -> str:
    """The violating commit / author, straight from the worker's result."""
    res = _result(job)
    attribution = res.get("attribution")
    parts: list[str] = []
    if isinstance(attribution, dict):
        for key in ("reason", "error"):
            value = attribution.get(key)
            if isinstance(value, str) and value.strip():
                parts.append(value.strip())
        for key in ("commits", "violation_commits"):
            value = attribution.get(key)
            if isinstance(value, list):
                parts.extend(str(v) for v in value if isinstance(v, str))
    for key in ("commits", "commit"):
        value = res.get(key)
        if isinstance(value, str) and value.strip() and not parts:
            parts.append(value.strip())
    if not parts:
        for key in ("error", "failure_reason", "note", "worker_error", "last_decline_reason"):
            value = res.get(key)
            if isinstance(value, str) and ATTRIBUTION_EVIDENCE_RE.search(value):
                parts.append(value.strip())
                break
    return "; ".join(dict.fromkeys(p for p in parts if p))[:500]


def classify_decline_reason(reason: str, job: dict[str, Any] | None = None) -> DeclineDecision:
    """Pure decision for one decline reason. No bus calls, no state writes —
    the executor carries those, so this table is the single place a reason's
    meaning lives and every row is unit-testable."""
    job = job or {}
    r = (reason or "").strip()
    if not r:
        return DeclineDecision("no_action", "empty decline reason")

    # ── dlq_protected rows: never acted, log only ──
    # The owner of this lane handles it themselves; the doctor reports it and
    # does nothing else. Checked FIRST so a protected row can never be
    # resubmitted or escalated by any other rule.
    if is_dlq_protected_reason(job, r):
        return DeclineDecision(
            "log_only",
            f"dlq_protected lane {r}: owner handles it; doctor logs only, never acts",
        )

    # ── host routing signals: never counted, never acted ──
    if r == RELEASED_BY_HOST or r.startswith(HOST_DECLINES_KIND_PREFIX):
        return DeclineDecision(
            "no_action",
            f"routing signal {r}: not a defect, the matcher routes to a capable host",
        )

    # ── attribution / gate-fail-closed: NEVER retry ──
    if r in ATTRIBUTION_REASONS:
        evidence = _attribution_evidence(job)
        return DeclineDecision(
            "needs_review",
            f"attribution violation is never retried (operator rule: no AI attribution "
            f"outside singularityos-lab); violating commit/author: {evidence or 'not on record'}",
            needs_operator=True,
            message_topic="doctor.attribution_violation",
            message_payload={
                "job_id": job.get("id", ""),
                "kind": job.get("kind", ""),
                "reason": r,
                "violating": evidence,
            },
        )

    # ── no_workspace_for_repo:<repo>: canonical id or operator ──
    if r.startswith(NO_WORKSPACE_FOR_REPO_PREFIX):
        repo_name = r[len(NO_WORKSPACE_FOR_REPO_PREFIX) :].strip()
        lookup = None
        try:
            from hive import repos as repo_registry

            lookup = repo_registry.find_exact(repo_name)
        except Exception:  # noqa: BLE001 — catalog unavailable: hand to an operator
            lookup = None
        if lookup is not None:
            canonical = str(lookup.get("id") or repo_name).strip()
            return DeclineDecision(
                "resubmit",
                f"repo {repo_name!r} resolved to catalog id {canonical!r}; resubmit once, workspace left unset",
                resubmit_fields={
                    "repo": canonical,
                    "target_workspace": None,  # left unset: the bus resolves it
                },
            )
        return DeclineDecision(
            "needs_review",
            f"repo {repo_name!r} is not in the bus catalog (GET /v1/repos); operator to supply the mapping",
            needs_operator=True,
        )

    # ── no_workspace_for_kind:<kind>: routing signal, escalated on a pattern ──
    if r.startswith(NO_WORKSPACE_FOR_KIND_PREFIX):
        kind = r[len(NO_WORKSPACE_FOR_KIND_PREFIX) :].strip() or "<unknown>"
        return DeclineDecision(
            "no_action_log",
            f"routing signal {r}: no workspace mapped for kind {kind!r}; logged once per signature",
            message_topic=None,
        )

    # ── invalid_head_branch: one resubmit with a sanitized branch ──
    if r == INVALID_HEAD_BRANCH_PREFIX or r.startswith(INVALID_HEAD_BRANCH_PREFIX + ":"):
        return DeclineDecision(
            "resubmit", "sanitized head branch; resubmit once", resubmit_fields=resubmit_body_for_invalid_head(job)
        )

    return DeclineDecision("no_action", f"unowned decline reason {r!r}; the registry must name a handler")


# ────────────────────────── sanitization ────────────────────────────────────


def sanitize_head_branch(kind: str, head_branch: str) -> str:
    """A resubmittable head branch: the kind's slug prefixed, no leading '-',
    lowercase, at most 60 chars. A leading '-' can never survive to git."""
    slug = str(kind or "").strip().replace(":", "-").lower()
    name = str(head_branch or "").lstrip("-").lower()
    # '/' is a valid ref character and carries no meaning for a branch the
    # worker creates locally; flatten it so the sanitized name stays one token.
    name = name.replace("/", "-")
    name = re.sub(r"[^a-z0-9._-]", "-", name)
    if slug:
        candidate = f"{slug}-{name}" if name else slug
    else:
        candidate = name or "fix"
    if not candidate:
        candidate = "fix"
    candidate = candidate[:_MAX_BRANCH_CHARS]
    # Truncation can leave a trailing '-' or '.'; git accepts neither at a
    # ref's end.
    return candidate.rstrip(".-") or "fix"


def resubmit_body_for_invalid_head(job: dict[str, Any]) -> dict[str, Any]:
    """The corrected work fields for the one invalid_head_branch resubmit:
    the sanitized head branch, plus the recorded base when present.

    These are the decision's own ``resubmit_fields`` — only the corrected work
    fields. Every stale identity / verdict drop is added separately by
    :func:`resubmit_fields_for` (DOCTOR-RETIREMENT row 31 (b)), so this
    function stays the pure "what the worker must do differently" answer.

    `branch_created_from` is kept when the job already has it: the worker will
    create the sanitized head FROM that recorded base, so the resubmit must not
    re-derive admission. `target_workspace` stays unset — the bus resolves the
    workspace itself.
    """
    return {
        "head_branch": sanitize_head_branch(str(job.get("kind") or ""), str(job.get("head_branch") or "")),
        **({"branch_created_from": job["branch_created_from"]} if job.get("branch_created_from") else {}),
    }


# ── Sanitized-resubmit drops (DOCTOR-RETIREMENT row 31 (b), 2026-11-11) ──────
# When a decline path remediates by resubmit (the ``no_workspace_for_repo``
# canonical-id family and the ``invalid_head_branch`` family), the executor
# copies the dead row's scalar fields into the fresh JobCreate body and then
# filters every ``None`` value out, so an absent key in the copy means
# "leave unset on the fresh row" — never "write NULL". These tuples name the
# keys that must be absent from the fresh JobCreate body:
#
# ``RESUBMIT_DROP_FIELDS`` — stale identity / terminal state / review-verdict
# state that the dead row can carry: the bus row id, the claim identity, the
# terminal/needs-review status, the review verdict state, the failure/decline
# record, the dead row's own retry count, and the original workspace/result
# pins. ``retry_count`` is dropped even when falsy (``0`` is still the dead
# row's state, not the fresh row's start).
#
# ``RESUBMIT_OMIT_FIELDS`` — server-assigned timestamps (``created_at`` /
# ``ended_at``): they are never copied onto the fresh row at all, so the bus
# assigns fresh values.
#
# Every other scalar is left to the executor's copy — including work fields
# and ``max_retries``, which is the submitter's retry policy, not stale state.
RESUBMIT_DROP_FIELDS = (
    "id",
    "claimed_by",
    "status",
    "review_state",
    "failure_reason",
    "last_release_reason",
    "retry_count",
    "worker_error",
    "last_decline_reason",
    "target_workspace",
    "result",
)
RESUBMIT_OMIT_FIELDS = ("created_at", "ended_at")


def resubmit_fields_for(job: dict[str, Any], decision: DeclineDecision) -> dict[str, Any]:
    """Every field the resubmit must apply to the fresh job.

    For a ``resubmit`` decision this is the decision's own corrected fields
    (the canonical catalog id, or the sanitized head branch) plus an absent-key
    instruction for every stale field named in ``RESUBMIT_DROP_FIELDS`` that
    the dead row carries — represented as ``None`` here and filtered out by
    the executor's copy, so the key never reaches the JobCreate body (the
    fresh row is created without it, never with a sentinel null). The check
    is presence, not truthiness: ``retry_count=0``, empty strings and empty
    dicts are still the dead row's state. The server-assigned
    ``created_at`` / ``ended_at`` are never copied, and ``max_retries`` — the
    submitter's retry policy — is kept. For any other action there is no
    resubmit, hence no fields.

    Corrected work fields take precedence: a ``resubmit_fields`` entry is
    never dropped (the canonical-repo decision corrects ``target_workspace``
    to unset; the invalid-head decision corrects ``head_branch``). Every other
    drop key is dropped regardless of the dead row's value — presence, not
    truthiness.
    """
    if decision.action != "resubmit":
        return {}
    fields = dict(decision.resubmit_fields)
    corrected = set(fields)
    for key in RESUBMIT_DROP_FIELDS:
        if key in corrected:
            continue
        if key in job:
            fields[key] = None
    return fields


# ────────────────── routing-signal tally (durable key) ──────────────────────


def routing_signal_signature(job: dict[str, Any] | None = None, reason: str = "") -> str:
    """The per-signature key: one counter per (base_kind, reason)."""
    job = job or {}
    r = (reason or _reason(job)).strip()
    base_kind = str(job.get("base_kind") or job.get("kind") or "").strip()
    return f"{base_kind}|{r}"[:190]


def routing_signal_seen(
    store,
    job: dict[str, Any] | None = None,
    reason: str = "",
    *,
    now: float | None = None,
    window_sec: float = ROUTING_SIGNAL_WINDOW_SEC,
) -> int:
    """Record one routing-signal sighting under its durable signature key and
    return the sightings in the window.

    The tally is the doctor's OWN durable store (the same one that holds the
    loop and SSH limits): it is TELEMETRY, not a decision input. A routing
    signal NEVER increments the bus decline_count and NEVER changes the
    handler's action — the count exists so a repeated pattern is visible in
    the logs, not so the doctor can act on it.
    """
    signature = routing_signal_signature(job, reason)
    key = f"{KEY_ROUTING_SIGNAL}:{signature}"
    at = float(now) if now is not None else time.time()
    stamps = store.touch(key, float(window_sec), at=at)
    return len([s for s in stamps if at - float(s) <= window_sec])
