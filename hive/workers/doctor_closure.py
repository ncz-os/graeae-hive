"""Doctor closure: the triage queue drains without an orchestrator (operator 2026-11-02).

"We need to solidify doctor behavior, it needs to be independent of you so we
don't get large backlogs." The pipeline this module closes, all on the bus
host with no orchestrator session:

    delivered row -> STRONG non-author structured review recorded ON THE ROW
    -> ``result.merge_ready`` (one field for the merge pass) -> the merge pass
    merges into the real target -> the row settles.

Pieces (pure decisions; ``doctor.py`` wires the bus to them):

* **strong review closure** -- a delivered needs-review work row with no strong
  non-author approve on its exact head gets ONE review job from a strong,
  cross-family reviewer (``review_queue.pick_reviewers`` filtered by
  ``doctor_remediation.is_strong_reviewer``). The job id, model, family and
  head are recorded in ``result.review_state.strong_review``. A reviewer that
  fails (503, empty, prose-only, truncated, no structured verdict) is never an
  approval: the next family is tried after a backoff. A strong approve is
  written in the shape the fleet-ops merge-pass quorum reads
  (``review_state.state = approved_mergeable`` with ``reviewer_model``,
  ``reviewed_sha`` and ``author_model``); a strong request-changes is recorded
  and the existing grind (``continuation_sweep``) takes the fix path.
* **merge-ready marker** -- ``result.merge_ready = {head, target, reviewers,
  at, gates}`` when a strong approve covers the exact delivered head and the
  merged-tree gates passed or have not run yet; cleared when the head moves.
* **finished-report settlement** -- review children nobody is waiting on any
  more (no structured verdict, or already consumed, and not the parent's
  current review) and auto-triage reports whose sampled failure has settled
  are cancelled with their record kept.
* **doctor_next** -- every non-moving row carries ``result.doctor_next =
  {reason, action, owner, since}`` (owner: doctor | merge_pass | author |
  operator), so the triage listing explains it.
* **backlog SLO watchdog** -- size and oldest age of the backlog, one
  deduplicated, rate-limited alarm on Hive topic ``orchestrator.coordination``
  (plus a recovery message), and an alarm when the merge pass stops
  heartbeating.

Never touched: lane-B rows (project ``riskyeats``, the lane-B branch families
and the two owner-wait chains ``01a18ab8-0a4f`` / ``01a18a8d-9ffa``).
"""

from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from collections.abc import Callable
from datetime import UTC
from typing import Any

from hive import review_policy, review_queue, review_verdict
from hive.workers import doctor_advance, doctor_elastic, doctor_review
from hive.workers import doctor_remediation as dr

log = logging.getLogger("hive.doctor.closure")


def _env_float(name: str, default: float) -> float:
    try:
        value = float(os.environ.get(name, "") or default)
    except ValueError:
        return default
    return value if value >= 0 else default


def _env_int(name: str, default: int) -> int:
    return int(_env_float(name, float(default)))


# ── Tunables ────────────────────────────────────────────────────────────────

#: Strong-review jobs one sweep may submit.
CLOSURE_MAX_PER_SWEEP = _env_int("HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP", 3)
#: Strong-review attempts per delivered head before the operator is named owner.
CLOSURE_MAX_ATTEMPTS = _env_int("HIVE_DOCTOR_CLOSURE_MAX_ATTEMPTS", 6)
#: First retry delay after a failed strong reviewer; doubles, capped.
CLOSURE_BACKOFF_SEC = _env_float("HIVE_DOCTOR_CLOSURE_BACKOFF_SEC", 600.0)
CLOSURE_MAX_BACKOFF_SEC = _env_float("HIVE_DOCTOR_CLOSURE_MAX_BACKOFF_SEC", 7200.0)
#: A strong-review job that is still not terminal after this long is failed over.
CLOSURE_REVIEW_TIMEOUT_SEC = _env_float("HIVE_DOCTOR_CLOSURE_REVIEW_TIMEOUT_SEC", 4 * 3600.0)
#: Backlog SLO: alarm above this many rows, or any row older than this.
SLO_MAX_ROWS = _env_int("HIVE_DOCTOR_SLO_MAX_ROWS", 20)
SLO_MAX_AGE_SEC = _env_float("HIVE_DOCTOR_SLO_MAX_AGE_HOURS", 4.0) * 3600.0
#: At most one SLO alarm per this many seconds (a changed alarm included).
SLO_ALARM_INTERVAL_SEC = _env_float("HIVE_DOCTOR_SLO_ALARM_INTERVAL_SEC", 1800.0)
#: A row waiting on a human decision is its own SLO breach (``needs_human``),
#: listed by job id and decision in the alarm (operator 2026-11-02: separate
#: "doctor working" from "needs a human"). ``0``: listed, never a breach.
SLO_NEEDS_HUMAN = os.environ.get("HIVE_DOCTOR_SLO_NEEDS_HUMAN", "1").strip().lower() not in ("0", "false", "no", "off")
#: Rows listed in the alarm (the count is always exact).
SLO_NEEDS_HUMAN_LIST = 12
#: The merge pass is alarmed as stopped after this long without a heartbeat
#: (it heartbeats the bus every pass, 120 s by default).
MERGE_PASS_HEARTBEAT_MAX_AGE_SEC = _env_float("HIVE_DOCTOR_MERGE_PASS_HEARTBEAT_MAX_AGE_SEC", 600.0)
#: How the merge pass agent is recognised in ``/v1/agents``: its
#: ``metadata.daemon``, a capability, its ``version`` name (``merge-pass/2``),
#: or a urn/kind/runtime substring.
MERGE_PASS_AGENT_MATCH = os.environ.get("HIVE_DOCTOR_MERGE_PASS_AGENT", "merge-pass").strip().lower()
#: An auto-triage report is settled once its sampled failure has settled and it is this old.
TRIAGE_REPORT_SETTLE_AGE_SEC = _env_float("HIVE_DOCTOR_TRIAGE_REPORT_SETTLE_HOURS", 6.0) * 3600.0
#: The topic every coordination alarm goes to (the fleet coordination topic).
SLO_TOPIC = "orchestrator.coordination"
#: After this many FAILED strong reviews on one head, wait one long cooldown
#: before the next family (0 = off); the attempt cap still parks the row.
CLOSURE_COOLDOWN_AFTER = _env_int("HIVE_DOCTOR_CLOSURE_COOLDOWN_AFTER", 3)
CLOSURE_COOLDOWN_SEC = _env_float("HIVE_DOCTOR_CLOSURE_COOLDOWN_SEC", 6 * 3600.0)
#: A row whose last strong review failed on a ROUTE (truncated, timeout, busy,
#: invalid reply...) is retried at once on the next eligible family that has
#: not failed on this head, instead of waiting out a backoff that only that
#: route earned (live 2026-11-03: three rows re-asked Muse every 10-120 min).
LADDER_ADVANCE = os.environ.get("HIVE_DOCTOR_CLOSURE_LADDER_ADVANCE", "1").strip().lower() not in (
    "0",
    "false",
    "no",
    "off",
)
#: Attempts past ``CLOSURE_MAX_ATTEMPTS`` a row may still spend, each only on a
#: family that has not failed on its head (the cap bounded one route's retries).
LADDER_EXTRA_ATTEMPTS = _env_int("HIVE_DOCTOR_CLOSURE_EXTRA_FAMILY_ATTEMPTS", 3)
#: Failures that say nothing about the route (the diff, the head, the budget):
#: never a reason to move the ladder.
_NOT_ROUTE_FAILURES = frozenset(
    {"too_large", "empty_diff", "diff_unavailable", "stale_head", "budget", "shutdown", "split_required"}
)
#: A row with no healthy strong reviewer for this long is parked for the operator.
NO_STRONG_REVIEWER_PARK_SEC = _env_float("HIVE_DOCTOR_NO_STRONG_REVIEWER_PARK_HOURS", 6.0) * 3600.0
#: Repos whose work is merged on ARGONAS only and queued for an upstream PR by
#: the orchestrator (operator policy): never review-looped by the closure.
UPSTREAM_PR_REPOS = frozenset(
    r.strip() for r in os.environ.get("HIVE_DOCTOR_UPSTREAM_PR_REPOS", "zeroclaw").split(",") if r.strip()
)

#: Preferred strong families, in order. Meta (Muse) and Codex are strong in the
#: doctor's table AND in the fleet-ops merge-pass quorum; DeepSeek is strong in
#: the doctor's table and is tried after them.
STRONG_FAMILY_ORDER = ("meta", "openai", "deepseek", "opus")

OWNER_DOCTOR = "doctor"
OWNER_MERGE_PASS = "merge_pass"
OWNER_AUTHOR = "author"
OWNER_OPERATOR = "operator"
OWNER_ORCHESTRATOR = "orchestrator"
OWNERS = (OWNER_DOCTOR, OWNER_MERGE_PASS, OWNER_AUTHOR, OWNER_OPERATOR, OWNER_ORCHESTRATOR)
#: Owners outside the doctor: their rows wait on someone else and never age the SLO.
WAITING_OWNERS = (OWNER_AUTHOR, OWNER_OPERATOR, OWNER_ORCHESTRATOR)

STRONG_REVIEW_KEY = "strong_review"
#: ``review_state`` marker: the closure took this head's review over from the
#: review queue after demoting an approval the merge-pass quorum refuses.
HANDOFF_KEY = "strong_review_handoff"
#: The ``tried[]`` failure word a demoted approval is kept under.
DEMOTED_FAILURE = "weak_approval_not_quorum"
AWAITING_REVIEW = "awaiting_review"
MERGE_READY_KEY = "merge_ready"
DOCTOR_NEXT_KEY = "doctor_next"

#: With remediation OFF the doctor may still write the DIAGNOSIS (who acts next)
#: and take no action. Off by default: the operator asked the question in cycle
#: 150 and nobody has answered it, so the feature is inert until this is set.
LABELS_WHEN_DISABLED_ENV = "HIVE_DOCTOR_LABELS_WHEN_DISABLED"


def labels_when_disabled(env=None) -> bool:
    """Whether a remediation-off pass should still write next-step labels."""
    raw = str((os.environ if env is None else env).get(LABELS_WHEN_DISABLED_ENV) or "").strip().lower()
    return raw in {"1", "true", "yes", "on"}


APPROVED_MERGEABLE = "approved_mergeable"

# Strong-review states recorded on the row.
SR_REQUESTED = "requested"
SR_APPROVED = "approved"
SR_REQUEST_CHANGES = "request_changes"
SR_FAILED = "failed"
#: A doctor-owned review recorded a verdict on the head (``doctor_reviews``).
SR_REVIEWED = "reviewed"
#: The head's diff cannot be reviewed whole (never a truncated approval).
SR_TOO_LARGE = "too_large"
MODE_DIRECT = "direct"
MODE_DELEGATED = "delegated"
#: Failures that are the ROUTE's (or the doctor's), not the head's: they never spend an attempt.
_NO_ATTEMPT_FAILURES = frozenset(
    {
        "timeout",
        "overloaded",
        "rate_limit",
        "quota",
        "auth",
        "credit",
        "breaker_open",
        "busy",
        "budget",
        "review_missing",
        "stale_head",
        "wall_clock",
        "no_route",
        "crashed",
    }
)
#: A row parked on ``all_reviewers_unavailable`` ages the SLO only after this long.
UNAVAILABLE_SLO_GRACE_SEC = _env_float("HIVE_DOCTOR_UNAVAILABLE_SLO_GRACE_SEC", 2 * 3600.0)

_IN_FLIGHT = frozenset({"queued", "offered", "claimed", "running", "queued_rescue"})
_TERMINAL = frozenset({"done", "failed", "cancelled", "needs-review", "dead-letter", "superseded"})
_SAMPLE_RE = re.compile(r"Sample failed job id:\s*([0-9a-fA-F][0-9a-fA-F-]{7,})")


# ── Row helpers ─────────────────────────────────────────────────────────────


def result_of(row: dict[str, Any]) -> dict[str, Any]:
    return dr.result_dict(row) if isinstance(row, dict) else {}


def review_state_of(row: dict[str, Any]) -> dict[str, Any]:
    state = result_of(row).get("review_state")
    return dict(state) if isinstance(state, dict) else {}


def is_lane_b(row: dict[str, Any]) -> bool:
    return dr.is_lane_b_owned(row)


def is_report(row: dict[str, Any]) -> bool:
    return dr._is_report_kind(row) or dr.is_verify_kind(row)


def row_started_at(row: dict[str, Any]) -> float | None:
    """When the row was created: the UUIDv7 timestamp of its id, else its oldest time field.

    The bus rows carry no ``created_at``; ``last_update_at`` moves on every
    doctor annotation, so it is never an age."""
    jid = str(row.get("id") or "").replace("-", "")
    if len(jid) == 32 and jid[12] == "7":
        try:
            return int(jid[:12], 16) / 1000.0
        except ValueError:
            pass
    times = [row.get(k) for k in ("started_at", "claimed_at", "ended_at")]
    nums = [float(t) for t in times if isinstance(t, (int, float)) and not isinstance(t, bool) and t > 0]
    return min(nums) if nums else None


def author_of(row: dict[str, Any]) -> str:
    return dr.author_model(row) or str(review_state_of(row).get("author") or "")


def _family(model: str) -> str:
    return review_queue.family_of(model) if model else ""


# ── Strong review closure ───────────────────────────────────────────────────


def closure_candidate(row: dict[str, Any]) -> bool:
    """A delivered needs-review WORK row the closure may act on."""
    if not isinstance(row, dict) or str(row.get("status") or "") != "needs-review":
        return False
    if is_report(row) or is_lane_b(row):
        return False
    if dr.is_empty_delivery(row):
        return False
    return bool(dr.delivered_head(row))


def not_pushed(row: dict[str, Any]) -> bool:
    """The worker recorded that its commits never reached the git host.

    Live 2026-11-02 (01a19ca9, 01a19c59, 01a1926d): ``finalizer:
    committed_local_stopped`` with ``remote_verified: false`` -- the delivered
    head exists only in a worker workspace, so no reviewer and no merge pass
    can see it. Only an explicit ``False`` counts: an absent field proves
    nothing either way."""
    res = result_of(row)
    value = res.get("remote_verified")
    if isinstance(value, str):
        value = {"true": True, "false": False}.get(value.strip().lower())
    return value is False and res.get("pushed") is not True


def strong_readings(
    row: dict[str, Any],
    children: list[dict[str, Any]],
    *,
    head_is_verdict_only: Callable[[dict, dict, str, str], bool] | None = None,
) -> list[dict[str, Any]]:
    """Every non-author review reading on the exact delivered head (or a proven verdict-only descendant)."""
    tip = dr.delivered_head(row)
    out = []
    for child in children or []:
        if not isinstance(child, dict):
            continue
        try:
            reading = dr.read_review(row, child, tip=tip, head_is_verdict_only=head_is_verdict_only)
        except Exception as exc:  # noqa: BLE001 -- an unreadable review is no review
            log.warning("closure: unreadable review %s: %s", str(child.get("id"))[:12], exc)
            reading = None
        if reading is not None:
            ran = executed_by(child)
            reading = {**reading, "child_ok": child_succeeded(child), "ran_as": ran}
            if not (ran and dr.is_strong_reviewer(ran, job=row)):
                # The route that RAN the review decides (round-7 review): a weak
                # local route whose evidence names a strong model is still a
                # weak review, and an unknown runner proves nothing.
                reading["strong"] = False
            out.append(reading)
    return out


def executed_by(child: dict[str, Any]) -> str:
    """The model the bus recorded as actually running this review job ('' when unknown)."""
    for key in ("claimed_model", "claimed_by_model"):
        name = str(child.get(key) or "").strip()
        if name and name.lower() not in ("unknown", "none", "null"):
            return name
    return ""


#: A review child whose bus status/result says it finished cleanly. The bus
#: stamps a commitless read-only review ``needs-review`` with
#: ``completion_evidence_missing``: that alone is still a clean finish.
_CLEAN_FINISH_REASONS = frozenset({"", "completion_evidence_missing"})


def child_succeeded(child: dict[str, Any]) -> bool:
    """Whether a review child finished cleanly (only such a child's APPROVE counts).

    A child that ended failed / cancelled / dead-letter, or needs-review with a
    real failure reason, never approves -- even when its result still carries
    an approve it wrote before failing (round-3 review)."""
    status = str(child.get("status") or "")
    if status == "done":
        return True
    if status != "needs-review":
        return False
    reason = str(result_of(child).get("failure_reason") or "").strip()
    return reason in _CLEAN_FINISH_REASONS


def strong_approve(readings: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The newest STRONG approve reading, or None."""
    approves = [r for r in readings if r.get("verdict") == "approve" and r.get("strong") and r.get("child_ok", True)]
    return max(approves, key=lambda r: float(r.get("ended_at") or 0)) if approves else None


def strong_request_changes(readings: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The newest strong request_changes reading on the head (None when there is none)."""
    for r in sorted(readings, key=lambda r: -float(r.get("ended_at") or 0)):
        # Round-9 review: only a cleanly finished review RUN by a strong route
        # is a strong objection; a failed child or a weak runner that names a
        # strong model cannot revoke an approval (the grind still reads it).
        ran = str(r.get("ran_as") or "")
        if r.get("verdict") == "request_changes" and r.get("child_ok", True) and ran and dr.is_strong_reviewer(ran):
            return r
    return None


def _ended(reading: dict[str, Any] | None) -> float:
    try:
        return float((reading or {}).get("ended_at") or 0)
    except (TypeError, ValueError):
        return 0.0


def failed_routes(sr: dict[str, Any] | None) -> dict[str, str]:
    """``{route id: failure}`` of the doctor-owned attempts that failed on the record's head.

    The record is reset when the head moves, so its ``tried`` is this head's."""
    out: dict[str, str] = {}
    for entry in (sr or {}).get("tried") or []:
        if not isinstance(entry, dict):
            continue
        rid, failure = str(entry.get("route") or ""), str(entry.get("failure") or "")
        if rid and failure and failure not in _NOT_ROUTE_FAILURES:
            out[rid] = failure
    return out


#: Not a review by the reviewer at all: the doctor never asked it (a local
#: slot, an open breaker, the wall clock, the budget...) or the head moved.
_NOT_ASKED = frozenset(
    {
        "busy",
        "breaker_open",
        "probe_only",
        "shutdown",
        "wall_clock",
        "no_route",
        "budget",
        "crashed",
        "review_missing",
        "stale_head",
        "review_submitted",
        "capacity",
    }
)
#: The route was not available (429 cooldown, a quota or credit wall, a bad
#: key, a retired model id): its breaker keeps it out until it is back. Never
#: counted against the family on this head (operator 2026-11-03: a 429 is a
#: short per-route cooldown, never an unsatisfactory review).
_AVAILABILITY_FAILURES = frozenset({"rate_limit", "quota", "credit", "auth", "gone"})
#: Every failure class that is not an unsatisfactory REVIEW (shared with the review queue).
NOT_A_REVIEW_FAILURES = _NOT_ROUTE_FAILURES | _NOT_ASKED | _AVAILABILITY_FAILURES


def burned_families(sr: dict[str, Any] | None) -> dict[str, str]:
    """``{family: failure}`` of every reviewer family that was ASKED on the record's head
    and answered unsatisfactorily: truncated, empty, prose-only, invalid or
    unnamed, a wrong head, a substitution, a 5xx, a timeout (operator
    2026-11-03: rotate at once, never repeat a failed family on the same head).

    The per-head ledger: ``tried`` is capped at 12 entries, so the families are
    also kept in ``burned`` (reset with the record when the head moves)."""
    out: dict[str, str] = {}
    for fam, failure in ((sr or {}).get("burned") or {}).items():
        # Re-filtered on read: a ledger written under an older set of failure
        # classes never burns a family for an availability or bookkeeping class.
        if fam and failure and str(failure) not in NOT_A_REVIEW_FAILURES:
            out[str(fam)] = str(failure)
    for entry in (sr or {}).get("tried") or []:
        if not isinstance(entry, dict) or entry.get("legacy"):
            continue
        family, failure = str(entry.get("family") or ""), str(entry.get("failure") or "")
        if family and failure and failure not in NOT_A_REVIEW_FAILURES:
            out.setdefault(family, failure)
    return out


def backoff(attempt: int) -> float:
    return float(min(CLOSURE_BACKOFF_SEC * (2 ** max(0, int(attempt) - 1)), CLOSURE_MAX_BACKOFF_SEC))


def strong_routes(
    row: dict[str, Any],
    pick: Callable[[dict[str, Any]], list[dict[str, Any]]],
    tried: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Strong, cross-family routes for the row, untried families first, in family order.

    ``pick(row)`` is the existing cross-family pick (never the author's family);
    every route that is not strong is dropped (a weak local reviewer never
    counts alone). Families that already FAILED on this head go last, so the
    reviewers alternate rather than hammer one family."""
    author_family = _family(author_of(row))
    routes = []
    for route in pick(row) or []:
        model = str(route.get("model_id") or route.get("id") or "")
        if not model or not dr.is_strong_reviewer(model, job=row):
            continue
        family = str(route.get("family") or _family(model))
        if not family or family == author_family:
            continue
        routes.append({**route, "family": family})
    failed = [str(t.get("family") or "") for t in tried if t.get("failure")]

    def key(route: dict[str, Any]) -> tuple:
        family = route["family"]
        rank = STRONG_FAMILY_ORDER.index(family) if family in STRONG_FAMILY_ORDER else len(STRONG_FAMILY_ORDER)
        return (failed.count(family), rank)

    return sorted(routes, key=key)


def review_queue_owns(row: dict[str, Any]) -> bool:
    """The review queue is still working this row (awaiting review with attempts left, not owner-waiting)."""
    state = review_queue.review_state(row)
    if state is None or review_queue.is_resolved(state):
        return False
    if strong_review_handoff(state, dr.delivered_head(row)):
        # The closure demoted an approval on this head and owns its review:
        # the review queue stands down for it (no demote/approve loop).
        return False
    if state.get("parked_reason") == "attempts_exhausted_owner_wait":
        return False
    return review_queue.attempts_remain(state)


def _child_by_id(children: list[dict[str, Any]], jid: str) -> dict[str, Any] | None:
    for child in children or []:
        if isinstance(child, dict) and str(child.get("id") or "") == jid:
            return child
    return None


def _in_flight(child: dict[str, Any] | None) -> bool:
    return isinstance(child, dict) and str(child.get("status") or "") in _IN_FLIGHT


def approved_review_state(row: dict[str, Any], reading: dict[str, Any], *, now: float) -> dict[str, Any]:
    """``result.review_state`` recording a STRONG approve on the exact head.

    The shape the merge-pass quorum reads (``state``, ``reviewer_model``,
    ``reviewed_sha``, ``author_model``) next to the doctor's own
    ``approved``/``approved_mergeable`` blocks (``_approved_mergeable``)."""
    tip = dr.delivered_head(row)
    state = review_state_of(row)
    models = [str(m) for m in reading.get("reviewers") or [] if m]
    ran = str(reading.get("ran_as") or "")
    strong = (
        ran
        if ran and dr.is_strong_reviewer(ran)
        else next((m for m in models if dr.is_strong_reviewer(m)), models[0] if models else "")
    )
    approved = {
        "reviewers": [strong] + [m for m in models if m != strong],
        "head_sha": tip,
        "approved_sha": str(reading.get("head") or tip),
        "basis": "strong_closure:" + str(reading.get("basis") or "exact"),
        "review_job_id": reading.get("review_job_id") or None,
        "at": now,
    }
    author = author_of(row)
    sr = dict(state.get(STRONG_REVIEW_KEY) or {})
    sr.update(
        {
            "state": SR_APPROVED,
            "head": tip,
            "model": strong,
            "family": _family(strong),
            "job_id": reading.get("review_job_id") or sr.get("job_id"),
            "verdict_at": now,
        }
    )
    return {
        **state,
        "state": APPROVED_MERGEABLE,
        "approved": approved,
        "approved_mergeable": approved,
        "reviewer_model": strong,
        "reviewed_sha": tip,
        "author_model": author or state.get("author_model"),
        "author": state.get("author") or author,
        "author_family": state.get("author_family") or _family(author),
        "review_job_id": None,
        "last_failure": None,
        "next_attempt_at": None,
        STRONG_REVIEW_KEY: sr,
        "updated_at": now,
    }


# ── Approvals the merge-pass quorum refuses (live 2026-11-02) ───────────────
# Rows sat in ``approved_mergeable`` on a cerberus-/tydeus-reviewer approve (or
# an approve of an older head) while the merge pass answered "not mergeable:
# needs strong reviewer". The closure demotes such a row back to
# ``awaiting_review``: the approval is KEPT in ``tried[]`` (never deleted), a
# ``strong_review_handoff`` marker names the head, and the strong review runs.
# The quorum below mirrors fleet-ops ``merge_pass/quorum.py`` defaults (the
# vendored copy in tests/fixtures/merge_pass_contract pins the agreement).

# 2026-11-03: re-synced with fleet-ops main (merge-pass commits 9eab45e "GLM and
# Claude families" and fc48bb4 "xai family", deployed on PYTHIA 02:02Z). The
# stale copy read ``z-ai/glm-5.3`` and ``grok-4.7`` as "not strong in the
# merge-pass quorum", so the doctor never planned (or probed) those routes and
# a DeepSeek-authored row had ONE strong route left (Muse).
_QUORUM_STRONG_FAMILIES = (
    "qwen",
    "gemini",
    "minimax",
    "deepseek",
    "meta",
    "openai-codex",
    "nvidia-nemotron-ultra",
    "glm",
    "anthropic",
    "xai",
)
_QUORUM_WEAK_REVIEWERS = ("cerberus-reviewer", "tydeus-reviewer")
_QUORUM_FAMILY_ALIASES = {
    # TYDEUS qwen38 (operator 2026-11-09: strength floors; it meets standard), the merge pass maps the same names
    "qwen": ("qwen38", "qwen3.8", "qwen3.8-27b", "tydeus-coder"),
    "gemini": ("gemini-4-argon", "gemini-3.6-flash", "gemini-3.5-flash-lite"),
    "meta": ("muse", "muse-contrib", "muse_contrib", "muse-spark-1.3", "muse-spark-1.3-contributor"),
    "minimax": ("minimax-m3", "minimax-m3.1", "minimax-m3.1-flash", "minimax-m3.1-flash-preview"),
    "nvidia-nemotron-ultra": ("nemotron-ultra", "nemotron-3-ultra", "nemotron-3-ultra-550b-a55b"),
    "openai-codex": ("codex", "gpt-5", "gpt-6", "gpt-7"),
    "glm": ("glm", "glm-5", "glm-5.3", "glm-5.3-flash"),
    "anthropic": ("claude",),
    "xai": ("grok", "xai"),
}
#: A vendor prefix that IS the family (``xai/<model>``); every other prefix is dropped.
_QUORUM_VENDOR_FAMILIES = {"xai": "xai"}
_QUORUM_ROUTE_ALIASES = {"deepseek": ("deepseek-flash", "deepseek-v4-pro", "deepseek-v4-flash", "deepseek-chat")}
_QUORUM_LOOKUP = {alias: fam for fam, aliases in _QUORUM_FAMILY_ALIASES.items() for alias in aliases}


def quorum_family(model: Any) -> str | None:
    """The merge-pass quorum's family of a model (its ``canonical``); None for no model."""
    if not isinstance(model, str):
        return None
    text = model.strip().lower()
    if not text or text in ("unknown", "none", "null", "n/a", "-"):
        return None
    if "/" in text:
        vendor = text.split("/")[0]
        if vendor in _QUORUM_VENDOR_FAMILIES:
            return _QUORUM_VENDOR_FAMILIES[vendor]
        if text.split("/")[-1]:
            text = text.split("/")[-1]
    family = _QUORUM_LOOKUP.get(text, text)
    for name, spellings in _QUORUM_ROUTE_ALIASES.items():
        if family in spellings:
            return name
    for name, spellings in _QUORUM_FAMILY_ALIASES.items():
        if family == name or family in spellings:
            return name
        if any(family.startswith(sp + sep) for sp in spellings for sep in ("-", ".", ":")):
            return name
    return family


def quorum_strong(model: Any) -> bool:
    """Whether the merge-pass quorum counts ``model`` as a strong reviewer (default table)."""
    family = quorum_family(model)
    if family is None:
        return False
    if family in {quorum_family(n) for n in _QUORUM_WEAK_REVIEWERS}:
        return False
    return family in {quorum_family(n) for n in _QUORUM_STRONG_FAMILIES}


def quorum_same_family(left: Any, right: Any) -> bool:
    """The merge-pass quorum's author-family ban (``same_family``)."""
    one, other = quorum_family(left), quorum_family(right)
    if one is None or other is None:
        return False
    return one == other or one.startswith(other + "-") or other.startswith(one + "-")


def _approval_blocks(state: dict[str, Any]) -> list[dict[str, Any]]:
    return [b for b in (state.get(APPROVED_MERGEABLE), state.get("approved")) if isinstance(b, dict)]


def _counts_for_merge(row: dict[str, Any], model: str, author: str) -> bool:
    """A reviewer the merge-pass quorum counts as strong, outside the author's family.

    The merge pass decides the merge, so its strong list is the bar (Codex
    round 2): a doctor-only strong name (``opus``) the quorum refuses must not
    keep a row approved_mergeable."""
    if not model or not quorum_strong(model):
        return False
    if doctor_review.anthropic_authored(row, author) and doctor_review.anthropic_authored(None, model):
        return False  # an Anthropic model never approves an Anthropic-authored row (an Opus/Sonnet agent)
    return not (author and (quorum_same_family(author, model) or _family(model) == _family(author)))


def demotion_reason(row: dict[str, Any], state: dict[str, Any]) -> str:
    """Why the row's recorded approval must not stand ('' when it may, or there is none).

    ``weak_only`` (only weak reviewers), ``no_reviewer``, ``stale_head`` (the
    approval covers another head) or ``author_family``. An approval stands when
    ONE block names, for the delivered head, a reviewer the merge-pass quorum
    counts as strong and outside the author's family."""
    blocks = _approval_blocks(state)
    if not blocks and str(state.get("state") or "") != APPROVED_MERGEABLE:
        return ""
    tip = dr.delivered_head(row)
    author = author_of(row)
    on_tip = [b for b in blocks if tip and review_verdict.same_sha(str(b.get("head_sha") or ""), tip)]
    named = [str(m) for b in blocks for m in (b.get("reviewers") or []) if m]
    for block in on_tip:
        models = [str(m) for m in block.get("reviewers") or [] if m]
        if block is state.get(APPROVED_MERGEABLE) and review_verdict.same_sha(
            str(state.get("reviewed_sha") or ""), tip
        ):
            models.append(str(state.get("reviewer_model") or ""))
        if any(_counts_for_merge(row, m, author) for m in models):
            return ""
    if not named:
        return "no_reviewer"
    if not on_tip:
        return "stale_head"
    tip_models = [str(m) for b in on_tip for m in (b.get("reviewers") or []) if m]
    if any(quorum_strong(m) for m in tip_models):
        return "author_family"
    return "weak_only"


def demoted_review_state(row: dict[str, Any], state: dict[str, Any], reason: str, *, now: float) -> dict[str, Any]:
    """``state`` back in ``awaiting_review``, the refused approval kept in ``tried[]``, handed to the closure."""
    tip = dr.delivered_head(row)
    tried = list(state.get("tried")) if isinstance(state.get("tried"), list) else []
    kept: list[dict[str, Any]] = []
    for key in (APPROVED_MERGEABLE, "approved"):
        block = state.get(key)
        if not isinstance(block, dict):
            continue
        same = next((k for k in kept if k["approval"] == block), None)
        if same is not None:
            same["approval_keys"].append(key)
        else:
            kept.append({"approval": dict(block), "approval_keys": [key]})
    if not kept:
        kept.append({"approval": None, "approval_keys": []})
    for item in kept:
        reviewers = [str(m) for m in (item["approval"] or {}).get("reviewers") or [] if m]
        model = reviewers[0] if reviewers else str(state.get("reviewer_model") or "") or "unknown"
        tried.append(
            {
                "model_id": model,
                "family": _family(model) if model != "unknown" else "",
                "failure": DEMOTED_FAILURE,
                "reason": reason,
                "at": now,
                "head": tip,
                "approval": item["approval"],
                "approval_keys": item["approval_keys"],
                "demoted_from": state.get("state"),
                "reviewer_model": state.get("reviewer_model"),
                "reviewed_sha": state.get("reviewed_sha"),
            }
        )
    out = {
        **state,
        "state": AWAITING_REVIEW,
        "approved": None,
        APPROVED_MERGEABLE: None,
        "reviewer_model": None,
        "reviewed_sha": None,
        "tried": tried,
        HANDOFF_KEY: {"head": tip, "reason": reason, "at": now},
        "updated_at": now,
    }
    # The fields the review queue needs to read the block (``usable_review_state``).
    if not isinstance(out.get("author"), str):
        out["author"] = author_of(row)
    for key, default in (("attempt", 0), ("max_attempts", review_queue.MAX_REVIEW_ATTEMPTS)):
        if not isinstance(out.get(key), int) or isinstance(out.get(key), bool):
            out[key] = default
    return out


def strong_review_handoff(state: dict[str, Any] | None, head: str) -> bool:
    """Whether the closure owns ``head``'s review after demoting its approval (the review queue stands down)."""
    mark = state.get(HANDOFF_KEY) if isinstance(state, dict) else None
    return isinstance(mark, dict) and bool(head) and review_verdict.same_sha(str(mark.get("head") or ""), head)


def absorb_direct(row: dict[str, Any], direct: Any, *, now: float) -> dict[str, Any] | None:
    """Fold a FINISHED doctor-owned review into the row's review_state (None: nothing to fold).

    The verdict is kept only for the head it was asked for AND the head the row
    still delivers: a branch that advanced meanwhile discards it (``stale_head``).
    A route failure (timeout, 5xx, quota, auth, an open breaker), a lost
    ticket or a stale head never spends one of the head's attempts."""
    state = review_state_of(row)
    sr = state.get(STRONG_REVIEW_KEY) if isinstance(state.get(STRONG_REVIEW_KEY), dict) else {}
    if sr.get("mode") != MODE_DIRECT or sr.get("state") != SR_REQUESTED:
        return None
    tid = str(sr.get("job_id") or "")
    status = direct.status(tid)
    requested_at = float(sr.get("requested_at") or now)
    if status == "running" and now - requested_at < 2 * doctor_review.ATTEMPT_WALL_SEC:
        return None
    tip = dr.delivered_head(row)
    rec = direct.result(tid) if status == "done" else None
    tried = [t for t in (sr.get("tried") or []) if isinstance(t, dict)]
    if rec is not None:
        tried.extend({**t, "job_id": tid} for t in rec.get("tried") or [] if isinstance(t, dict))
    attempt = int(sr.get("attempt") or 0)
    if (
        rec is not None
        and rec.get("verdict")
        and review_verdict.same_sha(str(rec.get("head") or ""), tip)
        and review_verdict.same_sha(str(sr.get("head") or ""), tip)
    ):
        entry = doctor_review.review_entry(rec, ticket_id=tid, now=now)
        reviews = [e for e in state.get("doctor_reviews") or [] if isinstance(e, dict) and e.get("id") != tid]
        new_sr = {
            **sr,
            "state": SR_REVIEWED,
            "tried": tried[-12:],
            "burned": burned_families({**sr, "tried": tried}),
            "verdict": entry["verdict"],
            "model": entry["ran_as"],
            "family": entry["family"],
            "route": entry["route"],
            "last_failure": None,
            "next_attempt_at": None,
            "verdict_at": now,
            "updated_at": now,
        }
        return {
            **state,
            "doctor_reviews": [*reviews, entry][-doctor_review.KEEP_REVIEWS :],
            STRONG_REVIEW_KEY: new_sr,
            "updated_at": now,
        }
    if rec is None:
        failure = "wall_clock" if status == "running" else "review_missing"
        tried.append(
            {
                "model_id": sr.get("model"),
                "family": sr.get("family"),
                "failure": failure,
                "how": failure,
                "at": now,
                "job_id": tid,
            }
        )
    elif rec.get("verdict"):
        failure = "stale_head"
        tried.append(
            {
                "model_id": rec.get("ran_as"),
                "family": rec.get("family"),
                "failure": failure,
                "how": failure,
                "at": now,
                "job_id": tid,
            }
        )
    else:
        failure = str(rec.get("failure") or "no_route")
        if not rec.get("tried"):
            tried.append(
                {
                    "failure": failure,
                    "how": failure,
                    "detail": str(rec.get("detail") or "")[:160],
                    "at": now,
                    "job_id": tid,
                }
            )
    if failure in (doctor_review.TOO_LARGE, doctor_review.EMPTY_DIFF):
        new_sr = {
            **sr,
            "state": SR_TOO_LARGE,
            "tried": tried[-12:],
            "last_failure": failure,
            "detail": str(rec.get("detail") or "") if rec else "",
            "diff_bytes": (rec or {}).get("diff_bytes"),
            "files": len((rec or {}).get("files") or []),
            # Part B: the plan that refused it, and the per-file sizes the
            # split proposal is made from.
            "plan_version": doctor_review.DIFF_PLAN_VERSION,
            "sizes": dict((rec or {}).get("sizes") or {}),
            "updated_at": now,
        }
        return {**state, STRONG_REVIEW_KEY: new_sr, "updated_at": now}
    route_failure = failure in _NO_ATTEMPT_FAILURES or all(
        str(t.get("failure") or "") in _NO_ATTEMPT_FAILURES for t in (rec or {}).get("tried") or [{"failure": failure}]
    )
    new_sr = {
        **sr,
        "state": SR_FAILED,
        "job_id": None,
        "tried": tried[-12:],
        "burned": burned_families({**sr, "tried": tried}),
        "last_failure": failure,
        "attempt": max(0, attempt - 1) if route_failure else attempt,
        # A route failure retries on the next sweep's plan (open breakers are
        # skipped there); a content failure (prose, invalid, wrong head) backs off.
        "next_attempt_at": now + (120.0 if route_failure else backoff(attempt)),
        "updated_at": now,
    }
    return {**state, STRONG_REVIEW_KEY: new_sr, "updated_at": now}


def too_large_is_current(sr: dict[str, Any] | None) -> bool:
    """Whether a ``too_large`` record was made by the diff plan this doctor runs."""
    return isinstance(sr, dict) and sr.get("plan_version") == doctor_review.DIFF_PLAN_VERSION


def closure_one(
    row: dict[str, Any],
    *,
    children: list[dict[str, Any]],
    pick: Callable[[dict[str, Any]], list[dict[str, Any]]],
    submit: Callable[[dict[str, Any], dict[str, Any], int], str],
    now: float,
    allow_submit: bool = True,
    dry_run: bool = False,
    head_is_verdict_only: Callable[[dict, dict, str, str], bool] | None = None,
    fixers: list[str] | None = None,
    direct: Any = None,
) -> tuple[str, dict[str, Any] | None]:
    """Advance ONE row's strong review. Returns ``(outcome, new review_state or None)``.

    ``direct`` (a :class:`doctor_review.DoctorReviewer`) makes the review
    doctor-owned: a finished review is folded in first and read back as a
    review child; a new one is started on the doctor's own ladder. The Hive
    review job stays only as the fallback when the doctor has no strong
    route at all (marked ``delegated``).

    A recorded approval the merge-pass quorum refuses (:func:`demotion_reason`)
    is demoted first, in the same decision: the returned state carries the
    demotion even when the review itself has nothing to write."""
    reason = demotion_reason(row, review_state_of(row))
    demoted = demoted_review_state(row, review_state_of(row), reason, now=now) if reason else None
    if demoted is not None:
        row = {**row, "result": {**result_of(row), "review_state": demoted}}
    outcome, new_state = _closure_one(
        row,
        children=children,
        pick=pick,
        submit=submit,
        now=now,
        allow_submit=allow_submit,
        dry_run=dry_run,
        head_is_verdict_only=head_is_verdict_only,
        fixers=fixers,
        direct=direct,
    )
    return outcome, (new_state if new_state is not None else demoted)


def _closure_one(
    row: dict[str, Any],
    *,
    children: list[dict[str, Any]],
    pick: Callable[[dict[str, Any]], list[dict[str, Any]]],
    submit: Callable[[dict[str, Any], dict[str, Any], int], str],
    now: float,
    allow_submit: bool = True,
    dry_run: bool = False,
    head_is_verdict_only: Callable[[dict, dict, str, str], bool] | None = None,
    fixers: list[str] | None = None,
    direct: Any = None,
) -> tuple[str, dict[str, Any] | None]:
    if direct is None or not_pushed(row):
        return _closure_core(
            row,
            children=children,
            pick=pick,
            submit=submit,
            now=now,
            allow_submit=allow_submit,
            dry_run=dry_run,
            head_is_verdict_only=head_is_verdict_only,
            fixers=fixers,
            direct=None,
        )
    absorbed = None if dry_run else absorb_direct(row, direct, now=now)
    if absorbed is not None:
        row = {**row, "result": {**result_of(row), "review_state": absorbed}}
    kids = [*(children or []), *doctor_review.virtual_children(row)]
    outcome, new_state = _closure_core(
        row,
        children=kids,
        pick=pick,
        submit=submit,
        now=now,
        allow_submit=allow_submit,
        dry_run=dry_run,
        head_is_verdict_only=head_is_verdict_only,
        fixers=fixers,
        direct=direct,
    )
    if absorbed is not None and outcome == "strong_review_backoff":
        outcome = "strong_review_failed"  # the attempt that just finished failed
    return outcome, (new_state if new_state is not None else absorbed)


def _release_codex(direct: Any, state: dict[str, Any], children: list[dict[str, Any]], *, dry_run: bool) -> None:
    """A delegated Codex review that finished gives its in-flight slot back (never in a dry run)."""
    sr = state.get(STRONG_REVIEW_KEY) if isinstance(state.get(STRONG_REVIEW_KEY), dict) else {}
    jid = str(sr.get("job_id") or "")
    if dry_run or not jid or not hasattr(direct, "codex_release") or sr.get("route") != review_queue.CODEX_ROUTE_ID:
        return
    child = _child_by_id(children, jid)
    if child is not None and not _in_flight(child):
        direct.codex_release(jid)


def _closure_core(
    row: dict[str, Any],
    *,
    children: list[dict[str, Any]],
    pick: Callable[[dict[str, Any]], list[dict[str, Any]]],
    submit: Callable[[dict[str, Any], dict[str, Any], int], str],
    now: float,
    allow_submit: bool = True,
    dry_run: bool = False,
    head_is_verdict_only: Callable[[dict, dict, str, str], bool] | None = None,
    fixers: list[str] | None = None,
    direct: Any = None,
) -> tuple[str, dict[str, Any] | None]:
    """The decision behind :func:`closure_one` (one row, one sweep).

    ``fixers`` are the models the grind recorded as having FIXED this row: a
    fixer's family never approves its own commit (the grind's rule), here too.

    ``submit(row, route, attempt) -> job id`` raises when nothing was
    submitted. A ``None`` state means "nothing to write"."""
    tip = dr.delivered_head(row)
    state = review_state_of(row)
    _release_codex(direct, state, children, dry_run=dry_run)
    if not_pushed(row):
        return "not_pushed", None
    readings = strong_readings(row, children, head_is_verdict_only=head_is_verdict_only)
    fixer_families = {_family(str(m)) for m in fixers or [] if m}
    fixer_families.discard("")
    if fixer_families:
        # Round-8 review: the grind's alternating-reviewer rule -- an approve
        # from a family that fixed this row never counts.
        readings = [
            r
            for r in readings
            if r.get("verdict") != "approve"
            or not (fixer_families & ({*(r.get("families") or [])} | {_family(str(r.get("ran_as") or ""))}))
        ]
    approve = strong_approve(readings)
    if approve is not None and not _counts_for_merge(row, str(approve.get("ran_as") or ""), author_of(row)):
        # Never record an approval the demotion would refuse next sweep (a
        # demote/approve oscillation): the merge-pass quorum's family ban is
        # wider than the doctor's in a few spellings.
        approve = None
    if approve is not None and review_policy.enabled() and review_policy.tier_of(row) == review_policy.CRITICAL:
        # Critical work needs two non-author strong families (one at the top floor): one strong approve is not yet
        # an approval, so the closure asks for another strong review; the tried route rotates to the back, so the
        # next pick is the other eligible family (operator 2026-11-09: DeepSeek + Gemini 4 Argon).
        approvers = [
            str(r.get("ran_as") or "")
            for r in readings
            if r.get("verdict") == "approve" and r.get("strong") and r.get("child_ok", True)
        ]
        if not review_policy.approvals_meet(
            approvers, review_policy.CRITICAL, family_of=_family, author_families=[_family(author_of(row))]
        ):
            approve = None
    sr = state.get(STRONG_REVIEW_KEY) if isinstance(state.get(STRONG_REVIEW_KEY), dict) else {}
    blocking = strong_request_changes(readings)
    if approve is not None and blocking is not None:
        if _ended(blocking) >= _ended(approve):
            # A strong request for changes NEWER than the newest strong approve
            # revokes it (round-4 review). An approve that came AFTER the
            # request stands: that is the grind's alternating-reviewer rule
            # (a later approve from another family after a request counts),
            # which this module does not re-litigate.
            approve = None
        else:
            blocking = None
    if approve is not None:
        recorded = (
            str(state.get("state") or "") == APPROVED_MERGEABLE
            and review_verdict.same_sha(str(state.get("reviewed_sha") or ""), tip)
            and str(state.get("reviewer_model") or "") == str(approve.get("ran_as") or "")
        )
        if recorded:
            return "strong_approved", None
        return "strong_approved", approved_review_state(row, approve, now=now)
    changes = blocking
    if changes is not None:
        # A newer, trusted strong objection revokes a grind GREEN too (round-11
        # review). The grind writes GREEN once per head (its durable green
        # marker), so it does not re-record it after this withdrawal.
        withdrawn = str(state.get("state") or "") == APPROVED_MERGEABLE
        if (
            not withdrawn
            and sr.get("state") == SR_REQUEST_CHANGES
            and review_verdict.same_sha(str(sr.get("head") or ""), tip)
        ):
            return "strong_request_changes", None
        new_sr = {
            **sr,
            "state": SR_REQUEST_CHANGES,
            "head": tip,
            "model": (changes.get("reviewers") or [""])[0],
            "family": (changes.get("families") or [""])[0],
            "job_id": changes.get("review_job_id"),
            "verdict_at": now,
        }
        out = {**state, STRONG_REVIEW_KEY: new_sr, "updated_at": now}
        if withdrawn:
            # The merge pass keys on ``state == approved_mergeable``: a row a
            # strong reviewer asked to change must not keep reading as mergeable.
            # ``approved`` is the legacy spelling the review queue reads as
            # "resolved": clear it too, so nothing keeps treating the row as approved.
            out.update(
                {"state": "changes_requested", "approved_mergeable": None, "approved": None, "reviewer_model": None}
            )
        return "strong_request_changes", out
    # A record for another head is history: a new head starts a new closure.
    if sr and not review_verdict.same_sha(str(sr.get("head") or ""), tip):
        # ...but a stuck child it abandoned is still stuck: keep that list.
        sr = {"abandoned": list(sr.get("abandoned") or [])} if sr.get("abandoned") else {}
    tried = [t for t in (sr.get("tried") or []) if isinstance(t, dict)]
    attempt = int(sr.get("attempt") or 0)
    # A record left by the OLD Hive-job closure (no ``mode``) does not hold a
    # doctor-owned review: its backoff, its spent attempts and its pending job
    # measured worker substitution, not this head (live 2026-11-02: rows sat in
    # a 6 h cooldown after three substituted jobs). Its job, if it still
    # finishes, is read like any review child.
    legacy = direct is not None and bool(sr) and not sr.get("mode")
    if legacy:
        attempt = 0
        # Worker substitution, not the reviewer: never burns a family.
        tried = [{**t, "legacy": True} for t in tried]
        if sr.get("state") == SR_REQUESTED and sr.get("job_id"):
            sr = {**sr, "abandoned": [*list(sr.get("abandoned") or []), str(sr["job_id"])]}
        sr = {**sr, "state": SR_FAILED if sr.get("state") == SR_REQUESTED else sr.get("state"), "next_attempt_at": None}
    if sr.get("state") == SR_TOO_LARGE:
        if too_large_is_current(sr):
            return "too_large", None
        # Refused by an older diff plan (part B, 2026-11-02: the chunked plan
        # reviews what the whole-file plan could not): planned again, once --
        # the new refusal is stamped with the current plan version.
        sr = {"abandoned": list(sr.get("abandoned") or [])} if sr.get("abandoned") else {}
        tried, attempt = [], 0
    pending = str(sr.get("job_id") or "") if sr.get("state") == SR_REQUESTED else ""
    if pending and sr.get("mode") == MODE_DIRECT:
        # A doctor-owned review still running (``absorb_direct`` folds it in when done).
        return "awaiting_strong_review", None
    if pending:
        child = _child_by_id(children, pending)
        requested_at = float(sr.get("requested_at") or sr.get("at") or now)
        if _in_flight(child) and now - requested_at < CLOSURE_REVIEW_TIMEOUT_SEC:
            return "awaiting_strong_review", None
        if child is None and now - requested_at < 120.0:
            # The listing can lag the submit by a sweep: not yet a failure.
            return "awaiting_strong_review", None
        # Terminal (or timed out / purged) with no strong verdict on the head:
        # the reviewer failed. Never an approval; the next family is tried.
        failure = _review_failure(child) if child is not None else "review_missing"
        if _in_flight(child):
            failure = "review_timeout"
        how, detail = failure_class(child, requested=str(sr.get("model") or ""), timed_out=_in_flight(child))
        tried.append(
            {
                "model_id": sr.get("model"),
                "family": sr.get("family"),
                "failure": failure,
                "how": how,
                "ran_as": executed_by(child) if isinstance(child, dict) else "",
                "detail": detail,
                "at": now,
                "job_id": pending,
            }
        )
        failures = sum(1 for t in tried if t.get("failure"))
        cooldown = bool(CLOSURE_COOLDOWN_AFTER) and failures == CLOSURE_COOLDOWN_AFTER
        abandoned = (
            [*list(sr.get("abandoned") or []), pending] if _in_flight(child) else list(sr.get("abandoned") or [])
        )
        new_sr = {
            **sr,
            "abandoned": abandoned,
            "state": SR_FAILED,
            "job_id": None,
            "tried": tried,
            "burned": burned_families({**sr, "tried": tried}),
            "last_failure": failure,
            "next_attempt_at": now + (CLOSURE_COOLDOWN_SEC if cooldown else backoff(attempt)),
            "cooldown": cooldown,
            "updated_at": now,
        }
        return "strong_review_failed", {**state, STRONG_REVIEW_KEY: new_sr, "updated_at": now}
    # Another review of this row is already running (the review queue's, or a
    # grind review): one reviewer at a time, never a duplicate.
    # A strong review the closure already timed out and failed over is not a
    # running review any more (round-4 review: a stuck child must never block
    # its own failover).
    abandoned = {str(j) for j in (sr.get("abandoned") or []) if j}
    if any(
        _in_flight(c)
        and str(c.get("id") or "") not in abandoned
        # A doctor-owned review is not a Hive job and does not compete with a
        # queued Hive REVIEW (live: those queue behind coding work for hours);
        # a fix or verify of the head in flight still makes any review stale.
        and not (direct is not None and str(c.get("kind") or "").startswith("review:"))
        for c in children or []
    ):
        return "review_in_flight", None
    if direct is None and review_queue_owns(row):
        # The review queue still has attempts for this row (it picks strong
        # reviewers first): closing it in parallel would only duplicate the
        # review. Its weak approve, or its spent attempts, hand the row over.
        return "review_queue_owns", None
    failed = failed_routes(sr) if direct is not None and sr.get("mode") == MODE_DIRECT else {}
    # The per-head ledger: a family that answered unsatisfactorily on this head
    # is never asked again on it (operator 2026-11-03), whatever the mode.
    # A legacy Hive-job record measured worker substitution, not the reviewer:
    # its tried[] never burns a family.
    burned = burned_families({**sr, "tried": tried}) if direct is not None and LADDER_ADVANCE else {}
    plan = None

    def _plan():
        return direct.plan(
            row,
            author=author_of(row),
            fixers=fixers,
            now=now,
            budget_ok=direct.spent_today(now)
            < (direct.daily_budget() if hasattr(direct, "daily_budget") else doctor_review.DAILY_BUDGET_USD),
            **({"failed": failed} if failed else {}),
            **({"burned": burned} if burned else {}),
        )

    def _spent(p) -> bool:
        """Every eligible family failed once on this head: nothing untried is
        eligible, waiting for a slot, due a probe or behind an open breaker.
        Only with a ledger (``burned``); a record without one keeps the old
        attempt bound."""
        return bool(burned) and not (p.routes or p.waiting or p.busy or p.probe_due or p.breaker_open)

    def _untried(p) -> bool:
        return any(str(r.get("id") or "") not in failed for r in p.routes)

    next_at = sr.get("next_attempt_at")
    in_backoff = isinstance(next_at, (int, float)) and bool(next_at) and float(next_at) > now
    if burned and in_backoff and str(sr.get("last_failure") or "") in _NOT_ROUTE_FAILURES:
        # The diff, the head or the budget failed, not a reviewer: no family moves.
        return "strong_review_backoff", None
    if burned:
        # The per-head ledger (operator 2026-11-03) decides alone: a burned
        # family is never planned, so whatever the plan still offers is
        # untried and goes now (backoff and attempt cap were bounds on
        # re-asking one route). Exhausted only when every eligible family
        # failed; an untried family that is busy or due a probe waits, one
        # that is only breaker- or quota-walled parks as
        # all_reviewers_unavailable -- both in the shared path below.
        plan = _plan()
        if _spent(plan):
            return "strong_review_exhausted", None
    elif in_backoff:
        if not (LADDER_ADVANCE and failed and str(sr.get("last_failure") or "") not in _NOT_ROUTE_FAILURES):
            return "strong_review_backoff", None
        plan = _plan()
        if not _untried(plan):
            return "strong_review_backoff", None
        # The backoff was earned by the route(s) that failed on this head; the
        # next eligible family has not failed here and is asked now.
    if not burned and attempt >= CLOSURE_MAX_ATTEMPTS:
        # Without a ledger (no family burned yet, or LADDER_ADVANCE off) the
        # old bound holds: cap, then a few attempts on untried routes only.
        if not (LADDER_ADVANCE and failed and attempt < CLOSURE_MAX_ATTEMPTS + LADDER_EXTRA_ATTEMPTS):
            return "strong_review_exhausted", None
        plan = plan or _plan()
        if not _untried(plan):
            return "strong_review_exhausted", None
        # Past the cap only an untried family may be asked (never a failed route again).
        plan.routes = [r for r in plan.routes if str(r.get("id") or "") not in failed]
        plan.busy = [r for r in plan.busy if str(r.get("id") or "") not in failed]
    mode = None
    codex_rung = False
    if direct is not None:
        plan = plan or _plan()
        direct.plans[str(row.get("id") or "")] = plan
        direct.start_probes(plan, dry_run=dry_run)
        if plan.routes:
            if dry_run:
                return "would_direct_review", None
            if not allow_submit or not direct.can_start():
                return "strong_review_capped", None
            # ENQUEUED: the dispatcher starts it as soon as a slot of its
            # ladder frees (between sweeps too); the ticket reads ``running``
            # until it is done, so the absorb below waits for it.
            tid = direct.start(row, plan, now=now)
            if not tid:
                return "strong_review_capped", None
            first = plan.routes[0]
            new_sr = {
                "abandoned": list(sr.get("abandoned") or []),
                "mode": MODE_DIRECT,
                "state": SR_REQUESTED,
                "head": tip,
                "job_id": tid,
                "model": first["model"],
                "family": first["family"],
                "route": first["id"],
                "ladder": [r["id"] for r in plan.routes],
                "attempt": attempt + 1,
                "max_attempts": CLOSURE_MAX_ATTEMPTS,
                "tried": tried,
                "burned": burned_families({**sr, "tried": tried}),
                "requested_at": now,
                "next_attempt_at": None,
                "updated_at": now,
            }
            return "direct_review_started", {**state, STRONG_REVIEW_KEY: new_sr, "updated_at": now}
        if plan.waiting:
            return "direct_review_waiting", None
        if plan.configured or plan.skipped:
            # Codex (its confined Hive route) is the last-resort rung when the
            # roster offers it; otherwise park, never spin, never self-review.
            # Never Codex again on a head it already answered unsatisfactorily.
            codex = [
                r for r in strong_routes(row, pick, tried) if r.get("family") == "openai" and "openai" not in burned
            ]
            skipped = list(plan.skipped)
            if codex and hasattr(direct, "codex_gate"):
                # Codex is the operator's plan: a gated last resort (switch,
                # high-risk or every other route open, daily and in-flight caps,
                # luna unless the row carries the operator's marker).
                ok, why = direct.codex_gate(row, plan, author=author_of(row), now=now)
                if ok:
                    codex = [{**codex[0], "model_id": direct.codex_model(row)}]
                    codex_rung = True
                else:
                    skipped.append((str(codex[0].get("id") or "codex"), why))
                    codex = []
            if not codex and _spent(plan):
                return "strong_review_exhausted", None
            if not codex:
                parked = {"routes": dict(skipped), "next_attempt_at": plan.earliest_reset}
                if sr.get("unavailable") == parked and review_verdict.same_sha(str(sr.get("head") or ""), tip):
                    return "all_reviewers_unavailable", None
                new_sr = {**sr, "head": tip, "unavailable": parked, "updated_at": now}
                return "all_reviewers_unavailable", {**state, STRONG_REVIEW_KEY: new_sr, "updated_at": now}
            routes = codex
        else:
            routes = strong_routes(row, pick, tried)
            if hasattr(direct, "codex_gate") and any(r.get("family") == "openai" for r in routes):
                # The same Codex gate when the doctor has no strong route of its own.
                ok, _why = direct.codex_gate(row, plan, author=author_of(row), now=now)
                if ok:
                    routes = [
                        {**r, "model_id": direct.codex_model(row)} if r.get("family") == "openai" else r for r in routes
                    ]
                    codex_rung = routes[0].get("family") == "openai"
                else:
                    routes = [r for r in routes if r.get("family") != "openai"]
        mode = MODE_DELEGATED
    else:
        routes = strong_routes(row, pick, tried)
    if not routes:
        return "no_strong_reviewer", None
    if dry_run:
        return "would_submit_strong_review", None
    if not allow_submit:
        return "strong_review_capped", None
    route = routes[0]
    try:
        job_id = submit(row, route, attempt + 1)
    except Exception as exc:  # noqa: BLE001 -- a failed submit is retried next sweep
        log.warning("closure: strong review submit failed for %s: %s", str(row.get("id"))[:12], exc)
        return "strong_review_submit_failed", None
    model = str(route.get("model_id") or route.get("id") or "")
    if codex_rung:
        direct.codex_note(job_id, str(row.get("id") or ""), now)
    new_sr = {
        "abandoned": list(sr.get("abandoned") or []),
        "state": SR_REQUESTED,
        "head": tip,
        "job_id": job_id,
        "model": model,
        "family": route.get("family") or _family(model),
        "route": route.get("id"),
        "attempt": attempt + 1,
        "max_attempts": CLOSURE_MAX_ATTEMPTS,
        "tried": tried,
        "burned": burned_families({**sr, "tried": tried}),
        "requested_at": now,
        "next_attempt_at": None,
        "updated_at": now,
    }
    if mode:
        new_sr["mode"] = mode
    return "strong_review_requested", {**state, STRONG_REVIEW_KEY: new_sr, "updated_at": now}


_RATE_LIMIT_RE = re.compile(r"\b429\b|usage limit|rate[-_ ]?limit|quota", re.IGNORECASE)
_UNAVAILABLE_RE = re.compile(r"\b50[234]\b|service unavailable|overloaded|bad gateway", re.IGNORECASE)


def failure_class(child: dict[str, Any] | None, *, requested: str, timed_out: bool = False) -> tuple[str, str]:
    """``(how, detail)``: HOW a strong review failed, for the operator (gap 2, live 2026-11-02).

    Live: the doctor asked for ``muse-spark-1.3``, a MiniMax-M3 worker claimed
    the job and its pinned cerberus reviewer ran it; the row only said
    ``loop_unresolved``. ``substituted`` (the bus ran another family than the
    one requested) is checked first: it is the cause, the rest are symptoms."""
    if child is None:
        return "review_missing", "the review job is gone from the bus (purged before it finished)"
    if timed_out:
        return "timeout", f"still {child.get('status')} after {int(CLOSURE_REVIEW_TIMEOUT_SEC)}s"
    ran = executed_by(child)
    if ran and requested and _family(ran) != _family(requested):
        return "substituted", f"requested {requested}, ran as {ran}"
    res = result_of(child)
    text = " ".join(
        str(res.get(k) or "") for k in ("failure_reason", "error", "loop_teardown", "review_overreach", "tail")
    )
    if "review_unprovable" in text or "could not be resolved" in text:
        return "branch_unresolvable", "the review workspace could not resolve the author branch (deleted?)"
    if _RATE_LIMIT_RE.search(text):
        return "rate_limited", "the provider answered a quota or rate limit"
    if _UNAVAILABLE_RE.search(text):
        return "provider_unavailable", "the provider answered 5xx / unavailable"
    if "prose" in text.lower():
        return "prose_only", "the reviewer returned prose, no structured verdict"
    status = str(child.get("status") or "")
    if status in ("failed", "cancelled", "dead-letter"):
        return f"review_{status.replace('-', '_')}", (str(res.get("failure_reason") or "") or status)[:80]
    if not review_queue.has_structured_verdict(res.get("review_evidence") or res):
        return "empty", "no structured verdict in the result"
    return "not_on_head", "the verdict names another head"


def tried_summary(tried: list[dict[str, Any]], limit: int = 6) -> str:
    """``family/model: how[->ran_as]; ...`` for the newest ``limit`` failed attempts.

    The NEWEST failure also carries its detail (part E, 2026-11-02: rows read
    ``meta/muse-spark-1.3: truncated`` five times and nobody could see that the
    reply hit its token cap, ``finish_reason=length``)."""
    failed = [t for t in tried or [] if isinstance(t, dict) and t.get("failure")][-limit:]
    parts = []
    for index, t in enumerate(failed):
        how = str(t.get("how") or t.get("failure") or "failed")
        ran = str(t.get("ran_as") or "")
        detail = str(t.get("detail") or "").strip()
        parts.append(
            f"{t.get('family') or '?'}/{t.get('model_id') or '?'}: {how}"
            + (f"->{ran}" if how == "substituted" and ran else "")
            + (f" ({detail[:120]})" if detail and index == len(failed) - 1 else "")
        )
    return "; ".join(parts)


def _review_failure(child: dict[str, Any]) -> str:
    """Why a finished review child is not a verdict (always a failure word)."""
    res = result_of(child)
    for key in ("failure_reason", "loop_teardown"):
        text = str(res.get(key) or "").strip()
        if text:
            return text[:80]
    status = str(child.get("status") or "")
    if status in ("failed", "cancelled", "dead-letter"):
        return f"review_{status.replace('-', '_')}"
    if not review_queue.has_structured_verdict(res.get("review_evidence") or res):
        return "review_no_structured_verdict"
    return "review_not_on_head"


# ── Merge-ready marker ──────────────────────────────────────────────────────


def gates_status(state: dict[str, Any]) -> str:
    """``passed`` | ``failed`` | ``not_run`` for the merged-tree gates recorded on the row."""
    gates = state.get("gates")
    if not isinstance(gates, dict) or not gates:
        return "not_run"
    names = ("suite", "import_preflight")
    if any(isinstance(gates.get(n), dict) and gates[n].get("clean") is False for n in names):
        return "failed"
    if all(isinstance(gates.get(n), dict) and gates[n].get("clean") is True for n in names):
        return "passed"
    return "not_run"


def merge_ready_for(row: dict[str, Any], *, now: float) -> dict[str, Any] | None:
    """``result.merge_ready`` for the row, or None when it is not merge-ready.

    Ready: a STRONG reviewer approved the exact delivered head (recorded as
    ``approved_mergeable`` with a strong ``reviewer_model`` or a strong name in
    the approved reviewers), and the merged-tree gates passed or have not run
    (the merge pass runs them on a build host). Never for a lane-B row."""
    if is_lane_b(row) or str(row.get("status") or "") != "needs-review" or is_report(row) or not_pushed(row):
        return None
    tip = dr.delivered_head(row)
    state = review_state_of(row)
    if not tip or str(state.get("state") or "") != APPROVED_MERGEABLE:
        return None
    approved = state.get("approved_mergeable") if isinstance(state.get("approved_mergeable"), dict) else {}
    if not review_verdict.same_sha(str(approved.get("head_sha") or ""), tip):
        return None
    reviewers = [str(m) for m in approved.get("reviewers") or [] if m]
    if state.get("reviewer_model") and str(state["reviewer_model"]) not in reviewers:
        reviewers.insert(0, str(state["reviewer_model"]))
    strong = [m for m in reviewers if dr.is_strong_reviewer(m, job=row)]
    if not strong:
        return None
    author_family = _family(author_of(row))
    if author_family and all(_family(m) == author_family for m in strong):
        return None
    if review_policy.enabled() and not review_policy.approvals_meet(
        strong, review_policy.tier_of(row), family_of=_family, author_families=[author_family]
    ):
        # critical work needs two distinct non-author families (one at the top floor); one strong approve is
        # not enough (operator 2026-11-09, Astra tiers)
        return None
    gates = gates_status(state)
    if gates == "failed":
        return None
    # The row's own base is the target when it is a real line (a release or
    # kernel-build branch such as kb/amd64-74-...); a base that is another
    # row's WORK branch (hv/, sonnet/, ...) is intermediate, and the repo's
    # integration target is where the work really lands (retarget).
    base = str(row.get("base_branch") or "").strip()
    target = base if base and not dr.is_work_branch(base) else (dr.integration_target(row) or "")
    if not target:
        return None
    return {
        "head": tip,
        "target": target,
        "base_branch": str(row.get("base_branch") or ""),
        "retarget": bool(row.get("base_branch")) and str(row.get("base_branch")) != target,
        "reviewers": strong,
        "gates": gates,
        "at": now,
    }


def same_merge_ready(left: Any, right: Any) -> bool:
    if not isinstance(left, dict) or not isinstance(right, dict):
        return left == right
    keys = ("head", "target", "reviewers", "gates", "retarget")
    return all(left.get(k) == right.get(k) for k in keys)


# ── Finished reports nobody waits on ────────────────────────────────────────


def superseded_child_reason(child: dict[str, Any], parent: dict[str, Any] | None) -> str:
    """Why a finished REVIEW child of a LIVE parent can be settled ('' when it cannot).

    The parent is not waiting on it (it is not the parent's current
    ``review_job_id`` nor its pending strong review) AND the child carries no
    structured verdict, or the parent already consumed it. A child with an
    unconsumed verdict is never settled here: it may still be adopted."""
    if not isinstance(parent, dict) or not str(child.get("kind") or "").startswith("review:"):
        return ""
    if str(child.get("status") or "") not in ("needs-review", "failed"):
        return ""
    if is_lane_b(child) or is_lane_b(parent):
        return ""
    if is_report(parent):
        # A review of a review: the ordinary review-of-review handling owns it
        # (the parent carries its own commits and never waits on a report).
        return ""
    cid = str(child.get("id") or "")
    pstate = review_state_of(parent)
    sr = pstate.get(STRONG_REVIEW_KEY) if isinstance(pstate.get(STRONG_REVIEW_KEY), dict) else {}
    consumed = str(pstate.get("consumed_auto_review_job_id") or "")
    auto = str(result_of(parent).get("auto_review_job_id") or "")
    waiting = {str(pstate.get("review_job_id") or ""), str(sr.get("job_id") or "")}
    if auto and auto != consumed:
        waiting.add(auto)  # the bus's own review, not yet adopted: the parent may still read it
    waiting.discard("")
    if cid in waiting:
        return ""
    if str(parent.get("status") or "") in ("queued", "offered", "claimed", "running"):
        # The parent is being worked on. A review child that FAILED with no
        # structured verdict (live 2026-11-03: f3566d43 "cancel not confirmed",
        # deed78a0 ENOSPC clone) carries nothing the parent could adopt, and
        # the parent's next head gets its own review: settled, record kept.
        if (
            SETTLE_FAILED_REPORTS
            and str(child.get("status") or "") == "failed"
            and not dr._child_result_terminal(child)
        ):
            why = str(result_of(child).get("error") or result_of(child).get("failure_reason") or "no verdict")
            return (
                f"finished_child: review {cid} failed without a structured verdict ({why[:120]}) while its "
                f"parent {parent.get('id')} is being reworked; record kept, no approval implied"
            )
        return ""  # leave the rest of a parent's reports alone while it is worked on
    if cid == consumed:
        return f"finished_child: review {cid} was already consumed by its parent {parent.get('id')}; record kept"
    if cid in recorded_review_ids(parent):
        return f"finished_child: review {cid} is recorded on its parent {parent.get('id')} (tried); record kept"
    if dr._child_result_terminal(child):
        return ""
    return (
        f"finished_child: review {cid} ended without a structured verdict and its parent "
        f"{parent.get('id')} is no longer waiting on it; record kept, no approval implied"
    )


def recorded_review_ids(parent: dict[str, Any]) -> set[str]:
    """Review job ids the parent's review state already RECORDED (``tried`` of the closure and the queue)."""
    pstate = review_state_of(parent)
    sr = pstate.get(STRONG_REVIEW_KEY) if isinstance(pstate.get(STRONG_REVIEW_KEY), dict) else {}
    out = set()
    for holder in (pstate.get("tried"), sr.get("tried")):
        for entry in holder or []:
            if isinstance(entry, dict) and entry.get("job_id"):
                out.add(str(entry["job_id"]))
    return out


def recorded_verify_reason(row: dict[str, Any], state: Any) -> tuple[str, dict[str, Any]]:
    """Why a finished verify row can be settled, and the result fields it is settled on ('' when it cannot).

    Its answer is already the doctor's durable gate record for (repo, base,
    tip), written from THIS job: nothing reads the row any more (the gate
    provider reads the record first)."""
    if not dr.is_verify_kind(row) or str(row.get("status") or "") not in ("needs-review", "failed"):
        return "", {}
    res = result_of(row)
    if str(res.get("summary") or "").strip() in ("base run incomplete", "no suite known"):
        return "", {}  # the author gap's own verify settles (one re-ask for an incomplete base run)
    repo = str(res.get("repo") or row.get("repo") or "")
    base = dr.verify_job_base(row) or str(res.get("base") or "")
    tip = str(res.get("tip") or "")
    record = dr.gate_record(state, repo=repo, base=base, tip=tip) if repo and base and tip else None
    if not isinstance(record, dict):
        return "", {}
    raw = state.value(dr.gate_record_key(repo, base, tip), None) if hasattr(state, "value") else None
    if not isinstance(raw, dict) or str(raw.get("job_id") or "") != str(row.get("id") or ""):
        return "", {}  # recorded from another verify job: this one may still be the one read
    # The compare-and-set is the status guard too (Codex round 3): a
    # needs-review/failed row goes back to work only through a requeue, and
    # every requeue path clears ``result`` (admin reclassify/requeue archive it,
    # the reaper and the claimant release set ``result=NULL``), so a row that
    # was requeued or claimed since the listing no longer carries this
    # verifier record and the cancel is refused as a conflict.
    expected = {
        "tip": res.get("tip"),
        "summary": res.get("summary"),
        "runner": res.get("runner"),
        "job_id": res.get("job_id"),
    }
    return (
        f"verify_recorded: gates of {tip[:12]} on {base} recorded from this job "
        f"({str(res.get('summary') or '?')[:120]}); record kept",
        expected,
    )


def stale_triage_reason(row: dict[str, Any], sample: dict[str, Any] | None, *, found: bool, now: float) -> str:
    """Why an auto-triage report can be settled ('' when it cannot).

    The doctor's own ``HIVE AUTO-TRIAGE`` report escalates a failure cluster
    to a human. Once the sampled failed job has itself left ``failed`` (or was
    purged) and the report is old, nobody acts on it any more."""
    if not str(row.get("kind") or "").startswith("triage:") or row.get("parent_job_id"):
        return ""
    if str(row.get("status") or "") not in ("needs-review", "failed"):
        return ""
    started = row_started_at(row)
    if started is None or now - started < TRIAGE_REPORT_SETTLE_AGE_SEC:
        return ""
    sample_id = triage_sample_id(row)
    if not sample_id or not found:
        return ""
    if sample is None:
        return f"triage_report: sampled failure {sample_id} was purged; report settled, record kept"
    status = str(sample.get("status") or "")
    if status in ("failed", "dead-letter"):
        return ""
    return f"triage_report: sampled failure {sample_id} is now {status}; report settled, record kept"


def triage_sample_id(row: dict[str, Any]) -> str:
    """The failed job a triage report names ('' when it names none or more than one distinct one).

    The sampled failure is what decides whether the report is settled: a description with two different
    ``Sample failed job id:`` lines (a quoted earlier report, a second sample) is ambiguous, so it is unreadable and
    the report is kept, never settled on the first id found.
    """
    found = _SAMPLE_RE.findall(str(row.get("description") or ""))
    return found[0] if len({m.lower() for m in found}) == 1 else ""


def settle_reports(
    rows: list[dict[str, Any]],
    *,
    state: Any,
    reclassify: Callable[[str, str, str, bool, str], tuple[int, Any]],
    job_lookup: Callable[[str], dict | None],
    now: float,
    dry_run: bool = False,
    max_per_sweep: int | None = None,
    cancel_with_fields: Callable[..., tuple[int, Any]] | None = None,
) -> dict[str, Any]:
    """Settle finished review children, recorded verify rows and stale auto-triage reports (capped, idempotent).

    A verify row is settled only through ``cancel_with_fields`` (one
    compare-and-set on the result it was read from), never by a bare move."""
    cap = dr.MAX_REMEDIATIONS_PER_SWEEP if max_per_sweep is None else int(max_per_sweep)
    summary: dict[str, Any] = {"scanned": 0, "settled": 0, "would_settle": 0, "errors": 0, "reasons": {}}
    if not dr.REMEDIATE_ENABLED:
        summary["refused"] = "HIVE_DOCTOR_REMEDIATE=0"
        return summary
    if not dr.state_durable(state):
        summary["refused"] = dr.DURABLE_STATE_UNAVAILABLE
        return summary
    lookups: dict[str, tuple[dict | None, bool]] = {}

    def lookup(jid: str) -> tuple[dict | None, bool]:
        if jid not in lookups:
            try:
                lookups[jid] = (job_lookup(jid), True)
            except Exception:  # noqa: BLE001 -- unreadable is never "gone"
                lookups[jid] = (None, False)
        return lookups[jid]

    for row in rows or []:
        if not isinstance(row, dict):
            continue
        jid = str(row.get("id") or "")
        kind = str(row.get("kind") or "")
        if not jid or not kind.startswith(("review:", "triage:", "verify:")) or is_lane_b(row):
            continue
        if kind.startswith("verify:") and (cancel_with_fields is None or not SETTLE_RECORDED_VERIFY):
            continue
        summary["scanned"] += 1
        reason = ""
        expected: dict[str, Any] = {}
        try:
            if kind.startswith("verify:"):
                reason, expected = recorded_verify_reason(row, state)
            elif kind.startswith("review:") and row.get("parent_job_id"):
                parent, known = lookup(str(row["parent_job_id"]))
                if known and isinstance(parent, dict):
                    reason = superseded_child_reason(row, parent)
            elif kind.startswith("triage:"):
                sample_id = triage_sample_id(row)
                if sample_id:
                    sample, known = lookup(sample_id)
                    reason = stale_triage_reason(row, sample, found=known, now=now)
        except Exception as exc:  # noqa: BLE001 -- one row never stops the pass
            summary["errors"] += 1
            log.warning("closure: report settle failed for %s: %s", jid[:12], exc)
            continue
        if not reason:
            continue
        key = f"{dr._KEY_MARK}:report_settled:{jid}"
        if dr._marked_within(state, key, dr.MARK_TTL_SEC, now):
            continue
        if dry_run or dr.DRY_RUN:
            summary["would_settle"] += 1
            continue
        if summary["settled"] >= cap:
            summary["deferred"] = summary.get("deferred", 0) + 1
            continue
        if expected and cancel_with_fields is not None:
            code, resp = cancel_with_fields(
                jid, {"settled_evidence": {"reason": reason, "at": now}}, "report_settled", expected
            )
        else:
            code, resp = reclassify(jid, "cancelled", reason, False, "")
        if code not in (200, 201, 204) or not isinstance(resp, dict) or jid not in (resp.get("ok") or []):
            summary["errors"] += 1
            continue
        state.set_value(key, {"at": now, "reason": reason}, ttl=dr.MARK_TTL_SEC)
        summary["settled"] += 1
        word = reason.split(":", 1)[0]
        summary["reasons"][word] = summary["reasons"].get(word, 0) + 1
        log.info("closure: settled %s: %s", jid[:12], reason)
    return summary


# ── doctor_next ─────────────────────────────────────────────────────────────


def next_step(reason: str, action: str, owner: str) -> dict[str, str]:
    assert owner in OWNERS, owner
    return {"reason": reason, "action": action, "owner": owner}


#: The merge pass's escalation word (fleet-ops c702c29): the text after it is the decision.
MERGE_PASS_DECISION_MARK = "decision:"
#: ``0``: a merge_ready row always reads ``waiting on the merge pass`` (the old rule).
MERGE_PASS_BLOCKS_SURFACE = os.environ.get("HIVE_DOCTOR_MERGE_PASS_BLOCKS", "1").strip().lower() not in (
    "0",
    "false",
    "no",
    "off",
)


def merge_pass_blocker_class(decision: Any) -> str:
    """The CLASS of what the merge pass is blocked on ('' when it is not blocked).

    ``environment`` (the build host or the base tree: "build host environment",
    "command not found", "base suite could not run", a full disk),
    ``configuration`` ("configuration error"), ``conflict``, ``build``,
    ``tests``, ``other``. A wording change inside a class is not a new cause."""
    if not isinstance(decision, dict):
        return ""
    word = str(decision.get("decision") or "").strip().lower()
    esc = decision.get("escalation") if isinstance(decision.get("escalation"), dict) else {}
    if word not in ("blocked", "needs_human") and not decision.get("needs_human") and not esc:
        return ""
    text = " ".join(
        str(x)
        for x in [
            *(decision.get("reasons") or []),
            decision.get("reason"),
            esc.get("blocker"),
            decision.get("next_action"),
        ]
        if x
    ).lower()
    if "configuration error" in text:
        return "configuration"
    if re.search(
        r"build host environment|command not found|base suite could not run|could not run|no space left|"
        r"error during collection|exit 127",
        text,
    ):
        return "environment"
    if "conflict" in text:
        return "conflict"
    if re.search(r"did not compile|build error|does not build", text):
        return "build"
    if re.search(r"fail", text):
        return "tests"
    return "other"


def merge_pass_block(row: dict[str, Any], head: str) -> dict[str, str] | None:
    """The merge pass's recorded escalation for ``head`` as a doctor_next, or None.

    Only a decision about THIS head counts (an older head's block is history).
    The decision line is the pass's ``operator: decision: ...`` text when it
    wrote one, else its next_action and first reason."""
    decision = result_of(row).get("merge_pass")
    cls = merge_pass_blocker_class(decision)
    if not cls:
        return None
    sha = str(decision.get("sha") or "")
    if sha and head and not review_verdict.same_sha(sha, head):
        return None
    action = str(decision.get("next_action") or "")
    reasons = [str(r) for r in decision.get("reasons") or [] if r]
    if MERGE_PASS_DECISION_MARK in action:
        line = action.split(MERGE_PASS_DECISION_MARK, 1)[1].strip()
    else:
        line = "; ".join(x for x in (action.split(":", 1)[-1].strip(), *reasons[:1]) if x)
    owner = str(decision.get("owner") or "")
    owner = owner if owner in (OWNER_OPERATOR, OWNER_ORCHESTRATOR) else OWNER_OPERATOR
    return next_step(
        f"merge_pass_blocked_{cls}",
        f"merge pass blocked {str(head)[:12]} ({cls}); {MERGE_PASS_DECISION_MARK} {line}"[:400],
        owner,
    )


def doctor_next_for(row: dict[str, Any], ctx: dict[str, Any] | None = None) -> dict[str, str] | None:
    """The machine-readable reason a row is not moving and who moves it next.

    ``ctx`` carries what this sweep learned about the row: ``obsolete``
    (the obsolete-delivery verdict), ``closure`` (the strong-review outcome),
    ``merge_ready``. None for a lane-B row (its owner-wait stays as is)."""
    ctx = ctx or {}
    if is_lane_b(row):
        return None
    status = str(row.get("status") or "")
    kind = str(row.get("kind") or "")
    state = review_state_of(row)
    if ctx.get("merge_ready"):
        mr = ctx["merge_ready"]
        # fleet-ops c702c29: a pass that recorded blocked / needs_human /
        # an operator decision for this head is a human's decision, not a wait.
        blocked = merge_pass_block(row, str(mr.get("head") or "")) if MERGE_PASS_BLOCKS_SURFACE else None
        if blocked is not None:
            return blocked
        return next_step(
            "merge_ready",
            f"merge pass merges {str(mr.get('head'))[:12]} into {mr.get('target')}"
            + (f" (retarget from {mr.get('base_branch')})" if mr.get("retarget") else ""),
            OWNER_MERGE_PASS,
        )
    auto = ctx.get("autonomy_next")
    if isinstance(auto, dict) and auto.get("owner") in OWNERS:
        return next_step(str(auto.get("reason") or "autonomy"), str(auto.get("action") or ""), str(auto["owner"]))
    obsolete = ctx.get("obsolete") or {}
    if obsolete.get("status") == dr.CAPPED and obsolete.get("outcome") == dr.OBSOLETE_EMPTY:
        return next_step("nothing_delivered", "author reran only WIP-preserve commits; owner must rerun", OWNER_AUTHOR)
    if obsolete.get("status") in (dr.DEFERRED, dr.DRY_WOULD_APPLY):
        return next_step(
            f"obsolete_{obsolete.get('outcome')}", obsolete.get("reason") or "settle next sweep", OWNER_DOCTOR
        )
    if kind.startswith("triage:"):
        return next_step(
            "triage_report", "auto-triage escalation: settles when its sampled failure settles", OWNER_OPERATOR
        )
    if kind.startswith(("review:", "verify:")):
        return next_step(
            "report_row",
            f"report for {str(row.get('parent_job_id') or '-')[:13]}: settles with its parent",
            OWNER_DOCTOR,
        )
    if dr.is_empty_delivery(row):
        spent = int(ctx.get("empty_requeues") or 0)
        if spent >= dr.MAX_AUTO_REMEDIATIONS:
            res = result_of(row)
            fin = res.get("finalizer") if isinstance(res.get("finalizer"), dict) else {}
            why = fin.get("status") or res.get("failure_reason") or "no commits"
            return next_step(
                "empty_delivery_exhausted",
                f"author delivered nothing after {spent} requeue(s) (last: {why}); operator reruns or reshapes the task",
                OWNER_OPERATOR,
            )
        return next_step(
            "empty_delivery",
            f"author delivered nothing: the doctor requeues it ({spent}/{dr.MAX_AUTO_REMEDIATIONS})",
            OWNER_DOCTOR,
        )
    if status == "failed":
        return next_step("failed", "remediation sweep classifies and requeues or escalates", OWNER_DOCTOR)
    # INBOX candidate 2: an approve of a head the review job itself pushed is one
    # fast-forward from merge_ready, and a person confirms it. Name exactly which
    # confirmation is missing instead of "a human must confirm the branch tip":
    # adoption is still a human step, so the owner is the operator either way.
    advance = doctor_advance.facts_from_row(
        row,
        branch_tip=str(ctx.get("advance_branch_tip") or ""),
        pushed_head=str(ctx.get("advance_pushed_head") or ""),
        descendant=ctx.get("advance_descendant"),
        changed_files=(tuple(ctx["advance_changed_files"]) if ctx.get("advance_changed_files") is not None else None),
    )
    if advance is not None:
        _advance_action, advance_reason = doctor_advance.decide(advance)
        return next_step("review_advanced_branch", advance_reason, OWNER_OPERATOR)
    closure = str(ctx.get("closure") or "")
    if closure == "not_pushed" or not_pushed(row):
        fin = result_of(row).get("finalizer")
        why = fin.get("status") if isinstance(fin, dict) else ""
        held = dr.preserved_held_ref(row)
        if held:
            # ORDER D1: the blocked delivery pushed refs/hive-held/<job-id>;
            # the work is safe on the git host, so name the ref instead of
            # sending the operator to rescue a host-local workspace.
            return next_step(
                "not_pushed",
                f"head {dr.delivered_head(row)[:12]} is preserved on ARGONAS at {held} "
                f"({why or 'remote_verified false'}); the review findings are in the job result; "
                "adopt the held ref or rerun the author, no workspace rescue needed",
                OWNER_OPERATOR,
            )
        return next_step(
            "not_pushed",
            f"head {dr.delivered_head(row)[:12]} never reached the git host ({why or 'remote_verified false'}); "
            "rescue the worker workspace or rerun the author",
            OWNER_OPERATOR,
        )
    sr = state.get(STRONG_REVIEW_KEY) if isinstance(state.get(STRONG_REVIEW_KEY), dict) else {}
    if closure in ("strong_review_requested", "awaiting_strong_review", "direct_review_started"):
        if sr.get("mode") == MODE_DIRECT:
            return next_step(
                "awaiting_strong_review",
                f"doctor-owned review by {sr.get('model') or '?'} (ladder {','.join(sr.get('ladder') or []) or '-'}) "
                f"on {str(sr.get('head') or '')[:12]}",
                OWNER_DOCTOR,
            )
        return next_step(
            "awaiting_strong_review",
            f"strong review job {str(sr.get('job_id') or '')[:13]} by {sr.get('model') or '?'} on {str(sr.get('head') or '')[:12]}"
            + (" (delegated)" if sr.get("mode") == MODE_DELEGATED else ""),
            OWNER_DOCTOR,
        )
    if closure == "too_large":
        return next_step(
            "too_large",
            f"diff of {str(sr.get('head') or '')[:12]} cannot be reviewed whole ({sr.get('detail') or sr.get('last_failure')}); "
            "author splits the change",
            OWNER_AUTHOR,
        )
    if closure in ("direct_review_waiting", "would_direct_review"):
        return next_step(
            "strong_review_waiting" if closure == "direct_review_waiting" else "would_direct_review",
            str(ctx.get("review_plan") or "doctor-owned review waits for a route"),
            OWNER_DOCTOR,
        )
    if closure == "all_reviewers_unavailable":
        parked = sr.get("unavailable") if isinstance(sr.get("unavailable"), dict) else {}
        at = parked.get("next_attempt_at")
        when = (
            time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(at))
            if isinstance(at, (int, float)) and at
            else "next sweep"
        )
        routes = "; ".join(f"{k}: {v}" for k, v in (parked.get("routes") or {}).items()) or "no strong route configured"
        out = next_step("all_reviewers_unavailable", f"{routes}; next attempt {when}", OWNER_DOCTOR)
        out["next_attempt_at"] = at
        return out
    if closure == "upstream_pr_queue":
        return next_step(
            "upstream_pr_queue",
            # Never "merged": the closure only reaches this for a delivery git
            # has NOT found in its target (merged/superseded rows settle first).
            # Live 2026-11-03 (01a1a12a): the old text said "merged on ARGONAS"
            # for 10 commits that exist only on the work branch.
            f"{dr.row_repo(row)} work on {dr.delivered_branch(row) or 'its branch'} is not in its target yet; "
            "the orchestrator reviews it, merges it on ARGONAS and files the upstream PR (no doctor review loop)",
            OWNER_ORCHESTRATOR,
        )
    if closure in ("strong_review_failed", "strong_review_backoff"):
        at = sr.get("next_attempt_at")
        when = (
            time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(at))
            if isinstance(at, (int, float)) and at
            else "next sweep"
        )
        failed = tried_summary(list(sr.get("tried") or [])) or str(sr.get("last_failure") or "reviewer failed")
        ladder = [str(r) for r in sr.get("ladder") or [] if r]
        failed += f"; attempt {int(sr.get('attempt') or 0)}/{int(sr.get('max_attempts') or CLOSURE_MAX_ATTEMPTS)}"
        if ladder:
            failed += f"; ladder {','.join(ladder)}" + (
                " (the only strong route for this row)" if len(ladder) == 1 else ""
            )
        if sr.get("cooldown"):
            return next_step(
                "strong_review_cooldown",
                f"{failed}; cooling down, next strong family at {when}",
                OWNER_DOCTOR,
            )
        # The reply ran out of tokens (live 2026-11-03: the reasoning used the
        # whole cap): its own class, so the stats separate it from a dead route.
        word = "strong_review_truncated" if str(sr.get("last_failure") or "") == "truncated" else "strong_review_failed"
        return next_step(word, f"{failed}; next strong family at {when}", OWNER_DOCTOR)
    if closure == "strong_review_exhausted":
        tried = list(sr.get("tried") or [])
        return next_step(
            "strong_review_exhausted",
            f"{len([t for t in tried if isinstance(t, dict) and t.get('failure')]) or CLOSURE_MAX_ATTEMPTS} strong "
            f"reviews failed on {str(dr.delivered_head(row))[:12]}: {tried_summary(tried, limit=CLOSURE_MAX_ATTEMPTS)}; "
            "operator picks a reviewer",
            OWNER_OPERATOR,
        )
    if closure == "no_strong_reviewer":
        return next_step(
            "no_strong_reviewer", "no healthy strong cross-family reviewer; retried every sweep", OWNER_DOCTOR
        )
    if closure == "strong_request_changes":
        return next_step(
            "request_changes", "strong reviewer requested changes: the grind runs a fix in place", OWNER_DOCTOR
        )
    if closure == "green_recorded":
        return next_step(
            "green_recorded",
            "grind recorded GREEN; a newer strong request is for the merge-pass quorum",
            OWNER_MERGE_PASS,
        )
    if closure == "strong_approved":
        gates = gates_status(state)
        if gates == "failed":
            return next_step("gates_failed", "merged-tree gates failed: the grind runs a fix in place", OWNER_DOCTOR)
        return next_step("strong_approved", "recording approved_mergeable for the merge pass", OWNER_DOCTOR)
    if closure == "review_queue_owns":
        attempt = int(state.get("attempt") or 0)
        limit = int(state.get("max_attempts") or review_queue.MAX_REVIEW_ATTEMPTS)
        return next_step(
            "review_queue",
            f"cross-family review queue attempt {attempt}/{limit} (last failure {state.get('last_failure') or '-'})",
            OWNER_DOCTOR,
        )
    if closure in ("review_in_flight", "strong_review_capped", "strong_review_submit_failed"):
        return next_step(closure, "a review is running or queued for this row", OWNER_DOCTOR)
    if obsolete.get("status") == dr.NO_CHANGE and str(obsolete.get("reason") or "").startswith("stays:"):
        return next_step("unmerged_work", str(obsolete["reason"])[len("stays: ") :], OWNER_DOCTOR)
    return next_step("waiting", "doctor sweep re-evaluates the row", OWNER_DOCTOR)


def with_since(new: dict[str, Any] | None, old: Any, *, now: float) -> dict[str, Any] | None:
    """Keep ``since`` while the reason stays the same (it says how long the row has not moved)."""
    if new is None:
        return None
    since = now
    if isinstance(old, dict) and old.get("reason") == new.get("reason") and plausible_since(old.get("since")):
        since = float(old["since"])
    return {**new, "since": since}


#: Anything earlier is not a real wall-clock stamp (live 2026-11-02: a test run
#: wrote ``since = 1000`` onto five live rows); such a value restarts at ``now``.
_SINCE_FLOOR = 1e9


def plausible_since(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and float(value) >= _SINCE_FLOOR


def same_next(left: Any, right: Any) -> bool:
    if not isinstance(left, dict) or not isinstance(right, dict):
        return False
    if not plausible_since(left.get("since")):
        return False  # rewrite once so an implausible stamp heals
    return all(left.get(k) == right.get(k) for k in ("reason", "action", "owner"))


# ── Backlog SLO watchdog ────────────────────────────────────────────────────

SLO_STATE_KEY = "closure:slo"


def backlog_stats(
    rows: list[dict[str, Any]],
    *,
    now: float,
    owner_wait: Callable[[dict], bool],
    computed: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Size and age of the triage backlog (lane-B rows excluded: another lane owns them).

    Report rows (review/verify/triage: a verdict or gate record ABOUT a work
    row, not work) are not backlog (orchestrator 2026-11-03: 6-8 of ~24 rows
    were reports): they are counted in ``reports`` and never age the SLO."""
    listed = [r for r in rows or [] if isinstance(r, dict) and not is_lane_b(r)]
    counted = [r for r in listed if not (REPORTS_OUT_OF_BACKLOG and is_report(r))]
    reports = len(listed) - len(counted)
    ages = []
    reasons: dict[str, int] = {}
    owners: dict[str, int] = {}
    needs_human: list[dict[str, str]] = []
    for row in counted:
        nxt = (computed or {}).get(str(row.get("id") or "")) or result_of(row).get(DOCTOR_NEXT_KEY)
        word = str(nxt.get("reason")) if isinstance(nxt, dict) and nxt.get("reason") else "unexplained"
        reasons[word] = reasons.get(word, 0) + 1
        owner = str(nxt.get("owner") or "") if isinstance(nxt, dict) else ""
        owners[owner or "none"] = owners.get(owner or "none", 0) + 1
        if owner in (OWNER_ORCHESTRATOR, OWNER_OPERATOR) and word not in INFORMATIONAL_REASONS:
            action = str(nxt.get("action") or "")
            decision = action.split("decision:", 1)[1].strip() if "decision:" in action else action
            needs_human.append({"job": str(row.get("id") or ""), "reason": word, "decision": decision[:240]})
        if owner_wait(row):
            continue
        started = row_started_at(row)
        if started is not None:
            ages.append((now - started, str(row.get("id") or "")))
    oldest = max(ages) if ages else (0.0, "")
    return {
        "size": len(counted),
        "oldest_age_sec": round(oldest[0], 1),
        "oldest_job": oldest[1],
        "reasons": dict(sorted(reasons.items(), key=lambda kv: (-kv[1], kv[0]))),
        "owners": dict(sorted(owners.items())),
        "needs_human": needs_human,
        "reports": reports,
    }


#: A failed review child with no verdict is settled even while its parent is reworked.
SETTLE_FAILED_REPORTS = os.environ.get("HIVE_DOCTOR_SETTLE_FAILED_REPORTS", "1").strip().lower() not in (
    "0",
    "false",
    "no",
    "off",
)
#: A verify row whose answer is already the durable gate record is settled.
SETTLE_RECORDED_VERIFY = os.environ.get("HIVE_DOCTOR_SETTLE_RECORDED_VERIFY", "1").strip().lower() not in (
    "0",
    "false",
    "no",
    "off",
)
#: Report rows are counted on their own, never in the backlog SLO (``0``: the old count).
REPORTS_OUT_OF_BACKLOG = os.environ.get("HIVE_DOCTOR_BACKLOG_EXCLUDE_REPORTS", "1").strip().lower() not in (
    "0",
    "false",
    "no",
    "off",
)
#: Report rows in needs-review get a doctor_next too (no row reads ``None`` past
#: its first sweep); ``0`` keeps them unannotated.
ANNOTATE_REPORTS = os.environ.get("HIVE_DOCTOR_ANNOTATE_REPORTS", "1").strip().lower() not in (
    "0",
    "false",
    "no",
    "off",
)

#: Owner-waits that are a standing policy, not a decision someone owes.
INFORMATIONAL_REASONS = frozenset({"upstream_pr_queue", "triage_report"})


def is_merge_pass_agent(agent: dict[str, Any]) -> bool:
    """Whether a ``/v1/agents`` row is the fleet-ops merge pass.

    Live 2026-11-02: the merge pass registers as ``kind=human`` /
    ``runtime=human`` (fleet-ops ``merge_pass/bus.py`` ``register``) and names
    itself only in ``capabilities`` (``merge-pass``), ``version``
    (``merge-pass/2``) and ``metadata.daemon`` (``merge-pass``). Matching the
    urn/kind/runtime alone never found it: the watchdog read ``none`` and
    alarmed ``merge_pass_silent`` while it heartbeated every two minutes."""
    match = MERGE_PASS_AGENT_MATCH
    if not match or not isinstance(agent, dict):
        return False
    meta = agent.get("metadata") if isinstance(agent.get("metadata"), dict) else {}
    if str(meta.get("daemon") or "").strip().lower() == match:
        return True
    caps = agent.get("capabilities")
    if isinstance(caps, list) and match in {str(c).strip().lower() for c in caps}:
        return True
    version = str(agent.get("version") or "").strip().lower()
    if version == match or version.startswith(match + "/"):
        return True
    ident = " ".join(str(agent.get(k) or "") for k in ("urn", "kind", "runtime")).lower()
    return match in ident


def _epoch(value: Any) -> float | None:
    """A heartbeat time as epoch seconds: a number, numeric text or ISO-8601 text; None when unreadable."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        pass
    from datetime import datetime

    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.timestamp()


def merge_pass_heartbeat_age(agents: list[dict[str, Any]] | None, *, now: float) -> float | None:
    """Seconds since the merge pass last heartbeated the bus; None when no merge-pass agent is listed."""
    best = None
    for agent in agents or []:
        if not is_merge_pass_agent(agent):
            continue
        beat = _epoch(agent.get("last_heartbeat"))
        if beat is not None:
            best = beat if best is None else max(best, beat)
    return None if best is None else max(0.0, now - float(best))


def slo_check(
    stats: dict[str, Any],
    *,
    merge_pass_age: float | None,
    state: Any,
    publish: Callable[[str, dict[str, Any]], None],
    now: float,
) -> dict[str, Any]:
    """Publish ONE deduplicated, rate-limited alarm (or one recovery) and return the verdict.

    Breaches: backlog size > ``SLO_MAX_ROWS``, oldest non-owner-wait row >
    ``SLO_MAX_AGE_SEC``, merge pass silent > ``MERGE_PASS_HEARTBEAT_MAX_AGE_SEC``
    (or never seen). The same breach set is not re-published within
    ``SLO_ALARM_INTERVAL_SEC``; a changed breach set waits for the interval
    too, so a flapping backlog cannot spam the topic. Clearing every breach
    publishes one recovery message."""
    breaches = []
    if stats.get("size", 0) > SLO_MAX_ROWS:
        breaches.append("backlog_size")
    if stats.get("oldest_age_sec", 0) > SLO_MAX_AGE_SEC:
        breaches.append("backlog_age")
    if merge_pass_age is None or merge_pass_age > MERGE_PASS_HEARTBEAT_MAX_AGE_SEC:
        breaches.append("merge_pass_silent")
    human = list(stats.get("needs_human") or [])
    if human and SLO_NEEDS_HUMAN:
        breaches.append("needs_human")
    raw = state.value(SLO_STATE_KEY) if hasattr(state, "value") else None
    last = raw if isinstance(raw, dict) else {}
    alarmed = list(last.get("breaches") or [])
    last_at = float(last.get("at") or 0)
    verdict = {"breaches": breaches, "published": None}
    payload = {
        "source": "doctor",
        "kind": "backlog_slo",
        "breaches": breaches,
        "size": stats.get("size"),
        "max_rows": SLO_MAX_ROWS,
        "oldest_age_hours": round(float(stats.get("oldest_age_sec") or 0) / 3600.0, 2),
        "oldest_job": stats.get("oldest_job"),
        "max_age_hours": round(SLO_MAX_AGE_SEC / 3600.0, 2),
        "merge_pass_heartbeat_age_sec": None if merge_pass_age is None else round(merge_pass_age, 1),
        "top_reasons": dict(list((stats.get("reasons") or {}).items())[:6]),
        "doctor_working": int((stats.get("owners") or {}).get(OWNER_DOCTOR, 0)),
        "needs_human_count": len(human),
        "needs_human": human[:SLO_NEEDS_HUMAN_LIST],
    }
    if breaches:
        if alarmed and now - last_at < SLO_ALARM_INTERVAL_SEC:
            return verdict
        publish(SLO_TOPIC, {**payload, "state": "alarm"})
        state.set_value(SLO_STATE_KEY, {"breaches": breaches, "at": now}, ttl=7 * 86400.0)
        verdict["published"] = "alarm"
        return verdict
    if alarmed:
        publish(SLO_TOPIC, {**payload, "state": "recovered", "cleared": alarmed})
        state.set_value(SLO_STATE_KEY, {"breaches": [], "at": now}, ttl=7 * 86400.0)
        verdict["published"] = "recovered"
    return verdict


def stats_line(stats: dict[str, Any], merge_pass_age: float | None, verdict: dict[str, Any]) -> str:
    age = "none" if merge_pass_age is None else f"{int(merge_pass_age)}s"
    return (
        f"backlog={stats.get('size')} reports={int(stats.get('reports') or 0)} oldest={round(float(stats.get('oldest_age_sec') or 0) / 3600.0, 1)}h"
        f"({str(stats.get('oldest_job') or '-')[:13]}) merge_pass_heartbeat={age} "
        f"slo={','.join(verdict.get('breaches') or []) or 'ok'} "
        f"doctor_working={int((stats.get('owners') or {}).get(OWNER_DOCTOR, 0))} "
        f"needs_human={len(stats.get('needs_human') or [])}"
        + (
            f"[{','.join(str(h.get('job'))[:13] for h in (stats.get('needs_human') or [])[:6])}]"
            if stats.get("needs_human")
            else ""
        )
        + f" reasons={json.dumps(stats.get('reasons') or {})}"
    )


# ── Lead time KPI (2026-11-02) ──────────────────────────────────────────────


def _when(value: Any) -> float | None:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0 else None


class LeadTimes:
    """delivered -> verdict -> merge_ready ages over the rows this process has seen.

    From fields the rows already carry: ``ended_at`` (delivered), the strong
    review's ``verdict_at`` and ``merge_ready.at``. The earliest reading of
    each stamp is kept per row and head, so a re-stamped ``at`` never moves a
    measured stage. Bounded (oldest rows dropped)."""

    MAX_ROWS = 2000

    def __init__(self) -> None:
        self._rows: dict[str, dict[str, Any]] = {}
        self._lock = threading.Lock()

    def observe(self, row: dict[str, Any]) -> None:
        jid = str(row.get("id") or "")
        delivered = _when(row.get("ended_at"))
        if not jid or delivered is None:
            return
        head = dr.delivered_head(row)
        sr = review_state_of(row).get(STRONG_REVIEW_KEY)
        verdict = _when(sr.get("verdict_at")) if isinstance(sr, dict) and sr.get("state") != SR_REQUESTED else None
        ready = result_of(row).get(MERGE_READY_KEY)
        ready_at = _when(ready.get("at")) if isinstance(ready, dict) else None
        with self._lock:
            rec = self._rows.get(jid)
            if rec is None or rec.get("head") != head:
                rec = {"head": head, "delivered": delivered, "verdict": None, "ready": None}
            for key, value in (("verdict", verdict), ("ready", ready_at)):
                if value is not None and (rec[key] is None or value < rec[key]):
                    rec[key] = value
            self._rows.pop(jid, None)
            self._rows[jid] = rec
            while len(self._rows) > self.MAX_ROWS:
                self._rows.pop(next(iter(self._rows)))

    def line(self, *, now: float) -> str:
        """``lead d>v=med/max(n) v>m=med/max(n) open_v=max`` in minutes."""
        with self._lock:
            recs = list(self._rows.values())
        dv = [r["verdict"] - r["delivered"] for r in recs if r["verdict"] and r["verdict"] >= r["delivered"]]
        vm = [r["ready"] - r["verdict"] for r in recs if r["ready"] and r["verdict"] and r["ready"] >= r["verdict"]]
        waiting = [now - r["delivered"] for r in recs if not r["verdict"]]

        def part(values: list[float]) -> str:
            if not values:
                return "-"
            ordered = sorted(values)
            return f"{ordered[len(ordered) // 2] / 60:.0f}m/{ordered[-1] / 60:.0f}m({len(ordered)})"

        return f"lead d>v={part(dv)} v>m={part(vm)} open_v={(max(waiting) / 60 if waiting else 0):.0f}m({len(waiting)})"


#: Process-wide: rows seen by every closure sweep of this doctor.
LEAD_TIMES = LeadTimes()


# ── The sweep ───────────────────────────────────────────────────────────────


def _fixers_of(fixers: Callable[[dict], list[str]] | None, row: dict[str, Any]) -> list[str]:
    if fixers is None:
        return []
    try:
        return [str(m) for m in fixers(row) or [] if m]
    except Exception as exc:  # noqa: BLE001 -- unknown fixers: refuse nothing, but log
        log.warning("closure: fixer lookup failed for %s: %s", str(row.get("id"))[:12], exc)
        raise


def closure_sweep(
    rows: list[dict[str, Any]],
    *,
    state: Any,
    children: Callable[[dict], list[dict]],
    pick: Callable[[dict], list[dict]],
    submit: Callable[[dict, dict, int], str],
    patch_result: Callable[[dict, dict[str, Any]], bool],
    publish: Callable[[str, dict[str, Any]], None],
    agents: Callable[[], list[dict]] | None = None,
    obsolete: dict[str, dict[str, str]] | None = None,
    head_is_verdict_only: Callable[[dict, dict, str, str], bool] | None = None,
    now: float | None = None,
    dry_run: bool = False,
    max_per_sweep: int | None = None,
    backlog_total: int | None = None,
    fixers: Callable[[dict], list[str]] | None = None,
    autonomy: Callable[[dict], dict[str, Any] | None] | None = None,
    direct: Any = None,
    author_gap: Any = None,
    utilization: Any = None,
    advance: Callable[[dict], dict[str, Any]] | None = None,
    labels_only: bool = False,
) -> dict[str, Any]:
    """One closure pass: strong review, merge_ready, doctor_next, SLO. Never touches lane-B rows.

    ``utilization`` (a :class:`doctor_idle.Utilization`) is sampled at the end:
    review and fix slots in use, and one reason per idle slot from this
    sweep's ``doctor_next`` (``summary["utilization"]`` and the stats line).

    ``author_gap`` (a :class:`doctor_author_gap.Runner`, operator 2026-11-02)
    acts where the rows used to wait on an author nobody runs: a delivered fix
    moves the row's head before its review, a doctor fix is dispatched for a
    strong request for changes the grind left, ``too_large`` becomes
    ``split_required``, and a row past the age limit with no action is the
    orchestrator's with the decision named.

    ``patch_result(row, updates)`` merges ``updates`` (top-level ``result``
    keys) into the row and reports success; it is called at most once per row
    and only when something changed. Nothing is written in a dry run.

    ``autonomy(row)`` (round 2, :func:`doctor_autonomy.decide`) is asked first:
    a stale-base or never-pushed head gets a continuation instead of a review,
    and a row it cancelled (superseded) is not annotated."""
    now = time.time() if now is None else float(now)
    cap = CLOSURE_MAX_PER_SWEEP if max_per_sweep is None else int(max_per_sweep)
    obsolete = obsolete or {}
    summary: dict[str, Any] = {"scanned": 0, "submitted": 0, "patched": 0, "merge_ready": 0, "outcomes": {}}
    if labels_only:
        # The report says WHY every write below is a single key: an operator
        # reading the log must not think the sweep acted on the row.
        summary["labels_only"] = True
    # Remediation off means the sweep refuses -- EXCEPT for the labels-only
    # pass, which is the diagnosis the board still owes (cycle 150). It writes
    # one key per row and acts on nothing, so the switch's promise holds.
    if not dr.REMEDIATE_ENABLED and not labels_only:
        summary["refused"] = "HIVE_DOCTOR_REMEDIATE=0"
        return summary
    if not dr.state_durable(state):
        summary["refused"] = dr.DURABLE_STATE_UNAVAILABLE
        return summary
    ordered = sorted(
        [r for r in rows or [] if isinstance(r, dict) and r.get("id")],
        key=lambda r: (row_started_at(r) or 0, str(r.get("id"))),
    )
    seen: set[str] = set()
    computed: dict[str, dict[str, Any]] = {}
    if direct is not None:
        direct.begin_sweep(cap)
    for row in ordered:
        jid = str(row["id"])
        if jid in seen or is_lane_b(row):
            continue
        seen.add(jid)
        summary["scanned"] += 1
        updates: dict[str, Any] = {}
        ctx: dict[str, Any] = {"obsolete": obsolete.get(jid), "empty_requeues": dr.attempts(state, jid)}
        verdict = (obsolete.get(jid) or {}).get("outcome")
        gap = None
        if author_gap is not None and verdict not in (dr.OBSOLETE_MERGED, dr.OBSOLETE_SUPERSEDED, dr.OBSOLETE_EMPTY):
            try:
                gap = author_gap.pre(row)
            except Exception as exc:  # noqa: BLE001 -- the author gap failing leaves the closure as it was
                summary["errors"] = summary.get("errors", 0) + 1
                log.error("closure: author gap failed job=%s: %s", jid[:12], exc)
            if gap is not None:
                word = str(gap.get("action") or "author_gap")
                summary["outcomes"][word] = summary["outcomes"].get(word, 0) + 1
                if gap.get("settled"):
                    continue  # cancelled this sweep: nothing left to annotate
        auto = None
        if gap is not None:
            # The row's head just moved (or its marker is invalid): no review
            # and no stale-base decision on what it delivered a moment ago.
            ctx["closure"] = str(gap.get("action"))
            ctx["autonomy_next"] = {
                "reason": str(gap.get("reason") or gap.get("action")),
                "action": str(gap.get("detail") or ""),
                "owner": str(gap.get("owner") or OWNER_DOCTOR),
            }
        elif autonomy is not None and verdict not in (dr.OBSOLETE_MERGED, dr.OBSOLETE_SUPERSEDED, dr.OBSOLETE_EMPTY):
            try:
                auto = autonomy(row)
            except Exception as exc:  # noqa: BLE001 -- round 2 failing leaves round 1 as it was
                summary["errors"] = summary.get("errors", 0) + 1
                log.error("closure: autonomy failed job=%s: %s", jid[:12], exc)
        if auto:
            word = str(auto.get("closure") or "autonomy")
            summary["outcomes"][word] = summary["outcomes"].get(word, 0) + 1
            if auto.get("settled"):
                continue  # cancelled this sweep: nothing left to annotate
            ctx["closure"] = word
            if auto.get("next"):
                ctx["autonomy_next"] = auto["next"]
        try:
            if gap is not None:
                pass
            elif auto:
                # No review for a stale or never-pushed head; a recorded approval
                # the merge-pass quorum refuses is still demoted (its evidence
                # kept), so the row never reads approved_mergeable meanwhile.
                demote = demotion_reason(row, review_state_of(row)) if closure_candidate(row) else ""
                if demote and dr.row_repo(row) not in UPSTREAM_PR_REPOS:
                    summary.setdefault("demoted", {})[jid] = demote
                    log.info("closure: %s approval demoted (%s)%s", jid[:12], demote, " [dry-run]" if dry_run else "")
                    updates["review_state"] = demoted_review_state(row, review_state_of(row), demote, now=now)
            elif (
                closure_candidate(row)
                and dr.row_repo(row) in UPSTREAM_PR_REPOS
                and not not_pushed(row)
                and verdict not in (dr.OBSOLETE_MERGED, dr.OBSOLETE_SUPERSEDED)
            ):
                # Merged on ARGONAS only and queued for an upstream PR by the
                # orchestrator (operator policy): never review-looped here.
                ctx["closure"] = "upstream_pr_queue"
                summary["outcomes"]["upstream_pr_queue"] = summary["outcomes"].get("upstream_pr_queue", 0) + 1
            elif closure_candidate(row) and verdict not in (
                dr.OBSOLETE_MERGED,
                dr.OBSOLETE_SUPERSEDED,
                dr.OBSOLETE_EMPTY,
            ):
                kids = children(row)
                demote = demotion_reason(row, review_state_of(row))
                if demote:
                    summary.setdefault("demoted", {})[jid] = demote
                    log.info("closure: %s approval demoted (%s)%s", jid[:12], demote, " [dry-run]" if dry_run else "")
                outcome, new_state = closure_one(
                    row,
                    children=kids,
                    pick=pick,
                    submit=submit,
                    now=now,
                    allow_submit=summary["submitted"] < cap,
                    dry_run=dry_run,
                    head_is_verdict_only=head_is_verdict_only,
                    fixers=_fixers_of(fixers, row),
                    direct=direct,
                )
                ctx["closure"] = outcome
                summary["outcomes"][outcome] = summary["outcomes"].get(outcome, 0) + 1
                if outcome in ("strong_review_requested", "direct_review_started"):
                    summary["submitted"] += 1
                plan = direct.plans.get(jid) if direct is not None else None
                if plan is not None:
                    ctx["review_plan"] = plan.describe()
                    summary.setdefault("review_plans", {})[jid] = {"outcome": outcome, "plan": plan.describe()}
                if new_state is not None:
                    updates["review_state"] = new_state
                    if new_state.get("state") == "changes_requested" and not dry_run:
                        # The grind writes GREEN once per head; a withdrawn
                        # approval must let it take the fix path again.
                        state.set_value(dr.green_marker_key(jid, dr.delivered_head(row)), None, ttl=dr.MARK_TTL_SEC)
            probe = {**row, "result": {**result_of(row), **updates}}
            res = result_of(row)
            # merge_ready only on a strong approve THIS sweep proved from the
            # review child that ran it (round-8 review): a recorded block
            # alone may have been written from evidence names a weak route made.
            ready = merge_ready_for(probe, now=now) if ctx.get("closure") == "strong_approved" else None
            if ready is not None:
                summary["merge_ready"] += 1
                ctx["merge_ready"] = ready
                if not same_merge_ready(res.get(MERGE_READY_KEY), ready):
                    updates[MERGE_READY_KEY] = ready
            elif res.get(MERGE_READY_KEY):
                updates[MERGE_READY_KEY] = None  # the head moved past the approval, or it was withdrawn
            if advance is not None:
                # INBOX candidate 2: the git facts that decide adopting a head
                # the review job pushed (mirror reads), for the next-step text
                try:
                    facts = advance(probe) or {}
                    if facts:
                        ctx.update(facts)
                except Exception as exc:  # noqa: BLE001 - the next step still stands
                    summary["errors"] = summary.get("errors", 0) + 1
                    log.error("closure: advance facts failed job=%s: %s", jid[:12], exc)
            raw_next = doctor_next_for(probe, ctx)
            if author_gap is not None and gap is None and ready is None:
                try:
                    raw_next = author_gap.post(probe, closure=str(ctx.get("closure") or ""), nxt=raw_next)
                except Exception as exc:  # noqa: BLE001 -- the closure's own doctor_next still stands
                    summary["errors"] = summary.get("errors", 0) + 1
                    log.error("closure: author gap post failed job=%s: %s", jid[:12], exc)
            nxt = with_since(raw_next, res.get(DOCTOR_NEXT_KEY), now=now)
            if (
                nxt is not None
                and nxt.get("reason") == "no_strong_reviewer"
                and now - float(nxt.get("since") or now) > NO_STRONG_REVIEWER_PARK_SEC
            ):
                # Never a silent wait: hours with no strong reviewer is the operator's.
                nxt = {
                    **nxt,
                    "action": f"no healthy strong cross-family reviewer for "
                    f"{(now - float(nxt['since'])) / 3600.0:.1f}h; operator adds or repairs one",
                    "owner": OWNER_OPERATOR,
                }
            if author_gap is not None and nxt is not None:
                try:
                    nxt = author_gap.age(probe, nxt)
                except Exception as exc:  # noqa: BLE001 -- the closure's own doctor_next still stands
                    summary["errors"] = summary.get("errors", 0) + 1
                    log.error("closure: author gap age failed job=%s: %s", jid[:12], exc)
            if nxt is not None:
                computed[jid] = nxt
                # Only a needs-review WORK row is written: a PATCH of a
                # terminal (failed) row would stamp a new ended_at, and a
                # report row (review/verify/triage) is settled by its own rule,
                # never annotated. Theirs is reported in the sweep summary.
                # 2026-11-03: a report row in needs-review is annotated too
                # (``ANNOTATE_REPORTS``), so no listed row reads doctor_next
                # None after its first sweep; a failed row is classified in
                # ``failed_next`` (a PATCH would stamp a new ended_at).
                if (
                    str(row.get("status") or "") == "needs-review"
                    and (ANNOTATE_REPORTS or not is_report(row))
                    and not same_next(res.get(DOCTOR_NEXT_KEY), nxt)
                ):
                    updates[DOCTOR_NEXT_KEY] = nxt
        except Exception as exc:  # noqa: BLE001 -- one row never stops the pass
            summary["errors"] = summary.get("errors", 0) + 1
            log.error("closure failed job=%s: %s", jid[:12], exc)
            continue
        if updates and labels_only:
            # Remediation is off: the board still gets the diagnosis (who acts
            # next) and NOTHING else -- no review_state, no merge_ready, no
            # approval demotion. One key, one write.
            label = {DOCTOR_NEXT_KEY: updates[DOCTOR_NEXT_KEY]} if DOCTOR_NEXT_KEY in updates else {}
            if label and patch_result(row, label):
                summary["labelled"] = summary.get("labelled", 0) + 1
                row["result"] = {**result_of(row), **label}
        elif updates and not dry_run:
            if patch_result(row, updates):
                summary["patched"] += 1
                # The in-memory row now matches what the bus holds (the SLO
                # reasons below read it).
                row["result"] = {**result_of(row), **updates}
            else:
                summary["patch_failed"] = summary.get("patch_failed", 0) + 1
        if str(row.get("status") or "") == "needs-review" and not is_report(row):
            LEAD_TIMES.observe(row)

    def owner_wait(row: dict) -> bool:
        nxt = computed.get(str(row.get("id") or "")) or result_of(row).get(DOCTOR_NEXT_KEY) or {}
        if not isinstance(nxt, dict):
            return False
        if nxt.get("reason") == "all_reviewers_unavailable" and plausible_since(nxt.get("since")):
            # Counted and explained; it ages the SLO only once it persists.
            return now - float(nxt["since"]) < UNAVAILABLE_SLO_GRACE_SEC
        return nxt.get("owner") in WAITING_OWNERS

    stats = backlog_stats(rows, now=now, owner_wait=owner_wait, computed=computed)
    if backlog_total is not None:
        # The listing is one page per status: a larger board must still alarm.
        lane_b = len(rows or []) - stats["size"]
        stats["size"] = max(stats["size"], int(backlog_total) - lane_b)
        stats["listed"] = len(rows or [])
    unwritten = {
        str(r.get("id"))
        for r in ordered
        if str(r.get("status") or "") != "needs-review" or (is_report(r) and not ANNOTATE_REPORTS)
    }
    summary["failed_next"] = {jid: nxt for jid, nxt in computed.items() if jid in unwritten}
    try:
        heartbeat_age = merge_pass_heartbeat_age(agents() if agents else None, now=now)
    except Exception as exc:  # noqa: BLE001 -- an unreadable agent list reads as "not seen"
        log.warning("closure: agent listing failed: %s", exc)
        heartbeat_age = None
    slo = slo_check(stats, merge_pass_age=heartbeat_age, state=state, publish=publish, now=now) if not dry_run else {}
    summary["backlog"] = stats
    doctor_elastic.set_backlog(int(stats.get("size") or 0))  # review/fix slots follow the backlog
    summary["slo"] = slo
    if author_gap is not None:
        summary["author_gap"] = author_gap.summary
    summary["stats_line"] = stats_line(stats, heartbeat_age, slo or {"breaches": []}) + " " + LEAD_TIMES.line(now=now)
    if direct is not None:
        ids = sorted(
            {
                rid
                for p in direct.plans.values()
                for rid in [*(r["id"] for r in p.routes), *(k for k, _ in p.skipped), *(k for k, _ in p.waiting)]
            }
            # Every route seen so far, so a sweep that planned nothing still
            # names each probe (live 2026-11-03: ``probes=[-]``).
            | set(getattr(direct, "known_routes", None) or {})
        )
        summary["stats_line"] += " " + direct.stats_line(ids)
    if utilization is not None:
        try:
            from hive.workers import doctor_author_gap as gap_mod
            from hive.workers import doctor_review as review_mod

            reviews = direct.in_flight() if direct is not None else 0
            fixes = int(author_gap.valve().get("open") or 0) if author_gap is not None else 0
            utilization.sample(
                reviews=min(reviews, review_mod.max_concurrent()),
                reviews_max=review_mod.max_concurrent(),
                fixes=fixes,
                fixes_max=gap_mod.max_open(),
                now=now,
            )
            utilization.note_idle(
                list(computed.values()),
                free_reviews=max(0, review_mod.max_concurrent() - reviews),
                free_fixes=max(0, gap_mod.max_open() - fixes),
            )
            summary["utilization"] = utilization.snapshot(now)
            summary["stats_line"] += " " + utilization.line(now)
        except Exception as exc:  # noqa: BLE001 -- a metric never fails the closure
            log.warning("closure: utilisation sample failed: %s", exc)
    return summary
