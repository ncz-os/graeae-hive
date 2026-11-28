"""Transactional review dispatch when a job enters needs-review.

The caller owns commit/rollback. The doctor reconciles older rows and uses the
same idempotency key, so a simultaneous submission cannot create two reviews.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import subprocess
from collections.abc import Mapping
from contextlib import asynccontextmanager

from hive import review_policy, review_verdict
from hive.bus.domain import review_intent, review_preflight, review_seat_size
from hive.bus.domain.branch_admission import valid_branch_name
from hive.core.ids import uuidv7
from hive.engine import bus_gate as engine_gate
from hive.engine import envelope
from hive.job_priority import review_priority
from hive.review_queue import (
    author_models,
    empty_diff_close_reason,
    evidence_says_nothing_to_review,
    family_of,
    legacy_author_model,
)
from hive.review_rubric import REVIEW_STANDARD
from hive.review_verdict import child_verdict
from hive.review_verdict import text_value as _text
from hive.workers import doctor_decline_paths
from hive.workers.doctor_head_match import artifact_push_covers_tip
from queue_logic import dedup_key

log = logging.getLogger("hive.bus.review_dispatch")

NO_USABLE_VERDICT = "review result has no usable verdict"
#: the typed reason of a signed review whose head is not the one the row is judged at (hive.engine.bus_gate stale_head)
STALE_ENGINE_REVIEW = "stale review: its signed head is not the head the row is judged at; a re-review is owed"
_SHORT = 12
# (review_job_id, reason) pairs already logged by this process. A completed
# child can be re-reconciled (idempotent PATCH, doctor sweep); the log line must
# say it once. Bounded: cleared wholesale rather than growing without limit.
_LOGGED: set[tuple[str, str]] = set()
_LOGGED_MAX = 4096


def _store_lacks_facts(exc: BaseException) -> bool:
    """The store has no lifecycle table or no ``inputs_json`` column (sqlite's ``no such table`` /
    ``no such column``, Postgres' ``UndefinedTableError`` / ``UndefinedColumnError``): there are no facts."""
    text = str(exc).lower()
    return (
        "no such table" in text
        or "no such column" in text
        or type(exc).__name__ in {"UndefinedTableError", "UndefinedColumnError"}
    )


async def judged_head_of_row(job_id: str) -> str:
    """The head the row is judged at, from the control-plane facts (``hive.cp.heads``).

    The facts' ``delivered_head`` is the branch tip when the branch moved: ONE
    head for every loop.  No facts (or no control-plane store) is the empty
    string and the callers fall back to the row's own ``result.head_sha``.
    """
    try:
        from hive.cp.heads import judged_head as _judged
        from hive.cp.store import cp_connection
    except ImportError:  # no control-plane package: there are no facts to read
        return ""
    try:
        async with cp_connection() as conn:
            cursor = await conn.execute("SELECT inputs_json FROM lifecycle WHERE job_id=?", (job_id,))
            row = await cursor.fetchone()
    except Exception as exc:
        if _store_lacks_facts(exc):
            # A store without the control-plane tables or the facts column (a bus
            # DB initialised from the bare schema) holds no facts: the row's own
            # head is the judged head.
            log.warning("judged head of %s: the control-plane store has no lifecycle facts (%s)", job_id, exc)
            return ""
        # A failed read is not "no facts": returning "" here pinned reviews to
        # the row's stale head whenever cp.db was busy or broken (audit
        # 2026-11-11, M8). The caller sees the failure.
        log.exception("judged head of %s: the control-plane read failed", job_id)
        raise
    if row and row[0]:
        return _judged(_result(row[0])) or ""
    return ""


async def judged_facts_of_row(job_id: str) -> dict:
    """What the control plane's facts say about the head a row is judged at, and how fresh that knowledge is.

    ``{"judged_head", "updated_at", "tip_checked_at"}`` from ``lifecycle.inputs_json`` (``hive.cp.heads.judged_head`` and the
    ``tip_checked_at`` fact the backfill writes when it read the branch tip) plus the row's ``updated_at`` (every tick
    rewrites the facts). ``{}`` when there are no facts or no control-plane store: the caller keeps its own head and
    does not treat the head source as older (default unchanged). A failed read is not "no facts" and raises, as in
    :func:`judged_head_of_row`.
    """
    try:
        from hive.cp.heads import judged_head as _judged
        from hive.cp.store import cp_connection
    except ImportError:
        return {}
    try:
        async with cp_connection() as conn:
            cursor = await conn.execute("SELECT inputs_json, updated_at FROM lifecycle WHERE job_id=?", (job_id,))
            row = await cursor.fetchone()
    except Exception as exc:
        if _store_lacks_facts(exc):
            return {}
        log.exception("judged facts of %s: the control-plane read failed", job_id)
        raise
    if not row or not row[0]:
        return {}
    facts = _result(row[0])

    def _num(value):
        return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0 else None

    return {
        "judged_head": _judged(facts) or "",
        "updated_at": _num(row[1]),
        "tip_checked_at": _num(facts.get("tip_checked_at")),
    }


def head_source_older_than(facts: dict, claimed_at) -> bool:
    """Whether the control plane's knowledge of the branch tip predates the moment a review took its clone.

    The review reads the branch at claim time; facts last refreshed (or a tip last read: ``tip_checked_at`` when the backfill
    carries one, else the facts' own ``updated_at``) BEFORE that moment may simply not have seen the tip the reviewer saw.
    No facts, or no claim time, is not "older": the head the caller already has stands and a stale review is refused.
    """
    if not isinstance(facts, dict) or not facts:
        return False
    known = facts.get("tip_checked_at") or facts.get("updated_at")
    if not known or not isinstance(claimed_at, (int, float)) or isinstance(claimed_at, bool) or claimed_at <= 0:
        return False
    return float(known) < float(claimed_at)


def _evidence_advisory(result: dict, author_model: str | None = None, reviewer_model: str | None = None) -> bool:
    """Whether the row's stored evidence is an ADVISORY approve (operator 2026-11-11 00:00Z).

    Its approve never closes the row -- it is NOT the row's review, so the strong review is still
    owed.  That is the merge gate's own test (``hive.cp.runner``'s ``needs_strong_review`` /
    ``_merge_approvals_meet``): below the row's tier review floor, the author's own family, or
    fewer reviews than the tier needs (``hive.review_policy.approvals_meet``).  The reconcile
    writes the documented ``review_evidence.advisory`` flag; evidence written before the flag
    (or a synthesised shape) is recomputed the same way, falling back to the review child the
    evidence names (``reviewer_model``, resolved by the caller) when the evidence dict names no
    model (orchestrator 2026-11-11), never the row's own ``result.reviewer`` (the author loop's
    reviewer on live rows).  The two detectors must agree or a row
    deadlocks: the gate refuses the merge while this screen calls the row reviewed and no strong
    review is ever asked for (nemotron review 2026-11-11).  A model with no score is not
    advisory (``hive.review_policy``'s own convention: it keeps today's completion behaviour).
    """
    if not isinstance(result, dict):
        return False
    evidence = result.get("review_evidence")
    if evidence is None:
        evidence = result.get("verdict")
    if not isinstance(evidence, dict):
        return False
    if evidence.get("advisory") is True:
        return True
    model = None
    verdict = evidence.get("verdict")
    if isinstance(verdict, dict):
        model = verdict.get("model") or verdict.get("reviewer")
    if not model:
        reviewers = evidence.get("reviewers")
        if isinstance(reviewers, list) and reviewers and isinstance(reviewers[0], dict):
            model = reviewers[0].get("model") or reviewers[0].get("reviewer")
    if not model:
        model = evidence.get("reviewer_model") or evidence.get("model") or reviewer_model
    # Never the row's own result.reviewer / result.models.reviewers: on live rows that is the AUTHOR loop's
    # internal reviewer (38 of 40 differed from the review child the evidence names, 2026-11-11), so it would
    # judge an independent review by the author loop's strength.
    if not model:
        return False
    if review_policy.strength(model) is None:
        return False
    return not review_policy.approvals_meet(
        [model],
        review_policy.tier_of({"result": result}),
        family_of=family_of,
        author_families=[family_of(author_model)] if author_model else [],
    )


def stale_review_reason(
    result: dict,
    *,
    judged_head: str | None = None,
    author_model: str | None = None,
    reviewer_model: str | None = None,
) -> str | None:
    """Why the row still owes a review at the head it is judged at.

    ``judged_head`` is the head the row is judged at (``hive.cp.heads``: the
    facts' delivered head, the branch tip when the branch moved); without it the
    row's own ``result.head_sha`` is the judged head.  None means there is
    nothing stale to re-review: no evidence at all, evidence that covers the
    judged head and closes the row, or a review job that advanced the branch
    (the doctor's own policy -- that row is a person's call, see
    ``doctor.review_evidence_gap``).  A reason means the row is owed a new
    review: the approval is for an older head (INBOX 40's re-review), or the
    covering approve is ADVISORY (it never closed the row: below the tier
    review floor, the author's own family, or fewer reviews than the tier
    needs -- orchestrator 2026-11-11 05:30Z: such a row goes back to the
    reviewer loop).  ``author_model`` is the row's author (the dispatch and the
    reviewer screen each read it their own way); without it the family arm
    cannot apply and only the floor/quorum arms decide.
    """
    if not isinstance(result, dict):
        return None
    evidence = result.get("review_evidence")
    if evidence is None:
        evidence = result.get("verdict")
    if not evidence:
        return None
    covers = review_verdict.evidence_covers_head({}, result, delivered=judged_head)
    # ``reviewer_model`` names the review child's model when the stored evidence does not (live 2026-11-11:
    # the reconcile's evidence carries review_job_id but no model, so this screen read every weak approve as
    # the row's review while the merge gate refused it as advisory -- 14 merge_ready rows deadlocked)
    advisory = covers and _evidence_advisory(result, author_model=author_model, reviewer_model=reviewer_model)
    if isinstance(evidence, dict) and evidence.get("child_advanced_branch") is True:
        # a review job that advanced the branch is a person's call -- unless its approve is advisory: then
        # the merge gate refuses it and only a strong review can settle the row
        return (
            "advisory approve: it never closed the row; waiting for a reviewer that meets the tier"
            if advisory
            else None
        )
    if covers:
        if advisory:
            return "advisory approve: it never closed the row; waiting for a reviewer that meets the tier"
        return None
    # the bus row's head lives in ``result.head_sha`` (the jobs table has no
    # head column), so both callers read it the same way by construction
    delivered = judged_head or review_verdict.delivered_head({}, result) or ""
    if not delivered:  # no head to compare: nothing provably stale
        return None
    heads = review_verdict.reviewed_heads(result)
    if delivered and heads:
        return (
            f"evidence is for an older head ({review_verdict.short_sha(heads[0])}, "
            f"delivered {review_verdict.short_sha(delivered)})"
        )
    return "review evidence does not name the delivered head"


#: Review children that are still work in progress. Mirrors the bus's
#: ACTIVE_JOB_STATUSES minus ``needs-review``: a review child that itself needs
#: review is not a review in flight for its parent.
_REVIEW_CHILD_ACTIVE = frozenset({"queued", "offered", "claimed", "running"})
#: The kind prefix that makes a row a review child of its parent. Defined here,
#: beside the dispatch that creates them, and imported by the routers that
#: reconcile them, so the two callers can never disagree about what one is.
REVIEW_CHILD_PREFIX = "review:"
# A review child that ended without a verdict is not a review: it must not block a fresh one
# (live 2026-11-06: failed/cancelled markers left rows "waiting for review" for ever).
DEAD_REVIEW_STATUSES = frozenset({"failed", "cancelled", "dead-letter", "dead_letter", "needs-review"})


def _env_int(name: str, default: int) -> int:
    import os

    try:
        value = int(str(os.environ.get(name) or "").strip())
    except ValueError:
        return default
    return value if value >= 1 else default


# Operator 2026-11-08: no fixed caps that stall the review pipeline. A review that died on infrastructure
# (a saturated or unavailable route, a cancel) is not a verdict, so these bound only a runaway loop, and the
# values are tunable without a deploy.
MAX_DEAD_REVIEW_RETRIES = _env_int("HIVE_REVIEW_MAX_DEAD_RETRIES", 12)
_HEAD_IN_BRIEF = re.compile(r"\bat HEAD ([0-9a-f]{7,40})\b")


def dead_reviews_for_head(children: list[dict], head: str) -> list[dict]:
    """The dead review children (``DEAD_REVIEW_STATUSES``) of ``head`` (2026-11-07).

    The head a review covered is the one its brief names (``at HEAD <sha>``).
    A child whose brief names no head, or a row with no delivered head, counts
    against the current head: an unattributable dead review is never a free
    retry. Dead reviews of an OLDER head do not lock a newly delivered head out
    of review; ``MAX_REVIEWS_PER_ROW`` still bounds the row as a whole.
    """
    out = []
    for child in children or []:
        if not str(child.get("kind") or "").startswith("review:"):
            continue
        if str(child.get("status") or "") not in DEAD_REVIEW_STATUSES:
            continue
        if str(child.get("status") or "") == "cancelled":
            continue  # cancelled by the system (queue churn, over-limit cleanup): not a failed review, never a lockout
        match = _HEAD_IN_BRIEF.search(str(child.get("description") or ""))
        named = match.group(1).lower() if match else ""
        wanted = str(head or "").strip().lower()
        if not named or not wanted or named.startswith(wanted) or wanted.startswith(named):
            out.append(child)
    return out


#: review children one row may accumulate over its whole life before the bus stops asking: a runaway backstop only
#: (2026-11-14: it was 24 and counted every review of every head, so a row that earned a review per fix round was
#: locked out for good -- 28 of the 42 rows waiting for review held exactly 24 children, 22 of them DONE).
MAX_REVIEWS_PER_ROW = _env_int("HIVE_REVIEW_MAX_PER_ROW", 96)
#: reviews (not cancelled queue churn) one DELIVERED HEAD may earn before the bus stops asking for that head. A new
#: head starts a new count; ``MAX_REVIEWS_PER_ROW`` still bounds the row as a whole. NOT switch-gated: it applies on the
#: dispatch and the admin ``/review`` paths alike (a row at the cap gets no dispatch / 409 ``review_exists``).
MAX_REVIEWS_PER_HEAD = _env_int("HIVE_REVIEW_MAX_PER_HEAD", 12)


#: gate-REFUSED review children (``HIVE_ENGINE_GATE=enforce`` refused them: the check recorded on the child is enforced and
#: not valid) do not count toward ``MAX_REVIEWS_PER_ROW`` / ``MAX_REVIEWS_PER_HEAD``: a worker that cannot sign would
#: otherwise drain a row to the cap with reviews that never counted (the first dry_run tally showed ~48% refused).
#: They are bounded by their own, smaller caps instead; at either one the dispatcher stops asking and records typed
#: evidence (``review_gate_refused``) rather than parking the row quietly.
MAX_REFUSED_PER_HEAD = _env_int("HIVE_REVIEW_MAX_REFUSED_PER_HEAD", 4)
MAX_REFUSED_PER_ROW = _env_int("HIVE_REVIEW_MAX_REFUSED_PER_ROW", 24)
#: refusal classes that mean "this reviewer did not sign" (an unsigned or unverifiable envelope): a re-ask must go to a
#: route that can sign, so it is not offered the STUDIO seat label (a seat that did not sign would be refused again)
UNSIGNED_REFUSAL_CLASSES = frozenset({"no_envelope", "bad_shape", "key_unknown", "bad_signature"})
SEAT_CAPABILITY_PREFIX = "hard:review-seat:"
GATE_PENDING_STALE_REASON = "a signed review of another head stayed pending past the window: the control plane never judged its head; re-review owed"
GATE_REFUSED_CAP_REASON = (
    "review cap: the engine gate refused too many reviews of this head; a person or a reviewer that signs is needed"
)


#: how long a review the gate granted ``pending`` (a signed review that arrived before the control plane's facts caught up
#: with the branch tip) is treated as in flight: no re-ask for it, because the control plane counts it as soon as its facts
#: judge the signed head. Past it the row is stamped with typed evidence (``review_gate_pending_stale``) and asked again.
PENDING_WINDOW_S = float(_env_int("HIVE_REVIEW_PENDING_WINDOW_S", 1800))


def pending_gate_children(children: list[dict], now: float, *, window_s: float | None = None) -> dict:
    """The gate-``pending`` review children of a row: ``{"live": [...], "stale": [...]}`` (newest first), by check age.

    ``live``: the check is younger than the window; ``stale``: older (still pending: the control plane never judged the
    signed head). Read only while the bus enforces (``review_verdict.gate_pending``).
    """
    window = PENDING_WINDOW_S if window_s is None else window_s
    live: list[dict] = []
    stale: list[dict] = []
    for child in children or []:
        if not isinstance(child, Mapping) or not str(child.get("kind") or "").startswith(REVIEW_CHILD_PREFIX):
            continue
        if str(child.get("status") or "").strip().lower() != "done":
            continue
        check = review_verdict.gate_pending(_result(child.get("result")))
        if not check:
            continue
        checked = check.get("checked_at")
        age = (
            now - float(checked)
            if isinstance(checked, (int, float)) and not isinstance(checked, bool)
            else float("inf")
        )
        (live if age <= window else stale).append(child)
    key = lambda c: str(c.get("id") or "")  # noqa: E731 - ids are time-ordered
    return {"live": sorted(live, key=key, reverse=True), "stale": sorted(stale, key=key, reverse=True)}


def gate_refused_check(child: dict) -> dict | None:
    """The recorded engine-gate refusal of one review child (``hive.review_verdict.gate_refusal``), else None."""
    return review_verdict.gate_refusal(_result(child.get("result"))) if isinstance(child, Mapping) else None


def review_cap_reached(
    children: list[dict],
    head: str,
    *,
    row_cap: int | None = None,
    head_cap: int | None = None,
    refused_head_cap: int | None = None,
    refused_row_cap: int | None = None,
) -> str:
    """Which review cap the row is at, or ``''`` (shared by the dispatch and the admin ``/review`` path).

    ``row`` / ``head``: the 96 / 12 caps, counted WITHOUT the gate-refused children. ``refused_head`` /
    ``refused_row``: the refused children's own caps (4 per head, 24 per row). With no enforced refusal recorded
    (the gate off or in dry_run, or nothing refused yet) this is exactly the old two checks. The cap arguments default
    to this module's constants at call time (the admin path passes its own imported names, which tests patch).
    """
    row_cap = MAX_REVIEWS_PER_ROW if row_cap is None else row_cap
    head_cap = MAX_REVIEWS_PER_HEAD if head_cap is None else head_cap
    refused_head_cap = MAX_REFUSED_PER_HEAD if refused_head_cap is None else refused_head_cap
    refused_row_cap = MAX_REFUSED_PER_ROW if refused_row_cap is None else refused_row_cap
    reviews = [c for c in children or [] if str(c.get("kind") or "").startswith(REVIEW_CHILD_PREFIX)]
    refused = [c for c in reviews if gate_refused_check(c)]
    refused_ids = {id(c) for c in refused}
    counted = [c for c in reviews if id(c) not in refused_ids]
    # A cancelled child is the system's own queue churn, never a review attempt: the per-head count and the dead-review
    # count already skip it, so the row caps must too (live 2026-11-15: row 01a1cc71 held 95 children, 89 of them
    # cancelled, and sat one child from the 96 cap with six real reviews).
    live_counted = [c for c in counted if str(c.get("status") or "") != "cancelled"]
    if len(live_counted) >= row_cap:
        return "row"
    if len(reviews_for_head(counted, head)) >= head_cap:
        return "head"
    if len(reviews_for_head(refused, head)) >= refused_head_cap:
        return "refused_head"
    if len([c for c in refused if str(c.get("status") or "") != "cancelled"]) >= refused_row_cap:
        return "refused_row"
    return ""


def gate_refusal_summary(children: list[dict], head: str) -> dict:
    """Typed evidence of the gate-refused reviews of ``head``: ``{head, count, classes, sources, prefer_signing}``."""
    refused = [c for c in reviews_for_head(children, head) if gate_refused_check(c)]
    checks = [gate_refused_check(c) or {} for c in refused]
    classes = sorted({str(c.get("class") or "") for c in checks if c.get("class")})
    return {
        "head": str(head or ""),
        "count": len(refused),
        "classes": classes,
        "sources": sorted({str(c.get("source") or "") for c in checks if c.get("source")}),
        "hosts": sorted(
            {
                str(c["source"]).partition(":")[2].partition("/")[0]
                for c in checks
                if c.get("source") and ":" in str(c["source"])
            }
        ),
        "prefer_signing": any(cls in UNSIGNED_REFUSAL_CLASSES for cls in classes),
        "children": [str(c.get("id") or "") for c in refused][-MAX_REFUSED_PER_HEAD:],
    }


def _head_of_review_child(child: dict) -> str:
    """The head a review child covered: the one its brief names, else the one its own result records ('' if neither)."""
    match = _HEAD_IN_BRIEF.search(str(child.get("description") or ""))
    if match:
        return match.group(1).lower()
    result = child.get("result")
    if not isinstance(result, dict):
        return ""
    return (
        review_verdict.reviewed_head_of_artifact_child(result)
        or _text((child_verdict(result) or {}).get("head"))
        or _text((child_verdict(result) or {}).get("head_sha"))
        or ""
    ).lower()


def reviews_for_head(children: list[dict], head: str) -> list[dict]:
    """The review children of ``head`` that count against its per-head cap (2026-11-14).

    Every review child that covered the head -- the one its brief names (``at HEAD <sha>``), else the one its own
    verdict records -- whatever its outcome, except ``cancelled`` ones: those are the system's own churn (queue
    cleanup, report disposition), never a review attempt (the rule :func:`dead_reviews_for_head` applies). A child
    that names NO head anywhere (the doctor's ``at HEAD (resolve and report)`` briefs, legacy briefs) is unattributable
    and does not count against ANY head: counted against every head it locked a row on each future head for good, so
    the per-head cap became a lifetime cap. It still counts toward ``MAX_REVIEWS_PER_ROW``. A row with no delivered
    head has nothing to attribute to, so every review counts.
    """
    out = []
    wanted = str(head or "").strip().lower()
    for child in children or []:
        if not str(child.get("kind") or "").startswith(REVIEW_CHILD_PREFIX):
            continue
        if str(child.get("status") or "") == "cancelled":
            continue
        if not wanted:
            out.append(child)
            continue
        named = _head_of_review_child(child)
        if named and (named.startswith(wanted) or wanted.startswith(named)):
            out.append(child)
    return out


async def _child_state(tx, job_id: str) -> tuple[str, dict] | None:
    """``(status, result)`` of the job ``job_id``, or ``None`` when no such row exists."""
    if not job_id:
        return None
    async with tx.execute("SELECT status, result FROM jobs WHERE id=?", (job_id,)) as cursor:
        row = await cursor.fetchone()
    return None if row is None else (str(row[0] or ""), _result(row[1]))


def finished_marker_stands(status: str, child_result, *, judged_head: str | None) -> bool:
    """Whether a marker child that ENDED stands for the row's review (2026-11-12).

    A ``done`` review child is the row's review only when its own result holds a
    structured verdict the reconciler did not refuse (no ``failure_reason``:
    ``review_unverified`` is one) and that verdict covers the judged head -- the
    head the child's artifact push reviewed (``reviewed_head_of_artifact_child``),
    else the head the verdict names; a verdict naming no head is not disproved.
    Live 2026-11-12: 40 rows a tick were refused ``review_exists`` on a marker that
    had ended ``done`` with ``review_unverified`` and no reconciled verdict, or with
    an approve of the child's OWN push head (a doctor-era child); the parent's
    evidence stayed empty, so the stale check never dropped the marker and nothing
    reviewed the row again. A status that is not ``done`` keeps the old answer:
    active stands, dead does not.
    """
    if str(status or "") != "done":
        return str(status or "") not in DEAD_REVIEW_STATUSES
    result = _result(child_result)
    if _text(result.get("failure_reason")):
        return False
    if review_verdict.gate_refusal(result):
        # the engine gate refused this review under enforce (recorded on the child): it is no review of the row, so
        # the marker is dropped and the row is asked again, exactly like a child that ended without a verdict
        return False
    verdict = child_verdict(result)
    if verdict is None:
        return False
    head = review_verdict.reviewed_head_of_artifact_child(result) or _text(
        verdict.get("head") or verdict.get("head_sha")
    )
    wanted = str(judged_head or "").strip()
    if not head or not wanted:
        return True
    return review_verdict.same_sha(head, wanted)


async def _child_status(tx, job_id: str) -> str | None:
    """The status of the job ``job_id``, or ``None`` when no such row exists.

    Only the status is read: every caller here asks "does this child still
    exist, and did it end without a verdict?", never for the whole record. The
    ``None`` return is the missing-row case and is deliberately distinct from
    the empty string a row with a blank status would yield.
    """
    if not job_id:
        return None
    async with tx.execute("SELECT status FROM jobs WHERE id=?", (job_id,)) as cursor:
        row = await cursor.fetchone()
    return None if row is None else str(row[0] or "")


def rereview_dispatched_for_head(result: dict, *, judged_head: str | None = None) -> bool:
    """Whether a re-review of the judged head has already been dispatched.

    The doctor records the same ``result.re_review_head`` (one re-review per
    (row, head) survives a restart), so neither path can re-ask for the head it
    already re-reviewed.  ``judged_head`` is the head the row is judged at
    (``hive.cp.heads``); without it the row's own ``result.head_sha`` is.
    """
    if not isinstance(result, dict):
        return False
    delivered = judged_head or review_verdict.delivered_head({}, result) or ""
    return bool(delivered) and review_verdict.same_sha(result.get("re_review_head"), delivered)


def protected_review_row(job: dict) -> bool:
    return doctor_decline_paths.review_is_never_act(job)


LEGACY_DISPATCH_ENV = "HIVE_LEGACY_REVIEW_DISPATCH"


def legacy_review_dispatch_enabled(env=None) -> bool:
    """Whether a row entering ``needs-review`` still gets its review child from the bus itself.

    ``HIVE_LEGACY_REVIEW_DISPATCH=off`` hands that job to the control-plane reviewer
    loop (INBOX 33, operator 2026-11-05: the loop replaces the old path). The loop's
    own endpoint calls :func:`dispatch_needs_review` directly and is not gated, and
    both paths share one idempotency key, so a switch-over cannot create two reviews.
    """
    raw = str((os.environ if env is None else env).get(LEGACY_DISPATCH_ENV) or "").strip().lower()
    return raw not in {"off", "0", "false", "no"}


async def _close_nothing_to_review(
    tx,
    repository,
    job_id: str,
    status: str,
    result: dict,
    reason: str,
    closure: dict,
    *,
    emit_event=None,
) -> None:
    """Close the row (done + closure_evidence) instead of dispatching a review.

    Operator 2026-11-10: "close the review as nothing-to-review/merged with
    evidence instead of running zoder". Same transaction as the enclosing
    transition: "never commit a needs-review transition with half a dispatch"
    applies to the close too.
    """
    result["closure_evidence"] = closure
    result["doctor_reason"] = f"review closed ({reason}): nothing to review at this head"
    updated = await repository.patch_job_status(
        tx, job_id, sets={"status": "done", "result": json.dumps(result)}, expected_status=status
    )
    if not updated:
        raise RuntimeError("review parent status changed concurrently")
    if emit_event:
        await emit_event(tx, "job.done", {"id": job_id, "closure": reason, "closure_evidence": closure}, commit=False)


async def evidence_reviewer_model(tx, result: dict) -> str | None:
    """The model of the review child the row's evidence names (``review_job_id``), or None.

    The child's own structured verdict (``result.reviewer``) wins over its claimed model.
    """
    evidence = result.get("review_evidence") if isinstance(result, dict) else None
    if not isinstance(evidence, dict):
        return None
    child_id = str(evidence.get("review_job_id") or "").strip()
    if not child_id:
        return None
    async with tx.execute("SELECT claimed_model, result FROM jobs WHERE id=?", (child_id,)) as cursor:
        row = await cursor.fetchone()
    if not row:
        return None
    claimed, raw = row[0], row[1]
    try:
        child = json.loads(raw) if isinstance(raw, str) and raw else (raw or {})
    except (TypeError, ValueError):
        child = {}
    reviewer = child.get("reviewer") if isinstance(child, dict) else None
    if isinstance(reviewer, dict) and reviewer.get("model"):
        return str(reviewer["model"])
    return str(claimed or "").strip() or None


#: The machine-readable reasons a review dispatch can refuse a row (punchlist J1/J13, 2026-11-24).
#: The HTTP answer keeps its 409 ``not_reviewable`` detail for every client; this token names WHY,
#: so the reviewer loop records the real cause instead of retrying a row that cannot be reviewed.
BLOCK_REASONS = frozenset(
    {
        "status_not_reviewable",
        "seat_diff_too_large",
        "triage_row",
        "never_reviewed",
        "protected_row",
        "rereview_running",
        "already_covered",
        "empty_diff_closed",
        "invalid_base",
        "head_unresolved",
        "head_moved",
        "pending_gate",
    }
)

#: ``review_intent`` gate states that map onto a block reason of their own; every other gate state
#: (pending, facts_unavailable, base_missing, needs_rebase, ...) is a gate still holding the row.
_GATE_STATE_REASONS = {
    "invalid_base": "invalid_base",
    "head_moved": "head_moved",
    "head_unresolved": "head_unresolved",
    "empty_diff": "empty_diff_closed",
    "protected_head": "protected_row",
}


def gate_block_reason(state) -> str:
    """The block reason for a ``review_intent`` gate state (or exhaustion); never raises."""
    return _GATE_STATE_REASONS.get(str(state or "").strip(), "pending_gate")


def _blocked(block_reason: dict | None, reason: str, *, doctor_reason: str = "") -> None:
    """Record the refusal on the caller's dict (when one was given), then return None.

    ``block_reason`` is an OUT parameter, not a local: the caller owns a fresh dict per call
    and the dispatch writes exactly one COMPLETE record into it when it makes no child --
    ``reason`` and ``doctor_reason`` are always written together, so a reused dict can never
    carry a stale half-record from an earlier call. The dict is never read, and a successful
    dispatch leaves it untouched.
    """
    if block_reason is not None:
        block_reason["reason"] = reason
        block_reason["doctor_reason"] = doctor_reason
    return None


async def _refusal_state_of(tx, job_id: str) -> tuple[str, str]:
    """The ``(review_intent.state, doctor_reason)`` the row now records; ``("", "")`` when gone.

    Read back after the typed-evidence write so the refusal carries the SAME state the row
    records. A row deleted mid-dispatch (``fetchone() is None``), a result column that is not
    a JSON object, or a ``review_intent`` that is not a dict all answer ``("", "")`` -- this
    never raises; the caller falls back to the gate's own state token.
    """
    async with tx.execute("SELECT result FROM jobs WHERE id=?", (job_id,)) as cursor:
        row = await cursor.fetchone()
    if row is None:
        return "", ""
    fresh = _result(row[0])
    intent = fresh.get("review_intent")
    state = str(intent.get("state") or "") if isinstance(intent, dict) else ""
    return state, str(fresh.get("doctor_reason") or "")


def _review_range_brief(branch, head, base):
    return (
        "READ-ONLY review. Do not modify any file, branch, or commit. "
        f"Review branch {branch or '(see job)'} at HEAD {head} against base {base or '(default)'}. "
    )


class ReviewHeadMismatch(Exception):
    """The would-be review differs from the commit observed by the requesting loop."""


def _brief_reviews_range(description, branch, head, base):
    brief = review_policy.review_brief_mode(description or "", automatic=True)
    return brief.startswith(_review_range_brief(branch, head, base))


async def child_reviews_head(tx, parent_id, child_id, expected_head):
    """Check the actual stored brief, including when a completed child was reused."""
    async with tx.execute(
        "SELECT c.base_branch,c.description,p.repo,p.head_branch,p.base_branch FROM jobs c JOIN jobs p ON p.id=? "
        "WHERE c.id=? AND c.kind LIKE 'review:%' AND c.repo=p.repo AND c.head_branch=p.head_branch",
        (parent_id, child_id),
    ) as cursor:
        child = await cursor.fetchone()
    if not child:
        return False
    child_base, description, repo, branch, base = child
    if review_intent.enabled() and review_intent.supported(tx):
        base = await review_intent.review_base(tx, parent_id, repo, branch, base)
    return child_base == base and _brief_reviews_range(description, branch, expected_head, base)


async def measure_reported_empty(repository, parent_id, head):
    """Check a reported empty range against the catalog before taking the bus writer lock."""
    async with repository.connection() as tx:
        async with tx.execute("SELECT repo,head_branch,base_branch,result FROM jobs WHERE id=?", (parent_id,)) as cursor:
            row = await cursor.fetchone()
        if not row:
            return None
        repo, branch, base, raw = row
        if not repo or not valid_branch_name(branch):
            return None
        if review_intent.enabled() and review_intent.supported(tx):
            base = await review_intent.review_base(tx, parent_id, repo, branch, base)
        result = _result(raw)
        reported = str(result.get("head_sha") or "").lower() == head and empty_diff_close_reason(
            {"result": result, "head_branch": branch}
        )
        if not reported:
            async with tx.execute(
                "SELECT description,result FROM jobs WHERE parent_job_id=? AND kind LIKE 'review:%' AND repo=? "
                "AND head_branch=? AND COALESCE(base_branch,'')=? AND status IN "
                "('failed','cancelled','dead-letter','dead_letter','needs-review') "
                "ORDER BY started_at DESC,id DESC LIMIT 1000",
                (parent_id, repo, branch, base or ""),
            ) as cursor:
                reported = any(
                    _brief_reviews_range(description, branch, head, base) and evidence_says_nothing_to_review(_result(raw))
                    for description, raw in await cursor.fetchall()
                )
    if not reported:
        return None
    try:
        evidence = await asyncio.to_thread(review_preflight.measure, repo, branch, head, base)
    except (ValueError, OSError, RuntimeError, subprocess.SubprocessError):
        return None
    return (repo, branch, base, evidence)


def _missing_source_reported_at(children, parent_id, key, base, now):
    """A pinned seat reported Git's missing source ref. Only a newer catalog probe can clear it."""
    _, repo, branch, head = key
    if not valid_branch_name(branch) or (base and not valid_branch_name(base)):
        return None
    prefix = _review_range_brief(branch, head, base)
    missing = f"seatreview: diff host: fatal: couldn't find remote ref refs/heads/{branch}"
    latest = None
    for child in children:
        if (
            child.get("parent_job_id") != parent_id
            or child.get("repo") != repo
            or child.get("head_branch") != branch
            or child.get("base_branch") != base
            or child.get("status") not in ("cancelled", "failed")
            or child.get("preferred_models") != [review_seat_size.AGY]
            or not isinstance(child.get("required_capabilities"), list)
            or "hard:review-seat:agy" not in child["required_capabilities"]
            or not review_policy.review_brief_mode(str(child.get("description") or ""), automatic=True).startswith(prefix)
        ):
            continue
        result = _result(child.get("result"))
        ended = child.get("ended_at")
        if (
            result.get("via") == "seatreview"
            and result.get("driver") == "agy"
            and result.get("reviewer_route") == review_seat_size.AGY
            and result.get("failure_reason") in ("report_dead", "review_unprovable")
            and all(result[field] == head for field in ("dispatch_head", "reviewed_head", "head_sha") if field in result)
            and result.get("error") in (missing, missing + "\nfatal: the remote end hung up unexpectedly")
            and type(ended) in (int, float)
            and 0 < ended <= now
        ):
            latest = max(latest or 0, ended)
    return latest


async def dispatch_needs_review(
    tx,
    repository,
    job_id: str,
    *,
    now: float,
    emit_event=None,
    preferred_models: list[str] | None = None,
    statuses: tuple[str, ...] = ("needs-review",),
    judged_head: str | None = None,
    expected_head: str | None = None,
    empty_measurement=None,
    required_capabilities: list[str] | None = None,
    automatic: bool = True,
    reuse_inputs=None,
    after_commit: list | None = None,
    block_reason: dict | None = None,
    base: str | object | None = None,
) -> str | None:
    """Insert child + parent marker atomically, preserving delivered evidence.

    ``statuses`` is the set of parent statuses that may be reviewed.  Only the control plane widens it (to include
    ``done``: a worker-finished branch that is not yet merged, 2026-11-06); the doctor keeps ``needs-review``.

    ``judged_head`` is the head the row is judged at (``hive.cp.heads``: the
    facts' delivered head, the branch tip when the branch moved); without it the
    row's own ``result.head_sha`` is -- which is the fresh delivery at a
    transition.  The re-review of a moved row MUST pass the judged head: a pin
    at the stale result head can never be covered by the verdict it earns (the
    24-review-cap stuck rows, 2026-11-09).

    This internal queue repair deliberately has no author/provider family pin.
    ``preferred_models`` is the control-plane reviewer's route pin (INBOX 21):
    the child is created with that model preference when one is given, and with
    none (the doctor's own path) otherwise -- one dispatch, one idempotency key.
    A unique-dedup conflict propagates: the enclosing transition rolls back and
    can be retried; never commit a needs-review transition with half a dispatch.

    ``required_capabilities`` (2026-11-10) is written on a NEW child only: a STUDIO seat route's
    ``hard:review-seat:<seat>`` label, so only the seat daemon can claim the child.

    ``block_reason`` (punchlist J1/J13, 2026-11-24): an OUT parameter -- pass a fresh dict per
    call. When the dispatch makes no child it writes one complete record: ``reason`` (one of
    :data:`BLOCK_REASONS`, naming WHY) and ``doctor_reason`` (the row's own wording, ``""``
    when the branch has none), always together so a reused dict cannot carry a stale
    half-record. The gate-state branches read the row's ``result.review_intent.state`` back.
    The dict is never read, and a created child leaves it untouched. The return value is
    unchanged -- the child id, or None -- so every existing caller keeps working.
    """
    async with tx.execute(
        "SELECT status, kind, result, repo, head_branch, base_branch, project, priority, submitter_urn FROM jobs WHERE id=?",
        (job_id,),
    ) as cursor:
        row = await cursor.fetchone()
    if not row or row[0] not in statuses:
        return _blocked(block_reason, "status_not_reviewable")
    # ``base_branch`` is the row's own base branch -- what the child is submitted
    # against, and the default gate target. The ``base`` parameter is an explicit
    # gate override: ``None`` (the ordinary dispatch) gates against ``base_branch``;
    # an explicit value (admin submit/reroute passes review_intent.NO_GATE) is used
    # verbatim -- the bus-only store lacks the control-plane lifecycle facts the
    # gate needs, so that path bypasses it.
    status, kind, raw, repo, branch, base_branch, project, priority, submitter = row
    # Triage rows are remediation reports, not branches to review.
    if str(kind or "").startswith("triage:"):
        return _blocked(block_reason, "triage_row")
    result = json.loads(raw) if isinstance(raw, str) and raw else (raw or {})
    if not isinstance(result, dict):
        result = {}
    # The row's branch and repo are part of "what row is this": lane B is
    # decided by any of them, so the dispatch must see them all (audit F5).
    job = {
        "id": job_id,
        "kind": kind,
        "status": status,
        "project": project,
        "repo": repo,
        "head_branch": branch,
        "result": result,
    }
    # Lane B (the owner's), and a review or verify child, are NEVER reviewed:
    # the shared predicate is the doctor's, so the two callers cannot disagree.
    # A review-kind row keeps its existing child through the
    # ``auto_review_job_id`` short-circuit above (that is reconciliation); what
    # this refuses is a NEW child for a row that is itself a review -- the
    # unbounded review-of-review chain, and a review child is evidence, not work.
    if doctor_decline_paths.never_reviewed_row(job):
        return _blocked(block_reason, "never_reviewed")
    if protected_review_row(job):
        return _blocked(block_reason, "protected_row")
    # INBOX 40: an approval that does not cover the judged head is a
    # RE-REVIEW, not a row that already has its review. The evidence stays on the
    # row (the dashboard shows why the approval is stale).
    delivered = judged_head or review_verdict.delivered_head(job, result) or ""
    use_intent = repo and branch and review_intent.supported(tx) and review_intent.enabled()
    if use_intent:
        delivered = await review_intent.delivery_head(project, repo, branch, result, delivered) or ""
    if expected_head is not None and (not repo or not branch or str(delivered).lower() != expected_head):
        raise ReviewHeadMismatch
    if use_intent:
        base_branch = await review_intent.review_base(tx, job_id, repo, branch, base_branch)
    stale = stale_review_reason(
        result,
        judged_head=delivered or None,
        # the author's own family is not the row's review (2026-11-11): the same
        # test the merge gate applies, or a family approve deadlocks here
        author_model=legacy_author_model(job, result) or None,
        reviewer_model=await evidence_reviewer_model(tx, result),
    )
    reask_after = ""
    if stale is not None and rereview_dispatched_for_head(result, judged_head=delivered or None):
        # one re-review per (row, head): the sweep may run again before the new
        # child lands, and that is not a new ask -- unless that child is gone (a
        # purge), which is the same strand the auto_review_job_id path fixes
        marker = str(result.get("auto_review_job_id") or "").strip()
        marker_status = ""
        if marker:
            async with tx.execute("SELECT status FROM jobs WHERE id=?", (marker,)) as marker_cursor:
                marker_row = await marker_cursor.fetchone()
            marker_status = str(marker_row[0] or "") if marker_row else ""
        if marker_status in _REVIEW_CHILD_ACTIVE:
            return _blocked(block_reason, "rereview_running")  # the re-review of this head is still running
        # the re-review child is gone, or it FINISHED and its evidence still does not cover the head
        # (live 2026-11-06: the review job had advanced the branch): ask again, keyed past that child
        result.pop("re_review_head", None)
        reask_after = marker
        result["doctor_reason"] = (
            f"re-review child {marker} ended {marker_status} without covering the head; asking again"
            if marker_status
            else f"re-review child {marker or '(unrecorded)'} is gone; asking again"
        )
    if (result.get("review_evidence") or result.get("verdict")) and stale is None:
        return _blocked(block_reason, "already_covered")
    # Operator 2026-11-10: "before dispatching a review, if head is already in
    # the base (or the diff is empty) close the review as nothing-to-review/
    # merged with evidence instead of running zoder". This completes the
    # 2026-11-03 empty-delivery guard (01a1a219: an empty run filed needs-review
    # got an auto review that "approved" the base commit): the row now lands
    # done + closure_evidence and no review child is ever created.
    close = None
    if expected_head is None:
        close = None if use_intent and review_intent.stranded_delivery(result) else empty_diff_close_reason(job)
    elif empty_measurement and empty_measurement[:3] == (repo, branch, base_branch):
        evidence = empty_measurement[3]
        if evidence["state"] == "head_moved":
            raise ReviewHeadMismatch
        if evidence["state"] == "empty_diff" and evidence["head_sha"] == expected_head:
            # Both mutable refs must still name the measured commits when the row closes.
            source, target = await asyncio.gather(
                asyncio.to_thread(review_preflight.branch_tip, repo, branch),
                asyncio.to_thread(review_preflight.branch_tip, repo, evidence["base_branch"]),
            )
            if source != expected_head:
                raise ReviewHeadMismatch
            if target == evidence["base_sha"]:
                close = "nothing_to_review", {
                    **evidence, "head_branch": branch, "reason": "nothing_to_review", "by": "review_dispatch/close",
                }
    if close is not None:
        await _close_nothing_to_review(
            tx, repository, job_id, status, result, close[0], close[1], emit_event=emit_event
        )
        return _blocked(block_reason, "empty_diff_closed")
    recorded = str(result.get("auto_review_job_id") or "").strip()
    if recorded and stale is not None:
        # The marker names the review of an older head: drop the marker (the
        # evidence stays) and fall through to a re-review of the delivered head.
        result.pop("auto_review_job_id", None)
        result["doctor_reason"] = f"stale auto review {recorded}: {stale}"
        recorded = ""
    dropped_marker = ""
    if recorded:
        # Either way the marker is dropped and the dispatch falls through to a
        # real child, which the code below creates and records as the new
        # marker. The marker is therefore never cleared WITHOUT being replaced
        # in the same transaction: "clear it and ask again" is one step, not
        # two, so a cleared marker can never be observed on a committed row.
        #
        # The dropped marker also keys the retry, so the new review cannot
        # collide with the old job's dedup key (the old row may still be there,
        # under a key that no longer fits what this dispatch is doing).
        state = await _child_state(tx, recorded)
        child = None if state is None else state[0]
        if state is None:
            dropped_marker = recorded
            result.pop("auto_review_job_id", None)
            result["doctor_reason"] = f"stale auto review {recorded} no longer exists"
        elif finished_marker_stands(child, state[1], judged_head=delivered or None):
            # the marker names a live review (queued/offered/claimed/running)
            # or a finished one (done) whose verdict covers the head: that IS this row's review
            return recorded
        elif child == "done":
            # finished, but with no verdict for this head (refused by the reconciler, or an approve of another
            # head): the review of this row never happened (2026-11-12)
            dropped_marker = recorded
            result.pop("auto_review_job_id", None)
            result["doctor_reason"] = f"auto review {recorded} ended done without a verdict for this head; asking again"
        else:
            dropped_marker = recorded
            result.pop("auto_review_job_id", None)
            result["doctor_reason"] = f"auto review {recorded} ended {child}; asking again"
    total, children = await repository.list_jobs(tx, parent_job_id=job_id, limit=1000)
    all_review_children = [child for child in children if str(child.get("kind") or "").startswith(REVIEW_CHILD_PREFIX)]
    pending = pending_gate_children(all_review_children, now)
    if pending["live"] and not any(str(c.get("status") or "") in _REVIEW_CHILD_ACTIVE for c in all_review_children):
        # a signed review of the branch tip arrived before the control plane's facts did: it is the row's review in
        # waiting, not a missing one. A re-ask would only produce another pending review (churn against the per-head cap).
        return str(pending["live"][0].get("id") or "") or None
    if pending["stale"]:
        stale_child = pending["stale"][0]
        stale_check = review_verdict.gate_pending(_result(stale_child.get("result"))) or {}
        evidence = {
            "child": str(stale_child.get("id") or ""),
            "signed_head": str(stale_check.get("envelope_head") or ""),
            "judged_head": str(stale_check.get("expected_head") or ""),
            "checked_at": stale_check.get("checked_at"),
            "window_s": PENDING_WINDOW_S,
            "reason": GATE_PENDING_STALE_REASON,
        }
        result["review_gate_pending_stale"] = evidence
        await _record_gate_typed_evidence(tx, repository, job_id, status, raw, "review_gate_pending_stale", evidence)
    dead_children = [c for c in all_review_children if str(c.get("status") or "") in DEAD_REVIEW_STATUSES]
    # a finished child with no verdict for this head is not a review to reuse either (2026-11-12): reusing it
    # re-recorded the dropped marker as "the review" and the row was never asked again
    review_children = [
        c
        for c in all_review_children
        if finished_marker_stands(str(c.get("status") or ""), c.get("result"), judged_head=delivered or None)
    ]
    dead_for_head = dead_reviews_for_head(all_review_children, delivered)
    if expected_head is None and any(evidence_says_nothing_to_review(_result(child.get("result"))) for child in dead_for_head):
        # The review of THIS head already ran and zoder found nothing to review
        # (empty diff / head in the base): close with evidence instead of
        # running zoder again -- the endless reviewer_unavailable retry (live
        # 2026-11-10: the freebuff FB1008 review children).
        close = empty_diff_close_reason(job) or (
            "nothing_to_review",
            {
                "head_sha": str(result.get("head_sha") or delivered or "").strip(),
                "head_branch": str(branch or "").strip(),
                "reason": "nothing_to_review",
                "by": "review_dispatch/close",
            },
        )
        await _close_nothing_to_review(
            tx, repository, job_id, status, result, close[0], close[1], emit_event=emit_event
        )
        return _blocked(block_reason, "empty_diff_closed")
    if not review_children and len(dead_for_head) >= MAX_DEAD_REVIEW_RETRIES:
        return _blocked(block_reason, "pending_gate")
    refusals = gate_refusal_summary(all_review_children, delivered) if delivered else {"count": 0}
    if not any(str(c.get("status") or "") in _REVIEW_CHILD_ACTIVE for c in all_review_children):
        cap = review_cap_reached(all_review_children, delivered)
        if cap in ("refused_head", "refused_row"):
            # the gate refused this many reviews and nothing signs: stop asking, and say so on the row (typed evidence
            # the dashboard and the escalation ladder read; the admin path answers 409 ``review_exists``, which the
            # refused-review timer counts) instead of parking it quietly
            await _record_gate_refused_cap(
                tx,
                repository,
                job_id,
                status,
                raw,
                {**refusals, "cap": cap, "reason": GATE_REFUSED_CAP_REASON},
            )
            return _blocked(block_reason, "pending_gate")
        if cap:
            return _blocked(block_reason, "pending_gate")
    live = next(
        (child for child in review_children if str(child.get("status") or "") in _REVIEW_CHILD_ACTIVE),
        None,
    )
    if live is not None:
        # a review is in flight for this row: it is the answer for now, stale
        # approval or not (a second active child is a duplicate, not a review)
        child_id = live["id"]
    elif stale is None:
        child_id = next((child["id"] for child in review_children), None)
    else:
        # the child that exists reviewed an older head: this row needs a new one
        child_id = None
    if total > len(children) and not child_id:
        raise RuntimeError("incomplete review child listing")
    created = False
    if not child_id:
        # Time-ordered like every other job id: the cp age helpers read the
        # first 12 hex characters as the creation clock, and id order is the
        # display order (live 2026-11-07: a random id made 85 of 101 review
        # children un-ageable -- a queued child read as decades old or as new).
        child_id = uuidv7()
        key = review_intent.identity(project, repo, branch, delivered)
        if repo and branch and review_intent.enabled() and review_intent.supported(tx) and key is None:
            await _record_gate_typed_evidence(
                tx,
                repository,
                job_id,
                status,
                raw,
                "review_intent",
                {"reason": "head_unresolved", "head_branch": branch},
            )
            return _blocked(block_reason, "head_unresolved")
        reused = await reuse_intent_verdict(
            tx,
            repository,
            key,
            job_id,
            base_branch,
            now=now,
            emit_event=emit_event,
            reuse_inputs=reuse_inputs,
            after_commit=after_commit,
        )
        if reused:
            return reused
        if (preferred_models == [review_seat_size.AGY]
                and await asyncio.to_thread(review_seat_size.known_oversize, job_id, repo, branch,
                                            base_branch, delivered, all_review_children)):
            return _blocked(block_reason, "seat_diff_too_large")
        # Pinned admin submissions normally skip the Git preflight. An automatic retry after a
        # seat lost this exact source must first prove the range exists in its catalogued repository.
        gate = {"base": base_branch if base is None else base}
        if automatic and key:
            missing_at = _missing_source_reported_at(all_review_children, job_id, key, base_branch, now)
            if missing_at is not None:
                if base is review_intent.NO_GATE:
                    gate["base"] = base_branch
                gate["source_missing_at"] = missing_at
        refusal = await review_intent.reserve(tx, key, child_id, **gate)
        if refusal == review_intent.EXHAUSTED or refusal in review_intent.GATE_STATES:
            await review_intent.bind_parent(
                tx,
                key,
                job_id,
                resume=(
                    refusal in {"pending", "facts_unavailable", *review_intent.REF_GATE_STATES}
                    and not preferred_models
                    and not required_capabilities
                    and statuses == ("needs-review",)
                ),
            )
            await _record_gate_typed_evidence(
                tx,
                repository,
                job_id,
                status,
                raw,
                "review_intent",
                await review_intent.disposition(tx, key, refusal),
            )
            # The typed evidence just written names the gate state on the row
            # (result.review_intent.state, with doctor_reason beside it): read it back so the
            # refusal carries the SAME state the row now records (punchlist J1/J13). A row
            # deleted mid-dispatch or an unreadable result answers ("", "") and the gate's
            # own state token is the fallback -- never a crash.
            state, doctor_reason = await _refusal_state_of(tx, job_id)
            return _blocked(block_reason, gate_block_reason(state or refusal), doctor_reason=doctor_reason)
        if refusal:
            # The owning parent reconciles the in-flight verdict. A subsequent
            # tick evaluates this parent's own author and quorum requirements.
            return _blocked(block_reason, "rereview_running")
        created = True
        head = delivered or result.get("head_sha") or "(resolve and report)"
        review_kind = REVIEW_CHILD_PREFIX + str(kind).removeprefix(REVIEW_CHILD_PREFIX)
        description = (
            _review_range_brief(branch, head, base_branch)
            + "Return structured verdict JSON with verdict (approve | request-changes | blocked), "
            f"reason and head_sha (the exact commit reviewed). Reviewed job id: {job_id}. No commits expected."
            + REVIEW_STANDARD
        )
        description = review_policy.review_brief_mode(description, automatic=automatic)
        if stale is not None:
            description += f" This is a re-review: {stale}."
        if refusals.get("count"):
            description += (
                f" {refusals['count']} earlier review(s) of this head were refused by the engine gate "
                f"({', '.join(refusals.get('classes') or ['unknown'])}; refused on: "
                f"{', '.join(refusals.get('hosts') or ['unknown'])}): the verdict must be signed "
                "(review_envelope) or it is refused again; a host that cannot sign should leave this review to one that can."
            )
            if refusals.get("prefer_signing"):
                # an unsigned reviewer was refused: the re-ask must not go back to a STUDIO seat that did not sign
                required_capabilities = [
                    label for label in required_capabilities or [] if not str(label).startswith(SEAT_CAPABILITY_PREFIX)
                ] or None
        if automatic and review_policy.require_unmetered_review() and not any(
            str(c).startswith("hard:review-seat:") or c in review_policy.paid_review.HARD_CAPS
            for c in required_capabilities or []
        ):
            required_capabilities = list(dict.fromkeys([*(required_capabilities or []), "hard:" + review_policy.UNMETERED_REVIEW_CAP]))
        await repository.submit_job(
            tx,
            id=child_id,
            submitter_urn=submitter,
            parent_job_id=job_id,
            kind=review_kind,
            description=description,
            priority=review_priority(priority),
            started_at=now,
            repo=repo,
            head_branch=branch,
            base_branch=base_branch,
            project=project,
            max_retries=2,
            max_cost_tier="C",
            preferred_models_json=(
                json.dumps([str(model) for model in preferred_models]) if preferred_models else None
            ),
            required_capabilities_json=(
                json.dumps([str(label) for label in required_capabilities]) if required_capabilities else None
            ),
            dedup_hash=dedup_key(
                idempotency_key=(
                    (
                        f"{review_verdict.rereview_key(job_id, delivered)}:after:{reask_after[:12]}"
                        if reask_after
                        else review_verdict.rereview_key(job_id, delivered)
                    )
                    if stale is not None
                    else (
                        f"needs-review-followup:{job_id}:retry{len(dead_children)}:{dropped_marker}"
                        if dead_children or dropped_marker
                        else f"needs-review-followup:{job_id}"
                    )
                )
            ),
        )
        if emit_event:
            await emit_event(
                tx,
                "job.queued",
                {"id": child_id, "kind": review_kind, "parent_job_id": job_id, "priority": review_priority(priority)},
                commit=False,
            )
    if created:
        # a review child that ended needs-review without a verdict is replaced by the one just created:
        # close it so it does not sit in the triage queue for ever (live 2026-11-06: 2053a288, dbc9d9b9)
        for old in dead_children:
            if str(old.get("status") or "") == "needs-review" and str(old.get("id") or "") != child_id:
                await repository.patch_job_status(
                    tx, str(old["id"]), sets={"status": "cancelled"}, expected_status="needs-review"
                )
    result.pop("review_intent", None)
    result["auto_review_job_id"] = child_id
    if refusals.get("count"):
        result["review_gate_refusals"] = refusals
    if stale is not None and not created:
        # The child in flight reviews an OLDER head: reusing it is not the
        # re-review of what was delivered, so the (row, head) fact stays unset
        # and the next sweep after it finishes can still ask.
        result["doctor_reason"] = f"auto review in flight {child_id} for an older head: {stale}"
    elif stale is not None:
        # The head this re-review covers: the durable half of "one re-review per
        # (row, head)", beside the child's own head-keyed dedup.
        result["re_review_head"] = delivered
        result["doctor_reason"] = f"re-review: {stale}; auto review submitted {child_id}"
    else:
        result["doctor_reason"] = f"auto review submitted {child_id}"
    updated = await repository.patch_job_status(tx, job_id, sets={"result": json.dumps(result)}, expected_status=status)
    if not updated:
        raise RuntimeError("review parent status changed concurrently")
    return child_id


async def _record_gate_refused_cap(tx, repository, job_id: str, status: str, raw, evidence: dict) -> None:
    """Write ``review_gate_refused`` (and the reason) on the parent once; the rest of the row is left as loaded."""
    await _record_gate_typed_evidence(
        tx, repository, job_id, status, raw, "review_gate_refused", evidence, reason=GATE_REFUSED_CAP_REASON
    )


async def _record_gate_typed_evidence(
    tx, repository, job_id: str, status: str, raw, field: str, evidence: dict, *, reason: str | None = None
) -> None:
    """Write one typed evidence field on the parent once (idempotent); the rest of the row is left as loaded."""
    fresh = _result(raw)
    if fresh.get(field) == evidence:
        return
    fresh[field] = evidence
    fresh["doctor_reason"] = reason or str(evidence.get("reason") or fresh.get("doctor_reason") or "")
    updated = await repository.patch_job_status(tx, job_id, sets={"result": json.dumps(fresh)}, expected_status=status)
    if not updated:
        raise RuntimeError("review parent status changed concurrently")


def _result(raw) -> dict:
    if isinstance(raw, dict):
        return dict(raw)
    if isinstance(raw, str):
        try:
            value = json.loads(raw)
            return value if isinstance(value, dict) else {}
        except (TypeError, ValueError):
            return {}
    return {}


def _child_pushed_head(child_result: dict) -> str | None:
    """The commit the review child says it left on its ref (``remote_sha`` prefers the remote's answer).

    The same rule :func:`hive.review_verdict.child_verdict` uses for the reviewed
    head, so "the approved head IS the child's own push" can be tested.
    """
    remote = _text(child_result.get("remote_sha")) if child_result.get("remote_verified") is True else None
    return remote or _text(child_result.get("head_sha"))


def _advisory_review(child_result: dict, parent_result: dict) -> bool:
    """Whether this review is ADVISORY for the parent (operator 2026-11-11).

    Its reviewer model is below the row's tier review floor: its request_changes is still a real verdict, but
    its approve never closes the row and never counts toward ``approvals_meet`` -- the row waits for a
    reviewer at or above the floor (``hive.review_policy.advisory``).
    """
    reviewer = child_result.get("reviewer")
    model = None
    if isinstance(reviewer, Mapping):
        model = reviewer.get("model") or reviewer.get("reviewer")
    if not model:
        verdict = child_result.get("verdict")
        if isinstance(verdict, Mapping):
            model = verdict.get("reviewer") or verdict.get("model")
    if not model:
        return False
    return review_policy.advisory(model, review_policy.tier_of({"result": parent_result}))


def _log_once(review_job_id: str, parent_id: str, reason: str, outcome: str) -> None:
    key = (review_job_id, reason)
    if key in _LOGGED:
        return
    if len(_LOGGED) >= _LOGGED_MAX:
        _LOGGED.clear()
    _LOGGED.add(key)
    log.warning(
        "review_reconcile review_job_id=%s parent_job_id=%s reason=%s outcome=%s",
        review_job_id,
        parent_id,
        json.dumps(reason),
        outcome,
    )


def _parent_skip_reason(parent, result: dict, review_job_id: str) -> str | None:
    """Why this review must not touch the parent (None: it may)."""
    if not parent or parent[0] != "needs-review":
        return "parent is not needs-review"
    # An old review child must not resolve a triage remediation report.
    if str(parent[1] or "").startswith("triage:"):
        return "parent is a triage report"
    parent_row = {
        "kind": parent[1],
        "project": parent[3],
        "repo": parent[5],
        "head_branch": parent[6],
        "result": result,
    }
    if doctor_decline_paths.never_reviewed_row(parent_row):
        return "parent is a never-reviewed row"
    if protected_review_row(parent_row):
        return "parent is a protected row"
    if result.get("auto_review_job_id") and result["auto_review_job_id"] != review_job_id:
        return "a different review owns this parent"
    return None


def _check_without_clock(check) -> dict:
    return {k: v for k, v in check.items() if k != "checked_at"} if isinstance(check, dict) else {}


async def _record_gate_check_on_child(tx, repository, review_job_id: str, stored_raw, child_result: dict) -> None:
    """Persist the enforce-mode gate check on the review CHILD's own result (2026-11-14, lane B HIGH).

    The control plane's merge quorum (``approve_models_at_head``), the lifecycle marker and the doctor's write-backs
    read the child's UNSIGNED result, never the parent's evidence, so a child the gate refused still counted unless
    the refusal is on the child (``review_verdict.gate_refusal`` is what they read). Only under ``enforce``: with the
    gate off or in dry_run nothing is written to the child (byte-identical to before). The write happens in the same
    transaction as the done-PATCH that triggered the reconcile, and a lost race raises so the whole transition rolls
    back and retries -- a refusal that failed to land would otherwise be a silent approve.
    """
    check = child_result.get(engine_gate.CHECK_FIELD)
    if not isinstance(check, dict) or check.get("mode") != "enforce":
        return
    if _check_without_clock(_result(stored_raw).get(engine_gate.CHECK_FIELD)) == _check_without_clock(check):
        return
    updated = await repository.patch_job_status(
        tx, review_job_id, sets={"result": json.dumps(child_result)}, expected_status="done"
    )
    if not updated:
        raise RuntimeError("review child changed while its gate check was recorded")


async def run_after_commit(items: list | None) -> None:
    """Run the file writes a reconcile deferred (tally, decision log) once the transaction has committed.

    Each one runs in a worker thread (the tally takes a file lock) and never raises into the request: a lost tally line is
    logged, not a failed PATCH.
    """
    from hive.bus.operation_receipts import current

    op = current.get()
    if op is not None and op.tx is not None:
        op.after_commit.extend(items or [])
        return
    for write in items or []:
        try:
            await asyncio.to_thread(write)
        except Exception as exc:  # noqa: BLE001 - the tally is best effort
            log.warning("engine gate tally write skipped: %s", exc)


@asynccontextmanager
async def deferred_review_writes():
    writes = []
    yield writes
    await run_after_commit(writes)


async def read_verdict_reuse_inputs(repository, parent_id):
    if (
        not parent_id
        or not review_intent.enabled()
        or not getattr(repository, "review_intents_supported", False)
        or engine_gate.mode() != "enforce"
        or os.environ.get("HIVE_REVIEW_SHARE_SIGNED_VERDICTS", "0").lower() not in {"1", "true", "on"}
    ):
        return None
    facts = await judged_facts_of_row(parent_id)
    keys = await asyncio.to_thread(envelope.load_keys_dir)
    return facts, keys


async def reuse_intent_verdict(
    tx, repository, key, parent_id, base, *, now, emit_event, reuse_inputs=None, after_commit=None
):
    """Reuse reconciled evidence. A second family can still complete quorum."""
    if not key or not parent_id or not review_intent.supported(tx):
        return None
    await review_intent.lock_intent(tx, key)
    await review_intent.bind_parent(tx, key, parent_id)
    async with tx.execute(
        "SELECT result,claimed_model,status,repo,head_branch,base_branch FROM jobs WHERE id=?", (parent_id,)
    ) as cursor:
        parent = await cursor.fetchone()
    if not parent or tuple(parent[3:5]) != key[1:3]:
        return None
    if base != parent[5] and base != await review_intent.review_base(tx, parent_id, *parent[3:]):
        return None
    result = _result(parent[0])
    author = legacy_author_model({"claimed_model": parent[1]}, result)
    evidence = result.get("review_evidence")
    if isinstance(evidence, dict) and evidence.get("review_job_id"):
        async with tx.execute(
            "SELECT status,result,base_branch FROM jobs WHERE id=? AND parent_job_id=? AND kind LIKE 'review:%'",
            (evidence["review_job_id"], parent_id),
        ) as cursor:
            row = await cursor.fetchone()
        if not row or row[2] != base or row[0] != "done" or not finished_marker_stands(
            row[0], row[1], judged_head=key[3]
        ):
            return None
        reviewer = await evidence_reviewer_model(tx, result)
        if review_verdict.evidence_covers_head({}, result, delivered=key[3]) and not stale_review_reason(
            result,
            judged_head=key[3],
            author_model=author,
            reviewer_model=reviewer,
        ):
            return evidence["review_job_id"]
    if reuse_inputs is None or after_commit is None:
        return None
    if not author or parent[2] != "needs-review" or engine_gate.mode() != "enforce":
        return None
    facts, keys = reuse_inputs
    authoritative_head = facts.get("judged_head") or review_verdict.delivered_head({}, result)
    if authoritative_head != key[3]:
        return None
    authors = {family_of(name) for name in author_models(parent[1], result)}
    if not authors or any(not family or family.startswith("model:") for family in authors):
        return None
    # A previously bound consumer may owe another independent review. Keep the
    # existing ownership and convergence rules for such rows.
    if evidence or result.get("auto_review_job_id"):
        return None
    gate = await review_intent.disposition(tx, key, "reuse")
    if gate.get("state") != "ready" or not gate.get("merge_base"):
        return None
    async with tx.execute(
        "SELECT j.id,j.result,j.claimed_model FROM review_intent_children c JOIN jobs j ON j.id=c.child_id "
        "WHERE c.project=? AND c.repo=? AND c.head_branch=? AND c.head_sha=? AND j.status='done' "
        "AND j.kind LIKE 'review:%' AND j.parent_job_id<>? AND j.base_branch=? ORDER BY j.ended_at DESC",
        (*key, parent_id, base),
    ) as cursor:
        candidates = await cursor.fetchall()
    for child_id, raw, model in candidates:
        child_result = _result(raw)
        verdict = child_verdict(child_result) or {}
        if (verdict.get("head") or verdict.get("head_sha")) != key[3] or child_result.get("failure_reason"):
            continue
        envelope = _result(child_result.get("review_envelope"))
        if envelope.get("head_sha") != key[3] or envelope.get("base_sha") != gate["merge_base"]:
            continue
        if not model or family_of(model) in authors:
            continue
        if verdict.get("verdict") == "approve" and not review_policy.approvals_meet(
            [model], review_policy.tier_of({"result": result}), family_of=family_of, author_families=authors
        ):
            continue
        if await reconcile_review_parent(
            tx,
            repository,
            child_id,
            consumer_parent_id=parent_id,
            now=now,
            judged_head=key[3],
            emit_event=emit_event,
            after_commit=after_commit,
            gate_facts=facts,
            gate_keys=keys,
        ):
            return child_id
    return None


async def reconcile_review_parent(
    tx,
    repository,
    review_job_id: str,
    *,
    now: float,
    emit_event=None,
    judged_head: str | None = None,
    consumer_parent_id: str | None = None,
    after_commit: list | None = None,
    gate_facts: dict | None = None,
    gate_keys: dict | None = None,
) -> str | None:
    """Consume a completed review, never equating submission with approval.

    Approval completes code work only for the exact HEAD the row is judged at
    with valid parent artifact proof. ``judged_head`` is that head
    (``hive.cp.heads``: the facts' delivered head, the branch tip when the
    branch moved); without it the parent's own ``result.head_sha`` is used --
    and the control-plane facts are consulted before that, so a review of the
    moved tip completes the row instead of reading as "a different head" for
    ever. Rejection, mismatched HEAD or missing artifact proof
    remains needs-review with the child's verdict and the blocking reason.
    An approval of a DIFFERENT head (a review job that advanced the branch)
    also stays needs-review: the owner must confirm the tip before merging. A
    child with no usable verdict is never silent: it is logged once and
    recorded as evidence on the parent (status unchanged).

    One mismatch is NOT a different head: a READ-ONLY review child pushes its
    verdict artifact to its own ``review/...`` ref, so its reported head is the
    artifact commit and its base is the delivered head. When every fact is
    recorded (own ref, approved head == pushed head, base == delivered head,
    nothing but verdict artifacts changed) the approval covers the delivered
    head and the row completes (``verdict_artifact_push`` evidence). Any fact
    missing keeps the row for a person.

    The caller MUST run this before anything that commits ``tx`` (the done status it reads is only written, not
    committed, at that point): the gate check recorded on the child then lands in the same commit as the done status, so
    a failure here rolls the whole transition back. ``after_commit`` (a list): the gate's tally and decision-log writes
    are appended to it instead of running here; the caller runs them with :func:`run_after_commit` after it commits.
    Without it they run immediately (as before).
    """
    from hive.bus.domain.jobs import json_list, valid_completion_proof

    async with tx.execute(
        "SELECT status, kind, parent_job_id, result, claimed_by, project, repo, claimed_at, started_at, claimed_model, claimed_provider, required_capabilities FROM jobs WHERE id=?",
        (review_job_id,),
    ) as cursor:
        child = await cursor.fetchone()
    if not child or child[0] != "done" or not str(child[1]).startswith(REVIEW_CHILD_PREFIX) or not child[2]:
        return None
    child_result = _result(child[3])
    verdict = child_verdict(child_result)
    parent_id = consumer_parent_id or child[2]
    async with tx.execute(
        "SELECT status, kind, result, project, claimed_by, repo, head_branch, description, claimed_model FROM jobs WHERE id=?",
        (parent_id,),
    ) as cursor:
        parent = await cursor.fetchone()
    result = _result(parent[2]) if parent else {}
    # hive.engine gate (docs/control-plane/REVIEW-ENGINE-20261110.md, phase 2/3; HIVE_ENGINE_GATE off|dry_run|enforce,
    # default off): the child's signed ``review_envelope`` is verified against the host key, the head this row is
    # judged at and the author family. dry_run only records the check on the parent and tallies it; enforce turns an
    # unsigned or invalid envelope into "no usable verdict" (the branch below), so it never completes the row.
    gate_author = legacy_author_model({}, result)
    # the head this row is judged at (hive.cp.heads: the facts' delivered head, the branch tip when the branch
    # moved), computed ONCE here and reused below. Binding the gate to the parent's own stale result.head_sha read
    # every review of a moved tip as a head mismatch (5 of 12 signed envelopes in the first dry_run tally, 2026-11-12).
    judged_head = judged_head or await judged_head_of_row(parent_id) or _text(result.get("head_sha")) or None
    # under enforce only: is the expected head's source older than the moment this review took its clone? (off and dry_run
    # make no extra read; no facts is not older)
    source_older = False
    if engine_gate.mode() == "enforce":
        if gate_facts is None:
            gate_facts = await judged_facts_of_row(parent_id)
        source_older = head_source_older_than(gate_facts, child[7] or child[8])
    # The envelope must have been minted for THIS review job and its repo (the engine signs the job it runs: the review
    # child), or a valid envelope minted for another job or repo is accepted whenever its head matches. An empty repo
    # is no expectation (the gate refuses an empty expected value, so it is passed as None).
    credit_row = {
        "status": child[0],
        "claimed_model": child[9],
        "claimed_provider": child[10],
        "required_capabilities": json_list(child[11]),
        "result": child_result,
    }
    credit = review_policy.paid_review.credit_child(credit_row)
    if credit:
        child_result.pop(engine_gate.CHECK_FIELD, None)
    verdict = engine_gate.screen(
        verdict,
        child_result,
        env={**os.environ, engine_gate.GATE_ENV: "enforce"} if credit else None,
        keys=gate_keys,
        delivered_head=judged_head,
        author_family=family_of(gate_author) if gate_author else None,
        family_of=lambda name: None if family_of(name).startswith("model:") else family_of(name),
        claimed_by=child[4],
        child_id=review_job_id,
        expect_job_id=review_job_id,
        expect_repo=(_text(child[6]) or _text(child[5]) or None),
        # lane B (the owner's repositories) is never gated, whatever the mode: the shared predicate decides
        row=({"repo": parent[5], "project": parent[3]} if parent else None),
        defer=after_commit,
        head_source_older=source_older,
    )
    if credit:
        proof = review_policy.paid_review.verified_credit(credit_row)
        authors = author_models(parent[8] if parent else None, result)
        if not proof or proof[1] != judged_head or not review_policy.paid_review.independent(proof[0].family, authors):
            verdict = None
            check = child_result.get(engine_gate.CHECK_FIELD)
            if isinstance(check, dict) and check.get("valid"):
                check.update(
                    valid=False,
                    enforced=True,
                    **{"class": "credit_review_ineligible"},
                    reason="bounded review does not match its grant, author family, or exact head",
                )
        elif verdict is not None:
            verdict = {**verdict, "head": proof[1], "model": proof[0].model}
    if consumer_parent_id:
        # Cross-parent reuse requires fresh signature verification even when the
        # current rollout would exempt this source from enforcement.
        check = _result(child_result.get(engine_gate.CHECK_FIELD))
        if check.get("model") != child[9] or check.get("envelope_head") != judged_head:
            return None
        if not (engine_gate.mode() == "enforce" and check.get("valid") and check.get("signed") and verdict):
            return None
    if engine_gate.CHECK_FIELD in child_result:
        result[engine_gate.CHECK_FIELD] = child_result[engine_gate.CHECK_FIELD]
        if not consumer_parent_id:
            await _record_gate_check_on_child(tx, repository, review_job_id, child[3], child_result)
    skip = _parent_skip_reason(parent, result, review_job_id)
    if skip:
        if verdict is None:
            _log_once(review_job_id, parent_id, f"{NO_USABLE_VERDICT}; parent untouched: {skip}", "ignored")
        return None
    previous = result.get("review_evidence")
    if verdict is None:
        gate_check = child_result.get(engine_gate.CHECK_FIELD) if isinstance(child_result, dict) else None
        stale_engine = isinstance(gate_check, dict) and gate_check.get("stale") is True and gate_check.get("enforced")
        if stale_engine and review_verdict.evidence_covers_head({}, result, delivered=judged_head):
            # a late review of an OLDER head must never replace evidence that already covers the head the row is
            # judged at (it would turn a covered row back into one that owes a review)
            _log_once(
                review_job_id, parent_id, f"{STALE_ENGINE_REVIEW}; parent untouched: evidence covers it", "ignored"
            )
            return None
        if stale_engine:
            # typed, not "no usable verdict": the review is real but for an older head. ``reviewed_head`` is what makes
            # stale_review_reason read the evidence as "for an older head" and ask for a re-review of the new one.
            evidence = {
                "review_job_id": review_job_id,
                "verdict": None,
                "reason": STALE_ENGINE_REVIEW,
                "stale_head": True,
                "reviewed_head": _text(gate_check.get("envelope_head")),
                "delivered_head": _text(judged_head or result.get("head_sha")),
            }
        else:
            evidence = {"review_job_id": review_job_id, "verdict": None, "reason": NO_USABLE_VERDICT}
        if previous == evidence:
            return parent_id
        _log_once(review_job_id, parent_id, evidence["reason"], "evidence_recorded")
        result["review_evidence"] = evidence
        return await _write_evidence(
            tx,
            repository,
            review_job_id,
            parent_id,
            parent,
            child,
            result,
            evidence["reason"],
            "needs-review",
            now=now,
            emit_event=emit_event,
        )
    reviewed_head = verdict.get("head") or verdict.get("head_sha")
    delivered_head = judged_head or result.get("head_sha")
    artifact_valid = valid_completion_proof(result)
    approved = verdict["verdict"].strip().lower() == "approve"
    advanced = False
    artifact_push = False
    if approved and _text(reviewed_head) and _text(delivered_head) and reviewed_head != delivered_head:
        # Approved, but not the commit that was delivered. Two shapes look
        # alike and must never be confused: a review-and-fix loop moved the
        # branch (a person decides), or the read-only review delivered its
        # verdict artifact onto its OWN ``review/...`` ref, whose base IS the
        # delivered head -- an approval of exactly the code the row delivered.
        artifact_push = artifact_push_covers_tip(
            child_result,
            author_branch=parent[6] if parent else None,
            delivered_head=delivered_head,
            reviewed_head=reviewed_head,
            pushed_head=_child_pushed_head(child_result),
        )
        if artifact_push:
            approved_artifact = reviewed_head
            reviewed_head = delivered_head
        else:
            advanced = child_result.get("base_sha") == delivered_head
    exact_head = bool(reviewed_head and reviewed_head == delivered_head)
    # 2026-11-11 (operator 00:00Z): a review below the row's tier review floor is ADVISORY -- its approve
    # never closes the row and never counts toward approvals; the row waits for a reviewer at or above the
    # floor. Its request_changes remains a real verdict (the reason chain below keeps "did not approve").
    advisory_review = (
        review_policy.advisory(verdict["model"], review_policy.tier_of({"result": result}))
        if credit
        else _advisory_review(child_result, result)
    )
    complete = approved and exact_head and artifact_valid and not advisory_review
    reason = (
        "approved exact delivered HEAD"
        if complete
        else "advisory approve: below the tier review floor; waiting for a reviewer at or above it"
        if approved and exact_head and advisory_review
        else "review did not approve"
        if not approved
        else "review HEAD does not match delivered HEAD"
        if not exact_head
        else "parent artifact evidence incomplete"
    )
    evidence = {
        "review_job_id": review_job_id,
        "verdict": verdict,
        "head_matches": exact_head,
        "artifact_valid": artifact_valid,
        "reason": reason,
    }
    if advisory_review:
        # Documented evidence field: the row is marked as having an advisory review.
        evidence["advisory"] = True
    if artifact_push:
        # The approved commit is the child's own verdict artifact; the code it
        # covers is the delivered head. Kept as evidence, never as the row's head.
        evidence.update(
            reviewed_head=delivered_head,
            delivered_head=delivered_head,
            approved_sha=approved_artifact,
            verdict_artifact_push=True,
            child_advanced_branch=False,
        )
    if approved and not exact_head and _text(reviewed_head) and _text(delivered_head):
        # Approved, but not the commit that was delivered. A review-and-fix loop
        # moves the branch: its base is the delivered head, its head is new.
        shown = f"reviewed head {reviewed_head[:_SHORT]} differs from delivered head {delivered_head[:_SHORT]}"
        reason = (
            f"approved, but the review job advanced the branch: {shown}; " if advanced else f"approved, but {shown}; "
        ) + "a human or the owner must confirm the branch tip before merging"
        evidence.update(
            reason=reason,
            reviewed_head=reviewed_head,
            delivered_head=delivered_head,
            child_advanced_branch=advanced,
        )
        if advanced:
            # Documented evidence field, NOT a job status: the approved tip that is not merged.
            evidence["approved_unmerged_tip"] = reviewed_head
            # Candidate 2 (2026-11-06): the two facts that make the advance
            # checkable live on the CHILD -- the base it built on (a fast-forward
            # means this IS the delivered head) and the commit it actually
            # pushed. The doctor reads only the parent, so record them here.
            evidence["advanced_from"] = _text(child_result.get("base_sha")) or ""
            evidence["child_pushed_head"] = _child_pushed_head(child_result) or ""
    if exact_head and not consumer_parent_id and review_intent.enabled() and review_intent.supported(tx):
        await tx.execute(
            "UPDATE review_intent_children SET verdict_json=? WHERE child_id=? AND head_sha=?",
            (json.dumps(verdict), review_job_id, reviewed_head),
        )
    if previous == evidence:
        return parent_id
    result["auto_review_job_id"] = review_job_id
    result["review_evidence"] = evidence
    result["needs_review"] = not complete
    result["doctor_reason"] = reason
    new_status = "done" if complete else "needs-review"
    return await _write_evidence(
        tx,
        repository,
        review_job_id,
        parent_id,
        parent,
        child,
        result,
        reason,
        new_status,
        now=now,
        emit_event=emit_event,
    )


async def _write_evidence(
    tx, repository, review_job_id, parent_id, parent, child, result, reason, new_status, *, now, emit_event
) -> str:
    sets = {"result": json.dumps(result)}
    if new_status == "done":
        sets.update(status="done", ended_at=now, last_update_at=now)
        result["status"] = "done"
        sets["result"] = json.dumps(result)
    if not await repository.patch_job_status(tx, parent_id, sets=sets, expected_status="needs-review"):
        raise RuntimeError("review parent changed during verdict reconciliation")
    await repository.insert_job_audit(
        tx,
        job_id=parent_id,
        ts=now,
        actor_urn=child[4],
        old_status="needs-review",
        new_status=new_status,
        old_claimed_by=parent[4],
        new_claimed_by=parent[4],
        patch_json=json.dumps({"review_job_id": review_job_id, "reason": reason}),
    )
    if emit_event:
        await emit_event(
            tx,
            "job.review_completed",
            {"id": parent_id, "review_job_id": review_job_id, "status": new_status, "reason": reason},
            commit=False,
        )
    return parent_id
