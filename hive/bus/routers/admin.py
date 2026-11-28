"""Job admin endpoints (Phase 1c router extraction).

/v1/admin/jobs/* (requeue/purge/reclassify) and POST /v1/jobs/purge.
Individual DELETE /v1/jobs/{id} is not provided.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import replace
from typing import Any

from fastapi import APIRouter, Depends, HTTPException

from hive import review_policy, review_queue, review_verdict
from hive.bus.deps import (
    ACTIVE_JOB_STATUSES,
    DEP_PURGED_STATUS,
    _cascade_delete_jobs,
    commit_events,
    connect_db,
    emit_event,
    hive_repo,
    job_statuses,
    release_dependencies,
    require_orchestrator_actor,
)
from hive.bus.domain import jobs as jobs_domain
from hive.bus.domain import review_seat_size
from hive.bus.domain.eligibility import (
    KIND_WORKSPACE_CAPABILITY,
    POOL_LIGHT_CAPABILITY,
    pool_light_only,
)
from hive.bus.domain.jobs import is_dedup_violation, json_list
from hive.bus.domain.review_intent import NO_GATE
from hive.bus.domain.review_dispatch import (
    DEAD_REVIEW_STATUSES,
    MAX_DEAD_REVIEW_RETRIES,
    MAX_REVIEWS_PER_HEAD,
    MAX_REVIEWS_PER_ROW,
    REVIEW_CHILD_PREFIX,
    ReviewHeadMismatch,
    child_reviews_head,
    dead_reviews_for_head,
    dispatch_needs_review,
    evidence_reviewer_model,
    finished_marker_stands,
    judged_head_of_row,
    legacy_review_dispatch_enabled,
    measure_reported_empty,
    pending_gate_children,
    read_verdict_reuse_inputs,
    reconcile_review_parent,
    rereview_dispatched_for_head,
    review_cap_reached,
    run_after_commit,
    stale_review_reason,
)
from hive.bus.domain.review_intent import NO_GATE
from hive.bus.schemas import (
    BoundedReviewRequest,
    ConditionalRequeueRequest,
    JobPurgeRequest,
    OfferRequest,
    PurgeRequest,
    ReclassifyRequest,
    RequeueRequest,
    ReviewAtHeadRequest,
    ReviewRequest,
    ReviewRerouteRequest,
)
from hive.core import lane_b
from hive.core.requeue import requeue_operation_id
from hive.core.roles import ORCHESTRATOR_RUNTIMES
from hive.cp.host_caps import host_state_name
from hive.cp.store import cp_connection
from hive.job_priority import review_priority

#: parent statuses the control plane may ask a review for: a needs-review delivery, or a worker-finished `done` branch that
#: is not merged yet (the lifecycle decides that; 2026-11-06). Failed/cancelled/queued rows are still refused.
REVIEWABLE_STATUSES = ("needs-review", "done")


#: Why a review was refused (2026-11-22). The 409 detail stays ``not_reviewable`` for every client; this header names the
#: cause so the reviewer loop and the dashboard can tell an unfixable base from a review that already exists. The app's
#: error handler copies it into a top-level ``reason`` body field (punchlist J1/J13, 2026-11-24).
BLOCK_REASON_HEADER = "X-Review-Block-Reason"
_GATE_REASONS = frozenset(
    {"invalid_base", "invalid_ref", "base_missing", "branch_missing", "head_moved", "head_unresolved", "protected_head",
     "empty_diff", "needs_rebase", "invalid_review_config", "facts_unavailable", "pending"}
)


async def _review_block_reason(job_id: str) -> str:
    """One token naming why ``dispatch_needs_review`` made no child for ``job_id``; never raises."""
    try:
        async with hive_repo().connection() as tx:
            async with tx.execute("SELECT status, kind, result FROM jobs WHERE id=?", (job_id,)) as cur:
                row = await cur.fetchone()
    except Exception:  # noqa: BLE001 - a diagnostic never fails the refusal
        return "unknown"
    if not row:
        return "job_gone"
    status, kind, raw = row[0], str(row[1] or ""), row[2]
    if str(status or "") not in REVIEWABLE_STATUSES:
        return "status_not_reviewable"
    if kind.startswith(("triage:", "review:", "verify:")):
        return "not_a_delivery"
    try:
        result = json.loads(raw) if isinstance(raw, str) and raw else (raw or {})
    except (TypeError, ValueError):
        result = {}
    if not isinstance(result, dict):
        return "unknown"
    state = str((result.get("review_intent") or {}).get("state") or "") if isinstance(result.get("review_intent"), dict) else ""
    if state in _GATE_REASONS:
        return state
    if result.get("closure_evidence"):
        return "empty_diff_closed"
    if result.get("review_evidence") or result.get("verdict"):
        return "already_covered"
    if str(result.get("auto_review_job_id") or "").strip():
        return "review_pending"
    return "pending_gate"

router = APIRouter()
log = logging.getLogger("hive.bus.admin")


#: A worker's live work: an admin move refuses these unless forced (M13).
IN_FLIGHT_CLAIM_STATUSES = ("claimed", "running")


def _in_flight_refused(row: tuple, req: Any) -> bool:
    """Whether a requeue/reclassify must skip this claimed/running row.

    ``force`` overrides; a reclassify that planned from the row's status
    (``expected_status``) knows it is in flight and is honoured."""
    if row[0] not in IN_FLIGHT_CLAIM_STATUSES or getattr(req, "force", False):
        return False
    return isinstance(req, RequeueRequest) or getattr(req, "expected_status", None) != row[0]


def _retry_budget_exhausted(max_retries: Any, retry_count: Any) -> bool:
    """max_retries 0, or retry_count >= max_retries: the submitter's retry budget is spent.

    Same rule as the doctor's ``retry_budget_exhausted``: an unreadable budget fails
    closed. ``max_retries`` is NOT NULL in every backend schema, so a real row always
    has it."""
    if max_retries is None or isinstance(max_retries, bool):
        return True
    try:
        mr = int(max_retries)
        rc = int(retry_count or 0)
    except (TypeError, ValueError):
        return True
    return mr <= 0 or rc >= mr


def _override_ok(req: Any) -> bool:
    return bool(getattr(req, "override_max_retries", False)) and bool(
        str(getattr(req, "override_reason", "") or "").strip()
    )


#: ``fields.closure_evidence.reason`` that lets ``reclassify`` complete a review child with no merge proof.
REPORT_ATTACH_REASON = "report_attach"


async def _is_review_child(tx, job_id: str) -> bool:
    async with tx.execute("SELECT kind, parent_job_id FROM jobs WHERE id=?", (job_id,)) as cur:
        row = await cur.fetchone()
    return bool(row) and str(row[0] or "").startswith("review:") and bool(row[1])


async def _budget_row(tx, job_id: str):
    """(status, max_retries, retry_count, claimed_by, preferred_models) for job_id, or None."""
    async with tx.execute(
        "SELECT status, max_retries, retry_count, claimed_by, preferred_models FROM jobs WHERE id=?", (job_id,)
    ) as cur:
        row = await cur.fetchone()
    if not row:
        return None
    row = tuple(row)
    return (
        row[0],
        row[1] if len(row) > 1 else None,
        row[2] if len(row) > 2 else None,
        row[3] if len(row) > 3 else None,
        row[4] if len(row) > 4 else None,
    )


#: Where a field patch parks a ``result`` it cannot merge into (a legacy bare
#: string or list). No patch field may claim this key -- see ``_merge_field_patch``.
PREVIOUS_RESULT_KEY = "previous_result"


async def _read_result(tx, job_id: str) -> str | None:
    """The row's raw ``result`` TEXT, exactly as stored (None when empty)."""
    async with tx.execute("SELECT result FROM jobs WHERE id=?", (job_id,)) as cur:
        row = await cur.fetchone()
    return row[0] if row else None


def _merge_field_patch(raw: str | None, fields: dict[str, Any]) -> dict[str, Any]:
    """Merge a field patch into the parsed result, preserving what it cannot merge.

    The result is a JSON object everywhere the API writes it (``dict | None``),
    but the column is free-form TEXT. A value that is not an object is kept
    under ``previous_result`` rather than replaced, so a repair never silently
    destroys evidence it does not understand."""
    merged: dict[str, Any] = {}
    decoded: Any = None
    if raw:
        try:
            decoded = json.loads(raw)
        except (TypeError, ValueError):
            # Not JSON at all (legacy bare text): keep the text itself.
            decoded = raw
    if isinstance(decoded, dict):
        merged = decoded
    elif decoded is not None:
        # A key that cannot be produced by the patch itself, so preserving the
        # original value can never be overwritten by the fields it carries.
        merged = {PREVIOUS_RESULT_KEY: decoded}
    for key, value in fields.items():
        name = str(key)
        if name == PREVIOUS_RESULT_KEY:
            # A caller may not claim the preservation slot: it would destroy the
            # very value this merge exists to keep.
            continue
        merged[name] = value
    return merged


def _result_fields_match(raw: str | None, expected: dict[str, Any]) -> bool:
    """Every ``expected`` top-level key holds the same JSON value in ``raw``."""
    try:
        current = json.loads(raw) if raw else {}
    except (TypeError, ValueError):
        return False
    if not isinstance(current, dict):
        return False
    return all(current.get(key) == value for key, value in expected.items())


async def _patch_result_cas(
    tx,
    job_id: str,
    sets: dict[str, Any],
    expected_status: str,
    raw: str | None,
    fields: dict[str, Any],
    expected_retry_count: int | None = None,
) -> int:
    """Apply a status move AND a result merge in one compare-and-set UPDATE.

    ``expected_status`` guards the transition (as ``patch_job_status`` does);
    the repository's null-safe payload guard (``raw`` None matches a NULL
    result) means a write that replaced ``result`` after we read it returns 0
    (reported as a conflict) instead of overwriting the other writer. The
    compare is the backend's: sqlite's ``result IS ?`` was a 500 on Oracle
    (ORA-00908, 2026-11-01)."""
    sets = {**sets, "result": json.dumps(_merge_field_patch(raw, fields))}
    return await hive_repo().patch_job_result_cas(
        tx,
        job_id,
        sets=sets,
        expected_status=expected_status,
        expected_result=raw,
        expected_retry_count=expected_retry_count,
    )


#: The reclassify a ``done`` row takes (2026-11-11): the control plane's proven superseded close
#: (``hive.cp.closure_sweep.close_superseded_done_on_branch``). A done row whose branch moved on to a newer
#: open row's delivery is ``cancelled`` with the git evidence; every other move of a done row stays ``skipped_done``.
SUPERSEDED_DONE_REASON = "superseded_on_branch"
SUPERSEDED_DONE_PROVEN = "head is ancestor of branch tip"
#: 2026-11-13: the supersession proofs of ``hive.cp.supersede`` (already in the target, a newer sibling covers it,
#: merged or superseded through the branch tip) close a done row the same way, each with the fields its proof
#: names. ``tests/cp/test_supersede_20261113.py`` pins this table equal to ``hive.cp.supersede.REQUIRED_FIELDS``.
SUPERSEDE_PROVEN = "supersession proof"
SUPERSEDE_REQUIRED_FIELDS: dict[str, tuple[str, ...]] = {
    "superseded:already_in_target": ("head_sha", "target_tip"),
    "superseded:merged_via_tip": ("head_sha", "target_tip", "branch_tip"),
    "superseded:newer_sibling": ("head_sha", "superseded_by", "sibling_head"),
    "superseded:on_branch_tip": ("head_sha", "superseded_by", "branch_tip"),
    "superseded:already_in_lane_target": ("head_sha", "target_tip", "target_branch", "lane_target"),
}


def _superseded_done_close(req: Any) -> bool:
    """Whether ``req`` is the proven superseded close that may move a ``done`` row to ``cancelled``.

    All of: target ``cancelled``, the caller planned from ``expected_status == "done"`` (so a row that moved is a
    conflict, never a surprise), and ``fields.closure_evidence`` naming a proof: either the branch proof (the git
    proof, the branch tip, the row's head and the superseding job) or one of the supersession proofs with the
    fields it names. Anything less is the old answer: ``skipped_done``.
    """
    if getattr(req, "status", None) != "cancelled" or getattr(req, "expected_status", None) != "done":
        return False
    fields = getattr(req, "fields", None) or {}
    proof = fields.get("closure_evidence") if isinstance(fields, dict) else None
    if not isinstance(proof, dict):
        return False
    reason, proven = str(proof.get("reason") or ""), str(proof.get("git_proven") or "")
    if reason == SUPERSEDED_DONE_REASON:
        required: tuple[str, ...] = (
            ("superseded_by", "branch_tip", "head_sha") if proven == SUPERSEDED_DONE_PROVEN else ()
        )
    elif reason in SUPERSEDE_REQUIRED_FIELDS and proven == SUPERSEDE_PROVEN:
        required = SUPERSEDE_REQUIRED_FIELDS[reason]
    else:
        required = ()
    return bool(required) and all(str(proof.get(key) or "").strip() for key in required)


#: the supersession kinds whose work is IN the target: their dependents are released as satisfied, never cancelled
SUPERSEDE_IN_TARGET_REASONS = frozenset(
    {"superseded:already_in_target", "superseded:merged_via_tip", "superseded:already_in_lane_target"}
)


def supersede_kinds() -> list[str]:
    """The supersession kinds THIS bus knows (``already_in_target``, ... ``already_in_lane_target``), sorted.

    Advertised by ``GET /v1/version`` (``capabilities.supersede_kinds``): the control plane proposes the
    ``already_in_lane_target`` kind only to a bus that lists it. A bus that does not know a kind treats its cancel
    as a plain cancel: no server-side re-checks (lane B, own head, undone marker) and dependents released as
    ``cancelled`` (``dependency_failed``), which destroys them. Deploy the bus first.
    """
    return sorted(reason.split(":", 1)[1] for reason in SUPERSEDE_REQUIRED_FIELDS if reason.startswith("superseded:"))


_FULL_SHA = re.compile(r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
#: bus statuses a superseding row may hold: a delivery (done = the worker finished, needs-review = awaiting its
#: verdict); a failed, cancelled or dead-lettered row supersedes nothing
SUPERSEDING_STATUSES = ("needs-review", "done")


def _supersession_proof(req: Any) -> dict[str, Any] | None:
    """The ``closure_evidence`` of a cancel naming one of the supersession proofs, else ``None``."""
    if getattr(req, "status", None) != "cancelled":
        return None
    fields = getattr(req, "fields", None) or {}
    proof = fields.get("closure_evidence") if isinstance(fields, dict) else None
    if isinstance(proof, dict) and str(proof.get("reason") or "") in SUPERSEDE_REQUIRED_FIELDS:
        return proof
    return None


def _loads_result(raw: Any) -> dict[str, Any]:
    """A job's ``result`` column as a dict (``{}`` for anything that is not a JSON object)."""
    try:
        value = json.loads(raw) if isinstance(raw, str) and raw else raw
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


async def _supersession_refusal(tx, job_id: str, proof: dict[str, Any], fields: dict[str, Any] | None = None) -> str:
    """Server-side re-checks of a supersession close (M4): the reason it must be refused, or ``""``.

    The caller's evidence is not trusted: the row must not be lane B (the SAME predicate the control plane uses,
    :mod:`hive.core.lane_b`), the proof's head must be the row's own recorded head, every tip it names must be a
    full object name, and a superseding row must exist, be a delivery in the SAME repository, not be lane B and
    not be the row itself, and the sibling head / branch tip the proof names must be one of ITS OWN recorded heads.
    ``fields.superseded_by_job`` (what the dependents are re-pointed to) must be that same row. A row an operator
    undid (``closure_evidence.undone_at`` at this very head) is never superseded again. The older
    ``superseded_on_branch`` proof gets the lane-B check only.
    """
    async with tx.execute(
        "SELECT repo, head_branch, project, description, result FROM jobs WHERE id=?", (job_id,)
    ) as cur:
        found = await cur.fetchone()
    if not found:
        return "no_such_row"
    repo_name, branch, project, description, raw = tuple(found)
    if lane_b.hit({"repo": repo_name, "head_branch": branch, "project": project, "description": description}):
        return "lane_b"
    reason = str(proof.get("reason") or "")
    if reason == SUPERSEDED_DONE_REASON:
        return ""
    result = _loads_result(raw)
    own = {str(result.get(key) or "").strip().lower() for key in ("head_sha", "remote_sha")} - {""}
    if str(proof.get("head_sha") or "").strip().lower() not in own:
        return "head_sha_is_not_the_rows_own"
    marker = result.get("closure_evidence")
    if (
        isinstance(marker, dict)
        and marker.get("undone_at")
        and str(marker.get("undone_head") or "").strip().lower() == str(proof.get("head_sha") or "").strip().lower()
    ):
        return "undone"
    for key in ("head_sha", "target_tip", "branch_tip", "sibling_head"):
        if key in proof and not _FULL_SHA.fullmatch(str(proof.get(key) or "").strip().lower()):
            return f"{key}_is_not_a_full_sha"
    if "superseded_by" in SUPERSEDE_REQUIRED_FIELDS[reason]:
        other = str(proof.get("superseded_by") or "").strip()
        if not other or other == job_id:
            return "superseded_by_is_the_row_itself"
        async with tx.execute(
            "SELECT status, repo, head_branch, project, description, result FROM jobs WHERE id=?", (other,)
        ) as cur:
            state = await cur.fetchone()
        if not state or str(state[0]) not in SUPERSEDING_STATUSES:
            return "superseded_by_is_not_an_open_delivery"
        other_repo = str(state[1] or "").strip().lower()
        if not other_repo or other_repo != str(repo_name or "").strip().lower():
            return "superseded_by_is_in_another_repo"
        if lane_b.hit({"repo": state[1], "head_branch": state[2], "project": state[3], "description": state[4]}):
            return "superseded_by_is_lane_b"
        other_result = _loads_result(state[5])
        other_heads = {str(other_result.get(key) or "").strip().lower() for key in ("head_sha", "remote_sha")} - {""}
        named = str(proof.get("sibling_head") or proof.get("branch_tip") or "").strip().lower()
        if named not in other_heads:
            return "peer_head_is_not_the_superseding_rows_own"
        if str((fields or {}).get("superseded_by_job") or "").strip() != other:
            return "superseded_by_job_is_not_the_superseding_row"
    return ""


def _row_guards_match(row: tuple, req: Any) -> bool:
    """The caller's optional ``expected_status`` / ``expected_retry_count`` hold on the row read in this tx.

    ``row`` is :func:`_budget_row`'s ``(status, max_retries, retry_count, claimed_by)``.
    The status guard then rides every write (each UPDATE is conditioned on
    ``status=row[0]``); the retry_count guard rides the UPDATE of every
    non-requeue move as ``retry_count=?``."""
    want_status = getattr(req, "expected_status", None)
    if want_status is not None and str(row[0]) != str(want_status):
        return False
    want_retry = getattr(req, "expected_retry_count", None)
    return want_retry is None or int(row[2] or 0) == int(want_retry)


async def _emit_overrides(overrides: list[dict], actor: str, reason: str) -> None:
    if not overrides:
        return
    async with hive_repo().connection() as event_tx:
        for item in overrides:
            await emit_event(event_tx, "job.requeue_override", {**item, "actor": actor, "reason": reason})
        await event_tx.commit()


async def _emit_route_changes(changes: list[dict], actor: str) -> None:
    """One ``job.requeue_route_change`` event per requeued job whose route moved.

    The archived reason carries the change for a reader of the job; the event is
    for the operator watching the stream, so a live requeue that keeps
    re-claiming the same model is visible as a route change rather than as an
    unexplained re-claim (2026-11-05, INBOX 19)."""
    if not changes:
        return
    async with hive_repo().connection() as event_tx:
        for item in changes:
            await emit_event(
                event_tx,
                "job.requeue_route_change",
                {
                    "id": item["id"],
                    "actor": actor,
                    "preferred_models_before": item["preferred_models_before"],
                    "preferred_models_after": item["after"],
                },
            )
        await event_tx.commit()


def _actor_name(actor: Any) -> str:
    # Called directly (tests, internal callers) the Depends default is not a string.
    return actor if isinstance(actor, str) else "unknown"


def _model_names(raw: Any) -> list[str]:
    """``preferred_models`` (JSON text or list) as names, in order; unreadable is empty."""
    if raw is None:
        return []
    value = raw
    if isinstance(raw, (str, bytes, bytearray)):
        try:
            value = json.loads(raw)
        except (TypeError, ValueError):
            return []
    if not isinstance(value, list):
        return []
    return [str(name).strip() for name in value if str(name or "").strip()]


def _route_change_reset_sets(preferred_json: Any, avoid_models: Any) -> dict[str, Any]:
    """The ``preferred_models`` write a route change needs: ``{}`` when nothing changes.

    ``avoid_models`` (case-insensitive) is removed from the job's
    ``preferred_models``. When that empties the list the column is written
    NULL -- "unset", so any route may take the job -- rather than ``[]``, which
    reads as an explicit (empty) ladder. A name the job never listed, an empty
    ``avoid_models``, or a job with no preferences changes nothing at all, so the
    request is exactly the one this endpoint always handled.
    """
    avoid = {str(name).strip().lower() for name in avoid_models or [] if str(name or "").strip()}
    if not avoid:
        return {}
    preferred = _model_names(preferred_json)
    if not preferred:
        return {}
    kept = [name for name in preferred if name.lower() not in avoid]
    if kept == preferred:
        return {}
    return {"preferred_models": json.dumps(kept) if kept else None}


def _route_change_reason(reason: str | None, before: list[str], after: list[str]) -> str | None:
    """The requested reason with the route change appended, bounded and readable."""
    text = str(reason or "").strip()
    note = f"avoid_models: {'/'.join(before)} -> {('/'.join(after) or 'any')}"
    return f"{text} [{note}]" if text else note


# Admin reclassify is an explicit override of the normal transition guard, so the
# target is restricted to a small safe set (e.g. dead-letter -> needs-review for a
# human). Used by the doctor for ambiguous dead-letter jobs.
RECLASSIFY_ALLOWED_TARGETS = {"needs-review", "cancelled", "queued", "done", "failed"}
#: ``failed`` is the dead-letter re-tag only (``live_registry.mark_dead_letter_needs_review``, 2026-11-11: every
#: call answered 422 because the target was not allowed): a dead-letter row goes back to ``failed`` with the reason,
#: never re-run, never purged. Any other row asked to become ``failed`` is a conflict.
RECLASSIFY_FAILED_FROM = {"dead-letter"}
#: ``done`` closes a delivering row whose head already reached its lane target (2026-11-06); it needs the
#: proof in ``fields.closure_evidence.merged_into`` and only moves a needs-review or failed row.
RECLASSIFY_DONE_FROM = {"needs-review", "failed"}


@router.get("/v1/admin/jobs/{job_id}/history", dependencies=[Depends(require_orchestrator_actor)])
async def admin_job_result_history(job_id: str, limit: int = 50):
    """Read-only view of the result payloads an admin requeue archived (FB51).

    Before this existed there was no way to see the ``hive_reviews`` evidence a
    force-requeue had destroyed; now every cleared payload is listed newest
    first with the attempt, prior status, actor, reason and action."""
    if limit < 1 or limit > 500:
        raise HTTPException(422, f"limit must be between 1 and 500, got {limit}")
    async with hive_repo().connection() as tx:
        rows = await hive_repo().list_job_result_history(tx, job_id=job_id, limit=limit)
    return {"job_id": job_id, "count": len(rows), "history": rows}


@router.post("/v1/admin/jobs/requeue")
async def admin_requeue_jobs(req: RequeueRequest, actor: str = Depends(require_orchestrator_actor)):
    """Force-requeue terminal (failed/cancelled) or any non-done jobs back to queued.

    A dedup-hash conflict on ONE job (two jobs of a batch sharing a hash) is that
    job's ``skipped_conflict`` and the rest of the batch still commits -- never a
    500. A job with no retry budget left (max_retries 0, or retry_count >=
    max_retries) is skipped into ``skipped_retry_budget`` unless the request
    carries ``override_max_retries: true`` with a non-empty ``override_reason``;
    an override is logged and emitted as ``job.requeue_override``.

    ``avoid_models`` (2026-11-05, INBOX 19) removes those model names from the
    job's ``preferred_models`` in the same UPDATE as the requeue, so the next
    claim cannot pick the route that already changed nothing; an emptied list is
    left unset so any route may take the job. Absent or empty changes nothing."""
    return await _requeue_jobs(req, actor)


@router.post("/v1/admin/jobs/requeue/v2")
async def conditional_requeue_job(req: ConditionalRequeueRequest, actor: str = Depends(require_orchestrator_actor)):
    """Requeue one observed job generation and return its original receipt on redelivery."""
    return await _requeue_jobs(req, actor)


async def _requeue_receipt(tx, operation_id: str, request_hash: str) -> dict | None:
    async with tx.execute(
        "SELECT request_hash,response_json FROM job_requeue_receipts WHERE operation_id=?", (operation_id,)
    ) as cur:
        row = await cur.fetchone()
    if row is None:
        return None
    if row[0] != request_hash:
        raise HTTPException(409, "requeue_operation_conflict")
    return json.loads(row[1])


async def _requeue_jobs(req: RequeueRequest, actor: str):
    """Execute the shared retry, routing and archive policy in one repository transaction."""
    actor = _actor_name(actor)
    results = {
        "ok": [],
        "not_found": [],
        "skipped_done": [],
        "skipped_in_flight": [],
        "skipped_retry_budget": [],
        "skipped_conflict": [],
    }
    overrides: list[dict] = []
    requeued: list[dict] = []
    route_changes: list[dict] = []
    # Storage via the HiveMindRepository ABC on one transaction (EPIMONE shape).
    async with hive_repo().connection() as tx:
        conditional = isinstance(req, ConditionalRequeueRequest)
        if conditional:
            job_id = req.job_ids[0]
            if req.operation_id != requeue_operation_id(job_id, req.expected_status, req.expected_retry_count):
                raise HTTPException(409, "requeue_operation_conflict")
            intent = json.dumps([actor, req.model_dump()], sort_keys=True, separators=(",", ":"))
            request_hash = hashlib.sha256(intent.encode()).hexdigest()
            # Acquire the observed row's write lock before the first read. A waiting duplicate
            # sees the winner's receipt even on backends where the first read pins a snapshot.
            await tx.execute(
                "UPDATE jobs SET retry_count=retry_count WHERE id=? AND status=? AND retry_count=?",
                (job_id, req.expected_status, req.expected_retry_count),
            )
            receipt = await _requeue_receipt(tx, req.operation_id, request_hash)
            if receipt is not None:
                return receipt
        for job_id in req.job_ids:
            row = await _budget_row(tx, job_id)
            if conditional and (row is None or (row[0], row[2]) != (req.expected_status, req.expected_retry_count)):
                raise HTTPException(409, "stale_requeue_generation")
            if not row:
                results["not_found"].append(job_id)
                continue
            if row[0] == "done":
                results["skipped_done"].append(job_id)
                continue
            if _in_flight_refused(row, req):
                log.warning(
                    "requeue of %s refused: in flight (%s, claimed_by=%s) actor=%s", job_id, row[0], row[3], actor
                )
                results["skipped_in_flight"].append(job_id)
                continue
            if _retry_budget_exhausted(row[1], row[2]):
                if not _override_ok(req):
                    log.warning(
                        "requeue of %s refused: no retry budget (max_retries=%s retry_count=%s) actor=%s reason=%s",
                        job_id,
                        row[1],
                        row[2],
                        actor,
                        req.reason,
                    )
                    results["skipped_retry_budget"].append(job_id)
                    continue
                log.warning(
                    "requeue of %s OVERRIDES its retry budget (max_retries=%s retry_count=%s) actor=%s override_reason=%s",
                    job_id,
                    row[1],
                    row[2],
                    actor,
                    req.override_reason,
                )
                overrides.append(
                    {
                        "id": job_id,
                        "max_retries": row[1],
                        "retry_count": row[2],
                        "override_reason": req.override_reason,
                    }
                )
            # FB51: one repository operation archives the result payload
            # (review evidence included) and then requeues, so the endpoint no
            # longer clears `result` on its own.
            # ROUTE CHANGE (2026-11-05, INBOX 19): the model names this attempt
            # must not be routed to again leave ``preferred_models`` in the same
            # UPDATE as the requeue, and the reason says so. No avoid_models (or
            # nothing to remove) leaves the request exactly as it was.
            before = _model_names(row[4])
            route_sets = _route_change_reset_sets(row[4], req.avoid_models)
            kept = _model_names(route_sets["preferred_models"]) if route_sets else before
            reason = _route_change_reason(req.reason, before, kept) if route_sets else req.reason
            # Postgres aborts the whole transaction on a failed statement, so each job's requeue runs inside its
            # own savepoint: a dedup conflict rolls back to it and the batch goes on (2026-11-11).
            savepoint = await jobs_domain.savepoint(tx, "admin_requeue")
            try:
                if row[0] in {"failed", "cancelled", "dead-letter", "needs-review"}:
                    from hive.bus.domain import review_intent

                    refusal = await review_intent.requeue_refusal(tx, job_id)
                    if refusal:
                        bucket = "skipped_retry_budget" if refusal == review_intent.EXHAUSTED else "skipped_conflict"
                        results[bucket].append(job_id)
                        await jobs_domain.release_savepoint(tx, savepoint)
                        continue
                changed = await hive_repo().archive_and_requeue_job(
                    tx,
                    job_id=job_id,
                    actor=actor,
                    reason=reason,
                    archived_at=time.time(),
                    expected_status=row[0],
                    action="requeue",
                    extra_sets=route_sets,
                    **({"expected_retry_count": req.expected_retry_count} if conditional else {}),
                )
                await jobs_domain.release_savepoint(tx, savepoint)
            except Exception as exc:  # noqa: BLE001 - only the dedup index is translated
                await jobs_domain.rollback_savepoint(tx, savepoint)
                # INBOX 42 (live 2026-11-05): two jobs of one batch can share a
                # dedup hash, and the ACTIVE-only unique index refuses the second
                # becoming active while the first is. That is this job's
                # conflict, not the batch's failure: the jobs before it are
                # already requeued on this transaction, so the answer is the
                # per-job ``skipped_conflict`` the endpoint already has (and the
                # failed statement is atomic on every backend the bus runs).
                if not is_dedup_violation(exc):
                    raise
                log.warning(
                    "requeue of %s skipped: dedup hash already active in this batch actor=%s reason=%s",
                    job_id,
                    actor,
                    req.reason,
                )
                results["skipped_conflict"].append(job_id)
                continue
            if changed != 1:
                results["skipped_conflict"].append(job_id)
                continue
            results["ok"].append(job_id)
            requeued.append(
                {
                    "id": job_id,
                    "action": "admin-requeue",
                    "actor": actor,
                    "reason": req.reason,
                    "from_status": row[0],
                    "from_claimed_by": row[3] if len(row) > 3 else None,
                    "override_max_retries": any(item["id"] == job_id for item in overrides),
                }
            )
            if route_sets:
                route_changes.append({"id": job_id, "preferred_models_before": before, "after": kept})
                log.info(
                    "requeue of %s changes route: preferred_models %s -> %s actor=%s",
                    job_id,
                    before,
                    kept,
                    actor,
                )
        if conditional:
            if results["ok"]:
                results["operation_id"] = req.operation_id
                await tx.execute(
                    "INSERT INTO job_requeue_receipts (operation_id,request_hash,response_json) VALUES (?,?,?)",
                    (req.operation_id, request_hash, json.dumps(results)),
                )
                events = [("job.queued", item) for item in requeued]
                events.extend(("job.requeue_override", {**item, "actor": actor, "reason": req.reason}) for item in overrides)
                for change in route_changes:
                    events.append(("job.requeue_route_change", {
                        "id": change["id"], "actor": actor,
                        "preferred_models_before": change["preferred_models_before"], "preferred_models_after": change["after"],
                    }))
                await commit_events(tx, events)
            return results
        await tx.commit()
    # 2026-11-07: the requeue cleared claimed_by with no trace in the event
    # stream. Every requeued job now emits job.queued naming who requeued it,
    # why, and what it was before (after the commit, like job.reclassified).
    if requeued:
        # The requeue is committed; a failed event write is logged, never a 500.
        try:
            async with hive_repo().connection() as event_tx:
                for payload in requeued:
                    await emit_event(event_tx, "job.queued", payload, commit=False)
                await event_tx.commit()
        except Exception as exc:  # noqa: BLE001
            log.warning("requeue: job.queued event not written for %s: %s", [p["id"] for p in requeued], exc)
    await _emit_overrides([item for item in overrides if item["id"] in results["ok"]], actor, req.reason)
    await _emit_route_changes([item for item in route_changes if item["id"] in results["ok"]], actor)
    return results


#: A review child younger than this counts as "a review was just submitted":
#: the doctor's own durable re-submit marker is one hour
#: (``REVIEW_FOLLOWUP_TTL_SEC``), so the endpoint uses the same window.
REVIEW_EXISTS_WINDOW_S = 3600.0
# ``REVIEW_CHILD_PREFIX`` is imported from the dispatch module that creates the
# review children, so the router and the dispatch cannot drift apart.


def _roster_route(route_id: Any, *, automatic: bool = False, bounded_worker: bool = False) -> Mapping[str, Any]:
    """The reviewer-roster entry for ``route_id``; 400 when it is not one.

    The route id is the reviewer loop's choice (``hive/cp/reviewer.py`` picks it
    from the routes ledger). The bus resolves it through the roster it already
    loads for the review queue, so the id is validated against the same file the
    loop read, and the child is pinned to that entry's model.
    """
    wanted = str(route_id or "").strip()
    try:
        roster = review_queue.load_roster()
    except Exception as exc:  # noqa: BLE001 - an unreadable roster is a 503, never a 500
        # Live 2026-11-05 17:35Z: a PermissionError from the roster's fleet-config
        # read escaped this endpoint as HTTP 500. The review cannot be built
        # without the roster, but that is a temporary refusal: 503, retried by
        # the caller, with the executor's cooldown. It is never an unhandled
        # error and never a 400 (the route id may be perfectly valid).
        log.warning("reviewer roster unreadable: %s: %s", type(exc).__name__, exc)
        raise HTTPException(503, "roster_unavailable") from exc
    for entry in sorted(roster, key=lambda item: item.get("id") != wanted):
        model_id = str(entry.get("model_id") or "").strip()
        roles = [str(r).strip() for r in (entry.get("roles") or []) if str(r or "").strip()]
        # the exact name the worker's zoder config serves (hive/cp/routes.py: roles[0], else the model id)
        launch = roles[0] if roles else model_id
        if wanted and wanted in (str(entry.get("id") or "").strip(), launch):
            if not model_id:
                raise HTTPException(400, "unknown_reviewer_route")
            # the reviewer loop sends the launch name (live 2026-11-08: id-only matching rejected every
            # cerberus-reviewer / tydeus-gemma26 / codex-worker / eih-nemotron submission with unknown_reviewer_route)
            resolved = {**entry, "launch": launch}
            if entry.get("flags", {}).get("bounded_credit") and not automatic:
                raise HTTPException(409, "bounded_credit_requires_automatic_worker")
            if automatic and (
                reason := review_policy.automatic_cp_review_reason(resolved, review_policy.review_provider_billing(), bounded_worker=bounded_worker)
            ):
                raise HTTPException(409, reason)
            return resolved
    raise HTTPException(400, "unknown_reviewer_route")


async def _check_credit_parent(tx, route, parent_id):
    from hive.bus import budget

    contract = review_policy.paid_review.roster_contract(route)
    if contract and contract.provider != "deepseek-direct":
        parent = await budget.credit_parent(tx, parent_id)
        if not review_policy.paid_review.eligible_parent(contract, parent):
            raise HTTPException(409, "credit_review_ineligible")


async def _requested_review_route(req, now):
    bounded = False
    contract = review_policy.paid_review.BY_PIN.get(req.reviewer_route)
    if req.automatic and contract and review_policy.paid_review.admission_enabled():
        from hive.cp.routes import SEAT_HEARTBEAT_MAX_AGE_S

        async with hive_repo().connection() as tx:
            async with tx.execute(
                "SELECT capabilities FROM agents WHERE kind='zeroclaw' AND status='online' "
                "AND last_heartbeat>=? AND last_heartbeat<=?",
                (now - SEAT_HEARTBEAT_MAX_AGE_S, now),
            ) as cur:
                bounded = any(contract.capability in json_list(row[0]) for row in await cur.fetchall())
    route = _roster_route(req.reviewer_route, automatic=req.automatic, bounded_worker=bounded)
    bounded = bool(bounded and review_policy.bounded_review_route(route))
    if isinstance(req, BoundedReviewRequest) and not bounded:
        raise HTTPException(409, "weekly_spend_reservation_required")
    return route, bounded


def _reviewer_family_ok(
    route: Mapping[str, Any], author_model: Any, *, authors: Sequence[str] = (), from_seat: bool = True
) -> bool:
    """Check reviewer independence for the transport. Anthropic requires a bounded direct credit worker
    or an explicit seat while ``HIVE_ALLOW_ANTHROPIC_REVIEW=seat``.

    The reviewer loop applies the same rule before it emits ``submit_review``;
    this is the bus's own check, so a handler bug (or a hand-written call) still
    cannot route a review back to the author's family.
    """
    family = str(route.get("family") or "").strip()
    author_family = review_queue.family_of(str(author_model or "").strip())
    if not author_family:
        # An unknown author is never "cross-family": the row parks until its
        # author is known (audit 2026-11-11, M12: the rule was skipped whenever
        # ``claimed_model`` was unset, so a same-family review could be routed).
        return False
    blocked = set(review_queue.FORBIDDEN_FAMILIES) | set(review_queue.NEVER_REVIEW_FAMILIES)
    contract = review_policy.paid_review.roster_contract(route)
    if contract and contract.provider in {"anthropic-credit", "openai-api-credit"}:
        return review_policy.paid_review.independent(family, [author_model, *authors])
    if family == "anthropic" and _anthropic_seat_allowed(route):
        # ``from_seat`` False: a reroute of a child that is NOT already on a seat never opens the allowance
        if not from_seat:
            return False
        # the family table only names the spellings it lists: an id it does not know is its own family
        # ("model:<id>"), which would pass any "not the author's family" test. So for the Claude seat EVERY author
        # the row records must be a known, non-anthropic family and must not look like an anthropic id at all.
        for author in (str(author_model or ""), *authors):
            author = author.strip()
            author_fam = review_queue.family_of(author) if author else ""
            if (
                not author_fam
                or author_fam == "anthropic"
                or author_fam.startswith(review_queue.UNKNOWN_FAMILY_PREFIX)
                or _ANTHROPIC_AUTHOR_RE.search(author)
            ):
                return False
        blocked.discard("anthropic")
    blocked.add(author_family)  # after the allowance: a claude-authored row never goes to a claude seat
    return bool(family) and family not in blocked


#: An id that names an Anthropic model in any provider spelling (``anthropic.claude-...``, ``us.anthropic.*``,
#: ``bedrock/...``, ``openrouter/anthropic/...``, ``vertex/claude-...``, bare ``opus``): the same token idea as
#: deploy/hive_worker.py ``_FORBIDDEN_MODEL_RE``, plus ``fable``. Letters may not touch the token; digits may.
_ANTHROPIC_AUTHOR_RE = re.compile(r"(^|[^a-z])(claude|anthropic|opus|sonnet|haiku|fable)([^a-z]|$)", re.IGNORECASE)


_author_models = review_queue.author_models
_AUTHOR_MODELS_MAX_DEPTH = review_queue._AUTHOR_MODELS_MAX_DEPTH
_AUTHOR_TOO_DEEP = review_queue._AUTHOR_TOO_DEEP


#: Anthropic as a reviewer (operator 2026-11-13: "Anthropic can review backlog"). ``off`` (default): the family
#: stays forbidden everywhere. ``seat``: it is allowed ONLY for an explicit submit to a STUDIO seat route (the
#: roster row ``studio-claude-reviewer``: opt_in, location seat, ``hard:review-seat:claude``, so no fleet worker can
#: claim its child). Every automatic pick (reviewer loop, doctor, worker ladders) still reads
#: ``review_queue.FORBIDDEN_FAMILIES`` and never chooses anthropic, whatever this says.
ALLOW_ANTHROPIC_REVIEW_ENV = "HIVE_ALLOW_ANTHROPIC_REVIEW"


def _anthropic_seat_allowed(route: Mapping[str, Any]) -> bool:
    mode = str(os.environ.get(ALLOW_ANTHROPIC_REVIEW_ENV) or "off").strip().lower()
    return mode == "seat" and _is_seat_route(route) and bool(_seat_label(route))


async def _api_route_cap(tx: Any, route: Mapping[str, Any]) -> None:
    """A hosted (API) route's concurrency is a real cap (2026-11-09 18:00Z item 1).

    Operator evidence: "Muse shows 42 in flight vs 12 concurrency" -- the submit
    and re-pin endpoints had no capacity check, so one manual re-pin wave
    overcommitted a route's plan window. In-flight mirrors the reviewer loop's
    count: review children queued/claimed/running pinned to the route under ANY
    spelling (the zoder launch name or the model id). Local routes are bounded
    by their worker slots and are exempt. 409 ``route_at_capacity`` when full.
    """
    if str(route.get("location") or "").strip().lower() == "local":
        return
    from hive.cp.routes import launch_owners, route_from_roster, route_pin_keys, routes_from_roster  # local import

    built = route_from_roster(route)
    cap = built.concurrency  # the measured cap (Muse's override included)
    if cap <= 0:
        return
    if route.get("launch"):
        built = replace(built, launch=str(route.get("launch")))
    try:
        owners = launch_owners(routes_from_roster(price_for=lambda _m: None))
    except Exception:  # noqa: BLE001 - no roster: every spelling counts (the old rule)
        owners = {}
    # a pin that is ANOTHER route's launch name is that route's load (2026-11-12: TokenLab V4.1 vs the Freebuff seat)
    names = route_pin_keys(built, owners)
    if not names:
        return
    clauses = " OR ".join("lower(COALESCE(preferred_models, '')) LIKE ?" for _ in names)
    async with await tx.execute(
        "SELECT COUNT(*) FROM jobs WHERE kind LIKE 'review:%' "
        "AND status IN ('queued', 'claimed', 'running') "
        f"AND ({clauses})",
        tuple(f'%"{name}"%' for name in names),
    ) as cur:
        row = await cur.fetchone()
    if int(row[0] or 0) >= cap:
        raise HTTPException(409, "route_at_capacity")


#: The capability label prefix of a STUDIO seat route (2026-11-10). A seat child carries
#: ``hard:review-seat:<seat>`` in ``required_capabilities``: only the seat daemon advertises it, so no
#: fleet worker can claim (and then fail) a review it has no engine for.
SEAT_CAPABILITY_PREFIX = "review-seat:"


def _seat_label(route: Mapping[str, Any]) -> str:
    """``hard:review-seat:<seat>`` for a seat route, ``""`` for every other route.

    A route is a seat when its ``flags.seat.capability`` names a ``review-seat:`` capability; a
    malformed seat block is not a seat (fail closed: no label, and :func:`_seat_route_ok` refuses it).
    """
    flags = route.get("flags") if isinstance(route.get("flags"), Mapping) else {}
    seat = flags.get("seat") if isinstance(flags.get("seat"), Mapping) else None
    if seat is None:
        return ""
    cap = str(seat.get("capability") or "").strip().lower()
    if not cap.startswith(SEAT_CAPABILITY_PREFIX) or cap == SEAT_CAPABILITY_PREFIX:
        return ""
    return "hard:" + cap


def _is_seat_route(route: Mapping[str, Any]) -> bool:
    flags = route.get("flags") if isinstance(route.get("flags"), Mapping) else {}
    return isinstance(flags.get("seat"), Mapping) or str(route.get("location") or "").strip().lower() == "seat"


def _seat_route_ok(route: Mapping[str, Any], parent_result: Mapping[str, Any]) -> None:
    """Refuse a seat submit the policy does not allow (409), else return.

    * a seat route without a ``review-seat:`` capability is a roster bug: 409 ``seat_route_misconfigured``
      (a child without the label could be claimed by any worker);
    * the strength floor of the row's tier never refuses a seat submit (2026-11-11): it is ADVISORY at
      consumption -- a below-floor approve never closes the row and never counts toward approvals
      (``hive.bus.domain.review_dispatch``), so the seats take the whole backlog and the strong review
      they trigger closes it.
    """
    if not _seat_label(route):
        raise HTTPException(409, "seat_route_misconfigured")


def _seat_capabilities(existing: Any, route: Mapping[str, Any], *, bounded=False) -> list[str]:
    """``existing`` without any seat label, plus ``route``'s own label when it is a seat."""
    labels = [
        str(label).strip()
        for label in json_list(existing)
        if str(label or "").strip() and not str(label).strip().lower().startswith("hard:" + SEAT_CAPABILITY_PREFIX)
    ]
    labels = [label for label in labels if label not in review_policy.paid_review.HARD_CAPS]
    contract = review_policy.paid_review.roster_contract(route) if bounded else None
    label = "hard:" + contract.capability if contract else _seat_label(route)
    if label:
        labels.append(label)
    return labels


def _recent_or_live_review(children: list[dict[str, Any]], now: float) -> bool:
    """Whether any review child of the row is live, or young enough to be new."""
    for child in children:
        if not str(child.get("kind") or "").startswith(REVIEW_CHILD_PREFIX):
            continue
        if str(child.get("status") or "") in DEAD_REVIEW_STATUSES:
            continue  # ended without a verdict (incl. needs-review): not a review in flight
        if str(child.get("status") or "") in ACTIVE_JOB_STATUSES:
            return True
        started = child.get("started_at")
        if isinstance(started, (int, float)) and float(now) - float(started) <= REVIEW_EXISTS_WINDOW_S:
            return True
    return False


@router.post("/v1/admin/jobs/review-at-head")
async def admin_submit_review_at_head(req: ReviewAtHeadRequest, actor: str = Depends(require_orchestrator_actor)):
    """Submit an automatic review conditional on the exact observed delivery head."""
    return await admin_submit_review(req, actor)


@router.post("/v1/admin/jobs/review-bounded")
async def admin_bounded_review(req: BoundedReviewRequest, actor: str = Depends(require_orchestrator_actor)):
    """Require a bounded route before either mutation. Older receivers reject this path."""
    if req.reroute:
        if req.expected_head is not None:
            raise HTTPException(422, "reroute_does_not_accept_expected_head")
        return await admin_reroute_review(req, actor)
    return await admin_submit_review(req, actor)


@router.post("/v1/admin/jobs/review")
async def admin_submit_review(req: ReviewRequest, actor: str = Depends(require_orchestrator_actor)):
    """Create the review child of one needs-review row, pinned to a reviewer route.

    A row whose approval is for an OLDER head than it delivered is RE-REVIEWED
    (keyed by the delivered head), not refused: evidence that does not cover the
    delivered head is not a review of what was delivered. Idempotent otherwise --
    a live review child, or one submitted inside ``REVIEW_EXISTS_WINDOW_S``,
    answers 409 ``review_exists`` and nothing is written.

    This is the live reviewer loop's only write. The child and the parent
    marker come from :func:`hive.bus.domain.review_dispatch.dispatch_needs_review`
    -- the doctor's own needs-review dispatch, the same idempotency key -- so
    the two paths can never create two reviews for one row. What this endpoint
    adds is the reviewer route: the child's ``preferred_models`` is that
    route's model. The endpoint enforces transport policy and reviewer independence
    against the parent before creating a child.

    Idempotent for a live loop: a row that already has a live review child, or
    a review child submitted inside :data:`REVIEW_EXISTS_WINDOW_S`, answers 409
    ``review_exists`` and nothing is written.

    A row whose approval is for an OLDER head than the one it delivered is not
    refused: the dispatch re-reviews it, keyed by the delivered head (INBOX 40).

    A childless dispatch answers 409 ``not_reviewable`` with a machine-readable cause: the
    ``X-Review-Block-Reason`` header and a top-level ``reason`` body field (one of
    :data:`hive.bus.domain.review_dispatch.BLOCK_REASONS`), so the reviewer loop records WHY
    instead of retrying blind (punchlist J1/J13). Old clients still read the unchanged detail.
    """
    actor = _actor_name(actor)
    now = time.time()
    route, bounded = await _requested_review_route(req, now)
    # ONE head for every loop (hive.cp.heads): the head this row is judged at is
    # the facts' delivered head (the branch tip when the branch moved), else the
    # row's own result head.  Read before the bus write transaction (the CP
    # store is a separate file, but the order documents the intent).
    expected_head = getattr(req, "expected_head", None)
    empty_measurement = await measure_reported_empty(hive_repo(), req.job_id, expected_head) if expected_head else None
    judged = await judged_head_of_row(req.job_id)
    reuse_inputs = await read_verdict_reuse_inputs(hive_repo(), req.job_id)
    reuse_writes = []
    from hive.bus import operation_receipts

    await operation_receipts.begin()
    async with hive_repo().connection() as tx:
        operation = operation_receipts.current.get()
        if expected_head and not (operation and any(guard["job_id"] == req.job_id for guard in operation.guard)):
            # The direct endpoint and an envelope without this subject need the same
            # write lock that Operation.begin takes for an observed parent.
            await tx.execute("UPDATE jobs SET retry_count=retry_count WHERE id=?", (req.job_id,))
        async with tx.execute("SELECT status, result, claimed_model FROM jobs WHERE id=?", (req.job_id,)) as cur:
            row = await cur.fetchone()
        if not row:
            raise HTTPException(404, "not_found")
        status, raw_result, claimed_model = row[0], row[1], row[2]
        if str(status or "") not in REVIEWABLE_STATUSES:
            raise HTTPException(409, "not_reviewable", headers={BLOCK_REASON_HEADER: "status_not_reviewable"})
        try:
            result = json.loads(raw_result) if isinstance(raw_result, str) and raw_result else (raw_result or {})
        except (TypeError, ValueError):
            result = {}
        if not isinstance(result, dict):
            result = {}
        # INBOX 40: a marker that names the review of an OLDER head is not a
        # review of what was judged; the dispatch re-reviews it, keyed by the
        # judged head. Evidence that covers the head (or a review job that
        # moved the branch) keeps the refusal below.
        stale = stale_review_reason(
            result,
            judged_head=judged or None,
            # the author's own family is not the row's review (2026-11-11): the
            # same test the merge gate and the dispatch apply
            author_model=review_queue.legacy_author_model({"claimed_model": claimed_model}, result) or None,
            reviewer_model=await evidence_reviewer_model(tx, result),
        )
        _total, children = await hive_repo().list_jobs(tx, parent_job_id=req.job_id, limit=1000)
        marker_id = str(result.get("auto_review_job_id") or "").strip()
        # A marker only stands for a review of this row when the job it names
        # is STILL THERE and has not ended without a verdict.  Two strands
        # strand a parent for ever:
        #
        # * a PURGED child (a 404: the 2026-11-05 incident) -- the field named
        #   a job nobody could run, and every dispatch short-circuited on it;
        # * a DEAD child (failed/cancelled: the 2026-11-06 incident) -- the
        #   field named a review that never produced a verdict, so the parent
        #   waited for ever.
        #
        # Both fall through to the dispatch, which drops the marker and asks
        # again.  Reading "marker present" as "review exists" here is what
        # left those rows unreviewable for ever.
        #
        # The marker is looked up by id rather than only among the children: it
        # may name a review job that is not linked to this row as a child
        # (live 2026-11-06, 01a1b22e-1524) or one that was purged.
        marker_status = None
        marker_result = None
        if marker_id:
            async with tx.execute("SELECT status, result FROM jobs WHERE id=?", (marker_id,)) as marker_cursor:
                marker_row = await marker_cursor.fetchone()
            marker_status = None if marker_row is None else str(marker_row[0] or "")
            marker_result = None if marker_row is None else marker_row[1]
        marker_missing = marker_id != "" and marker_status is None
        # a DONE marker with no verdict for the judged head (2026-11-12: ``review_unverified``, or an approve of
        # the child's own push head) is dead too: the dispatch drops it and asks again, keyed past it -- unless
        # the row's OWN evidence already covers the head (then the row is reviewed whatever the child says)
        covered = bool(result.get("review_evidence") or result.get("verdict")) and stale is None
        marker_dead = (
            marker_status is not None
            and not covered
            and not finished_marker_stands(
                marker_status,
                marker_result,
                judged_head=judged or review_verdict.delivered_head({"id": req.job_id}, result) or None,
            )
        )
        marker_stands = marker_id != "" and not marker_missing and not marker_dead
        # dead reviews of the DELIVERED head (2026-11-07): three dead reviews of an older head never lock
        # a new head out of review for ever
        dead_reviews = dead_reviews_for_head(
            children, judged or review_verdict.delivered_head({"id": req.job_id}, result) or ""
        )
        if len(dead_reviews) >= MAX_DEAD_REVIEW_RETRIES:
            raise HTTPException(409, "review_exists")
        if marker_stands and stale is None:
            raise HTTPException(409, "review_exists")
        if _recent_or_live_review(children, now):
            raise HTTPException(409, "review_exists")
        # a signed review the gate granted ``pending`` (facts behind the branch tip) is the row's review in waiting
        if pending_gate_children(children, now)["live"]:
            raise HTTPException(409, "review_exists")
        # the row / per-head caps count the children the engine gate did NOT refuse; the refused ones have their own
        # (smaller) caps, and at any of the four the answer is the same ``review_exists`` the refused-review timer reads
        if review_cap_reached(
            children,
            judged or review_verdict.delivered_head({"id": req.job_id}, result) or "",
            row_cap=MAX_REVIEWS_PER_ROW,
            head_cap=MAX_REVIEWS_PER_HEAD,
        ):
            raise HTTPException(409, "review_exists")
        if stale is not None and rereview_dispatched_for_head(result, judged_head=judged or None):
            # one re-review per (row, head) WHILE it runs (2026-11-06): a re-review that finished without
            # covering the head (the review job advanced the branch) no longer locks the row for ever
            marker = str(result.get("auto_review_job_id") or "").strip()
            if any(
                str(child.get("id") or "") == marker
                and str(child.get("status") or "") in ACTIVE_JOB_STATUSES
                and str(child.get("status") or "") not in DEAD_REVIEW_STATUSES
                for child in children
            ):
                raise HTTPException(409, "review_exists")
        # the author by the legacy lookup (claimed_model, then the result's author fields): never a guess
        if not _reviewer_family_ok(
            route,
            review_queue.legacy_author_model({"claimed_model": claimed_model}, result),
            authors=_author_models(claimed_model, result),
        ):
            raise HTTPException(409, "author_family_route")
        if bounded:
            await _check_credit_parent(tx, route, req.job_id)
        seat = _is_seat_route(route)
        if seat:
            # a STUDIO seat (2026-11-10): capability-gated child, strength floor of the row's tier
            _seat_route_ok(route, result)
        await _api_route_cap(tx, route)  # a hosted route at its concurrency refuses (2026-11-09 18:00Z item 1)
        block: dict = {}
        try:
            child_id = await dispatch_needs_review(
                tx,
                hive_repo(),
                req.job_id,
                now=now,
                emit_event=emit_event,
                preferred_models=[str(route.get("launch") or route.get("model_id") or "")],
                statuses=REVIEWABLE_STATUSES,
                judged_head=judged or None,
                expected_head=expected_head,
                empty_measurement=empty_measurement,
                required_capabilities=_seat_capabilities([], route, bounded=bounded) or None,
                automatic=req.automatic,
                reuse_inputs=reuse_inputs,
                after_commit=reuse_writes,
                block_reason=block,
                # Explicit admin submit/reroute bypasses the merge gate: it needs
                # control-plane lifecycle facts the bus store does not carry, and
                # dispatch callers otherwise apply the row's base branch.
                base=NO_GATE,
            )
            if expected_head and child_id and not await child_reviews_head(tx, req.job_id, child_id, expected_head):
                raise ReviewHeadMismatch
        except ReviewHeadMismatch as exc:
            raise HTTPException(409, "review_head_mismatch") from exc
        except Exception as exc:  # noqa: BLE001 - only the dedup race is translated
            # Two reviewers (or the doctor) submitting for the same row at once:
            # the unique key is the truth, and the loser answers like any other
            # already-reviewed row instead of a 500.
            if not is_dedup_violation(exc):
                raise
            raise HTTPException(409, "review_exists") from exc
        # A childless dispatch can persist an empty-diff closure or gate evidence.
        # Commit that disposition before returning the existing conflict response.
        await tx.commit()
    await run_after_commit(reuse_writes)
    if not child_id:
        # The dispatch named WHY it made no child (punchlist J1/J13); the row-state reader is the
        # fallback for a refusal it did not type. The detail stays ``not_reviewable`` for every
        # client; the reason rides in the header and (via the app's error handler) the body.
        reason = str(block.get("reason") or "").strip() or await _review_block_reason(req.job_id)
        if expected_head and reason == "empty_diff_closed" and operation_receipts.current.get() is not None:
            # The operation envelope must commit the proven closure and its original disposition together.
            return {"ok": False, "job_id": req.job_id, "review_head_sha": expected_head, "reason": reason}
        raise HTTPException(409, "not_reviewable", headers={BLOCK_REASON_HEADER: reason})
    log.info(
        "review %s submitted for %s by %s (route %s, reason %s)",
        child_id,
        req.job_id,
        actor,
        route.get("id"),
        req.reason,
    )
    return {
        "ok": True,
        "job_id": req.job_id,
        "review_job_id": child_id,
        **({"review_head_sha": expected_head} if expected_head else {}),
        "reviewer_route": str(route.get("id") or ""),
        "reviewer_model": str(route.get("model_id") or ""),
        "actor": actor,
        "reason": req.reason,
    }


@router.post("/v1/admin/jobs/review-reroute")
async def admin_reroute_review(req: ReviewRerouteRequest, actor: str = Depends(require_orchestrator_actor)):
    """Move a QUEUED review child to another reviewer route (2026-11-06).

    A review pinned to a saturated route (the local gpt-oss-20b held 7 reviews while the hosted routes
    idled) waits for that route's workers only.  The reviewer loop calls this to re-pin the queued
    child to the next best route: ``preferred_models`` becomes the new route's model, and a host list
    the placer wrote (the ``live:offer:`` marker) is cleared so any worker may claim it.  Refused for
    a child that is not queued, a route in the author's family, Anthropic or MiMo.
    """
    actor = _actor_name(actor)
    now = time.time()
    route, bounded = await _requested_review_route(req, now)
    from hive.bus import operation_receipts

    await operation_receipts.begin()
    async with hive_repo().connection() as tx:
        async with tx.execute(
            "SELECT kind, status, parent_job_id, placement_reason, priority, required_capabilities, description, result, preferred_models, repo, head_branch, base_branch FROM jobs WHERE id=?",
            (req.job_id,),
        ) as cur:
            row = await cur.fetchone()
        if not row:
            raise HTTPException(404, "not_found")
        kind, status, parent_id, placement = (str(row[0] or ""), str(row[1] or ""), row[2], str(row[3] or ""))
        current_priority = row[4]
        current_caps = row[5]
        if not kind.startswith(REVIEW_CHILD_PREFIX):
            raise HTTPException(409, "not_a_review_child")
        if status != "queued":
            raise HTTPException(409, "not_reroutable")
        author_model = None
        parent_authors: list[str] = []
        parent_result: dict[str, Any] = {}
        if parent_id:
            async with tx.execute("SELECT claimed_model, result FROM jobs WHERE id=?", (parent_id,)) as cur:
                parent = await cur.fetchone()
            parent_result = _json_obj(parent[1]) if parent else {}
            author_model = (
                review_queue.legacy_author_model({"claimed_model": parent[0]}, parent_result) if parent else None
            )
            parent_authors = _author_models(parent[0], parent_result) if parent else []
        # the Claude seat opens only for a child that is ALREADY on a seat (hard:review-seat:* label)
        on_seat = any(
            str(c).strip().lower().startswith("hard:" + SEAT_CAPABILITY_PREFIX) for c in json_list(current_caps)
        )
        if not _reviewer_family_ok(route, author_model, authors=parent_authors, from_seat=on_seat):
            raise HTTPException(409, "author_family_route")
        if bounded:
            await _check_credit_parent(tx, route, parent_id)
        state = parent_result.get("review_state") or {}
        tried = review_queue.tried_route_names(state if isinstance(state, dict) else {}, review_queue.load_roster())
        aliases = {str(route.get(k) or "").strip().lower() for k in ("id", "model_id", "launch")}
        if tried.intersection(aliases):
            raise HTTPException(409, "reviewer_route_already_tried")
        if _is_seat_route(route):
            _seat_route_ok(route, parent_result)
            if parent_id and route["id"] == review_seat_size.AGY:
                _, siblings = await hive_repo().list_jobs(tx, parent_job_id=parent_id, limit=1000)
                if await asyncio.to_thread(
                    review_seat_size.known_oversize,
                    parent_id,
                    row[9],
                    row[10],
                    row[11],
                    review_seat_size.dispatch_head(row[6]),
                    siblings,
                ):
                    raise HTTPException(409, "seat_diff_too_large")
        await _api_route_cap(tx, route)  # a hosted route at its concurrency refuses (2026-11-09 18:00Z item 1)
        sets: dict[str, Any] = {
            # the name the worker zoder config serves (2026-11-09: model_id gpt-oss-20b is not a configured
            # reviewer route)
            "preferred_models": json.dumps([str(route.get("launch") or route.get("model_id") or "")]),
            "last_update_at": now,
        }
        # a seat child moved to a fleet route loses its seat label (any worker may claim it), and a child moved
        # ONTO a seat gets the seat's label (no fleet worker can claim it) -- 2026-11-10
        parked = review_policy.paid_review.recent_parks(_json_obj(row[7]), now)
        if req.automatic and parked:
            target = str(route.get("launch") or route.get("model_id") or "")
            if target in parked:
                raise HTTPException(409, "reviewer_route_already_tried")
            if any(pin in parked for pin in json_list(row[8])):
                sets["retry_backoff_until"] = None
        changed_brief = review_policy.review_brief_mode(str(row[6] or ""), automatic=req.automatic)
        if changed_brief != str(row[6] or ""):
            sets["description"] = changed_brief
        caps = _seat_capabilities(current_caps, route, bounded=bounded)
        unmetered = "hard:" + review_policy.UNMETERED_REVIEW_CAP
        caps = [c for c in caps if c != unmetered]
        if req.automatic and review_policy.require_unmetered_review() and not bounded and not _is_seat_route(route):
            caps.append(unmetered)
        if caps != [str(c).strip() for c in json_list(current_caps) if str(c or "").strip()]:
            sets["required_capabilities"] = json.dumps(caps) if caps else None
        # a review queued before reviews outranked verifications (2026-11-07) is lifted to the review floor
        # when it moves; a higher priority is kept, never lowered
        lifted = review_priority(current_priority)
        if lifted != current_priority:
            sets["priority"] = lifted
        if placement.startswith(OFFER_MARKER_PREFIX):
            sets["eligible_hosts"] = json.dumps([])
            sets["placement_reason"] = "review-reroute:" + str(route.get("id") or "")
        updated = await hive_repo().patch_job_status(tx, req.job_id, sets=sets, expected_status="queued")
        if not updated:
            raise HTTPException(409, "not_reroutable")
        await emit_event(
            tx,
            "job.review_reroute",
            {"id": req.job_id, "route": route.get("id"), "model": route.get("model_id"), "actor": actor},
            commit=False,
        )
        await tx.commit()
    log.info("review %s rerouted to %s by %s (%s)", req.job_id, route.get("id"), actor, req.reason)
    return {
        "ok": True,
        "job_id": req.job_id,
        "reviewer_route": str(route.get("id") or ""),
        "reviewer_model": str(route.get("model_id") or ""),
        "actor": actor,
        "reason": req.reason,
    }


#: The statuses an offer may touch. A queued row is the placer's input, and a
#: requeued row is queued again; a claimed/running/terminal row must never have
#: its host list rewritten under the worker holding it.
OFFERABLE_STATUSES = ("queued",)
#: A host agent counts as a known worker while it is not gone for good.
WORKER_AGENT_STATUSES = ("online", "idle", "stale")


def _json_obj(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            value = json.loads(raw)
        except (TypeError, ValueError):
            return {}
        return value if isinstance(value, dict) else {}
    return {}


#: How a live offer marks the host list it wrote. ``eligible_hosts`` written by
#: this endpoint is a PREFERENCE and may be replaced by the next offer; only a
#: submit-time list (no marker) is a pin.
OFFER_MARKER_PREFIX = "live:offer:"


def _host_list(raw: Any) -> list[str]:
    """A list of host names from a JSON column or an already-parsed list."""
    if isinstance(raw, (list, tuple, set)):
        return [str(host).strip() for host in raw if str(host or "").strip()]
    return [str(host).strip() for host in json_list(raw) if str(host or "").strip()]


def _pin_refusal(requirements: Any, pinned_hosts: Any, hosts: list[str]) -> str:
    """``"pinned"`` when the job's own pin forbids these hosts, else ``""``.

    Two pins exist on a row: a ``hardware_id`` in ``requirements`` (one machine)
    and a submit-time ``eligible_hosts`` list without the wildcard. A list this
    endpoint itself wrote (:data:`OFFER_MARKER_PREFIX` in ``placement_reason``)
    is NOT a pin: it is the last offer, and the placer must be able to re-offer
    the row to a different host -- otherwise the first offer would freeze the
    job's whole host set for ever.
    """
    wanted = {host.lower() for host in hosts}
    hardware = str(_json_obj(requirements).get("hardware_id") or "").strip().lower()
    if hardware and wanted != {hardware}:
        return "pinned"
    existing = [host.lower() for host in _host_list(pinned_hosts)]
    if existing and "*" not in existing and not wanted <= set(existing):
        return "pinned"
    return ""


def _job_labels(kind: Any, required_capabilities: Any) -> set[str]:
    """The hard labels this job carries, including the kind's mapped capability."""
    labels = {str(label).strip() for label in json_list(required_capabilities) if str(label or "").strip()}
    name = str(kind or "")
    for prefix, label in KIND_WORKSPACE_CAPABILITY.items():
        if name.startswith(prefix):
            labels.add(label)
    return labels


async def _host_admission_states(names: list[str], *, now: float) -> dict[str, str]:
    """``host_caps`` admission state per host: ``quarantined`` | ``draining`` | ``admitted``.

    Defence in depth for the offer path (INBOX 23): the live handlers re-check
    at execution time, so a control-plane store that cannot be read must never
    take the placement path down with it -- unreadable means no guard, never a
    refusal (the ``host_caps_ledger`` principle).
    """
    if not names:
        return {}
    placeholders = ",".join("?" for _ in names)
    try:
        async with cp_connection() as db:
            async with await db.execute(
                "SELECT host, draining, drain_at, quarantined_until FROM host_caps WHERE lower(host) IN ("
                + placeholders
                + ")",
                tuple(names),
            ) as cur:
                rows = await cur.fetchall()
    except Exception:
        log.warning("host_caps unreadable; offering without the admission guard", exc_info=True)
        return {}
    out: dict[str, str] = {}
    for host, draining, drain_at, quarantined_until in rows:
        out[str(host).strip().lower()] = host_state_name(
            draining=bool(draining),
            drain_at=drain_at,
            quarantined_until=quarantined_until,
            now=now,
        )
    return out


@router.post("/v1/admin/jobs/offer")
async def admin_offer_job(req: OfferRequest, actor: str = Depends(require_orchestrator_actor)):
    """Prefer ``hosts`` for one queued job (the live placer's only write).

    An offer is a PREFERENCE: ``eligible_hosts`` is what the claim path filters
    on, so writing it steers the job to the hosts the placer chose without
    pinning it there for ever (a host that never claims leaves the row queued
    for the next offer).

    Refused (409, nothing written):

    * the row is not ``queued`` -- never a claimed, running or terminal job;
    * the row is pinned: a ``hardware_id`` requirement, or a submit-time
      ``eligible_hosts`` list the offered hosts are not a subset of;
    * a host is not a known worker agent (online/idle/stale, not an
      orchestrator and not the doctor);
    * a ``pool-*`` host that does not advertise ``pool:full`` (the old driver worker) for a job that does
      not ask for ``hard:pool:light``;
    * a host the job already failed on (``failed_hosts``);
    * a host ``host_caps`` admits no longer: quarantined or draining
      (``quarantined_host:``/``draining_host:``). An unreadable caps store
      skips the guard rather than blocking the offer.
    """
    actor = _actor_name(actor)
    hosts = [str(host).strip() for host in req.hosts if str(host or "").strip()]
    if not hosts:
        raise HTTPException(400, "no_hosts")
    now = time.time()
    placeholders = ",".join("?" for _ in hosts)
    async with hive_repo().connection() as tx:
        from hive.bus import exclusion_recovery
        from hive.bus.routers.jobs import _bounded_claim_read
        await _bounded_claim_read(exclusion_recovery.recover(hive_repo(), tx, req.job_id))
        async with tx.execute(
            "SELECT status, kind, requirements, required_capabilities, eligible_hosts, failed_hosts, "
            "placement_reason, result FROM jobs WHERE id=?",
            (req.job_id,),
        ) as cur:
            row = await cur.fetchone()
        if not row:
            raise HTTPException(404, "not_found")
        status, kind, requirements, capabilities, eligible_hosts, failed_hosts, placement_reason, raw_result = row
        if str(status or "") not in OFFERABLE_STATUSES:
            raise HTTPException(409, "not_offerable")
        # the submitter's pin survives our own offers: the first one copies it
        # to result.pinned_hosts before eligible_hosts is overwritten, and every
        # later offer is checked against that copy, not against our preference
        result = _json_obj(raw_result)
        submitter_pin = _host_list(result.get("pinned_hosts"))
        if not submitter_pin and not str(placement_reason or "").startswith(OFFER_MARKER_PREFIX):
            submitter_pin = _host_list(eligible_hosts)
        pinned = _pin_refusal(requirements, submitter_pin, hosts)
        if pinned:
            raise HTTPException(409, pinned)
        async with tx.execute(
            f"SELECT host, kind, runtime, status, capabilities FROM agents WHERE lower(host) IN ({placeholders})",
            tuple(host.lower() for host in hosts),
        ) as cur:
            agents = {str(r[0]).strip().lower(): r for r in await cur.fetchall()}
        labels = _job_labels(kind, capabilities)
        failed = {str(host).strip().lower() for host in json_list(failed_hosts) if str(host or "").strip()}
        admission = await _host_admission_states([host.lower() for host in hosts], now=now)
        # the host name the fleet knows, not the caller's casing: two spellings
        # of one machine must never become two eligible hosts
        canonical: list[str] = []
        for host in hosts:
            name = host.lower()
            agent = agents.get(name)
            if agent is None or str(agent[3] or "") not in WORKER_AGENT_STATUSES:
                raise HTTPException(409, f"unknown_host:{host}")
            if str(agent[1] or "") == "doctor" or str(agent[2] or "") in ORCHESTRATOR_RUNTIMES:
                raise HTTPException(409, f"ineligible_host:{host}")
            if pool_light_only(name, json_list(agent[4])) and POOL_LIGHT_CAPABILITY not in labels:
                raise HTTPException(409, f"ineligible_host:{host}")
            if name in failed:
                raise HTTPException(409, f"failed_host:{host}")
            state = admission.get(name)
            if state == "quarantined":
                raise HTTPException(409, f"quarantined_host:{host}")
            if state == "draining":
                raise HTTPException(409, f"draining_host:{host}")
            known_name = str(agent[0]).strip()
            if known_name not in canonical:
                canonical.append(known_name)
        sets: dict[str, Any] = {
            "eligible_hosts": json.dumps(canonical),
            "placement_reason": OFFER_MARKER_PREFIX + ",".join(canonical),
            "last_update_at": now,
        }
        if submitter_pin and not result.get("pinned_hosts"):
            result["pinned_hosts"] = list(submitter_pin)
            sets["result"] = json.dumps(result)
        updated = await hive_repo().patch_job_status(tx, req.job_id, sets=sets, expected_status="queued")
        if not updated:
            raise HTTPException(409, "not_offerable")
        await emit_event(
            tx,
            "job.offer",
            {"id": req.job_id, "hosts": canonical, "actor": actor, "reason": req.reason},
            commit=False,
        )
        await tx.commit()
    log.info("offer %s -> %s by %s (%s)", req.job_id, canonical, actor, req.reason)
    return {
        "ok": True,
        "job_id": req.job_id,
        "hosts": canonical,
        "eligible_hosts": canonical,
        "actor": actor,
        "reason": req.reason,
    }


@router.post("/v1/admin/jobs/purge", dependencies=[Depends(require_orchestrator_actor)])
async def admin_purge_jobs(req: PurgeRequest):
    """Permanently remove terminal dead-letter jobs (doctor 'remove' action).

    Safety: ONLY purges jobs currently in 'dead-letter'. Anything else
    (active, or other-terminal done/failed/cancelled) is refused so a stray or
    buggy caller cannot delete live or historical work."""
    results: dict = {"ok": [], "not_found": [], "skipped_not_dead_letter": []}
    deleted: list[str] = []
    async with connect_db() as db:
        for job_id in req.job_ids:
            async with db.execute("SELECT status FROM jobs WHERE id=?", (job_id,)) as cur:
                row = await cur.fetchone()
            if not row:
                results["not_found"].append(job_id)
                continue
            if row[0] != "dead-letter":
                results["skipped_not_dead_letter"].append(job_id)
                continue
            cur = await db.execute("DELETE FROM jobs WHERE id=? AND status='dead-letter'", (job_id,))
            if (getattr(cur, "rowcount", 0) or 0) != 1:
                # the row left dead-letter between the read and the delete (M16: the
                # rowcount was ignored, so a lost race still counted as purged)
                results["skipped_not_dead_letter"].append(job_id)
                continue
            # the job's audit-log rows go with it, through the one cascade helper (M16)
            await _cascade_delete_jobs(db, [job_id])
            deleted.append(job_id)
            results["ok"].append(job_id)
            # DEPENDENCY RELEASE (incident 2026-10-27): released in the SAME
            # transaction as the deletes, per purged id.
            await release_dependencies(db, job_id, "dead-letter", emit_event=emit_event)
        await db.commit()
    if deleted:
        async with connect_db() as event_db:
            await emit_event(event_db, "jobs.purged", {"count": len(deleted), "reason": req.reason})
    return {**results, "deleted": len(deleted), "matched_ids": deleted}


@router.post("/v1/jobs/purge", dependencies=[Depends(require_orchestrator_actor)])
async def purge_jobs(req: JobPurgeRequest):
    """Housekeeping purge: delete the terminal jobs matching the given filters.

    Every filter that is set is ANDed. Active statuses (queued/offered/claimed/
    running/needs-review) are excluded unless ``include_active`` is set, so a
    stray call cannot delete live work. This is the route the doctor's retention
    sweep uses (``{"ids": [...], "reason": "doctor-retention-sweep"}``) and the
    one the bus SOP contract names; dependents of a purged row are released in
    the same transaction."""
    where: list[str] = []
    args: list[Any] = []
    if req.ids:
        where.append("id IN ({})".format(",".join("?" for _ in req.ids)))
        args.extend(req.ids)
    if req.kind_prefix:
        where.append("kind LIKE ?")
        args.append(req.kind_prefix + "%")
    statuses: list[str] = []
    if req.status:
        statuses.append(req.status)
    if req.statuses:
        statuses.extend(req.statuses)
    if statuses:
        where.append("status IN ({})".format(",".join("?" for _ in statuses)))
        args.extend(statuses)
    if req.description_contains:
        where.append("description LIKE ?")
        args.append("%" + req.description_contains + "%")
    if req.submitter_urn:
        where.append("submitter_urn = ?")
        args.append(req.submitter_urn)
    if req.older_than_seconds is not None:
        where.append("started_at <= ?")
        args.append(time.time() - float(req.older_than_seconds))
    if not req.include_active:
        where.append("status NOT IN ({})".format(",".join("?" for _ in ACTIVE_JOB_STATUSES)))
        args.extend(ACTIVE_JOB_STATUSES)
    if not where:
        raise HTTPException(422, "refusing an unfiltered purge: set ids or at least one filter")
    sql = "SELECT id FROM jobs WHERE " + " AND ".join(where)
    if req.ids:
        # One row per requested id, so the response can report what matched.
        sql += f" LIMIT {len(req.ids) * 4}"
    matched: list[str] = []
    deleted: list[str] = []
    async with connect_db() as db:
        async with db.execute(sql, tuple(args)) as cur:
            matched = [r[0] for r in await cur.fetchall()]
        if matched:
            # Read each row's status BEFORE the delete: a done row releases its
            # dependents, anything else fails them (2026-11-07).
            before = await job_statuses(db, matched)
            deleted = await _cascade_delete_jobs(db, matched, allow_active=req.include_active)
            for jid in deleted:
                await release_dependencies(db, jid, before.get(jid) or DEP_PURGED_STATUS, emit_event=emit_event)
            await db.commit()
    if deleted:
        async with connect_db() as event_db:
            await emit_event(event_db, "jobs.purged", {"count": len(deleted), "reason": req.reason})
    return {"deleted": len(deleted), "matched_ids": deleted}


@router.post("/v1/admin/jobs/reclassify")
async def admin_reclassify_jobs(req: ReclassifyRequest, actor: str = Depends(require_orchestrator_actor)):
    """Admin override to move terminal (esp. dead-letter) jobs to a safe target
    status, bypassing ALLOWED_TRANSITIONS. The doctor uses status='needs-review'
    to surface ambiguous dead-letter jobs for a human."""
    if req.status not in RECLASSIFY_ALLOWED_TARGETS:
        raise HTTPException(422, f"status must be one of {sorted(RECLASSIFY_ALLOWED_TARGETS)}")
    attach = False
    gate_tally: list = []  # the engine gate's file writes, run after the commit (run_after_commit)
    if req.status == "done":
        proof = (req.fields or {}).get("closure_evidence")
        # a review child whose verdict the parent never read is completed so the bus attaches it
        # (``reconcile_review_parent``, the same path a worker's own done takes; 2026-11-07)
        attach = isinstance(proof, dict) and str(proof.get("reason") or "") == REPORT_ATTACH_REASON
        if not attach and (not isinstance(proof, dict) or not str(proof.get("merged_into") or "").strip()):
            raise HTTPException(422, "status done requires fields.closure_evidence.merged_into (the merge proof)")
    # FB51: reopening dead-letter as queued is an explicit override, not a
    # silent transition. The guard is checked per row before any write, so a
    # refused batch leaves every row untouched.
    actor = _actor_name(actor)
    results: dict = {
        "ok": [],
        "not_found": [],
        "skipped_done": [],
        "skipped_in_flight": [],
        "skipped_retry_budget": [],
        "skipped_conflict": [],
    }
    overrides: list[dict] = []
    review_inputs = {}
    if req.status == "needs-review" and legacy_review_dispatch_enabled():
        for job_id in dict.fromkeys(req.job_ids):
            review_inputs[job_id] = (
                await judged_head_of_row(job_id),
                await read_verdict_reuse_inputs(hive_repo(), job_id),
            )
    # Storage via the HiveMindRepository ABC on one transaction (EPIMONE shape).
    async with hive_repo().connection() as tx:
        for job_id in req.job_ids:
            row = await _budget_row(tx, job_id)
            if not row:
                results["not_found"].append(job_id)
                continue
            if row[0] == "done" and not _superseded_done_close(req):
                results["skipped_done"].append(job_id)
                continue
            # a supersession close (2026-11-13): re-checked server-side whatever the caller says, and its
            # dependents are settled by what the proof says (below)
            supersession = _supersession_proof(req)
            proven_in_target = False
            if row[0] == "done" or supersession is not None:
                refusal = await _supersession_refusal(
                    tx,
                    job_id,
                    supersession if supersession is not None else (req.fields or {}).get("closure_evidence"),
                    req.fields,
                )
                if refusal:
                    log.warning("supersession close of %s refused: %s actor=%s", job_id, refusal, actor)
                    results["skipped_done" if row[0] == "done" else "skipped_conflict"].append(job_id)
                    continue
                proven_in_target = supersession is not None and str(supersession["reason"]) in (
                    SUPERSEDE_IN_TARGET_REASONS
                )
            if _in_flight_refused(row, req):
                log.warning(
                    "reclassify of %s refused: in flight (%s, claimed_by=%s) actor=%s", job_id, row[0], row[3], actor
                )
                results["skipped_in_flight"].append(job_id)
                continue
            if not _row_guards_match(row, req):
                # The caller planned from another status / retry_count: the row
                # moved since, so nothing is written (doctor supervisor CAS).
                results["skipped_conflict"].append(job_id)
                continue
            if req.status == "done" and row[0] not in RECLASSIFY_DONE_FROM:
                results["skipped_conflict"].append(job_id)
                continue
            if req.status == "failed" and row[0] not in RECLASSIFY_FAILED_FROM:
                results["skipped_conflict"].append(job_id)
                continue
            if attach and (row[0] != "needs-review" or not await _is_review_child(tx, job_id)):
                # only a needs-review review child is ever completed without a merge proof
                results["skipped_conflict"].append(job_id)
                continue
            dead_letter_override = row[0] == "dead-letter" and req.status == "queued"
            if dead_letter_override and not _override_ok(req):
                raise HTTPException(
                    422,
                    "dead-letter -> queued requires override_max_retries=true with a non-empty override_reason",
                )
            if req.status == "queued" and _retry_budget_exhausted(row[1], row[2]):
                # reclassify -> queued is a requeue: same retry-budget rule.
                if not _override_ok(req):
                    log.warning(
                        "reclassify->queued of %s refused: no retry budget (max_retries=%s retry_count=%s) actor=%s",
                        job_id,
                        row[1],
                        row[2],
                        actor,
                    )
                    results["skipped_retry_budget"].append(job_id)
                    continue
                log.warning(
                    "reclassify->queued of %s OVERRIDES its retry budget (max_retries=%s retry_count=%s) "
                    "actor=%s override_reason=%s",
                    job_id,
                    row[1],
                    row[2],
                    actor,
                    req.override_reason,
                )
                overrides.append(
                    {
                        "id": job_id,
                        "max_retries": row[1],
                        "retry_count": row[2],
                        "override_reason": req.override_reason,
                    }
                )
            if req.status == "queued":
                # Full requeue semantics through the same repository operation
                # that archives the cleared result (FB51).
                from hive.bus.domain import review_intent

                if row[0] in {"failed", "cancelled", "dead-letter", "needs-review"}:
                    refusal = await review_intent.requeue_refusal(tx, job_id)
                    if refusal:
                        bucket = "skipped_retry_budget" if refusal == review_intent.EXHAUSTED else "skipped_conflict"
                        results[bucket].append(job_id)
                        continue
                changed = await hive_repo().archive_and_requeue_job(
                    tx,
                    job_id=job_id,
                    actor=actor,
                    reason=(req.override_reason or req.reason) if dead_letter_override else req.reason,
                    archived_at=time.time(),
                    expected_status=row[0],
                    action="reclassify",
                )
                if changed == 1 and dead_letter_override:
                    await hive_repo().insert_job_audit(
                        tx,
                        job_id=job_id,
                        ts=time.time(),
                        actor_urn=actor,
                        old_status=row[0],
                        new_status="queued",
                        old_claimed_by=row[3],
                        new_claimed_by=None,
                        patch_json=json.dumps(
                            {
                                "action": "reclassify",
                                "override": "dead-letter",
                                "reason": req.override_reason,
                                "max_retries": row[1],
                                "retry_count": row[2],
                            }
                        ),
                    )
            else:
                sets = {"status": req.status, "claimed_by": None, "claimed_at": None}
                if req.status == "done":
                    sets["ended_at"] = time.time()
                if req.expected_result_fields is not None:
                    # Compare-and-set on the result the caller PROVED: checked
                    # on the value read in this transaction, and the write is
                    # a result CAS against that same value.
                    raw = await _read_result(tx, job_id)
                    if not _result_fields_match(raw, req.expected_result_fields):
                        results["skipped_conflict"].append(job_id)
                        continue
                    changed = await _patch_result_cas(
                        tx, job_id, sets, row[0], raw, req.fields or {}, req.expected_retry_count
                    )
                elif req.fields:
                    # A FIELD repair rides the same status move. The merge is
                    # written by ONE compare-and-set (see `_patch_result_cas`): a
                    # null-safe match on the value read here guards the payload
                    # as well as `status`, so a concurrent writer
                    # that replaced the result between this read and the write
                    # makes the WHERE fail and the row is reported as a conflict --
                    # never a merge that silently drops their value.
                    raw = await _read_result(tx, job_id)
                    changed = await _patch_result_cas(
                        tx, job_id, sets, row[0], raw, req.fields, req.expected_retry_count
                    )
                else:
                    changed = await hive_repo().patch_job_status(
                        tx, job_id, sets=sets, expected_status=row[0], expected_retry_count=req.expected_retry_count
                    )
            if changed != 1:
                results["skipped_conflict"].append(job_id)
                continue
            if job_id in review_inputs:
                # a reclassify asks for the review of the head the row is
                # JUDGED at (the branch tip when the branch moved), never the
                # stale result head
                await dispatch_needs_review(
                    tx,
                    hive_repo(),
                    job_id,
                    now=time.time(),
                    emit_event=emit_event,
                    judged_head=review_inputs[job_id][0] or None,
                    reuse_inputs=review_inputs[job_id][1],
                    after_commit=gate_tally,
                )
            if attach:
                await reconcile_review_parent(
                    tx, hive_repo(), job_id, now=time.time(), emit_event=emit_event, after_commit=gate_tally
                )
            if req.status == "cancelled":
                # 2026-11-07: a reclassify to cancelled (the supersede path:
                # fields.superseded_by_job names the replacement) settles the
                # row's dependents in this transaction: re-pointed to the
                # replacement when it exists, else cancelled (dependency_failed).
                #
                # 2026-11-13: a close PROVEN to be in the target (already_in_target, merged_via_tip) releases its
                # dependents as SATISFIED (the work is in the target, like a done/merged dependency); a sibling
                # close re-points them to ``superseded_by_job``; nothing cascades a dependency_failed cancel.
                await release_dependencies(
                    tx, job_id, "done" if proven_in_target else "cancelled", emit_event=emit_event
                )
            results["ok"].append(job_id)
        await tx.commit()
    await run_after_commit(gate_tally)
    async with hive_repo().connection() as event_tx:
        for job_id in results["ok"]:
            await emit_event(
                event_tx,
                "job.reclassified",
                {"id": job_id, "new_status": req.status, "reason": req.reason},
            )
        await event_tx.commit()
    await _emit_overrides([item for item in overrides if item["id"] in results["ok"]], actor, req.reason)
    return results
