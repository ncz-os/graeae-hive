"""Job endpoints (Phase 1c router extraction).

Started with the read routes (GET /v1/jobs, GET /v1/jobs/{job_id}); the write
routes (submit/next/patch/claim/release/auto-retry) migrate here next.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import time
from typing import Any, Literal

from fastapi import APIRouter, Depends, Header, HTTPException
from fastapi.responses import JSONResponse, Response

import queue_logic
import retry_policy

try:
    import aiosqlite
except ModuleNotFoundError:
    from hive.persistence import _sqlite_async as aiosqlite

from hive import review_queue, review_record
from hive import scheduler as sched
from hive.bus import claim_hold, exclusion_recovery, plan_lane, provider_slots
from hive.bus.deps import (
    ACTIVE_AGENT_STATUSES,
    CLAIM_SCAN_WINDOW,
    DEP_DEAD_STATUSES,
    HOST_DENYLIST,
    TERMINAL_JOB_STATUSES,
    VALID_JOB_STATUSES,
    clamp_limit,
    commit_events,
    connect_db,
    emit_event,
    hive_repo,
    is_admin_tier,
    release_dependencies,
    require_orchestrator_actor,
    require_orchestrator_submitter,
    uuidv7,
)
from hive.bus.domain import author_record, delivery_gate, elastic_slots, review_intent, spend
from hive.bus.domain import branch_admission as _ba_mod
from hive.bus.domain import jobs as jobs_domain
from hive.bus.domain.branch_admission import branch_admission
from hive.bus.domain.capacity_ledger import _capacity_ledger
from hive.bus.domain.eligibility import (
    THROTTLE_HEADROOM,
    _norm_str,
    _norm_str_set,
    agent_kind_aliases,
    heavy_repo_required_for_kind,
    host_pin_warnings,
    job_agent_eligible,
)
from hive.bus.domain.failure import engine_unavailable, infrastructure_failure
from hive.bus.domain.jobs import (
    CACHE_TTL_SECONDS,
    CLAIM_LEASE_SECONDS,
    MAX_DECLINE_REQUEUES,
    NO_REPO_MAPPING_DECLINE_BUDGET,
    STATUS_TRANSITIONS,
    SUBSCRIPTION_PROVIDERS,
    _cache_json,
    _safe_nonneg_int,
    _safe_str,
    cache_key_for,
    field_was_set,
    hallucination_check,
    is_dedup_violation,
    is_readonly_prefix_kind,
    is_unresolvable_release,
    json_list,
    kind_requires_commit,
    normalize_result_payload,
    repo_mapping_problem,
    stable_worker_id,
    valid_completion_proof,
    valid_readonly_completion_proof,
)
from hive.bus.domain.model_admission import admission_notices, admission_warnings, forbidden_model, served_model_names
from hive.bus.domain.review_dispatch import (
    deferred_review_writes,
    dispatch_needs_review,
    legacy_review_dispatch_enabled,
    read_verdict_reuse_inputs,
    reconcile_review_parent,
    reuse_intent_verdict,
    run_after_commit,
)
from hive.bus.domain.workspace import resolve_workspace_shadow
from hive.bus.multiproc import claim_candidate_order
from hive.bus.schemas import (
    AuthorRecordRequest,
    CodexAuthorizationRequest,
    JobCleanupWarning,
    JobCreate,
    JobUpdate,
)
from hive.core import minimax_budget, role_slots
from hive.core.job_pricing import USAGE_FIELDS, decode_result, estimate_job_cost, has_usage
from hive.core.models import COST_TIERS
from hive.cp import gpu_pool, gpu_slots
from hive.cp import placer_bus as _placer_bus
from hive.cp.placer import placer_mode as _placer_mode
from hive.persistence.sqlite import DependencyNotReady, SqlExpr
from hive.placement_backoff import ALL_RUNGS_FULL, host_release


def _keep_existing_move(current, second):
    """Use the second-engine move only when that engine returned a move."""
    return second if second is not None else current


#: The bus columns :func:`hive.cp.gpu_pool.demand_from_jobs` reads.
_GPU_POOL_COLUMNS = (
    "kind",
    "status",
    "preferred_models",
    "claimed_model",
    "claimed_provider",
    "claim_lease_expires_at",
    "required_capabilities",
)
_GPU_POOL_ROWS_SQL = (
    "SELECT " + ", ".join(_GPU_POOL_COLUMNS) + " FROM jobs WHERE status IN ('queued','offered','claimed','running')"
)


async def gpu_pool_read(tx, now: float, *, engines=None, exclude_offer=None):
    """``(engines, demand, split)`` for the pooled GPU engines from the bus rows on ``tx``; ``None`` unconfigured."""
    if engines is None:
        engines = await asyncio.to_thread(gpu_pool.engines)
    if not engines:
        return None
    sql = _GPU_POOL_ROWS_SQL
    params = ()
    if exclude_offer is not None:
        sql += " AND NOT (id = ? AND status = 'offered')"
        params = (exclude_offer,)
    async with tx.execute(sql, params) as cur:
        rows = await cur.fetchall()
    demand = gpu_pool.demand_from_jobs(
        [dict(zip(_GPU_POOL_COLUMNS, tuple(row), strict=False)) for row in rows], engines, now=now
    )
    return engines, demand, gpu_pool.split(engines, demand, override=gpu_pool.override_at())


async def _live_gpu_pool_engines():
    if gpu_pool.mode() == "live":
        return await _bounded_claim_read(asyncio.to_thread(gpu_pool.engines))
    return []


async def _locked_gpu_pool_read(tx, engines, *, exclude_offer=None):
    repo = hive_repo()
    if not repo.supports_atomic_pool_cap:
        raise HTTPException(503, "live GPU pool requires transactional pool locking")
    try:
        await _bounded_claim_read(repo.lock_gpu_pool(tx))
        return await _bounded_claim_read(gpu_pool_read(tx, time.time(), engines=engines, exclude_offer=exclude_offer))
    except HTTPException:
        raise
    except Exception as exc:
        log.warning("GPU pool admission unavailable: %s: %s", type(exc).__name__, exc)
        raise HTTPException(503, "GPU pool admission unavailable") from exc


def _gpu_pool_author_ok(model: str, row) -> bool:
    """The tier floor for authoring: the engine's model must meet the job's tier (policy off: always)."""
    from hive import review_policy

    return review_policy.author_eligible(model, review_policy.tier_of(row))


def _gpu_pool_lane_b(row) -> bool:
    from hive.cp import review_timers

    return review_timers.lane_b(row)


router = APIRouter()
log = logging.getLogger("hive.bus.jobs")


#: How long an infrastructure-parked job is held back (2026-11-09). A park used to be permanent: a few minutes of
#: one host's daemon socket refusing shelved 75 queued jobs for good while 39 of 68 slots idled. After the TTL the
#: job is claimable again by any host except the one that failed it (the failover check below); ``0`` restores the
#: old park-forever behaviour. A park recorded before ``parked_at`` existed counts as expired.
INFRA_PARK_TTL_ENV = "HIVE_INFRA_PARK_TTL_S"
DEFAULT_INFRA_PARK_TTL_S = 900.0


def _infra_park_ttl() -> float:
    raw = os.environ.get(INFRA_PARK_TTL_ENV, "")
    try:
        return float(raw) if str(raw).strip() else DEFAULT_INFRA_PARK_TTL_S
    except ValueError:
        return DEFAULT_INFRA_PARK_TTL_S


def _infra_park_expired(result: dict, now: float | None = None) -> bool:
    ttl = _infra_park_ttl()
    if ttl <= 0:
        return False
    parked_at = result.get("parked_at")
    try:
        parked_at = float(parked_at)
    except (TypeError, ValueError):
        return True  # parked before parked_at was recorded
    return (time.time() if now is None else now) - parked_at >= ttl


async def _claim_health(tx, job_id: str, urn: str) -> bool:
    await _bounded_claim_read(exclusion_recovery.recover(hive_repo(), tx, job_id, denylist=HOST_DENYLIST))
    async with tx.execute("SELECT metadata FROM agents WHERE urn=?", (urn,)) as cur:
        agent = await cur.fetchone()
    if not agent or engine_unavailable(agent[0]):
        return False
    async with tx.execute("SELECT result, failed_hosts FROM jobs WHERE id=?", (job_id,)) as cur:
        row = await cur.fetchone()
    try:
        result = json.loads(row[0]) if row and isinstance(row[0], str) else (row[0] if row else {})
    except (ValueError, TypeError):
        return False
    if row and _placer_bus.host_from_urn(urn) in {str(h).lower() for h in json_list(row[1])}:
        return False
    if not isinstance(result, dict):
        return True
    if result.get("infrastructure_parked") and not _infra_park_expired(result):
        return False
    previous = result.get("last_failed_claimant")
    if result.get("failure_class") and previous:
        # Re-registration on the same host must not defeat failover.
        return str(previous).split(":")[3:4] != urn.split(":")[3:4]
    return True


#: Kill switch (2026-11-07, lifecycle review item 2): ``1`` lets the hive-reviewer timer record its pre-dispatch
#: brief review on ``verify:`` jobs again. Off by default: a verify job is a read-only suite run whose brief is
#: generated by the control plane, so the review judged nothing (173 of 538 verify rows carried one, every one
#: APPROVE), and its late PATCH re-stamped ``ended_at`` hours after the run, which is what made verify p90 read
#: 328 min while the measured run (``result.verified_at``) was p90 83 min.
VERIFY_INLINE_REVIEW_ENV = "HIVE_VERIFY_INLINE_REVIEW"


def verify_inline_review_enabled() -> bool:
    return str(os.environ.get(VERIFY_INLINE_REVIEW_ENV, "0")).strip().lower() in {"1", "on", "true", "yes"}


def _adds_brief_review(existing: Any, incoming: Any) -> bool:
    """Whether ``incoming`` adds a ``hive_reviews`` entry that is not a worker's ``stage: delivery`` record."""
    if not isinstance(incoming, dict):
        return False
    new = incoming.get("hive_reviews")
    if not isinstance(new, list) or not new:
        return False
    if isinstance(existing, str):
        try:
            existing = json.loads(existing)
        except (TypeError, ValueError):
            existing = None
    old = existing.get("hive_reviews") if isinstance(existing, dict) else None
    seen = {json.dumps(entry, sort_keys=True, default=str) for entry in (old if isinstance(old, list) else [])}
    return any(
        isinstance(entry, dict)
        and entry.get("stage") != review_record.DELIVERY_STAGE
        and json.dumps(entry, sort_keys=True, default=str) not in seen
        for entry in new
    )


def _reconcile_reviewer_record(job_id: str, result: Any) -> None:
    """One reviewer record per job (2026-10-26).

    Warn when a submitted result names different reviewers in its reviewer
    fields, then derive them all from the structured verdict (see
    hive/review_record.py) and add the ``hive_reviews`` delivery entry. A result
    with neither a review_evidence record nor a ``reviewer`` record (an older
    worker) is only checked, never rewritten. Never raises."""
    if not isinstance(result, dict):
        return
    try:
        disagree = review_record.disagreements(result)
        if disagree:
            log.warning("job %s submitted disagreeing reviewer fields: %s", job_id, ", ".join(disagree))
        if isinstance(result.get("review_evidence"), dict) or isinstance(result.get("reviewer"), dict):
            review_record.apply(result, hive_reviews=True)
    except Exception:  # noqa: BLE001 -- a record problem must never fail a result write
        log.exception("job %s: reviewer record reconciliation failed", job_id)


_JOB_COLUMNS = (
    "id, submitter_urn, parent_job_id, kind, description, priority, status, "
    "claimed_by, started_at, ended_at, result, estimated_cost_usd, "
    "required_capabilities, eligible_kinds, eligible_hosts, site, repo, head_branch, base_branch, "
    "branch_created_from, pr_number, max_retries, retry_count, "
    "claimed_at, claim_lease_expires_at, last_update_at, claimed_model, claimed_provider, "
    "claimed_runtime, claimed_cost_tier, "
    # Fault 2026-10-17: JobCreate accepted these and the row carried them, but
    # GET /v1/jobs/{id} never selected/returned them.
    "preferred_providers, preferred_models, depends_on, project, max_cost_tier, mnemos_refs, "
    # the submitter's declared complexity tier and routing lane (2026-11-27)
    "complexity_tier, lane"
)


async def _stored_codex_authorization(db, job_id: str) -> str | None:
    async with db.execute(
        "SELECT model FROM job_codex_authorizations WHERE job_id=? ORDER BY created_at DESC LIMIT 1",
        (job_id,),
    ) as cur:
        row = await cur.fetchone()
    return str(row[0]) if row else None


async def _codex_authorizations(job_ids: list[str]) -> dict[str, str]:
    if not job_ids:
        return {}
    marks = ",".join("?" for _ in job_ids)
    async with connect_db() as db:
        async with db.execute(
            f"SELECT job_id, model FROM job_codex_authorizations WHERE job_id IN ({marks})",
            tuple(job_ids),
        ) as cur:
            rows = await cur.fetchall()
    return {str(row[0]): str(row[1]) for row in rows}


def _result_model_author(result: Any) -> str | None:
    """The author model a worker recorded on a completion, or None.

    `result['models']` is worker-supplied and therefore untrusted: it may be
    absent, a string, a list, or nested one level deeper than expected. Every
    level is type-checked, so a malformed payload yields None instead of an
    AttributeError. `normalize_result_payload` preserves the key (it only adds
    commits/files_changed), so the author survives the done-path rewrite.
    """
    if not isinstance(result, dict):
        return None
    models = result.get("models")
    if not isinstance(models, dict):
        return None
    author = models.get("author")
    if not isinstance(author, str):
        return None
    author = author.strip()
    return author or None


#: Capability that marks an agent as an explicit cross-job actor (a human
#: operator console or a triage authority). It is the ONLY second key that can
#: cancel somebody else's claimed job, and it must be declared at registration
#: — it is never inferred from a runtime or a role table.
ORCHESTRATOR_CAPABILITY = "orchestrator"


#: The reason keys that explain WHY a job left a worker (2026-10-27): the
#: release fields written on every release-to-queued, and the dead-letter
#: note written when a job burns its decline budget. A job's result carries
#: whichever of these happened last to it.
RESULT_REASON_KEYS = ("last_release_reason", "last_release_at", "last_released_by", "last_decline_reason", "note")


#: The PATCH release-reason token (2026-11-19). A worker that claims a job but
#: cannot start it — daemon preflight failed, every ladder rung full, host
#: paused — sends ``status="queued"`` with this in ``release_reason`` (or as
#: the result ``worker_error``). Those releases are infrastructure skips, not
#: failed attempts, so the submitter's retry budget (``retry_count``) is kept
#: intact; failed-status retries and expiry still spend it.
INFRA_RELEASE_REASON = "infra_release"


def _result_reason_fields(result: Any) -> dict[str, Any]:
    """The release/dead-letter reason fields present on a result payload.

    GET /v1/jobs/{id} must always surface these when they are present (the
    dead-letter rows of 2026-10-27 were invisible from the job detail
    otherwise). Tolerant of str/None results: those carry no fields."""
    if not isinstance(result, dict):
        return {}
    return {k: result[k] for k in RESULT_REASON_KEYS if k in result}


async def _has_orchestrator_capability(actor_urn: str | None, tx=None) -> bool:
    """Whether ``actor_urn`` is REGISTERED and declares the orchestrator capability.

    Identity always comes from the server-side ``agents`` row, never from the
    request body: a caller cannot mint the right to cancel someone else's job
    by writing ``cancel_actor``/``submitter_urn`` into the PATCH. An unknown or
    unregistered urn is simply not orchestrator-capable.

    ``tx`` is the caller's open transaction. Reusing it matters: opening a
    second connection inside the PATCH transaction takes a second SQLite write
    lock (deadlock risk) and a second pooled Db2/Oracle connection per cancel.
    A connection is only opened when no transaction is supplied (direct calls).
    """
    urn = (actor_urn or "").strip()
    if not urn:
        return False
    if tx is not None:
        async with tx.execute("SELECT capabilities FROM agents WHERE urn=?", (urn,)) as cur:
            row = await cur.fetchone()
    else:
        async with (
            connect_db() as db,
            db.execute("SELECT capabilities FROM agents WHERE urn=?", (urn,)) as cur,
        ):
            row = await cur.fetchone()
    if not row:
        return False
    caps = row[0]
    if isinstance(caps, str):
        try:
            caps = json.loads(caps)
        except (TypeError, ValueError):
            caps = None
    if not isinstance(caps, list):
        return False
    return ORCHESTRATOR_CAPABILITY in {_norm_str(c) for c in caps if isinstance(c, str)}


def _reason_prefix_filter(rows: list[dict[str, Any]], reason_prefix: str) -> list[dict[str, Any]]:
    """Backends without a SQL reason predicate filter here, in Python.

    Case-insensitive prefix match on the job's result, across the deploy-line
    reason fields: ``last_decline_reason`` (dead-letter), ``last_release_reason``
    (release), ``failure_reason``, ``error`` and ``note``. ``result`` is JSON
    on sqlite but may surface as a string on some backends — both tolerated.
    """
    prefix = reason_prefix.lower()
    out: list[dict[str, Any]] = []
    for row in rows:
        payload = _result_as_dict(row.get("result"))
        if not isinstance(payload, dict):
            continue
        for key in ("last_decline_reason", "last_release_reason", "failure_reason", "error", "note"):
            value = payload.get(key)
            if isinstance(value, str) and value.lower().startswith(prefix):
                out.append(row)
                break
    return out


@router.get("/v1/jobs")
async def list_jobs(
    status: str | None = None,
    agent_urn: str | None = None,
    parent_job_id: str | None = None,
    since: float | None = None,
    limit: int = 100,
    include_result: bool = True,
    reason_prefix: str | None = None,
    review_state: str | None = None,
):
    limit = clamp_limit(limit, default=100, max_limit=1000)
    if review_state is not None:
        # The review queue IS the triage queue: this is a FILTER over the same
        # needs-review rows, never a separate status namespace. Only the one
        # real value exists today, and an unknown value is a 400 -- never
        # silently "everything", which would hide a typo from an operator.
        wanted = review_state.strip().lower().replace("-", "_")
        if wanted != review_queue.AWAITING_REVIEW:
            raise HTTPException(
                400,
                f"unknown review_state {review_state!r}; valid: {[review_queue.AWAITING_REVIEW]}",
            )
        review_state = wanted
    if status:
        # Normalize separator variants (dead_letter -> dead-letter,
        # failed-completion -> failed_completion) and reject unknown values
        # with 400 instead of silently returning an empty list. A wrong
        # separator previously made 82 dead-letter rows API-invisible
        # (2026-06-06): the canonical spelling is hyphenated dead-letter
        # while callers naturally write dead_letter.
        normalized = status.strip().lower().replace("_", "-")
        status = {"failed-completion": "failed_completion"}.get(normalized, normalized)
        if status not in VALID_JOB_STATUSES:
            raise HTTPException(
                400,
                f"unknown status {status!r}; valid: {sorted(VALID_JOB_STATUSES)}",
            )
    # Storage via the HiveMindRepository ABC on a transaction (EPIMONE shape).
    # reason_prefix: expressed IN SQL on backends that can do it (sqlite,
    # postgres, mysql — a LIKE on each JSON_VALUE reason field); those also
    # filter the COUNT in SQL. Backends whose dialect cannot express it
    # (oracle, db2) filter in PYTHON over the fetched rows: the returned
    # count is the post-filter count over the fetched window and `total`
    # stays the pre-filter count (so `total > count` can hold there — the
    # filter response is still correct, just less precise on total).
    # review_state: always expressed IN SQL (a JSON_VALUE equality the
    # reference backend and PG_COMPAT_FUNCTIONS both provide), on both the
    # listing and the COUNT — so rows past the newest `limit` window are
    # still found.
    _sql_reason_filter = reason_prefix and reason_prefix.strip() != ""
    async with hive_repo().connection() as tx:
        total, rows = await hive_repo().list_jobs(
            tx,
            status=status,
            agent_urn=agent_urn,
            parent_job_id=parent_job_id,
            since=since,
            limit=limit,
            include_result=include_result,
            reason_prefix=reason_prefix if _sql_reason_filter else None,
            review_state=review_state,
        )
    if _sql_reason_filter and not type(hive_repo()).list_jobs_sql_reason:
        # Python-side filter for backends whose dialect cannot express it
        # (oracle, db2): rows are filtered, but `total` is preserved as the
        # PRE-FILTER count so callers can see `total > count` and know the
        # filter ran client-side over the fetched window.
        rows = _reason_prefix_filter(rows, reason_prefix)
    authorizations = await _codex_authorizations([str(row["id"]) for row in rows if row.get("id")])
    for row in rows:
        row["codex_model_authorization"] = authorizations.get(str(row.get("id") or ""))
    return {"count": len(rows), "total": total, "jobs": rows}


# ---- job summary (2026-10-27): queue state + dead-letter reasons, one call ---
#
# The operator pain this exists for: 70+ dead rows and a dead-letter with no
# visible reason were invisible from GET /v1/jobs. The reasons are now
# persisted in the job result (last_release_reason / last_decline_reason /
# failure_reason / error / note), and the summary surfaces them grouped.
#
# READ-ONLY BY CONSTRUCTION: it issues only SELECTs through the repository
# (no commit on the transaction) and the zero-writes test pins that.


def _result_as_dict(result: Any) -> dict[str, Any] | None:
    """The job's result payload as a dict, or None when it is not one.

    The repository already decodes result JSON on sqlite/postgres, but a
    backend may surface it as a string — parse it here so reason extraction
    works on both shapes."""
    if isinstance(result, dict):
        return result
    if isinstance(result, str):
        try:
            parsed = json.loads(result)
        except (TypeError, ValueError):
            return None
        return parsed if isinstance(parsed, dict) else None
    return None


def _reason_prefix_key(result: Any) -> str | None:
    """The job's normalised reason key for the summary's dead_by_reason.

    First present of the deploy-line reason fields, truncated to 60 chars.
    None means "no reason" — the caller buckets those under ``(none)``.
    Tolerates str/None/other results (they count as no reason)."""
    payload = _result_as_dict(result)
    if not isinstance(payload, dict):
        return None
    for key in ("last_decline_reason", "last_release_reason", "failure_reason", "error", "note"):
        value = payload.get(key)
        if isinstance(value, str):
            value = value.strip()
            if value:
                return value[:60]
    return None


@router.get("/v1/jobs/summary")
async def jobs_summary():
    """Queue state + dead-letter reasons in one read-only call.

    Shape::

        {
          "by_status": {<status>: n},
          "dead": {"failed", "dead-letter", "cancelled", "total",
                   "oldest_age_sec", "cap"},
          "dead_by_reason": {<60-char reason prefix>: n, "other": n?, "(none)": n?},
          "triage": {"queued", "done", "oldest_age_sec"},
          "needs_review": {"n", "oldest_age_sec"},
          "awaiting_review": {"n", "oldest_age_sec"},
          "oldest_queued_sec"
        }

    * dead = the operator's dead set: failed + dead-letter + cancelled.
    * dead_by_reason keys are the FIRST 60 CHARS of the reason (normalised);
      the top 20 by count (ties: name) are listed and the rest roll into
      ``other``; dead rows with no reason count under ``(none)``.
    * triage = ``triage:*`` work orders: queued vs done/cancelled/failed/
      dead-letter (a processed work order), aged from ended/last_update.
    * awaiting_review is the review-queue slice of needs_review (rows carrying
      result.review_state), NOT a separate status.
    * ages are seconds at the caller's clock, null when no row carries a
      usable timestamp.
    """
    import time as _time

    from hive.workers import retention as _retention

    now = _time.time()
    async with hive_repo().connection() as tx:
        total, rows = await hive_repo().list_jobs(tx, limit=100000, include_result=True)
    by_status: dict[str, int] = {}
    for row in rows:
        by_status[row["status"]] = by_status.get(row["status"], 0) + 1

    dead_rows = [r for r in rows if r["status"] in _retention.DEAD_STATUSES]
    dead_ages = [_retention._age_at(r, now) for r in dead_rows]

    reasons: dict[str, int] = {}
    for row in dead_rows:
        key = _reason_prefix_key(row.get("result")) or "(none)"
        reasons[key] = reasons.get(key, 0) + 1
    ranked = sorted(reasons.items(), key=lambda kv: (-kv[1], kv[0]))
    dead_by_reason = dict(ranked[:20])
    if len(ranked) > 20:
        dead_by_reason["other"] = sum(n for _k, n in ranked[20:])

    triage_queued = sum(1 for r in rows if r["status"] == "queued" and _retention.is_triage_job(r["kind"]))
    triage_done = sum(
        1 for r in rows if r["status"] in _retention.TRIAGE_PURGE_STATUSES and _retention.is_triage_job(r["kind"])
    )
    triage_ages = [
        _retention._age_at(r, now)
        for r in rows
        if r["status"] in ("queued", *(_retention.TRIAGE_PURGE_STATUSES)) and _retention.is_triage_job(r["kind"])
    ]

    nr_rows = [r for r in rows if r["status"] == "needs-review"]
    nr_ages = [_retention._age_at(r, now) for r in nr_rows]
    # The review queue is a SLICE of needs-review, not a status of its own:
    # these rows are already counted in needs_review above.
    awaiting_rows = [r for r in nr_rows if review_queue.review_state(r) is not None]
    awaiting_ages = [_retention._age_at(r, now) for r in awaiting_rows]
    queued_ages = [_retention._age_at(r, now) for r in rows if r["status"] == "queued"]

    return {
        "total": total,
        "by_status": by_status,
        "dead": {
            "failed": by_status.get("failed", 0),
            "dead_letter": by_status.get("dead-letter", 0),
            "cancelled": by_status.get("cancelled", 0),
            "total": len(dead_rows),
            "oldest_age_sec": max((a for a in dead_ages if a is not None), default=None),
            "cap": _retention.DEAD_CAP,
        },
        "dead_by_reason": dead_by_reason,
        "triage": {
            "queued": triage_queued,
            "done": triage_done,
            "oldest_age_sec": max((a for a in triage_ages if a is not None), default=None),
        },
        "needs_review": {
            "n": len(nr_rows),
            "oldest_age_sec": max((a for a in nr_ages if a is not None), default=None),
        },
        "awaiting_review": {
            "n": len(awaiting_rows),
            "oldest_age_sec": max((a for a in awaiting_ages if a is not None), default=None),
        },
        "oldest_queued_sec": max((a for a in queued_ages if a is not None), default=None),
    }


@router.get("/v1/jobs/metrics")
async def job_metrics():
    counts = {"pending": 0, "running": 0, "completed": 0, "failed": 0, "total": 0}
    async with (
        connect_db() as db,
        db.execute("SELECT status, COUNT(*) FROM jobs GROUP BY status") as cur,
    ):
        async for status, count in cur:
            counts["total"] += count
            if status in {"queued", "offered"}:
                counts["pending"] += count
            elif status in {"claimed", "running"}:
                counts["running"] += count
            elif status == "done":
                counts["completed"] += count
            elif status == "failed":
                counts["failed"] += count
    return counts


@router.get("/v1/jobs/{job_id}")
async def get_job(job_id: str):
    """Fetch a single job by id (previously 405 -> callers had to scan the list
    or query the DB directly to find one job, e.g. a just-submitted build)."""
    async with connect_db() as db:
        async with db.execute(
            f"SELECT {_JOB_COLUMNS} FROM jobs WHERE id=?",
            (job_id,),
        ) as cur:
            r = await cur.fetchone()
    if not r:
        raise HTTPException(404, f"job not found: {job_id}")
    codex_authorization = await _codex_authorizations([job_id])
    _result = json.loads(r[10]) if r[10] else None
    # The release-reason fields (last_release_reason/at/by on a release,
    # last_decline_reason + note on a dead-letter) live INSIDE the result
    # JSON (the column-based attempt was reverted: production runs on
    # Oracle). GET must surface them at the top level whenever present, so
    # an operator reads WHY from the job itself.
    out = {
        "id": r[0],
        "submitter_urn": r[1],
        "parent_job_id": r[2],
        "kind": r[3],
        "description": r[4],
        "priority": r[5],
        "status": r[6],
        "claimed_by": r[7],
        "started_at": r[8],
        "ended_at": r[9],
        "result": _result,
        "estimated_cost_usd": r[11],
        "required_capabilities": json.loads(r[12]) if r[12] else None,
        "eligible_kinds": json.loads(r[13]) if r[13] else None,
        "eligible_hosts": json.loads(r[14]) if r[14] else None,
        "site": r[15],
        "repo": r[16],
        "head_branch": r[17],
        "base_branch": r[18],
        "branch_created_from": r[19],
        "pr_number": r[20],
        "max_retries": r[21],
        "retry_count": r[22],
        "claimed_at": r[23],
        "claim_lease_expires_at": r[24],
        "last_update_at": r[25],
        "claimed_model": r[26],
        "claimed_provider": r[27],
        "claimed_runtime": r[28],
        "claimed_cost_tier": r[29],
        "preferred_providers": json.loads(r[30]) if r[30] else None,
        "preferred_models": json.loads(r[31]) if r[31] else None,
        "depends_on": json.loads(r[32]) if r[32] else None,
        "project": r[33],
        "max_cost_tier": r[34],
        "mnemos_refs": json.loads(r[35]) if r[35] else None,
        # the submitter's declared complexity tier and routing lane (2026-11-27)
        "complexity_tier": r[36],
        "lane": r[37],
        "codex_model_authorization": codex_authorization.get(job_id),
    }
    out.update(_result_reason_fields(_result))
    return out


@router.get("/v1/jobs/{job_id}/preview")
async def zcgate_get_preview(job_id: str):
    """Return the zerocode-gate PreviewBundle stored on a needs-review job."""
    async with (
        connect_db() as db,
        db.execute(
            "SELECT result, status, repo, head_branch, base_branch, pr_number FROM jobs WHERE id=?",
            (job_id,),
        ) as cur,
    ):
        r = await cur.fetchone()
    if not r:
        raise HTTPException(404, f"job not found: {job_id}")
    result = json.loads(r[0]) if r[0] else {}
    preview = result.get("preview")
    if not preview:
        raise HTTPException(404, f"no preview bundle on job {job_id}")
    return {
        "job_id": job_id,
        "status": r[1],
        "repo": r[2],
        "head_branch": r[3],
        "base_branch": r[4],
        "pr_number": r[5],
        "preview": preview,
    }


@router.post("/v1/jobs")
async def create_job(req: JobCreate):
    """Submit work to the triage queue. No agent assignment — workers self-claim via /v1/jobs/next.

    ROLE ENFORCEMENT (user directive 2026-05-23):
    Worker runtimes (opencode/codex/hermes/claw-family/ic-engine) are CLAIMERS, not submitters.
    Posting jobs requires submitter to be registered with an orchestrator runtime (claude-code/human/mnemos).
    Workers attempting to POST jobs get 403 — they should call /v1/jobs/next instead.
    """
    if (req.codex_model_authorization or "").strip():
        raise HTTPException(
            400,
            "codex_model_authorization cannot be supplied when creating a job; use the admin authorization endpoint",
        )
    if field_was_set(req, "author_model") and str(req.author_model or "").strip():
        # A top-level author_model was never part of the author chain (a review
        # reads claimed_model / result.models.author), so it used to disappear
        # between the request and the row. Refuse it by name: the one route that
        # records an author is POST /v1/jobs/record (2026-11-25).
        raise HTTPException(
            422,
            "author_model_requires_record: a job's author is recorded by POST /v1/jobs/record "
            "(repo, base_branch, head_branch, head_sha, commits, author_model, harness, tests); "
            "a top-level author_model on POST /v1/jobs is never stored",
        )
    job_id = uuidv7()
    now = time.time()
    # Repo-mapping admission (2026-11-03). Warn-only by default: existing
    # callers (tests, internal submitters) still post build:/review: jobs with
    # no repo. HIVE_REQUIRE_JOB_REPO=1 turns the same check into a 422. Checked
    # first so the submitter sees the missing field, not a downstream routing error.
    _repo_problem = repo_mapping_problem(req.kind, req.repo, req.project)
    if _repo_problem and os.environ.get("HIVE_REQUIRE_JOB_REPO", "").strip().lower() in ("1", "true", "yes", "on"):
        raise HTTPException(422, _repo_problem)
    max_cost_tier = (req.max_cost_tier or "B").upper()
    if max_cost_tier not in COST_TIERS:
        raise HTTPException(422, f"max_cost_tier must be one of {COST_TIERS}, got {max_cost_tier!r}")
    # 2026-05-26: codex-only eligibility auto-rewrite, ORIGINALLY for all of
    # codex/review/hermes-cli — codex was a CLI zeroclaw shells out to, with
    # no standalone claimer. RESCINDED for codex 2026-09-14 (operator): a real
    # kind=codex claimer daemon now exists and self-registers, so
    # eligible_kinds=['codex'] is claimable again. review/hermes-cli still
    # have no claimer and stay rewritten to ['zeroclaw'].
    NON_CLAIMER_KINDS = {"review", "hermes-cli"}
    if req.eligible_kinds:
        ek = list(req.eligible_kinds)
        kept = [k for k in ek if _norm_str(k) not in NON_CLAIMER_KINDS]
        if not kept:
            req = req.model_copy(update={"eligible_kinds": ["zeroclaw"]})
        elif kept != ek:
            req = req.model_copy(update={"eligible_kinds": kept})
    if req.mnemos_refs:
        bad = [r for r in req.mnemos_refs if not (isinstance(r, str) and r.startswith("mem_"))]
        if bad:
            raise HTTPException(422, f"mnemos_refs must be mem_XXX ids — bad entries: {bad}")
    # DAG: validate depends_on targets exist + no self-cycle
    if req.depends_on:
        if job_id in req.depends_on:
            raise HTTPException(422, "depends_on cannot include self")
        async with hive_repo().connection() as tx:
            found = await hive_repo().jobs_exist(tx, ids=list(req.depends_on))
        missing = [d for d in req.depends_on if d not in found]
        if missing:
            raise HTTPException(422, f"depends_on references unknown job ids: {missing}")
    # AFFINITY INJECTION REMOVED (operator 2026-06-03): jobs are not pinned to
    # hosts/kinds/capabilities — all workers eligible for everything.
    # NARROW HEAVY-REPO CARVE-OUT (operator 2026-06-04, GRAEAE consult): the only
    # documented exception. Large-repo classes (zeroclaw) strain a lightweight
    # worker's in-job clone -> dead-letter; tag them 'heavy-repo' so only build
    # hosts that advertise it claim them.
    if heavy_repo_required_for_kind(req.kind):
        _caps = list(req.required_capabilities or [])
        if "heavy-repo" not in _norm_str_set(_caps):
            _caps.append("heavy-repo")
            req = req.model_copy(update={"required_capabilities": _caps})
    # ROLE ENFORCEMENT: check submitter runtime BEFORE the cache lookup so
    # worker-only runtimes get a 403 consistently for both cache hits and misses.
    await require_orchestrator_submitter(req.submitter_urn)

    if req.eligible_kinds and "*" not in req.eligible_kinds:
        async with hive_repo().connection() as tx:
            krs = await hive_repo().agent_kind_runtimes(tx)
        registered_aliases: set[str] = set()
        for _kind, _runtime in krs:
            registered_aliases.update(agent_kind_aliases(_kind, _runtime))
        requested = _norm_str_set(req.eligible_kinds)
        if requested and not requested.intersection(registered_aliases):
            raise HTTPException(
                422,
                f"eligible_kinds has no registered worker: requested={sorted(requested)!r}; "
                f"registered_agent_kinds={sorted(registered_aliases)!r}",
            )

    # Match the complete routing contract, not independent kind/host sets.
    async with hive_repo().connection() as tx:
        candidates = await hive_repo().list_agents(tx, include_offline=True)
    matching = []
    # Only ACTIVE workers may satisfy admission: an offline worker's advertised
    # rungs must not mask a real availability gap, so the multi-model list is
    # collected in the same loop that filters status/denylist.
    extra_models: list[dict[str, str]] = []
    for candidate in candidates:
        if candidate.get("status") not in ACTIVE_AGENT_STATUSES:
            continue
        if candidate.get("host", "").lower() in HOST_DENYLIST:
            continue
        _ms = candidate.get("models") or []
        if _ms:
            extra_models.append(
                {
                    "model": candidate.get("model") or "",
                    "provider": candidate.get("provider") or "",
                    "models": list(_ms),
                }
            )
        candidate["eligible_aliases"] = agent_kind_aliases(candidate["kind"], candidate.get("runtime"))
        if job_agent_eligible(req.model_dump(), candidate)[0] and not engine_unavailable(candidate.get("metadata")):
            matching.append(candidate)
    if not matching:
        raise HTTPException(
            422, "no_eligible_worker: no active healthy worker matches host, kind, capabilities and cost tier"
        )

    # SUBMIT-TIME ADMISSION (2026-10-25): the two ways a job used to be
    # accepted in a state it could not start from.
    #
    #  1. preferred_models: a forbidden model or a name no registered worker
    #     serves silently fell back (e.g. to the fleet default coder). A forbidden name is
    #     rejected (422); an unserved name is ACCEPTED with a warning, because
    #     a preference is not a requirement and a worker may register later.
    #  2. head_branch: nine jobs died because the ref did not exist on the
    #     ARGONAS remote. We now probe it here: present -> fine; missing with
    #     a usable base_branch -> accepted and recorded as branch_created_from;
    #     missing with no base -> 422 naming the ref.
    warnings: list[str] = []
    notices: list[str] = []  # informational (a preference re-pointed or routed by the ladder), not a problem
    if _repo_problem:
        warnings.append(_repo_problem)
    warnings.extend(host_pin_warnings(req.kind, req.eligible_hosts, req.pin_reason))
    if req.preferred_models:
        bad_models = [m for m in req.preferred_models if forbidden_model(m)]
        if bad_models:
            raise HTTPException(
                422,
                f"preferred_models contains forbidden model(s): {bad_models}. The fleet's "
                "routing policy forbids these routes (they can never run); request a "
                "served model or drop the preference.",
            )
        if not str(req.kind or "").startswith(("review", "verify")):
            # MiniMax is reserved for reviews while its budget forbids authoring (operator 2026-11-07).
            _mm = minimax_budget.read_log_verdict()
            _repointed, _replaced = minimax_budget.repoint_preferences(req.preferred_models, _mm)
            if _replaced:
                req.preferred_models = _repointed
                notices.append(
                    f"preferred_model_repointed: {_replaced} -> {minimax_budget.REPOINT_MODEL} "
                    f"(MiniMax budget {_mm.get('state')}: {_mm.get('reason')}; MiniMax is reserved for reviews)"
                )
        # Multi-model workers (the codex worker registers its whole gpt-6
        # ladder) carry their rungs in the registration metadata; served_model_names
        # reads that "models" list, so a pinned terra/sol is seen as served by
        # the worker that really runs it instead of the not-served warning.
        # The narrow DB read (active_agent_models) returns only each worker's
        # PRIMARY model column — it never returns the advertised "models" list
        # (those live in metadata). Keying on (model, provider) alone would
        # therefore drop a worker whose primary model is already in the DB
        # (e.g. gpt-6-luna/local) and silently lose its ladder. The entry is
        # keyed on its full content — primary + advertised rungs — so a worker
        # with models is never deduplicated away; set lookups stay O(N).
        async with hive_repo().connection() as tx:
            _db_models = await hive_repo().active_agent_models(tx)
        _seen = {
            (str(_m.get("model") or ""), str(_m.get("provider") or ""), tuple(_m.get("models") or ()))
            for _m in _db_models
        }
        _agent_models = list(_db_models)
        for _entry in extra_models:
            _key = (
                str(_entry.get("model") or ""),
                str(_entry.get("provider") or ""),
                tuple(_entry.get("models") or ()),
            )
            if _key not in _seen:
                _seen.add(_key)
                _agent_models.append(_entry)
        _served = served_model_names(_agent_models)
        warnings.extend(admission_warnings(req.preferred_models, _served))
        notices.extend(admission_notices(req.preferred_models, _served))

    # Off the event loop (2026-10-25 review): branch_admission shells out to
    # `git ls-remote` (up to PROBE_TIMEOUT per ref); a blocking call here would
    # stall EVERY concurrent request (including /v1/jobs/next claims) on the
    # single-threaded bus loop. to_thread runs it in the default executor.
    # Gated on head_branch AND repo: with no head there is nothing to probe
    # or create, and with no repo there is no remote to probe — skip the
    # thread dispatch (and the branch_not_verified warning) entirely.
    # Pre-check the resolver on the request thread: resolve_remote_url is a
    # catalog read (no git, no network), so it cannot stall the event loop.
    # When no remote can be resolved there is nothing to probe — skip the
    # thread dispatch entirely (the in-thread 'unprobed' state would warn for
    # a common shape with no actionable content).
    for ref in (req.head_branch, req.base_branch):
        if ref and not _ba_mod.valid_branch_name(ref):
            raise HTTPException(422, "invalid_ref: branch name is invalid")
    intent_key = None
    if req.kind.lower().startswith("review:") and req.repo and req.head_branch:
        async with hive_repo().connection() as tx:
            if review_intent.supported(tx) and review_intent.enabled():
                req.base_branch = await review_intent.review_base(
                    tx, req.parent_job_id, req.repo, req.head_branch, req.base_branch
                )
                intent_key = await review_intent.request_identity(tx, req)
    _probeable_remote = req.head_branch and req.repo and _ba_mod.resolve_remote_url(req.repo) is not None
    if req.head_branch and req.repo and not _probeable_remote and kind_requires_commit(req.kind, req.repo):
        raise HTTPException(422, "branch_unverified: repository must resolve to a trusted catalog remote")
    if _probeable_remote:
        _branches = await asyncio.to_thread(
            branch_admission,
            repo=req.repo,
            head_branch=req.head_branch,
            base_branch=req.base_branch,
        )
        warnings.extend(_branches["warnings"])
        if not _branches["ok"]:
            raise HTTPException(422, _branches["detail"])
        if _branches["state"] == "head_present" and kind_requires_commit(req.kind, req.repo):
            raise HTTPException(
                422, "output_branch_exists: choose a fresh head_branch; published branches are read-only inputs"
            )
        _branch_created_from = _branches["branch_created_from"]
    else:
        _branches = None
        _branch_created_from = None

    # Dependent-job base gate (lane B, 2026-11-07): a job with depends_on and a
    # non-default base_branch is never accepted on an unverified base.
    if _ba_mod.dep_base_gate_applies(depends_on=req.depends_on, base_branch=req.base_branch):
        _base = str(req.base_branch).strip()
        if _branches is not None and _branches.get("base_state"):
            _base_state = _branches["base_state"]
        elif _branches is not None and _branches.get("state") == "probe_unavailable":
            _base_state = "probe_unavailable"
        else:
            _base_url = _ba_mod.resolve_remote_url(req.repo) if req.repo else None
            _base_state = (
                await asyncio.to_thread(_ba_mod.probe_repo_branch, req.repo, _base_url, _base)
                if _base_url
                else "unresolvable"
            )
        _refusal = _ba_mod.dep_base_gate(base_branch=_base, base_state=_base_state)
        if _refusal is not None:
            _code, _detail = _refusal
            if _code == 503:
                raise HTTPException(503, _detail, headers={"Retry-After": "60"})
            raise HTTPException(_code, _detail)

    # DELIVERY GATE (2026-11-25): a work job names a base that is a real branch
    # of the repo and not a default/deploy line; a review names its parent.
    # HIVE_DELIVERY_GATE: off | warn (default: a log line, nothing else changes)
    # | enforce (refuse).
    _dg_mode = delivery_gate.mode()
    if _dg_mode != delivery_gate.OFF:
        _dg_delivers = kind_requires_commit(req.kind, req.repo)
        _dg_base = (req.base_branch or "").strip()
        _dg_state = None
        if _dg_delivers and _dg_base and req.repo:
            if _branches is not None:
                _dg_state = _branches.get("base_state")
            elif _dg_mode == delivery_gate.ENFORCE:
                # Admission did not probe (no head_branch): ask origin for the base,
                # off the event loop, cached and bounded like every other probe.
                _dg_state = await delivery_gate.probe_base(req.repo, _dg_base)
        _dg = delivery_gate.submit_check(
            kind=req.kind,
            repo=req.repo,
            head_branch=req.head_branch,
            base_branch=req.base_branch,
            base_state=_dg_state,
            parent_job_id=req.parent_job_id,
            delivers=_dg_delivers,
        )
        if _dg.refusal is not None:
            _dg_code, _dg_detail = _dg.refusal
            if _dg_code == 503:
                raise HTTPException(503, _dg_detail, headers={"Retry-After": "60"})
            raise HTTPException(_dg_code, _dg_detail)
        for _dg_note in _dg.notes:
            log.info(
                "delivery_gate warn submit kind=%s repo=%s %s",
                delivery_gate.dr.safe_text(req.kind, 80),
                delivery_gate.dr.safe_text(req.repo, 120),
                _dg_note,
            )

    # GRAEAE permanent logjam-fix: SUBMIT-TIME WORKSPACE ADMISSION (SHADOW / log-only).
    try:
        _ws, _wsrc = resolve_workspace_shadow(req.kind, req.description, req.target_workspace, req.project)
        if _wsrc == "UNRESOLVABLE":
            print(
                f"ADMISSION_SHADOW would-422 no_resolvable_workspace kind={req.kind!r} "
                f"project={req.project!r} submitter={req.submitter_urn}",
                flush=True,
            )
        elif _wsrc == "prefix-fallback":
            print(
                f"ADMISSION_SHADOW deprecated_prefix_resolve kind={req.kind!r} -> ws={_ws} "
                f"(migrate submitter to target_workspace)",
                flush=True,
            )
        if _wsrc in ("UNRESOLVABLE", "prefix-fallback"):
            try:
                import json as _sj

                with open("/srv/agent-bus/admission_shadow.jsonl", "a") as _sf:
                    _sf.write(
                        _sj.dumps(
                            {
                                "ts": now,
                                "verdict": _wsrc,
                                "kind": req.kind,
                                "project": req.project,
                                "submitter": req.submitter_urn,
                                "resolved_ws": _ws,
                            }
                        )
                        + "\n"
                    )
            except Exception:
                pass
    except Exception:
        pass

    # RESULT-CACHE CHECK: identical (kind, description, max_cost_tier, required_caps) within TTL → return cached result, mark new job done immediately
    ck = cache_key_for(req.kind, req.description, max_cost_tier, req.required_capabilities)
    _common = dict(
        id=job_id,
        submitter_urn=req.submitter_urn,
        parent_job_id=req.parent_job_id,
        kind=req.kind,
        description=req.description,
        priority=req.priority,
        deadline=req.deadline,
        required_capabilities_json=json.dumps(req.required_capabilities) if req.required_capabilities else None,
        eligible_kinds_json=json.dumps(req.eligible_kinds) if req.eligible_kinds else None,
        eligible_hosts_json=json.dumps(req.eligible_hosts) if req.eligible_hosts else None,
        project=req.project,
        max_cost_tier=max_cost_tier,
        preferred_providers_json=json.dumps(req.preferred_providers) if req.preferred_providers else None,
        preferred_models_json=json.dumps(req.preferred_models) if req.preferred_models else None,
        mnemos_refs_json=json.dumps(req.mnemos_refs) if req.mnemos_refs else None,
        depends_on_json=json.dumps(req.depends_on) if req.depends_on else None,
        max_retries=int(req.max_retries),
        site=req.site,
        repo=req.repo,
        head_branch=req.head_branch,
        base_branch=req.base_branch,
        branch_created_from=_branch_created_from,
        pr_number=(int(req.pr_number) if req.pr_number is not None else None),
        # the submitter's declared complexity tier and routing lane (2026-11-27):
        # stored on the row so the worker picks the lane (heavy/critical -> hard).
        complexity_tier=req.complexity_tier,
        lane=req.lane,
        started_at=now,
    )
    await review_intent.prepare(hive_repo(), intent_key, req.base_branch)
    reuse_inputs = (
        await read_verdict_reuse_inputs(hive_repo(), req.parent_job_id)
        if req.kind.lower().startswith("review:")
        else None
    )
    from hive.bus import operation_receipts

    await operation_receipts.begin()
    async with deferred_review_writes() as reuse_writes, hive_repo().connection() as tx:
        cached = await hive_repo().cache_lookup(tx, cache_key=ck, cutoff=now - CACHE_TTL_SECONDS)
        # Repository jobs must execute against their actual checkout.
        if req.repo:
            cached = None
        if cached:
            # short-circuit: store job as done with cached result + cost=0
            await hive_repo().submit_job(
                tx,
                **_common,
                status="done",
                ended_at=now,
                result_json=json.dumps(
                    {
                        **(cached["result"] or {}),
                        "cache_hit": True,
                        "source_job_id": cached["source_job_id"],
                    }
                ),
                claimed_provider=cached["provider"],
                claimed_model=cached["model"],
                claimed_cost_tier="A",
                estimated_cost_usd=0,
                result_mnemos_id=cached.get("result_mnemos_id"),
            )
            saved = 0.01  # conservative fallback if no token data
            await hive_repo().cache_record_hit(tx, cache_key=ck, cost_saved_usd=saved, ts=now)
            await emit_event(
                tx,
                "job.cached",
                {
                    "id": job_id,
                    "source_job_id": cached["source_job_id"],
                    "kind": req.kind,
                    "cost_saved_usd": saved,
                },
            )
            await tx.commit()
            return {
                "id": job_id,
                "created_at": now,
                "status": "done",
                "cache_hit": True,
                "source_job_id": cached["source_job_id"],
                "result": cached["result"],
                "result_mnemos_id": cached.get("result_mnemos_id"),
                "warnings": warnings,
                "notices": notices,
            }
        # role check moved to the top of create_job() so cache hits and cache
        # misses share the same enforcement.
        dedup_scope_version = json.dumps(
            {
                "tier": max_cost_tier,
                "caps": sorted(req.required_capabilities or []),
                "eligible_hosts": sorted(req.eligible_hosts or []),
                "eligible_kinds": sorted(req.eligible_kinds or []),
                "preferred_providers": req.preferred_providers or [],
                "preferred_models": req.preferred_models or [],
                "depends_on": sorted(req.depends_on or []),
                "project": req.project,
                "parent_job_id": req.parent_job_id,
                "mnemos_refs": sorted(req.mnemos_refs or []),
                "deadline": req.deadline,
                "site": req.site,
                "repo": req.repo,
                "head_branch": req.head_branch,
                "base_branch": req.base_branch,
                "pr_number": req.pr_number,
                "max_retries": req.max_retries,
                "zero_retry_reason": req.zero_retry_reason,
            },
            sort_keys=True,
            default=str,
        )
        dedup_hash = queue_logic.dedup_key(
            tenant="_default",
            kind=req.kind,
            description=req.description,
            version=dedup_scope_version,
            idempotency_key=req.idempotency_key,
        )
        _sp = await jobs_domain.savepoint(tx, "job_submit")
        try:
            if req.kind.lower().startswith(("review:", "verify:")):
                key = (
                    intent_key
                    if req.kind.lower().startswith("review:")
                    else await review_intent.request_identity(tx, req)
                )
                if (
                    req.repo
                    and req.head_branch
                    and key is None
                    and review_intent.enabled()
                    and review_intent.supported(tx)
                ):
                    raise HTTPException(409, "head_unresolved")
                if req.kind.lower().startswith("review:"):
                    reused = await reuse_intent_verdict(
                        tx,
                        hive_repo(),
                        key,
                        req.parent_job_id,
                        req.base_branch,
                        now=now,
                        emit_event=emit_event,
                        reuse_inputs=reuse_inputs,
                        after_commit=reuse_writes,
                    )
                    if reused:
                        await jobs_domain.release_savepoint(tx, _sp)
                        await tx.commit()
                        return {
                            "id": reused,
                            "coalesced": True,
                            "review_reused": True,
                            "warnings": warnings,
                            "notices": notices,
                        }
                live = await review_intent.reserve(
                    tx, key, job_id, verification=req.kind.lower().startswith("verify:"), base=req.base_branch
                )
                if live == review_intent.EXHAUSTED or live in review_intent.GATE_STATES:
                    await review_intent.bind_parent(tx, key, req.parent_job_id)
                    evidence = await review_intent.disposition(tx, key, live)
                    await review_intent.record_parent(tx, key, req.parent_job_id, evidence)
                    await jobs_domain.release_savepoint(tx, _sp)
                    await tx.commit()
                    code = 503 if live in {"pending", "facts_unavailable"} else 409
                    raise HTTPException(code, evidence)
                if live:
                    existing = await hive_repo().find_active_dedup_job(tx, dedup_hash=dedup_hash)
                    await jobs_domain.release_savepoint(tx, _sp)
                    await tx.commit()
                    if existing and existing[0] == live:
                        return {
                            "id": live,
                            "created_at": existing[1],
                            "coalesced": True,
                            "warnings": warnings,
                            "notices": notices,
                        }
                    raise HTTPException(409, "review_exists")
            await hive_repo().submit_job(
                tx,
                **_common,
                dedup_hash=dedup_hash,
                status="queued",
                result_json=json.dumps({"zero_retry_reason": req.zero_retry_reason}) if req.max_retries == 0 else None,
            )
            await jobs_domain.release_savepoint(tx, _sp)
        except Exception as _dexc:
            if not is_dedup_violation(_dexc):
                raise
            # Postgres aborted the transaction at the failed INSERT: roll back to the savepoint before the lookup
            await jobs_domain.rollback_savepoint(tx, _sp)
            _row = await hive_repo().find_active_dedup_job(tx, dedup_hash=dedup_hash)
            if _row:
                return {
                    "id": _row[0],
                    "created_at": _row[1],
                    "coalesced": True,
                    "warnings": warnings,
                    "notices": notices,
                }
            raise
        await emit_event(
            tx,
            "job.queued",
            {
                "id": job_id,
                "submitter": req.submitter_urn,
                "kind": req.kind,
                "description": req.description,
                "priority": req.priority,
                "max_retries": req.max_retries,
                "zero_retry_reason": req.zero_retry_reason,
                "required_capabilities": req.required_capabilities,
                "eligible_kinds": req.eligible_kinds,
                "max_cost_tier": max_cost_tier,
                "mnemos_refs": req.mnemos_refs,
            },
        )
        await tx.commit()
    # ``warnings[]`` is the submitter-facing half of preferred_models /
    # head_branch admission: a submitted preference no worker serves, or a
    # branch that could not be verified, is reported here instead of being
    # discovered as a silent fallback (or a dead job) later.
    return {
        "id": job_id,
        "created_at": now,
        "mnemos_refs": req.mnemos_refs,
        "branch_created_from": _branch_created_from,
        "warnings": warnings,
        "notices": notices,
    }


@router.post("/v1/jobs/record")
async def create_record_job(
    req: AuthorRecordRequest,
    actor: str = Depends(require_orchestrator_actor),
):
    """Record a branch pushed outside a Hive worker: who authored it, and what it contains.

    Work authored off-worker (opencode on STUDIO on the provider credit, the
    Codex plugin, Freebuff, agy, the muse-code seat) has no claimed job to hang
    its author on: a review row reads its author from the parent job's
    ``claimed_model`` / ``result.models.author``, a top-level ``author_model``
    on ``POST /v1/jobs`` is never stored, and a job pinned to a host no worker
    runs on is refused ``no_eligible_worker``. So the record is its own row:

    * nothing claims it -- the no-eligible-worker admission is skipped by
      construction (no eligible_kinds / eligible_hosts is written), and the row
      is stored ``done`` at creation with ``claimed_model`` = ``author_model``
      and ``result.models.author`` set, exactly the shape every author reader
      already reads;
    * the author model must RESOLVE through ``review_queue.family_of`` to a
      family the table knows (an unknown model is refused 422, never written as
      an author the family rule could not exclude);
    * the outcome contract applies: the pushed branch is verified by the branch
      probe (``pushed``/``remote_verified``) and a test record must be present,
      so an unpushed branch is refused here rather than discovered later;
    * the row is visible to the merge train like any delivery -- it carries
      repo / base_branch / head_branch / head_sha and a verified push, so the
      reviewer loop requests the cross-family review with the same family rule
      and the merge train picks it up;
    * the submitter must be a registered orchestrator or seat agent:
      ``X-Hive-Actor`` is required and must match the body's ``submitter_urn``
      when one is sent.

    The seats job (``hv/lb-seats4-20261125``) records a seat's result through
    this same route, so no seat needs a claimer of its own.
    """
    submitter = str(req.submitter_urn or "").strip()
    if submitter and submitter != actor:
        raise HTTPException(422, "submitter_mismatch: submitter_urn must name the calling X-Hive-Actor")
    submitter = submitter or actor
    repo = str(req.repo or "").strip()
    base_branch = str(req.base_branch or "").strip()
    head_branch = str(req.head_branch or "").strip()
    for value in (head_branch, base_branch):
        if value and not _ba_mod.valid_branch_name(value):
            raise HTTPException(422, "invalid_ref: branch name is invalid")
    plan, problems = author_record.check_record(
        repo=repo,
        base_branch=base_branch,
        head_branch=head_branch,
        head_sha=req.head_sha,
        commits=req.commits,
        author_model=req.author_model,
        harness=req.harness,
        tests=req.tests,
        family_of=review_queue.family_of,
        known_family=review_queue.known_family,
        files_changed=req.files_changed,
    )
    if plan is None:
        raise HTTPException(422, problems[0].message)
    problems.extend(_record_delivery_contract(plan, repo=repo))
    if problems:
        raise HTTPException(422, problems[0].message)
    remote_url = _ba_mod.resolve_remote_url(repo)
    if remote_url is None:
        raise HTTPException(422, f"branch_unverified: repository {repo!r} must resolve to a trusted catalog remote")
    head_state = await asyncio.to_thread(_ba_mod.probe_remote_branch, remote_url, plan.head_branch)
    if head_state == "missing":
        raise HTTPException(
            422,
            f"record_branch_unpushed: {plan.head_branch!r} is not on {repo!r} at origin; push the branch "
            "before recording it",
        )
    if head_state == "probe_unavailable":
        raise HTTPException(503, "record_branch_probe_unavailable: origin did not answer; retry once it does")
    pushed = head_state == "exists"
    status, refusal = author_record.record_status(pushed=pushed, remote_verified=pushed, tests=plan.tests)
    if refusal is not None:
        raise HTTPException(422, refusal)
    now = time.time()
    job_id = uuidv7()
    description = str(req.description or "").strip() or (
        f"record: {plan.harness} pushed {plan.head_branch} ({plan.author_model})"
    )
    result = dict(plan.result)
    result.update(
        author_record.delivery_evidence(plan, pushed=pushed, remote_verified=pushed),
        repo=plan.repo,
        base_branch=plan.base_branch,
        head_branch=plan.head_branch,
        harness=plan.harness,
        author_family=plan.author_family,
        recorded_at=now,
        recorded_by=submitter,
    )
    async with hive_repo().connection() as tx:
        await hive_repo().submit_job(
            tx,
            id=job_id,
            submitter_urn=submitter,
            kind=author_record.RECORD_KIND,
            description=description,
            priority=int(req.priority or 0),
            project=req.project,
            max_cost_tier="A",
            max_retries=0,
            repo=plan.repo,
            base_branch=plan.base_branch,
            head_branch=plan.head_branch,
            status="done",
            started_at=now,
            ended_at=now,
            result_json=json.dumps(result),
            claimed_model=plan.author_model,
            claimed_provider=plan.harness,
            claimed_cost_tier="A",
        )
        await emit_event(
            tx,
            "job.recorded",
            {
                "id": job_id,
                "submitter": submitter,
                "repo": plan.repo,
                "head_branch": plan.head_branch,
                "head_sha": plan.head_sha,
                "author_model": plan.author_model,
                "author_family": plan.author_family,
                "harness": plan.harness,
            },
        )
        await tx.commit()
    return {
        "id": job_id,
        "created_at": now,
        "status": status,
        "kind": author_record.RECORD_KIND,
        "repo": plan.repo,
        "base_branch": plan.base_branch,
        "head_branch": plan.head_branch,
        "head_sha": plan.head_sha,
        "author_model": plan.author_model,
        "author_family": plan.author_family,
        "harness": plan.harness,
        "commits": plan.commits,
        "tests": plan.tests,
        "recorded": True,
    }


def _record_delivery_contract(plan: author_record.RecordPlan, *, repo: str) -> list[author_record.RecordProblem]:
    """The delivery contract's submit-time rules, applied to a record.

    A record names a base that is a real branch of the repo and not a
    default/deploy line, and a head that is its own topic branch (the same
    ``delivery_record.submit_problems`` rules a work job gets at submit). The
    branch EXISTENCE of head is the route's probe, which runs after this.
    """
    problems: list[author_record.RecordProblem] = []
    for code, detail in delivery_gate.dr.submit_problems(
        kind=author_record.RECORD_KIND,
        repo=repo,
        head_branch=plan.head_branch,
        base_branch=plan.base_branch,
        base_state=None,
        delivers=True,
        is_review=False,
    ):
        if code == delivery_gate.dr.BASE_UNVERIFIED:
            continue  # the probe below answers this with a 503 or an exists/missing
        if code in (delivery_gate.dr.BASE_REQUIRED,) and plan.base_branch:
            continue
        problems.append(author_record.RecordProblem(code, f"{code}: {detail}"))
    return problems


@router.post("/v1/jobs/{job_id}/codex-authorization")
async def authorize_codex_model(
    job_id: str,
    req: CodexAuthorizationRequest,
    actor: str = Depends(require_orchestrator_actor),
    authorization: str | None = Header(default=None),
):
    """Record an operator-bound Codex model authorization for one job."""
    if not is_admin_tier(authorization):
        raise HTTPException(403, "Codex model authorization requires the admin tier")
    model = req.model.strip().lower()
    if model.startswith("openai/"):
        model = model.split("/", 1)[1].strip()
    allowed = set(review_queue.codex_supported_models())
    if model not in allowed:
        raise HTTPException(400, f"unsupported Codex model {req.model!r}; allowed: {sorted(allowed)}")
    async with connect_db() as db:
        await db.execute("UPDATE jobs SET estimated_cost_usd=estimated_cost_usd WHERE id=?", (job_id,))
        async with db.execute("SELECT status, claimed_by FROM jobs WHERE id=?", (job_id,)) as cur:
            exists = await cur.fetchone()
        if not exists:
            raise HTTPException(404, f"job not found: {job_id}")
        before_claim = exists[0] in {"queued", "offered"} and not exists[1]
        if req.billing == "credits" and not before_claim:
            raise HTTPException(409, "authorize Codex credits before the job starts")
        authorized_at = time.time()
        if before_claim:
            await db.execute("DELETE FROM hive_spend_codex_auth WHERE job_id=?", (job_id,))
        if req.billing == "credits":
            await db.execute(
                "INSERT INTO hive_spend_codex_auth (job_id, model, authorized_at) VALUES (?,?,?)",
                (job_id, model, authorized_at),
            )
        # A job carries exactly one current authorization. Replacing it keeps
        # the response field unambiguous and the actor provenance explicit.
        await db.execute("DELETE FROM job_codex_authorizations WHERE job_id=?", (job_id,))
        await db.execute(
            "INSERT INTO job_codex_authorizations (job_id, model, actor_urn, created_at) VALUES (?, ?, ?, ?)",
            (job_id, model, actor, authorized_at),
        )
        await db.commit()
    response = {"job_id": job_id, "model": model, "actor_urn": actor}
    if req.billing == "credits":
        response["billing"] = "credits"
    return response


async def _bounded_claim_read(awaitable):
    """Do not retain a pooled connection indefinitely for external reads."""
    try:
        timeout = float(os.environ.get("HIVE_CLAIM_READ_TIMEOUT_S", "5"))
    except ValueError:
        timeout = 5.0
    timeout = max(0.01, timeout) if math.isfinite(timeout) else 5.0
    try:
        return await asyncio.wait_for(awaitable, timeout=timeout)
    except TimeoutError as exc:
        raise HTTPException(503, "claim external read timed out") from exc


def _placement_hold_headers(host: str) -> dict[str, str]:
    remaining = claim_hold.placement_backoff.remaining(host)
    if not remaining:
        return {}
    return {"X-Hive-Claim-Result": ALL_RUNGS_FULL, "Retry-After": str(math.ceil(remaining))}


@router.post("/v1/jobs/next")
async def dequeue_next_job(agent_urn: str):
    """Atomic dequeue: highest-priority queued job that this agent is eligible for.

    Algorithm (eligibility / MiniMax pool / role-aware ordering) lives here in the
    router; every storage op goes through the HiveMindRepository ABC on ONE
    transaction (agent_claim_context -> pool_occupancy ->
    claim_candidate_page -> jobs_with_unsatisfied_deps -> claim_job -> emit_event).
    The candidate filter is advisory only; the binding depends_on gate is the
    in-transaction re-check inside claim_job.
    """
    urn_parts = agent_urn.split(":")
    agent_host = (urn_parts[3] if len(urn_parts) > 3 else "").lower()
    if agent_host in HOST_DENYLIST:
        return Response(
            status_code=204,
            headers={
                "X-Hive-Claim-Result": "host_denylisted",
                "X-Hive-Claim-Detail": f"host {agent_host} is in HIVE_HOST_DENYLIST",
            },
        )

    if headers := _placement_hold_headers(agent_host or agent_urn):
        return Response(status_code=204, headers=headers)
    legacy_plan_hosts = plan_lane.legacy_hosts_enabled()
    lane_ready = await plan_lane.tick(hive_repo())
    now = time.time()
    pool_engines = await _live_gpu_pool_engines()

    try:
        async with hive_repo().connection() as tx:
            agent_row = await hive_repo().agent_claim_context(tx, agent_urn)
            if not agent_row:
                # 409 (not 404): matches what hive_worker.py's claim loop already
                # handles by re-registering, so an unregistered worker self-heals.
                raise HTTPException(409, f"claim failed: agent not registered: {agent_urn}")
            (
                agent_kind,
                caps_json,
                a_runtime,
                a_model,
                a_provider,
                a_tier,
                a_auth,
                a_cap,
                a_used,
                agent_status,
                agent_current_load,
            ) = agent_row
            if agent_status not in ACTIVE_AGENT_STATUSES:
                raise HTTPException(
                    409,
                    f"claim failed: agent status is {agent_status!r}, not online/idle: {agent_urn}",
                )
            agent_caps = set(json.loads(caps_json)) if caps_json else set()
            a_tier = (a_tier or "C").upper()
            if a_tier not in COST_TIERS:
                a_tier = "C"
            a_auth = (a_auth or "unknown").lower()
            agent = {
                "urn": agent_urn,
                "host": agent_host,
                "kind": agent_kind,
                "runtime": a_runtime,
                "model": a_model,
                "provider": a_provider,
                "cost_tier": a_tier,
                "capabilities": agent_caps,
                "eligible_aliases": agent_kind_aliases(agent_kind, a_runtime),
                "subscription_throttled": (
                    a_auth == "subscription" and a_cap and a_used and a_used >= THROTTLE_HEADROOM * a_cap
                ),
            }

            if elastic_slots.elastic_enabled():
                # Elastic verify admission (2026-11-24): eligibility reads the
                # worker's heartbeat slot counts; missing metadata fails closed.
                async with tx.execute("SELECT metadata FROM agents WHERE urn=?", (agent_urn,)) as _mcur:
                    _mrow = await _mcur.fetchone()
                agent["slots"] = elastic_slots.slots_from_metadata(_mrow[0] if _mrow else None)

            minimax_hold = None
            # A saturated MiniMax pool only blocks jobs that would use it.
            # Report the denial after checking for provider-ledger claims.
            if sched.is_minimax_route(a_provider, a_model):
                pool_rows = await hive_repo().pool_occupancy(
                    tx,
                    provider=sched.MINIMAX_PROVIDER,
                    model=sched.MINIMAX_MODEL,
                    now=now,
                    model_prefix=sched.MINIMAX_MODEL_PREFIX,
                )
                pool = sched.build_pool_snapshot(pool_rows)
                _capacity_ledger.in_flight[sched.MINIMAX_PROVIDER] = pool.active_assignments
                ok, reason = _capacity_ledger.headroom(sched.MINIMAX_PROVIDER, now=now)
                if ok and pool.leases_by_worker.get(sched._norm_str(agent_urn)):
                    ok = False
                    reason = (
                        f"minimax:worker {agent_urn!r} already holds a lease "
                        f"(per-worker cap={sched.MINIMAX_PER_WORKER_MAX})"
                    )
                if not ok:
                    minimax_hold = {
                        "urn": agent_urn,
                        "pool_active": pool.active_assignments,
                        "pool_cap": sched.MINIMAX_GLOBAL_MAX,
                        "reason": reason,
                    }

            # Each request walks stable keyset pages; every page passes all
            # advisory gates and the unchanged binding claim CAS.
            _repo = hive_repo()
            _max_scan = max(1, int(os.environ.get("HIVE_CLAIM_MAX_SCAN", "50000")))
            _scanned = 0
            _cursor = None
            _placement = None
            _claimed_id = None
            _hold = claim_hold.ClaimHold()
            while _scanned < _max_scan and not (minimax_hold and legacy_plan_hosts):
                # Each scan page commits separately. Never reuse occupancy after
                # that commit releases the pool lock.
                pool_state = None
                candidates, _cursor = await _repo.claim_candidate_page(
                    tx,
                    agent_urn=agent_urn,
                    now=now,
                    limit=min(CLAIM_SCAN_WINDOW, 256, _max_scan - _scanned),
                    after=_cursor,
                )
                if not candidates:
                    break
                _scanned += len(candidates)
                for candidate in candidates:
                    if not candidate[24]:
                        continue
                    await _bounded_claim_read(
                        exclusion_recovery.recover(_repo, tx, candidate[0], denylist=HOST_DENYLIST)
                    )
                # Only candidates that actually carry a depends_on column need the
                # evaluation: dep-free jobs (the common case) cost nothing here.
                # Index 15 is the depends_on column of queued_candidates (id=0,
                # submitter_urn=1, parent_job_id=2, kind=3, description=4,
                # priority=5, deadline=6, required_capabilities=7,
                # eligible_kinds=8, eligible_hosts=9, project=10, max_cost_tier=11,
                # preferred_providers=12, preferred_models=13, mnemos_refs=14,
                # depends_on=15) — the same index the loop unpacks below.
                _dep_candidates = [r for r in candidates if r[15]]
                _blocked_dep_jobs = (
                    await hive_repo().jobs_with_unsatisfied_deps(tx, ids=[r[0] for r in _dep_candidates])
                    if _dep_candidates
                    else set()
                )
                if _blocked_dep_jobs:
                    candidates = [r for r in candidates if r[0] not in _blocked_dep_jobs]
                # Role-aware ordering (hive.scheduler is the single source of truth).
                worker_profile = sched.worker_profile_from_metadata(
                    urn=agent_urn,
                    host=agent_host,
                    capabilities=agent_caps,
                    current_load=(json.loads(agent_current_load) if agent_current_load else None),
                )
                candidates = claim_candidate_order(candidates, head_len=sum(r[23] == 0 for r in candidates))
                _job_dicts = [
                    {
                        "id": r[0],
                        "submitter_urn": r[1],
                        "kind": r[3],
                        "priority": r[5],
                        "required_capabilities": json_list(r[7]),
                    }
                    for r in candidates
                ]
                _ordered = sched.order_candidates_for_worker(candidates=_job_dicts, worker=worker_profile, now=now)
                _by_id = {r[0]: r for r in candidates}
                # Keep the existing stable candidate order within each group,
                # while giving verification jobs first claim when this worker
                # can also take build/review work.
                candidates = sorted((_by_id[d["id"]] for d in _ordered), key=lambda row: row[23])
                candidates = jobs_domain.verify_first(candidates)

                # Control-plane placer (docs/control-plane, rank 12). Off by
                # default: HIVE_LOOP_PLACER_MODE=off returns None and this path is
                # byte-for-byte the legacy one. dry_run records verdicts only;
                # live skips candidates this host must not take (failed here
                # before, requirement unmet, host quarantined or draining).
                # The claim's model is fixed before the placer runs: the pool role
                # a candidate is judged against is this worker's route role.
                if sched.is_minimax_route(a_provider, a_model):
                    _claim_provider, _claim_model = sched.MINIMAX_PROVIDER, sched.MINIMAX_MODEL
                else:
                    _claim_provider, _claim_model = a_provider, a_model
                _placement = await _bounded_claim_read(
                    _placer_bus.prepare_claim(
                        tx,
                        agent_host=agent_host,
                        candidate_ids=[r[0] for r in candidates],
                        now=now,
                        route_model=_claim_model,
                    )
                )
                if _placement is not None:
                    # ``prepare_claim`` read the bus rows on ``tx``; it is done with
                    # it. ``host_caps`` is a control-plane table: take the store
                    # NOW, while the claim transaction is still only reading, so
                    # the two are never held as write locks together (on sqlite the
                    # store IS this connection). A store failure degrades to allow.
                    await _bounded_claim_read(_placement.evaluate())

                # Canonical pool key for MiniMax-routed claims only.
                # GPU pool slot cap (operator 2026-11-08 PRIORITY 0; role-slot registry
                # form 2026-11-08 19:55Z: the caps live on the role, not in code).
                # sqlite enforces the cap INSIDE the atomic claim UPDATE. Oracle (production)
                # and the other backends are read-committed, so two sessions could both see
                # count < cap before either commits; until their own atomic form is proven on
                # a scratch schema they keep the deployed read-then-claim block below.
                _pool_roles = role_slots.load_default()
                _local_caps = gpu_slots.local_route_caps()
                _pool_role = gpu_slots.route_pool_role(_pool_roles, _claim_model)
                _default_pool_role = role_slots.default_pool_role(_pool_roles)
                # The legacy engine metrics describe the default pool, not other
                # independently registered pool roles.
                _legacy_pool_worker = _pool_role is None or _pool_role == _default_pool_role
                _pool_caps = gpu_slots.role_caps(_pool_role) if _pool_role is not None else None
                _atomic_pool_cap = bool(getattr(hive_repo(), "supports_atomic_pool_cap", False))
                _pool_cap = None
                _pool_occupancy = 0
                if _pool_role is not None and _atomic_pool_cap:
                    _pool_cap = (
                        (getattr(_placement, "pool_caps", None) or {}).get(_pool_role.name)
                        if _placement is not None
                        else None
                    )
                    if _pool_cap is None:
                        _pool_slots = await _bounded_claim_read(
                            asyncio.to_thread(gpu_slots.read_slots, _pool_caps.metrics_url)
                        )
                        # No engine reading configured: fall back to the role's declared hard
                        # ceiling, never to "no cap" (that is how 44 jobs once held 16 slots).
                        _pool_cap = (
                            gpu_slots.claim_cap(_pool_slots, _pool_caps.reserve)
                            if _pool_slots is not None
                            else _pool_caps.hard_ceiling
                        )
                elif _pool_role is not None:
                    for _qp in _pool_role.providers or (None,):
                        for _qm in _pool_role.models:
                            _pool_occupancy += len(
                                await hive_repo().pool_occupancy(tx, provider=_qp, model=_qm, now=now)
                            )

                claimed = None
                # Every candidate this request passes over is counted by the gate that held it (hive.bus.claim_hold):
                # the 204 below carries the counts, so an idle worker's reason is visible without its log.
                if _placement is not None and _placement.degraded is not None:
                    _hold.flag(f"placer degraded ({_placement.degraded}): every candidate allowed")
                # Bounded-wait fall-through (operator 2026-11-11): local GPU slots first; a job held back by a
                # saturated pool for HIVE_POOL_FALLTHROUGH_WAIT_S may be claimed on its next preferred hosted model
                # (an unpinned job: the first fit of HIVE_POOL_FALLTHROUGH_MODELS).
                _ft_role = _pool_role or (role_slots.default_pool_role(_pool_roles) if pool_engines else None)
                _ft_wait = gpu_slots.fallthrough_wait_s() if _ft_role is not None else None
                _ft_block_reason = ""

                def _ft_note(detail):
                    # Called within this iteration, after its fall-through reason is computed.
                    return f"{detail}; fall-through skipped: {_ft_block_reason}" if _ft_block_reason else detail  # noqa: B023

                async def _gp_verdict(
                    row, skip=(), *, exclude_offer=None, model=_claim_model, provider=_claim_provider
                ):
                    nonlocal pool_state
                    engine, _ = gpu_pool.claim_binding(pool_engines, row, model=model, provider=provider)
                    if engine is None or not engine.measured:
                        return None
                    # The shared transaction lock spans the demand read and the
                    # binding claim, including claims made through the targeted endpoint.
                    if exclude_offer is not None:
                        state = await _locked_gpu_pool_read(tx, pool_engines, exclude_offer=exclude_offer)
                    else:
                        if pool_state is None:
                            pool_state = await _locked_gpu_pool_read(tx, pool_engines)
                        state = pool_state
                    engines, demand, split = state
                    return gpu_pool.claim_verdict(
                        engines,
                        split,
                        demand,
                        row,
                        claim_model=model,
                        claim_provider=provider,
                        family_of=review_queue.family_of,
                        author_ok=_gpu_pool_author_ok,
                        lane_b=_gpu_pool_lane_b,
                        skip=skip,
                        host=agent_host,
                    )

                async def _gp_second(verdict, row, *, exclude_offer=None):
                    # the first engine's own gate refused a job its share had room for: another engine may take it
                    if (
                        verdict is None
                        or verdict.action != gpu_pool.ALLOW
                        or gpu_pool.is_review(str(row.get("kind") or "").lower())
                    ):
                        return None
                    second = await _gp_verdict(row, skip=(verdict.engine,), exclude_offer=exclude_offer)
                    return second if second is not None and second.action == gpu_pool.MOVE else None

                def _ft_state(queued_at, _ft_wait=_ft_wait):
                    # waiting (inside the bounded wait) / eligible (waited, but no hosted model fit) / off
                    return gpu_slots.fallthrough_state(queued_at, now, _ft_wait)

                async def _fallthrough_for(kind, prefs, queued_at, parent_id, _ft_wait=_ft_wait, _ft_role=_ft_role):
                    nonlocal _ft_block_reason
                    _ft_block_reason = ""
                    if _ft_wait is None:
                        return None
                    author = None
                    if str(kind or "").strip().lower().startswith(("review", "verify")) and parent_id:
                        # the reviewer family rule needs the author: the parent's claimed model
                        async with tx.execute("SELECT claimed_model FROM jobs WHERE id = ?", (parent_id,)) as _cur:
                            _row = await _cur.fetchone()
                        author = _row[0] if _row else None
                    skipped = []
                    result = gpu_slots.fallthrough_model(
                        prefs,
                        _ft_role,
                        kind,
                        queued_at=queued_at,
                        now=now,
                        wait_s=_ft_wait,
                        author_model=author,
                        family_of=review_queue.family_of,
                        forbidden=forbidden_model,
                        skip_reasons=skipped,
                    )
                    if result is None and skipped:
                        _ft_block_reason = "; ".join(skipped)
                    return result

                _candidate_ids = [str(r[0]) for r in candidates]
                _candidate_authorizations: dict[str, str] = {}
                if _candidate_ids:
                    _marks = ",".join("?" for _ in _candidate_ids)
                    async with tx.execute(
                        f"SELECT job_id, model FROM job_codex_authorizations WHERE job_id IN ({_marks})",
                        tuple(_candidate_ids),
                    ) as _auth_cur:
                        _candidate_authorizations = {str(row[0]): str(row[1]) for row in await _auth_cur.fetchall()}

                for r in candidates:
                    (
                        j_id,
                        j_submitter,
                        j_parent,
                        j_kind,
                        j_desc,
                        j_priority,
                        j_deadline,
                        j_caps_json,
                        j_kinds_json,
                        j_hosts_json,
                        j_project,
                        j_max_tier,
                        j_pref_providers,
                        j_pref_models,
                        j_mnemos_refs,
                        j_deps_json,
                        _j_retry_backoff_until,
                        j_started_at,
                        j_site,
                        j_repo,
                        j_head_branch,
                        j_base_branch,
                        j_pr_number,
                        _offer_rank,
                        _failure_hint,
                        j_complexity_tier,
                        j_lane,
                    ) = r
                    # No per-candidate query here (2026-10-25 review): the
                    # pre-scan above already excluded unsatisfied deps from THIS
                    # read, and a fresh DB read per candidate in the claim loop
                    # was N round-trips on the hot path. The binding gate is the
                    # in-transaction re-check inside claim_job.
                    job = {
                        "id": j_id,
                        "kind": j_kind,
                        "description": j_desc,
                        "parent_job_id": j_parent,
                        "required_capabilities": json_list(j_caps_json),
                        "eligible_kinds": json_list(j_kinds_json),
                        "eligible_hosts": json_list(j_hosts_json),
                        "max_cost_tier": j_max_tier,
                        "preferred_providers": json_list(j_pref_providers),
                        "preferred_models": json_list(j_pref_models),
                        "queued_at": j_started_at,
                    }
                    from hive.core.provider_manifest import claim_grant_reason, guard_enabled

                    _plan_model = plan_lane.plan_model(job["preferred_models"])
                    if str(j_kind or "").strip().lower().startswith("verify"):
                        _plan_model = None
                    elif _plan_model and str(j_kind or "").strip().lower().startswith("review"):
                        if gpu_slots._is_mimo(_plan_model):
                            _plan_model = None
                        elif j_parent:
                            async with tx.execute("SELECT claimed_model FROM jobs WHERE id = ?", (j_parent,)) as _cur:
                                _author_row = await _cur.fetchone()
                            _author_model = _author_row[0] if _author_row else None
                            if not _author_model or review_queue.family_of(_plan_model) == review_queue.family_of(
                                _author_model
                            ):
                                _plan_model = None
                        else:
                            _plan_model = None
                    ledger_plan = _plan_model if not legacy_plan_hosts else None
                    if minimax_hold and not ledger_plan:
                        continue
                    _preferred_provider = next(iter(job["preferred_providers"]), None)
                    if not lane_ready and (
                        _plan_model
                        or (
                            guard_enabled()
                            and plan_lane.is_plan(next(iter(job["preferred_models"]), None), _preferred_provider)
                        )
                    ):
                        _hold.add(claim_hold.PLAN_LANE, "plan lane unavailable")
                        continue
                    try:
                        _grant_reason = await claim_grant_reason(
                            _repo, tx, agent_host, job["preferred_models"], provider=_preferred_provider
                        )
                    except Exception:
                        log.exception("Manifest claim check failed for job %s", j_id)
                        _hold.add(claim_hold.CLAIM_HEALTH, "manifest claim check unavailable")
                        continue
                    if _grant_reason:
                        _hold.add("grant_missing", "host lacks selected route grant")
                        continue
                    eligible, _reason = job_agent_eligible(job, agent)
                    if not eligible:
                        _hold.ineligible(_reason)
                        continue
                    if _placement is not None and not _placement.allows(j_id):
                        _hold.add(claim_hold.PLACER, _placement.refusal(j_id) or "refused by the placer")
                        continue
                    _pool_cap_for_job = None
                    _fallthrough = None
                    _gp_move = None
                    _gp_row = {
                        "kind": j_kind,
                        "preferred_models": json_list(j_pref_models),
                        "required_capabilities": json_list(j_caps_json),
                        "repo": j_repo,
                        "project": j_project,
                        "head_branch": j_head_branch,
                    }
                    _offered_id = j_id if r[23] == 0 else None
                    _gp = await _gp_verdict(_gp_row, exclude_offer=_offered_id) if not _plan_model else None
                    _verify_only = bool(pool_engines) and gpu_pool.is_verify(str(j_kind or "").lower())
                    _route = gpu_slots.capped_local_route(json_list(j_pref_models), j_kind, _local_caps)
                    if not _plan_model and _route is not None and _gp is None and not _verify_only:
                        # the pinned local engine's parallel slots (2026-11-09: 37 reviews claimed on a 16-slot engine)
                        async with tx.execute(gpu_slots.local_route_count_sql(), (f'["{_route}"%', now)) as _cur:
                            _held = (await _cur.fetchone())[0]
                        if int(_held or 0) >= _local_caps[_route]:
                            _hold.add(claim_hold.LOCAL_ROUTE_CAP, f"{_route} holds {_held} of {_local_caps[_route]}")
                            continue
                    if _gp is not None and _gp.action == gpu_pool.FULL:
                        # every engine's share for this kind is held: hosted APIs only via the bounded-wait fall-through
                        _fallthrough = await _fallthrough_for(j_kind, json_list(j_pref_models), j_started_at, j_parent)
                        if _fallthrough is None:
                            _hold.add(
                                claim_hold.POOL_SHARE_FULL, _ft_note(_gp.reason), fallthrough=_ft_state(j_started_at)
                            )
                            continue
                    elif _gp is not None and _gp.action == gpu_pool.MOVE:
                        _gp_move = _gp
                    # Deployed fallback for backends without an atomic form: skip an
                    # authoring candidate at the author ceiling (reviews keep the reserve).
                    if (
                        _gp is None
                        and not _plan_model
                        and not _verify_only
                        and not _atomic_pool_cap
                        and _pool_role is not None
                        and gpu_slots.job_wants_role(json_list(j_pref_models), _pool_role, j_kind)
                        and not gpu_slots.pool_allows(j_kind, _pool_occupancy, _pool_caps)
                    ):
                        _fallthrough = await _fallthrough_for(j_kind, json_list(j_pref_models), j_started_at, j_parent)
                        if _fallthrough is None:
                            _hold.add(
                                claim_hold.POOL_BLOCK,
                                _ft_note(
                                    f"role {_pool_role.name} at {_pool_occupancy} leases (authoring "
                                    f"{_pool_caps.author_ceiling}, hard {_pool_caps.hard_ceiling})"
                                ),
                                fallthrough=_ft_state(j_started_at),
                            )
                            continue
                    # Atomic form: authoring kinds stop at the author ceiling, the reserve
                    # kinds may use the reserve up to the hard ceiling. A job pinned to a
                    # hosted API route is exempt (it runs off the pool); a local-route pin
                    # is driven by the pool's coder agent and takes a slot (dep-0375).
                    if (
                        _gp is None
                        and not _plan_model
                        and not _verify_only
                        and _atomic_pool_cap
                        and _pool_role is not None
                        and _pool_cap is not None
                        and gpu_slots.job_wants_role(json_list(j_pref_models), _pool_role, j_kind)
                    ):
                        _reserve_kind = str(j_kind or "").lower().startswith(tuple(_pool_caps.reserve_kinds))
                        _ceiling = _pool_caps.hard_ceiling if _reserve_kind else _pool_caps.author_ceiling
                        if _pool_caps.hard_ceiling > 0:
                            _pool_cap_for_job = min(int(_pool_cap), int(_ceiling))
                    # Engine-measured load gate (dep-0375, operator 2026-11-08): the
                    # lease counts above overshoot, the serving engine is the truth.
                    # Only work that LOADS the shared engine waits on it (unpinned,
                    # pool-pinned and local-route pins); hosted API pins run off the
                    # pool. HIVE_QWEN_ENGINE_* names and defaults are the deployed
                    # contract, unchanged.
                    _engine_monitored = (
                        _gp.engine == "arete"
                        or _legacy_pool_worker
                        and gpu_slots.claim_takes_slot(_claim_model, json_list(j_pref_models), _pool_role, j_kind)
                        if _gp is not None
                        else _legacy_pool_worker
                        and gpu_slots.claim_takes_slot(_claim_model, json_list(j_pref_models), _pool_role, j_kind)
                    )
                    if (
                        _engine_monitored
                        and not _plan_model
                        and not _verify_only
                        and _fallthrough is None
                        and not await _bounded_claim_read(gpu_slots.engine_has_room())
                    ):
                        _gp_move = _keep_existing_move(
                            _gp_move, await _gp_second(_gp, _gp_row, exclude_offer=_offered_id)
                        )
                        if _gp_move is None:
                            _fallthrough = await _fallthrough_for(
                                j_kind, json_list(j_pref_models), j_started_at, j_parent
                            )
                            if _fallthrough is None:
                                _hold.add(
                                    claim_hold.ENGINE_QUEUE,
                                    _ft_note(gpu_slots.engine_load_text()),
                                    fallthrough=_ft_state(j_started_at),
                                )
                                continue
                        _pool_cap_for_job = None  # runs off the first engine: takes no slot there
                    _pool_model = _gp_move.model if _gp_move is not None else _gp.model if _gp is not None else None
                    _first_model = gpu_slots.effective_model(job["preferred_models"])
                    # A shared worker can launch a pinned MiniMax job even when
                    # it registered as a local coder. Charge the selected route
                    # to the provider ledger instead of recording a local slot.
                    _minimax_pin = (
                        _first_model
                        if _gp is None
                        and _first_model in {"minimax-m3", "minimax-m3.1-flash"}
                        and not gpu_pool.is_verify(str(j_kind or "").lower())
                        else None
                    )
                    _bound_model = _plan_model or _fallthrough or _pool_model or _minimax_pin or _claim_model
                    _bound_provider = (
                        plan_lane.plan_provider(_plan_model)
                        if _plan_model
                        else sched.MINIMAX_PROVIDER
                        if _minimax_pin
                        else _claim_provider
                    )
                    try:
                        if not await _claim_health(tx, j_id, agent_urn):
                            _hold.add(
                                claim_hold.CLAIM_HEALTH, "parked, failed on this host before, or engine unavailable"
                            )
                            continue
                        if headers := _placement_hold_headers(agent_host or agent_urn):
                            return Response(status_code=204, headers=headers)
                        rc = await hive_repo().claim_job(
                            tx,
                            job_id=j_id,
                            agent_urn=agent_urn,
                            now=now,
                            lease_expires_at=now + CLAIM_LEASE_SECONDS,
                            runtime=a_runtime,
                            model=_bound_model,
                            provider=_bound_provider,
                            cost_tier=a_tier,
                            pool_cap=_pool_cap_for_job,
                            pool_models=_pool_role.models if _pool_role is not None else None,
                        )
                        if rc == 0 and _pool_cap_for_job is not None and _fallthrough is None:
                            # The legacy atomic cap refused it. A long-waiting job may run off the pool.
                            _fallthrough = await _fallthrough_for(
                                j_kind, json_list(j_pref_models), j_started_at, j_parent
                            )
                            if _fallthrough is not None:
                                _pool_cap_for_job = None
                                if headers := _placement_hold_headers(agent_host or agent_urn):
                                    return Response(status_code=204, headers=headers)
                                rc = await hive_repo().claim_job(
                                    tx,
                                    job_id=j_id,
                                    agent_urn=agent_urn,
                                    now=now,
                                    lease_expires_at=now + CLAIM_LEASE_SECONDS,
                                    runtime=a_runtime,
                                    model=_plan_model or _fallthrough,
                                    provider=plan_lane.plan_provider(_plan_model) if _plan_model else _claim_provider,
                                    cost_tier=a_tier,
                                    pool_cap=None,
                                    pool_models=_pool_role.models if _pool_role is not None else None,
                                )
                    except DependencyNotReady:
                        # The DAG gate re-checked inside the claim transaction: the
                        # deps changed after the pre-scan, so skip this candidate.
                        _hold.add(claim_hold.DEPS_NOT_READY)
                        continue
                    if rc == 0:
                        if (ledger_plan or _minimax_pin) and not await provider_slots.job_slot_available(
                            _repo, tx, _bound_provider, j_id
                        ):
                            _hold.add(ALL_RUNGS_FULL, "provider slot ledger is full")
                        elif _plan_model and legacy_plan_hosts:
                            _hold.add(claim_hold.PLAN_LANE, "plan claim refused or lost to another worker")
                        elif _pool_cap_for_job is not None:
                            # the atomic pool cap refused it (and no second engine or hosted model took it)
                            _hold.add(
                                claim_hold.ATOMIC_POOL_CAP,
                                _ft_note(f"role {_pool_role.name} cap {_pool_cap_for_job}"),
                                fallthrough=_ft_state(j_started_at),
                            )
                        else:
                            # a plain compare-and-set loss: another claimer took the row (not a pool hold)
                            _hold.add(claim_hold.CLAIM_RACE)
                        continue
                    claimed = {
                        "id": j_id,
                        "submitter_urn": j_submitter,
                        "parent_job_id": j_parent,
                        "kind": j_kind,
                        "description": j_desc,
                        "priority": j_priority,
                        "deadline": j_deadline,
                        # A pooled-engine move hands the worker the engine's coder route as its starting rung
                        # (``route:<alias>``, hive_worker.escalation_agent); the stored row is unchanged.
                        "required_capabilities": json_list(j_caps_json)
                        + ([f"route:{_gp_move.route}"] if _gp_move is not None and _fallthrough is None else []),
                        "eligible_kinds": json_list(j_kinds_json),
                        "eligible_hosts": json_list(j_hosts_json),
                        "project": j_project,
                        "max_cost_tier": j_max_tier,
                        "preferred_providers": json_list(j_pref_providers),
                        # A fall-through claim hands the worker its fallback FIRST: the worker starts its ladder (or
                        # its review route) at preferred_models[0]. The stored row keeps the submitter's order, so a
                        # retry tries the pool again.
                        "preferred_models": (
                            [_fallthrough]
                            + [
                                m
                                for m in json_list(j_pref_models)
                                if str(m or "").strip().lower() != str(_fallthrough).strip().lower()
                            ]
                            if _fallthrough
                            else json_list(j_pref_models)
                        ),
                        "mnemos_refs": json_list(j_mnemos_refs),
                        # Carried for the worker: depends_on is already enforced
                        # at claim time (the pre-scan above + the in-transaction
                        # re-check in claim_job), so a claimed job's deps are done
                        # by construction; the field lets the worker/log see the
                        # DAG edge.
                        "depends_on": json_list(j_deps_json),
                        "site": j_site,
                        "repo": j_repo,
                        "head_branch": j_head_branch,
                        "base_branch": j_base_branch,
                        "pr_number": j_pr_number,
                        # the submitter's declared complexity tier and routing lane
                        # (2026-11-27): the worker reads these to pick the lane
                        # (heavy/critical -> the "hard" lane), so a complex job
                        # does not start on the free local rung.
                        "complexity_tier": j_complexity_tier,
                        "lane": j_lane,
                        "codex_model_authorization": _candidate_authorizations.get(str(j_id)),
                        "status": "claimed",
                        "claimed_by": agent_urn,
                        "claimed_at": now,
                        "claim_lease_expires_at": now + CLAIM_LEASE_SECONDS,
                        "claimed_resources": {
                            "runtime": a_runtime,
                            "model": _plan_model or _fallthrough or _pool_model or _minimax_pin or a_model,
                            "provider": _bound_provider if _plan_model or _minimax_pin else a_provider,
                            "cost_tier": a_tier,
                        },
                    }
                    if _gp_move is not None and not _fallthrough:
                        claimed["claim_gpu_pool"] = _gp_move.as_dict()
                    if _fallthrough:
                        claimed["claim_fallthrough"] = {
                            # an unpinned job rode the worker's pool route
                            "from": gpu_slots.effective_model(json_list(j_pref_models), default_model=_claim_model),
                            "to": _fallthrough,
                            "role": _ft_role.name if _ft_role is not None else None,
                            "waited_s": round(now - float(j_started_at or now), 1),
                        }
                    break
                _claimed_id = claimed["id"] if claimed else None
                # `placement_reason` is a `jobs` column: the placer's reason writes
                # (the claimed row included) happen on this connection, last, so
                # the claim loop reads the final text back. A failure here only
                # loses the note -- the claim itself already succeeded.
                if _placement is not None:
                    try:
                        _placement.bind_bus(tx)
                        await _placement.finish_bus(claimed_id=_claimed_id)
                    except Exception as _placer_exc:  # noqa: BLE001 - the claim already happened
                        print(f"placer reason write skipped: {_placer_exc}", flush=True)
                events = []
                if claimed:
                    resources = claimed.get("claimed_resources") or {}
                    if claimed.get("claim_fallthrough"):
                        events.append(
                            (
                                "job.claim.fallthrough",
                                {"id": claimed["id"], "claimed_by": agent_urn, **claimed["claim_fallthrough"]},
                            )
                        )
                    if claimed.get("claim_gpu_pool"):
                        events.append(
                            (
                                "job.claim.gpu_pool",
                                {"id": claimed["id"], "claimed_by": agent_urn, **claimed["claim_gpu_pool"]},
                            )
                        )
                    events.append(
                        (
                            "job.claimed",
                            {
                                "id": claimed["id"],
                                "claimed_by": agent_urn,
                                "kind": claimed["kind"],
                                "runtime": resources.get("runtime"),
                                "model": resources.get("model"),
                                "provider": resources.get("provider"),
                                "cost_tier": resources.get("cost_tier"),
                            },
                        )
                    )
                await commit_events(tx, events)
                # The claim transaction is closed: record the placer's decisions
                # now, before returning the claimed job, so a successful claim is
                # still visible in GET /v1/cp/decisions. A store failure never
                # undoes the claim.
                if _placement is not None:
                    try:
                        await _bounded_claim_read(_placement.finalize(None, claimed_id=_claimed_id))
                    except Exception as _placer_exc:  # noqa: BLE001 - the claim already happened
                        print(f"placer finalize skipped: {_placer_exc}", flush=True)
                    _placement = None  # finalized once; the no-claim tail below must not record twice
                if claimed:
                    claim_hold.clear(agent_host, agent_urn)
                    claim_hold.record_scan(_scanned, limited=False)
                    return claimed
            if minimax_hold and _hold.result != ALL_RUNGS_FULL:
                await emit_event(tx, "minimax.pool.denied", minimax_hold)
                return Response(
                    status_code=204,
                    headers={
                        "X-Hive-Claim-Result": "minimax_pool_saturated",
                        "X-Hive-Claim-Detail": f"minimax pool saturated: {minimax_hold['reason']}",
                    },
                )
            claim_hold.record_scan(_scanned, limited=_scanned >= _max_scan)
            if _scanned >= _max_scan:
                _hold.add("scan_limit", f"scanned {_scanned} candidates (HIVE_CLAIM_MAX_SCAN)")
            log.info(
                "claim_scan candidates=%d limit=%d exhausted_budget=%s", _scanned, _max_scan, _scanned >= _max_scan
            )
    except HTTPException:
        raise
    except aiosqlite.Error as e:
        raise HTTPException(500, f"claim failed: database error while claiming next job: {e}") from e

    # No job was claimed: record the placer's verdicts all the same (the
    # decision for a refused candidate is the operator's evidence). The loop
    # above already finalized and cleared it, so this only runs when the
    # claim transaction ended without reaching that point.
    if _placement is not None:
        try:
            await _bounded_claim_read(_placement.finalize(None, claimed_id=_claimed_id))
        except Exception as _placer_exc:  # noqa: BLE001 - the claim already happened
            print(f"placer finalize skipped: {_placer_exc}", flush=True)

    # HTTP 204 = No Content. By spec the response body must be EMPTY. The headers say what held the candidates:
    # ``role_pool_saturated`` when a GPU pool gate did (share full, engine queue, local route cap, atomic cap),
    # or the plan lane held a claim. The detail names every gate with its count and first reason, and
    # ``X-Hive-Claim-Held`` is the same as JSON. The newest hold per host is also kept for GET /v1/cp/gpu-pool.
    if _hold.total or _hold.flags:
        claim_hold.record(agent_host, agent_urn, _hold, now=now)
    return Response(
        status_code=204,
        headers={
            "X-Hive-Claim-Result": _hold.result,
            "X-Hive-Claim-Detail": _hold.detail_text(),
            "X-Hive-Claim-Held": _hold.header_json(),
        },
    )


@router.patch("/v1/jobs/{job_id}/cleanup-warning")
async def record_cleanup_warning(job_id: str, req: JobCleanupWarning):
    repo = hive_repo()
    async with repo.connection() as tx:
        current = await repo.job_update_context(tx, job_id)
        if current is None:
            raise HTTPException(404, f"job not found: {job_id}")
        status, claimant, _, _, retry_count, *_, raw, _submitter = current
        if req.claimed_by != claimant:
            raise HTTPException(403, "cleanup warning requires the job claimant")
        if status not in TERMINAL_JOB_STATUSES | {"needs-review"} or (
            req.retry_count is not None and req.retry_count != retry_count
        ):
            raise HTTPException(409, "cleanup warning requires the finished attempt")
        try:
            decoded = json.loads(raw) if raw is not None else {}
        except ValueError:
            decoded = raw
        result = decoded if isinstance(decoded, dict) else {"previous_result": decoded}
        warning = {"path": req.path, "errno": req.errno, "error": req.error}
        if result.get("cleanup_warning") != warning:
            result["cleanup_warning"] = warning
            changed = await repo.patch_job_result_cas(
                tx,
                job_id,
                sets={"result": json.dumps(result)},
                expected_status=status,
                expected_result=raw,
                expected_retry_count=retry_count,
            )
            if not changed:
                raise HTTPException(409, "job changed while recording cleanup warning")
            await tx.commit()
    return {"ok": True}


@router.patch("/v1/jobs/{job_id}")
async def update_job(job_id: str, req: JobUpdate):
    now = time.time()
    if req.status not in VALID_JOB_STATUSES:
        raise HTTPException(
            422,
            f"unsupported job status {req.status!r}; valid statuses: {sorted(VALID_JOB_STATUSES)}",
        )
    original_claimed_by_was_set = field_was_set(req, "claimed_by")
    original_result_mnemos_was_set = field_was_set(req, "result_mnemos_id")
    # `req.result` is normalized (assigned) further down, which ADDS "result" to
    # model_fields_set. Capture the caller's intent now, so a submitter cancel
    # is not refused for a field the caller never sent.
    original_result_was_set = field_was_set(req, "result")
    # #3 FIX: Hallucination guard now surfaces failure_reason + exit_code=-2.
    halluc_reason = None
    completion_rejected = False
    delivery_rejected: str | None = None
    if req.status == "done" and req.result:
        halluc_reason = hallucination_check(req.result)
        if halluc_reason:
            patched = dict(req.result or {})
            patched["exit_code"] = -2
            patched["failure_reason"] = f"hallucination_guard:{halluc_reason}"
            patched["_hallucination_guard"] = halluc_reason
            req = JobUpdate(
                status="failed",
                result=patched,
                claimed_by=req.claimed_by,
                tokens_in=req.tokens_in,
                tokens_out=req.tokens_out,
                result_mnemos_id=req.result_mnemos_id,
                claimed_model=req.claimed_model,
                claimed_provider=req.claimed_provider,
                claimed_runtime=req.claimed_runtime,
                claimed_cost_tier=req.claimed_cost_tier,
            )
    req.result = normalize_result_payload(req.status, req.result)
    if isinstance(req.result, dict):
        # the engine gate's check is the bus's: whatever a worker reports under that name, in any status, is dropped here, so
        # a check found on a done review child was written by the reconcile (hive.review_verdict.gate_unscreened relies on it)
        req.result.pop("review_envelope_check", None)

    claimed_by_was_set = original_claimed_by_was_set
    result_mnemos_was_set = original_result_mnemos_was_set
    patch_payload = req.model_dump(exclude_unset=True) if hasattr(req, "model_dump") else req.dict(exclude_unset=True)
    cost_estimate = None
    suspect_cost_tokens = False
    attributed_estimate = None

    # Skip releases are not failures. DECLINE_REASON_PREFIXES is intentionally
    # narrow unless a future real failure release reason needs dead-letter counting.
    # ``no_repo_mapping`` is deployment-dependent (worker REPO_MAP vs bus catalog),
    # so it only counts when the job's repo is genuinely absent from the catalog
    # (audit BLOCKING-1) -- see is_unresolvable_release.
    release_reason = None
    # BOUND unconditionally (2026-11-19 review round 1): the release block below
    # only overwrites it on an infra_release match, so this name is always bound
    # regardless of which branch (or neither) runs -- no NameError on other paths.
    infra_release = False
    decline_reason = None
    dead_lettered = False
    if req.status == "queued" and isinstance(req.result, dict):
        _werr = str(req.result.get("worker_error") or "").strip()
        if _werr:
            release_reason = _werr
        if _werr and is_unresolvable_release(_werr):
            decline_reason = _werr

    reuse_inputs = (
        await read_verdict_reuse_inputs(hive_repo(), job_id)
        if req.status == "needs-review" and legacy_review_dispatch_enabled()
        else None
    )
    renews_claim = req.status in {"claimed", "running"}
    # Storage via the HiveMindRepository ABC on one connection.
    from hive.bus import operation_receipts

    await operation_receipts.begin()
    async with hive_repo().connection() as tx:
        current = await hive_repo().job_update_context(tx, job_id)
        if not current:
            raise HTTPException(404, f"job not found: {job_id}")
        if renews_claim and current[0] in {"claimed", "running"}:
            # End the read-only transaction so repeatable-read backends take
            # their job and lease snapshots after acquiring the slot lock.
            await tx.rollback()
            await hive_repo().lock_provider_slots(tx)
            current = await hive_repo().job_update_context(tx, job_id)
            if not current or current[0] not in {"claimed", "running"}:
                raise HTTPException(409, f"job {job_id} claim changed concurrently; retry")
        (
            old_status,
            old_claimed_by,
            prov,
            mod,
            retry_count,
            max_retries,
            decline_count,
            job_kind,
            job_repo,
            existing_result,
            job_submitter,
        ) = current

        # DELIVERY GATE (2026-11-25): one typed record per delivery and per review,
        # judged HERE, before any status-specific handling, so everything below
        # sees the final status. enforce: a work job is not ``done`` without a
        # valid ``result.delivery_record`` (it becomes needs-review) and a code
        # review is not ``done`` without the commit it reviewed (it becomes
        # failed). warn: one log line; the result and the status are untouched.
        _dg_mode = delivery_gate.mode()
        _dg_review = str(job_kind or "").lower().startswith("review:")
        _dg_stored_proof: dict | None = None
        if (
            _dg_mode != delivery_gate.OFF
            and req.status in delivery_gate.DELIVERY_STATUSES
            # a ``done`` with no result is judged too (it has no record); a
            # needs-review write with no result is only an annotation
            and (isinstance(req.result, dict) or req.status == "done")
            and (_dg_review or kind_requires_commit(job_kind, job_repo))
        ):
            # The row's own repo and branches are what a record is checked against:
            # one keyed read on the connection this update already holds.
            async with tx.execute(
                "SELECT repo, head_branch, base_branch, parent_job_id, claimed_model FROM jobs WHERE id=?",
                (job_id,),
            ) as _dg_cur:
                _dg_r = await _dg_cur.fetchone()
            _dg_row = dict(
                zip(("repo", "head_branch", "base_branch", "parent_job_id", "claimed_model"), _dg_r or (), strict=False)
            )
            # The author the record is checked against is the model the ROW names: the
            # one this PATCH stamps when it carries one, else the one already stored.
            if isinstance(req.claimed_model, str) and req.claimed_model.strip():
                _dg_row["claimed_model"] = req.claimed_model.strip()
            # What is judged is the result the row will HOLD after this write: the
            # request's result when it sends one (it replaces the stored one), else
            # the result already stored. A status-only close of a row that holds a
            # valid record is therefore judged on that record, not as "no result".
            _dg_from_request = isinstance(req.result, dict)
            _dg_judged = req.result if _dg_from_request else delivery_gate.stored_result(existing_result)
            # Usage the REQUEST reports wins; what it does not report is left to the
            # judged result's own figures (a status-only close reports none).
            _dg_usage = {
                key: value
                for key, value in (("tokens_in", req.tokens_in), ("tokens_out", req.tokens_out))
                if value is not None
            }
            if _dg_review:
                _dg_settled = delivery_gate.settle_review(status=req.status, job=_dg_row, result=_dg_judged)
            else:
                _dg_settled = delivery_gate.settle_delivery(
                    status=req.status,
                    job=_dg_row,
                    result=_dg_judged,
                    usage=_dg_usage,
                )
            if _dg_mode == delivery_gate.WARN:
                for _dg_fact in _dg_settled.notes:
                    log.info(
                        "delivery_gate warn job=%s %s",
                        delivery_gate.dr.safe_text(job_id, 80),
                        delivery_gate.dr.safe_text(_dg_fact, 200),
                    )
                if _dg_settled.code:
                    log.info(
                        "delivery_gate warn job=%s kind=%s status=%s code=%s errors=%s",
                        delivery_gate.dr.safe_text(job_id, 80),
                        delivery_gate.dr.safe_text(job_kind, 80),
                        req.status,
                        _dg_settled.code,
                        delivery_gate.dr.safe_text(",".join(str(e) for e in _dg_settled.errors), 300),
                    )
            elif not _dg_settled.refused and not _dg_from_request:
                # An accepted status-only write stays status-only: the stored result
                # is left exactly as it is, and it is what proves the completion.
                if _dg_settled.code is None and isinstance(_dg_judged, dict):
                    _dg_stored_proof = _dg_judged
            elif _dg_settled.refused or _dg_settled.result is not req.result:
                # A refusal is written whoever sent the result: it is the judged
                # result plus the reason, never less.
                req.result = _dg_settled.result
                patch_payload["result"] = req.result
                if _dg_settled.refused:
                    req.status = _dg_settled.status
                    patch_payload["status"] = req.status
                    delivery_rejected = _dg_settled.code

        if req.status == "done" and str(job_kind or "").startswith("verify:"):
            from hive.core import verify_pins

            async with tx.execute("SELECT description FROM jobs WHERE id=?", (job_id,)) as cursor:
                verify_row = await cursor.fetchone()
            measured = req.result if isinstance(req.result, dict) else decode_result(existing_result)
            fault = verify_pins.refusal(str(verify_row[0] or ""), measured)
            if fault:
                # Older workers can complete pinned jobs when their measured pair matches.
                # A mismatch is a terminal attempt; the CP can use its existing bounded infra retry.
                req.status = "failed"
                req.result = {k: v for k, v in measured.items() if k not in {"tests_head", "tests_base", "verdict"}}
                req.result["failure_reason"] = fault
                patch_payload.update(status=req.status, result=req.result)
                delivery_rejected = fault

        # INFRASTRUCTURE RELEASE REASON (2026-11-19): explicit, additive, and
        # backward compatible. A worker that claimed but could not start the
        # job (daemon preflight failed, every ladder rung full, host paused)
        # re-queues it with this reason; the budget-preserving write in the
        # release block below pins ``retry_count`` to the observed value.
        # ``release_reason`` and ``infra_release`` were bound unconditionally
        # before this transaction, so every branch leaves both defined.
        # A caller that sends no reason (every existing worker) gets exactly
        # the previous behaviour.
        _release_reason_field = str(req.release_reason or "").strip()
        _werr_result = str(req.result.get("worker_error") or "").strip() if isinstance(req.result, dict) else ""
        if _release_reason_field:
            release_reason = _release_reason_field
            infra_release = _release_reason_field == INFRA_RELEASE_REASON or _release_reason_field.startswith(
                INFRA_RELEASE_REASON + ":"
            )
        elif _werr_result and (
            _werr_result == INFRA_RELEASE_REASON or _werr_result.startswith(INFRA_RELEASE_REASON + ":")
        ):
            # Stamp the canonical token form (2026-11-19 review round 2): a bare
            # ``infra_release`` worker_error is stored as the prefixed value so
            # the persisted reason matches the explicit release_reason path and
            # RESULT_REASON_KEYS consumers see one shape, not the raw string.
            release_reason = INFRA_RELEASE_REASON if _werr_result == INFRA_RELEASE_REASON else _werr_result
            infra_release = True

        # No brief review on a verify job (HIVE_VERIFY_INLINE_REVIEW): refused before anything is written, so the
        # reviewer's 4xx path marks the job handled and never retries it.
        if (
            str(job_kind or "").startswith("verify:")
            and not verify_inline_review_enabled()
            and _adds_brief_review(existing_result, req.result)
        ):
            raise HTTPException(
                409,
                "verify jobs carry no inline brief review (HIVE_VERIFY_INLINE_REVIEW=0); reviews stay in review children",
            )

        # Status precondition (2026-11-07): an annotating caller that echoes the
        # status it read names it as expected_status; a row that moved since
        # that read is refused instead of being written back to the old status.
        if req.expected_status is not None and old_status != req.expected_status:
            raise HTTPException(
                409,
                f"status_changed: expected status {req.expected_status!r}, row is now {old_status!r}; "
                "re-read the job before writing",
            )

        # Preserve reviewer-owned keys across a worker's result write. The hive
        # auto-reviewer appends hive_reviews to result, but a worker's later
        # result PATCH REPLACED the whole result column and silently dropped the
        # review (34 jobs lost their review this way; found 2026-10-16). Carry
        # the reviewer keys over when the incoming result does not supply them,
        # so a review is never clobbered.
        if isinstance(req.result, dict):
            _prev = existing_result
            if isinstance(_prev, str):
                try:
                    _prev = json.loads(_prev)
                except Exception:
                    _prev = None
            if isinstance(_prev, dict):
                for _rk in ("hive_reviews", "deepseek_reviews", "auto_review_job_id"):
                    if _prev.get(_rk) and not req.result.get(_rk):
                        req.result[_rk] = _prev[_rk]
            _reconcile_reviewer_record(job_id, req.result)

        # ---- SUBMITTER CANCELLATION (2026-10-25) -------------------------
        # A submitter could not cancel or supersede its OWN claimed job: the
        # claimant-only rule below answered 403 "job update requires claimed_by
        # to match the current claimant", so an orchestrator had to force-DELETE
        # the record and kill the worker process by hand.
        #
        # This grants exactly one field — status=cancelled with a reason — to
        # two callers besides the claimant:
        #   * the job's own submitter_urn;
        #   * an agent carrying the explicit `orchestrator` capability
        #     (a human operator / triage authority acting across jobs).
        # Everything else stays claimant-only: the block below is scoped to
        # `submitted_cancel`, and any non-status field the caller also sent is
        # rejected rather than silently applied.
        submitted_cancel = req.status == "cancelled" and req.claimed_by is None
        cancel_actor = None
        cancel_reason = None
        cancel_authorized_by = None
        if submitted_cancel:
            if old_claimed_by is None and old_status not in {"queued", "offered", "claimed", "running", "needs-review"}:
                # Nobody is holding it and it is not waiting to be claimed: there is no claim to
                # override, and the terminal-state rules below must not be bypassed by a caller
                # who omits claimed_by. An orphaned claimed/running row must also
                # remain cancellable by an authorized actor. A queued/offered or needs-review row whose work
                # has been superseded, is cancellable by its submitter or
                # an orchestrator (2026-11-13: a wrong brief had to run to completion), through
                # the same authorization and field allowlist as a claimed row.
                raise HTTPException(
                    403,
                    "cancelling an unclaimed job requires claimed_by to match the current claimant "
                    "or its current status",
                )
            # ALLOWLIST, not a denylist. The elevation is exactly
            # {status, reason, cancel_actor}; every other field the caller
            # supplied is refused. A denylist silently let through fields the
            # author forgot to enumerate (priority, repo, head_branch,
            # base_branch, deadline, depends_on, ...), so a non-claimant could
            # mutate routing/identity under the guise of a cancel.
            _CANCEL_ALLOWED_FIELDS = frozenset({"status", "reason", "cancel_actor", "expected_status"})
            # `result` is normalized by an unconditional assignment at line ~876,
            # which adds it to fields_set whether or not the caller sent it.
            # Trust the capture taken BEFORE that (original_result_was_set).
            _supplied = set(req.model_fields_set) - {"result"}
            if original_result_was_set:
                _supplied.add("result")
            _extra_fields = sorted(_supplied - _CANCEL_ALLOWED_FIELDS)
            if _extra_fields:
                raise HTTPException(
                    403,
                    "a submitter/orchestrator cancel may set only status, reason and cancel_actor "
                    "(a cancellation note belongs in reason; a result is the claimant's to write); "
                    f"refusing to also update {_extra_fields}",
                )
            # The actor is the caller-declared principal, but it is only an
            # IDENTITY CLAIM: it must match the job's own submitter_urn, or the
            # agent row for that urn must carry the orchestrator capability.
            # Request-body fields can never widen that -- `submitter_urn` on the
            # PATCH is deliberately NOT consulted (a caller cannot become the
            # submitter by writing the field), and an unknown urn has no row,
            # so it can never be orchestrator-capable.
            cancel_actor = (req.cancel_actor or "").strip() or None
            cancel_reason = (req.reason or "").strip() or None
            if not cancel_actor:
                raise HTTPException(
                    403,
                    "cancel requires claimed_by to match the current claimant, or cancel_actor naming "
                    "the job's submitter_urn, or an agent registered with the 'orchestrator' capability",
                )
            is_own_submitter = isinstance(job_submitter, str) and bool(job_submitter) and cancel_actor == job_submitter
            # Reuse the OPEN transaction: a second connection here would take a
            # second SQLite write lock (deadlock risk) or a second pooled
            # Db2/Oracle connection per cancel.
            is_orchestrator = (not is_own_submitter) and await _has_orchestrator_capability(cancel_actor, tx)
            if not (is_own_submitter or is_orchestrator):
                raise HTTPException(
                    403,
                    "cancel requires claimed_by to match the current claimant, or the job's "
                    "submitter_urn, or an agent with the 'orchestrator' capability; "
                    f"actor={cancel_actor!r} submitter={job_submitter!r} claimant={old_claimed_by!r}",
                )
            cancel_authorized_by = "submitter" if is_own_submitter else "orchestrator-capability"

        if req.status not in STATUS_TRANSITIONS.get(old_status, set()):
            raise HTTPException(409, f"invalid status transition {old_status!r} -> {req.status!r}")

        if (
            old_status in TERMINAL_JOB_STATUSES
            and req.status != old_status
            and not (old_status in {"done", "failed"} and req.status == "cancelled")
        ):  # retire fake/dup completions and superseded failures
            raise HTTPException(409, f"terminal job status {old_status!r} cannot be reopened by PATCH")

        if old_status in {"queued", "offered"} and req.status in {"claimed", "running"}:
            raise HTTPException(
                409,
                "claim bypass rejected: use POST /v1/jobs/next or POST /v1/jobs/{job_id}/claim "
                "so agent registration, capabilities, dependencies, and cost tier are checked",
            )

        release_to_queue = req.status == "queued" and old_status in {"claimed", "running", "offered"}
        if req.status == "queued" and old_status in {"claimed", "running", "offered"}:
            if not old_claimed_by:
                raise HTTPException(409, "cannot release a job with no current claimant")
            if not claimed_by_was_set or req.claimed_by != old_claimed_by:
                raise HTTPException(403, "release to queued requires claimed_by to match the current claimant")

        if claimed_by_was_set and req.claimed_by is None:
            raise HTTPException(422, "claimed_by=null is not accepted; provide the current claimant urn")

        if claimed_by_was_set and req.claimed_by is not None and old_claimed_by and req.claimed_by != old_claimed_by:
            raise HTTPException(
                403,
                f"claimed_by overwrite rejected: current={old_claimed_by!r} requested={req.claimed_by!r}",
            )

        # DEFECT 2026-10-25: this was the wall that made a submitter unable to
        # cancel its own claimed job ("job update requires claimed_by to match
        # the current claimant"), forcing a manual force-DELETE + worker kill.
        # A `submitted_cancel` -- already authorized above against the job's
        # submitter_urn or a registered orchestrator capability, and already
        # restricted to status/reason/cancel_actor -- is the ONE case that may
        # pass without matching the claimant. Everything else still must.
        if (
            old_claimed_by
            and req.status in {"claimed", "running", "done", "failed", "cancelled"}
            and not submitted_cancel
            and (not claimed_by_was_set or req.claimed_by != old_claimed_by)
        ):
            raise HTTPException(403, "job update requires claimed_by to match the current claimant")

        placement_release = release_to_queue and host_release(release_reason)

        effective_claimed_by = None if release_to_queue else (req.claimed_by or old_claimed_by)
        if req.status in {"claimed", "running"} and not effective_claimed_by:
            raise HTTPException(422, f"status={req.status!r} requires an existing or explicit claimed_by")

        # 2026-10-27: the deployed worker's delivery-integrity check counts the
        # branch a read-only job's workspace was CHECKED OUT on as a delivery,
        # so a review that produced no commits died as
        # delivery_integrity_check_failed ("delivery landed on default branch
        # 'master'") even though it pushed nothing. Within one hour that filled
        # triage with review: rows. The tracked worker copy is fixed, but hosts
        # still running the older worker must not keep killing read-only work, so
        # normalize the exact contradiction here: read-only kind, failed, no
        # commits, no push, and default-branch as the ONLY complaint.
        if req.status == "failed" and is_readonly_prefix_kind(job_kind):
            _r = req.result or {}
            _errs = _r.get("delivery_integrity_errors") or []
            _only_default_branch = bool(_errs) and all(
                str(e).startswith("delivery landed on default branch") for e in _errs
            )
            _push = (_r.get("codex_delivery") or {}).get("push") or {}
            _no_artifact = not (_r.get("commits") or []) and (_push.get("status") != "pushed")
            if _r.get("failure_reason") == "delivery_integrity_check_failed" and _only_default_branch and _no_artifact:
                log.warning(
                    "job %s: normalizing a read-only delivery_integrity false positive (%s) to done",
                    job_id,
                    "; ".join(str(e) for e in _errs),
                )
                req.status = "done"
                req.result = {
                    **_r,
                    "failure_reason": None,
                    "delivery_normalized": "readonly-no-artifact-default-branch",
                }
                patch_payload["status"] = "done"
                patch_payload["result"] = req.result

        commit_required = kind_requires_commit(job_kind, job_repo)
        if req.status == "done" and commit_required:
            # A read-only kind (READONLY_KINDS) proves completion with its
            # verdict/deliverable, or with a git proof when it did commit.
            # Everything else still needs the full commit-evidence gate.
            # In delivery-gate ENFORCE a status-only close of a row whose STORED
            # result passed the gate is proven by that stored result (and nothing
            # is rewritten). With the gate off or in warn this is unchanged.
            proof = req.result or _dg_stored_proof or {}
            ok = (
                valid_readonly_completion_proof(job_kind, proof)
                if is_readonly_prefix_kind(job_kind)
                else valid_completion_proof(proof)
            )
            if not ok:
                req.status = "needs-review"
                completion_rejected = True
                req.result = {**proof, "failure_reason": "completion_evidence_missing"}
                patch_payload["status"] = req.status
                patch_payload["result"] = req.result

        # Infrastructure attempts retain evidence and never become work failures.
        # Exhaustion parks the row visibly without bypassing the submitter budget.
        infra_class = infrastructure_failure(req.result) if req.status == "failed" else None
        # What the placer's post-commit outcome call needs: this transaction
        # must be closed before the control-plane store is opened (below).
        _placer_outcome = {
            "claimed_by": old_claimed_by,
            "status": req.status,
            "host_fault": bool(infra_class),
            "result": req.result,
        }
        _placer_host_fault = bool(infra_class)
        if infra_class and old_status in {"claimed", "running"}:
            req.result = {
                **(req.result or {}),
                "failure_class": infra_class,
                "last_failed_claimant": old_claimed_by,
                "infrastructure_parked": retry_count >= max_retries,
                "parked_at": now if retry_count >= max_retries else None,
            }
            req.status = "queued"
            release_to_queue = True
            patch_payload["status"] = "queued"
            patch_payload["result"] = req.result
            _placer_outcome["status"] = req.status
            _placer_outcome["result"] = req.result

        # EVERY ABORT CARRIES A REASON (operator 2026-11-09 21:20Z). A
        # transition into cancelled/failed/dead-letter without one is refused,
        # and the reason and actor are stamped into result.close_reason so the
        # work-item ledger can show WHY an item is aborted. The reason is the
        # PATCH reason=, else a close_reason already on the result, else one of
        # the row's own reason fields (the same set _reason_prefix_key reads:
        # failure_reason / last_decline_reason / error / note). dead-letter is
        # set internally (thrash guard, with its own note) but is covered
        # defensively here.
        if req.status in {"cancelled", "failed", "dead-letter"} and req.status != old_status:
            _res = req.result if isinstance(req.result, dict) else {}
            _close = _res.get("close_reason")
            _reason = (
                str(req.reason or "").strip()
                or (str(_close.get("reason") or "") if isinstance(_close, dict) else str(_close or "")).strip()
                or str(_res.get("failure_reason") or "").strip()
                or str(_res.get("last_decline_reason") or "").strip()
                or str(_res.get("error") or "").strip()
                or str(_res.get("note") or "").strip()
            )
            if not _reason:
                raise HTTPException(
                    422,
                    f"abort_requires_reason: status={req.status!r} needs a reason "
                    "(PATCH reason= or any result reason field: close_reason.reason, "
                    "failure_reason, last_decline_reason, error, note)",
                )
            if not (isinstance(_close, dict) and str(_close.get("reason") or "").strip()):
                _actor = cancel_actor if submitted_cancel else (req.claimed_by or old_claimed_by or job_submitter)
                _stamp = {"reason": _reason, "actor": _actor, "at": now}
                if isinstance(req.result, dict):
                    req.result = {**req.result, "close_reason": _stamp}
                else:
                    _prev = existing_result
                    if isinstance(_prev, str):
                        try:
                            _prev = json.loads(_prev)
                        except Exception:
                            _prev = None
                    req.result = {**(_prev if isinstance(_prev, dict) else {}), "close_reason": _stamp}
                patch_payload["result"] = req.result

        # Build the SET map for the CAS UPDATE (column names are code-side).
        sets: dict = {"status": req.status, "last_update_at": now}
        # ``ended_at`` is when the job ENDED: a later write that keeps the same terminal status (a reviewer
        # annotation, a worker's patch retry) must not move it (2026-11-07: verify rows read 5 h long because the
        # hive-reviewer's PATCH landed hours after the run and re-stamped it).
        if req.status in TERMINAL_JOB_STATUSES and req.status != old_status:
            sets["ended_at"] = now
        if req.result is not None:
            sets["result"] = json.dumps(req.result)
        if release_to_queue:
            sets.update(
                {
                    "claimed_by": None,
                    "claimed_at": None,
                    "claimed_runtime": None,
                    "claimed_model": None,
                    "claimed_provider": None,
                    "claimed_cost_tier": None,
                    "ended_at": None,
                }
            )
            # WHY the job left a worker, inside the row's own result JSON
            # (2026-10-27). Backend-neutral on purpose: PANTHEON/HIVE run on
            # Oracle in production, where adding columns to the shared SELECT
            # means a DDL migration on the live DB; result is already returned
            # by GET, so the row explains itself with no schema change. The
            # stamped value is the reason this transaction detected, including
            # the explicit PATCH ``release_reason`` field or the legacy
            # result-worker_error token (2026-11-19 review round 1: the reason
            # must be persisted, not only logged).
            _res = dict(req.result) if isinstance(req.result, dict) else {}
            if release_reason:
                _res["last_release_reason"] = release_reason
            _res["last_release_at"] = now
            _res["last_released_by"] = old_claimed_by
            from hive.core import paid_review

            parks = paid_review.recent_parks(_result_as_dict(existing_result) or {}, now)
            budget_park = (
                paid_review.admission_enabled()
                and job_kind.startswith("review:")
                and release_reason == "infra_release:awaiting budget reservation"
                and (prov, mod) in paid_review.BY_CLAIM
            )
            if budget_park:
                parks[mod] = now
            _res.pop("budget_review_parks", None)
            if parks:
                _res["budget_review_parks"] = parks
            sets["result"] = json.dumps(_res)
            # Placement holds apply to the releasing host. Other workers can
            # take the job immediately. Ordinary declines retain job backoff.
            sets["retry_backoff_until"] = None
            if not placement_release:
                import random as _rnd

                exponent = min(int(retry_count or 0) + 1, 6)
                delay = min(5.0 * 2**exponent, 300.0) * (1.0 + _rnd.uniform(-0.2, 0.2))
                sets["retry_backoff_until"] = now + delay
            if budget_park:
                sets["retry_backoff_until"] = now + paid_review.BUDGET_RECHECK_SECONDS
            # BUDGET-PRESERVING RELEASE (2026-11-19): an explicit infra_release
            # is an infrastructure skip (host paused, ladder full, daemon
            # preflight failed), not a failed attempt. The write pins
            # ``retry_count`` to the value observed in this transaction -- the
            # same value ``patch_job_status`` would otherwise leave alone --
            # so an infra release can never spend, and can never corrupt, the
            # submitter budget. A job bounced repeatedly for infrastructure
            # reasons keeps its full budget for real failures and expiry. The
            # write is column-only: no dialect-specific SQL, no schema change,
            # identical on sqlite/postgres/mysql/oracle/db2. A caller that
            # sends no reason never reaches this branch.
            if infra_release:
                # Pin to the row's own counter (unpacked above from
                # ``job_update_context``; the row was found or we 404'd, so it
                # is always bound here). Never use an ``or 0`` fallback: on any
                # path where the value were missing, forcing 0 would silently
                # destroy a seeded budget instead of preserving it.
                sets["retry_count"] = int(retry_count)
                log.info(
                    "job %s: infra_release (%s) — budget preserved, retry_count stays %d",
                    job_id,
                    release_reason,
                    int(retry_count or 0),
                )
        if req.status in {"claimed", "running"}:
            sets["claim_lease_expires_at"] = now + CLAIM_LEASE_SECONDS
        if req.status in TERMINAL_JOB_STATUSES or req.status in {"queued", "needs-review"}:
            # needs-review is a quarantine stop: the worker is done, so its lease
            # must not stay live (a stale lease makes the job look claimed).
            sets["claim_lease_expires_at"] = None
        if result_mnemos_was_set:
            sets["result_mnemos_id"] = req.result_mnemos_id

        # ---- model provenance (2026-10-16) --------------------------------
        # The worker reports the model it ACTUALLY ran (attempt start + lease
        # renewal, plus the terminal write). Rules:
        #   * only on a claimed/running or terminal done/failed write, and never
        #     on a release-to-queued (that path clears the provenance columns);
        #   * only for the CURRENT claimant -- there must BE a current claimant
        #     and the caller must present that exact urn. An unclaimed job has
        #     no claimant, so nobody may stamp provenance onto it;
        #   * never with None/blank: an absent value leaves the column untouched.
        if not release_to_queue and req.status in {"claimed", "running", "done", "failed"}:
            prov_sets = {
                "claimed_model": req.claimed_model,
                "claimed_provider": req.claimed_provider,
                "claimed_runtime": req.claimed_runtime,
                "claimed_cost_tier": req.claimed_cost_tier,
            }
            prov_sets = {col: val.strip() for col, val in prov_sets.items() if isinstance(val, str) and val.strip()}
            if req.status == "done":
                author = _result_model_author(req.result)
                if author and "claimed_model" not in prov_sets:
                    prov_sets["claimed_model"] = author
            if prov_sets:
                # Positive, strict claimant match (no truthiness shortcuts).
                is_current_claimant = (
                    isinstance(old_claimed_by, str) and old_claimed_by != "" and req.claimed_by == old_claimed_by
                )
                if not is_current_claimant:
                    raise HTTPException(
                        403,
                        "provenance update requires claimed_by to match the current claimant",
                    )
                sets.update(prov_sets)

        pricing_result = decode_result(sets.get("result"))
        previous_result = decode_result(existing_result)
        previous_cost = previous_result.get("cost_estimate")
        if req.tokens_cached is not None:
            pricing_result["tokens_cached"] = req.tokens_cached
        effective_provider = sets.get("claimed_provider", prov)
        new_usage = req.tokens_in is not None or req.tokens_out is not None or has_usage(pricing_result)
        if not release_to_queue and (
            new_usage
            or (
                previous_cost is None
                and effective_provider
                and req.status in {"done", "failed"}
                and old_status not in TERMINAL_JOB_STATUSES
            )
        ):
            if "result" not in sets:
                retained = previous_result
                if new_usage:
                    retained = {k: v for k, v in previous_result.items() if k not in USAGE_FIELDS}
                    if type(retained.get("cache_hit")) is int:
                        retained.pop("cache_hit")
                pricing_result = {**retained, **pricing_result}
            estimate = estimate_job_cost(
                effective_provider,
                sets.get("claimed_model", mod),
                req.tokens_in,
                req.tokens_out,
                pricing_result,
            )
            cost_estimate = estimate.usd
            suspect_cost_tokens = estimate.suspect_tokens
            pricing_result["cost_estimate"] = estimate.evidence()
            sets["estimated_cost_usd"] = cost_estimate
            if (
                req.tokens_in is not None
                or req.tokens_out is not None
                or (new_usage and {"tokens_in", "tokens_out", "tokens_total"}.intersection(pricing_result))
            ):
                for field, value in (("tokens_in", req.tokens_in), ("tokens_out", req.tokens_out)):
                    # Keep oversized reports in JSON so integer columns can
                    # still accept the patch on every backend.
                    if value is not None and not -(2**31) <= value < 2**31:
                        pricing_result[field] = value
                        value = None
                    if value is not None:
                        sets[field] = value
            sets["result"] = json.dumps(pricing_result)
        elif "result" in sets and not release_to_queue and previous_cost is not None:
            # An annotation can replace result JSON even if it reports no new usage.
            pricing_result.update({k: v for k, v in previous_result.items() if k in USAGE_FIELDS})
            if type(previous_result.get("cache_hit")) is int:
                pricing_result["cache_hit"] = previous_result["cache_hit"]
            pricing_result["cost_estimate"] = previous_cost
            sets["result"] = json.dumps(pricing_result)

        # Routing re-assignment: only allowed for non-terminal, non-claimed jobs.
        if field_was_set(req, "eligible_kinds") and req.eligible_kinds is not None:
            if old_status not in {"queued", "offered"}:
                raise HTTPException(
                    409, f"eligible_kinds can only be updated on queued/offered jobs, not {old_status!r}"
                )
            sets["eligible_kinds"] = json.dumps(req.eligible_kinds)
        if field_was_set(req, "eligible_hosts") and req.eligible_hosts is not None:
            if old_status not in {"queued", "offered"}:
                raise HTTPException(
                    409, f"eligible_hosts can only be updated on queued/offered jobs, not {old_status!r}"
                )
            sets["eligible_hosts"] = json.dumps(req.eligible_hosts)

        route_changed = (
            old_status in {"claimed", "running"}
            and renews_claim
            and (sets.get("claimed_model", mod), sets.get("claimed_provider", prov)) != (mod, prov)
        )
        if renews_claim and not await provider_slots.can_renew_job(hive_repo(), tx, job_id, mod, prov):
            raise HTTPException(409, "Provider slot claim lease has expired")

        # Thrash fix: compare-and-set on the observed status -- and, when the
        # caller names the result it decided on, on the result too (doctor
        # autonomy 2026-11-02: an annotation must never overwrite a newer
        # review decision written between the caller's read and this write).
        if req.expected_result_fields is not None:
            _raw = existing_result if isinstance(existing_result, (str, type(None))) else json.dumps(existing_result)
            try:
                _seen = json.loads(_raw) if _raw else {}
            except ValueError:
                _seen = None
            if not isinstance(_seen, dict) or any(_seen.get(_k) != _v for _k, _v in req.expected_result_fields.items()):
                raise HTTPException(409, f"job {job_id} result changed concurrently; retry")
            _cas = await hive_repo().patch_job_result_cas(
                tx, job_id, sets=sets, expected_status=old_status, expected_result=_raw
            )
            if _cas == 0:
                raise HTTPException(409, f"job {job_id} result changed concurrently; retry")
        elif await hive_repo().patch_job_status(tx, job_id, sets=sets, expected_status=old_status) == 0:
            raise HTTPException(409, f"job {job_id} status changed concurrently (expected {old_status!r}); retry")

        if old_status in {"claimed", "running"}:
            if renews_claim:
                if route_changed:
                    await provider_slots.reconcile_job_route(
                        hive_repo(), tx, job_id, sets.get("claimed_model", mod), sets.get("claimed_provider", prov), now
                    )
                await provider_slots.sync_job_patch(tx, job_id, now, expires=sets["claim_lease_expires_at"])
            else:
                await provider_slots.sync_job_patch(tx, job_id, now)
        if (
            req.status in {"done", "failed", "needs-review", "cancelled", "failed_completion"}
            and old_status in {"claimed", "running"}
            and req.claimed_by == old_claimed_by
            and isinstance(req.result, dict)
        ):
            # The capture must price the run with the model this update is
            # actually about, not an implicit fallback to the pre-read row.
            # ``sets`` only carries ``claimed_model`` when this PATCH updates
            # provenance (or clears it on release); resolving it from the
            # request -- then the result-reported author, then the pre-read
            # row -- is the same precedence as the provenance block above.
            capture_model = req.claimed_model or _result_model_author(req.result) or mod
            if not isinstance(capture_model, str) or not capture_model:
                capture_model = None
            await spend.capture_codex_result(
                tx,
                job_id=job_id,
                claimant=old_claimed_by,
                model=capture_model,
                result=req.result,
                now=now,
            )
        if not release_to_queue and ("estimated_cost_usd" in sets or req.status in TERMINAL_JOB_STATUSES):
            attributed_estimate = await spend.sync_job_estimate(tx, job_id)

        # Optional real-failure release counting.
        # (audit BLOCKING-1) ``no_repo_mapping`` is deployment-dependent, so it
        # counts only when this job's repo is genuinely absent from the bus
        # catalog; a catalog-present repo means a STALE WORKER, not a dead job.
        decline_threshold = MAX_DECLINE_REQUEUES
        if decline_reason is not None:
            # Classification (not a threshold decision): should this reason be
            # counted at all? no_repo_mapping on a CATALOG-PRESENT repo is a
            # stale worker, so it is dropped here and the job simply requeues.
            if not is_unresolvable_release(decline_reason, job_repo=job_repo):
                decline_reason = None
            elif decline_reason == "no_repo_mapping" or decline_reason.startswith("no_repo_mapping:"):
                # Genuinely absent repo: count, but on a larger budget.
                decline_threshold = NO_REPO_MAPPING_DECLINE_BUDGET
        if decline_reason is not None and release_to_queue:
            new_decline_count = (decline_count or 0) + 1
            if new_decline_count >= decline_threshold:
                dl_result = {
                    "dead_letter": True,
                    "decline_count": new_decline_count,
                    "last_decline_reason": decline_reason,
                    "note": f"dead_letter:thrash_guard:max_decline_requeues_exceeded after {new_decline_count} declines",
                    "last_decline_result": req.result,
                }
                rc_dl = await hive_repo().patch_job_status(
                    tx,
                    job_id,
                    sets={
                        "status": "dead-letter",
                        "decline_count": new_decline_count,
                        "ended_at": now,
                        "claim_lease_expires_at": None,
                        "result": json.dumps(dl_result),
                    },
                    expected_status="queued",
                )
                dead_lettered = rc_dl >= 1
            else:
                await hive_repo().patch_job_status(
                    tx, job_id, sets={"decline_count": new_decline_count}, expected_status="queued"
                )

        # Roll MTD spend onto claimer (subscription throttle requires this).
        if cost_estimate and cost_estimate > 0 and effective_claimed_by:
            await hive_repo().agent_spend_add(tx, urn=effective_claimed_by, delta=cost_estimate)

        # On failed: auto-retry if under max_retries (exponential backoff).
        retried = False
        review_child = str(job_kind or "").startswith(("review:", "verify:"))
        # Cancelled reviews produce no verdict and spend none of the head's infrastructure budget.
        if review_child and req.status in {"failed", "needs-review", "done"}:
            await review_intent.observe_failure(tx, job_id, int(retry_count or 0) + 1, req.result)
        if (
            req.status == "failed"
            and retry_policy.auto_retry_allowed(
                {
                    "status": "failed",
                    "kind": job_kind,
                    "retry_count": retry_count,
                    "max_retries": max_retries,
                    "result": req.result,
                }
            )
            and not (review_child and await review_intent.requeue_refusal(tx, job_id))
        ):
            backoff = 30.0 * (2**retry_count)
            next_at = time.time() + backoff
            await hive_repo().patch_job_status(
                tx,
                job_id,
                sets={
                    "status": "queued",
                    "retry_count": SqlExpr("retry_count+1"),
                    "retry_backoff_until": next_at,
                    "claimed_by": None,
                    "claimed_at": None,
                    "claimed_runtime": None,
                    "claimed_model": None,
                    "claimed_provider": None,
                    "claimed_cost_tier": None,
                    "ended_at": None,
                    "result": json.dumps(req.result) if req.result is not None else None,
                    "tokens_in": None,
                    "tokens_out": None,
                    "estimated_cost_usd": None,
                    "claim_lease_expires_at": None,
                },
            )
            retried = True

        # A finished review is reconciled HERE, before anything below can commit this transaction. The stats and cache
        # helpers commit the caller's tx (sqlite ``upsert_worker_kind_stats`` / ``cache_store``): with the reconcile after
        # them the done status was already durable when the engine gate's check was recorded on the review child, so a
        # failure there left a done child with no check that the control plane counted (lane B, 2026-11-14). Here the
        # gate check, the done status and the parent's evidence commit together or not at all. The gate's tally and
        # decision-log lines are file writes: they run after the commit (``run_after_commit``).
        gate_tally: list = []
        if not retried and req.status == "done":
            await reconcile_review_parent(
                tx, hive_repo(), job_id, now=now, emit_event=emit_event, after_commit=gate_tally
            )

        # On done/failed/cancelled: roll per-worker per-kind stats (capability scoring).
        if req.status in TERMINAL_JOB_STATUSES and old_status not in TERMINAL_JOB_STATUSES:
            jrow = await hive_repo().job_stats_context(tx, job_id)
            if jrow:
                (
                    kind_j,
                    desc_j,
                    mtier,
                    reqcaps_json,
                    mdl_j,
                    prov_j,
                    claimed_by_j,
                    result_j,
                    started_j,
                ) = jrow
                try:
                    _rd = json.loads(result_j) if result_j else (req.result or {})
                except Exception:
                    _rd = req.result or {}
                if not isinstance(_rd, dict):
                    _rd = {}
                rt_in = _safe_nonneg_int(req.tokens_in if req.tokens_in is not None else _rd.get("tokens_in"))
                rt_out = _safe_nonneg_int(req.tokens_out if req.tokens_out is not None else _rd.get("tokens_out"))
                rt_reason = _safe_nonneg_int(_rd.get("tokens_reasoning"))
                if rt_in == 0 and rt_out == 0 and _rd.get("tokens_total"):
                    rt_out = _safe_nonneg_int(_rd.get("tokens_total"))
                eff_model = _safe_str(_rd.get("gateway_model") or mdl_j)
                eff_prov = _safe_str(_rd.get("gateway_provider") or prov_j)
                if suspect_cost_tokens:
                    rt_in = rt_out = rt_reason = 0
                job_cost = cost_estimate or 0.0
                if claimed_by_j and kind_j:
                    worker_key = stable_worker_id(claimed_by_j)
                    duration = (time.time() - (started_j or time.time())) if started_j else 0
                    col = {"done": "success_count", "failed": "fail_count", "cancelled": "cancelled_count"}[req.status]
                    await hive_repo().upsert_worker_kind_stats(
                        tx,
                        urn=worker_key,
                        kind=kind_j,
                        column=col,
                        tokens_in=rt_in,
                        tokens_out=rt_out,
                        cost_usd=job_cost or 0,
                        duration_sec=duration,
                        last_run=time.time(),
                    )
                    # Per-job cost ledger row. Best-effort: the savepoint keeps the
                    # shared transaction usable on Postgres when the insert fails (M3).
                    try:
                        async with hive_repo().savepoint(tx):
                            await hive_repo().usage_ledger_insert(
                                tx,
                                provider=eff_prov,
                                model=eff_model,
                                task_kind=kind_j,
                                tokens_in=rt_in,
                                tokens_out=rt_out,
                                tokens_reasoning=rt_reason,
                                est_cost_usd=job_cost or 0,
                                latency_ms=max(0, int(duration * 1000)),
                                outcome="ok" if req.status == "done" else "err",
                                caller_subsystem="hive",
                                tier=(mtier or "A").upper(),
                                session_id=claimed_by_j,
                                request_count=1,
                                subscription_amortized=1 if (eff_prov or "").lower() in SUBSCRIPTION_PROVIDERS else 0,
                                path_kind=str(_rd.get("via") or "worker"),
                            )
                    except Exception as _le:  # noqa: BLE001 - the ledger row is best-effort
                        log.warning("usage_ledger write skipped for %s: %s", job_id, _le)
                if req.status == "done":
                    ck = cache_key_for(kind_j, desc_j, (mtier or "A").upper(), json_list(reqcaps_json))
                    rdict = json.loads(result_j) if result_j else (req.result or {})
                    ec = (rdict or {}).get("exit_code")
                    _nr = bool((rdict or {}).get("needs_review")) or (rdict or {}).get("status") == "needs-review"
                    if (ec == 0 or ec is None) and not _nr:
                        await hive_repo().cache_store(
                            tx,
                            cache_key=ck,
                            source_job_id=job_id,
                            result_json=_cache_json(rdict),
                            result_mnemos_id=req.result_mnemos_id,
                            model=mdl_j or "unknown",
                            provider=prov_j or "unknown",
                            cached_at=time.time(),
                        )

        # AUDIT: a submitter/orchestrator cancel is recorded with WHO did it and
        # WHY, on the row's own transition. The claimant's own cancel keeps the
        # claimant as actor, so the audit trail never hides a forced stop.
        final_status = "dead-letter" if dead_lettered else ("queued" if retried else req.status)
        await hive_repo().insert_job_audit(
            tx,
            job_id=job_id,
            ts=now,
            actor_urn=(cancel_actor if submitted_cancel else (req.claimed_by or old_claimed_by)),
            old_status=old_status,
            new_status=final_status,
            old_claimed_by=old_claimed_by,
            new_claimed_by=None if release_to_queue else effective_claimed_by,
            patch_json=json.dumps(
                {
                    **patch_payload,
                    **(
                        {
                            "cancel": {
                                "actor": cancel_actor,
                                "reason": cancel_reason,
                                "authorized_by": cancel_authorized_by,
                                "claimant_observed": False,
                            }
                        }
                        if submitted_cancel
                        else {}
                    ),
                },
                default=str,
            ),
        )
        # DEPENDENCY RELEASE (incident 2026-10-27): a job entering a status its
        # dependents can never satisfy (failed / failed_completion / dead-letter
        # / cancelled) releases every queued/offered job that lists it in
        # depends_on, in the SAME transaction as this status write (before the
        # single commit below), so there is no window where the dep is terminal
        # and its dependents still believe it is pending. ``done`` is NOT in
        # DEP_DEAD_STATUSES: a completed dep satisfies its dependents the normal
        # way, and the edge is kept for provenance.
        #
        # The retried-failed case (status bounced back to queued, see above)
        # must NOT release: the dep is not dead, it is retrying — its
        # dependents stay blocked on it. The row's FINAL status in this
        # transaction decides (retried -> 'queued' -> no release; a job whose
        # retries are exhausted stays 'failed' -> release).
        if final_status in DEP_DEAD_STATUSES:
            await release_dependencies(tx, job_id, final_status, emit_event=emit_event)
        # Triage rows describe remediation, not code branches for review.
        if (
            not retried
            and req.status == "needs-review"
            and not str(job_kind or "").startswith("triage:")
            and legacy_review_dispatch_enabled()
        ):
            await dispatch_needs_review(
                tx,
                hive_repo(),
                job_id,
                now=now,
                emit_event=emit_event,
                reuse_inputs=reuse_inputs,
                after_commit=gate_tally,
            )
        if attributed_estimate is not None and not retried:
            cost_estimate = attributed_estimate.usd
        events = []
        if submitted_cancel:
            # The claimant learns of the stop from its next heartbeat/update:
            # the row is terminal, so its renewal PATCH gets a 409 and its
            # worker shuts down cleanly (hive_worker stops on 403/409). The
            # event makes that visible to dashboards in the meantime.
            events.append(
                (
                    "job.cancelled",
                    {
                        "id": job_id,
                        "actor": cancel_actor,
                        "reason": cancel_reason,
                        "authorized_by": cancel_authorized_by,
                        "submitter": job_submitter,
                        "previous_claimant": old_claimed_by,
                    },
                )
            )
        if retried:
            events.append(
                (
                    "job.retry",
                    {"id": job_id, "retry_count": retry_count + 1, "max_retries": max_retries},
                )
            )
        if dead_lettered:
            events.append(
                (
                    "job.dead-letter",
                    {
                        "id": job_id,
                        "claimed_by": req.claimed_by or old_claimed_by,
                        "last_decline_reason": decline_reason,
                        "decline_threshold": decline_threshold,
                    },
                )
            )
        else:
            events.append(
                (
                    f"job.{req.status}",
                    {
                        "id": job_id,
                        "claimed_by": req.claimed_by or old_claimed_by,
                        "tokens_in": req.tokens_in,
                        "tokens_out": req.tokens_out,
                        "estimated_cost_usd": cost_estimate,
                    },
                )
            )
        await commit_events(tx, events)
        if old_claimed_by:
            host = _placer_bus.host_from_urn(old_claimed_by) or old_claimed_by
            if placement_release:
                claim_hold.placement_backoff.fail(host)
                hold = claim_hold.ClaimHold()
                hold.add(ALL_RUNGS_FULL, release_reason)
                claim_hold.record(host, old_claimed_by, hold, now=now)
            elif req.status in {"done", "needs-review"}:
                claim_hold.placement_backoff.clear(host)

    # Committing releases row locks, but only exiting the connection context
    # returns the pooled slot. Deferred file-lock waits must retain neither.
    await run_after_commit(gate_tally)

    # Control-plane placer (rank 12): remember the host a failed job ran on so
    # the re-offer goes elsewhere; host faults feed the backoff ledger. Runs
    # AFTER the PATCH transaction committed -- ``failed_hosts`` lands on a fresh
    # bus connection and ``host_caps``/``decisions`` on the control-plane store
    # behind ``cp_scope`` -- so the two are never locked together, and a cp
    # store failure only degrades the record. No-op while the mode is off.
    if _placer_mode() != "off" and (_placer_outcome["status"] in {"failed", "done"} or _placer_host_fault):
        try:
            async with hive_repo().connection() as _outcome_tx:
                await _placer_bus.record_outcome(
                    _outcome_tx,
                    job_id=job_id,
                    now=now,
                    **_placer_outcome,
                )
                await _outcome_tx.commit()
        except Exception as _placer_exc:  # noqa: BLE001 - never fail a landed PATCH
            print(f"placer outcome skipped for {job_id}: {_placer_exc}", flush=True)

    if completion_rejected:
        return JSONResponse(
            status_code=409,
            content={"ok": False, "status": "needs-review", "reason": "completion_evidence_missing"},
        )
    if delivery_rejected:
        return JSONResponse(
            status_code=409,
            content={"ok": False, "status": req.status, "reason": delivery_rejected},
        )
    return {"ok": True, "ts": now, "estimated_cost_usd": cost_estimate, "dead_lettered": dead_lettered}


@router.post("/v1/jobs/{job_id}/auto-retry")
async def auto_retry_job(job_id: str):
    """Recheck stored retry policy under a row lock before consuming a retry."""
    async with hive_repo().connection() as tx:
        row = await hive_repo().job_retry_context(tx, job_id)
        if row is None:
            raise HTTPException(404, "job not found")
        status, kind, max_retries, retry_count, raw_result = row
        try:
            result = json.loads(raw_result) if raw_result else None
        except (ValueError, TypeError):
            result = None
        job = {
            "status": status,
            "kind": kind,
            "max_retries": max_retries,
            "retry_count": retry_count,
            "result": result,
        }
        if not retry_policy.auto_retry_allowed(job):
            raise HTTPException(409, "job is not eligible for automatic retry")
        if str(kind).startswith(("review:", "verify:")):
            refusal = await review_intent.requeue_refusal(tx, job_id)
            if refusal:
                await tx.commit()
                raise HTTPException(
                    409,
                    refusal if refusal in review_intent.GATE_STATES | {review_intent.EXHAUSTED} else "review_exists",
                )
        # Compare-and-set on the status and retry_count just read: on a backend
        # whose pre-read takes no row lock, a concurrent retry that already spent
        # this attempt loses here instead of spending it twice (audit 2026-11-11, M4).
        changed = await hive_repo().patch_job_status(
            tx,
            job_id,
            sets={
                "status": "queued",
                "retry_count": SqlExpr("retry_count+1"),
                "claimed_by": None,
                "claimed_at": None,
                "claimed_runtime": None,
                "claimed_model": None,
                "claimed_provider": None,
                "claimed_cost_tier": None,
                "claim_lease_expires_at": None,
                "ended_at": None,
                "retry_backoff_until": None,
            },
            expected_status=status,
            expected_retry_count=int(retry_count or 0),
        )
        if changed != 1:
            raise HTTPException(409, "job changed concurrently; retry")
        await tx.commit()
    return {"ok": True, "id": job_id, "retry_count": retry_count + 1}


@router.get("/v1/plan-lane")
async def get_plan_lane(provider: Literal["alibaba-plan", "mimo-plan"] = "alibaba-plan"):
    """Read live provider slot occupancy and legacy host lease status."""
    return await plan_lane.status(hive_repo(), provider=provider)


@router.post("/v1/jobs/{job_id}/claim")
async def claim_job(job_id: str, by: str):
    """Targeted single-job claim with the same eligibility checks as /v1/jobs/next."""
    # HOST_DENYLIST was enforced on /v1/jobs/next but NOT here historically, so a
    # denylisted host could take work by skipping the dequeue path entirely.
    _hp = by.split(":")
    _host = (_hp[3] if len(_hp) > 3 else "").lower()
    if _host in HOST_DENYLIST:
        raise HTTPException(403, f"host {_host} is in HIVE_HOST_DENYLIST")
    if headers := _placement_hold_headers(_host or by):
        raise HTTPException(429, ALL_RUNGS_FULL, headers=headers)
    legacy_plan_hosts = plan_lane.legacy_hosts_enabled()
    lane_ready = await plan_lane.tick(hive_repo())
    now = time.time()
    pool_engines = await _live_gpu_pool_engines()
    async with hive_repo().connection() as tx:
        agent_row = await hive_repo().agent_claim_context(tx, by)
        if not agent_row:
            raise HTTPException(409, f"claim failed: agent not registered: {by}")
        (
            agent_kind,
            caps_json,
            a_runtime,
            a_model,
            a_provider,
            a_tier,
            a_auth,
            a_cap,
            a_used,
            agent_status,
            _agent_load,
        ) = agent_row
        if agent_status not in ACTIVE_AGENT_STATUSES:
            raise HTTPException(409, f"claim failed: agent status is {agent_status!r}, not online/idle: {by}")
        agent_caps = set(json.loads(caps_json)) if caps_json else set()
        eligible_aliases = agent_kind_aliases(agent_kind, a_runtime)
        a_tier = (a_tier or "C").upper()
        if a_tier not in COST_TIERS:
            a_tier = "C"
        a_auth = (a_auth or "unknown").lower()
        sub_throttled = a_auth == "subscription" and a_cap and a_used and a_used >= THROTTLE_HEADROOM * a_cap

        job_row = await hive_repo().job_claim_context(tx, job_id)
        if not job_row:
            raise HTTPException(404, f"job not found: {job_id}")
        (
            j_status,
            j_kind,
            j_caps_json,
            j_kinds_json,
            j_hosts_json,
            j_max_tier,
            j_pref_providers,
            j_pref_models,
            j_deps_json,
            j_retry_backoff_until,
            j_started_at,
        ) = job_row

        urn_parts = by.split(":")
        agent_host = (urn_parts[3] if len(urn_parts) > 3 else "").lower()

        if j_status not in ("queued", "offered"):
            raise HTTPException(409, f"job already in status={j_status!r}; cannot claim")
        if j_retry_backoff_until is not None and j_retry_backoff_until > now:
            raise HTTPException(409, f"job is in retry backoff until {j_retry_backoff_until} (now={now})")

        # PRE-READ GATE (2026-10-25): fail CLOSED on any non-empty depends_on
        # whose entries are not all done — including malformed JSON, non-string
        # entries, and references to unknown job ids (a dep that does not exist
        # can never reach done, so completed_job_ids simply never lists it and
        # the job stays blocked). The in-transaction re-check in claim_job
        # repeats the SAME evaluation (_deps_all_done) under the write lock;
        # the pre-read exists so the caller gets a named 409 naming the
        # unsatisfied dep ids instead of the same refusal from inside the tx.
        # Dep-free jobs (the common case) cost nothing here: the column is read
        # in the context SELECT already, and NULL/empty means satisfied.
        if j_deps_json:
            _parsed_deps = None
            try:
                _parsed_deps = json.loads(j_deps_json)
            except (TypeError, ValueError):
                _parsed_deps = None
            if not isinstance(_parsed_deps, list) or any(not isinstance(d, str) or not d.strip() for d in _parsed_deps):
                raise HTTPException(
                    409,
                    f"job has unsatisfied DAG dependencies: {job_id} "
                    "(depends_on must be a list of job-id strings; refusing to claim a job whose "
                    "dependency set cannot be evaluated)",
                )
            _missing = sorted({d.strip() for d in _parsed_deps})
            if _missing:
                _done = await hive_repo().completed_job_ids(tx, ids=_missing)
                _unsat = sorted(set(_missing) - _done)
                if _unsat:
                    raise HTTPException(
                        409,
                        f"job has unsatisfied DAG dependencies: {job_id} (not done: {_unsat})",
                    )

        agent = {
            "urn": by,
            "host": agent_host,
            "kind": agent_kind,
            "runtime": a_runtime,
            "model": a_model,
            "provider": a_provider,
            "cost_tier": a_tier,
            "capabilities": agent_caps,
            "eligible_aliases": eligible_aliases,
            "subscription_throttled": sub_throttled,
        }
        if elastic_slots.elastic_enabled():
            async with tx.execute("SELECT metadata FROM agents WHERE urn=?", (by,)) as _mcur:
                _mrow = await _mcur.fetchone()
            agent["slots"] = elastic_slots.slots_from_metadata(_mrow[0] if _mrow else None)
        job = {
            "id": job_id,
            "kind": j_kind,
            "required_capabilities": json_list(j_caps_json),
            "eligible_kinds": json_list(j_kinds_json),
            "eligible_hosts": json_list(j_hosts_json),
            "max_cost_tier": j_max_tier,
            "preferred_providers": json_list(j_pref_providers),
            "preferred_models": json_list(j_pref_models),
            "queued_at": j_started_at,
        }
        if not await _claim_health(tx, job_id, by):
            raise HTTPException(
                409, "infrastructure_hold: worker unavailable, previous failed host, or budget exhausted"
            )
        from hive.core.provider_manifest import claim_grant_reason

        if await claim_grant_reason(
            hive_repo(),
            tx,
            agent.get("host", ""),
            job["preferred_models"],
            provider=next(iter(job["preferred_providers"]), None),
        ):
            raise HTTPException(409, "grant_missing")
        selected_plan = plan_lane.plan_model(job["preferred_models"])
        plan_headers = {"X-Hive-Claim-Result": claim_hold.PLAN_LANE}
        if not lane_ready and selected_plan:
            raise HTTPException(409, "plan lane unavailable", headers=plan_headers)
        if str(j_kind or "").startswith("review:"):
            async with tx.execute("SELECT parent_job_id,description FROM jobs WHERE id=?", (job_id,)) as cur:
                parent, brief = await cur.fetchone()
            job.update(parent_job_id=parent, description=brief)
        eligible, reason = job_agent_eligible(job, agent)
        if not eligible:
            status = (
                422
                if reason.startswith("job max_cost_tier")
                else (429 if reason.startswith("subscription agent throttled") else 403)
            )
            raise HTTPException(status, reason)

        if selected_plan:
            a_model, a_provider = selected_plan, plan_lane.plan_provider(selected_plan)

        engine, _ = gpu_pool.claim_binding(pool_engines, job, model=a_model, provider=a_provider)
        if not selected_plan and engine is not None and engine.measured:
            engines, demand, split = await _locked_gpu_pool_read(tx, pool_engines, exclude_offer=job_id)
            verdict = gpu_pool.claim_verdict(
                engines,
                split,
                demand,
                job,
                claim_model=a_model,
                claim_provider=a_provider,
                family_of=review_queue.family_of,
                author_ok=_gpu_pool_author_ok,
                lane_b=_gpu_pool_lane_b,
                host=agent_host,
                allow_move=False,
            )
            if verdict is not None:
                if verdict.action == gpu_pool.FULL:
                    raise HTTPException(409, verdict.reason, headers={"X-Hive-Claim-Result": claim_hold.RESULT_POOL})
                a_model = verdict.model or a_model

        if headers := _placement_hold_headers(_host or by):
            raise HTTPException(429, ALL_RUNGS_FULL, headers=headers)
        try:
            rc = await hive_repo().claim_job(
                tx,
                job_id=job_id,
                agent_urn=by,
                now=now,
                lease_expires_at=now + CLAIM_LEASE_SECONDS,
                runtime=a_runtime,
                model=a_model,
                provider=a_provider,
                cost_tier=a_tier,
            )
        except DependencyNotReady as exc:
            raise HTTPException(409, str(exc)) from exc
        if (
            rc == 0
            and selected_plan
            and not legacy_plan_hosts
            and not await provider_slots.job_slot_available(hive_repo(), tx, a_provider, job_id)
        ):
            raise HTTPException(409, ALL_RUNGS_FULL, headers={"X-Hive-Claim-Result": ALL_RUNGS_FULL})
        if rc == 0:
            await tx.commit()
            headers = plan_headers if selected_plan and legacy_plan_hosts else None
            raise HTTPException(409, "job already claimed or not available (race)", headers=headers)
        await commit_events(
            tx,
            [
                (
                    "job.claimed",
                    {
                        "id": job_id,
                        "claimed_by": by,
                        "claimed_runtime": a_runtime,
                        "claimed_model": a_model,
                        "claimed_provider": a_provider,
                        "claimed_cost_tier": a_tier,
                        "manual_claim": True,
                    },
                )
            ],
        )
    return {
        "claimed": True,
        "ts": now,
        "claimed_runtime": a_runtime,
        "claimed_model": a_model,
        "claimed_provider": a_provider,
        "claimed_cost_tier": a_tier,
    }


@router.post("/v1/jobs/{job_id}/release")
async def zcgate_release(job_id: str):
    """Human-gated 'Release & Push': enqueue a release:<repo> job that a worker
    claims and runs `zc-gate release` on (push branch + open upstream PR)."""
    async with hive_repo().connection() as tx:
        r = await hive_repo().job_release_context(tx, job_id)
        if not r:
            raise HTTPException(404, f"job not found: {job_id}")
    result = json.loads(r[0]) if r[0] else {}
    preview = result.get("preview")
    if not preview:
        raise HTTPException(404, f"no preview bundle on job {job_id}")
    if (preview.get("verdict") or "").lower() == "blocked":
        raise HTTPException(409, "bundle verdict is blocked; not releasable")
    if result.get("release_job_id"):
        return {"ok": True, "already": True, "release_job_id": result["release_job_id"]}
    async with hive_repo().connection() as tx:
        submitter = await hive_repo().active_orchestrator_urn(tx)
    if not submitter:
        raise HTTPException(503, "no active orchestrator to submit the release job")
    repo = preview.get("repo") or "zeroclaw-labs/zeroclaw"
    rel = await create_job(
        JobCreate(
            submitter_urn=submitter,
            kind="release:zeroclaw",
            description=job_id,
            eligible_kinds=["zeroclaw"],
            eligible_hosts=["zcgate-release-sink"],
            priority=5,
        )
    )
    rel_id = rel.get("id") if isinstance(rel, dict) else None
    result["release_job_id"] = rel_id
    result["release_requested_at"] = time.time()
    async with hive_repo().connection() as tx:
        await hive_repo().patch_job_status(tx, job_id, sets={"result": json.dumps(result)})
        await tx.commit()
    return {"ok": True, "release_job_id": rel_id, "repo": repo, "submitter": submitter}
