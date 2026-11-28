"""``GET /v1/work-items`` and ``GET /v1/work-items/{id}``: one ledger entry per delivery (operator 2026-11-06).

A work item is a branch's whole history -- the original authoring job plus
every verify, review, re-review, rework, ``[refresh]`` and retry job on it --
built by :func:`hive.cp.work_items.build_work_items` from the job rows started
in the window. ``GET /v1/jobs`` is unchanged: it stays the raw listing.

Anonymous reads like ``/v1/hive/triage``, with the same short cache. The
lifecycle states come from the control-plane store when it is readable; a bus
without it derives each phase from the job status.

Serving is stale-while-revalidate (operator perf order 2026-11-08, item 3):
the cached snapshot is served immediately -- a request never waits on a build
-- while the background refresher rebuilds it on the TTL (:mod:`hive.bus.swr`);
N concurrent misses trigger exactly ONE build (the ``_inflight`` single flight),
a failed refresh keeps the previous snapshot and retries at the next tick, and
the served snapshot never ages past ``2 x TTL`` while the refresher is alive.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from typing import Any

from fastapi import APIRouter, HTTPException, Query

from hive.bus import swr
from hive.bus.deps import hive_repo
from hive.bus.routers.cp_decisions import _store_unavailable
from hive.cp import feed_meta, job_summary, lifecycle_view
from hive.cp import work_items as wi
from hive.cp.store import cp_connection

router = APIRouter()

CACHE_SEC = float(os.environ.get("HIVE_WORK_ITEMS_CACHE_S", "30"))  # was 5: each miss decodes up to 5000 job results
LIMIT_DEFAULT = 50
LIMIT_MAX = 500
SINCE_HOURS_DEFAULT = 72.0
DETAIL_SINCE_HOURS_DEFAULT = 336.0
SINCE_HOURS_MAX = 720.0
#: job rows read per build (newest first); older rows fall out of the window
JOB_SCAN_MAX = 5000
#: the result fields the builder reads (``hive.cp.job_summary``); the scan
#: projects exactly these in SQL, so a 1 MB result costs no more than a small one
wi_result_fields = job_summary.RESULT_SUMMARY_FIELDS


#: the env values that turn the projection OFF (``HIVE_WORK_ITEMS_SUMMARY``)
_SUMMARY_OFF = frozenset({"0", "false", "no", "off", "disabled"})


def summary_enabled() -> bool:
    """Whether the scan uses the compact projection (``HIVE_WORK_ITEMS_SUMMARY``).

    Default ON. Only an explicit off value (``0`` / ``false`` / ``no`` / ``off``
    / ``disabled``, case-insensitive, surrounding space ignored) turns the
    projection OFF; anything else -- including an unset or blank value and
    values the fleet has never used (``none`` / ``null``) -- stays ON, so a
    typo can never silently re-enable the full decode. Turning it OFF restores
    the previous path exactly: ``list_jobs`` with no ``result_fields`` (the
    whole ``result`` payload decoded per row). The output is byte-identical
    either way (``tests/cp/test_work_items_summary_parity_20261109.py``); only
    the decoded bytes differ.
    """
    raw = os.environ.get("HIVE_WORK_ITEMS_SUMMARY")
    if raw is None:
        return True
    return str(raw).strip().lower() not in _SUMMARY_OFF
#: outcome vocabulary (2026-11-09 21:20Z item 2: "aborted" is split out of
#: "closed" so an abort can never hide among clean closes)
OUTCOMES = ("merged", "closed", "aborted", "needs_human", wi.IN_PROGRESS)
#: snapshots by ``since_hours`` window: ``{key: swr.Entry}`` (a test resets it
#: with ``mock.patch.dict(_cache, {}, clear=True)``)
_cache: dict[str, swr.Entry] = swr.new_cache()
#: the single-flight map: at most one build per key, however many requests
_inflight: dict[str, asyncio.Task] = {}


async def read_lifecycle() -> tuple[list[dict[str, Any]] | None, dict[str, Any]]:
    """``(lifecycle rows, merge lanes)`` from the control-plane store; ``(None, {})`` when it is unreadable."""
    if _store_unavailable():
        return None, {}
    try:
        async with cp_connection() as conn:
            rows = await lifecycle_view.read_lifecycle_rows(conn)
            lanes = await lifecycle_view.read_lanes(conn) if rows is not None else {}
    except Exception:  # noqa: BLE001 - an unreadable store: phases come from the job status
        return None, {}
    return rows, lanes


async def _states() -> tuple[dict[str, str], dict[str, float], bool]:
    """``(job id -> lifecycle state, job id -> entered_at, store readable)``."""
    if _store_unavailable():
        return {}, {}, False
    try:
        async with cp_connection() as conn:
            cursor = await conn.execute("SELECT job_id, state, entered_at FROM lifecycle")
            raw = await lifecycle_view._fetchall(cursor)
            rows = [dict(zip(("job_id", "state", "entered_at"), row, strict=True)) for row in raw]
    except Exception:  # same unavailable-store fallback as read_lifecycle
        return {}, {}, False
    states = {str(r["job_id"]): str(r["state"]) for r in rows or []}
    entered = {
        str(r["job_id"]): float(r["entered_at"])
        for r in rows or []
        if isinstance(r.get("entered_at"), int | float) and not isinstance(r.get("entered_at"), bool)
    }
    return states, entered, rows is not None


async def _enrich_abort_reasons(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Fill ``outcome_reason`` on aborted items whose row carries none.

    The 21:10Z audit found 13 cancelled rows whose reason lived ONLY in the
    job audit log's patch payload (written before the close_reason stamp).
    For those legacy rows the newest audit patch that carries a ``reason`` is
    the answer; rows already carrying a reason are never touched. An unreadable
    audit log degrades to no enrichment, never to a failed listing.
    """
    missing = [i for i in items if i.get("outcome") == "aborted" and not i.get("outcome_reason")]
    ids = [str(i.get("delivering_job_id") or i.get("id") or "") for i in missing]
    ids = [j for j in ids if j]
    if not ids:
        return items
    try:
        async with hive_repo().connection() as tx:
            marks = ",".join("?" for _ in ids)
            async with tx.execute(
                f"SELECT job_id, patch FROM job_audit_log WHERE job_id IN ({marks}) ORDER BY ts ASC, id ASC",
                ids,
            ) as cur:
                rows = [tuple(r) async for r in cur]
    except Exception:  # noqa: BLE001 - the audit log is a fallback, never a hard dependency
        return items
    reasons: dict[str, str] = {}
    for job_id, patch in rows:
        try:
            payload = json.loads(patch) if isinstance(patch, str) else dict(patch or {})
        except Exception:  # noqa: BLE001 - a malformed patch is skipped
            continue
        why = str(payload.get("reason") or "").strip()
        if why:
            reasons[str(job_id)] = why  # newest wins: rows are read oldest-first
    for item in missing:
        got = reasons.get(str(item.get("delivering_job_id") or item.get("id") or ""))
        if got:
            item["outcome_reason"] = got
    return items


async def build_items(since_hours: float, now: float) -> dict[str, Any]:
    since = now - since_hours * 3600.0
    # compact job summary (perf order 2026-11-08): only the result fields
    # build_work_items reads are projected in SQL -- never the full payload.
    # HIVE_WORK_ITEMS_SUMMARY=0 restores the pre-projection path EXACTLY:
    # ``list_jobs(since, limit, include_result=True)`` with no ``result_fields``,
    # which is the call shape dep-0379 used before the projection and which
    # returns each row's whole ``result`` payload.
    summary = summary_enabled()
    scan: dict[str, Any] = {"since": since, "limit": JOB_SCAN_MAX, "include_result": True}
    if summary:
        scan["result_fields"] = wi_result_fields
    async with hive_repo().connection() as tx:
        total, jobs = await hive_repo().list_jobs(tx, **scan)
    states, entered, store_present = await _states()
    items = wi.build_work_items(jobs, states, now=now, entered=entered)
    items = await _enrich_abort_reasons(items)
    return {
        "v": wi.SCHEMA_VERSION,
        "generated_at": now,
        "since": since,
        "since_hours": since_hours,
        "jobs_scanned": len(jobs),
        "jobs_in_window": int(total or 0),
        # every job of the window was read (JOB_SCAN_MAX not hit): the items are whole
        "jobs_complete": len(jobs) >= int(total or 0),
        # "summary": compact projected result; "full": HIVE_WORK_ITEMS_SUMMARY=0 old path
        "result_mode": "summary" if summary else "full",
        "lifecycle_store_present": store_present,
        "items": items,
    }


async def _cached(since_hours: float) -> dict[str, Any]:
    """The window's snapshot: fresh hit, stale hit (+ background refresh), or ONE build."""
    key = f"{since_hours:g}"

    def build():
        return build_items(since_hours, time.time())

    return await swr.serve(_cache, key, build, inflight=_inflight, replace=True)


def _hours(value: float | None, default: float) -> float:
    if value is None or value <= 0:
        return default
    return min(float(value), SINCE_HOURS_MAX)


@router.get("/v1/work-items")
async def list_work_items(
    limit: int = Query(LIMIT_DEFAULT),
    since_hours: float | None = None,
    repo: str | None = None,
    outcome: str | None = None,
    completed: bool | None = None,
):
    """Work items, newest activity first.

    Each item: ``id`` (the root job), ``title`` (branch root), ``repo``,
    ``branches``, ``phase``, ``outcome`` (merged / closed / aborted / needs_human / in
    progress), ``author_model``, ``total_cost`` (null when no activity recorded
    one), ``cost_known``, ``attempts``, ``counts`` per activity, first/last
    activity, and the ordered ``timeline`` (activity, kind, id, model, host,
    status, verdict, cost, started_at, ended_at, branch). ``limit`` follows the
    pagination contract (absent/0/negative = 50, max 500); ``since_hours``
    (default 72, max 720) bounds the jobs read; ``repo``, ``outcome`` and
    ``completed`` (merged/closed vs not) filter. Each item also carries
    ``completed``, ``stages`` (ordered, numbered "review 2 of 3: approve by M",
    the terminal stage once over), ``in_flight_stage`` and ``enumeration``
    (reviews by verdict, re-reviews, reworks, refreshes, verifies by result,
    retries). ``summary`` counts work items (completed, completed_30m, merged,
    closed, aborted, needs_human, in_progress, in-flight stage statuses) and
    sums the enumerations, over the window (and ``repo``), not the page.
    Aborted items carry ``outcome_reason`` (close_reason.reason, else
    failure_reason, else last_decline_reason, else the audit-log patch reason). Served
    stale-while-revalidate: the cached snapshot answers immediately and a
    background refresher rebuilds it on ``CACHE_SEC``.
    """
    limit = LIMIT_DEFAULT if limit <= 0 else min(limit, LIMIT_MAX)
    if outcome is not None and outcome not in OUTCOMES:
        raise HTTPException(400, f"unknown outcome {outcome!r}; valid: {list(OUTCOMES)}")
    body = await _cached(_hours(since_hours, SINCE_HOURS_DEFAULT))
    items = [
        i
        for i in body["items"]
        if (repo is None or i["repo"] == repo)
        and (outcome is None or i["outcome"] == outcome)
        and (completed is None or bool(i.get("completed")) == completed)
    ]
    deliverable, lifecycle_activity = wi.split_deliverable(items)
    return {
        **body,
        "lifecycle_activity": {
            "items": len(lifecycle_activity),
            "completed": sum(1 for i in lifecycle_activity if i.get("completed")),
        },
        "count": len(deliverable),
        # the page of matching items, and whether the window itself was read whole (Astra finding b)
        "page": feed_meta.page(min(len(deliverable), limit), limit=limit, total=len(deliverable)),
        "scope": {
            "unit": "work_item",
            "window_hours": body.get("since_hours"),
            "filters": {"repo": repo, "outcome": outcome, "completed": completed},
            "complete": bool(body.get("jobs_complete")),
        },
        "summary": wi.summarize(deliverable, now=body["generated_at"]),
        "items": deliverable[:limit],
    }


@router.get("/v1/work-items/{item_id}")
async def get_work_item(item_id: str, since_hours: float | None = None):
    """The work item whose root job or any activity is ``item_id`` (default window 14 days).

    Same stale-while-revalidate serving as the listing: the cached snapshot
    answers immediately while the background refresher rebuilds it.
    """
    body = await _cached(_hours(since_hours, DETAIL_SINCE_HOURS_DEFAULT))
    item = wi.find_item(body["items"], item_id)
    if item is None:
        raise HTTPException(404, f"no work item contains job {item_id!r} in the last window")
    return {"v": wi.SCHEMA_VERSION, "generated_at": body["generated_at"], "item": item}
