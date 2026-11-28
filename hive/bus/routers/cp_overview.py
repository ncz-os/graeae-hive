"""``GET /v1/cp/overview``: the board numbers in one unit, the work item (operator 2026-11-07).

The dashboard's flow header and STUCK tile read only this: waiting for review,
reviewing, checking, fixing, ready to merge, merged in 24 h, needs you, stuck --
each a count of work items (``(repo, branch root)``, :mod:`hive.cp.overview`),
never of jobs or attempts. The body says what it covers (``window``), how
complete every input was (``inputs``, ``complete``, ``incomplete``) and when it
was built (``generated_at``), so a client never shows a healthy zero for data
the bus did not read.

Anonymous read with a short cache, like the other control-plane listings.
``HIVE_CP_OVERVIEW=0`` turns the route off (404), and the dashboard falls back
to its own derivation.

Serving is stale-while-revalidate (operator perf order 2026-11-08, item 3):
the cached snapshot is served immediately -- a request never waits on a build
-- while the background refresher rebuilds it on the TTL (:mod:`hive.bus.swr`),
so the header pays its four input builds once per TTL however many tabs poll.
N concurrent misses trigger exactly ONE build (the ``_inflight`` single flight),
a failed refresh keeps the previous snapshot and retries at the next tick, and
the served snapshot never ages past ``2 x TTL`` while the refresher is alive.
"""

from __future__ import annotations

import asyncio
import os
import time
from typing import Any

from fastapi import APIRouter, HTTPException

from hive.bus import swr
from hive.bus.routers import cp_decisions, live_status, work_items
from hive.cp import overview

router = APIRouter()

#: work items are read over two weeks of jobs (the item detail window): a delivery waiting
#: longer than the 72 h ledger window is still counted
WINDOW_HOURS = 336.0
#: the triage rows per status the overview reads: the dashboard's own page, so both count the same rows
TRIAGE_LIMIT = live_status.TRIAGE_LIMIT_DEFAULT
QUESTION_LIMIT = cp_decisions.MAX_LIMIT
ENV = "HIVE_CP_OVERVIEW"
#: snapshots keyed by window: ``{key: swr.Entry}`` (a test resets it with
#: ``mock.patch.dict(_cache, {"at": 0.0, "body": None})`` / ``_cache.update(...)``)
_cache: dict[str, swr.Entry] = swr.new_cache()
#: the single-flight map: at most one build per key, however many requests
_inflight: dict[str, asyncio.Task] = {}


def enabled() -> bool:
    """``HIVE_CP_OVERVIEW`` unset or anything but ``0`` / ``false`` / ``off``: the route answers."""
    return (os.environ.get(ENV) or "1").strip().lower() not in {"0", "false", "off", "no"}


async def build(now: float) -> dict[str, Any]:
    items_body = await work_items._cached(WINDOW_HOURS)
    triage = await live_status.hive_triage(limit=TRIAGE_LIMIT)
    questions = await cp_decisions.list_cp_questions(limit=QUESTION_LIMIT)
    rows, lanes = await work_items.read_lifecycle()
    totals = triage.get("totals") if isinstance(triage.get("totals"), dict) else {}
    triage_returned = len(triage.get("rows") or [])
    triage_total = sum(int(v or 0) for v in totals.values())
    qpage = questions.get("page") if isinstance(questions.get("page"), dict) else {}
    inputs = {
        "jobs": {
            "source": f"/v1/work-items?since_hours={WINDOW_HOURS:g}",
            "scanned": items_body.get("jobs_scanned"),
            "in_window": items_body.get("jobs_in_window"),
            "complete": bool(items_body.get("jobs_complete")),
        },
        "triage": {
            "source": f"/v1/hive/triage?limit={TRIAGE_LIMIT}",
            "returned": triage_returned,
            "total": triage_total,
            "per_status_limit": TRIAGE_LIMIT,
            "complete": all(int(v or 0) <= TRIAGE_LIMIT for v in totals.values()),
        },
        "questions": {
            "source": f"/v1/cp/questions?limit={QUESTION_LIMIT}",
            "returned": len(questions.get("questions") or []),
            "store_present": bool(questions.get("store_present")),
            "complete": bool(questions.get("store_present")) and qpage.get("complete") is True,
        },
        "lifecycle": {
            "source": "control-plane lifecycle table",
            "rows": None if rows is None else len(rows),
            "complete": rows is not None,
        },
    }
    window = {
        "since": items_body.get("since"),
        "since_hours": WINDOW_HOURS,
        "merged_window_s": overview.DAY_S,
        "note": "work items with activity in the window, plus every triage row (any age)",
    }
    return overview.build_overview(
        items_body.get("items") or [],
        triage_rows=triage.get("rows") or [],
        questions=questions.get("questions") or [],
        lifecycle_rows=rows,
        lanes=lanes,
        now=now,
        window=window,
        inputs=inputs,
    )


async def _cached(now: float | None = None) -> dict[str, Any]:
    """The window's snapshot: fresh hit, stale hit (+ background refresh), or ONE build."""
    now = time.time() if now is None else float(now)

    def build_snapshot():
        # a shadow-free call: ``build`` inside ``build`` would be the inner
        # closure itself (the exact TypeError this route hit before the fix)
        return build(time.time())  # a fresh clock on every build and every refresh tick

    return await swr.serve(_cache, f"{WINDOW_HOURS:g}", build_snapshot, inflight=_inflight, now=now, replace=True)


@router.get("/v1/cp/overview")
async def cp_overview():
    """Work-item counts per flow bucket, overall and per repo, with scope and completeness.

    Answers ``{"v", "generated_at", "unit", "window", "complete", "incomplete",
    "inputs", "items", "headline", "counts", "reasons", "oldest_s", "by_repo",
    "reconcile", "definitions", "age_basis"}``; 404 when ``HIVE_CP_OVERVIEW=0``.
    Served stale-while-revalidate: the cached snapshot answers immediately and a
    background refresher rebuilds it on the shared TTL (``hive.bus.swr.TTL_SEC``).
    """
    if not enabled():
        raise HTTPException(404, f"the overview is turned off ({ENV}=0)")
    return await _cached()
