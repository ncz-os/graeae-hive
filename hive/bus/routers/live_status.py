"""``GET /v1/hive/status`` and ``GET /v1/hive/triage``: live status and the triage board (operator 2026-11-02).

``GET /v1/hive/status`` is what the dashboard's Worker Pool renders for the two
daemons, and the same JSON scripts read. Read-only: it lists agents and the
review-queue / recently-done rows and derives everything else
(:mod:`hive.core.live_status`), so there is no new storage. A short cache keeps
several open dashboards from listing the board once per tab per poll.

``GET /v1/hive/triage`` is the Triage Queue's listing: the needs-review,
failed and dead-letter rows, each with a ``triage`` field saying why it is
there and what happens next (:mod:`hive.core.triage_view`). Same read-only,
cached shape.

Both serve stale-while-revalidate (operator perf order 2026-11-08, item 3):
the cached snapshot answers immediately -- a request never waits on a build --
while a background refresher rebuilds it on the TTL (:mod:`hive.bus.swr`), so
the board pays its full build once per TTL however many dashboards poll.
``N`` concurrent misses trigger exactly ONE build (the ``_inflight`` single
flight), a failed refresh keeps the previous snapshot and retries at the next
tick, and the served snapshot never ages past ``2 x TTL`` while the refresher
is alive. ``HIVE_BUS_SWR=0`` turns the background half off (build on miss,
exactly the pre-order behaviour).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from typing import Any

from fastapi import APIRouter, Header, Query, Response

from hive.bus import swr
from hive.bus.deps import hive_repo
from hive.core import live_status, triage_view
from hive.cp import flow_state
from hive.cp import runner as cp_runner
from hive.cp.store import cp_connection

router = APIRouter()

#: the stale-while-revalidate window the perf order asks for (see hive.bus.swr)
CACHE_SEC = swr.TTL_SEC
#: Rows read for merge-pass decisions and needs-human counts.
REVIEW_LIMIT = 500
DONE_LIMIT = 200
#: ``hive_status``'s one snapshot: ``{"status": swr.Entry}`` (a harness resets
#: it with ``mock.patch.dict(_cache, {"at": 0.0, "body": None})`` / ``_cache.update(...)``;
#: a placeholder entry with no body behaves as a miss)
_cache: dict[str, swr.Entry] = swr.new_cache()
#: ``hive_triage``'s snapshots, one per clamped limit, keyed **by int** the way
#: the route always keyed it (``_triage_cache.clear()`` in tests still empties
#: it; ``list(_triage_cache) == [limit]`` stays int): ``{limit: swr.Entry}``
_triage_cache: dict[int, swr.Entry] = swr.new_cache()
#: the single-flight maps: at most one build per key, however many requests
_inflight: dict[str, asyncio.Task] = {}
_triage_inflight: dict[int, asyncio.Task] = {}
#: kept for compatibility: the routes no longer take a build lock (the single
#: flight in ``_inflight`` is the mutual exclusion), but the module attribute
#: stays so existing harnesses referencing ``router._lock`` keep passing
_lock = asyncio.Lock()

#: One background refresher for this module (started by ``spawn_refresher`` on
#: the first stale serve, like :mod:`hive.bus.swr`'s own loop). It re-runs the
#: routes' own serve paths -- the seams every cache hit flows through -- with
#: their pinned clocks, so a refresh is exactly what the next request would do:
#: a rebuild on time, the ETag recomputed beside the body, ``_inflight``
#: respected, and a failure that keeps the previous snapshot for the next tick.
#: ``HIVE_BUS_SWR=0`` (``hive.bus.swr.enabled()`` false) turns it off.
_STATUS_TASKS: dict[asyncio.AbstractEventLoop, asyncio.Task] = {}


def spawn_status_refresher() -> None:
    """Start the status/triage background refresher if it is not running."""
    if not swr.enabled():
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return  # no loop yet: the next request starts it
    task = _STATUS_TASKS.get(loop)
    if task is None or task.done():
        _STATUS_TASKS[loop] = loop.create_task(_status_refresh_loop())


async def _status_refresh_loop() -> None:
    """Every ``swr.TICK_SEC``: rebuild each stale snapshot ONCE, never in a request.

    A failed rebuild raises inside ``serve`` (nothing is recorded) and the loop
    keeps the previous snapshot, retrying at the next tick -- the third
    acceptance property of the perf order (2026-11-08, item 3).
    """
    while True:
        await asyncio.sleep(swr.TICK_SEC)
        now = time.time()
        for key, entry in list(_cache.items()):
            if entry is None or entry.body is None or now - float(entry.at) >= CACHE_SEC:
                if key in _cache:
                    await hive_status()  # rebuild through the route's own single flight
        for limit, entry in list(_triage_cache.items()):
            if entry is None or entry.body is None or now - float(entry.at) >= CACHE_SEC:
                if limit in _triage_cache:
                    await hive_triage(limit=limit)  # recompute the ETag beside the body too


async def build_status(now: float | None = None) -> dict[str, Any]:
    now = time.time() if now is None else float(now)
    async with hive_repo().connection() as tx:
        _total, review_rows = await hive_repo().list_jobs(
            tx, status="needs-review", limit=REVIEW_LIMIT, include_result=True
        )
        _total, done_rows = await hive_repo().list_jobs(tx, status="done", limit=DONE_LIMIT, include_result=True)
    return {
        "v": live_status.SCHEMA_VERSION,
        "generated_at": now,
        # the legacy zc-doctor is retired (docs/control-plane/DOCTOR-RETIREMENT.md):
        # no agent is matched, no badge is derived (audit 2026-11-11, H7)
        "doctor": live_status.DOCTOR_RETIRED,
        # the fleet-ops merge pass is retired too (2026-11-25): the merge train merges
        "merge_pass": live_status.MERGE_PASS_RETIRED,
        "lanes": await build_lanes(now=now),
    }


async def build_lanes(now: float | None = None) -> dict[str, dict[str, Any]]:
    """The 'Review and merge' panel's per-lane counts, including work in flight.

    Reads the control-plane lifecycle rows (the same table the merge pass
    writes) and hands them to :func:`hive.cp.runner.lane_summary`, which is
    where the in_review/checking/merged_24h derivation lives. A control-plane
    read failure leaves the panel empty rather than failing the whole status
    endpoint: the Worker Pool must keep rendering.
    """
    now = time.time() if now is None else float(now)
    try:
        async with cp_connection() as conn:
            rows = await cp_runner.lifecycle_rows(conn)
    except Exception:  # noqa: BLE001 - the status endpoint must never 500 on this
        return {}
    return cp_runner.lane_summary(rows, now=now)


@router.get("/v1/hive/status")
async def hive_status():
    """The Worker Pool's live status. Served stale-while-revalidate: the cached
    snapshot answers immediately and a background refresher rebuilds it on
    ``CACHE_SEC`` (``hive.bus.swr``)."""
    now = time.time()
    spawn_status_refresher()  # a stale hit inside starts the background half (idempotent)
    # no ``attach``: /v1/hive/status serves this body verbatim on the wire, so it
    # carries no builder key -- the refresher keeps this route's ONE snapshot
    # fresh through the ``hive_status`` seam (re-run through ``serve`` per tick)
    return await swr.serve(
        _cache,
        "status",
        lambda: build_status(time.time()),  # a fresh clock on every build and every refresh tick
        inflight=_inflight,
        now=now,
        attach=False,
    )


#: The Triage Queue's statuses, in the order the board shows them.
TRIAGE_STATUSES = ("dead-letter", "failed", "needs-review")
TRIAGE_LIMIT_DEFAULT = 100
TRIAGE_LIMIT_MAX = 300


async def build_triage(limit: int, now: float | None = None) -> dict[str, Any]:
    now = time.time() if now is None else float(now)
    rows: list[dict] = []
    totals: dict[str, int] = {}
    async with hive_repo().connection() as tx:
        for status in TRIAGE_STATUSES:
            total, got = await hive_repo().list_jobs(tx, status=status, limit=limit, include_result=True)
            totals[status] = int(total or 0)
            for row in got:
                rows.append({**row, "status": row.get("status") or status})
        # review/verify children in flight, by parent: the board shows the work that is happening
        children: dict[str, dict] = {}
        for status in ("claimed", "running", "offered", "queued"):
            _total, live = await hive_repo().list_jobs(tx, status=status, limit=1000)
            for child in live:
                parent = str(child.get("parent_job_id") or "")
                kind = str(child.get("kind") or "")
                # a review in flight is the more useful fact when both run
                if (
                    parent
                    and kind.startswith(("review:", "verify:"))
                    and (parent not in children or kind.startswith("review:"))
                ):
                    children[parent] = {**child, "status": child.get("status") or status}
    # waiting vs stuck (hive.cp.flow_state): the control plane's lifecycle rows and decisions say who owns each
    # row and when its next action is due; HIVE_FLOW_STATE=off gives (None, {}) and the old fields only
    flows, states = await flow_state.store_flows(rows, now=now, children=children)
    listed = triage_view.triage_rows(rows, now=now, children=children, flows=flows, states=states)
    body = {
        "v": triage_view.SCHEMA_VERSION,
        "generated_at": now,
        "totals": totals,
        # scope (Astra finding b): ``limit`` rows per status were read; ``complete`` is false when a status
        # has more rows than that, so the board's counts are a lower bound
        "limit": limit,
        "returned": len(listed),
        "complete": all(n <= limit for n in totals.values()),
        "unit": "job",
        "counts": triage_view.counts(listed),
        "categories": list(triage_view.CATEGORIES),
        "rows": listed,
    }
    if flows is not None:
        body["flow"] = triage_view.flow_counts(listed)
    return body


def _etag(body: dict[str, Any]) -> str:
    """A strong validator for a triage body (the board is ~2 MB; a 304 saves the transfer)."""
    return (
        '"'
        + hashlib.sha1(json.dumps(body, sort_keys=True, separators=(",", ":"), default=str).encode()).hexdigest()
        + '"'
    )


@router.get("/v1/hive/triage")
async def hive_triage(
    response: Response = None,
    limit: int = Query(TRIAGE_LIMIT_DEFAULT),
    if_none_match: str | None = Header(default=None, alias="If-None-Match"),
):
    """Triage Queue rows (needs-review, failed, dead-letter) with their display category, oldest first.

    ``limit`` is per status and follows the pagination contract: absent, 0 or
    negative is the default, above the max is clamped to the max. A repeated
    request inside the short TTL answers ``304`` when ``If-None-Match`` names the
    body it already has (2026-11-08 reconnect measurement: 2.8 s / 2.0 MB).
    Served stale-while-revalidate: the cached snapshot answers immediately and a
    background refresher rebuilds it on ``CACHE_SEC`` (``hive.bus.swr``)."""
    limit = TRIAGE_LIMIT_DEFAULT if limit <= 0 else min(limit, TRIAGE_LIMIT_MAX)
    now = time.time()
    key = limit  # int keys, as this route has always keyed its cache
    entry = _triage_cache.get(key)
    if entry is not None and entry.body is not None:
        etag = entry.etag if entry.etag is not None else _etag(entry.body)
        if etag != entry.etag:  # first serve of this entry: cache it beside the body
            _triage_cache[key] = swr.Entry(entry.at, entry.body, etag)
            entry = _triage_cache[key]
        if now - float(entry.at) < CACHE_SEC:
            # fresh: the ETag of the body we hold (304 when it is the client's)
            if if_none_match and if_none_match == etag:
                return Response(status_code=304, headers={"ETag": etag, "Vary": "Accept-Encoding"})
            if response is not None:
                response.headers["ETag"] = etag
                response.headers["Vary"] = "Accept-Encoding"
            return entry.body
        # stale: serve it immediately; the background refresher (never this
        # request) rebuilds it through ``hive_triage`` on its next tick
        spawn_status_refresher()
        if if_none_match and if_none_match == etag:
            return Response(status_code=304, headers={"ETag": etag, "Vary": "Accept-Encoding"})
        if response is not None:
            response.headers["ETag"] = etag
            response.headers["Vary"] = "Accept-Encoding"
        return entry.body

    def build():
        return build_triage(limit, time.time())  # a fresh clock on every build and every refresh tick

    body = await swr.serve(_triage_cache, key, build, inflight=_triage_inflight, now=now, etag_of=_etag, replace=True)
    stored = _triage_cache.get(key)
    etag = (stored.etag if stored is not None and stored.etag is not None else None) or _etag(body)
    if if_none_match and if_none_match == etag:
        return Response(status_code=304, headers={"ETag": etag, "Vary": "Accept-Encoding"})
    if response is not None:
        response.headers["ETag"] = etag
        response.headers["Vary"] = "Accept-Encoding"
    return body
