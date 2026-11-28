"""``GET /v1/cp/lifecycle`` and ``GET /v1/cp/lanes``: lifecycle phases and merge lanes (operator 2026-11-06).

Anonymous reads like the other control-plane listings. Neither creates a
table: before the runner's first tick the answer is every phase with a zero
count (or no lanes) and ``store_present: false``, never a 500. A short cache
keeps several open dashboards from re-reading the store once per tab per poll.
The read models are :mod:`hive.cp.lifecycle_view`.

Serving is stale-while-revalidate (operator perf order 2026-11-08, item 3):
the cached snapshot is served immediately -- a request never waits on a build
-- while the background refresher rebuilds it on the TTL (:mod:`hive.bus.swr`);
N concurrent misses trigger exactly ONE build (the ``_inflight`` single flight),
a failed refresh keeps the previous snapshot and retries at the next tick, and
the served snapshot never ages past ``2 x TTL`` while the refresher is alive.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

from fastapi import APIRouter

from hive.bus import swr
from hive.bus.routers.cp_decisions import _store_unavailable
from hive.cp import board_view, escalation, flow_state
from hive.cp import lifecycle_view as view
from hive.cp.store import cp_connection

router = APIRouter()

#: the stale-while-revalidate window the perf order asks for (see hive.bus.swr)
CACHE_SEC = swr.TTL_SEC
#: ``view.ROUTE_CACHE`` stays the shared store: ``{key: swr.Entry}`` (tests reset
#: it with ``mock.patch.dict(view.ROUTE_CACHE, {}, clear=True)``)
#: the single-flight map: at most one build per key, however many requests
_inflight: dict[str, asyncio.Task] = {}


async def _cached(key: str, build) -> dict[str, Any]:
    """The key's snapshot: fresh hit, stale hit (+ background refresh), or ONE build.

    ``build`` takes no arguments and reads the clock itself, so the background
    refresher can call it again on its own tick with a fresh ``time.time()``.
    """
    # ROUTE_CACHE is multi-endpoint by design (one key per route): the previous
    # code stored keys side by side with no clear-on-write, so replace=True here
    # would evict sibling routes on every build (nemotron review: high, verified).
    return await swr.serve(view.ROUTE_CACHE, key, build, inflight=_inflight)


def _with_class_rows(
    body: dict[str, Any], rows, now: float, repo: str | None, escalations: dict[str, Any] | None = None
) -> dict[str, Any]:
    """The class table (DSH-02) and the scope block beside the phases."""
    listed = [r for r in (rows or []) if repo is None or str(r.get("repo") or "") == repo]
    body["rows"] = board_view.class_rows(listed, now=now, ladder=escalations)
    body["unit"] = {"phases": "lifecycle rows (jobs, attempts included)", "rows": "work items"}
    body["scope"] = {"repo": repo, "complete": rows is not None, "jobs_listed_per_phase": view.PHASE_JOBS}
    return body


async def build_lifecycle(now: float, repo: str | None = None) -> dict[str, Any]:
    transitions = None
    if _store_unavailable():
        body = _with_class_rows(view.lifecycle_summary(None, now=now, store_present=False), None, now, repo)
    else:
        flows = None
        escalations = None
        async with cp_connection(read_only=True) as conn:
            rows = await view.read_lifecycle_rows(conn)
            # the merge-ready drain (2026-11-11): exact state changes, last 26 h covers 24 buckets
            transitions = await view.read_transitions(conn, since=now - 26 * 3600.0)
            if rows is not None and flow_state.enabled():
                # waiting vs stuck per row (hive.cp.flow_state); HIVE_FLOW_STATE=off keeps the old fields only
                live = [r for r in rows if str(r.get("state") or "") not in flow_state.TERMINAL_STATES]
                decisions = await flow_state.read_job_decisions(conn, (r.get("job_id") for r in live), now=now)
                modes = await flow_state.read_loop_modes(conn)
                flows = flow_state.flow_map(
                    live, now=now, decisions=decisions, loop_modes=modes, cfg=flow_state.config()
                )
            if rows is not None:
                # what the escalation ladder did per row (hive.cp.escalation): the rung, its action and when
                try:
                    escalations = await escalation.read_views(conn, rows, now=now)
                except Exception:  # noqa: BLE001 - the ladder's view never costs the dashboard its lifecycle
                    escalations = None
        body = view.lifecycle_summary(
            rows, now=now, store_present=rows is not None, repo=repo, flows=flows, escalations=escalations
        )
        body = _with_class_rows(body, rows, now, repo, escalations)
    body["merge_ready_drain"] = view.merge_ready_drain(transitions, now=now)
    return body


async def build_lanes(now: float) -> dict[str, Any]:
    if _store_unavailable():
        return view.lanes_view(None, {}, now=now, store_present=False)
    async with cp_connection(read_only=True) as conn:
        rows = await view.read_lifecycle_rows(conn)
        if rows is None:
            return view.lanes_view(None, {}, now=now, store_present=False)
        lanes = await view.read_lanes(conn)
        mode, heartbeat = await view.read_loop(conn, "merge_train")
        tips = board_view.lane_target_tips(rows, lanes, now=now)
        facts = await board_view.read_lane_facts(conn, now=now, target_tips=tips)
    body = view.lanes_view(rows, lanes, now=now, store_present=True, loop_mode=mode, heartbeat_at=heartbeat)
    body["unit"] = "work_item"
    body["scope"] = {"complete": True, "lanes": len(body.get("lanes") or [])}
    return board_view.enrich_lanes(body, facts)


@router.get("/v1/cp/lifecycle")
async def list_cp_lifecycle(repo: str | None = None):
    """Every lifecycle phase: count overall and per repo, oldest age, the 20 newest jobs.

    Answers ``{"v", "generated_at", "store_present", "total", "counts", "repos", "phases", "rows",
    "unit", "scope"}``; ``rows`` is the class table the Triage Queue's class board reads
    (:func:`hive.cp.board_view.class_rows`: class, owner_loop, human, next_action, count of work
    items, oldest_sec, next_at, escalate_at);
    ``phases`` is the ten lifecycle states in order (then any other stored state),
    each ``{"phase", "count", "oldest_age_s", "jobs": [{"job_id", "repo",
    "head_branch", "kind", "entered_at", "age_s", "owner", "waiting_for",
    "target_branch"}]}``. ``repo`` filters. Served stale-while-revalidate: the
    cached snapshot answers immediately and a background refresher rebuilds it
    on ``CACHE_SEC``.
    """
    # the builder is a shadow-free closure: it reads the clock itself so the
    # background refresher re-reads it on its own tick (``_cached`` documents this)
    return await _cached(f"lifecycle:{repo}", lambda: build_lifecycle(time.time(), repo))


@router.get("/v1/cp/lanes")
async def list_cp_lanes():
    """One merge lane per repository, in the shape the dashboard's ``normLane()`` reads.

    Counts (waiting_review, blocked_tests, target_mismatch, ready, merged_24h)
    come from the lifecycle rows; target and apply from ``merge_lanes``; mode
    and heartbeat from the ``merge_train`` loop. "merged 24 h" is the rows
    that entered ``merged`` within the last 24 hours. Served
    stale-while-revalidate: the cached snapshot answers immediately and a
    background refresher rebuilds it on ``CACHE_SEC``.
    """
    return await _cached("lanes", lambda: build_lanes(time.time()))
