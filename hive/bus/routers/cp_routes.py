"""``GET /v1/cp/routes``: the reviewer route ledger (control plane, WORK-BREAKDOWN rank 8).

Read-only and anonymous like every other listing. The static half of each
route is the reviewer roster; the dynamic half (in-flight, saturated_until,
burned_until, last signal) is the ``routes`` table when a loop has created
it. Listing never creates the table: before the first recorded signal the
answer is the roster priced from the registry and ``ledger.present`` is
false. Prices are the registry's or null, never an estimate.
"""

from __future__ import annotations

import time
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, Response

from hive.cp import gpu_pool
from hive.cp import routes as cp_routes
from hive.cp.store import cp_connection

router = APIRouter()


async def build_routes(now: float | None = None) -> dict[str, Any]:
    stamp = time.time() if now is None else float(now)
    roster_error = None
    try:
        roster = cp_routes.routes_from_roster()
    except OSError as exc:  # unreadable roster file (service user cannot read it): empty, not a 500
        roster, roster_error = [], f"{type(exc).__name__}: {exc.strerror or exc}"
    async with cp_connection() as tx:
        ledger = await cp_routes.ledger_rows(tx)
    present = bool(ledger)
    merged = cp_routes.merge_ledger(roster, ledger)
    listed = []
    for route in merged:
        item = route.as_dict()
        item["headroom"] = route.headroom(stamp)
        item["saturated"] = route.is_saturated(stamp)
        item["burned"] = route.is_burned(stamp)
        item["price_total"] = route.price_total()
        listed.append(item)
    out = {
        "v": cp_routes.SCHEMA_VERSION,
        "generated_at": stamp,
        "ledger": {"present": present, "rows": len(ledger)},
        "routes": listed,
        "routes_excluded": cp_routes.routes_excluded(merged, now=stamp),
    }
    if roster_error:
        out["roster_error"] = roster_error
    return out


@router.get("/v1/cp/routes")
async def list_cp_routes():
    """Reviewer routes: roster identity, registry price, and the ledger's saturation and burn windows."""
    return await build_routes()


@router.get("/v1/cp/gpu-pool")
async def gpu_pool_split():
    """The pooled GPU slot split as the claim path computes it now (``HIVE_GPU_POOL_MODE``; off shows the mode only)."""
    from hive.bus import claim_hold
    from hive.bus.deps import hive_repo
    from hive.bus.routers.jobs import gpu_pool_read

    stamp = time.time()
    current = gpu_pool.mode()
    # why idle workers got nothing from their last claim, by host and gate (this bus process; 2026-11-11)
    held = claim_hold.recent(now=stamp)
    if current == "off":
        return {"mode": current, "computed_at": stamp, "claims_held": held}
    async with hive_repo().connection() as tx:
        state = await gpu_pool_read(tx, stamp)
    if state is None:
        return {
            "mode": current,
            "computed_at": stamp,
            "engines": [],
            "reason": "HIVE_GPU_POOL_ENGINES is empty",
            "claims_held": held,
        }
    engines, demand, split = state
    out = gpu_pool.snapshot(engines, demand, split, mode_=current, now=stamp)
    out["claims_held"] = held
    return out


@router.get("/v1/route/select")
async def select_route(
    band: str = "S4",
    lane: str = "coding",
    author_family: str = "",
    exclude: str = "",
    job_id: str = "",
    host: str = "",
    complexity_tier: str = "",
):
    """Read-only strength-band candidates and explanations; does not claim or reserve capacity."""
    from fastapi import HTTPException

    from hive.bus.deps import hive_repo
    from hive.core import route_select

    if band not in ("S1", "S2", "S3", "S4") or lane not in ("coding", "bulk", "hard", "review"):
        raise HTTPException(422, "invalid band or lane")
    from hive.core.provider_manifest import selector_enabled

    if complexity_tier and selector_enabled():
        from hive.core.provider_manifest import complexity_bands

        try:
            needs = complexity_bands(complexity_tier)
        except KeyError:
            raise HTTPException(422, "invalid complexity tier") from None
        if needs:
            band = needs[1 if lane == "review" else 0]
    stamp = time.time()
    async with hive_repo().connection() as tx:
        async with await tx.execute(
            "SELECT status, claimed_model, claimed_provider FROM jobs WHERE status IN ('claimed','running')"
        ) as cursor:
            jobs = [
                dict(zip(("status", "claimed_model", "claimed_provider"), row, strict=True))
                for row in await cursor.fetchall()
            ]
    async with cp_connection() as tx:
        ledger = await cp_routes.ledger_rows(tx)
    roster = cp_routes.merge_ledger(cp_routes.routes_from_roster(), ledger)
    all_routes = {r.id: r for r in roster}
    reasons = {}
    if lane == "review":
        # The endpoint cannot authorize a review or lower its policy floor. It applies the existing roster
        # gates; the review loop still applies its job-specific tier, approvals and author set before launch.
        from hive.cp.reviewer import candidate_routes

        roster = candidate_routes(
            roster, authors=author_family.split(","), now=stamp, reasons=reasons, use_band_selector=False
        )
    try:
        selector = route_select.runtime_selector(
            lane=lane,
            now=stamp,
            jobs=jobs,
            host=host or None,
            routes=roster if lane == "review" else None,
            ledger=ledger,
            state=await manifest_route_state(stamp),
        )
        candidates = selector.select(band, lane, author_family, exclude, stamp, job_id=job_id)
    except (OSError, ValueError, TypeError) as exc:
        raise HTTPException(503, "route snapshot unavailable") from exc
    return {
        "v": 1,
        "generated_at": stamp,
        "need_band": band,
        "lane": lane,
        "candidates": candidates,
        "skipped": selector.skipped
        + [
            {
                "id": key,
                "model": all_routes[key].model,
                "provider": all_routes[key].provider,
                "band": selector.bands.band(all_routes[key].model),
                "reason": value,
            }
            for key, value in sorted(reasons.items())
        ],
    }


async def manifest_route_state(now):
    from hive.bus import plan_lane
    from hive.bus.deps import hive_repo
    from hive.core.route_select import read_state

    state = read_state()
    fresh = float(state.get("expires_at", 0)) > now
    out = dict(state) if fresh else {}
    # Use live ledger occupancy, with host-lease telemetry available in rollback mode.
    status = await plan_lane.status(hive_repo(), include_health=True)
    lease = dict(
        holder=status["host"],
        capacity=status["max"],
        in_flight=status["in_flight"],
        expires_at=now + 30 if status.get("available", False) else 0,
    )
    if plan_lane.legacy_hosts_enabled():
        lease.update(out.get("plan_lease", {}))
    else:
        lease["ledger_only"] = True
    out.update(
        plan_lease=lease,
        provider_slots=status.get("provider_slots", {}),
        expires_at=out.get("expires_at", now + 30),
    )
    return out


def manifest_response(request, payload, etag=None):
    import hashlib
    import json

    etag = '"' + (etag or hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()) + '"'
    headers = {"ETag": etag, "Cache-Control": "private, no-cache"}
    tags = [v.strip().removeprefix("W/") for v in request.headers.get("if-none-match", "").split(",")]
    if etag in tags or "*" in tags:
        return Response(status_code=304, headers=headers)
    return JSONResponse(payload, headers=headers)


def require_manifest():
    from hive.core.provider_manifest import load_manifest

    try:
        manifest = load_manifest()
    except (OSError, ValueError, TypeError, KeyError):
        raise HTTPException(503, "manifest unavailable") from None
    if manifest is None:
        raise HTTPException(503, "manifest unavailable")
    return manifest


@router.get("/v1/manifest")
async def get_manifest(request: Request):
    try:
        manifest = require_manifest()
    except HTTPException:
        import logging

        logging.getLogger(__name__).error("Provider manifest unavailable")
        return JSONResponse({"detail": "manifest unavailable", "health": {"status": "unavailable"}}, status_code=503)
    return manifest_response(request, {**manifest.view(), "health": {"status": "ok"}}, manifest.hash)


@router.get("/v1/manifest/host/{host}")
async def get_host_manifest(host: str, request: Request):
    from hive.bus import plan_lane
    from hive.bus.deps import hive_repo

    manifest = require_manifest()
    status = await plan_lane.status(hive_repo(), include_health=True)
    return manifest_response(request, manifest.view(host, status["host"] if status.get("available") else None))


@router.get("/v1/route/availability")
async def get_route_availability(request: Request, host: str = ""):
    from hive.bus.deps import hive_repo
    from hive.core import route_select
    from hive.core.provider_manifest import manifest_selector, safe_tree

    manifest = require_manifest()
    now = time.time()
    async with hive_repo().connection() as tx:
        async with await tx.execute(
            "SELECT status, claimed_model, claimed_provider FROM jobs WHERE status IN ('claimed','running')"
        ) as cursor:
            jobs = [
                dict(zip(("status", "claimed_model", "claimed_provider"), row, strict=True))
                for row in await cursor.fetchall()
            ]
    selector = manifest_selector(
        manifest,
        lane="coding",
        now=now,
        host=host or "cerberus",
        jobs=jobs,
        state=await manifest_route_state(now),
        routes=None,
        ledger=(),
    )
    picked = selector.select("S4", "coding", now=now)
    rows = {r["id"]: r for r in [*picked, *selector.skipped]}
    providers = {}
    for ident, p in manifest.providers.items():
        canonical = manifest.provider(ident)
        candidates = [r for r in rows.values() if r["provider"] == canonical]
        available = [r for r in candidates if r.get("reason") in (None, "lower_band_has_headroom")]
        providers[ident] = dict(
            selector_provider=canonical,
            enabled=any(r.enabled for r in selector.routes if r.provider == canonical),
            capacity=max((r["capacity"] for r in candidates), default=p["concurrency_cap"]),
            in_flight=max((r["in_flight"] for r in candidates), default=0),
            sources=getattr(selector, "sources", {}).get(canonical, ["manifest"]),
            reason=None if available else next((r.get("reason") for r in candidates), "unmapped_provider"),
        )
    for ident in route_select.read_state().get("providers", {}):
        if ident not in manifest.providers:
            providers[ident] = dict(
                enabled=False, capacity=0, in_flight=0, sources=["route_state"], reason="unmapped_provider"
            )
    payload = {**safe_tree({"version": manifest.version, "providers": providers}), "hash": manifest.hash}
    return manifest_response(request, payload)


#: The strength snapshot the bus routes by (operator 2026-11-26: one central table). Workers read it here on every
#: ladder decision (cached) instead of a per-host /etc/hive/model-strength.json; same path resolution as
#: hive.core.model_bands: HIVE_MODEL_STRENGTH, else /etc/hive/model-strength.json.
MODEL_STRENGTH_DEFAULT = "/etc/hive/model-strength.json"


def model_strength_path() -> str:
    import os

    return str(os.environ.get("HIVE_MODEL_STRENGTH") or "").strip() or MODEL_STRENGTH_DEFAULT


@router.get("/v1/model-strength", responses={404: {"description": "No usable strength snapshot on the bus"}})
async def model_strength():
    """The bus strength snapshot, verbatim, with its sha256 in ``X-Hive-Strength-Sha256``; 404 when absent/invalid."""
    import asyncio
    import hashlib
    import json

    path = model_strength_path()
    try:
        def _read_snapshot():
            with open(path, "rb") as handle:
                return handle.read()

        raw = await asyncio.to_thread(_read_snapshot)
        data = json.loads(raw)
    except (OSError, ValueError):
        return JSONResponse(status_code=404, content={"detail": "no usable strength snapshot", "path": path})
    if not isinstance(data, dict) or not isinstance(data.get("models"), dict) or not data["models"]:
        return JSONResponse(status_code=404, content={"detail": "strength snapshot has no models", "path": path})
    return JSONResponse(content=data, headers={"X-Hive-Strength-Sha256": hashlib.sha256(raw).hexdigest()})
