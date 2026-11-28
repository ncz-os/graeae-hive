"""``GET /v1/cp/fabric``: one read-only capacity fabric (operator 2026-11-08 18:45Z).

Step 1 of the fabric directive: aggregate the existing host caps, reviewer
routes and lifecycle demand. It never places work, never writes a signal and
never applies a cap. ``HIVE_CP_FABRIC=0`` turns the route off (404).
"""

from __future__ import annotations

import asyncio
import os
import time
from typing import Any

from fastapi import APIRouter, HTTPException

from hive.bus.routers import cp_hosts, cp_routes, work_items
from hive.cp import fabric

router = APIRouter()
CACHE_SEC = 5.0
ENV = "HIVE_CP_FABRIC"
_cache: dict[str, Any] = {"at": 0.0, "body": None}
_lock = asyncio.Lock()


def enabled() -> bool:
    return (os.environ.get(ENV) or "1").strip().lower() not in {"0", "false", "off", "no"}


async def build(now: float) -> dict[str, Any]:
    hosts = await cp_hosts.list_cp_hosts(refresh=False)
    routes = await cp_routes.build_routes(now)
    rows, _lanes = await work_items.read_lifecycle()
    return fabric.build_fabric(hosts, routes, rows or [], now=now)


@router.get("/v1/cp/fabric")
async def cp_fabric():
    """Capacity units, their free capacity and health, and the demand queue by operation."""
    if not enabled():
        raise HTTPException(404, f"the fabric view is turned off ({ENV}=0)")
    async with _lock:
        now = time.time()
        if _cache["body"] is not None and now - float(_cache["at"]) < CACHE_SEC:
            return _cache["body"]
        body = await build(now)
        _cache.update(at=now, body=body)
        return body
