"""``/v1/stats/api-usage``: live per-provider API sessions and token spend, plus local engine activity.

Operator 2026-11-09: "the API dashboard view (how many sessions and tokens are being spent per API) and local
model activity". Tokens and costs come from the per-host ledger shippers (:mod:`hive.cp.api_usage`); sessions are
the claimed jobs by model and the reviewer route ledger's in-flight counts; local engine load is the configured
vLLM metrics endpoint (``HIVE_QWEN_ENGINE_METRICS_URL``, labelled ``HIVE_QWEN_ENGINE_NAME``) plus every llama.cpp
engine in ``HIVE_LLAMA_ENGINES`` (``label=base_url`` pairs, comma separated; slot use read from ``/slots``). Reads
are anonymous like every listing; ingest needs a registered, active ``X-Hive-Actor``.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import time
import urllib.request
from collections import Counter
from typing import Any

from fastapi import APIRouter, Body, Depends, HTTPException

from hive.bus.deps import hive_repo, require_mutation_actor
from hive.bus.routers.cp_routes import build_routes
from hive.cp import api_usage, gpu_slots
from hive.cp.store import BUSY_RETRY_AFTER_S, cp_connection, is_locked_error

router = APIRouter()

#: Label the panel shows for the metrics endpoint's engine (the private overlay names it).
ENGINE_NAME_ENV = "HIVE_QWEN_ENGINE_NAME"
#: llama.cpp engines the panel shows next to the vLLM one (operator 2026-11-10: "update api usage panel to reflect
#: glimmer"): ``label=base_url`` pairs, comma separated, e.g. ``muse-glimmer-30b (my-label)=http://host:8080``.
LLAMA_ENGINES_ENV = "HIVE_LLAMA_ENGINES"
#: Seconds one ``/slots`` read may take before the engine shows as unreachable.
LLAMA_TIMEOUT_S = 3.0
#: Claimed jobs read for the session count (the bus page cap).
SESSION_SCAN = 1000


@router.post("/v1/stats/api-usage/ingest")
async def ingest_usage(payload: dict[str, Any] = Body(...), actor: str = Depends(require_mutation_actor)):
    """One shipper batch: ``{host, ledger_id, offset_from, offset_to, buckets: [...]}``.

    422 for a malformed batch. 503 with ``Retry-After`` when the control-plane
    store is still locked after its busy wait (the runner's tick holds the write
    lock while it records decisions): the shipper keeps its offset and posts the
    same batch again, and the cursor makes a repeat harmless. Before 2026-11-11
    that lock escaped as a 500 traceback several times an hour.
    """
    try:
        async with cp_connection() as tx:
            return await api_usage.ingest(tx, payload)
    except api_usage.UsageError as exc:
        raise HTTPException(422, str(exc)) from exc
    except sqlite3.OperationalError as exc:
        if not is_locked_error(exc):
            raise
        raise HTTPException(
            503, "control-plane store is busy; retry the batch", headers={"Retry-After": str(BUSY_RETRY_AFTER_S)}
        ) from exc


async def _sessions() -> dict[str, Any]:
    by_model: Counter = Counter()
    by_kind: dict[str, Counter] = {}
    try:
        async with hive_repo().connection() as tx:
            _total, rows = await hive_repo().list_jobs(tx, status="claimed", limit=SESSION_SCAN)
    except Exception as exc:  # noqa: BLE001 - the panel degrades, it never 500s
        return {"error": f"{type(exc).__name__}: {exc}"}
    for job in rows or []:
        model = str(job.get("claimed_model") or "").strip() or "(unrouted)"
        kind = "review" if str(job.get("kind") or "").startswith(("review", "verify")) else "code"
        by_model[model] += 1
        by_kind.setdefault(model, Counter())[kind] += 1
    return {
        "claimed_by_model": [
            {"model": m, "claimed": n, "review": by_kind[m]["review"], "code": by_kind[m]["code"]}
            for m, n in by_model.most_common()
        ]
    }


def llama_engines(env: dict[str, str] | None = None) -> list[tuple[str, str]]:
    """``(label, base_url)`` pairs from ``HIVE_LLAMA_ENGINES``; malformed entries are skipped, never raised."""
    raw = str((env if env is not None else os.environ).get(LLAMA_ENGINES_ENV) or "")
    out = []
    for item in raw.split(","):
        label, sep, url = item.rpartition("=")
        label, url = label.strip(), url.strip().rstrip("/")
        if sep and label and url.startswith(("http://", "https://")):
            out.append((label, url))
    return out


def llama_slot_load(base_url: str, opener=urllib.request.urlopen) -> tuple[int, int] | None:
    """``(busy, total)`` slots of one llama.cpp server, or ``None`` when ``/slots`` cannot be read."""
    try:
        with opener(base_url + "/slots", timeout=LLAMA_TIMEOUT_S) as resp:
            slots = json.load(resp)
    except Exception:  # noqa: BLE001 - an unreachable engine is a panel state, not an error
        return None
    if not isinstance(slots, list):
        return None
    busy = sum(1 for slot in slots if isinstance(slot, dict) and slot.get("is_processing"))
    return busy, len(slots)


async def _engines() -> list[dict[str, Any]]:
    engines: list[dict[str, Any]] = []
    url = str(os.environ.get(gpu_slots.ENGINE_METRICS_ENV) or "").strip()
    if url:
        name = str(os.environ.get(ENGINE_NAME_ENV) or "").strip() or "local-coder"
        load = await asyncio.to_thread(gpu_slots._engine_load_blocking, url)
        if load is None:
            engines.append({"engine": name, "reachable": False})
        else:
            running, waiting = load
            engines.append({"engine": name, "reachable": True, "running": int(running), "waiting": int(waiting)})
    for label, base in llama_engines():
        load = await asyncio.to_thread(llama_slot_load, base)
        if load is None:
            engines.append({"engine": label, "reachable": False})
        else:
            busy, total = load
            engines.append({"engine": label, "reachable": True, "running": busy, "slots": total})
    return engines


@router.get("/v1/stats/api-usage")
async def get_usage():
    """Per-provider calls/tokens/cost for 5 m, 1 h and 24 h, live sessions, reviewer routes and engine load."""
    now = time.time()
    async with cp_connection() as tx:
        usage = await api_usage.summary(tx, now=now)
    routes = await build_routes(now)
    local_routes = [
        {
            "id": r["id"],
            "model": r["model"],
            "in_flight": r.get("in_flight") or 0,
            "concurrency": r.get("concurrency") or 0,
            "saturated": bool(r.get("saturated")),
        }
        for r in routes.get("routes", [])
        if r.get("location") == "local"
    ]
    usage["sessions"] = await _sessions()
    usage["local_routes"] = local_routes
    usage["engines"] = await _engines()
    return usage
