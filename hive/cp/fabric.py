"""One read-only view of every capacity unit and the demand waiting for it.

Operator design directive 2026-11-08 18:45Z, step 1: aggregate what the
placer, reviewer routes, verifier hosts, merge train and pool manager already
know into one fabric. This module is pure: it shapes three read-only inputs
(worker host caps, reviewer route ledger, lifecycle rows) and does not place,
requeue or cap anything.

Hard caps are named only for scarce local resources (GPU slots, worker slots,
MiniMax plan windows). An API route may be saturated or burned by a real
signal, but it has no fixed concurrency cap of ours.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

#: lifecycle state -> the operation whose demand it represents
_DEMAND = {
    "queued": "author",
    "authoring": "author",
    "fixing": "author",
    "awaiting_review": "review",
    "reviewing": "review",
    "checking": "verify",
    "merge_ready": "merge",
    "merged": "deploy",
}


def _number(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _worker_unit(host: Mapping[str, Any], now: float) -> dict[str, Any]:
    slots = max(0, int(_number(host.get("slots"), 1)))
    state = str(host.get("state") or "admitted")
    quarantine = _number(host.get("quarantined_until"))
    if state == "quarantined" and quarantine > now:
        health, free = "quarantined", 0
    elif bool(host.get("draining")) or (host.get("drain_at") is not None and _number(host.get("drain_at")) <= now):
        health, free = "draining", 0
    else:
        health, free = "healthy", slots
    return {
        "id": f"worker:{host.get('host')}",
        "kind": "worker_slot",
        "capability": list(host.get("classes") or ["build", "general"]),
        "family": None,
        "model": None,
        "free": free,
        "cap": slots,
        "cost_class": "local",
        "health": health,
        "hard_cap_reason": "worker_slots",
        "arch": host.get("arch"),
        "source": host.get("source"),
    }


def _route_unit(route: Mapping[str, Any], now: float) -> dict[str, Any]:
    cap = max(0, int(_number(route.get("concurrency"), 1)))
    headroom = max(0, int(_number(route.get("headroom"), cap)))
    saturated = bool(route.get("saturated")) or _number(route.get("saturated_until")) > now
    burned = bool(route.get("burned")) or _number(route.get("burned_until")) > now
    health = "burned" if burned else ("saturated" if saturated else "healthy")
    local = str(route.get("location") or "").lower() == "local"
    family = str(route.get("family") or "").lower()
    hard = "gpu_slots" if local else ("minimax_plan" if family == "minimax" else None)
    return {
        "id": f"route:{route.get('id') or route.get('model')}",
        "kind": "gpu_service" if local else "api_route",
        "capability": ["author", "review"],
        "family": route.get("family"),
        "model": route.get("model"),
        "free": 0 if health != "healthy" else headroom,
        "cap": cap,
        "cost_class": "local" if local else ("budget" if family == "minimax" else "api"),
        "health": health,
        "hard_cap_reason": hard,
        "price_in": route.get("price_in"),
        "price_out": route.get("price_out"),
        "last_signal": route.get("last_signal"),
        "source": "routes_ledger",
    }


def _demand(lifecycle_rows: Iterable[Mapping[str, Any]]) -> dict[str, int]:
    out = {"author": 0, "review": 0, "verify": 0, "merge": 0, "deploy": 0}
    for row in lifecycle_rows:
        operation = _DEMAND.get(str(row.get("state") or "").strip().lower())
        if operation:
            out[operation] += 1
    return out


_COMPLEXITY = ("light", "standard", "heavy", "critical")


def _complexity_demand(lifecycle_rows: Iterable[Mapping[str, Any]]) -> dict[str, int]:
    out = {tag: 0 for tag in _COMPLEXITY}
    for row in lifecycle_rows:
        operation = _DEMAND.get(str(row.get("state") or "").strip().lower())
        if not operation:
            continue
        tag = str(row.get("complexity") or "").strip().lower()
        out[tag if tag in out else "standard"] += 1
    return out


def build_fabric(
    hosts_body: Mapping[str, Any],
    routes_body: Mapping[str, Any],
    lifecycle_rows: Iterable[Mapping[str, Any]],
    *,
    now: float,
) -> dict[str, Any]:
    """Shape the three read-only inputs into ``{units, demand, summary}``."""
    lifecycle_rows = list(lifecycle_rows)
    units = [_worker_unit(host, now) for host in hosts_body.get("hosts") or []]
    units += [_route_unit(route, now) for route in routes_body.get("routes") or []]
    demand = _demand(lifecycle_rows)
    free_total = sum(int(unit["free"]) for unit in units)
    healthy = sum(1 for unit in units if unit["health"] == "healthy")
    waiting = sum(demand.values())
    return {
        "v": 1,
        "generated_at": now,
        "unit": "capacity_unit",
        "units": units,
        "demand": demand,
        "demand_by_complexity": _complexity_demand(lifecycle_rows),
        "summary": {
            "units": len(units),
            "healthy_units": healthy,
            "free_capacity": free_total,
            "waiting_demand": waiting,
            "critical_waiting": _complexity_demand(lifecycle_rows)["critical"],
            "idle_capacity_with_backlog": free_total > 0 and waiting > 0,
            "hard_capped_units": sum(1 for unit in units if unit["hard_cap_reason"]),
            "placer_mode": hosts_body.get("placer_mode"),
        },
        "sources": {
            "hosts": "/v1/cp/hosts?refresh=false",
            "routes": "/v1/cp/routes",
            "lifecycle": "control-plane lifecycle table",
        },
    }
