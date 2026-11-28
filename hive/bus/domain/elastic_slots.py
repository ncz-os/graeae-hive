"""Elastic model/verify slot budget (operator order 2026-11-24).

One CPU/RAM budget per host, two slot classes:

* **model slots** -- authoring/review jobs holding LLM-allocated capacity;
  a verify job NEVER consumes them;
* **verify slots** -- clone + suite on base/head, no model; they grow and
  shrink with measured headroom between a configured min and max per host.

The budget uses the fleet-ops FLEET-FO-002 FORMULA, ``min(cpu//2, ram_gib//2)``
(floor 1), computed from measured CPU/RAM. It is NOT ``worker_slots()``, which counts
live worker processes (or HIVE_WORKER_SLOTS): each worker process still runs one job at a
time, so the process count remains the hard concurrency limit and this control law only
RESTRICTS within it (it decides how many of those processes may hold a verify slot). No
bespoke host config: every host derives its budget from its own measured CPU/RAM.

Pure functions only -- the worker measures, the bus decides eligibility.
See ``docs/design/ELASTIC-SLOTS.md`` for the control law and failure modes.
"""

from __future__ import annotations

import json
import os
from typing import Any

#: Fleet-wide enable flag; default OFF keeps every old path unchanged.
ELASTIC_SLOTS_ENV = "HIVE_ELASTIC_SLOTS"
#: Capability a worker advertises when it can run verify in elastic verify
#: slots. The bus additionally requires spare slots in the heartbeat metadata
#: (fail closed), so the capability alone never admits a saturated worker.
VERIFY_HEADROOM_CAPABILITY = "verify-headroom"

_TRUTHY = frozenset({"1", "true", "yes", "on"})

__all__ = [
    "ELASTIC_SLOTS_ENV",
    "VERIFY_HEADROOM_CAPABILITY",
    "elastic_enabled",
    "is_verify_kind",
    "standard_budget",
    "slot_targets",
    "spare_verify",
    "slots_from_metadata",
    "agent_may_verify",
    "aggregate_host_slots",
]


def elastic_enabled(env: Any = None) -> bool:
    env = os.environ if env is None else env
    return str(env.get(ELASTIC_SLOTS_ENV, "") or "").strip().lower() in _TRUTHY


def is_verify_kind(kind: Any) -> bool:
    """One shared verify-kind predicate for bus and worker (merge 2026-11-24).

    A verify job runs a suite and never calls the worker model: it takes a
    verify slot, never a model or provider slot (eligibility, provider-slot
    exclusion, claim paths). Every layer must classify the same kinds, so
    this is the single definition -- ``eligibility.job_agent_eligible``,
    ``sqlite._verify_takes_no_provider_slot`` and the worker's slot class
    all delegate here instead of repeating the prefix test."""
    return str(kind or "").strip().lower().startswith("verify")


def _int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def standard_budget(cores: Any, ram_gib: Any) -> int:
    """FLEET-FO-002 standard sizing: min(cpu//2, ram_gib//2), floor 1."""
    c = _int(cores, 0)
    r = _int(ram_gib, 0)
    return max(1, min(c // 2, r // 2))


def slot_targets(
    *,
    cores: Any,
    ram_gib: Any,
    load1: Any,
    mem_free_gib: Any,
    disk_ok: bool = True,
    draining: bool = False,
    hard_busy: bool = False,
    build_busy: str = "",
    model_used: int = 0,
    verify_used: int = 0,
    verify_min: int = 1,
    verify_max: int | None = None,
    load_fraction: float = 0.85,
    cpu_per_verify: float = 2.0,
    ram_per_verify_gib: float = 2.0,
    reserve_gib: float = 4.0,
) -> dict:
    """The control law: per-host model/verify targets from measured headroom.

    Invariants (tested):
      * ``verify.target <= budget - max(model.used, 1)`` -- verify never eats
        capacity running model jobs hold, and at least one model slot stays
        free: a model job never waits on a verify slot;
      * ``model.target >= model.used`` -- a model job is never preempted by
        verify growth;
      * a busy host (drain, hard marker, disk gate, unreadable sensors, or no
        headroom) gets ``verify.target == 0``;
      * ``verify.target <= capacity`` -- admission never exceeds measured
        headroom; the configured min is a floor WITHIN that bound;
      * a soft build marker caps concurrent verify at 1, applied after the
        min/max clamp so ``verify_min`` cannot bypass it.
    """
    budget = standard_budget(cores, ram_gib)
    model_used = max(0, _int(model_used))
    verify_used = max(0, _int(verify_used))
    reason = ""
    capacity = 0
    if draining:
        reason = "draining"
    elif hard_busy:
        reason = "hard build marker"
    elif not disk_ok:
        reason = "disk gate"
    elif load1 is None or mem_free_gib is None:
        reason = "load/RAM unreadable"
    else:
        try:
            core_room = float(load_fraction) * _int(cores) - float(load1)
            ram_room = float(mem_free_gib) - float(reserve_gib)
            per_cpu = max(0.5, float(cpu_per_verify))
            per_ram = max(0.5, float(ram_per_verify_gib))
            capacity = int(min(core_room / per_cpu, ram_room / per_ram))
        except (TypeError, ValueError):
            reason = "load/RAM unreadable"
    if capacity >= 1 and not reason:
        # Explicit bound form (blocking review finding 1): the max/min nesting
        # obscured the invariants. Written as separate steps:
        #   ceiling = min(VERIFY_MAX or B, B - max(model_used, 1))
        #   floor   = min(max(1, VERIFY_MIN), capacity, B - max(model_used, 1))
        #   base    = min(capacity, ceiling)
        #   target  = max(base, floor)
        # The floor is bounded by max_allowed (the budget ceiling), so VERIFY_MIN
        # raises the target up to that ceiling -- but never beyond it:
        #   * verify_target <= B - max(model_used, 1)  (never eats model headroom)
        #   * verify_target never bypasses the soft build cap (applied last)
        # VERIFY_MAX caps measured headroom (ceiling), not the configured floor;
        # VERIFY_MIN may still raise the target up to max_allowed within budget.
        max_allowed = max(0, budget - max(model_used, 1))
        ceiling = max_allowed
        if verify_max is not None:
            ceiling = min(ceiling, max(0, _int(verify_max)))
        floor = min(max(1, _int(verify_min)), capacity, max_allowed)
        base = min(capacity, ceiling)
        verify_target = max(base, floor)
        if build_busy:
            verify_target = min(verify_target, 1)
    else:
        verify_target = 0
        if not reason:
            reason = "no verify headroom"
    model_target = min(budget, max(model_used, budget - verify_used, 1))
    return {
        "budget": budget,
        "model": {"used": model_used, "target": model_target},
        "verify": {"used": verify_used, "target": verify_target},
        "reason": reason,
    }


def spare_verify(slots: Any) -> int:
    """Spare verify slots from a heartbeat ``slots`` dict (0 when unknown)."""
    if not isinstance(slots, dict):
        return 0
    verify = slots.get("verify")
    if not isinstance(verify, dict):
        return 0
    return max(0, _int(verify.get("target")) - _int(verify.get("used")))


def slots_from_metadata(metadata: Any) -> dict | None:
    """The ``slots`` block of an agent heartbeat metadata (JSON str or dict)."""
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except (TypeError, ValueError):
            return None
    if not isinstance(metadata, dict):
        return None
    slots = metadata.get("slots")
    return slots if isinstance(slots, dict) else None


def agent_may_verify(agent: dict) -> bool:
    """Elastic admission for a NON verify-only worker under dedicated verify.

    Requires BOTH the advertised ``verify-headroom`` capability and spare
    verify slots reported in the heartbeat metadata; missing metadata fails
    closed so a stale or old worker never takes verify it cannot run.
    """
    caps = {str(c).strip().lower() for c in (agent.get("capabilities") or [])}
    if VERIFY_HEADROOM_CAPABILITY not in caps:
        return False
    return spare_verify(agent.get("slots")) > 0


def aggregate_host_slots(metadatas) -> dict:
    """Report the newest host-wide measurement and count its reporters (newest first)."""
    totals = {
        "model": {"used": 0, "target": 0},
        "verify": {"used": 0, "target": 0},
        "workers": 0,
    }
    for metadata in metadatas:
        slots = slots_from_metadata(metadata)
        if not slots:
            continue
        totals["workers"] += 1
        if totals["workers"] > 1:
            continue
        for cls in ("model", "verify"):
            entry = slots.get(cls)
            if isinstance(entry, dict):
                totals[cls]["used"] = max(0, _int(entry.get("used")))
                totals[cls]["target"] = max(0, _int(entry.get("target")))
    return totals
