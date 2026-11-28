"""Why a claim request handed out nothing: one count per gate (operator 2026-11-11).

26 idle pool workers polled ``POST /v1/jobs/next`` every 5 s and got 204 while 46 jobs sat queued. The response
named one gate ("role slot cap") whatever had actually held the candidates back, and most of the skips in the
claim loop (eligibility, placer, local route cap, engine queue, claim health, a lost compare-and-set) were silent.
:class:`ClaimHold` counts every skip by the gate that made it; the 204 carries the counts (``X-Hive-Claim-Held``,
JSON) and a one-line text (``X-Hive-Claim-Detail``), and the newest hold per worker host is kept in this process
for ``GET /v1/cp/gpu-pool`` (``claims_held``), so an operator can see why idle hosts idle without reading a worker
log. Gate names are the contract the dashboard reads; the detail text is free-form.
"""

from __future__ import annotations

import json
import threading
import time
from collections import Counter
from typing import Any

from hive.placement_backoff import ALL_RUNGS_FULL, PlacementBackoff

#: Gates, in the order the claim loop applies them.
INELIGIBLE = "ineligible"
PLACER = "placer"
LOCAL_ROUTE_CAP = "local_route_cap"
POOL_SHARE_FULL = "pool_share_full"
POOL_BLOCK = "pool_block"
ENGINE_QUEUE = "engine_queue"
ATOMIC_POOL_CAP = "atomic_pool_cap"
PLAN_LANE = "plan_lane_unavailable"
CLAIM_HEALTH = "claim_health"
CLAIM_RACE = "claim_race"
DEPS_NOT_READY = "deps_not_ready"
#: The gates that mean "the GPU pool had no room" (the legacy ``role_pool_saturated`` result).
POOL_GATES = frozenset({LOCAL_ROUTE_CAP, POOL_SHARE_FULL, POOL_BLOCK, ENGINE_QUEUE, ATOMIC_POOL_CAP})

RESULT_POOL = "role_pool_saturated"
RESULT_NONE = "no_jobs_available"

#: Eligibility refusals grouped by the gate inside ``job_agent_eligible`` (keyed on its reason text).
_INELIGIBLE_CLASSES = (
    ("verify_only", ("verify jobs only", "verify jobs run on")),
    ("cost_tier", ("cost_tier",)),
    ("eligible_kinds", ("not in eligible_kinds", "kind affinity")),
    ("eligible_hosts", ("not in eligible_hosts", "narrow host")),
    ("pool_light", ("pool host",)),
    ("capabilities", ("required_capabilities", "llm-* provider")),
    ("doctor_scope", ("doctor",)),
    ("codex", ("codex agent",)),
    ("throttled", ("throttled",)),
)


def ineligible_class(reason: Any) -> str:
    text = str(reason or "").lower()
    for name, needles in _INELIGIBLE_CLASSES:
        if any(needle in text for needle in needles):
            return name
    return "other"


class ClaimHold:
    """Per-gate counts for one claim request."""

    def __init__(self) -> None:
        self.counts: Counter[str] = Counter()
        self.detail: dict[str, str] = {}
        #: fall-through state of the pool-held candidates: waiting / eligible-but-refused / off
        self.fallthrough: Counter[str] = Counter()
        #: request-wide conditions worth seeing (gpu pool unread, placer degraded)
        self.flags: list[str] = []

    def add(self, gate: str, detail: Any = "", *, fallthrough: str | None = None) -> None:
        self.counts[gate] += 1
        text = str(detail or "").strip()
        if text and gate not in self.detail:
            self.detail[gate] = text[:160]
        if fallthrough:
            self.fallthrough[fallthrough] += 1

    def ineligible(self, reason: Any) -> None:
        self.add(f"{INELIGIBLE}:{ineligible_class(reason)}", reason)

    def flag(self, text: str) -> None:
        if text and text not in self.flags:
            self.flags.append(text)

    @property
    def total(self) -> int:
        return sum(self.counts.values())

    @property
    def pool_held(self) -> int:
        return sum(n for gate, n in self.counts.items() if gate in POOL_GATES)

    @property
    def result(self) -> str:
        if self.counts[ALL_RUNGS_FULL]:
            return ALL_RUNGS_FULL
        if self.pool_held:
            return RESULT_POOL
        return PLAN_LANE if self.counts[PLAN_LANE] else RESULT_NONE

    def as_dict(self) -> dict[str, Any]:
        return {
            "counts": dict(self.counts),
            "fallthrough": dict(self.fallthrough),
            "flags": list(self.flags),
        }

    def header_json(self) -> str:
        """The counts as compact JSON (``X-Hive-Claim-Held``); HTTP headers are latin-1, so ASCII only."""
        return _ascii(json.dumps(self.as_dict(), separators=(",", ":"), sort_keys=True))

    def detail_text(self, limit: int = 900) -> str:
        """``gate=N (first reason); ...`` -- what held the candidates, most held gate first."""
        parts: list[str] = []
        for gate, n in sorted(self.counts.items(), key=lambda item: (-item[1], item[0])):
            text = self.detail.get(gate)
            parts.append(f"{gate}={n}" + (f" ({text})" if text else ""))
        if self.fallthrough:
            parts.append("fall-through: " + ", ".join(f"{state} {n}" for state, n in sorted(self.fallthrough.items())))
        parts.extend(self.flags)
        out = (
            "; ".join(parts)
            if parts
            else "no queued jobs matched agent eligibility, dependencies, backoff, or cost tier"
        )
        out = _ascii(out)
        return out if len(out) <= limit else out[: limit - 3] + "..."


def _ascii(text: str) -> str:
    return str(text).encode("ascii", "replace").decode("ascii").replace("\r", " ").replace("\n", " ")


# ---------------------------------------------------------------------------
# Newest hold per worker host, for the read model.
# ---------------------------------------------------------------------------

placement_backoff = PlacementBackoff()

_RECENT: dict[str, dict[str, Any]] = {}
_RECENT_LOCK = threading.Lock()
_SCAN_TOTALS: Counter[str] = Counter()


def record_scan(scanned: int, *, limited: bool) -> None:
    """Process-local cumulative claim scan metrics, exposed with claim holds."""
    with _RECENT_LOCK:
        _SCAN_TOTALS.update(requests=1, candidates=scanned, limit_hits=int(limited))


RECENT_MAX_AGE_S = 600.0


def record(host: str, urn: str, hold: ClaimHold, *, now: float | None = None) -> None:
    """Remember the newest empty claim of ``host`` (this bus process only; a claim that found a job clears it)."""
    key = str(host or "").strip().lower() or str(urn or "")
    stamp = time.time() if now is None else float(now)
    with _RECENT_LOCK:
        _RECENT[key] = {"at": stamp, "urn": urn, "result": hold.result, **hold.as_dict(), "detail": hold.detail_text()}


def clear(host: str, urn: str) -> None:
    key = str(host or "").strip().lower() or str(urn or "")
    with _RECENT_LOCK:
        _RECENT.pop(key, None)


def recent(*, now: float | None = None, max_age: float = RECENT_MAX_AGE_S) -> dict[str, dict[str, Any]]:
    """Holds recorded in the last ``max_age`` seconds, by host, plus the gate totals over them."""
    stamp = time.time() if now is None else float(now)
    with _RECENT_LOCK:
        hosts = {k: dict(v) for k, v in _RECENT.items() if stamp - float(v.get("at") or 0.0) <= max_age}
        scans = dict(_SCAN_TOTALS)
    for host, entry in hosts.items():
        remaining = placement_backoff.remaining(host)
        if remaining:
            entry["retry_after_s"] = remaining
    totals: Counter[str] = Counter()
    for entry in hosts.values():
        totals.update({gate: int(n) for gate, n in (entry.get("counts") or {}).items()})
    return {"hosts": hosts, "gate_totals": dict(totals), "process_local": True, "scan_totals": scans}
