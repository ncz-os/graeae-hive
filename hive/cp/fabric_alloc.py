"""Choose a free fabric unit for an operation, by role spill order.

Operator 2026-11-08 18:45Z/19:55Z: every lifecycle operation is demand; the
allocator places it on the first healthy role that can serve it, never on a
per-loop private pool. This module is the pure selection half: it takes role
slots (``hive.core.role_slots``) and fabric units (the dicts from
``/v1/cp/fabric``) and returns the chosen unit, or ``None``.

It does not call the bus, reserve a slot or write a decision. The caller does
that when it executes.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from hive.core.role_slots import RoleSlot
from hive.cp.reviewer import blocked_families

#: Local before free before cheap before paid before plan-only capacity.
_COST = {"local": 0, "free": 1, "cheap": 2, "paid": 3, "plan": 4}

#: Operator 2026-11-08 20:25Z: a waiting row older than this outranks new work.
AGE_PRIORITY_S = 24 * 3600.0
#: The operations whose demand ranks by age (the operator named exactly these).
AGE_RANKED = frozenset({"review", "verify", "merge"})
#: A timestamp this far ahead of ``now`` is garbage, not a valid row age.
_FUTURE_TOLERANCE_S = 24 * 3600.0


def _created_epoch(row: Mapping[str, Any], now: float) -> float | None:
    """The row's creation as an epoch float, or ``None`` when it is unknown.

    ``None``, unparseable text, and values ``float`` accepts but that are not
    times (bools, NaN, infinities, negatives, far-future) all mean the age is
    unknown. They must not reach the sort key: NaN breaks the comparator's
    order, and a bool or negative lands in 1970, reading as decades old.

    Negatives are rejected explicitly at parse time: a negative float is caught
    by the ``created < 0.0`` comparison, but a negative scientific-string
    (``"-1e12"``) is not a float instance, so it must be caught by the string
    sign check before it is converted.
    """
    raw = row.get("created_at")
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, str) and raw.strip().lower().startswith("-"):
        return None
    try:
        created = float(raw)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(created) or created < 0.0 or created > now + _FUTURE_TOLERANCE_S:
        return None
    return created


@dataclass(frozen=True)
class Allocation:
    role: str
    unit: str
    family: str | None
    cost_class: str


def _text(value: Any) -> str:
    return str(value or "").strip()


def _family(unit: Mapping[str, Any]) -> str:
    return _text(unit.get("family")).lower()


def _capabilities(unit: Mapping[str, Any]) -> set[str]:
    raw = unit.get("capability") or []
    if isinstance(raw, str):
        raw = raw.replace(",", " ").split()
    return {str(item).strip().lower() for item in raw if str(item or "").strip()}


def _can_take(
    unit: Mapping[str, Any], slot: RoleSlot, capability: str, *, authors: Iterable[str]
) -> bool:
    if int(unit.get("free") or 0) <= 0 or _text(unit.get("health") or "healthy") != "healthy":
        return False
    capabilities = _capabilities(unit)
    capability = capability.lower()
    if capability not in {str(c).lower() for c in slot.capabilities} or capability not in capabilities:
        return False
    family = _family(unit)
    blocked = blocked_families(authors)
    if capability == "review" and family and family in blocked:
        return False
    if slot.models:
        allowed = {m.lower() for m in slot.models}
        if _text(unit.get("model")).lower() not in allowed and _text(unit.get("id")).lower() not in allowed:
            return False
    return True


def select(
    units: Iterable[Mapping[str, Any]],
    slots: Iterable[RoleSlot],
    *,
    capability: str,
    authors: Iterable[str] = (),
) -> Allocation | None:
    """The first healthy, free unit for ``capability`` in role spill order."""
    authors = tuple(authors)
    available = list(units)
    for slot in slots:
        if capability not in slot.capabilities:
            continue
        candidates = [unit for unit in available if _can_take(unit, slot, capability, authors=authors)]
        if not candidates:
            continue
        candidates.sort(
            key=lambda unit: (
                _COST.get(_text(unit.get("cost_class")).lower(), 9),
                -int(unit.get("free") or 0),
                _text(unit.get("id")),
            )
        )
        chosen = candidates[0]
        return Allocation(
            role=slot.name,
            unit=_text(chosen.get("id")),
            family=_text(chosen.get("family")) or None,
            cost_class=_text(chosen.get("cost_class")) or "unknown",
        )
    return None


def order_demand(rows: Iterable[Mapping[str, Any]], *, now: float, capability: str) -> list[Mapping[str, Any]]:
    """Demand-side age rank (operator 2026-11-08 20:25Z).

    In review/verify/merge, rows older than :data:`AGE_PRIORITY_S` come first
    (oldest first), and the remaining rows -- valid new ones and those whose
    age is unknown -- stay in arrival order. Every other capability keeps
    arrival order.

    A row with an unknown age -- no ``created_at``, an unparseable value, or a
    value ``float`` accepts that is not a time (bool, NaN, infinity, negative,
    far-future) -- counts as new. It joins the arrival-ordered tail with the
    other new rows, so an unknown age must never jump the queue.
    """
    rows = list(rows)
    if str(capability or "").strip().lower() not in AGE_RANKED:
        return rows

    # Old rows sort by age (oldest first); every other row -- valid new ones
    # and those with an unknown age -- keeps its arrival order in the tail.
    old_rows: list[tuple[float, int, Mapping[str, Any]]] = []
    new_rows: list[tuple[int, Mapping[str, Any]]] = []
    for index, row in enumerate(rows):
        created = _created_epoch(row, float(now))
        if created is not None and (float(now) - created) > AGE_PRIORITY_S:
            old_rows.append((created, index, row))
        else:
            # Unknown age (created is None) never outranks the old bucket.
            new_rows.append((index, row))
    old_rows.sort(key=lambda pair: (pair[0], pair[1]))
    new_rows.sort()
    return [row for _, _, row in old_rows] + [row for _, row in new_rows]
