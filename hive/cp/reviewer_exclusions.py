"""Why a reviewer route is not offered right now (2026-11-15, RV-HV-001 finding B).

The live evidence showed ``reviewer_unavailable`` decisions saying only "no
non-author route with headroom (burned, saturated or excluded)" while worker
slots idled: the operator could not see WHICH routes were dropped and WHY
(burned budget, saturated count vs cap, excluded family, a paused seat).

This module owns the one classifier
:func:`exclusion_reasons_for_route`, used by both readers of the exclusion
lists -- :func:`hive.cp.reviewer.candidate_routes_excluded` (the decision
payload) and :func:`hive.cp.routes.routes_excluded` (the dashboard). Every
reason names the mechanism and the current count vs cap where one applies, so
the answer is actionable ("raise the cap", "wait for the burn to clear") rather
than a wall.

Nothing here picks a route or changes a concurrency: classification is pure.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any


def legacy_headroom_reason(route: Any, now: float) -> str:
    """Preserve the existing decision code and signal for older consumers."""
    signal = str(route.last_signal or "").strip()
    suffix = f":{signal}" if signal and signal != "ok" else ""
    if route.is_burned(now):
        return "burned" + suffix
    if route.is_saturated(now):
        return "saturated" + suffix
    return "no_free_slot"


def headroom_reason(route: Any, now: float) -> str | None:
    """Return None when the route has review slots, otherwise its headroom reason.

    A route with ``concurrency == 0`` is never routable ("operator-only" such
    as the confined local Codex worker): that is named, not hidden behind a
    "0 of 0" count.
    """
    try:
        cap = int(getattr(route, "concurrency", 0) or 0)
        busy = int(getattr(route, "in_flight", 0) or 0)
        saturated_until = float(getattr(route, "saturated_until") or 0.0) or None
        burned_until = float(getattr(route, "burned_until") or 0.0) or None
    except (TypeError, ValueError):
        return None
    now_f = float(now)
    if burned_until is not None and now_f < burned_until:
        return f"burned_budget_until_({burned_until:.0f})"
    if saturated_until is not None and now_f < saturated_until:
        return f"saturated_({busy}_of_{cap})_until_({saturated_until:.0f})"
    if cap <= 0:
        return "no_slots_(concurrency_0_operator_only)"
    if busy >= cap:
        return f"saturated_({busy}_of_{cap})"
    return None


def flag_reason(flags: Mapping[str, Any] | None, *, seat_live: bool = False) -> str | None:
    """The roster-flag exclusion (``opt_in`` / ``operator_only``), else ``None``."""
    if not isinstance(flags, Mapping):
        return None
    if isinstance(flags.get("seat"), Mapping) and not seat_live:
        return "paused_seat"
    if flags.get("opt_in") and not seat_live:
        return "opt_in_route_not_live"
    if flags.get("operator_only"):
        return "operator_only_route"
    return None


def exclusion_reasons_for_route(
    route: Any,
    *,
    now: float,
    blocked_families: Iterable[str] = (),
    minimax_spent: bool = False,
    is_minimax: bool = False,
    engine_ok: bool = True,
    is_engine_gated: bool = False,
    seat_live: bool = False,
    reviewable: bool = True,
    min_strength: float | None = None,
    strength: float | None = None,
    budget_blocked: bool = False,
    tier_ineligible: bool = False,
    author_families: Iterable[str] = (),
) -> list[str]:
    """Every exclusion that applies to ``route`` right now, in pick order.

    ``[]`` means the route would be offered (subject to its own headroom).
    ``min_strength`` is the floor asked for this row: when it is not None and
    the route's score (``strength``) is unknown or below it, that is named.
    """
    out: list[str] = []
    family = str(getattr(route, "family", "") or "").strip().lower()
    blocked = {str(f).strip().lower() for f in blocked_families if str(f or "").strip()}
    if not family or family in blocked:
        out.append("family_excluded" if not family else f"family_excluded_({family})")
    if minimax_spent and is_minimax:
        out.append("minimax_token_plan_spent")
    if not engine_ok and is_engine_gated:
        out.append("engine_gated_(no_engine_room)")
    flag = flag_reason(getattr(route, "flags", None), seat_live=seat_live)
    if flag:
        out.append(flag)
    if min_strength is not None:
        if strength is None:
            out.append("unscored_below_floor")
        elif strength < min_strength:
            out.append(f"below_strength_floor_({strength:.3f}<{min_strength:g})")
    if budget_blocked:
        out.append("monthly_budget_blocked")
    if tier_ineligible:
        out.append("below_tier_review_floor")
    if not seat_live and not reviewable:
        out.append("not_reviewable_for_repo")
    headroom = headroom_reason(route, now)
    if headroom:
        out.append(headroom)
    authors = {str(f).strip().lower() for f in author_families if str(f or "").strip()}
    if family and family in authors:
        out.append("author_family")
    return out
