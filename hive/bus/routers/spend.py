"""Read provider spend and accept opt-in, host-bound call attribution."""

import hmac
import json
import math
import os
import time
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, Header, HTTPException, Request
from fastapi.responses import JSONResponse

from hive.bus import plan_lane
from hive.bus.deps import hive_repo, require_mutation_actor
from hive.bus.domain import spend
from hive.core import minimax_budget, route_select
from hive.tools.spend_collect import month_start

router = APIRouter()


def _nonnegative(value):
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if not isinstance(value, bool) and math.isfinite(parsed) and parsed >= 0 else None


def _plan_fees(provider, now):
    monthly = _nonnegative(os.getenv(f"HIVE_{provider.upper()}_MONTHLY_FEE_USD"))
    if monthly is None:
        return {"monthly_fee_usd": None, "amortized_mtd_usd": None}
    month = datetime.fromtimestamp(now, UTC)
    year, number = (month.year + 1, 1) if month.month == 12 else (month.year, month.month + 1)
    end = datetime(year, number, 1, tzinfo=UTC).timestamp()
    start = month_start(now)
    return {"monthly_fee_usd": monthly, "amortized_mtd_usd": round(monthly * (now - start) / (end - start), 4)}


async def _plans(repo, activity, now):
    mm = minimax_budget.read_log_verdict(now=now) or {}
    try:
        state = route_select.read_state()
        mimo = (
            ((state.get("providers") or {}).get("mimo-plan") or {}) if float(state.get("expires_at", 0)) > now else {}
        )
        remaining = _nonnegative(mimo.get("daily_remaining"))
    except (OSError, ValueError, TypeError, AttributeError):
        remaining = None
    budget = _nonnegative(os.getenv("MIMO_DAILY_CREDIT_BUDGET"))
    lane = await plan_lane.status(repo)
    details = {
        "minimax": {
            "state": "ok" if mm.get("fresh") else ("stale" if mm.get("weekly") is not None else "unknown"),
            "five_hour_remaining_pct": _nonnegative(mm.get("interval")),
            "weekly_remaining_pct": _nonnegative(mm.get("weekly")),
            "weekly_reset": _nonnegative(mm.get("weekly_reset")),
        },
        "mimo": {
            "state": "ok" if remaining is not None else "unknown",
            "daily_credit_remaining": remaining,
            "daily_credit_budget": budget,
        },
        "alibaba": {
            "state": "ok" if lane["host"] else "unconfigured",
            "in_flight": lane["in_flight"] if lane["host"] else None,
            "capacity": lane["max"] if lane["host"] else None,
        },
    }
    for provider in ("openai", "anthropic"):
        if any((provider, "plan") in groups for groups in activity.values()):
            details[provider] = {"state": "observed"}
    return {
        provider: {
            **detail,
            **_plan_fees(provider, now),
            "marginal_usd": 0,
            "windows": {key: groups.get((provider, "plan")) for key, groups in activity.items()},
        }
        for provider, detail in details.items()
    }


@router.get("/v1/stats/spend/weekly")
async def weekly_spend_status():
    """Read aggregate weekly funding from the same ledger the paid admission gate consults."""
    from hive.bus import budget

    async with hive_repo().connection() as tx:
        snapshot = await budget.weekly_status(tx, time.time())
    return JSONResponse(snapshot, headers={"Cache-Control": "no-store"})


@router.get("/v1/stats/spend")
async def spend_stats():
    now = time.time()
    repo = hive_repo()
    async with repo.connection() as tx:
        metered = await spend.provider_totals(tx, now)
        activity = await spend.usage_windows(tx, now)
    for provider, item in metered.items():
        for key, window in item["windows"].items():
            usage = activity[key].get((provider, "metered")) or {}
            attributed = usage.get("attributed_usd")
            reported = window["usd"]
            window.update(
                attributed_usd=attributed,
                tokens_total=usage.get("tokens_total"),
                linked_calls=usage.get("linked_calls", 0),
                unpriced_linked_calls=usage.get("unpriced_linked_calls", 0),
                unattributed_calls=usage.get("calls", 0) - usage.get("linked_calls", 0),
                reconciliation_gap_usd=(
                    round(reported - attributed, 8)
                    if reported is not None and attributed is not None and window["coverage"] != "partial"
                    else None
                ),
            )
    return {
        "generated_at": now,
        "metered": metered,
        "plans": await _plans(repo, activity, now),
        "local": {key: groups.get(("local", "local")) for key, groups in activity.items()},
    }


@router.post("/v1/stats/spend/calls")
async def ingest_spend_calls(
    request: Request,
    actor: str = Depends(require_mutation_actor),
    x_hive_spend_token: str | None = Header(default=None),
):
    secret = os.getenv("HIVE_SPEND_INGEST_TOKEN")
    if not secret or not x_hive_spend_token or not hmac.compare_digest(secret.encode(), x_hive_spend_token.encode()):
        raise HTTPException(403, "spend ingest is disabled or the token is invalid")
    parts = actor.split(":")
    if len(parts) < 5 or parts[:3] != ["urn", "agent", "system"]:
        raise HTTPException(403, "spend ingest requires a registered system watcher")
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > 512 * 1024:
            raise HTTPException(413, "spend batch is too large")
        body.extend(chunk)
    try:
        calls = json.loads(body)
        async with hive_repo().connection() as tx:
            result = await spend.ingest(tx, parts[3], calls, time.time())
            await tx.commit()
    except (ValueError, RecursionError) as exc:
        raise HTTPException(422, "invalid spend call batch") from exc
    return result
