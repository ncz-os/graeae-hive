"""Poll organization cost reports and DeepSeek balance into the bus database."""

from __future__ import annotations

import asyncio
import json
import math
import os
import time
from datetime import UTC, datetime
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener

from hive.persistence.factory import get_hive_repository

DAY = 86400
DEEPSEEK_AVAILABLE = "available"
# Exact marker written by the collector that stored refusals with balances as 'ok'.
DEEPSEEK_UNAVAILABLE_REPORT = '{"is_available":false}'
# Ten-minute collector, 30s jitter, default timer accuracy and 180s service limit.
DEEPSEEK_BALANCE_TTL = 15 * 60
PROVIDERS = ("deepseek", "muse", "anthropic", "openai")
KEY_NAMES = {
    "deepseek": ("DEEPSEEK_API_KEY",),
    "muse": ("MUSE_API_KEY", "META_API_KEY", "MODEL_API_KEY"),
    "anthropic": ("ANTHROPIC_ADMIN_API_KEY", "ANTHROPIC_ADMIN_KEY", "ANTHROPIC_API_KEY"),
    "openai": ("OPENAI_ADMIN_KEY", "OPENAI_ADMIN_API_KEY", "OPENAI_API_KEY"),
}


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def fetch_json(url, headers):
    with build_opener(_NoRedirect()).open(Request(url, headers=headers), timeout=8) as response:
        return json.loads(response.read(4 * 1024 * 1024))


def day_start(stamp):
    return int(stamp // DAY) * DAY


def month_start(stamp):
    return int(datetime.fromtimestamp(stamp, UTC).replace(day=1, hour=0, minute=0, second=0, microsecond=0).timestamp())


def _iso(stamp):
    return datetime.fromtimestamp(stamp, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _amount(value):
    amount = float(value)
    if isinstance(value, bool) or not math.isfinite(amount) or abs(amount) > 1e12:
        raise ValueError("invalid monetary amount")
    return amount


def daily_costs(provider, key, stamp, fetch):
    start = min(month_start(stamp), day_start(stamp) - 8 * DAY)
    if provider == "anthropic":
        url = "https://api.anthropic.com/v1/organizations/cost_report"
        headers = {"x-api-key": key, "anthropic-version": "2026-10-21"}
        params = {"starting_at": _iso(start), "bucket_width": "1d", "limit": 31}
    else:
        url = "https://api.openai.com/v1/organization/costs"
        headers = {"Authorization": f"Bearer {key}"}
        params = {"start_time": start, "bucket_width": "1d", "limit": 32}

    costs = {}
    seen_pages = set()
    for _ in range(20):
        data = fetch(url + "?" + urlencode(params), headers)
        for bucket in data["data"]:
            if provider == "anthropic":
                day = int(datetime.fromisoformat(bucket["starting_at"]).timestamp())
                amounts = ((row["amount"], row["currency"]) for row in bucket["results"])
                divisor = 100
            else:
                day = int(bucket["start_time"])
                amounts = ((row["amount"]["value"], row["amount"]["currency"]) for row in bucket["results"])
                divisor = 1
            if day != day_start(day) or not start <= day <= day_start(stamp):
                raise ValueError("invalid report day")
            for amount, currency in amounts:
                if currency.lower() != "usd":
                    raise ValueError("unexpected report currency")
                costs[day] = costs.get(day, 0.0) + _amount(amount) / divisor
        if not data["has_more"]:
            return costs
        cursor = data["next_page"]
        if not cursor or cursor in seen_pages:
            raise ValueError("invalid report pagination")
        seen_pages.add(cursor)
        params["page"] = cursor
    raise ValueError("report pagination limit exceeded")


def _deepseek_usd(data):
    usd = [row for row in data["balance_infos"] if row["currency"].upper() == "USD"]
    if len(usd) != 1:
        raise ValueError("one USD balance is required")
    balance = _amount(usd[0]["total_balance"])
    if balance < 0:
        raise ValueError("invalid balance")
    return balance


def read_provider(provider, stamp, *, env=None, fetch=fetch_json):
    """Return the stored state, USD balance, and daily costs or DeepSeek availability evidence."""
    env = os.environ if env is None else env
    key = next((env[name].strip() for name in KEY_NAMES[provider] if env.get(name, "").strip()), "")
    if not key:
        return "unconfigured", None, None
    if provider == "muse":
        # No verified Meta developer usage/cost endpoint is available.
        return "unknown", None, None
    try:
        if provider == "deepseek":
            data = fetch("https://api.deepseek.com/user/balance", {"Authorization": f"Bearer {key}"})
            if type(data["is_available"]) is not bool:
                raise ValueError("invalid availability flag")
            if data["is_available"]:
                return "ok", _deepseek_usd(data), '{"is_available":true}'
            # Cash observations remain useful for accounting even if the provider refuses calls.
            try:
                balance = _deepseek_usd(data)
            except (ValueError, KeyError, TypeError, AttributeError, OverflowError):
                balance = None
            return "unavailable", balance, None
        report = daily_costs(provider, key, stamp, fetch)
        return "ok", None, json.dumps(report, separators=(",", ":"), allow_nan=False)
    except (URLError, OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError):
        return "error", None, None


def reported_state(provider, state, report):
    """Normalize older DeepSeek rows when reading snapshot history."""
    if provider == "deepseek":
        if state == "ok" and report == DEEPSEEK_UNAVAILABLE_REPORT:
            return "unavailable"
        if state == DEEPSEEK_AVAILABLE:
            return "ok"
    return state


async def collect(repo, *, stamp=None, env=None, fetch=fetch_json):
    stamp = time.time() if stamp is None else stamp
    readings = await asyncio.gather(
        *(asyncio.to_thread(read_provider, provider, stamp, env=env, fetch=fetch) for provider in PROVIDERS)
    )
    from hive.bus.budget_alerts import commit_status

    async with repo.connection() as tx:
        await repo.lock_provider_slots(tx)
        # Correct explicit historical refusals for readers that filter on state alone.
        await tx.execute(
            "UPDATE hive_spend_snapshots SET state='unavailable' "
            "WHERE provider='deepseek' AND state='ok' AND daily_report=?",
            (DEEPSEEK_UNAVAILABLE_REPORT,),
        )
        for provider, reading in zip(PROVIDERS, readings, strict=True):
            await tx.execute(
                "INSERT INTO hive_spend_snapshots (provider, sampled_at, state, balance_usd, daily_report) "
                "VALUES (?,?,?,?,?)",
                (provider, stamp, *reading),
            )
            await tx.execute(
                "DELETE FROM hive_spend_snapshots WHERE provider=? AND sampled_at < ?", (provider, stamp - 40 * DAY)
            )
        await commit_status(repo, tx, stamp)
    return {p: state for p, (state, _, _) in zip(PROVIDERS, readings, strict=True)}


def main():
    async def run():
        repo = get_hive_repository()
        try:
            return await collect(repo)
        finally:
            await repo.close()

    try:
        states = asyncio.run(run())
    except Exception:
        # DSN and provider exception strings can include credentials.
        print("Spend collection could not store provider snapshots.")
        return 1
    print(" ".join(f"{provider}={state}" for provider, state in states.items()))
    return int("error" in states.values())


if __name__ == "__main__":
    raise SystemExit(main())
