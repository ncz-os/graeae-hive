"""Live API usage per provider: what every host's zoder ledger spent, bucketed by minute (operator 2026-11-09).

Operator: "the API dashboard view (how many sessions and tokens are being spent per API) and local model
activity". Each fleet host runs a small shipper that reads its own ``~/.zoder/ledger.jsonl`` from a saved byte
offset, sums the new rows into ``(minute, provider, model)`` buckets and posts them here. The bus keeps one row
per ``(host, minute, provider, model)`` in the control-plane store and a per-host cursor, so a retried post never
counts twice: a batch that starts before the stored offset is a duplicate (accepted, nothing applied) unless the
ledger was replaced (a new ``ledger_id`` starting at offset 0).

Costs: the ledger's ``cost_usd`` when zoder priced the call, else the master registry price times the tokens
(``estimated``), else unknown. Never a stand-in price.
"""

from __future__ import annotations

import re
import sqlite3
import time
from collections.abc import Callable, Iterable, Mapping
from typing import Any

DDL = """
CREATE TABLE IF NOT EXISTS api_usage_minute (
  host TEXT NOT NULL,
  minute INTEGER NOT NULL,
  provider TEXT NOT NULL,
  model TEXT NOT NULL,
  location TEXT,
  calls INTEGER NOT NULL DEFAULT 0,
  tokens_in INTEGER NOT NULL DEFAULT 0,
  tokens_out INTEGER NOT NULL DEFAULT 0,
  cache_tokens INTEGER NOT NULL DEFAULT 0,
  cost_usd REAL NOT NULL DEFAULT 0,
  cost_unknown_calls INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (host, minute, provider, model)
);
CREATE INDEX IF NOT EXISTS idx_api_usage_minute ON api_usage_minute(minute);
CREATE TABLE IF NOT EXISTS api_usage_cursor (
  host TEXT PRIMARY KEY,
  ledger_id TEXT,
  ledger_offset INTEGER,
  updated_at REAL
);
"""

#: Rows older than this are dropped on ingest (the panel shows 24 h; a week keeps a trend).
RETENTION_SEC = 8 * 86400
#: Windows the summary reports, in seconds.
WINDOWS = {"5m": 300, "1h": 3600, "24h": 86400}
#: A bucket may not claim more than this many calls (a corrupt post must not poison the totals).
MAX_CALLS_PER_BUCKET = 100_000
#: A bucket's minute may not lie further ahead of the bus clock than this. Retention deletes rows by
#: ``minute < cutoff``, so a row from a shipper with a wrong clock (years ahead) would never be deleted;
#: ordinary skew is seconds, so a day of slack refuses nothing real.
MAX_FUTURE_SEC = 86400
_NAME = re.compile(r"^[A-Za-z0-9._:/@+-]{1,128}$")
_LOCATIONS = {"local", "api"}


class UsageError(ValueError):
    """A malformed ingest payload (HTTP 422)."""


async def _maybe(value: Any) -> Any:
    return await value if hasattr(value, "__await__") else value


async def ensure_schema(tx: Any) -> None:
    for statement in (part.strip() for part in DDL.split(";")):
        if statement:
            await _maybe(tx.execute(statement))


async def _fetchall(tx: Any, sql: str, params: tuple = ()) -> list[tuple]:
    cursor = await _maybe(tx.execute(sql, params))
    rows = await _maybe(cursor.fetchall())
    return [tuple(r) for r in rows or []]


def _name(value: Any, field: str) -> str:
    text = str(value or "").strip()
    if not _NAME.match(text):
        raise UsageError(f"{field}: {text[:40]!r} is not a valid name")
    return text


def _count(value: Any, field: str, cap: int | None = None) -> int:
    try:
        n = int(value or 0)
    except (TypeError, ValueError) as exc:
        raise UsageError(f"{field}: not an integer") from exc
    if n < 0 or (cap is not None and n > cap):
        raise UsageError(f"{field}: {n} out of range")
    return n


def _buckets(raw: Iterable[Mapping[str, Any]], *, now_minute: int) -> list[tuple]:
    out = []
    for b in raw:
        if not isinstance(b, Mapping):
            raise UsageError("bucket: not an object")
        minute = _count(b.get("minute"), "minute")
        if minute > now_minute + MAX_FUTURE_SEC // 60:
            raise UsageError(f"minute: {minute} is more than {MAX_FUTURE_SEC // 60} minutes in the future")
        location = str(b.get("location") or "api").strip().lower()
        if location not in _LOCATIONS:
            raise UsageError(f"location: {location[:20]!r} is not local|api")
        try:
            cost = float(b.get("cost_usd") or 0.0)
        except (TypeError, ValueError) as exc:
            raise UsageError("cost_usd: not a number") from exc
        if cost < 0 or cost > 10_000:
            raise UsageError("cost_usd: out of range")
        out.append(
            (
                minute,
                _name(b.get("provider"), "provider"),
                _name(b.get("model"), "model"),
                location,
                _count(b.get("calls"), "calls", MAX_CALLS_PER_BUCKET),
                _count(b.get("tokens_in"), "tokens_in"),
                _count(b.get("tokens_out"), "tokens_out"),
                _count(b.get("cache_tokens"), "cache_tokens"),
                cost,
                _count(b.get("cost_unknown_calls"), "cost_unknown_calls", MAX_CALLS_PER_BUCKET),
            )
        )
    return out


async def ingest(tx: Any, payload: Mapping[str, Any], *, now: float | None = None) -> dict[str, Any]:
    """Apply one shipper batch. Returns ``{"applied": n, "offset": stored_offset, "duplicate": bool}``."""
    stamp = time.time() if now is None else float(now)
    host = _name(payload.get("host"), "host").lower()
    ledger_id = _name(payload.get("ledger_id"), "ledger_id")
    start = _count(payload.get("offset_from"), "offset_from")
    end = _count(payload.get("offset_to"), "offset_to")
    if end < start:
        raise UsageError("offset_to is before offset_from")
    rows = _buckets(payload.get("buckets") or [], now_minute=int(stamp // 60))
    await ensure_schema(tx)
    found = await _fetchall(tx, "SELECT ledger_id, ledger_offset FROM api_usage_cursor WHERE host=?", (host,))
    if found:
        stored_id, stored_offset = found[0][0], int(found[0][1] or 0)
        same = stored_id == ledger_id
        if same and start < stored_offset:
            # a retry of a batch already applied (or one that overlaps it): count nothing, tell the shipper
            return {"applied": 0, "offset": stored_offset, "duplicate": True}
        if not same and start != 0:
            raise UsageError("a new ledger_id must start at offset 0")
    for minute, provider, model, location, calls, tin, tout, cache, cost, unknown in rows:
        await _maybe(
            tx.execute(
                "INSERT INTO api_usage_minute (host, minute, provider, model, location, calls, tokens_in, tokens_out, "
                "cache_tokens, cost_usd, cost_unknown_calls) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(host, minute, provider, model) DO UPDATE SET calls=calls+excluded.calls, "
                "tokens_in=tokens_in+excluded.tokens_in, tokens_out=tokens_out+excluded.tokens_out, "
                "cache_tokens=cache_tokens+excluded.cache_tokens, cost_usd=cost_usd+excluded.cost_usd, "
                "cost_unknown_calls=cost_unknown_calls+excluded.cost_unknown_calls, location=excluded.location",
                (host, minute, provider, model, location, calls, tin, tout, cache, cost, unknown),
            )
        )
    await _maybe(
        tx.execute(
            "INSERT INTO api_usage_cursor (host, ledger_id, ledger_offset, updated_at) VALUES (?, ?, ?, ?) "
            "ON CONFLICT(host) DO UPDATE SET ledger_id=excluded.ledger_id, ledger_offset=excluded.ledger_offset, "
            "updated_at=excluded.updated_at",
            (host, ledger_id, end, stamp),
        )
    )
    cursor = await _maybe(
        tx.execute("DELETE FROM api_usage_minute WHERE minute < ?", (int((stamp - RETENTION_SEC) // 60),))
    )
    if int(getattr(cursor, "rowcount", 0) or 0) > 0:
        # a DELETE only frees pages inside the file; one bounded vacuum step hands them back (a no-op on
        # a store that is not INCREMENTAL yet, see hive.cp.store._open_cp_db)
        from hive.cp import store  # local import: store imports the schema modules, not this one

        await store.reclaim_pages(tx)
    commit = getattr(tx, "commit", None)
    if commit is not None:
        await _maybe(commit())
    return {"applied": len(rows), "offset": end, "duplicate": False}


def _registry_price(model: str) -> tuple[float, float] | None:
    from hive.cp import routes as cp_routes

    return cp_routes.registry_price(model)


async def summary(
    tx: Any,
    *,
    now: float | None = None,
    price_for: Callable[[str], tuple[float, float] | None] | None = None,
) -> dict[str, Any]:
    """Per-provider totals for each window, per-host split for the last hour, and a 60-minute token series."""
    stamp = time.time() if now is None else float(now)
    price = price_for or _registry_price
    try:
        rows = await _fetchall(
            tx,
            "SELECT host, minute, provider, model, location, calls, tokens_in, tokens_out, cache_tokens, cost_usd, "
            "cost_unknown_calls FROM api_usage_minute WHERE minute >= ?",
            (int((stamp - WINDOWS["24h"]) // 60),),
        )
        cursors = await _fetchall(tx, "SELECT host, updated_at FROM api_usage_cursor")
    except sqlite3.OperationalError as exc:
        # no table yet: nothing shipped, an empty answer. Anything else (an I/O error, a lock) is a fault:
        # before 2026-11-11 every exception read as "nothing shipped" and the panel showed empty for good.
        if "no such table" not in str(exc).lower():
            raise
        rows, cursors = [], []
    now_minute = int(stamp // 60)
    from hive.core.model_registry import load_registry

    registry = load_registry()
    prices: dict[str, tuple[float, float] | None] = {}
    providers: dict[str, dict[str, Any]] = {}
    for host, minute, provider, model, location, calls, tin, tout, cache, cost, unknown in rows:
        entry = providers.setdefault(
            provider,
            {
                "provider": provider,
                "location": location or "api",
                "models": set(),
                "windows": {w: _zero() for w in WINDOWS},
                "hosts_1h": {},
                "series_60m": [0] * 60,
            },
        )
        entry["plan"] = provider in registry.plans
        # Concurrency cap is a provider-level attribute and should be surfaced even when the provider has no
        # model rows in the current usage window.
        cap = registry.concurrency_caps.get(provider)
        if cap is not None:
            entry["concurrency_cap"] = cap
        entry["models"].add(model)
        # tokens per model over the 24 h window: the panel lists the models that carried traffic first
        # (2026-11-11: an EIH catalog probe left 50 zero-token rows and the panel named three of those)
        per_model = entry.setdefault("model_tokens", {})
        per_model[model] = per_model.get(model, 0) + int(tin or 0) + int(tout or 0)
        estimate = 0.0
        if unknown:
            if model not in prices:
                prices[model] = price(model)
            found = prices[model]
            if found:
                # registry price per MTok applied to the unpriced share of the bucket's tokens
                share = unknown / max(int(calls), 1)
                estimate = share * (tin * found[0] + tout * found[1]) / 1e6
        age = (now_minute - int(minute)) * 60
        for window, span in WINDOWS.items():
            if age < span:
                w = entry["windows"][window]
                w["calls"] += calls
                w["tokens_in"] += tin
                w["tokens_out"] += tout
                w["cache_tokens"] += cache
                w["cost_usd"] += cost
                w["estimated_usd"] += estimate
                w["cost_unknown_calls"] += unknown if not (unknown and estimate) else 0
        if age < WINDOWS["1h"]:
            h = entry["hosts_1h"].setdefault(host, _zero())
            h["calls"] += calls
            h["tokens_in"] += tin
            h["tokens_out"] += tout
            idx = 59 - (now_minute - int(minute))
            if 0 <= idx < 60:
                entry["series_60m"][idx] += tin + tout
    listed = []
    for entry in providers.values():
        entry.setdefault("plan", False)
        tokens = entry.get("model_tokens") or {}
        entry["models"] = sorted(entry["models"], key=lambda m: (-tokens.get(m, 0), m))
        entry["model_tokens"] = {m: tokens.get(m, 0) for m in entry["models"]}
        for w in entry["windows"].values():
            w["cost_usd"] = round(w["cost_usd"], 4)
            w["estimated_usd"] = round(w["estimated_usd"], 4)
        listed.append(entry)
    listed.sort(
        key=lambda e: (e["location"] != "api", -e["windows"]["1h"]["tokens_in"] - e["windows"]["1h"]["tokens_out"])
    )
    return {
        "generated_at": stamp,
        "providers": listed,
        "shippers": {str(h): float(t or 0) for h, t in cursors},
    }


def _zero() -> dict[str, Any]:
    return {
        "calls": 0,
        "tokens_in": 0,
        "tokens_out": 0,
        "cache_tokens": 0,
        "cost_usd": 0.0,
        "estimated_usd": 0.0,
        "cost_unknown_calls": 0,
    }
