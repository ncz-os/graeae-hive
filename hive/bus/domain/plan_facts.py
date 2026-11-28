"""Plan-facts store: operator-recorded plan quotas and credit balances.

There is NO provider API for the Codex plan weekly quota and full-reset
tokens, the OpenAI credit grants, or the Claude API credit grant and its
monthly renewal -- they are only visible in the vendor consoles. The bus
therefore keeps a small read-only table that an operator (orchestrator
capability) records by hand; the dashboard cards read it and show ``as of``
plus a staleness mark after 36 hours.

Rows are ``{provider_family, metric, value, unit, as_of, expires_at,
source_note}``. This module is pure (no FastAPI, no DB): it validates rows,
applies the staleness window, and renders card sections. The router owns the
schema DDL and the HTTP surface.
"""

from __future__ import annotations

import json
import math
from typing import Any

#: Anything older than this is marked stale on the cards (operator 2026-11-21).
STALE_AFTER_SECONDS = 36 * 3600

#: The metric names a card understands. Unknown names are still kept (the
#: endpoint is an open operator log), but the card sections below name the
#: documented ones.
KNOWN_METRICS: frozenset[str] = frozenset(
    {
        # Codex (tool) — ChatGPT plan via OAuth
        "weekly_quota_remaining_pct",
        "weekly_quota_reset_at",
        "full_reset_tokens_remaining",
        "full_reset_tokens_expires_at",
        # GPT (OpenAI API) — API credit grants
        "credit_grant_balance_usd",
        "credit_grant_expires_at",
        # Claude (tool) — Claude Code sessions
        "sessions_online",
        # Anthropic (API) — Claude API credit
        "credit_remaining_usd",
        "credit_expires_at",
        "daily_pace_usd",
    }
)

REQUIRED_FIELDS = ("provider_family", "metric", "value", "unit", "as_of", "expires_at", "source_note")

#: provider_family -> the card metrics displayed (order matters).
CARD_METRICS: dict[str, tuple[str, ...]] = {
    "codex": (
        "weekly_quota_remaining_pct",
        "weekly_quota_reset_at",
        "full_reset_tokens_remaining",
        "full_reset_tokens_expires_at",
    ),
    "openai": (
        "credit_grant_balance_usd",
        "credit_grant_expires_at",
    ),
    "claude-code": (
        "sessions_online",
    ),
    "anthropic": (
        "credit_remaining_usd",
        "credit_expires_at",
        "daily_pace_usd",
    ),
}


def _finite_number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) else None


def parse_row(raw: Any) -> dict | None:
    """Validate and normalize one plan-fact row; None when malformed.

    ``value`` must be a finite number (never a string like ``'unknown'``).
    ``expires_at`` is an epoch float or null. ``provider_family`` and
    ``metric`` must be non-empty strings.
    """
    if not isinstance(raw, dict):
        return None
    family = raw.get("provider_family")
    metric = raw.get("metric")
    if not isinstance(family, str) or not family.strip():
        return None
    if not isinstance(metric, str) or not metric.strip():
        return None
    value = _finite_number(raw.get("value"))
    if value is None:
        return None
    unit = raw.get("unit")
    if not isinstance(unit, str):
        unit = ""
    as_of = _finite_number(raw.get("as_of"))
    if as_of is None:
        return None
    expires_at = raw.get("expires_at")
    if expires_at is not None:
        expires_at = _finite_number(expires_at)
    note = raw.get("source_note")
    if note is not None and not isinstance(note, str):
        note = json.dumps(note) if isinstance(note, (dict, list)) else str(note)
    return {
        "provider_family": family.strip().lower(),
        "metric": metric.strip().lower(),
        "value": value,
        "unit": unit.strip(),
        "as_of": as_of,
        "expires_at": expires_at,
        "source_note": note.strip() if isinstance(note, str) else None,
    }


def with_stale(flags: list[dict], now: float) -> list[dict]:
    """Add ``stale`` (True past :data:`STALE_AFTER_SECONDS`) to each flag.

    A missing ``as_of`` defaults to ``now`` (fresh), never to epoch 0, which
    would mark every row stale.
    """
    out = []
    for row in flags:
        row = dict(row)
        try:
            as_of = float(row.get("as_of") or now)
        except (TypeError, ValueError):
            as_of = now
        row["stale"] = (now - as_of) > STALE_AFTER_SECONDS
        out.append(row)
    return out


def group_by_family(flags: list[dict]) -> dict[str, list[dict]]:
    grouped: dict[str, list[dict]] = {}
    for row in flags:
        grouped.setdefault(row.get("provider_family", ""), []).append(row)
    return grouped


def card_section(family: str, flags: list[dict], now: float, reason: str | None = None) -> dict:
    """One card's plan section.

    Returns ``{"available": bool, "as_of": float | None, "stale": bool,
    "facts": [row...], "reason": str | None}``. ``reason`` explains an explicit
    ``no data`` state (e.g. ``"no collector running"``) when the source is
    missing; it is shown verbatim by the card.
    """
    rows = [r for r in flags if r.get("provider_family") == family]
    if not rows:
        return {"available": False, "as_of": None, "stale": False, "facts": [], "reason": reason}
    enriched = with_stale(rows, now)
    return {
        "available": True,
        "as_of": max(float(r["as_of"]) for r in enriched),
        "stale": any(r["stale"] for r in enriched),
        "facts": enriched,
        "reason": None,
    }
