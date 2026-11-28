"""MiniMax Token Plan budget: may MiniMax author, and how many review slots does it get (operator 2026-11-07).

Operator: "As to Minimax we need to limit its slots and track its usage ... Needs to be reserved as
reviewer" and "base this on prior consumption behavior".

The plan has a 5-hour window and a weekly window; both are read as "percent remaining" from
``GET /v1/coding_plan/remains`` (``~/.claude/rules/bin/minimax-quota.py``; PYTHIA logs one sample every
10 min to ``~/minimax-quota/usage.jsonl``). Measured 2026-11-06/07: one fully burned 5-hour window costs
about 10 weekly points, and the fleet burned ~2.1 weekly points per hour (66 -> 19 in 22 h) while the
sustainable rate was ~0.12/h. A fixed 30 % threshold cannot see that, so the decision is budget based:

* ``allowed_pph`` = (weekly points left - FLOOR_PTS emergency reserve) / hours to the weekly reset;
* ``actual_pph``  = weekly points dropped per hour over the trailing WINDOW_H (reaching back to the last
  sample before the window when the window holds fewer than two; a weekly reset, i.e. a rise, is not burn);
* over budget (actual > allowed) -> no authoring, MiniMax reviews only as a last resort (no other family
  available); under budget -> authoring allowed unless a fallback threshold says otherwise;
* fallbacks: weekly under TIGHT_WEEKLY_PCT (30) or the 5-hour window under TIGHT_INTERVAL_PCT (25) ->
  reviews only; weekly under STOP_WEEKLY_PCT (10) -> stop (last-resort reviews only);
* a log whose newest sample is older than STALE_S (30 min) is flagged STALE and its burn is not trusted
  (the PYTHIA timer once stopped for 22 h unnoticed); with no trustworthy burn the thresholds decide,
  and a stale reading never turns authoring ON.

Pure functions over parsed samples: no I/O, no clock reads (``now`` is always passed in).
"""

from __future__ import annotations

import calendar
import json
import os
import time
from collections.abc import Iterable
from typing import Any


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, "") or default)
    except ValueError:
        return default


FLOOR_PTS = _env_float("MM_BUDGET_FLOOR_PTS", 3.0)
WINDOW_H = _env_float("MM_BUDGET_WINDOW_H", 6.0)
ANCHOR_MAX_H = 48.0  # how far back the burn may reach for an anchor sample
MIN_SPAN_H = 0.5
STALE_S = _env_float("MM_BUDGET_STALE_S", 1800.0)
TIGHT_WEEKLY_PCT = _env_float("MM_WEEKLY_TIGHT_PCT", 30.0)
TIGHT_INTERVAL_PCT = _env_float("MM_INTERVAL_TIGHT_PCT", 25.0)
STOP_WEEKLY_PCT = _env_float("MM_WEEKLY_STOP_PCT", 10.0)

UNDER_BUDGET = "under_budget"
OVER_BUDGET = "over_budget"
TIGHT = "tight"
STOP = "stop"
UNKNOWN = "unknown"


def _epoch(text: Any) -> float | None:
    """``2026-11-13T00:02Z`` or ``2026-11-07T15:37:13Z`` -> epoch seconds (UTC), else None."""
    if isinstance(text, (int, float)) and not isinstance(text, bool):
        return float(text)
    for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%MZ"):
        try:
            return float(calendar.timegm(time.strptime(str(text), fmt)))
        except (TypeError, ValueError):
            continue
    return None


def _iso(epoch: float | None) -> str | None:
    return None if epoch is None else time.strftime("%Y-%m-%dT%H:%MZ", time.gmtime(epoch))


def parse_samples(lines: Iterable[Any]) -> list[dict]:
    """Usable samples (``state: ok`` with both percentages), oldest first.

    Accepts JSONL text lines or already-decoded dicts in the minimax-quota.py ``--log`` shape. Each sample is
    ``{"ts", "interval", "weekly", "weekly_reset"}`` (epochs / floats); anything else is skipped.
    """
    out = []
    for raw in lines:
        if isinstance(raw, str):
            raw = raw.strip()
            if not raw:
                continue
            try:
                raw = json.loads(raw)
            except ValueError:
                continue
        if not isinstance(raw, dict) or raw.get("state", "ok") != "ok":
            continue
        ts = _epoch(raw.get("ts"))
        interval, weekly = raw.get("interval_remaining_pct"), raw.get("weekly_remaining_pct")
        if ts is None or not all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in (interval, weekly)):
            continue
        out.append(
            {
                "ts": ts,
                "interval": float(interval),
                "weekly": float(weekly),
                "weekly_reset": _epoch(raw.get("weekly_reset")),
            }
        )
    out.sort(key=lambda s: s["ts"])
    return out


def allowed_rate(weekly_pct: float, hours_to_reset: float, floor: float = FLOOR_PTS) -> float:
    """Sustainable weekly points per hour: what is left above the floor, spread over the hours to the reset."""
    if hours_to_reset <= 0:
        return 0.0
    return max(0.0, float(weekly_pct) - floor) / float(hours_to_reset)


def trailing_burn(samples: list[dict], now: float, hours: float = WINDOW_H) -> tuple[float | None, float]:
    """``(weekly points per hour, span in hours)`` over the trailing window, or ``(None, span)``.

    Uses the samples inside ``[now - hours, now]``; when they cover less than half the window (a logging gap,
    e.g. the first samples after the PYTHIA timer restarted), the last sample before the window (up to
    ANCHOR_MAX_H old) anchors the measurement, so the span then says how far back the number really reaches. Rises (a weekly reset) are not burn. A span under MIN_SPAN_H is None.
    """
    past = [s for s in samples if s["ts"] <= now]
    start = now - hours * 3600.0
    inside = [s for s in past if s["ts"] >= start]
    before = [s for s in past if s["ts"] < start and s["ts"] >= now - ANCHOR_MAX_H * 3600]
    covered = (inside[-1]["ts"] - inside[0]["ts"]) / 3600.0 if len(inside) >= 2 else 0.0
    points = inside if covered >= hours / 2 else (before[-1:] + inside)
    if len(points) < 2:
        return None, 0.0
    span = (points[-1]["ts"] - points[0]["ts"]) / 3600.0
    if span < MIN_SPAN_H:
        return None, span
    dropped = sum(
        max(0.0, a["weekly"] - b["weekly"])
        for a, b in zip(points, points[1:], strict=False)
        if b["weekly"] <= a["weekly"]
    )
    return dropped / span, span


def verdict(samples: list[dict], now: float) -> dict:
    """The limiter's decision for ``now`` (see the module docstring); ``summary`` is one human line."""
    if not samples:
        return {
            "state": UNKNOWN,
            "authoring": False,
            "review_slots": 1,
            "review_last_resort": False,
            "fresh": False,
            "age_s": None,
            "weekly": None,
            "interval": None,
            "allowed_pph": None,
            "actual_pph": None,
            "span_h": 0.0,
            "projected_exhaustion": None,
            "weekly_reset": None,
            "exhausts_before_reset": None,
            "reason": "no MiniMax quota samples",
            "summary": "minimax budget UNKNOWN: no quota samples",
        }
    latest = samples[-1]
    age = now - latest["ts"]
    fresh = age <= STALE_S
    weekly, interval = latest["weekly"], latest["interval"]
    reset = latest["weekly_reset"]
    hours_left = (reset - now) / 3600.0 if reset else None
    allowed = allowed_rate(weekly, hours_left) if hours_left is not None else None
    burn, span = trailing_burn(samples, now) if fresh else (None, 0.0)
    projected = now + weekly / burn * 3600.0 if burn and burn > 0 else None
    before_reset = (projected < reset) if (projected is not None and reset) else (False if reset else None)

    if weekly < STOP_WEEKLY_PCT:
        state, why = STOP, f"weekly {weekly:g}% < {STOP_WEEKLY_PCT:g}% stop line"
    elif burn is not None and allowed is not None and burn > allowed:
        state, why = OVER_BUDGET, f"trailing burn {burn:.2f} pts/h > sustainable {allowed:.2f} pts/h"
    elif weekly < TIGHT_WEEKLY_PCT or interval < TIGHT_INTERVAL_PCT:
        state, why = (
            TIGHT,
            f"weekly {weekly:g}% / 5h {interval:g}% under the {TIGHT_WEEKLY_PCT:g}/{TIGHT_INTERVAL_PCT:g} fallback",
        )
    else:
        state, why = (
            UNDER_BUDGET,
            (
                f"trailing burn {burn:.2f} <= sustainable {allowed:.2f} pts/h"
                if burn is not None and allowed is not None
                else "burn unknown; thresholds clear"
            ),
        )
    authoring = state == UNDER_BUDGET and fresh
    if state == UNDER_BUDGET and not fresh:
        why += "; log STALE: no authoring on an old reading"
    last_resort = state in (OVER_BUDGET, STOP)
    v = {
        "state": state,
        "authoring": authoring,
        "review_slots": 0 if last_resort else 1,
        "review_last_resort": last_resort,
        "fresh": fresh,
        "age_s": age,
        "weekly": weekly,
        "interval": interval,
        "allowed_pph": allowed,
        "actual_pph": burn,
        "span_h": span,
        "projected_exhaustion": projected,
        "weekly_reset": reset,
        "exhausts_before_reset": before_reset,
        "reason": why,
    }
    sust = "?" if allowed is None else f"{allowed:.2f}"
    act = "?" if burn is None else f"{burn:.2f}"
    tail = f"exhausts ~{_iso(projected)}" if projected else "no exhaustion projected"
    v["summary"] = (
        f"minimax budget {state.upper()}: weekly {weekly:g}% (reset {_iso(reset)}), sustainable {sust} pts/h vs actual "
        f"{act} pts/h over {span:.1f} h, {tail}; authoring {'ON' if authoring else 'OFF'}, reviews "
        f"{'last resort only' if last_resort else str(v['review_slots']) + ' slot'}"
        + ("" if fresh else f"; usage log STALE ({age / 60:.0f} min old)")
    )
    return v


# ── submit-time re-pointing (operator 2026-11-07: "Fix all") ────────────────────────────────────────────────
# The bus is the one place every submitter passes (merge train, doctor, verifier, STUDIO scripts), so an
# AUTHORING job that names MiniMax while the budget says no MiniMax authoring is re-pointed there, before it is
# stored. The verdict is read from the PYTHIA usage log (the minimax-quota timer), the same data the tracker and
# the worker gate use. An unreadable log changes nothing (the worker gate still decides per attempt).

USAGE_LOG_ENV = "HIVE_MINIMAX_USAGE_LOG"
DEFAULT_USAGE_LOG = "/home/jasonperlow/minimax-quota/usage.jsonl"
REPOINT_MODEL = "deepseek-flash"
LOG_TAIL_BYTES = 400_000  # ~1100 samples, a week at 10 min
LOG_TTL_S = 60.0
_LOG_CACHE: dict[str, Any] = {}


def is_minimax_model(name: Any) -> bool:
    """``MiniMax-M3``, ``minimax-m3.1-flash``, ``minimax_flash``, ``custom.minimax/...`` -> True."""
    n = str(name or "").strip().lower()
    return bool(n) and (
        n.startswith("minimax") or n.rsplit("/", 1)[-1].startswith("minimax") or n.startswith("custom.minimax")
    )


def read_log_verdict(path: str | None = None, now: float | None = None) -> dict | None:
    """The verdict from the tail of the usage log, cached LOG_TTL_S; None when the log cannot be read."""
    target = path or os.environ.get(USAGE_LOG_ENV, "").strip() or DEFAULT_USAGE_LOG
    at = time.time() if now is None else now
    cached = _LOG_CACHE.get(target)
    if cached and at - cached[0] < LOG_TTL_S:
        return cached[1]
    try:
        with open(target, "rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            fh.seek(max(0, size - LOG_TAIL_BYTES))
            text = fh.read().decode("utf-8", "replace")
    except OSError:
        result = None
    else:
        lines = text.splitlines()
        if size > LOG_TAIL_BYTES and lines:
            lines = lines[1:]  # the first line of a tail read is partial
        result = verdict(parse_samples(lines), at)
    _LOG_CACHE[target] = (at, result)
    return result


def repoint_preferences(models: list[str] | None, decision: dict | None) -> tuple[list[str] | None, list[str]]:
    """``(new preferred_models, the MiniMax names replaced)``.

    When ``decision`` forbids MiniMax authoring, every MiniMax entry becomes REPOINT_MODEL (order kept, no
    duplicates). No decision (log unreadable) or authoring allowed: unchanged.
    """
    if not models or not decision or decision.get("authoring", True):
        return models, []
    replaced = [m for m in models if is_minimax_model(m)]
    if not replaced:
        return models, []
    out: list[str] = []
    for m in models:
        name = REPOINT_MODEL if is_minimax_model(m) else m
        if name not in out:
            out.append(name)
    return out, replaced
