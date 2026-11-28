"""Measured health of a review route: rolling success, demotion, hourly history (2026-11-02).

Operator: "EIH is not reliable at all hours", and the measured EIH data
(n=470, Nemotron Ultra) does not follow the clock: 84% success 00-06 ET,
91% 09-17, 50% 21-24, while GLM-5.3 was 36/36 one evening and 3/11 that
night. So nothing here is a time-of-day RULE. Two measured things only:

* the LAST ``WINDOW`` calls of a route (in memory): a route whose success
  rate falls under ``DEMOTE_BELOW`` (with at least ``MIN_SAMPLES`` calls) is
  DEMOTED to "probe only" -- one trial call at a time, at most one per
  ``TRIAL_EVERY_SEC`` -- until a trial succeeds, which clears its history;
* per-route, per-UTC-hour buckets in the doctor's durable state (7-day
  rolling window, at most ``MAX_BUCKETS`` per route), read by ET hour of day
  as a SOFT PRIOR for route order (never to skip a route: the breaker and the
  live success rate stay the gate) and summarised on the stats line.

A bucket is keyed by the epoch of its UTC hour, so a DST change never merges
two different hours; the ET hour of day is derived from that epoch with
``zoneinfo`` when it is read.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from collections.abc import Callable
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
WINDOW = 20
MIN_SAMPLES = 4
DEMOTE_BELOW = 0.5
TRIAL_EVERY_SEC = 300.0
HISTORY_SEC = 7 * 86400.0
MAX_BUCKETS = 7 * 24
MAX_LATENCIES_PER_BUCKET = 20
#: A bucket with fewer calls than this says nothing about its hour.
PRIOR_MIN_CALLS = 3


def et_hour(epoch: float) -> int:
    """The America/New_York hour of day of ``epoch`` (DST-aware)."""
    return datetime.fromtimestamp(float(epoch), tz=ET).hour


def hour_start(epoch: float) -> int:
    return int(float(epoch) // 3600) * 3600


def _quantile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(round(q * (len(ordered) - 1)))))
    return ordered[index]


class RouteHealth:
    """Thread-safe health book for the doctor's review routes."""

    def __init__(self, state: Any = None, *, clock: Callable[[], float] | None = None):
        self.state = state
        self.clock = clock or time.time
        self._lock = threading.RLock()
        self.recent: dict[str, deque] = {}
        self.demoted: dict[str, bool] = {}
        self.trial_at: dict[str, float] = {}
        self.trial_running: dict[str, bool] = {}

    # -- recording ---------------------------------------------------------
    def _key(self, route_id: str) -> str:
        return f"route_health:{route_id}"

    def history(self, route_id: str) -> dict[str, list]:
        raw = self.state.value(self._key(route_id)) if self.state is not None and hasattr(self.state, "value") else None
        return {str(k): list(v) for k, v in raw.items()} if isinstance(raw, dict) else {}

    def record(self, route_id: str, ok: bool, latency: float, *, now: float | None = None) -> None:
        """One call's outcome: the rolling window, the demotion flag and the hourly bucket."""
        now = self.clock() if now is None else float(now)
        with self._lock:
            calls = self.recent.setdefault(route_id, deque(maxlen=WINDOW))
            if self.trial_running.pop(route_id, False) and ok:
                calls.clear()  # a successful trial ends the demotion with a clean slate
                self.demoted[route_id] = False
            calls.append((bool(ok), float(latency)))
            n = len(calls)
            rate = sum(1 for good, _ in calls if good) / n
            if n >= MIN_SAMPLES and rate < DEMOTE_BELOW:
                self.demoted[route_id] = True
            if self.state is None or not hasattr(self.state, "set_value"):
                return
            buckets = {k: v for k, v in self.history(route_id).items() if now - float(k) < HISTORY_SEC and len(v) == 3}
            key = str(hour_start(now))
            good, bad, lats = buckets.get(key, [0, 0, []])
            lats = [*list(lats), round(float(latency), 2)][-MAX_LATENCIES_PER_BUCKET:]
            buckets[key] = [int(good) + (1 if ok else 0), int(bad) + (0 if ok else 1), lats]
            if len(buckets) > MAX_BUCKETS:
                for old in sorted(buckets, key=float)[: len(buckets) - MAX_BUCKETS]:
                    del buckets[old]
            self.state.set_value(self._key(route_id), buckets, ttl=HISTORY_SEC + 86400.0)

    # -- the gate ------------------------------------------------------------
    def is_demoted(self, route_id: str) -> bool:
        with self._lock:
            return bool(self.demoted.get(route_id))

    def trial_allowed(self, route_id: str, *, now: float | None = None) -> bool:
        """A demoted route may take ONE trial call, at most one per ``TRIAL_EVERY_SEC``."""
        now = self.clock() if now is None else float(now)
        with self._lock:
            if self.trial_running.get(route_id):
                return False
            return now - self.trial_at.get(route_id, float("-inf")) >= TRIAL_EVERY_SEC

    def take_trial(self, route_id: str, *, now: float | None = None) -> bool:
        now = self.clock() if now is None else float(now)
        with self._lock:
            if not self.trial_allowed(route_id, now=now):
                return False
            self.trial_at[route_id] = now
            self.trial_running[route_id] = True
            return True

    def release_trial(self, route_id: str) -> None:
        """The trial was not made after all (the call never happened)."""
        with self._lock:
            self.trial_running.pop(route_id, None)

    # -- the prior -----------------------------------------------------------
    def hourly(self, route_id: str, *, now: float | None = None) -> dict[int, tuple[int, int, list[float]]]:
        """``{et_hour: (ok, failed, latencies)}`` over the rolling window."""
        now = self.clock() if now is None else float(now)
        out: dict[int, tuple[int, int, list[float]]] = {}
        for key, (good, bad, lats) in self.history(route_id).items():
            if now - float(key) >= HISTORY_SEC:
                continue
            hour = et_hour(float(key))
            g, b, ls = out.get(hour, (0, 0, []))
            out[hour] = (g + int(good), b + int(bad), [*ls, *[float(x) for x in lats]])
        return out

    def prior(self, route_id: str, *, now: float | None = None) -> float:
        """Success rate this route measured in the current ET hour of day (0.5 when unknown).

        Used to ORDER routes only: a low prior never makes a route ineligible."""
        now = self.clock() if now is None else float(now)
        good, bad, _ = self.hourly(route_id, now=now).get(et_hour(now), (0, 0, []))
        return good / (good + bad) if good + bad >= PRIOR_MIN_CALLS else 0.5

    def summary(self, route_id: str, *, now: float | None = None) -> str:
        """``rid:ok=a/n p50=..s demoted best=[h:rate] worst=[h:rate]`` (compact)."""
        with self._lock:
            calls = list(self.recent.get(route_id) or [])
            demoted = bool(self.demoted.get(route_id))
        hours = self.hourly(route_id, now=now)
        lats = [lat for _g, _b, ls in hours.values() for lat in ls]
        p50, p90 = _quantile(lats, 0.5), _quantile(lats, 0.9)
        rated = sorted(
            ((g / (g + b), h) for h, (g, b, _ls) in hours.items() if g + b >= PRIOR_MIN_CALLS),
            key=lambda x: (-x[0], x[1]),
        )
        part = [f"{route_id}:ok={sum(1 for ok, _ in calls if ok)}/{len(calls)}"]
        if p50 is not None:
            part.append(f"p50={p50:.0f}s p90={p90:.0f}s")
        if demoted:
            part.append("probe-only")
        if rated:
            part.append("best=" + ",".join(f"{h:02d}h:{r:.0%}" for r, h in rated[:2]))
            part.append("worst=" + ",".join(f"{h:02d}h:{r:.0%}" for r, h in rated[::-1][:2]))
        return " ".join(part)
