"""Route ledger: the reviewer-capable model routes and what their providers said back.

WORK-BREAKDOWN rank 8. A route is one (model, family, provider, location)
the reviewer loop may send a review to. The static half comes from the
reviewer roster (``hive/core/reviewer-roster.json``, read through
:mod:`hive.review_queue`); the dynamic half is this ledger: ``in_flight``,
``saturated_until`` (a 429 / overload window), ``burned_until`` (credit or
quota spent) and the last provider signal.

Rules this module encodes:

* **Prices come from the model registry only.** :func:`registry_price` asks
  :func:`hive.core.model_registry.price_for`; a model the registry does not
  list has ``price_in = price_out = None`` and ``price_source = None``. There
  is no estimate, no cost-class fallback, no average.
* **Signals are classified by the doctor's own breaker vocabulary**
  (:mod:`hive.workers.route_breaker`): a plain 429 saturates the route for a
  short window, an overload or timeout for a longer one, a quota 429 / 402
  or an Anthropic credit reply burns it for hours. A success records itself
  and clears nothing: windows expire by the clock.
* **The ledger is additive.** The ``routes`` table is created only by
  :func:`create_schema` / :func:`ensure_schema` or a :class:`RouteLedger`;
  the ``GET /v1/cp/routes`` listing never creates it and reads the roster
  alone when it is absent. Every column but the id is nullable.

Pure functions (:func:`apply_signal`, :func:`merge_ledger`) return new
:class:`Route` values and never mutate their input, so a loop can decide on a
snapshot and record the decision before anything is written.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from typing import Any

from hive import review_policy, review_queue, review_verdict
from hive.cp.failure_classes import is_empty_diff_outcome
from hive.workers import route_breaker

SCHEMA_VERSION = 1

#: Signal classes, spelled exactly as the doctor's route breaker spells them.
RATE_LIMIT = route_breaker.RATE_LIMIT
OVERLOADED = route_breaker.OVERLOADED
TIMEOUT = route_breaker.TIMEOUT
QUOTA = route_breaker.QUOTA
CREDIT = route_breaker.CREDIT
AUTH = route_breaker.AUTH
GONE = route_breaker.GONE
CONFIG = route_breaker.CONFIG
#: A reply that was not an error: recorded, clears nothing.
OK = "ok"

#: How long a saturating signal keeps the route out of the pick.
SATURATED_SEC: Mapping[str, float] = {
    RATE_LIMIT: route_breaker.RATE_LIMIT_OPEN_SEC,
    OVERLOADED: route_breaker.SHORT_OPEN_SEC,
    TIMEOUT: route_breaker.SHORT_OPEN_SEC,
}
#: How long a spent balance keeps the route out of the pick.
BURNED_SEC: Mapping[str, float] = {
    QUOTA: route_breaker.QUOTA_BASE_SEC,
    CREDIT: route_breaker.CREDIT_RECHECK_SEC,
}

PRICE_SOURCE_REGISTRY = "registry"

#: Reviewer circuit breaker (orchestrator 2026-11-08): the last ten review outcomes per route; three failures,
#: or any rate limit, keep the route out of the pick for ten minutes.
CIRCUIT_WINDOW = 10
CIRCUIT_FAILURES = 3
CIRCUIT_OPEN_SEC = 600.0
CIRCUIT_EVIDENCE_SEC = 600.0
#: The half-open window after a breaker's ``open_until`` lapses (DOCTOR-RETIREMENT row 34, 2026-11-11): the
#: doctor's ``Breakers.check`` let ONE probe through a lapsed breaker and re-opened it on that probe's failure
#: (``HALF_OPEN_PROBE_SEC``). Here a route whose window lapsed less than this long ago re-opens on a single
#: failure after the lapse; a success inside the window closes nothing (it never did) and the 3-in-10 rule
#: resumes once the window has passed.
CIRCUIT_HALF_OPEN_SEC = route_breaker.HALF_OPEN_PROBE_SEC
#: Muse contributor concurrency: the fixed 30 bursts past the 150 RPM tier. Use the measured override if set.
MUSE_CONCURRENCY_DEFAULT = 12
MUSE_CONCURRENCY_ENV = "HIVE_MUSE_CONCURRENCY"
_RATE_LIMIT_MARKERS = (
    "rate_limit", "rate-limit", "ratelimit", "provider_rate_limited", "review_rate_limited",
    "no real provider is configured", "provider_cooldown",
)
_HTTP_429 = re.compile(
    r"(?:\bhttp\s+error\s+429\b"
    r"|\berror\s+code\s*:\s*429\b"
    r"|\b429\s+too\s+many\s+requests\b"
    r"|\bstatus_code\s*:\s*429\b"
    r"|\b(?:http(?:/\d(?:\.\d)?)?|status)\s*[:=]?\s*429\b)",
    re.I,
)


def _rate_limited(value: Any) -> bool:
    """Read provider signals without interpreting verdict findings as errors."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            name = str(key).lower()
            if name in {"status", "status_code", "http_status", "http_status_code"} and str(item).strip() == "429":
                return True
            if name in {"review_verdict", "verdict", "findings"}:
                continue
            if _rate_limited(item):
                return True
        return False
    if isinstance(value, (list, tuple)):
        return any(_rate_limited(item) for item in value)
    if isinstance(value, str):
        lowered = value.lower()
        return bool(_HTTP_429.search(value) or any(marker in lowered for marker in _RATE_LIMIT_MARKERS))
    return False



#: a route that answered with a model name zoder refuses (a local vLLM that serves several names for one model and
#: replies under the first): deterministic until the alias is configured, so ONE such child opens the circuit for an
#: hour (2026-11-15; the half-open probe re-tries it after the window). It is a ROUTE fault, never ``reviewer_unavailable``.
SIGNAL_ALIAS_MISMATCH = review_verdict.CODE_ALIAS_MISMATCH
ALIAS_MISMATCH_OPEN_SEC = 3600.0


@dataclass(frozen=True)
class ReviewOutcome:
    """One finished review child, as the route circuit breaker sees it.

    ``signal`` names why a failed outcome failed (``reviewers_unavailable``, ``route_alias_mismatch`` ...) for the
    drain SLO; ``open_sec`` > 0 opens the circuit on this one outcome for that long (a deterministic route fault).
    """

    route: str
    at: float
    ok: bool
    rate_limited: bool = False
    signal: str = ""
    open_sec: float = 0.0


def _result_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        try:
            value = json.loads(value or "{}")
        except ValueError:
            return {}
    return dict(value) if isinstance(value, Mapping) else {}


_FINISHED_STATUSES = frozenset({"done", "failed", "failed_completion", "dead-letter", "cancelled"})


def review_failure_signal(job: Mapping[str, Any]) -> str:
    """Why a finished review child failed, as the drain SLO counts it: ``route_alias_mismatch``, ``reviewers_unavailable``,
    ``diff_truncated`` ... or ``""`` for a review that gave a verdict (or has not finished)."""
    if str(job.get("status") or "") not in _FINISHED_STATUSES or not str(job.get("kind") or "").startswith("review:"):
        return ""
    result = _result_dict(job.get("result"))
    if review_verdict.alias_mismatch(result) is not None:
        return SIGNAL_ALIAS_MISMATCH
    failure = review_verdict.review_failure(result)
    return str(failure["code"]) if failure else ""


def review_outcome(route: str, job: Mapping[str, Any], now: float) -> ReviewOutcome | None:
    """A finished review child as an outcome, or None while it is not finished / not a review.

    A review that ENDS WITH A VERDICT is a good outcome even though it made no commit: reviews are
    read-only by design (orchestrator 2026-11-08). Only a failed run is a failure, and a rate-limit
    marker in its result also opens the circuit on its own. A review that found NOTHING TO REVIEW
    (03:30Z) is not an outcome at all: it says nothing about the route, so it must never count as a
    failure (or a success) in the breaker window.
    """
    if is_empty_diff_outcome(job):
        return None
    if not str(job.get("kind") or "").startswith("review:"):
        return None
    status = str(job.get("status") or "")
    result = _result_dict(job.get("result"))
    at = now
    for key in ("ended_at", "finished_at", "started_at", "created_at"):
        try:
            stamp = float(job.get(key))
        except (TypeError, ValueError):
            continue
        at = stamp
        break
    mismatch = review_verdict.alias_mismatch(result) if status in _FINISHED_STATUSES else None
    if mismatch is not None:
        return ReviewOutcome(str(route), at, ok=False, signal=SIGNAL_ALIAS_MISMATCH, open_sec=ALIAS_MISMATCH_OPEN_SEC)
    text = json.dumps({"result": result, "error": job.get("error"), "failure_reason": job.get("failure_reason")}, default=str).lower()
    limited = _rate_limited({"result": result, "error": job.get("error"), "failure_reason": job.get("failure_reason")})
    prose = any(marker in text for marker in ("review_prose_only", "prose-only", "prose only", "not a verdict", "non-json"))
    if status == "done":
        failure = review_verdict.review_failure(result)
        if failure is not None:
            # a review no model produced ended with a worker-written verdict word: it is NOT a good outcome. A
            # transient failure is the route's; a permanent one (a diff over 1 MiB, a blocked sandbox) fails on every
            # route, so it says nothing about this one.
            if failure["class"] in ("permanent", "blocked"):
                return None
            return ReviewOutcome(str(route), at, ok=False, rate_limited=limited, signal=failure["code"],
                                 open_sec=CIRCUIT_OPEN_SEC if prose else 0.0)
        if (limited or prose) and not review_queue.has_structured_verdict(result):
            return ReviewOutcome(str(route), at, ok=False, rate_limited=limited,
                                 open_sec=CIRCUIT_OPEN_SEC if prose else 0.0)
        verdict = result.get("review_verdict") or result.get("verdict")
        if isinstance(verdict, Mapping):
            verdict = verdict.get("verdict")
        return ReviewOutcome(str(route), at, ok=bool(verdict), rate_limited=False)
    if status in {"failed", "failed_completion", "dead-letter", "cancelled"}:
        return ReviewOutcome(str(route), at, ok=False, rate_limited=limited,
                             open_sec=CIRCUIT_OPEN_SEC if prose else 0.0)
    return None


def route_circuit(
    outcomes: Iterable[ReviewOutcome],
    now: float,
    *,
    window: int = CIRCUIT_WINDOW,
    threshold: int = CIRCUIT_FAILURES,
    open_sec: float = CIRCUIT_OPEN_SEC,
    evidence_sec: float = CIRCUIT_EVIDENCE_SEC,
    half_open: Mapping[str, float] | None = None,
) -> dict[str, float]:
    """``route -> saturated_until`` for routes whose recent review outcomes trip the breaker.

    Only outcomes from the last ``evidence_sec`` count, so a ten-minute open window is followed by a
    recovery when no new failures arrive (otherwise the saturated route could never be sampled again).

    ``half_open`` is ``route -> the open_until that lapsed`` for routes inside their half-open window
    (:func:`half_open_breakers`): the doctor's probe rule. One failure AFTER the lapse re-opens such a
    route for a full window, whatever the 3-in-10 count says; the failures that opened it the first time
    (before the lapse) never count again.
    """
    by_route: dict[str, list[ReviewOutcome]] = {}
    floor = float(now) - max(0.0, float(evidence_sec))
    for outcome in outcomes:
        if outcome and outcome.route and outcome.at >= floor:
            by_route.setdefault(outcome.route, []).append(outcome)
    opened: dict[str, float] = {}
    for route, seen in by_route.items():
        recent = sorted(seen, key=lambda o: o.at)[-max(1, int(window)) :]
        failures = sum(1 for o in recent if not o.ok)
        if any(o.rate_limited for o in recent) or failures >= max(1, int(threshold)):
            opened[route] = float(now) + max(0.0, float(open_sec))
        # one deterministic route fault (an alias mismatch) opens the circuit for its own, longer window. ``seen`` is
        # already the evidence window (outcomes newer than ``evidence_sec``): an old outcome never re-opens a route
        longest = max((float(o.open_sec) for o in seen if not o.ok and o.open_sec > 0), default=0.0)
        if longest > 0:
            opened[route] = max(float(opened.get(route) or 0.0), float(now) + longest)
    for route, lapsed_at in (half_open or {}).items():
        if route in opened:
            continue
        probe_failed = any(not o.ok and o.at > float(lapsed_at) for o in by_route.get(route, ()))
        if probe_failed:
            opened[route] = float(now) + max(0.0, float(open_sec))
    return opened


def route_failure_counts(
    outcomes: Iterable[ReviewOutcome],
    now: float,
    *,
    window: int = CIRCUIT_WINDOW,
    evidence_sec: float = CIRCUIT_EVIDENCE_SEC,
) -> dict[str, dict[str, Any]]:
    """``route -> {outcomes, failures, rate_limited, last_at}`` over the breaker's own window.

    The same sample :func:`route_circuit` judges (the last ``window`` outcomes
    inside ``evidence_sec``), so the counts the ledger keeps are exactly the
    counts that opened (or did not open) the circuit -- DOCTOR-RETIREMENT.md
    row 34: the legacy route breaker kept per-route failure counts in the
    doctor's durable store; this is the control plane's copy.
    """
    by_route: dict[str, list[ReviewOutcome]] = {}
    floor = float(now) - max(0.0, float(evidence_sec))
    for outcome in outcomes:
        if outcome and outcome.route and outcome.at >= floor:
            by_route.setdefault(outcome.route, []).append(outcome)
    out: dict[str, dict[str, Any]] = {}
    for route, seen in by_route.items():
        recent = sorted(seen, key=lambda o: o.at)[-max(1, int(window)) :]
        out[route] = {
            "outcomes": len(recent),
            "failures": sum(1 for o in recent if not o.ok),
            "rate_limited": sum(1 for o in recent if o.rate_limited),
            "last_at": max(o.at for o in recent),
        }
    return out


BREAKER_COLUMNS = (
    "route",
    "outcomes",
    "failures",
    "rate_limited",
    "last_outcome_at",
    "opened_at",
    "open_until",
    "trips",
    "updated_at",
)


async def breaker_rows(tx: Any) -> dict[str, dict[str, Any]]:
    """Every durable breaker row by route, or ``{}`` when the table does not exist (read-only)."""
    try:
        cursor = await tx.execute(f"SELECT {', '.join(BREAKER_COLUMNS)} FROM route_breakers")
        rows = await _fetchall(cursor)
    except Exception:  # noqa: BLE001 - absent table: nothing has tripped yet
        return {}
    return {str(row[0]): dict(zip(BREAKER_COLUMNS, tuple(row), strict=True)) for row in rows}


async def open_breakers(tx: Any, now: float) -> dict[str, float]:
    """``route -> open_until`` for every durable breaker still open at ``now``.

    The reason the counts are durable: a circuit opened on one tick's outcomes
    stays open for its window even when the next tick cannot read the bus, or
    the runner restarted, or the failed children scrolled out of the listing.
    """
    out: dict[str, float] = {}
    for route, row in (await breaker_rows(tx)).items():
        until = _ledger_value("saturated_until", row.get("open_until"))
        if until is not None and until > float(now):
            out[route] = until
    return out


async def half_open_breakers(tx: Any, now: float, *, probe_sec: float = CIRCUIT_HALF_OPEN_SEC) -> dict[str, float]:
    """``route -> the open_until that lapsed`` for breakers inside their half-open window at ``now``.

    A breaker whose ``open_until`` passed less than ``probe_sec`` ago is half
    open (DOCTOR-RETIREMENT row 34): the route is back in the pick, and
    :func:`route_circuit` re-opens it on a single failure after the lapse. A
    breaker still open, or lapsed longer ago, is not listed.
    """
    out: dict[str, float] = {}
    stamp = float(now)
    for route, row in (await breaker_rows(tx)).items():
        until = _ledger_value("saturated_until", row.get("open_until"))
        if until is not None and until <= stamp < until + max(0.0, float(probe_sec)):
            out[route] = until
    return out


async def record_breakers(
    tx: Any, counts: Mapping[str, Mapping[str, Any]], opened: Mapping[str, float], *, now: float
) -> int:
    """Write this tick's per-route counts and any circuit it opened; commit; return rows written.

    An open window is extended, never shortened; a route that opens again after
    its window lapsed counts one more ``trip`` and a new ``opened_at``. A route
    with no outcomes this tick keeps its row untouched (no sample is not
    evidence of health).
    """
    await ensure_schema(tx)
    existing = await breaker_rows(tx)
    stamp = float(now)
    written = 0
    for route in sorted(set(counts) | set(opened)):
        row = existing.get(route) or {}
        sample = counts.get(route) or {}
        prior_until = _ledger_value("saturated_until", row.get("open_until")) or 0.0
        opened_at = row.get("opened_at")
        trips = int(_ledger_value("in_flight", row.get("trips")) or 0)
        open_until = prior_until or None
        if route in opened:
            if prior_until <= stamp:
                opened_at, trips = stamp, trips + 1
            open_until = max(prior_until, float(opened[route]))
        await tx.execute(
            "INSERT INTO route_breakers (route, outcomes, failures, rate_limited, last_outcome_at, opened_at, "
            "open_until, trips, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(route) DO UPDATE SET outcomes=excluded.outcomes, failures=excluded.failures, "
            "rate_limited=excluded.rate_limited, last_outcome_at=excluded.last_outcome_at, "
            "opened_at=excluded.opened_at, open_until=excluded.open_until, trips=excluded.trips, "
            "updated_at=excluded.updated_at",
            (
                route,
                int(sample.get("outcomes", row.get("outcomes") or 0) or 0),
                int(sample.get("failures", row.get("failures") or 0) or 0),
                int(sample.get("rate_limited", row.get("rate_limited") or 0) or 0),
                sample.get("last_at", row.get("last_outcome_at")),
                opened_at,
                open_until,
                trips,
                stamp,
            ),
        )
        written += 1
    commit = getattr(tx, "commit", None)
    if commit is not None:
        result = commit()
        if hasattr(result, "__await__"):
            await result
    return written


DDL = """
CREATE TABLE IF NOT EXISTS routes (
  id TEXT PRIMARY KEY,
  model TEXT,
  family TEXT,
  provider TEXT,
  location TEXT,
  concurrency INTEGER,
  in_flight INTEGER,
  saturated_until REAL,
  burned_until REAL,
  price_in REAL,
  price_out REAL,
  price_source TEXT,
  last_signal TEXT,
  last_signal_at REAL,
  updated_at REAL
);
CREATE INDEX IF NOT EXISTS idx_routes_family ON routes(family);
CREATE TABLE IF NOT EXISTS route_breakers (
  route TEXT PRIMARY KEY,
  outcomes INTEGER,
  failures INTEGER,
  rate_limited INTEGER,
  last_outcome_at REAL,
  opened_at REAL,
  open_until REAL,
  trips INTEGER,
  updated_at REAL
);
"""

#: Column order of every SELECT this module issues (backend-neutral: no ``*``).
ROUTE_COLUMNS = (
    "id",
    "model",
    "family",
    "provider",
    "location",
    "concurrency",
    "in_flight",
    "saturated_until",
    "burned_until",
    "price_in",
    "price_out",
    "price_source",
    "last_signal",
    "last_signal_at",
    "updated_at",
)
_SELECT = f"SELECT {', '.join(ROUTE_COLUMNS)} FROM routes ORDER BY id"


@dataclass(frozen=True)
class Route:
    """One reviewer route: roster identity plus the ledger's dynamic state."""

    id: str
    model: str
    family: str
    #: the exact name the worker's zoder config serves (a role id for local engines), or the model id
    launch: str | None = None
    provider: str | None = None
    location: str | None = None
    concurrency: int = 1
    in_flight: int = 0
    saturated_until: float | None = None
    burned_until: float | None = None
    price_in: float | None = None
    price_out: float | None = None
    price_source: str | None = None
    last_signal: str | None = None
    last_signal_at: float | None = None
    updated_at: float | None = None
    #: Roster flags (contributor tier, priority); carried so the legacy
    #: reviewability rule can be applied without re-reading the roster.
    flags: Mapping[str, Any] = field(default_factory=dict, compare=False)
    base_url: str | None = None
    bounded_worker: bool = False

    def is_saturated(self, now: float) -> bool:
        until = _ledger_value("saturated_until", self.saturated_until)
        return until is not None and float(now) < until

    def is_burned(self, now: float) -> bool:
        until = _ledger_value("burned_until", self.burned_until)
        return until is not None and float(now) < until

    def headroom(self, now: float) -> int:
        """Free review slots right now: 0 while saturated or burned."""
        if self.is_saturated(now) or self.is_burned(now):
            return 0
        slots = int(_ledger_value("concurrency", self.concurrency))
        busy = int(_ledger_value("in_flight", self.in_flight))
        return max(0, slots - busy)

    def price_total(self) -> float | None:
        """Registry input plus output price per million tokens, or None when unpriced."""
        if self.price_in is None or self.price_out is None:
            return None
        return float(self.price_in) + float(self.price_out)

    def as_dict(self) -> dict[str, Any]:
        return {name: getattr(self, name) for name in ROUTE_COLUMNS}


# ---------------------------------------------------------------------------
# Prices: the registry, nothing else.
# ---------------------------------------------------------------------------


def registry_price(model: str) -> tuple[float, float] | None:
    """``(input, output)`` USD per million tokens from the master registry, or None.

    The one place a price enters the ledger. An unknown model or an unreadable
    registry answers None; the caller stores None, never a stand-in.
    """
    if not str(model or "").strip():
        return None
    try:
        from hive.core import model_registry
    except ImportError:  # pragma: no cover - registry module is part of the package
        return None
    try:
        found = model_registry.price_for(model)
    except Exception:  # noqa: BLE001 - a broken registry prices nothing
        return None
    if not found:
        return None
    return float(found[0]), float(found[1])


def route_from_roster(entry: Mapping[str, Any], *, price_for: Callable[[str], Any] | None = None) -> Route:
    """A :class:`Route` from one roster row, priced from the registry."""
    model = str(entry.get("model_id") or entry.get("model") or "").strip()
    priced = (price_for or registry_price)(model)
    price_in = price_out = None
    source = None
    if priced:
        price_in, price_out = float(priced[0]), float(priced[1])
        source = PRICE_SOURCE_REGISTRY
    flags = entry.get("flags") if isinstance(entry.get("flags"), Mapping) else {}
    try:
        raw_concurrency = entry.get("concurrency")
        # an explicit 0 is "never route here" (operator-only routes such as Codex); only a MISSING value means 1
        concurrency = 1 if raw_concurrency is None else max(0, int(raw_concurrency))
    except (TypeError, ValueError):
        concurrency = 1
    family = str(entry.get("family") or "").strip()
    if family == "meta" and "muse" in model.lower():
        # measure the contributor tier instead of trusting the fixed roster 30 (150 RPM bursts rate-limit)
        raw_cap = str(os.environ.get(MUSE_CONCURRENCY_ENV) or "").strip()
        try:
            cap = int(raw_cap) if raw_cap else MUSE_CONCURRENCY_DEFAULT
        except ValueError:
            cap = MUSE_CONCURRENCY_DEFAULT
        concurrency = min(concurrency, max(0, cap))
    roles = [str(r).strip() for r in (entry.get("roles") or []) if str(r or "").strip()]
    launch = roles[0] if roles else model
    return Route(
        id=str(entry.get("id") or "").strip(),
        model=model,
        launch=launch,
        family=str(entry.get("family") or "").strip(),
        provider=str(entry.get("provider_id") or entry.get("provider") or "").strip() or None,
        location=str(entry.get("location") or "").strip() or None,
        base_url=entry.get("base_url"),
        concurrency=concurrency,
        price_in=price_in,
        price_out=price_out,
        price_source=source,
        flags=dict(flags),
    )


def routes_from_roster(
    roster: Iterable[Mapping[str, Any]] | None = None, *, price_for: Callable[[str], Any] | None = None
) -> list[Route]:
    """Every roster route as a :class:`Route`; the real roster when none is given."""
    if roster is None:
        from hive import review_queue

        roster = review_queue.load_roster()
    out = []
    for entry in roster:
        if not isinstance(entry, Mapping) or not str(entry.get("id") or "").strip():
            continue
        out.append(route_from_roster(entry, price_for=price_for))
    return out


# ---------------------------------------------------------------------------
# Signals.
# ---------------------------------------------------------------------------


def classify_signal(status: int, body: str = "", *, dialect: str = "openai") -> str:
    """The ledger class of one provider reply (``ok`` for a non-error status)."""
    try:
        code = int(status)
    except (TypeError, ValueError):
        return CONFIG
    if 200 <= code < 400:
        return OK
    if dialect == "anthropic":
        return route_breaker.classify_anthropic(code, body)
    return route_breaker.classify_http(code, body)


def apply_signal(route: Route, status: int, body: str = "", *, now: float, dialect: str = "openai") -> Route:
    """``route`` after one provider reply: a new value, the input untouched.

    429 saturates, quota/credit burns, anything else only records itself.
    An existing window is extended, never shortened: a success does not
    clear it (the breaker's half-open probe is the pool manager's business).
    """
    stamp = float(now)
    signal = classify_signal(status, body, dialect=dialect)
    changes: dict[str, Any] = {"last_signal": signal, "last_signal_at": stamp, "updated_at": stamp}
    if signal in SATURATED_SEC:
        until = stamp + float(SATURATED_SEC[signal])
        changes["saturated_until"] = max(until, float(route.saturated_until or 0.0))
    elif signal in BURNED_SEC:
        until = stamp + float(BURNED_SEC[signal])
        changes["burned_until"] = max(until, float(route.burned_until or 0.0))
    return replace(route, **changes)


def with_in_flight(route: Route, in_flight: int) -> Route:
    """``route`` with its in-flight count set (never below zero)."""
    return replace(route, in_flight=max(0, int(in_flight)))


# ---------------------------------------------------------------------------
# STUDIO seat routes in the cp reviewer pick (2026-11-11).
# ---------------------------------------------------------------------------

#: Capability prefix a seat route's ``flags.seat.capability`` names (the bus labels its children ``hard:<cap>``).
SEAT_CAPABILITY_PREFIX = "review-seat:"
#: A seat daemon counts as live while its last heartbeat is this recent (it beats every 30 s).
SEAT_HEARTBEAT_MAX_AGE_S = 180.0
#: Flag the gate sets on a seat route whose daemon is live; only such a seat passes the opt_in rule.
SEAT_LIVE_FLAG = "seat_live"


def seat_capability(route: Any) -> str:
    """``review-seat:<seat>`` for a seat route, ``""`` for every other route (and a malformed seat block)."""
    flags = getattr(route, "flags", None)
    seat = flags.get("seat") if isinstance(flags, Mapping) else None
    if not isinstance(seat, Mapping):
        return ""
    cap = str(seat.get("capability") or "").strip().lower()
    return cap if cap.startswith(SEAT_CAPABILITY_PREFIX) and cap != SEAT_CAPABILITY_PREFIX else ""


def is_seat(route: Any) -> bool:
    flags = getattr(route, "flags", None)
    return isinstance(flags, Mapping) and isinstance(flags.get("seat"), Mapping)


def live_seat_capabilities(
    agents: Iterable[Mapping[str, Any]] | None, now: float, *, max_age_s: float = SEAT_HEARTBEAT_MAX_AGE_S
) -> frozenset[str]:
    """The seat capabilities an online seat daemon serves right now.

    An agent counts when its status is ``online`` and its last heartbeat is at most ``max_age_s`` old. A seat the
    daemon reports as unavailable in its heartbeat metadata (``seats_unavailable``: the agy quota is spent, the
    Freebuff seat is on another model) does not count. No listing (a failed read) means no live seat.
    """
    live: set[str] = set()
    for agent in agents or ():
        if not isinstance(agent, Mapping) or str(agent.get("status") or "").lower() != "online":
            continue
        try:
            beat = float(agent.get("last_heartbeat") or 0.0)
        except (TypeError, ValueError):
            continue
        if now - beat > max_age_s:
            continue
        meta = agent.get("metadata") if isinstance(agent.get("metadata"), Mapping) else {}
        down = {str(c).strip().lower() for c in (meta.get("seats_unavailable") or []) if str(c or "").strip()}
        for cap in agent.get("capabilities") or ():
            name = str(cap or "").strip().lower()
            if (
                name in review_policy.paid_review.CAPABILITIES
                and agent.get("kind") == "zeroclaw"
                and 0 <= now - beat <= max_age_s
            ):
                live.add(name)
            if name.startswith(SEAT_CAPABILITY_PREFIX) and name not in down:
                live.add(name)
    return frozenset(live)


def gate_seat_routes(routes: Iterable[Route], live_caps: Iterable[str] | None) -> list[Route]:
    """``routes`` with every seat whose daemon is live marked ``flags.seat_live`` (the cp reviewer may pick it).

    A seat whose daemon is not live keeps no mark: the pick never offers it, and its queued children are moved
    off it by the reroute after the short window (it reads as saturated there).
    """
    live = {str(c).strip().lower() for c in (live_caps or ())}
    out = []
    for route in routes:
        contract = review_policy.paid_review.BY_PIN.get(route.id)
        if contract:
            route = replace(route, bounded_worker=contract.capability in live)
        cap = seat_capability(route)
        if cap and cap in live:
            route = replace(route, flags={**dict(route.flags), SEAT_LIVE_FLAG: True})
        elif is_seat(route) and route.flags.get(SEAT_LIVE_FLAG):
            route = replace(route, flags={k: v for k, v in dict(route.flags).items() if k != SEAT_LIVE_FLAG})
        out.append(route)
    return out


def seat_live(route: Any) -> bool:
    flags = getattr(route, "flags", None)
    return is_seat(route) and isinstance(flags, Mapping) and bool(flags.get(SEAT_LIVE_FLAG))


def routes_excluded(routes: Iterable[Route], *, now: float) -> list[dict[str, Any]]:
    """Route-wide exclusions; job-specific author and tier gates are not known here."""
    from hive import review_queue
    from hive.cp.reviewer_exclusions import exclusion_reasons_for_route

    excluded = []
    for route in sorted(routes, key=lambda item: item.id):
        entry = {"id": route.id, "family": route.family, "model_id": route.model, "flags": dict(route.flags)}
        reasons = exclusion_reasons_for_route(
            route, now=now, blocked_families=review_queue.FORBIDDEN_FAMILIES | review_queue.NEVER_REVIEW_FAMILIES,
            seat_live=seat_live(route), reviewable=review_queue._reviewable(entry, repo=None, author_routes=set()),
        )
        if reasons:
            excluded.append({"route": route.id, "reasons": reasons})
    return excluded


def pin_names(model_id: str, launch: str | None = None) -> tuple[str, ...]:
    """Every spelling a pin for one route may use (2026-11-09 18:00Z item 1).

    The loop pins the served launch name (a role id for local engines) while
    older rows and the API routes use the model id. In-flight and saturation
    counts must match both, or a launch-aliased route reads 0 in flight and
    never looks saturated.
    """
    out: list[str] = []
    for name in (launch, model_id):
        n = str(name or "").strip().lower()
        if n and n not in out:
            out.append(n)
    return tuple(out)


def launch_owners(routes: Iterable[Any]) -> dict[str, str]:
    """``{lower-cased launch name: route id}`` for every launch name exactly ONE route uses (2026-11-12).

    A pin names the route's launch name; the model-id spelling is only the fallback of older rows. Two routes can
    share a lower-cased MODEL id without being one route (the AMD TokenLab ``DeepSeek-V4.1-Flash`` route and the
    Freebuff seat, whose model id is ``deepseek-v4.1-flash``): a pin that IS one route's launch name belongs to that
    route alone, so neither reads the other's children as its load or opens the other's circuit. A launch name more
    than one route uses has no owner (both keep reading it).
    """
    seen: dict[str, set[str]] = {}
    for route in routes:
        name = str(getattr(route, "launch", None) or "").strip().lower()
        if name:
            seen.setdefault(name, set()).add(str(getattr(route, "id", "") or ""))
    return {name: next(iter(ids)) for name, ids in seen.items() if len(ids) == 1}


def route_pin_keys(route: Any, owners: Mapping[str, str] | None = None) -> tuple[str, ...]:
    """The pin spellings that count for ``route``: :func:`pin_names` minus another route's launch name."""
    rid = str(getattr(route, "id", "") or "")
    return tuple(
        name
        for name in pin_names(getattr(route, "model", ""), getattr(route, "launch", None))
        if (owners or {}).get(name, rid) == rid
    )


def in_flight_for(route: Route, pinned_counts: Mapping[str, int], owners: Mapping[str, str] | None = None) -> int:
    """Pinned children counted for ``route`` under every spelling it is pinned by (``owners``: :func:`launch_owners`)."""
    total = 0
    for name in route_pin_keys(route, owners):
        total += int(pinned_counts.get(name, 0) or 0)
    return total


def breaker_until(route: Any, opened: Mapping[str, float], owners: Mapping[str, str] | None = None) -> float:
    """When ``route``'s open circuit closes (0.0 when none is open): keyed by its pin spellings and its route id."""
    keys = [*route_pin_keys(route, owners), str(getattr(route, "id", "") or "")]
    return max((float(opened.get(key) or 0.0) for key in keys if key), default=0.0)


# ---------------------------------------------------------------------------
# Merging the roster with the ledger.
# ---------------------------------------------------------------------------

#: What the ledger may override on a roster route. Identity and price are
#: never taken from the ledger: the roster names the route and the registry
#: prices it, whatever an older row stored.
_LEDGER_FIELDS = ("in_flight", "saturated_until", "burned_until", "last_signal", "last_signal_at", "updated_at")


#: Which coercion each ledger column needs at the boundary. SQLite is dynamically
#: typed, so a REAL or INTEGER column can hold TEXT; a hand-written UPDATE, an
#: older dialect or a merged row could then raise inside every READER
#: (``Route.is_saturated`` does ``float()``, ``headroom`` does ``int()``) and take
#: the reviewer loop's whole tick with it (2026-11-05, same class as item 16c).
_LEDGER_KINDS: dict[str, str] = {
    "in_flight": "int:0",
    # not a ledger column: the roster carries it, and the READERS still need a
    # type (an unreadable slot count is one slot, never zero) -- review 11/05
    "concurrency": "int:1",
    "saturated_until": "float",
    "burned_until": "float",
    "last_signal_at": "float",
    "updated_at": "float",
    "price_in": "float",
    "price_out": "float",
    "last_signal": "text",
}


def _ledger_value(name: str, value: Any) -> Any:
    """One ledger column coerced to the type its readers assume."""
    kind = _LEDGER_KINDS.get(name, "raw")
    if kind.startswith("int"):
        default = int(kind.split(":", 1)[1]) if ":" in kind else 0
        try:
            return int(value)
        except (TypeError, ValueError):
            try:
                return int(float(value))
            except (TypeError, ValueError):
                return default
    if kind == "float":
        try:
            number = float(value)
        except (TypeError, ValueError):
            return None
        return number if number == number else None
    if kind == "text":
        text = str(value).strip()
        return text or None
    return value


def merge_ledger(routes: Iterable[Route], ledger_rows: Iterable[Mapping[str, Any]]) -> list[Route]:
    """Roster routes with the ledger's dynamic columns laid over them.

    A ledger row whose id names no roster route is dropped: the ledger
    remembers signals, it does not define routes. Every column is coerced to the
    type its readers assume, so one unreadable value cannot raise inside a loop
    that is only asking "is this route busy?".
    """
    by_id = {str(row.get("id") or ""): row for row in ledger_rows if isinstance(row, Mapping)}
    out = []
    for route in routes:
        row = by_id.get(route.id)
        if row is None:
            out.append(route)
            continue
        changes: dict[str, Any] = {}
        for name in _LEDGER_FIELDS:
            if name in row and row[name] is not None:
                changes[name] = _ledger_value(name, row[name])
        out.append(replace(route, **changes) if changes else route)
    return out


# ---------------------------------------------------------------------------
# Persistence.
# ---------------------------------------------------------------------------


def create_schema(connection: sqlite3.Connection) -> None:
    """Create the additive ``routes`` table on a SQLite connection (idempotent)."""
    connection.executescript(DDL)


def _statements() -> list[str]:
    return [part.strip() for part in DDL.split(";") if part.strip()]


async def ensure_schema(tx: Any) -> None:
    """Create the ``routes`` table through the bus's async transaction contract."""
    for statement in _statements():
        await tx.execute(statement)


async def ledger_rows(tx: Any) -> list[dict[str, Any]]:
    """Every ledger row as a dict, or ``[]`` when the table does not exist.

    Read-only. A missing table is the normal state before any loop has
    recorded a signal, so it is an empty answer, never an error.
    """
    try:
        cursor = await tx.execute(_SELECT)
        rows = await _fetchall(cursor)
    except Exception:  # noqa: BLE001 - absent table, any backend's spelling of it
        return []
    return [dict(zip(ROUTE_COLUMNS, tuple(row), strict=True)) for row in rows]


async def record_in_flight(tx: Any, routes: Iterable[Route], *, now: float) -> int:
    """Write each route's measured in-flight count to the ledger (2026-11-06).

    The reviewer loop measures live review children per route every tick; without this the ledger (and
    the board's reviewer slots, ``GET /v1/cp/routes``) said 0 for every route while dozens of reviews ran.
    Only the dynamic in-flight value and its timestamp change per tick, but the static columns are
    refreshed from the roster on every upsert (orchestrator 2026-11-10: the board kept showing
    a local route reading its old model/family/concurrency after the roster row changed); a missing row is created
    from the roster's static fields.
    """
    await ensure_schema(tx)
    written = 0
    for route in routes:
        await tx.execute(
            "INSERT INTO routes (id, model, family, provider, location, concurrency, in_flight, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(id) DO UPDATE SET model=excluded.model, family=excluded.family, "
            "provider=excluded.provider, location=excluded.location, concurrency=excluded.concurrency, "
            "in_flight=excluded.in_flight, updated_at=excluded.updated_at",
            (
                route.id,
                route.model,
                route.family,
                route.provider,
                route.location,
                route.concurrency,
                int(route.in_flight),
                float(now),
            ),
        )
        written += 1
    # commit here: a reviewer tick that records no new decision never commits, and the write rolled back
    # (live 2026-11-06: the routes table stayed empty while the loop measured dozens of reviews)
    commit = getattr(tx, "commit", None)
    if commit is not None:
        result = commit()
        if hasattr(result, "__await__"):
            await result
    return written


async def _fetchall(cursor: Any) -> list[Any]:
    result = cursor.fetchall()
    if hasattr(result, "__await__"):
        result = await result
    return list(result or [])


class RouteLedger:
    """The ``routes`` table on one SQLite connection: seed, read, record signals."""

    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection
        create_schema(connection)

    def seed(self, routes: Iterable[Route], *, now: float | None = None) -> None:
        """Insert roster routes that are not yet in the ledger; existing rows keep their windows."""
        stamp = time.time() if now is None else float(now)
        for route in routes:
            self.connection.execute(
                "INSERT OR IGNORE INTO routes (id, model, family, provider, location, concurrency, in_flight, "
                "price_in, price_out, price_source, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    route.id,
                    route.model,
                    route.family,
                    route.provider,
                    route.location,
                    int(route.concurrency),
                    int(route.in_flight),
                    route.price_in,
                    route.price_out,
                    route.price_source,
                    stamp,
                ),
            )

    def rows(self) -> list[dict[str, Any]]:
        cursor = self.connection.execute(_SELECT)
        return [dict(zip(ROUTE_COLUMNS, row, strict=True)) for row in cursor.fetchall()]

    def get(self, route_id: str) -> Route:
        cursor = self.connection.execute(
            f"SELECT {', '.join(ROUTE_COLUMNS)} FROM routes WHERE id = ?", (str(route_id),)
        )
        row = cursor.fetchone()
        if row is None:
            raise KeyError(route_id)
        data = dict(zip(ROUTE_COLUMNS, row, strict=True))
        data["concurrency"] = int(data["concurrency"] or 0)
        data["in_flight"] = int(data["in_flight"] or 0)
        return Route(**data)

    def upsert(self, route: Route) -> None:
        values = route.as_dict()
        self.connection.execute(
            f"INSERT OR REPLACE INTO routes ({', '.join(ROUTE_COLUMNS)}) VALUES ({', '.join('?' * len(ROUTE_COLUMNS))})",
            tuple(values[name] for name in ROUTE_COLUMNS),
        )

    def record_signal(
        self, route_id: str, status: int, body: str = "", *, now: float, dialect: str = "openai"
    ) -> Route:
        """Apply one provider reply to a stored route and return the stored value.

        Raises ``KeyError`` for a route the ledger does not hold: a signal
        never creates a route.
        """
        after = apply_signal(self.get(route_id), status, body, now=now, dialect=dialect)
        self.upsert(after)
        return after

    def set_in_flight(self, route_id: str, in_flight: int, *, now: float | None = None) -> Route:
        stamp = time.time() if now is None else float(now)
        after = replace(with_in_flight(self.get(route_id), in_flight), updated_at=stamp)
        self.upsert(after)
        return after
