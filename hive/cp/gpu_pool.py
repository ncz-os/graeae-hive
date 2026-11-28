"""One pooled slot budget over the local GPU engines that both author and review (operator 2026-11-11).

Operator 2026-11-11: "treat arete and glimmer as both coders and reviewers, so their slots should be pooled for that
purpose, with slots reserved for reviews unless an override is needed to address a large backlog", and "GPUS should
not ever be idle unless we have no backlog of new code, or our review log is empty."

Each pooled engine has a slot count (measured, or declared when the engine does not export it) and a reserved review
floor. The slots above the floors are one shared pool, split every tick between coding and review by the two
backlogs. A large coding backlog may borrow the reserve slots that no review wants. A coding claim fills the engines
in their configured order (the first engine is the default coder; a later engine takes coding work through its own
coder route), a review pinned to an engine's review route counts against that engine's review share, and a job that
finds no share left falls through to the hosted APIs on the existing bounded-wait path
(:func:`hive.cp.gpu_slots.fallthrough_model`) -- API escalation only once the pool is full.

``HIVE_GPU_POOL_MODE`` is ``off`` by default,
which leaves the claim path and the reviewer pick exactly as they were; ``dry_run`` only computes and shows the split
(``GET /v1/cp/gpu-pool`` and the reviewer loop's ``gpu_pool_split`` observation); ``live`` enforces it.

The split is a pure function of the engines and the demand (:func:`split`), so the same inputs give the same split on
the bus and in the control plane. The family rule, the tier floors and the lane-B exclusion are not relaxed: a coding
claim moves to another engine only for a job whose tier that engine's model may author, only off lane B, and only when
the engine's model has a known family (so its reviews can still be kept off that family); reviews are still picked
by :func:`hive.cp.reviewer.candidate_routes`, the pool only sets how many each local route may hold.
"""

from __future__ import annotations

import json
import math
import os
import re
import time
import urllib.request
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from hive.cp import gpu_slots

MODE_ENV = "HIVE_GPU_POOL_MODE"
MODES = ("off", "dry_run", "live")
#: Comma list of engine names. The order is the coding preference: the first engine is the default coder (the one
#: an unpinned authoring job already rides), later engines take coding work only when the earlier ones are full.
ENGINES_ENV = "HIVE_GPU_POOL_ENGINES"
#: Coding backlog (queued authoring jobs) at or above which unused reserve slots are lent to coding. 0 = never.
OVERRIDE_ENV = "HIVE_GPU_POOL_BACKLOG_OVERRIDE"
DEFAULT_OVERRIDE = 20
#: Reserved review slots per engine when ``HIVE_GPU_REVIEW_RESERVE_<ENGINE>`` is unset.
DEFAULT_REVIEW_RESERVE = 2

#: Per-engine settings; ``{E}`` is the engine name upper-cased, every non-alphanumeric character as ``_``.
SLOTS_ENV = "HIVE_GPU_POOL_{E}_SLOTS"  # declared slot count (wins over the URL)
SLOTS_URL_ENV = "HIVE_GPU_POOL_{E}_SLOTS_URL"  # vLLM /metrics (max_num_seqs) or llama-server /slots
MODEL_ENV = "HIVE_GPU_POOL_{E}_MODEL"  # the served model: family (review rule) and strength (author floor)
CLAIM_MODELS_ENV = "HIVE_GPU_POOL_{E}_CLAIM_MODELS"  # worker/claim model names whose authoring runs on the engine
CODER_ROUTE_ENV = "HIVE_GPU_POOL_{E}_CODER_ROUTE"  # worker route a coding claim moved onto this engine runs as
REVIEW_ROUTES_ENV = "HIVE_GPU_POOL_{E}_REVIEW_ROUTES"  # review pins (roster ids / launch names) served by the engine
#: Hosts whose workers have the coder route's engine agent (empty = every host). Agent names drift between hosts
#: until the fleet config is redeployed, and a move to a host without the agent burns the attempt.
CODER_HOSTS_ENV = "HIVE_GPU_POOL_{E}_CODER_HOSTS"
RESERVE_ENV = "HIVE_GPU_REVIEW_RESERVE_{E}"
AUTHOR_FLOOR_ENV = "HIVE_GPU_POOL_{E}_AUTHOR_FLOOR"
PROVIDERS_ENV = "HIVE_GPU_POOL_{E}_PROVIDERS"
DEFAULT_AUTHOR_FLOOR = 6
ARETE_PROVIDERS = ("custom.coder",)
GLIMMER_PROVIDERS = ("custom.reviewer",)
#: The largest part of an engine's CODING share that ``triage:*`` jobs may hold at once (2026-11-11: 22 triage
#: recheck runs, a 2-minute job type, held 17-43 min each and 21 of the first engine's 27 slots while builds and
#: reviews queued). Triage runs the coder model like any authoring job, so it stays inside the coding share; this
#: only stops a triage flood from taking the whole share. ``1`` (or more) = no cap.
TRIAGE_FRACTION_ENV = "HIVE_GPU_POOL_TRIAGE_FRACTION"
DEFAULT_TRIAGE_FRACTION = 0.5

ACTIVE_STATUSES = gpu_slots.POOL_HOLDING_STATUSES
_NAME_RE = re.compile(r"[a-z0-9._:/-]+")


def mode(env: Mapping[str, str] | None = None) -> str:
    raw = str((os.environ if env is None else env).get(MODE_ENV) or "").strip().lower()
    return raw if raw in MODES else "off"


def _key(name: str) -> str:
    return re.sub(r"[^A-Z0-9]", "_", name.upper())


def _names(raw: Any) -> tuple[str, ...]:
    out: list[str] = []
    for part in str(raw or "").split(","):
        name = part.strip().lower()
        if name and _NAME_RE.fullmatch(name) and name not in out:
            out.append(name)
    return tuple(out)


def _int(raw: Any, default: int | None) -> int | None:
    text = str(raw or "").strip()
    if not text:
        return default
    try:
        return max(0, int(text))
    except ValueError:
        return default


@dataclass(frozen=True)
class Engine:
    """One pooled engine, as configured."""

    name: str
    slots: int | None
    reserve: int
    model: str = ""
    claim_models: tuple[str, ...] = ()
    coder_route: str = ""
    review_routes: tuple[str, ...] = ()
    slots_source: str = "unknown"
    coder_hosts: tuple[str, ...] = ()
    author_floor: int | None = None
    providers: tuple[str, ...] = ()

    @property
    def measured(self) -> bool:
        return self.slots is not None and self.slots > 0

    @property
    def can_code(self) -> bool:
        """Whether authoring can run here (a review-only engine keeps every slot for review)."""
        return bool(self.claim_models or self.coder_route)

    @property
    def coder_names(self) -> frozenset[str]:
        """Every claimed-model spelling a coding claim on this engine is recorded under."""
        names = set(self.claim_models)
        if self.model:
            names.add(self.model)
        if self.coder_route:
            names.add(self.coder_route)
        return frozenset(names)

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "slots": self.slots,
            "slots_source": self.slots_source,
            "reserve": self.reserve,
            "model": self.model,
            "claim_models": list(self.claim_models),
            "coder_route": self.coder_route,
            "review_routes": list(self.review_routes),
            "coder_hosts": list(self.coder_hosts),
            "providers": list(self.providers),
        }


# ---------------------------------------------------------------------------
# Slot readings.
# ---------------------------------------------------------------------------

_SLOT_CACHE: dict[str, tuple[float, int | None]] = {}
_SLOT_LAST_GOOD: dict[str, int] = {}
_SLOT_TTL_S = 60.0


def slots_from_body(url: str, body: str) -> int | None:
    """Slot count from an engine status body: a llama-server ``/slots`` list, else vLLM ``max_num_seqs``."""
    if str(url).rstrip("/").endswith("/slots"):
        try:
            data = json.loads(body or "")
        except ValueError:
            return None
        if isinstance(data, Mapping):
            data = data.get("slots")
        return len(data) if isinstance(data, list) and data else None
    return gpu_slots.slots_from_text(body)


def read_engine_slots(url: str, *, now: float | None = None, opener=None) -> int | None:
    """The engine's slot count from ``url`` (cached a minute; a failed read keeps the last good one)."""
    url = str(url or "").strip()
    if not url:
        return None
    stamp = time.time() if now is None else float(now)
    cached = _SLOT_CACHE.get(url)
    if cached and stamp - cached[0] < _SLOT_TTL_S:
        return cached[1]
    fetch = opener or urllib.request.urlopen
    try:
        with fetch(url, timeout=1.5) as response:  # noqa: S310 - operator-configured URL
            value = slots_from_body(url, response.read().decode("utf-8", "replace"))
    except Exception:  # noqa: BLE001 - an unreadable engine is unknown, never a guess
        value = None
    if value is None:
        value = _SLOT_LAST_GOOD.get(url)
    else:
        _SLOT_LAST_GOOD[url] = value
    _SLOT_CACHE[url] = (stamp, value)
    return value


def engines(env: Mapping[str, str] | None = None, *, read=read_engine_slots) -> list[Engine]:
    """The configured engines in coding-preference order (empty when none are configured)."""
    source = os.environ if env is None else env
    out: list[Engine] = []
    for name in _names(source.get(ENGINES_ENV)):
        key = _key(name)
        declared = _int(source.get(SLOTS_ENV.format(E=key)), None)
        slots: int | None
        if declared:
            slots, origin = declared, "declared"
        else:
            url = str(source.get(SLOTS_URL_ENV.format(E=key)) or "").strip()
            slots = read(url) if url else None
            origin = "measured" if slots else "unknown"
        reserve = _int(source.get(RESERVE_ENV.format(E=key)), DEFAULT_REVIEW_RESERVE) or 0
        model = (_names(source.get(MODEL_ENV.format(E=key))) or ("",))[0]
        coder_route = (_names(source.get(CODER_ROUTE_ENV.format(E=key))) or ("",))[0]
        providers = source.get(PROVIDERS_ENV.format(E=key))
        out.append(
            Engine(
                name=name,
                slots=slots,
                reserve=reserve,
                model=model,
                claim_models=_names(source.get(CLAIM_MODELS_ENV.format(E=key))),
                coder_route=coder_route,
                review_routes=_names(source.get(REVIEW_ROUTES_ENV.format(E=key))),
                slots_source=origin,
                coder_hosts=_names(source.get(CODER_HOSTS_ENV.format(E=key))),
                author_floor=_int(source.get(AUTHOR_FLOOR_ENV.format(E=key)), None),
                providers=_names(providers)
                if providers is not None
                else (ARETE_PROVIDERS if name == "arete" else GLIMMER_PROVIDERS if name == "glimmer" else ()),
            )
        )
    return out


def override_at(env: Mapping[str, str] | None = None) -> int:
    return _int((os.environ if env is None else env).get(OVERRIDE_ENV), DEFAULT_OVERRIDE) or 0


def triage_fraction(env: Mapping[str, str] | None = None) -> float:
    raw = str((os.environ if env is None else env).get(TRIAGE_FRACTION_ENV) or "").strip()
    if not raw:
        return DEFAULT_TRIAGE_FRACTION
    try:
        value = float(raw)
    except ValueError:
        return DEFAULT_TRIAGE_FRACTION
    return value if value > 0 else DEFAULT_TRIAGE_FRACTION


def triage_cap(code_share: int, fraction: float | None = None) -> int | None:
    """Triage slots inside a coding share of ``code_share`` (None = uncapped; at least one when the share has any)."""
    part = triage_fraction() if fraction is None else float(fraction)
    if part >= 1:
        return None
    code_share = max(0, int(code_share))
    return min(code_share, max(1, math.ceil(code_share * part))) if code_share else 0


# ---------------------------------------------------------------------------
# Demand: what the bus rows ask of the pool.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Demand:
    """Backlogs and holdings, per engine where a job names one."""

    coding_queued: int = 0
    coding_held: Mapping[str, int] = field(default_factory=dict)
    review_queued: Mapping[str, int] = field(default_factory=dict)
    review_held: Mapping[str, int] = field(default_factory=dict)
    #: control plane only: rows awaiting a reviewer pick that each engine could take (family rule applied)
    review_waiting: Mapping[str, int] = field(default_factory=dict)
    #: control plane only: distinct rows awaiting a pick (a row eligible on two engines counts once here)
    review_waiting_total: int = 0
    #: queued reviews with no engine pin. The claiming worker runs one on its own engine, so they are ALSO counted
    #: as review demand on the first engine (the default route; 2026-11-11: 29 unrouted reviews were invisible to
    #: the split, which then lent every slot to coding). Kept for the read model.
    review_unrouted: int = 0
    #: the part of ``coding_held`` that is ``triage:*`` (capped by :func:`triage_cap`)
    triage_held: Mapping[str, int] = field(default_factory=dict)
    coding_queued_on: Mapping[str, int] = field(default_factory=dict)

    def held_on(self, engine: str) -> int:
        return self.coding_held.get(engine, 0) + self.review_held.get(engine, 0)

    @property
    def coding_total(self) -> int:
        return int(self.coding_queued) + sum(int(v) for v in self.coding_held.values())

    def review_on(self, engine: str) -> int:
        return (
            int(self.review_queued.get(engine, 0))
            + int(self.review_held.get(engine, 0))
            + int(self.review_waiting.get(engine, 0))
        )

    @property
    def review_total(self) -> int:
        pinned = sum(int(v) for v in self.review_queued.values()) + sum(int(v) for v in self.review_held.values())
        return pinned + int(self.review_waiting_total)

    def as_dict(self) -> dict[str, Any]:
        return {
            "coding_queued": int(self.coding_queued),
            "coding_held": dict(self.coding_held),
            "coding_total": self.coding_total,
            "review_queued": dict(self.review_queued),
            "review_held": dict(self.review_held),
            "review_waiting": dict(self.review_waiting),
            "review_waiting_total": int(self.review_waiting_total),
            "review_total": self.review_total,
            "review_unrouted": int(self.review_unrouted),
            "triage_held": dict(self.triage_held),
        }


def _list(value: Any) -> list[str]:
    if isinstance(value, str):
        text = value.strip()
        if text.startswith("["):
            try:
                value = json.loads(text)
            except ValueError:
                return []
        else:
            value = [text] if text else []
    if not isinstance(value, (list, tuple)):
        return []
    return [str(item or "").strip().lower() for item in value if str(item or "").strip()]


def _kind(row: Mapping[str, Any]) -> str:
    return str(row.get("kind") or "").strip().lower()


def is_review(kind: str) -> bool:
    return kind.startswith("review")


def is_verify(kind: str) -> bool:
    return kind.startswith("verify")


def is_triage(kind: str) -> bool:
    return kind == "triage" or kind.startswith("triage:")


def _api_pinned(first: str) -> bool:
    return bool(first) and first.startswith(gpu_slots.API_PIN_PREFIXES)


def held_engine(engines_: Iterable[Engine], claimed_model: Any) -> Engine | None:
    """The pooled engine a running job's ``claimed_model`` is served by (review route, model or coder name)."""
    model = str(claimed_model or "").strip().lower()
    if not model:
        return None
    for engine in engines_:
        if model in engine.review_routes or model in engine.coder_names:
            return engine
    return None


def provider_engine(engines_: list[Engine], provider: str) -> Engine | None:
    """Match provider identities and custom aliases for configured engine routes."""
    for engine in engines_:
        if provider and provider in engine.providers:
            return engine
    return held_engine(engines_, provider) or held_engine(engines_, provider.removeprefix("custom."))


def _explicit_route_engine(engines_: list[Engine], row: Mapping[str, Any]) -> Engine | None:
    for cap in _list(row.get("required_capabilities")):
        if cap.startswith("route:"):
            route = cap.removeprefix("route:")
            engine = provider_engine(engines_, route)
            if engine is not None:
                return engine
            if engines_ and route == "coder":
                return engines_[0]
    return None


def bound_engine(engines_: list[Engine], row: Mapping[str, Any], *, model: Any, provider: Any) -> Engine | None:
    """Resolve the launch route, using worker provenance for unpinned and older claims."""
    model = str(model or "").strip().lower()
    provider = str(provider or "").strip().lower()
    first = gpu_slots.effective_model(_list(row.get("preferred_models")))
    model_engine = held_engine(engines_, model)
    if model_engine is None and _api_pinned(model):
        return None  # Includes a local lease redirected to a hosted model at claim time.
    explicit = _explicit_route_engine(engines_, row)
    if explicit is not None:
        return explicit
    if _route_pinned(row):
        return None
    review = is_review(_kind(row))
    if not review:
        direct = held_engine(engines_, provider) or held_engine(engines_, provider.removeprefix("custom."))
        if direct is not None:
            return direct
    preferred = held_engine(engines_, first)
    if preferred is None and _api_pinned(first):
        return None
    if review:
        # Claimed provenance identifies the engine actually running the review.
        return (
            model_engine
            or preferred
            or provider_engine(engines_, provider)
            or (
                engines_[0]
                if engines_
                and provider in {"local", "zoder"}
                and model in {"", "zoder", "coder"}
                and first in {"", "coder"}
                else None
            )
        )
    return (
        model_engine
        or preferred
        or provider_engine(engines_, provider)
        or (engines_[0] if engines_ and provider in {"local", "zoder"} and model in {"", "zoder", "coder"} else None)
    )


def _route_pinned(row: Mapping[str, Any]) -> bool:
    return any(cap.startswith("route:") for cap in _list(row.get("required_capabilities")))


def coding_engine_pin(engines_: list[Engine], row: Mapping[str, Any]) -> Engine | None | bool:
    """For an authoring row: the engine it rides, ``None`` when it does not ride the pool at all.

    ``True`` means "rides the pool, no engine named" (unpinned, or pinned to the default coder's names): the claim
    places it. A pin to a configured route names its engine. Hosted and unrecognized pins stay off the pool.
    """
    if not engines_:
        return None
    if _route_pinned(row):
        return _explicit_route_engine(engines_, row)
    first = gpu_slots.effective_model(_list(row.get("preferred_models")))
    if not first or first == "coder" or first in engines_[0].coder_names:
        return True
    for engine in engines_[1:]:
        if first in engine.coder_names:
            return engine
    return None


def _active(row: Mapping[str, Any], now: float) -> bool:
    if str(row.get("status") or "") not in ACTIVE_STATUSES:
        return False
    lease = row.get("claim_lease_expires_at")
    try:
        return lease is None or float(lease) > float(now)
    except (TypeError, ValueError):
        return True


def demand_from_jobs(rows: Iterable[Mapping[str, Any]], engines_: list[Engine], *, now: float) -> Demand:
    """Count the bus rows against the engines (pure). Verify jobs run tests only: they hold no slot."""
    coding_queued = 0
    coding_queued_on = {e.name: 0 for e in engines_}
    coding_held = {e.name: 0 for e in engines_}
    review_queued = {e.name: 0 for e in engines_}
    review_held = {e.name: 0 for e in engines_}
    triage_held = {e.name: 0 for e in engines_}
    unrouted = 0
    for row in rows or ():
        if not isinstance(row, Mapping):
            continue
        kind = _kind(row)
        status = str(row.get("status") or "")
        if is_verify(kind):
            continue
        if status == "queued":
            if is_review(kind):
                first = gpu_slots.effective_model(_list(row.get("preferred_models")))
                engine = _explicit_route_engine(engines_, row) or held_engine(engines_, first)
                if engine is None and first in {"", "coder"} and not _route_pinned(row):
                    unrouted += 1
                    engine = engines_[0] if engines_ else None
                if engine is not None:
                    review_queued[engine.name] += 1
            else:
                pin = coding_engine_pin(engines_, row)
                if pin is not None:
                    coding_queued += 1
                    engine = engines_[0] if pin is True else pin
                    coding_queued_on[engine.name] += 1
            continue
        if not _active(row, now):
            continue
        engine = bound_engine(engines_, row, model=row.get("claimed_model"), provider=row.get("claimed_provider"))
        if is_review(kind):
            if engine is not None:
                review_held[engine.name] += 1
            elif not _list(row.get("preferred_models")):
                unrouted += 1
        elif engine is not None:
            coding_held[engine.name] += 1
            if is_triage(kind):
                triage_held[engine.name] += 1
    return Demand(
        coding_queued=coding_queued,
        coding_held=coding_held,
        review_queued=review_queued,
        review_held=review_held,
        review_unrouted=unrouted,
        triage_held=triage_held,
        coding_queued_on=coding_queued_on,
    )


# ---------------------------------------------------------------------------
# The split (pure, deterministic).
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Share:
    engine: str
    slots: int
    reserve: int
    code: int
    review: int
    borrowed: int = 0

    def as_dict(self) -> dict[str, Any]:
        return {
            "engine": self.engine,
            "slots": self.slots,
            "reserve": self.reserve,
            "code": self.code,
            "review": self.review,
            "borrowed_from_reserve": self.borrowed,
        }


@dataclass(frozen=True)
class Split:
    shares: tuple[Share, ...]
    unmeasured: tuple[str, ...]
    coding_demand: int
    review_demand: int
    override_active: bool
    override_at: int
    contended: bool

    def share(self, engine: str) -> Share | None:
        for share in self.shares:
            if share.engine == engine:
                return share
        return None

    @property
    def code_total(self) -> int:
        return sum(s.code for s in self.shares)

    @property
    def review_total(self) -> int:
        return sum(s.review for s in self.shares)

    def as_dict(self) -> dict[str, Any]:
        return {
            "shares": [s.as_dict() for s in self.shares],
            "unmeasured": list(self.unmeasured),
            "code_total": self.code_total,
            "review_total": self.review_total,
            "coding_demand": self.coding_demand,
            "review_demand": self.review_demand,
            "contended": self.contended,
            "override_active": self.override_active,
            "override_at": self.override_at,
        }


def split(engines_: Iterable[Engine], demand: Demand, *, override: int = 0) -> Split:
    """Divide the measured engines' slots between coding and review for this tick.

    1. Each engine keeps ``reserve`` slots for review. Review demand an engine can take is absorbed by the reserves
       first, last engine first (the first engine is the default coder).
    2. The slots above the reserves are one pool. When coding demand plus the review demand left over fits, both
       get all they ask; otherwise the pool is shared in proportion to the two backlogs (review rounded up).
       The review share lands last engine first, bounded by eligible demand and each engine's author floor
       during contention with queued coding. The rest is coding.
    3. Override: with ``override`` > 0 and at least that many queued authoring jobs, reserve slots no review wants
       this tick are lent to coding, first engine first.

    An engine that cannot author (no claim models, no coder route) is review-only: all its slots are its reserve.
    """
    engines_ = list(engines_)
    pooled = [e for e in engines_ if e.measured]
    unmeasured = tuple(e.name for e in engines_ if not e.measured)
    reserve = {e.name: (int(e.slots) if not e.can_code else min(e.reserve, int(e.slots))) for e in pooled}
    flex = {e.name: int(e.slots) - reserve[e.name] for e in pooled}
    left = demand.review_total
    absorbed: dict[str, int] = {}
    for engine in reversed(pooled):
        take = min(reserve[engine.name], demand.review_on(engine.name), left)
        absorbed[engine.name] = take
        left -= take
    extra_demand = {e.name: max(0, demand.review_on(e.name) - absorbed[e.name]) for e in pooled}
    review_left = max(0, left)
    pool_size = sum(flex.values())
    coding = demand.coding_total
    contended = coding + review_left > pool_size
    if not contended:
        quota = review_left
    else:
        quota = min(review_left, math.ceil(pool_size * review_left / (coding + review_left)))
    extra: dict[str, int] = {}
    for engine in reversed(pooled):
        floor = engine.author_floor
        if floor is None:
            floor = DEFAULT_AUTHOR_FLOOR if engine is engines_[0] else 0
        code_floor = min(floor, flex[engine.name]) if demand.coding_queued else 0
        wanted = min(extra_demand[engine.name], flex[engine.name], quota)
        take = min(wanted, flex[engine.name] - code_floor)
        contended = contended or take < wanted
        extra[engine.name] = take
        quota -= take
    code = {e.name: flex[e.name] - extra[e.name] for e in pooled}
    lent = {e.name: 0 for e in pooled}
    active = bool(override) and demand.coding_queued >= override
    if active:
        want = coding - sum(code.values())
        for engine in pooled:
            if want <= 0:
                break
            if not engine.can_code:
                continue
            spare = reserve[engine.name] - absorbed[engine.name]
            give = max(0, min(spare, want))
            lent[engine.name] = give
            code[engine.name] += give
            want -= give
    shares = tuple(
        Share(
            engine=e.name,
            slots=int(e.slots),
            reserve=reserve[e.name],
            code=code[e.name],
            review=reserve[e.name] - lent[e.name] + extra[e.name],
            borrowed=lent[e.name],
        )
        for e in pooled
    )
    return Split(
        shares=shares,
        unmeasured=unmeasured,
        coding_demand=coding,
        review_demand=demand.review_total,
        override_active=active and any(lent.values()),
        override_at=int(override),
        contended=contended,
    )


# ---------------------------------------------------------------------------
# Claim verdicts (bus side).
# ---------------------------------------------------------------------------


ALLOW = "allow"
MOVE = "move"
FULL = "full"


@dataclass(frozen=True)
class ClaimVerdict:
    """What the pool says about one candidate: ``allow`` (its own engine), ``move`` (claim it on ``engine`` as
    ``model`` through ``route``) or ``full`` (no share left: the bounded-wait fall-through may still take it)."""

    action: str
    engine: str
    model: str = ""
    route: str = ""
    reason: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {"action": self.action, "engine": self.engine, "model": self.model, "route": self.route}


def movable(
    engine: Engine, row: Mapping[str, Any], *, family_of, author_ok, explicit: bool = False, host: str = ""
) -> str:
    """Why an authoring row may NOT be claimed on the later ``engine`` ('' when it may).

    The engine needs a coder route (what the worker runs) and a served model whose family is known, so the review
    of the work it authors can be kept off that family. A job the pool moves (not one its submitter pinned there,
    ``explicit``) must also be of a tier the engine's model may author.
    """
    if not engine.coder_route:
        return "no_coder_route"
    if engine.coder_hosts and str(host or "").strip().lower() not in engine.coder_hosts:
        return "host_lacks_coder_route"
    if not engine.model:
        return "no_engine_model"
    family = str(family_of(engine.model) or "")
    if not family or family.startswith("model:"):
        return "engine_family_unknown"
    if not explicit and not author_ok(engine.model, row):
        return "below_author_floor"
    return ""


def claim_binding(
    engines_: list[Engine], row: Mapping[str, Any], *, model: str | None, provider: str | None
) -> tuple[Engine | None, str]:
    """Identify the engine a candidate would launch on before any spillover."""
    # At claim time the explicit review pin binds the worker even if its registration
    # names a different model. Provenance updates later describe the actual launch.
    kind = _kind(row)
    if not engines_ or is_verify(kind):
        return None, ""
    route = _explicit_route_engine(engines_, row)
    first = gpu_slots.effective_model(_list(row.get("preferred_models")))
    preferred = held_engine(engines_, first)
    has_route_cap = _route_pinned(row)
    if route is None and not has_route_cap:
        # The job's explicit model takes precedence over a worker's default engine.
        if first and first != "coder" and preferred is None:
            return None, ""
        if is_review(kind):
            route = preferred
    engine = route or bound_engine(engines_, row, model=model, provider=provider)
    if engine is None and not has_route_cap:
        engine = route = preferred
    route_model = ""
    if route and held_engine(engines_, model) is not route:
        route_model = route.model or route.coder_route or next(iter(route.review_routes or route.claim_models), "")
    return engine, route_model


def claim_verdict(
    engines_: list[Engine],
    the_split: Split,
    demand: Demand,
    row: Mapping[str, Any],
    *,
    claim_model: str | None,
    claim_provider: str | None = None,
    family_of,
    author_ok,
    lane_b,
    skip: Iterable[str] = (),
    host: str = "",
    allow_move: bool = True,
) -> ClaimVerdict | None:
    """Admit the candidate against its own share and the engine's total occupied slots."""
    kind = _kind(row)
    engine, route_model = claim_binding(engines_, row, model=claim_model, provider=claim_provider)
    share = the_split.share(engine.name) if engine is not None else None
    if share is None:
        return None
    if is_review(kind):
        held = demand.review_held.get(engine.name, 0)
        if held >= share.review:
            return ClaimVerdict(FULL, engine.name, reason=f"{engine.name}: review share {share.review} held {held}")
        if demand.held_on(engine.name) >= share.slots:
            return ClaimVerdict(FULL, engine.name, reason=f"{engine.name}: all {share.slots} slots held")
        return ClaimVerdict(ALLOW, engine.name, model=route_model)

    pin = coding_engine_pin(engines_, row)
    explicit = isinstance(pin, Engine)
    if explicit and not _route_pinned(row) and allow_move and not lane_b(row):
        order = [pin]
    elif pin is True and engine is engines_[0] and allow_move and not lane_b(row):
        order = engines_
    else:
        order = [engine]
    home = engine
    why = []
    skipped = {str(name) for name in skip}
    for engine in order:
        if engine.name in skipped:
            why.append(f"{engine.name}: engine gate")
            continue
        share = the_split.share(engine.name)
        if share is None:
            why.append(f"{engine.name}: unmeasured")
            continue
        held = int(demand.coding_held.get(engine.name, 0))
        if held >= share.code:
            why.append(f"{engine.name}: code share {share.code} held {held}")
            continue
        if demand.held_on(engine.name) >= share.slots:
            why.append(f"{engine.name}: all {share.slots} slots held")
            continue
        if is_triage(kind):
            cap = triage_cap(share.code)
            triage_held = int(demand.triage_held.get(engine.name, 0))
            if cap is not None and triage_held >= cap:
                why.append(f"{engine.name}: triage cap {cap} of code share {share.code} held {triage_held}")
                continue
        if engine is home:
            return ClaimVerdict(ALLOW, engine.name, model=route_model)
        refusal = movable(engine, row, family_of=family_of, author_ok=author_ok, explicit=explicit, host=host)
        if refusal:
            why.append(f"{engine.name}: {refusal}")
            continue
        return ClaimVerdict(MOVE, engine.name, model=engine.model, route=engine.coder_route)
    return ClaimVerdict(FULL, order[0].name, reason="; ".join(why))


# ---------------------------------------------------------------------------
# Route shares (control-plane side).
# ---------------------------------------------------------------------------


def route_engine(engines_: Iterable[Engine], route: Any) -> Engine | None:
    """The engine a reviewer route runs on (its id, launch name or model is one of the engine's review routes)."""
    names = {str(getattr(route, attr, "") or "").strip().lower() for attr in ("id", "launch", "model")} - {""}
    for engine in engines_:
        if names & set(engine.review_routes):
            return engine
    return None


def route_concurrency(engines_: list[Engine], the_split: Split, routes: Iterable[Any]) -> dict[str, int]:
    """Concurrency per pooled reviewer route id: the engine's review share less what its OTHER routes hold."""
    routes = list(routes)
    by_engine: dict[str, list[Any]] = {}
    for route in routes:
        engine = route_engine(engines_, route)
        if engine is not None and the_split.share(engine.name) is not None:
            by_engine.setdefault(engine.name, []).append(route)
    out: dict[str, int] = {}
    for name, members in by_engine.items():
        share = the_split.share(name)
        total = sum(int(getattr(r, "in_flight", 0) or 0) for r in members)
        for route in members:
            others = total - int(getattr(route, "in_flight", 0) or 0)
            out[str(route.id)] = max(0, share.review - others)
    return out


def snapshot(engines_: list[Engine], demand: Demand, the_split: Split, *, mode_: str, now: float) -> dict[str, Any]:
    """The read model: configuration, demand and the split, as one JSON-ready dict."""
    stats = []
    for engine in engines_:
        name = engine.name
        share = the_split.share(name)
        authors = demand.coding_held.get(name, 0)
        reviews = demand.review_held.get(name, 0)
        stats.append(
            {
                **engine.as_dict(),
                "reserve": share.reserve if share else engine.reserve,
                "held_authors": authors,
                "held_reviews": reviews,
                "queued": demand.coding_queued_on.get(name, 0) + demand.review_queued.get(name, 0),
                "over": None
                if share is None
                else (authors > share.code or reviews > share.review or authors + reviews > share.slots),
            }
        )
    return {
        "mode": mode_,
        "computed_at": now,
        "engines": stats,
        "demand": demand.as_dict(),
        "split": the_split.as_dict(),
    }
