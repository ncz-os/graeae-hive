"""GPU slot budget for a role-slot pool (operator 2026-11-08, PRIORITY 0).

Every claimed job whose effective coder route is a GPU pool role occupies ONE
slot on the shared engine. Slots come from the engine's own metrics
(``max_num_seqs`` in ``vllm:cache_config_info``), never a hardcoded number;
the claim path refuses a new job once ``slots - reserve`` jobs are claimed.

The model names, metrics URL, ceilings and reserve are role-slot registry
facts (``hive.core.role_slots``): this module only does the arithmetic and the
matching. A pool role without declared caps claims nothing (fail-closed — a
missing budget is never "no cap"); an unknown slot count means no measurement
and therefore no measured cap (the registry ceilings still apply).
"""

from __future__ import annotations

import os
import re
import urllib.request
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from hive.core import role_slots

#: Env overrides for tests and ops. Neither names a model.
SLOTS_ENV = "HIVE_GPU_SLOTS"
METRICS_ENV = "HIVE_GPU_METRICS_URL"
#: Slots held back for the reserve kinds when the registry does not say.
DEFAULT_RESERVE = 3
DEFAULT_RESERVE_KINDS = ("review", "verify")

# CLI models advertised by the bus's dedicated Codex and reviewer seats.
CLI_SEAT_MODELS = (
    "muse-code",
    "gemini-3.8-flash",
    "gemini-3.8-flash-high",
    "gemini-3.8-flash-medium",
    "gemini-3.8-flash-low",
    "deepseek-v4.1-flash",
    "claude-sonnet-5-5",
    "gpt-6-luna",
    "gpt-6.1-terra",
    "gpt-6-sol",
    "gpt-6-astra",
    "gpt-6.2-sol",
    "gpt-6.2-astra",
)

#: Hosted API route prefixes (dep-0375 fourth correction, 2026-11-08): a job
#: pinned to one of these runs on its own engine, never on the pool's shared
#: one. Everything else is local and loads the pool engine.
API_PIN_PREFIXES = (
    "mimo",
    "deepseek",
    "minimax",
    "muse",
    "arcee",
    "stepfun",
    "eih",
    "nemotron",
    "glm",
    "gpt",
    "codex",
    "xai",
    "grok",
    # Alibaba Token Plan is hosted even though its route names do not use a
    # conventional API prefix. A plan pin must never bind to the local coder.
    "alibaba",
    "qwen4-max",
    "gemini-3.8-flash",
    "claude-sonnet-5-5",
)

_MAX_SEQS_RE = re.compile(r'vllm:cache_config_info\{[^}]*max_num_seqs="?(\d+)"?')


@dataclass(frozen=True)
class PoolCaps:
    """The budget of one GPU pool role, as declared in the registry."""

    role: str
    author_ceiling: int
    hard_ceiling: int
    reserve: int
    reserve_kinds: tuple[str, ...]
    metrics_url: str | None


def _int_meta(meta: Mapping[str, Any], key: str, default: int) -> int:
    value = meta.get(key, default)
    if isinstance(value, bool):
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def api_pin_exclusion_sql(column: str = "preferred_models", pool_models=None, kind_column: str = "kind") -> str:
    """``AND ...``: drop the rows whose job does not load the pool engine (the SQL twin of :func:`job_wants_role`).

    Always: a FIRST preferred model that is a hosted API route (API_PIN_PREFIXES). With ``pool_models`` (the role's
    own model names) also: a ``review:`` row pinned to any other route (it runs on that engine). Portable ``LIKE``
    over the stored JSON list; model names that are not plain identifiers are ignored (never interpolated).
    """
    col = f"lower(COALESCE({column}, ''))"
    likes = " OR ".join(f"{col} LIKE '[\"{p}%'" for p in API_PIN_PREFIXES)
    out = f" AND NOT ({likes})"
    if pool_models:
        names = [str(m or "").strip().lower() for m in pool_models]
        names = [n for n in names if n and re.fullmatch(r"[a-z0-9._:/-]+", n)]
        own = [f"{col} IN ('', '[]', 'null')", f"{col} LIKE '[\"coder\"%'"]
        own += [f"{col} LIKE '[\"{n}\"%'" for n in names]
        out += f" AND NOT ((lower(COALESCE({kind_column}, '')) LIKE 'review%' OR lower(COALESCE({kind_column}, '')) LIKE 'verify%') AND NOT ({' OR '.join(own)}))"
        # verify jobs run no model: they never hold a pool slot (the twin of job_wants_role, 2026-11-11)
        out += f" AND lower(COALESCE({kind_column}, '')) NOT LIKE 'verify%'"
    return out


#: Per local reviewer engine claim caps (2026-11-09): a review/verify pinned to a local route runs ON that engine
#: (worker -m <route>), so its claims are capped at the engine's parallel slots instead of the coder GPU pool.
#: ``HIVE_LOCAL_ROUTE_CAPS="route=slots,..."``; unset = no cap (fleet names live in the env, not the package).
LOCAL_ROUTE_CAPS_ENV = "HIVE_LOCAL_ROUTE_CAPS"


def local_route_caps(env: Mapping[str, str] | None = None) -> dict[str, int]:
    raw = str((os.environ if env is None else env).get(LOCAL_ROUTE_CAPS_ENV) or "")
    caps: dict[str, int] = {}
    for part in raw.split(","):
        name, _, value = part.partition("=")
        name = name.strip().lower()
        try:
            if name and re.fullmatch(r"[a-z0-9._:/-]+", name):
                caps[name] = max(0, int(value))
        except ValueError:
            continue
    return caps


def capped_local_route(preferred_models: Any, kind: Any, caps: Mapping[str, int]) -> str | None:
    """The capped local route a review job is pinned to, else None.

    Only review jobs run on a local reviewer engine. A verify job pinned to one (``HIVE_VERIFY_PREFERRED_MODELS``,
    to keep it off the coder pool) runs the test suite only, so it never counts against the engine's cap
    (2026-11-11: long verifies filled a reviewer engine cap while the engine sat idle and reviews went to APIs).
    """
    if not caps or not str(kind or "").strip().lower().startswith("review"):
        return None
    first = effective_model(preferred_models)
    return first if first in caps else None


def local_route_count_sql() -> str:
    """Active review/verify claims pinned to one route (bind: the JSON-prefix pattern, now)."""
    return (
        "SELECT COUNT(*) FROM jobs WHERE status IN ('offered','claimed','running') "
        "AND lower(COALESCE(preferred_models, '')) LIKE ? "
        "AND lower(COALESCE(kind, '')) LIKE 'review%' "
        "AND (claim_lease_expires_at IS NULL OR claim_lease_expires_at > ?)"
    )


def role_caps(role: role_slots.RoleSlot) -> PoolCaps:
    """The pool budget declared on ``role``; absent caps mean zero capacity."""
    meta = role.metadata or {}
    kinds = meta.get("pool_reserve_kinds")
    if isinstance(kinds, list):
        reserve_kinds = tuple(str(item or "").strip().lower() for item in kinds if str(item or "").strip())
    else:
        reserve_kinds = DEFAULT_RESERVE_KINDS
    url = meta.get("pool_metrics_url")
    return PoolCaps(
        role=role.name,
        author_ceiling=_int_meta(meta, "pool_author_ceiling", 0),
        hard_ceiling=_int_meta(meta, "pool_hard_ceiling", 0),
        reserve=_int_meta(meta, "pool_reserve", DEFAULT_RESERVE),
        reserve_kinds=reserve_kinds or DEFAULT_RESERVE_KINDS,
        metrics_url=str(url).strip() if isinstance(url, str) and url.strip() else None,
    )


def slots_from_text(text: str) -> int | None:
    """The engine ``max_num_seqs`` from a /metrics body, or None."""
    match = _MAX_SEQS_RE.search(text or "")
    if not match:
        return None
    try:
        value = int(match.group(1))
    except ValueError:
        return None
    return value if value > 0 else None


_CACHE: dict[str, tuple[float, int | None]] = {}
_CACHE_TTL_S = 60.0
#: Last successful reading: a transient metrics failure keeps enforcing the last
#: known budget instead of silently disabling the cap.
_LAST_GOOD: dict[str, int] = {}


def read_slots(metrics_url: str | None = None, env: Mapping[str, str] | None = None, opener=None) -> int | None:
    """Slots from ``HIVE_GPU_SLOTS`` (tests/override), else the engine /metrics.

    Without an override or a metrics URL (role registry or env) this is unknown
    (None): no network I/O on a bus that was not configured for it, and no
    invented number. A read is cached for a minute.
    """
    source = os.environ if env is None else env
    raw = str(source.get(SLOTS_ENV) or "").strip()
    if raw:
        try:
            return int(raw) if int(raw) > 0 else None
        except ValueError:
            return None
    url = str(metrics_url or "").strip() or str(source.get(METRICS_ENV) or "").strip()
    if not url:
        return None
    import time

    now = time.time()
    cached = _CACHE.get(url)
    if cached and now - cached[0] < _CACHE_TTL_S:
        return cached[1]
    fetch = opener or urllib.request.urlopen
    try:
        with fetch(url, timeout=1.5) as response:
            value = slots_from_text(response.read().decode("utf-8", "replace"))
    except Exception:  # noqa: BLE001 - an unreadable engine is unknown, never a guess
        value = _LAST_GOOD.get(url)
    if value is not None:
        _LAST_GOOD[url] = value
    _CACHE[url] = (now, value)
    return value


def claim_cap(slots: int, reserve: int = DEFAULT_RESERVE) -> int:
    """Jobs that may hold the pool: the engine slots minus the review reserve."""
    return max(1, int(slots) - int(reserve))


def effective_model(preferred_models: Any, *, default_model: str = "") -> str:
    """The job's first preferred model, or ``default_model`` when unpinned."""
    models = preferred_models or []
    if isinstance(models, str):
        models = [models]
    for raw in models:
        name = str(raw or "").strip().lower()
        if name:
            return name
    return str(default_model or "").strip().lower()


def route_pool_role(roles: Iterable[role_slots.RoleSlot], model: Any) -> role_slots.RoleSlot | None:
    """The pool role whose models serve ``model`` (a worker's registered route)."""
    return role_slots.pool_role_for_model(roles, model)


def job_pool_role(roles: Iterable[role_slots.RoleSlot], preferred_models: Any) -> role_slots.RoleSlot | None:
    """The pool role a job rides: the default pool role when unpinned, else by pin."""
    roles = list(roles)
    first = effective_model(preferred_models)
    if not first:
        return role_slots.default_pool_role(roles)
    return role_slots.pool_role_for_model(roles, first)


def job_wants_role(preferred_models: Any, role: role_slots.RoleSlot, kind: Any = None) -> bool:
    """Whether a claim on ``role`` counts this job against the pool.

    An unpinned job rides whatever pool route the worker claims on, and a pin to one of the role's models (or the
    bare ``coder``) is the pool's own work. A pin to a HOSTED API route runs off the pool. A pin to ANOTHER local
    engine depends on the kind: a ``review:`` job runs on that engine itself (worker 2026-11-09, -m <route>), so it
    takes no slot here -- counting it stalled every local review behind authoring (1955/1961 claims empty); any
    other kind is still driven by the pool's coder agent and takes a slot (dep-0375, 2026-11-08).

    A ``verify:`` job never does (2026-11-11): the worker clones, runs the suite on base and head and diffs the
    failures, with no model at all, so it holds no GPU slot whatever it is pinned to.
    """
    if str(kind or "").strip().lower().startswith("verify"):
        return False
    first = effective_model(preferred_models)
    if not first or first == "coder":
        return True
    if first in {str(item or "").strip().lower() for item in role.models}:
        return True
    if first.startswith(API_PIN_PREFIXES):
        return False
    return not str(kind or "").strip().lower().startswith(("review", "verify"))


def claim_takes_slot(
    claim_model: Any, preferred_models: Any, role: role_slots.RoleSlot | None, kind: Any = None
) -> bool:
    """Whether a claim by a worker running ``claim_model`` occupies one slot of ``role``.

    Only a claim that runs on the pool at all does (the worker's claimed model
    must serve the role); the job side is :func:`job_wants_role`. ``kind`` is
    deliberately absent: every kind is equal here, the reserve split lives in
    :func:`pool_allows`.
    """
    if role is None:
        return False
    if str(claim_model or "").strip().lower() not in {str(item or "").strip().lower() for item in role.models}:
        return False
    return job_wants_role(preferred_models, role, kind)


#: The engine-measured load gate (dep-0375, operator 2026-11-08: "we should
#: only be doling out as many local GPU jobs that we can actually process").
#: Lease counts overshoot: the serving engine is the truth. The env names and
#: the default are the deployed contract and must not change; the URL falls
#: back to the registry overlay's metrics endpoint when the legacy name is
#: unset. Unset/unreadable = no gate (fail open): a public deployment without
#: a GPU pool is untouched.
ENGINE_METRICS_ENV = "HIVE_QWEN_ENGINE_METRICS_URL"
ENGINE_MAX_QUEUE_ENV = "HIVE_QWEN_ENGINE_MAX_QUEUE"
DEFAULT_ENGINE_MAX_QUEUE = 18
_ENGINE_CACHE: dict = {"at": 0.0, "load": None}
_ENGINE_TTL_S = 5.0


def _engine_load_blocking(url: str, timeout: float = 1.5):
    """(running, waiting) read from a vLLM-style Prometheus endpoint, or None when unreadable."""
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310 - operator-configured URL
            text = resp.read().decode("utf-8", "replace")
    except Exception:  # noqa: BLE001 - any failure fails open
        return None

    def _val(name: str):
        m = re.search(r"^vllm:" + name + r"(?:\{[^}]*\})?\s+([0-9.eE+-]+)\s*$", text, re.M)
        return float(m.group(1)) if m else None

    running, waiting = _val("num_requests_running"), _val("num_requests_waiting")
    if running is None or waiting is None:
        return None
    return running, waiting


async def engine_has_room(now: float | None = None, env: Mapping[str, str] | None = None) -> bool:
    """False only when the configured engine reports running + waiting at or above the limit."""
    import asyncio
    import time

    source = os.environ if env is None else env
    url = str(source.get(ENGINE_METRICS_ENV) or "").strip() or str(source.get(METRICS_ENV) or "").strip()
    if not url:
        return True
    try:
        limit = int(source.get(ENGINE_MAX_QUEUE_ENV) or DEFAULT_ENGINE_MAX_QUEUE)
    except ValueError:
        limit = DEFAULT_ENGINE_MAX_QUEUE
    t = time.time() if now is None else now
    if _ENGINE_CACHE["load"] is None or t - _ENGINE_CACHE["at"] > _ENGINE_TTL_S:
        _ENGINE_CACHE["load"] = await asyncio.to_thread(_engine_load_blocking, url)
        _ENGINE_CACHE["at"] = t
    load = _ENGINE_CACHE["load"]
    if load is None:
        return True
    return (load[0] + load[1]) < limit


def engine_load_text(env: Mapping[str, str] | None = None) -> str:
    """The last engine reading the gate judged by, for the claim hold detail (``running+waiting N >= limit``)."""
    source = os.environ if env is None else env
    try:
        limit = int(source.get(ENGINE_MAX_QUEUE_ENV) or DEFAULT_ENGINE_MAX_QUEUE)
    except ValueError:
        limit = DEFAULT_ENGINE_MAX_QUEUE
    load = _ENGINE_CACHE["load"]
    if load is None:
        return f"engine load unknown (limit {limit})"
    return f"running+waiting {int(load[0] + load[1])} >= {ENGINE_MAX_QUEUE_ENV} {limit}"


#: Bounded-wait fall-through (operator 2026-11-11: "local GPU slots first; when saturated and backlog remains,
#: escalate to API"). A job whose FIRST preferred model rides the pool, which has waited this long while the pool
#: had no room, may be claimed on the job's next preferred hosted-API model instead. <= 0 turns it off.
FALLTHROUGH_WAIT_ENV = "HIVE_POOL_FALLTHROUGH_WAIT_S"
DEFAULT_FALLTHROUGH_WAIT_S = 900.0
#: Known off-pool models in preference order. ``HIVE_POOL_FALLTHROUGH_MODELS`` replaces the defaults.
FALLTHROUGH_MODELS_ENV = "HIVE_POOL_FALLTHROUGH_MODELS"
DEFAULT_FALLTHROUGH_MODELS = (
    "muse-spark-1.3-contributor",
    "deepseek-flash",
    "deepseek",
    "mimo-v2.6-flash",
    "MiniMax-M3",
    "MiniMax-M3.1-Flash",
    "glm-5.3",
    "qwen4-max",
    *CLI_SEAT_MODELS,
)
#: Explicit MiniMax pins use the provider capacity gate. A local pool
#: fall-through cannot start an additional MiniMax session.
FALLTHROUGH_SKIP_PREFIXES = ("minimax",)


def fallthrough_wait_s(env: Mapping[str, str] | None = None) -> float | None:
    """Seconds a pool job waits before it may fall through, or None when the fall-through is off."""
    raw = str((os.environ if env is None else env).get(FALLTHROUGH_WAIT_ENV) or "").strip()
    if not raw:
        return DEFAULT_FALLTHROUGH_WAIT_S
    try:
        value = float(raw)
    except ValueError:
        return DEFAULT_FALLTHROUGH_WAIT_S
    return value if value > 0 else None


def fallthrough_models(env: Mapping[str, str] | None = None) -> tuple[str, ...]:
    """The hosted models a pool job may fall through to, in the operator's order (env override, else the default).

    The order matters for an UNPINNED job (2026-11-11): it named no next model, so it falls onto the first fit.
    """
    names = _configured_fallthrough_models(env)
    from hive.core import model_registry

    return tuple(name for name in names if not model_registry.off_until_active(name))


def _configured_fallthrough_models(env: Mapping[str, str] | None = None) -> tuple[str, ...]:
    raw = str((os.environ if env is None else env).get(FALLTHROUGH_MODELS_ENV) or "").strip()
    names = raw.split(",") if raw else DEFAULT_FALLTHROUGH_MODELS
    out: list[str] = []
    for raw_name in names:
        name = raw_name.strip().lower()
        if name and name not in out:
            out.append(name)
    return tuple(out)


def _is_mimo(model: str) -> bool:
    return model.startswith("mimo") or "/mimo" in model or model.startswith("xiaomi")


def fallthrough_model(
    preferred_models: Any,
    role: role_slots.RoleSlot | None,
    kind: Any,
    *,
    queued_at: Any,
    now: float,
    wait_s: float | None,
    author_model: Any = None,
    family_of=None,
    forbidden=None,
    allowed: Iterable[str] | None = None,
    skip_reasons: list[str] | None = None,
) -> str | None:
    """The hosted model a job held back by a saturated pool may be claimed on, or None.

    Only a job that loads the pool (:func:`job_wants_role`) and has waited at least ``wait_s`` since it was queued
    falls through. A PINNED job falls only onto a LATER entry of its own ``preferred_models`` that is one of the
    ``allowed`` hosted models (default :func:`fallthrough_models`): another pool model or local engine is not known
    to have room, and a single pin names no next model. An UNPINNED job (no ``preferred_models``; 2026-11-11: 28
    unpinned reviews sat 7-73 min behind a saturated engine while 26 pool workers idled) falls onto the FIRST
    ``allowed`` model that fits, in the operator's order, never MiMo. MiniMax is always skipped
    (``FALLTHROUGH_SKIP_PREFIXES``), as are dedicated CLI seats, a ``forbidden`` name and a model over its monthly budget
    (:mod:`hive.core.budget_gate`). A ``review:``/``verify:`` job never falls onto MiMo and never onto the author's
    family: without an ``author_model`` (or a ``family_of``) it does not fall through at all (fail closed: a
    reviewer family the bus cannot check is not a non-author family).
    """
    from hive.core import budget_gate

    if role is None or wait_s is None:
        return None
    try:
        waited = float(now) - float(queued_at)
    except (TypeError, ValueError):
        return None
    if waited < float(wait_s):
        return None
    models = preferred_models or []
    if isinstance(models, str):
        models = [models]
    names = [str(item or "").strip().lower() for item in models]
    names = [n for n in names if n]
    from hive.core import model_registry

    first_stopped = bool(names and model_registry.off_until_active(names[0]))
    if not first_stopped and (len(names) == 1 or not job_wants_role(names, role, kind)):
        return None
    review = str(kind or "").strip().lower().startswith(("review", "verify"))
    author_family = ""
    if review:
        author = str(author_model or "").strip()
        if not author or family_of is None:
            return None
        author_family = str(family_of(author) or "")
        if not author_family:
            return None
    pool_names = {str(item or "").strip().lower() for item in role.models} | {"coder"}
    hosted = (
        list(_configured_fallthrough_models()) if allowed is None else [str(a or "").strip().lower() for a in allowed]
    )
    # a pinned job keeps its own order; an unpinned one takes the operator's list and never MiMo (bulk authoring
    # only, and never a reviewer)
    candidates = names[1:] if names else hosted
    if first_stopped:
        candidates = list(dict.fromkeys([*candidates, *hosted]))
    skip_mimo = review or not names
    for name in candidates:
        stopped_until = model_registry.off_until_active(name)
        if stopped_until:
            if skip_reasons is not None:
                skip_reasons.append(f"{name}: off_until {stopped_until}")
            continue
        if name in pool_names or name not in hosted:
            if skip_reasons is not None:
                skip_reasons.append(f"{name}: not a hosted fall-through route")
            continue
        if name.startswith(FALLTHROUGH_SKIP_PREFIXES):
            if skip_reasons is not None:
                skip_reasons.append(f"{name}: excluded provider")
            continue
        if name in CLI_SEAT_MODELS:
            if skip_reasons is not None:
                skip_reasons.append(f"{name}: requires a CLI seat")
            continue
        if forbidden is not None and forbidden(name):
            if skip_reasons is not None:
                skip_reasons.append(f"{name}: forbidden route")
            continue
        if budget_gate.blocks(name, None):
            if skip_reasons is not None:
                skip_reasons.append(f"{name}: over budget")
            continue  # over its monthly budget (2026-11-11): overflow is never the hard lane
        if skip_mimo and _is_mimo(name):
            if skip_reasons is not None:
                skip_reasons.append(f"{name}: MiMo is not an eligible fall-through")
            continue
        if review and str(family_of(name) or "") == author_family:
            if skip_reasons is not None:
                skip_reasons.append(f"{name}: same family as author")
            continue
        return name
    return None


def fallthrough_state(queued_at: Any, now: float, wait_s: float | None) -> str:
    """Why a held job did not fall through yet: ``off``, ``waiting`` (inside the bounded wait) or ``eligible``."""
    if wait_s is None:
        return "off"
    try:
        waited = float(now) - float(queued_at)
    except (TypeError, ValueError):
        return "waiting"
    return "waiting" if waited < float(wait_s) else "eligible"


def pool_allows(kind: Any, occupancy: int, caps: PoolCaps) -> bool:
    """May one more ``kind`` job claim given ``occupancy`` active leases?

    Reserve kinds (``review:``/``verify:`` prefixed by default) may use the
    reserve up to the hard ceiling; authoring stops at the author ceiling. A
    role that declared no budget claims nothing.
    """
    if caps.hard_ceiling <= 0:
        return False
    reserve = str(kind or "").lower().startswith(tuple(caps.reserve_kinds))
    return occupancy < (caps.hard_ceiling if reserve else caps.author_ceiling)


#: Job states that hold or reserve a pool slot (one rule for every backend: an
#: offered row is routed to a worker and counts as assigned, 2026-10-01).
POOL_HOLDING_STATUSES = frozenset({"offered", "claimed", "running"})


def claimed(rows: Iterable[Any], models: Iterable[str]) -> int:
    """Rows holding or reserving the pool (CLAIMED model one of ``models``)."""
    wanted = {str(item or "").strip().lower() for item in models if str(item or "").strip()}
    count = 0
    for row in rows or ():
        if isinstance(row, Mapping):
            status = str(row.get("status") or "")
            model = row.get("claimed_model")
        else:
            status = str(row[0] or "") if len(row) > 0 else ""
            model = row[1] if len(row) > 1 else None
        if status in POOL_HOLDING_STATUSES and str(model or "").strip().lower() in wanted:
            count += 1
    return count


def slot_available(claimed_count: int, slots: int | None, reserve: int = DEFAULT_RESERVE) -> bool:
    """Whether one more job may claim (no slots read = no measured cap)."""
    if slots is None:
        return True
    return int(claimed_count) < claim_cap(slots, reserve)
