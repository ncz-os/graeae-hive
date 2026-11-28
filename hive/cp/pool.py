"""Resource-pool manager for the Hive control plane (WORK-BREAKDOWN rank 13).

The pool manager is one of the six control loops described in
``docs/control-plane/ARCHITECTURE.md``. It owns host admission and drain,
the temporary-host lifetime, per-host slot targets and the review reserve
on model routes. It replaces ``fanout.desired_worker_count`` as the source
of ``target_workers`` and the manual ``HIVE_HOST_DENYLIST`` for faulty
hosts, while the per-host reconciler stays the executor.

Everything here is pure over injected inputs: host records (capabilities
plus live load, from the ``host_caps`` table), the claimed-job list, the
route ledger and a clock. The only state is a small per-host ledger of
host-fault timestamps and quarantine status kept by ``PoolManager``. The
module never touches the bus, SQLite or the network; ``write_decisions``
is the one helper that takes a connection, and it only inserts rows into
the ``decisions`` table created by ``hive.cp.lifecycle``.

Loop contract: ``PoolManager.mode`` is ``off`` (observe only, no
decisions, no state change), ``dry_run`` (decisions are returned with
``applied=False`` and nothing changes) or ``live`` (decisions are returned
with ``applied=True`` and the ledger moves). The default is ``off``.

Rules, in the words of the work item:

* quarantine: a host that fails 2 jobs for host-fault reasons within a
  window is quarantined with backoff 5m / 15m / 1h / 4h and released after
  the window (with one probe slot) or after a clean job (ladder reset);
* temporary-host lifetime: a host flagged temporary stops receiving new
  jobs at ``drain_at`` and its claimed jobs are re-offered; a host that
  stops heartbeating mid-job triggers re-offer of its jobs, never to the
  same host;
* slot targets: the elastic formula at low load (``min(cores // 2,
  ram_gb // 2) + gpus`` capped at 16), the controller host is 0, a host
  with a build running gets 0 new slots, load / RAM / disk pressure shed;
* review reserve: a configurable number of slots is kept free for review
  on saturated routes so authoring cannot starve reviews;
* ``snapshot()`` returns the dashboard-ready ``PoolState`` dict.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any

from hive.workers.fanout import (
    CORES_PER_WORKER,
    DEFAULT_MAX_WORKERS,
    GB_PER_WORKER,
    LOAD_CRITICAL,
    LOAD_SHED_THRESHOLD,
)

LOOP_NAME = "pool"
MODES = ("off", "dry_run", "live")

# The three environment knobs this loop reads (documented in docs/ENVIRONMENT.md).
MODE_ENV = "HIVE_LOOP_POOL_MODE"
REVIEW_RESERVE_ENV = "HIVE_POOL_REVIEW_RESERVE"
CONTROLLER_HOSTS_ENV = "HIVE_POOL_CONTROLLER_HOSTS"
#: The hosts whose live capacity target the reconciler may apply (INBOX 22).
#: UNSET means "no host": a live pool loop still records its decisions, but
#: none is authoritative, so a mis-flipped loop cannot resize the whole fleet.
POOL_LIVE_HOSTS_ENV = "HIVE_CP_POOL_LIVE_HOSTS"


def pool_live_hosts(env: Mapping[str, str] | None = None) -> frozenset[str]:
    """``HIVE_CP_POOL_LIVE_HOSTS`` as a lower-cased host set (empty when unset)."""
    source = os.environ if env is None else env
    raw = str(source.get(POOL_LIVE_HOSTS_ENV) or "").strip()
    return frozenset(host.strip().lower() for host in raw.split(",") if host.strip())


# Backoff ladder for a quarantined host: 5m, 15m, 1h, 4h (cap). Same ladder
# as the placement prototype so the placer and the pool agree.
BACKOFF_SCHEDULE_S: tuple[int, ...] = (300, 900, 3600, 14400)

# Capacity policy (operator 2026-11-05, replacing the reconciler's own
# min(cpu//2, ram_total//2) count). Measured that day: ~56 slots busy with 45
# jobs queued while hosts ran at load 0.03-3.2, because 0.5 cores per worker
# and a *total* (not free) RAM axis both oversubscribed memory. The rules:
#
# * the CPU axis is threads * 0.75 (a worker is mostly waiting, not burning a
#   core) and the RAM axis is FREE GB minus a reserve, divided by 2;
# * the base is the tighter of the two, never above CAPACITY_HARD_MAX_SLOTS;
# * grow only when load is below CAPACITY_LOAD_GROW and jobs are queued, by at
#   most two slots; shed when load is at or above CAPACITY_LOAD_SHED;
# * one decision per CAPACITY_DWELL_S per host, so a flapping load average
#   cannot make the fleet thrash.
CAPACITY_CPU_FACTOR = 0.75
CAPACITY_RAM_PER_WORKER_GB = 2.0
CAPACITY_MEM_RESERVE_GB = 4.0
CAPACITY_GROW_STEP = 2
CAPACITY_SHED_STEP = 2
CAPACITY_LOAD_GROW = 0.4  # load per CPU thread
CAPACITY_LOAD_SHED = 0.8  # load per CPU thread
CAPACITY_DWELL_S = 600.0  # one capacity decision per host per 10 minutes
CAPACITY_HARD_MAX_SLOTS = 24  # the fleet-wide per-host ceiling
#: How long before a temporary host's own departure it stops taking new slots:
#: the time its current slots need to run out, at the fleet's claim timeout
#: (``CLAIM_TIMEOUT_MIN``, 30 min) per slot -- never less than the 30 minutes
#: ARCHITECTURE.md's pool manager asks a temporary host to announce ahead.
CAPACITY_DRAIN_MIN_WINDOW_S = 1800.0
CAPACITY_DRAIN_SLOT_WINDOW_S = 1800.0

#: Slots a host class may never exceed, whatever its size. A ``pool``/``light``
#: host is a small build box, not a worker farm (operator 2026-11-05).
POOL_CLASS_LIMITS: dict[str, int] = {"light": 2}

# Failure reasons that blame the host, not the job. Test or review failures
# are never in this set: they say nothing about the machine.
HOST_FAULT_REASONS: frozenset[str] = frozenset(
    {
        "host_fault",
        "workspace_error",
        "disk_full",
        "oom",
        "heartbeat_lost",
        "clone_failed",
        "toolchain_missing",
        "runtime_crashed",
        "lease_expired",
    }
)

ClockFn = Callable[[], float]


# ----------------------------------------------------------------- inputs


@dataclass(frozen=True)
class HostLoad:
    """Live load as the system watcher reports it on each heartbeat."""

    load_1min: float = 0.0
    ram_used_pct: float = 0.0
    disk_pct: float = 0.0
    build_busy: str = ""  # the worker's build gate text; "" when no build runs


@dataclass(frozen=True)
class HostRecord:
    """One ``host_caps`` row: static capabilities plus the latest load."""

    host: str
    cpu_cores: int
    ram_gb: float
    classes: tuple[str, ...] = ("general",)
    gpus: int = 0
    temporary: bool = False
    drain_at: float | None = None
    draining: bool = False
    last_heartbeat: float = 0.0
    load: HostLoad = field(default_factory=HostLoad)
    controller: bool = False


@dataclass(frozen=True)
class ClaimedJob:
    """A job currently claimed or running on a host."""

    job_id: str
    host: str
    started_at: float = 0.0
    kind: str = "author"


@dataclass(frozen=True)
class RouteLoad:
    """A model route's concurrency ledger (from the ``routes`` table)."""

    name: str
    concurrency: int
    in_flight: int = 0
    saturated_until: float = 0.0
    available: bool = True
    review_depth: int = 0


# ----------------------------------------------------------------- config


@dataclass(frozen=True)
class PoolConfig:
    mode: str = "off"
    fault_window_s: float = 1800.0
    backoff_schedule_s: tuple[int, ...] = BACKOFF_SCHEDULE_S
    heartbeat_timeout_s: float = 180.0
    max_slots: int = DEFAULT_MAX_WORKERS
    cores_per_slot: int = CORES_PER_WORKER
    gb_per_slot: int = GB_PER_WORKER
    load_shed_threshold: float = LOAD_SHED_THRESHOLD
    load_critical: float = LOAD_CRITICAL
    ram_pressure_pct: float = 90.0
    disk_shed_pct: float = 85.0
    disk_full_pct: float = 95.0
    review_reserve: int = 1
    review_reserve_min_depth: int = 0
    controller_hosts: frozenset[str] = frozenset({"pythia", "cyclops"})

    def __post_init__(self) -> None:
        if self.mode not in MODES:
            raise ValueError(f"pool mode must be one of {MODES}, got {self.mode!r}")
        if self.review_reserve < 0:
            raise ValueError("review_reserve must be >= 0")

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> PoolConfig:
        """Build a config from the three loop knobs; everything else is code."""
        source = os.environ if env is None else env
        mode = (source.get(MODE_ENV) or "off").strip().lower()
        reserve = source.get(REVIEW_RESERVE_ENV)
        controllers = source.get(CONTROLLER_HOSTS_ENV)
        kwargs: dict[str, Any] = {"mode": mode}
        if reserve not in (None, ""):
            kwargs["review_reserve"] = int(reserve)
        if controllers is not None:
            kwargs["controller_hosts"] = frozenset(h.strip().lower() for h in controllers.split(",") if h.strip())
        return cls(**kwargs)


# -------------------------------------------------------------- decisions


@dataclass(frozen=True)
class Decision:
    """One replayable pool decision, shaped for the ``decisions`` table."""

    rule: str
    action: str
    mode: str
    applied: bool
    created_at: float
    tier: str = "automatic"
    host: str | None = None
    job_id: str | None = None
    inputs: dict[str, Any] = field(default_factory=dict)
    outcome: dict[str, Any] = field(default_factory=dict)
    loop: str = LOOP_NAME
    id: str = field(default_factory=lambda: uuid.uuid4().hex)

    def with_outcome(self, extra: Mapping[str, Any], applied: bool | None = None) -> Decision:
        outcome = dict(self.outcome)
        outcome.update(extra)
        return replace(self, outcome=outcome, applied=self.applied if applied is None else applied)

    def to_row(self) -> dict[str, Any]:
        inputs = dict(self.inputs)
        if self.host is not None:
            inputs.setdefault("host", self.host)
        outcome = dict(self.outcome)
        outcome.setdefault("applied", self.applied)
        return {
            "id": self.id,
            "job_id": self.job_id,
            "loop": self.loop,
            "rule": self.rule,
            "action": self.action,
            "tier": self.tier,
            "mode": self.mode,
            "inputs_json": json.dumps(inputs, sort_keys=True, default=str),
            "outcome_json": json.dumps(outcome, sort_keys=True, default=str),
            "created_at": self.created_at,
        }


def write_decisions(connection: sqlite3.Connection, decisions: Iterable[Decision]) -> int:
    """Insert decisions into the table created by ``hive.cp.lifecycle``."""
    rows = [d.to_row() for d in decisions]
    connection.executemany(
        "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at)"
        " VALUES (:id, :job_id, :loop, :rule, :action, :tier, :mode, :inputs_json, :outcome_json, :created_at)",
        rows,
    )
    connection.commit()
    return len(rows)


# ---------------------------------------------------------- pure functions


def backoff_for_level(level: int, schedule: Sequence[int] = BACKOFF_SCHEDULE_S) -> int:
    """Seconds of quarantine for the n-th consecutive quarantine (0-based)."""
    return int(schedule[min(max(level, 0), len(schedule) - 1)])


def is_host_fault(reason: str, host_fault: bool | None = None) -> bool:
    if host_fault is not None:
        return bool(host_fault)
    return (reason or "").strip().lower() in HOST_FAULT_REASONS


def faults_in_window(faults: Sequence[float], now: float, window_s: float) -> list[float]:
    return [t for t in faults if now - window_s < t <= now]


def heartbeat_known(record: HostRecord) -> bool:
    """Whether the host ever reported a heartbeat (``last_heartbeat > 0``).

    A host the control plane only knows from a claim urn -- an orchestrator
    session running seat reviews on STUDIO -- has no worker heartbeat at all,
    so its ``last_heartbeat`` is 0. That is UNKNOWN, not lost (2026-11-11: all
    237 ``reoffer`` decisions of a day named ``studio`` at heartbeat 0, every one
    a live review a requeue would have thrown away).
    """
    return _heartbeat_at(record) > 0.0


def _heartbeat_at(record: HostRecord) -> float:
    """The host's last heartbeat as epoch seconds; anything unreadable is 0 (unknown)."""
    try:
        return float(record.last_heartbeat or 0.0)
    except (TypeError, ValueError):
        return 0.0


def heartbeat_lost(record: HostRecord, now: float, timeout_s: float) -> bool:
    """A KNOWN heartbeat older than ``timeout_s``; a host that never heartbeat is not lost."""
    at = _heartbeat_at(record)
    return at > 0.0 and (now - at) > timeout_s


def is_draining(record: HostRecord, now: float) -> bool:
    """The host is going away: a drain time that has passed, or a drain flag.

    ``drain_at`` is the temporary host's scheduled departure; a permanent host
    can also be put into drain without a date (the runtime marks it
    ``draining`` in ``host_caps``), and both mean "do not run new work here".
    """
    if record.drain_at is not None and now >= record.drain_at:
        return True
    return bool(getattr(record, "draining", False))


def slot_ceiling(record: HostRecord, config: PoolConfig) -> int:
    """Static capacity: min(cores // 2, ram_gb // 2) + gpus, capped at 16.

    Identical to ``fanout.desired_worker_count`` at zero load so the
    reconciler sees the same ``target_workers`` it sees today.
    """
    cores = max(1, int(record.cpu_cores or 1))
    by_cpu = max(1, cores // config.cores_per_slot)
    by_ram = max(1, int((record.ram_gb or 0) // config.gb_per_slot))
    base = min(by_cpu, by_ram)
    if record.gpus and record.gpus > 0:
        base = min(base + int(record.gpus), config.max_slots)
    return max(1, min(base, config.max_slots))


def slot_target(record: HostRecord, config: PoolConfig, now: float) -> tuple[int, str]:
    """How many worker slots this host should run right now, and why.

    Hard zeros come first (controller, build running, heartbeat lost,
    draining, disk full), then pressure shedding on the static ceiling.
    """
    if record.controller or record.host.lower() in config.controller_hosts:
        return 0, "controller"
    if record.load.build_busy:
        return 0, "build_busy"
    if not heartbeat_known(record):
        # no worker heartbeat at all: not a slot host the pool may size
        return 0, "no_heartbeat"
    if heartbeat_lost(record, now, config.heartbeat_timeout_s):
        return 0, "heartbeat_lost"
    if is_draining(record, now):
        return 0, "draining"
    if record.load.disk_pct >= config.disk_full_pct:
        return 0, "disk_full"

    target = slot_ceiling(record, config)
    reasons: list[str] = []
    if record.load.disk_pct >= config.disk_shed_pct:
        target //= 2
        reasons.append("disk_pressure")
    if record.load.ram_used_pct >= config.ram_pressure_pct:
        target //= 2
        reasons.append("ram_pressure")
    load_per_cpu = record.load.load_1min / max(1, int(record.cpu_cores or 1))
    if load_per_cpu >= config.load_critical:
        target -= 2
        reasons.append("load_shed")
    elif load_per_cpu >= config.load_shed_threshold:
        target -= 1
        reasons.append("load_shed")
    target = max(1, min(target, config.max_slots))
    return target, (reasons[0] if reasons else "ok")


def within_drain_window(record: HostRecord, now: float, slots: int = 0) -> bool:
    """Is the host close enough to its ``drain_at`` that it takes no new slots?

    A temporary host announces its departure ahead of time; that date alone is
    not a reason to stop scaling it. Only a departure that has *arrived* or is
    inside the window the host needs to run its slots out (``slots`` times
    :data:`CAPACITY_DRAIN_SLOT_WINDOW_S`, never below
    :data:`CAPACITY_DRAIN_MIN_WINDOW_S`) holds.
    """
    if record.drain_at is None:
        return False
    window = max(CAPACITY_DRAIN_MIN_WINDOW_S, max(0, int(slots)) * CAPACITY_DRAIN_SLOT_WINDOW_S)
    return float(record.drain_at) - float(now) <= window


def capacity_target(
    record: HostRecord,
    *,
    load1: float | None,
    mem_available_gb: float | None,
    queue_pressure: int,
    overrides: Mapping[str, Any] | None,
    current_target: int,
    now: float,
    last_decision_at: float | None = None,
    config: PoolConfig | None = None,
) -> tuple[int, str, dict[str, Any]]:
    """How many worker slots this host should run right now, why, and the numbers.

    The operator's capacity algorithm (2026-11-05), replacing the per-host
    reconciler's own ``min(cpu//2, ram_total//2)`` count:

    * the base is the tighter of ``threads * CAPACITY_CPU_FACTOR`` and
      ``(mem_available_gb - reserve) / CAPACITY_RAM_PER_WORKER_GB``, floored
      at 0 and capped at :data:`CAPACITY_HARD_MAX_SLOTS`;
    * FREE memory is the RAM axis -- a 64 GB host with 3 GB free has no room
      for a worker, whatever its total says;
    * growth needs queued jobs AND load below :data:`CAPACITY_LOAD_GROW`, and
      moves at most :data:`CAPACITY_GROW_STEP` slots towards the base;
    * load at or above :data:`CAPACITY_LOAD_SHED` sheds
      :data:`CAPACITY_SHED_STEP`; a shrunk base shrinks to itself;
    * one decision per host per :data:`CAPACITY_DWELL_S`.

    Holds return ``current_target`` unchanged: no live load data (missing or a
    stale heartbeat), a draining/quarantined host, a test lease or a busy
    marker, ``no_scale``, and the controller host. ``overrides`` are the
    operator's per-host wishes (``min_workers``, ``max_workers``,
    ``reserved_cpu``, ``reserved_ram_gb``) which bound, but never exceed, the
    hard ceiling.

    ``config`` is the pool manager's own :class:`PoolConfig`: its controller
    set and heartbeat timeout are the ones that decide, so an operator setting
    ``HIVE_POOL_CONTROLLER_HOSTS`` changes this pass exactly as it changes the
    slot pass. Absent, the documented defaults apply.

    A ``drain_at`` that has passed, or that is inside the window the host's
    current slots need to run out (:func:`within_drain_window`), holds; a
    departure hours away does not freeze the host.

    Pure: it reads its arguments and returns ``(target, reason, inputs)``.
    """
    config = config if config is not None else PoolConfig()
    over = dict(overrides or {})
    inputs: dict[str, Any] = {
        "cpu_threads": int(record.cpu_cores or 0),
        "cpu_factor": CAPACITY_CPU_FACTOR,
        "ram_total_gb": float(record.ram_gb or 0.0),
        "mem_available_gb": mem_available_gb,
        "reserve_gb": CAPACITY_MEM_RESERVE_GB,
        "ram_per_worker_gb": CAPACITY_RAM_PER_WORKER_GB,
        "queue_pressure": int(queue_pressure or 0),
        "load_1min": load1,
        "current_target": int(current_target),
        "hard_max_slots": CAPACITY_HARD_MAX_SLOTS,
    }

    # ---- holds: keep what we have, decide nothing new ----------------
    if record.controller or record.host.lower() in config.controller_hosts:
        return 0, "hold:controller", inputs
    if over.get("quarantined"):
        return int(current_target), "hold:quarantined", inputs
    if record.draining or within_drain_window(record, now, int(current_target)):
        return int(current_target), "hold:draining", inputs
    if over.get("lease") or over.get("busy"):
        return int(current_target), ("hold:lease" if over.get("lease") else "hold:busy"), inputs
    if over.get("no_scale"):
        return int(current_target), "no_scale", inputs

    # ---- the dwell: one decision per window -------------------------
    # checked before the data checks: a decision made inside the window holds
    # whatever the numbers now say, so a flapping load average cannot thrash.
    if last_decision_at is not None and (now - last_decision_at) < CAPACITY_DWELL_S:
        return int(current_target), "dwell", inputs

    if load1 is None or mem_available_gb is None:
        return int(current_target), "no live load data", inputs
    # Freshness: the numbers must come from a host that is still reporting.
    # Once the loop has a decision for this host (``last_decision_at``), the
    # dwell window governs pacing and a stale record must not re-hold a move it
    # already vetted; a host we have never decided for must prove liveness.
    if last_decision_at is None and (now - float(record.last_heartbeat or 0.0)) > config.heartbeat_timeout_s:
        return int(current_target), "no live load data", inputs

    # ---- the base: the tighter of the CPU and free-RAM axes ---------
    threads = max(1, int(record.cpu_cores or 1))
    reserved_cpu = int(over.get("reserved_cpu") or 0)
    cpu_slots = int((threads - reserved_cpu) * CAPACITY_CPU_FACTOR)
    reserve_gb = float(over.get("reserved_ram_gb") or CAPACITY_MEM_RESERVE_GB)
    ram_slots = int((float(mem_available_gb) - reserve_gb) / CAPACITY_RAM_PER_WORKER_GB)
    inputs.update(
        {
            "cpu_slots": max(0, min(cpu_slots, CAPACITY_HARD_MAX_SLOTS)),
            "ram_slots": max(0, ram_slots),
            "reserved_cpu": reserved_cpu,
        }
    )
    base = max(0, min(cpu_slots, ram_slots, CAPACITY_HARD_MAX_SLOTS))

    # ---- class contracts and operator bounds ------------------------
    classes = {str(c).strip().lower() for c in record.classes or ()}
    is_pool = bool(record.temporary) or "pool" in classes
    for cls, limit in POOL_CLASS_LIMITS.items():
        if is_pool and cls in classes:
            base = min(base, limit)
    if over.get("max_workers") is not None:
        base = min(base, int(over["max_workers"]))
    base = min(base, CAPACITY_HARD_MAX_SLOTS)
    floor = max(0, int(over.get("min_workers") or 0))
    inputs["base"] = base
    inputs["floor"] = floor

    current = int(current_target)

    # a host with no room for a single worker is a hard zero -- unless the
    # operator pinned a floor (an explicit request beats the automatic zero).
    if base == 0 and floor == 0:
        return 0, "no headroom", inputs
    target_base = max(base, floor)

    # ---- move towards the base, at most one dwell's worth -----------
    load_per_thread = float(load1) / threads
    if current > target_base:
        # a host that lost memory sheds straight to the base it can now hold:
        # the base IS the safe number, so stepping down slowly would keep the
        # host oversubscribed for several dwells.
        return max(floor, target_base), "shrink:capacity", inputs
    if load_per_thread >= CAPACITY_LOAD_SHED:
        # the floor bounds the shed, not 1: a host with no declared floor and
        # no headroom may shed its last slot, which is what the base (0) means.
        shed = max(floor, current - CAPACITY_SHED_STEP)
        return shed, "shed:load", inputs
    if current == 0:
        # no count yet (a host the loop has not decided for): adopt the base.
        # This is not a "grow" -- there is nothing to step up from, so the
        # grow step does not apply.
        return target_base, "grow:queue" if int(queue_pressure) > 0 else "ok", inputs
    if current < target_base and int(queue_pressure) > 0 and load_per_thread < CAPACITY_LOAD_GROW:
        return min(target_base, current + CAPACITY_GROW_STEP), "grow:queue", inputs
    # below the base with nothing queued: the base is a CEILING, not a target
    # to grow into. An idle host keeps what it has; only queued work grows it.
    return current, "ok", inputs


def route_admits(route: RouteLoad, kind: str, config: PoolConfig, now: float) -> tuple[bool, str]:
    """May a job of ``kind`` (``author`` or ``review``) take a slot on ``route``?

    Reviews may use any free slot. Authoring must leave ``review_reserve``
    slots free (when the review backlog is at least ``review_reserve_min_depth``),
    so a saturated route always keeps room for the reviewer loop.
    """
    if not route.available:
        return False, "route_unavailable"
    if now < route.saturated_until:
        return False, "route_saturated"
    free = route.concurrency - route.in_flight
    if free <= 0:
        return False, "route_full"
    if kind == "review":
        return True, "ok"
    reserve = config.review_reserve if route.review_depth >= config.review_reserve_min_depth else 0
    if free - 1 < reserve:
        return False, "review_reserve"
    return True, "ok"


def candidate_hosts(state: Mapping[str, Any], exclude: Iterable[str] = ()) -> list[dict[str, Any]]:
    """Hosts from a ``PoolState`` snapshot that may receive a new job.

    ``exclude`` carries a job's ``failed_hosts`` (plus the host a re-offer
    came from), so a re-offered job can never land on the host it left.
    """
    excluded = {h.lower() for h in exclude}
    out = []
    for entry in state.get("hosts", ()):
        if entry["host"].lower() in excluded:
            continue
        if entry["slots_target"] <= 0:
            continue
        if entry["quarantined_until"] is not None:
            continue
        if entry["slots_used"] >= entry["slots_target"]:
            continue
        out.append(entry)
    return out


# ------------------------------------------------------------- the manager


@dataclass
class _HostLedger:
    faults: list[float] = field(default_factory=list)
    level: int = 0
    quarantined_until: float | None = None
    quarantine_reason: str = ""
    released_at: float | None = None
    probe: bool = False
    clean_since_quarantine: float | None = None
    last_target: int | None = None
    last_reason: str = ""
    capacity_target: int | None = None
    capacity_decided_at: float | None = None


class PoolManager:
    """Stateful loop over injected inputs. See the module docstring."""

    name = LOOP_NAME

    def __init__(self, config: PoolConfig | None = None, clock: ClockFn = time.time):
        self.config = config or PoolConfig()
        self.clock = clock
        self._mode = self.config.mode
        self._ledger: dict[str, _HostLedger] = {}
        self._reoffered: set[tuple[str, str]] = set()
        self._route_held: set[str] = set()
        self._last: dict[str, Any] = {"now": None, "hosts": [], "claimed": [], "routes": []}

    # --------------------------------------------------- capacity ledger
    def ledger_snapshot(self) -> list[dict]:
        """The capacity dwell facts per host, for the store (2026-11-05, item 16a).

        ``decision_pool_manager`` builds a manager per tick, so anything it keeps
        in memory dies with the tick. The target and the time it was decided are
        the two facts ``capacity_target`` needs to honour
        :data:`CAPACITY_DWELL_S`, so they are persisted and restored.
        """
        return [
            {
                "host": host,
                "capacity_target": state.capacity_target,
                "capacity_decided_at": state.capacity_decided_at,
            }
            for host, state in sorted(self._ledger.items())
            if state.capacity_target is not None or state.capacity_decided_at is not None
        ]

    def restore_ledger(self, rows) -> None:
        """Load :meth:`ledger_snapshot` rows back into a fresh manager.

        A row may also carry the APPLIED slot target (``slot_target`` /
        ``slot_reason``, written by the ``set_slot_target`` executor,
        DOCTOR-RETIREMENT row 25): it becomes the host's last target, so a
        tick decides a slot target only when it differs from the one the fleet
        already reads -- the same target twice is no decision at all.
        """
        for row in rows or ():
            if not isinstance(row, Mapping):
                continue
            host = str(row.get("host") or "").strip()
            if not host:
                continue
            target = row.get("capacity_target")
            decided = row.get("capacity_decided_at")
            state = self._host(host)
            if isinstance(target, int) and not isinstance(target, bool):
                state.capacity_target = target
            if isinstance(decided, (int, float)) and not isinstance(decided, bool):
                state.capacity_decided_at = float(decided)
            slot = row.get("slot_target")
            if isinstance(slot, int) and not isinstance(slot, bool):
                state.last_target = slot
                state.last_reason = str(row.get("slot_reason") or "")

    # ------------------------------------------------------------- mode
    @property
    def mode(self) -> str:
        return self._mode

    @mode.setter
    def mode(self, value: str) -> None:
        value = (value or "off").strip().lower()
        if value not in MODES:
            raise ValueError(f"pool mode must be one of {MODES}, got {value!r}")
        self._mode = value

    @property
    def live(self) -> bool:
        return self._mode == "live"

    def _host(self, host: str) -> _HostLedger:
        return self._ledger.setdefault(host, _HostLedger())

    def restore_quarantine(self, host: str, *, quarantined_until: float, level: int = 1) -> None:
        """Seed one host's quarantine from the store (2026-11-05).

        Public because a manager is built per tick, and the quarantine it
        inherits comes from the host ledger, not from a call inside this class.
        """
        state = self._host(str(host))
        state.quarantined_until = float(quarantined_until)
        state.level = max(0, int(level))

    # ------------------------------------------------------- reporting
    def report_job(
        self,
        host: str,
        job_id: str,
        ok: bool,
        reason: str = "",
        host_fault: bool | None = None,
        now: float | None = None,
    ) -> None:
        """Record a finished job. Only host-fault failures count against the host.

        Bookkeeping only: the quarantine and release decisions are made in
        ``act`` so that ``off`` and ``dry_run`` never change anything.
        """
        now = self.clock() if now is None else now
        ledger = self._host(host)
        if ok:
            ledger.clean_since_quarantine = now
            return
        if is_host_fault(reason, host_fault):
            ledger.faults.append(now)
            ledger.faults = faults_in_window(ledger.faults, now, self.config.fault_window_s)

    # -------------------------------------------------------------- act
    def act(
        self,
        now: float | None = None,
        hosts: Iterable[HostRecord] = (),
        claimed: Iterable[ClaimedJob] = (),
        routes: Iterable[RouteLoad] = (),
        capacity: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> list[Decision]:
        """One loop tick. Returns the decisions for this tick.

        ``off``: inputs are remembered for ``snapshot`` and nothing else
        happens. ``dry_run``: decisions are returned unapplied. ``live``:
        decisions are returned applied and the ledger moves.

        ``capacity`` is ``{host: {"load1", "mem_available_gb",
        "queue_pressure"}}`` -- the live numbers the capacity policy needs,
        read from the host's heartbeat. A host absent from it gets a
        ``no live load data`` hold, never a guessed target.
        """
        now = self.clock() if now is None else now
        hosts = list(hosts)
        claimed = list(claimed)
        routes = list(routes)
        self._last = {"now": now, "hosts": hosts, "claimed": claimed, "routes": routes}
        if self._mode == "off":
            return []

        decisions: list[Decision] = []
        for record in hosts:
            decisions.extend(self._quarantine_decisions(record, now))
        decisions.extend(self._reoffer_decisions(hosts, claimed, now))
        for record in hosts:
            decisions.extend(self._slot_decisions(record, claimed, now))
        for record in hosts:
            decisions.extend(self._capacity_decisions(record, claimed, capacity, now))
        decisions.extend(self._route_decisions(routes, now))
        return decisions

    def _decision(self, now: float, **kwargs: Any) -> Decision:
        return Decision(mode=self._mode, applied=self.live, created_at=now, **kwargs)

    # ------------------------------------------------------ quarantine
    def _quarantine_decisions(self, record: HostRecord, now: float) -> list[Decision]:
        ledger = self._host(record.host)
        window = self.config.fault_window_s
        ledger.faults = faults_in_window(ledger.faults, now, window)
        out: list[Decision] = []

        if ledger.quarantined_until is not None:
            clean = ledger.clean_since_quarantine
            if clean is not None and clean > (ledger.released_at or 0.0):
                d = self._decision(
                    now,
                    rule="clean_job",
                    action="release_quarantine",
                    host=record.host,
                    inputs={"clean_job_at": clean, "level": ledger.level},
                    outcome={"ladder_reset": True},
                )
                out.append(d)
                if self.live:
                    ledger.quarantined_until = None
                    ledger.released_at = now
                    ledger.level = 0
                    ledger.faults = []
                    ledger.probe = False
                    ledger.clean_since_quarantine = None
                return out
            if now >= ledger.quarantined_until:
                d = self._decision(
                    now,
                    rule="quarantine_window_elapsed",
                    action="release_quarantine",
                    host=record.host,
                    inputs={"quarantined_until": ledger.quarantined_until, "level": ledger.level},
                    outcome={"probe_slots": 1},
                )
                out.append(d)
                if self.live:
                    ledger.quarantined_until = None
                    ledger.released_at = now
                    ledger.probe = True
                    ledger.faults = []
                return out
            return out

        # not quarantined: a clean job while probing ends the probe and resets the ladder
        clean = ledger.clean_since_quarantine
        if ledger.probe and clean is not None and clean > (ledger.released_at or 0.0):
            if self.live:
                ledger.probe = False
                ledger.level = 0
                ledger.faults = []
                ledger.clean_since_quarantine = None
            return out

        since_release = [t for t in ledger.faults if t > (ledger.released_at or -1.0)]
        trip = len(ledger.faults) >= 2 or (ledger.probe and len(since_release) >= 1)
        if not trip:
            return out
        backoff = backoff_for_level(ledger.level, self.config.backoff_schedule_s)
        until = now + backoff
        d = self._decision(
            now,
            rule="probe_failed" if ledger.probe and len(ledger.faults) < 2 else "host_faults_in_window",
            action="quarantine",
            host=record.host,
            inputs={"faults": list(ledger.faults), "window_s": window, "level": ledger.level},
            outcome={"until": until, "backoff_s": backoff},
        )
        out.append(d)
        if self.live:
            ledger.quarantined_until = until
            ledger.quarantine_reason = d.rule
            ledger.level += 1
            ledger.probe = False
            ledger.faults = []
            ledger.clean_since_quarantine = None
        return out

    # --------------------------------------------------------- re-offer
    def _reoffer_decisions(self, hosts: list[HostRecord], claimed: list[ClaimedJob], now: float) -> list[Decision]:
        by_host = {h.host: h for h in hosts}
        active = {(job.job_id, job.host) for job in claimed}
        self._reoffered &= active
        out: list[Decision] = []
        for job in claimed:
            record = by_host.get(job.host)
            if record is None:
                continue
            if heartbeat_lost(record, now, self.config.heartbeat_timeout_s):
                rule = "heartbeat_lost"
                detail = {"last_heartbeat": record.last_heartbeat, "timeout_s": self.config.heartbeat_timeout_s}
            elif record.temporary and is_draining(record, now):
                rule = "temp_host_drained"
                detail = {"drain_at": record.drain_at}
            else:
                continue
            key = (job.job_id, job.host)
            if key in self._reoffered:
                continue
            out.append(
                self._decision(
                    now,
                    rule=rule,
                    action="reoffer",
                    host=job.host,
                    job_id=job.job_id,
                    inputs={"started_at": job.started_at, "kind": job.kind, **detail},
                    outcome={"exclude_hosts": [job.host], "add_failed_host": job.host},
                )
            )
            self._reoffered.add(key)
        return out

    # ------------------------------------------------------------ slots
    def _effective_target(self, record: HostRecord, now: float) -> tuple[int, str]:
        ledger = self._ledger.get(record.host)
        target, reason = slot_target(record, self.config, now)
        if ledger is not None and ledger.quarantined_until is not None and now < ledger.quarantined_until:
            return 0, "quarantined"
        if ledger is not None and ledger.probe and target > 0:
            return min(1, target), "probe"
        return target, reason

    def _slot_decisions(self, record: HostRecord, claimed: list[ClaimedJob], now: float) -> list[Decision]:
        ledger = self._host(record.host)
        target, reason = self._effective_target(record, now)
        if ledger.last_target == target and ledger.last_reason == reason:
            return []
        used = sum(1 for job in claimed if job.host == record.host)
        d = self._decision(
            now,
            rule="slot_target",
            action="set_slot_target",
            host=record.host,
            # the host is the decision's subject: the executor keys its gates on the job id
            # (DOCTOR-RETIREMENT row 25), so a host-scoped decision carries ``host:<name>``
            job_id=f"host:{record.host}",
            inputs={
                "cpu_cores": record.cpu_cores,
                "ram_gb": record.ram_gb,
                "gpus": record.gpus,
                "load_1min": record.load.load_1min,
                "ram_used_pct": record.load.ram_used_pct,
                "disk_pct": record.load.disk_pct,
                "build_busy": record.load.build_busy,
                "slots_used": used,
                "previous": ledger.last_target,
            },
            outcome={"slots_target": target, "reason": reason},
        )
        if self.live:
            ledger.last_target = target
            ledger.last_reason = reason
        return [d]

    # --------------------------------------------------------- capacity
    def _capacity_decisions(
        self,
        record: HostRecord,
        claimed: list[ClaimedJob],
        capacity: Mapping[str, Mapping[str, Any]] | None,
        now: float,
    ) -> list[Decision]:
        """The operator's capacity policy over the host's live numbers.

        One authoritative ``set_target_workers`` per host when the target
        changes. ``dry_run`` reports it with ``applied=False`` and does not
        move the ledger, so the same decision is reported again next tick;
        ``live`` records it and the next move waits for the dwell.
        """
        if not capacity:
            return []
        numbers = capacity.get(record.host)
        if numbers is None:
            return []
        ledger = self._host(record.host)
        current = int(ledger.capacity_target or 0)
        if ledger.capacity_target is None:
            # no decision has been made yet: the host's claimed jobs are the
            # count it is actually running, so nothing is shed on the first tick
            current = sum(1 for job in claimed if job.host == record.host)
        overrides = numbers.get("overrides") or {}
        target, reason, inputs = capacity_target(
            record,
            load1=numbers.get("load1"),
            mem_available_gb=numbers.get("mem_available_gb"),
            queue_pressure=int(numbers.get("queue_pressure") or 0),
            overrides=overrides,
            current_target=current,
            now=now,
            last_decision_at=ledger.capacity_decided_at,
            config=self.config,
        )
        if ledger.capacity_target is not None and target == current:
            return []
        d = self._decision(
            now,
            rule="capacity_target",
            action="set_target_workers",
            host=record.host,
            inputs=dict(inputs, reason=reason),
            outcome={
                "host": record.host,
                "target": target,
                "current": current,
                "reason": reason,
                # authoritative ONLY for a host the operator listed: the
                # reconciler applies these targets, and a live loop must not
                # resize a host nobody asked it to touch (INBOX 22)
                "authoritative": bool(self.live and record.host.lower() in pool_live_hosts()),
                "inputs": inputs,
            },
        )
        if self.live:
            ledger.capacity_target = target
            ledger.capacity_decided_at = now
        return [d]

    # ----------------------------------------------------------- routes
    def _route_decisions(self, routes: list[RouteLoad], now: float) -> list[Decision]:
        out: list[Decision] = []
        seen: set[str] = set()
        for route in routes:
            seen.add(route.name)
            admitted, reason = route_admits(route, "author", self.config, now)
            held = (not admitted) and reason == "review_reserve"
            was_held = route.name in self._route_held
            if held and not was_held:
                out.append(
                    self._decision(
                        now,
                        rule="review_reserve",
                        action="hold_authoring",
                        inputs={"route": route.name, "concurrency": route.concurrency, "in_flight": route.in_flight},
                        outcome={"review_reserve": self.config.review_reserve},
                    )
                )
            elif was_held and not held:
                out.append(
                    self._decision(
                        now,
                        rule="review_reserve",
                        action="resume_authoring",
                        inputs={"route": route.name, "concurrency": route.concurrency, "in_flight": route.in_flight},
                        outcome={"reason": reason},
                    )
                )
            if self.live:
                if held:
                    self._route_held.add(route.name)
                else:
                    self._route_held.discard(route.name)
        if self.live:
            self._route_held &= seen
        return out

    # --------------------------------------------------------- snapshot
    def snapshot(self) -> dict[str, Any]:
        """``PoolState``: one dict a dashboard can render as it is."""
        now = self._last["now"]
        if now is None:
            now = self.clock()
        hosts: list[HostRecord] = self._last["hosts"]
        claimed: list[ClaimedJob] = self._last["claimed"]
        routes: list[RouteLoad] = self._last["routes"]
        used: dict[str, int] = {}
        for job in claimed:
            used[job.host] = used.get(job.host, 0) + 1

        host_entries = []
        quarantined = 0
        for record in hosts:
            ledger = self._ledger.get(record.host)
            target, reason = self._effective_target(record, now)
            q_until = None
            if ledger is not None and ledger.quarantined_until is not None and now < ledger.quarantined_until:
                q_until = ledger.quarantined_until
                quarantined += 1
            host_entries.append(
                {
                    "host": record.host,
                    "class": record.classes[0] if record.classes else "general",
                    "classes": list(record.classes),
                    "slots_target": target,
                    "slots_used": used.get(record.host, 0),
                    "quarantined_until": q_until,
                    "quarantine_level": ledger.level if ledger is not None else 0,
                    "drain_at": record.drain_at,
                    "temporary": record.temporary,
                    "heartbeat_age_s": round(now - record.last_heartbeat, 1),
                    "build_busy": record.load.build_busy,
                    "reason": reason,
                }
            )

        route_entries = []
        for route in routes:
            author_ok, reason = route_admits(route, "author", self.config, now)
            review_ok, _ = route_admits(route, "review", self.config, now)
            route_entries.append(
                {
                    "route": route.name,
                    "concurrency": route.concurrency,
                    "in_flight": route.in_flight,
                    "review_reserve": self.config.review_reserve,
                    "author_admitted": author_ok,
                    "review_admitted": review_ok,
                    "saturated_until": route.saturated_until if now < route.saturated_until else None,
                    "reason": reason,
                }
            )

        return {
            "loop": LOOP_NAME,
            "mode": self._mode,
            "generated_at": now,
            "hosts": host_entries,
            "routes": route_entries,
            "quarantined": quarantined,
            "reoffer_pending": sorted(job_id for job_id, _host in self._reoffered),
        }


__all__ = [
    "BACKOFF_SCHEDULE_S",
    "HOST_FAULT_REASONS",
    "LOOP_NAME",
    "MODES",
    "ClaimedJob",
    "Decision",
    "HostLoad",
    "HostRecord",
    "PoolConfig",
    "PoolManager",
    "RouteLoad",
    "backoff_for_level",
    "candidate_hosts",
    "faults_in_window",
    "heartbeat_lost",
    "is_draining",
    "is_host_fault",
    "route_admits",
    "slot_ceiling",
    "slot_target",
    "within_drain_window",
    "write_decisions",
]
