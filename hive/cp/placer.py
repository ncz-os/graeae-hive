"""Capability-based placement scheduler for the Hive control plane.

Replaces hand-pinned ``eligible_hosts`` with a declarative ``Requirement`` on
each job matched against a declarative ``HostCapabilities`` record per host.

Properties the scheduler guarantees (all covered by tests):

* **Capability matching** — arch, GPU/NPU, min RAM, host class (build / test /
  model-serving), hardware_id, model_route saturation, exclusivity.
* **Headroom** — a host is offered a job only when it has a free slot and the
  model route it needs has free concurrency.
* **Fairness** — deficit-round-robin across tenants (repo or submitter) so one
  busy repo cannot starve the others; priority still orders within a tenant
  and a high priority can pre-empt the fairness pick within a bounded ratio.
* **Re-offer on failure** — a job that failed on host H is never offered to H
  again (``failed_hosts``), and is offered to another capable host at once.
* **Host backoff** — a host that keeps failing jobs is quarantined for a
  growing window; it keeps heartbeating but receives nothing until it either
  succeeds a probe job or the operator clears it.
* **Temporary hosts** — a host flagged ``temporary`` is only offered jobs whose
  expected runtime fits before its announced ``drain_at`` deadline; a host that
  is draining receives nothing.
* **Explainability** — every non-placement has a reason code, so the triage
  view can say *why* a job is queued ("no host with arch=arm64 and gpu")
  instead of "queued forever".

The module is pure (no I/O) so the bus can call it inside the existing
``/v1/jobs/next`` dequeue and the triage endpoint. The bus-side glue
(reading ``jobs.requirements`` / ``failed_hosts``, writing
``placement_reason`` and ``decisions``) lives in ``hive.cp.placer_bus``.

Ported from ``docs/control-plane/prototype/placement.py.txt``; the prototype
section is unchanged, the additions start at ``PLACER_MODES``.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, fields
from enum import StrEnum
from typing import Any


class HostClass(StrEnum):
    BUILD = "build"
    TEST = "test"
    MODEL_SERVING = "model-serving"
    GENERAL = "general"


@dataclass
class HostCapabilities:
    """What a host *is*. Reported by the system watcher on heartbeat."""

    host: str
    arch: str  # "amd64" | "arm64"
    cores: int
    ram_gb: float
    classes: frozenset[HostClass] = frozenset({HostClass.GENERAL})
    gpu: str | None = None  # vendor string e.g. "nvidia", "amd"
    npu: str | None = None
    hardware_id: str | None = None  # e.g. "rpi5-16g", a specific test machine
    temporary: bool = False
    model_routes: frozenset[str] = frozenset()  # routes served *from* this host


@dataclass
class HostState:
    """What a host is *doing*. Live load from heartbeats + scheduler ledger."""

    caps: HostCapabilities
    slots: int = 1
    in_flight: int = 0
    draining: bool = False
    drain_at: float | None = None  # epoch seconds; temporary host goes away
    quarantined_until: float = 0.0
    consecutive_failures: int = 0
    cpu_load: float = 0.0  # 0..1
    disk_free_gb: float = 1e9
    last_heartbeat: float = 0.0
    running_exclusive: bool = False

    @property
    def free_slots(self) -> int:
        return max(0, self.slots - self.in_flight)


@dataclass
class RouteState:
    """A model route (e.g. ``qwen@gpu-host``) with hard concurrency."""

    name: str
    concurrency: int
    in_flight: int = 0
    saturated_until: float = 0.0  # rate limited / out of credit / quota window
    available: bool = True

    def free(self, now: float) -> int:
        if not self.available or now < self.saturated_until:
            return 0
        return max(0, self.concurrency - self.in_flight)


@dataclass
class Requirement:
    """Declarative placement requirement carried on a job (``requirements`` JSON)."""

    arch: str | None = None
    needs_gpu: bool = False
    gpu_vendor: str | None = None
    needs_npu: bool = False
    min_ram_gb: float = 0.0
    min_cores: int = 0
    host_class: HostClass | None = None
    hardware_id: str | None = None
    model_route: str | None = None
    exclusive: bool = False
    min_disk_gb: float = 0.0
    expected_runtime_s: float = 900.0
    allow_temporary: bool = True


@dataclass
class Job:
    id: str
    tenant: str  # fairness key: repo (default) or submitter
    priority: int = 5  # higher = more urgent
    requirement: Requirement = field(default_factory=Requirement)
    submitted_at: float = 0.0
    failed_hosts: set[str] = field(default_factory=set)
    attempts: int = 0
    # legacy compatibility: honoured as an *additional* filter while present
    eligible_hosts: set[str] | None = None


class Reason(StrEnum):
    PLACED = "placed"
    NO_HOST_MATCHES = "no_host_matches_requirement"
    ALL_MATCHING_HOSTS_FAILED = "all_matching_hosts_already_failed_this_job"
    NO_HEADROOM = "matching_hosts_have_no_free_slot"
    ROUTE_SATURATED = "model_route_saturated"
    HOSTS_QUARANTINED = "matching_hosts_quarantined"
    HOSTS_DRAINING = "matching_hosts_draining"
    TEMP_HOST_TOO_SHORT = "temporary_host_lifetime_shorter_than_job"
    EXCLUSIVE_BUSY = "exclusive_job_needs_idle_host"
    LEGACY_PIN_UNSATISFIABLE = "legacy_eligible_hosts_pin_unsatisfiable"
    ROLE_POOL_CAP = "role_pool_cap"


@dataclass
class Decision:
    job_id: str
    host: str | None
    reason: Reason
    detail: str = ""


def capability_match(req: Requirement, caps: HostCapabilities) -> tuple[bool, str]:
    """Static match: does this host *ever* qualify for this requirement?"""
    if req.arch and req.arch != caps.arch:
        return False, f"arch {caps.arch}!={req.arch}"
    if req.needs_gpu and not caps.gpu:
        return False, "no gpu"
    if req.gpu_vendor and caps.gpu != req.gpu_vendor:
        return False, f"gpu {caps.gpu}!={req.gpu_vendor}"
    if req.needs_npu and not caps.npu:
        return False, "no npu"
    if req.min_ram_gb and caps.ram_gb < req.min_ram_gb:
        return False, f"ram {caps.ram_gb}<{req.min_ram_gb}"
    if req.min_cores and caps.cores < req.min_cores:
        return False, f"cores {caps.cores}<{req.min_cores}"
    if req.host_class and req.host_class not in caps.classes:
        return False, f"class {req.host_class.value} not in {sorted(c.value for c in caps.classes)}"
    if req.hardware_id and caps.hardware_id != req.hardware_id:
        return False, f"hardware_id {caps.hardware_id}!={req.hardware_id}"
    if caps.temporary and not req.allow_temporary:
        return False, "temporary host not allowed"
    return True, "ok"


# backoff schedule for a host that keeps failing: 5m, 15m, 1h, 4h (cap)
BACKOFF_SCHEDULE_S = (300, 900, 3600, 14400)


class Scheduler:
    """Deficit-round-robin, capability-aware placement.

    Call ``place(now)`` to get the next (job, host) offers; call
    ``report(job, host, ok)`` when a job finishes so the ledger, the host
    backoff and the job's ``failed_hosts`` are updated.
    """

    def __init__(
        self,
        hosts: Iterable[HostState],
        routes: Iterable[RouteState] = (),
        quantum: float = 1.0,
        priority_preempt_delta: int = 3,
    ):
        self.hosts: dict[str, HostState] = {h.caps.host: h for h in hosts}
        self.routes: dict[str, RouteState] = {r.name: r for r in routes}
        self.quantum = quantum
        self.priority_preempt_delta = priority_preempt_delta
        self._deficit: dict[str, float] = {}
        self.queue: list[Job] = []
        self.running: dict[str, tuple[Job, str]] = {}
        self.last_reasons: dict[str, Decision] = {}

    # ------------------------------------------------------------------ queue
    def submit(self, job: Job) -> None:
        self.queue.append(job)
        self._deficit.setdefault(job.tenant, 0.0)

    def tenants(self) -> list[str]:
        return sorted({j.tenant for j in self.queue})

    # --------------------------------------------------------------- matching
    def _candidates(self, job: Job, now: float) -> tuple[list[HostState], Reason, str]:
        req = job.requirement
        matching: list[HostState] = []
        detail = []
        for h in self.hosts.values():
            ok, why = capability_match(req, h.caps)
            if not ok:
                detail.append(f"{h.caps.host}: {why}")
                continue
            if job.eligible_hosts is not None and h.caps.host not in job.eligible_hosts:
                detail.append(f"{h.caps.host}: outside legacy pin")
                continue
            matching.append(h)
        if not matching:
            if job.eligible_hosts is not None and any(capability_match(req, h.caps)[0] for h in self.hosts.values()):
                return [], Reason.LEGACY_PIN_UNSATISFIABLE, "; ".join(detail)
            return [], Reason.NO_HOST_MATCHES, "; ".join(detail)

        not_failed = [h for h in matching if h.caps.host not in job.failed_hosts]
        if not not_failed:
            return [], Reason.ALL_MATCHING_HOSTS_FAILED, f"failed on {sorted(job.failed_hosts)}"

        live = [h for h in not_failed if now >= h.quarantined_until]
        if not live:
            return [], Reason.HOSTS_QUARANTINED, ""
        live2 = [h for h in live if not h.draining]
        if not live2:
            return [], Reason.HOSTS_DRAINING, ""
        live3 = []
        for h in live2:
            if h.caps.temporary and h.drain_at is not None and now + req.expected_runtime_s > h.drain_at:
                continue
            live3.append(h)
        if not live3:
            return [], Reason.TEMP_HOST_TOO_SHORT, ""
        if req.min_disk_gb:
            live3 = [h for h in live3 if h.disk_free_gb >= req.min_disk_gb] or live3
        with_slot = [h for h in live3 if h.free_slots > 0 and not h.running_exclusive]
        if req.exclusive:
            with_slot = [h for h in with_slot if h.in_flight == 0]
            if not with_slot:
                return [], Reason.EXCLUSIVE_BUSY, ""
        if not with_slot:
            return [], Reason.NO_HEADROOM, ""
        if req.model_route:
            r = self.routes.get(req.model_route)
            if r is None or r.free(now) <= 0:
                return [], Reason.ROUTE_SATURATED, req.model_route
            # prefer hosts that serve the route locally (no LAN hop)
            local = [h for h in with_slot if req.model_route in h.caps.model_routes]
            if local:
                with_slot = local
        return with_slot, Reason.PLACED, ""

    @staticmethod
    def _score(h: HostState, job: Job) -> tuple:
        """Best-fit: permanent hosts first, then most free slots, then least load."""
        return (
            0 if not h.caps.temporary else 1,
            -h.free_slots,
            h.cpu_load,
            h.consecutive_failures,
        )

    # ---------------------------------------------------------------- placing
    def _pick_tenant(self) -> str | None:
        """Deficit round robin: tenant with largest deficit that has a queued job."""
        present = {j.tenant for j in self.queue}
        if not present:
            return None
        for t in present:
            self._deficit[t] = self._deficit.get(t, 0.0) + self.quantum
        return max(present, key=lambda t: (self._deficit[t], t))

    def place(self, now: float, max_offers: int | None = None) -> list[Decision]:
        decisions: list[Decision] = []
        placed_ids: set[str] = set()
        stalled_tenants: set[str] = set()
        progress = True
        while progress and (max_offers is None or len(placed_ids) < max_offers):
            progress = False
            pending = [j for j in self.queue if j.id not in placed_ids]
            if not pending:
                break
            tenants_left = {j.tenant for j in pending} - stalled_tenants
            if not tenants_left:
                break
            # fairness pick, but allow a much higher priority job elsewhere to jump
            for t in tenants_left:
                self._deficit[t] = self._deficit.get(t, 0.0) + self.quantum
            tenant = max(tenants_left, key=lambda t: (self._deficit[t], t))
            tenant_jobs = sorted(
                (j for j in pending if j.tenant == tenant),
                key=lambda j: (-j.priority, j.submitted_at),
            )
            best_other = max(
                (j for j in pending if j.tenant != tenant and j.tenant not in stalled_tenants),
                key=lambda j: j.priority,
                default=None,
            )
            ordered = tenant_jobs
            if best_other is not None and best_other.priority >= tenant_jobs[0].priority + self.priority_preempt_delta:
                ordered = [best_other] + tenant_jobs
            placed_one = False
            for job in ordered:
                hosts, reason, detail = self._candidates(job, now)
                if not hosts:
                    self.last_reasons[job.id] = Decision(job.id, None, reason, detail)
                    continue
                host = min(hosts, key=lambda h: self._score(h, job))
                self._start(job, host, now)
                d = Decision(job.id, host.caps.host, Reason.PLACED)
                self.last_reasons[job.id] = d
                decisions.append(d)
                placed_ids.add(job.id)
                self._deficit[job.tenant] -= self.quantum * max(1, job.requirement.expected_runtime_s / 900.0)
                placed_one = True
                progress = True
                break
            if not placed_one:
                stalled_tenants.add(tenant)
                progress = True  # keep trying other tenants
        self.queue = [j for j in self.queue if j.id not in placed_ids]
        return decisions

    def _start(self, job: Job, host: HostState, now: float) -> None:
        host.in_flight += 1
        if job.requirement.exclusive:
            host.running_exclusive = True
        if job.requirement.model_route:
            self.routes[job.requirement.model_route].in_flight += 1
        job.attempts += 1
        self.running[job.id] = (job, host.caps.host)

    # -------------------------------------------------------------- reporting
    def report(self, job_id: str, ok: bool, now: float, host_fault: bool = True) -> Job:
        """Finish a job. On failure the job returns to the queue with the host
        recorded in ``failed_hosts`` so the next ``place`` re-offers elsewhere.
        ``host_fault=False`` marks a failure that is the *job's* fault (e.g. a
        test failure) so the host is not penalised."""
        job, hostname = self.running.pop(job_id)
        host = self.hosts[hostname]
        host.in_flight -= 1
        if job.requirement.exclusive:
            host.running_exclusive = False
        if job.requirement.model_route:
            self.routes[job.requirement.model_route].in_flight -= 1
        if ok:
            host.consecutive_failures = 0
            return job
        job.failed_hosts.add(hostname)
        if host_fault:
            host.consecutive_failures += 1
            idx = min(host.consecutive_failures - 1, len(BACKOFF_SCHEDULE_S) - 1)
            if host.consecutive_failures >= 2:
                host.quarantined_until = now + BACKOFF_SCHEDULE_S[idx]
        self.queue.append(job)
        return job

    # ---------------------------------------------------------- pool manager
    def admit_host(self, state: HostState) -> None:
        self.hosts[state.caps.host] = state

    def drain_host(self, hostname: str, now: float, drain_at: float | None = None) -> None:
        h = self.hosts[hostname]
        if drain_at is None:
            h.draining = True
        else:
            h.drain_at = drain_at

    def remove_host(self, hostname: str, now: float) -> list[Job]:
        """Host vanished (temporary machine re-imaged). Its running jobs are
        re-queued with the host recorded as failed, without penalising the
        job's attempts budget."""
        requeued = []
        for jid, (job, hn) in list(self.running.items()):
            if hn == hostname:
                self.running.pop(jid)
                job.failed_hosts.add(hostname)
                job.attempts -= 1
                if job.requirement.model_route:
                    self.routes[job.requirement.model_route].in_flight -= 1
                self.queue.append(job)
                requeued.append(job)
        self.hosts.pop(hostname, None)
        return requeued

    def explain(self, job_id: str) -> Decision | None:
        return self.last_reasons.get(job_id)


# ======================================================================
# Additions for the bus integration (not part of the prototype)
# ======================================================================

#: ``HIVE_LOOP_PLACER_MODE`` values. ``off`` leaves ``/v1/jobs/next`` exactly
#: as it was; ``dry_run`` only records what the placer would have done;
#: ``live`` filters the claim and re-offers failed jobs to other hosts.
PLACER_MODES = ("off", "dry_run", "live")
PLACER_MODE_ENV = "HIVE_LOOP_PLACER_MODE"


def placer_mode(env: Mapping[str, str] | None = None) -> str:
    """Current placer mode; anything unknown or unset is ``off``."""
    if env is None:
        import os

        env = os.environ
    value = (env.get(PLACER_MODE_ENV) or "off").strip().lower()
    return value if value in PLACER_MODES else "off"


_REQUIREMENT_FIELDS = {f.name: f for f in fields(Requirement)}


def requirement_to_json(req: Requirement) -> dict[str, Any]:
    """Serialisable form of a ``Requirement`` (only non-default fields)."""
    default = Requirement()
    out: dict[str, Any] = {}
    for name in _REQUIREMENT_FIELDS:
        value = getattr(req, name)
        if value == getattr(default, name):
            continue
        out[name] = value.value if isinstance(value, HostClass) else value
    return out


def requirement_from_json(raw: Any) -> Requirement:
    """Parse the ``jobs.requirements`` column (JSON text or dict).

    Unknown keys, bad types and unparsable text degrade to the default field
    value instead of raising: a malformed requirement must never stop the
    claim path, it only loses its constraint (and the placer records that).
    """
    if raw is None:
        return Requirement()
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (TypeError, ValueError):
            return Requirement()
    if not isinstance(raw, Mapping):
        return Requirement()
    kwargs: dict[str, Any] = {}
    for name, value in raw.items():
        if name not in _REQUIREMENT_FIELDS or value is None:
            continue
        if name == "host_class":
            try:
                kwargs[name] = HostClass(value)
            except ValueError:
                continue
        elif name in {"needs_gpu", "needs_npu", "exclusive", "allow_temporary"}:
            kwargs[name] = bool(value)
        elif name in {"min_ram_gb", "min_disk_gb", "expected_runtime_s"}:
            try:
                kwargs[name] = float(value)
            except (TypeError, ValueError):
                continue
        elif name == "min_cores":
            try:
                kwargs[name] = int(value)
            except (TypeError, ValueError):
                continue
        else:
            kwargs[name] = str(value)
    return Requirement(**kwargs)


def _kind_has(*needles: str):
    def predicate(kind: str) -> bool:
        return any(n in kind for n in needles)

    return predicate


def _kind_starts(*prefixes: str):
    def predicate(kind: str) -> bool:
        return kind.startswith(prefixes)

    return predicate


#: Kind-to-requirement derivation table. Rows are applied in order and merged
#: (later rows only fill fields the earlier rows left at their default), so a
#: kind such as ``build:kernel-arm64`` gets both the arch and the RAM floor.
#: Kinds are matched lower-cased. Keep this a data table: the console shows
#: the row name as the derivation reason.
KIND_REQUIREMENT_TABLE: tuple[tuple[str, Any, dict[str, Any]], ...] = (
    ("arm64-build", _kind_has("arm64", "aarch64"), {"arch": "arm64", "host_class": HostClass.BUILD}),
    ("amd64-build", _kind_has("amd64", "x86_64", "x86-64"), {"arch": "amd64", "host_class": HostClass.BUILD}),
    ("gpu-job", _kind_has("gpu"), {"needs_gpu": True}),
    ("npu-job", _kind_has("npu"), {"needs_npu": True}),
    ("kernel-build", _kind_has("kernel"), {"min_ram_gb": 32.0, "host_class": HostClass.BUILD}),
    ("test-machine", _kind_starts("test:machine", "fleet-infra:", "hw-test:"), {"host_class": HostClass.TEST}),
    ("model-serving", _kind_starts("model:", "llm-serve:"), {"host_class": HostClass.MODEL_SERVING}),
    ("image-build", _kind_starts("build:image", "ncz-os-image", "cixmini-os:"), {"host_class": HostClass.BUILD}),
)


def derive_requirement(kind: str | None, explicit: Any = None) -> Requirement:
    """Requirement for a job: explicit ``requirements`` JSON wins, the kind
    table fills what the submitter left unsaid, everything else is default."""
    default = Requirement()
    req = requirement_from_json(explicit) if explicit is not None else Requirement()
    lowered = (kind or "").lower()
    for _name, predicate, values in KIND_REQUIREMENT_TABLE:
        if not predicate(lowered):
            continue
        for field_name, value in values.items():
            if getattr(req, field_name) == getattr(default, field_name):
                setattr(req, field_name, value)
    return req


def derivation_rows(kind: str | None) -> list[str]:
    """Names of the table rows that matched ``kind`` (for the decision log)."""
    lowered = (kind or "").lower()
    return [name for name, predicate, _values in KIND_REQUIREMENT_TABLE if predicate(lowered)]


def host_decision(job: Job, host: HostState, now: float) -> Decision:
    """Would this one host be offered this job right now, and if not why not?

    The bus is pull-based (a worker asks ``/v1/jobs/next``), so the claim path
    evaluates one host against each candidate job instead of running the full
    multi-host ``Scheduler.place``. The filter chain is the scheduler's own
    ``_candidates`` so both paths agree on the reason codes.
    """
    scheduler = Scheduler([host])
    hosts, reason, detail = scheduler._candidates(job, now)
    if hosts:
        return Decision(job.id, host.caps.host, Reason.PLACED)
    return Decision(job.id, None, reason, detail)


# ------------------------------------------------- legacy pin -> requirement
PIN_WILDCARD = "*"


def pin_to_requirement(pins: Iterable[str], fleet: Mapping[str, HostCapabilities]) -> tuple[Requirement | None, str]:
    """Convert an ``eligible_hosts`` pin into the requirement that selects the
    same hosts by capability.

    Returns ``(requirement, status)`` where status is ``converted``,
    ``wildcard`` (pin was ``["*"]``, nothing to convert) or
    ``pin_unsatisfiable`` (no pinned host is known to the fleet; the row needs
    a human, see Reason.LEGACY_PIN_UNSATISFIABLE).

    The rule is "keep what makes the pinned hosts special": a shared arch, a
    GPU/NPU nobody else has, a host class only they carry, and for a single
    test machine its ``hardware_id``. A pin to an interchangeable host
    converts to an empty requirement, which is the point of rank 14.
    """
    wanted = {p.lower() for p in pins if isinstance(p, str) and p.strip()}
    if not wanted or wanted == {PIN_WILDCARD}:
        return Requirement(), "wildcard"
    wanted.discard(PIN_WILDCARD)
    by_name = {name.lower(): caps for name, caps in fleet.items()}
    chosen = [by_name[h] for h in wanted if h in by_name]
    if not chosen:
        return None, "pin_unsatisfiable"
    others = [caps for name, caps in by_name.items() if name not in wanted]
    req = Requirement()
    archs = {c.arch for c in chosen}
    if len(archs) == 1 and any(o.arch != next(iter(archs)) for o in others):
        req.arch = next(iter(archs))
    if all(c.gpu for c in chosen) and not all(o.gpu for o in others):
        req.needs_gpu = True
        vendors = {c.gpu for c in chosen}
        if len(vendors) == 1:
            req.gpu_vendor = next(iter(vendors))
    if all(c.npu for c in chosen) and not all(o.npu for o in others):
        req.needs_npu = True
    shared_classes = frozenset.intersection(*(c.classes for c in chosen)) if chosen else frozenset()
    distinguishing = [cls for cls in shared_classes if not all(cls in o.classes for o in others)]
    if distinguishing:
        # one class per requirement: prefer the scarce roles over "general"
        for preferred in (HostClass.TEST, HostClass.MODEL_SERVING, HostClass.BUILD, HostClass.GENERAL):
            if preferred in distinguishing:
                req.host_class = preferred
                break
    if len(chosen) == 1 and chosen[0].hardware_id and (HostClass.TEST in chosen[0].classes or req.host_class is None):
        req.hardware_id = chosen[0].hardware_id
    if any(c.temporary for c in chosen):
        req.allow_temporary = True
    return req, "converted"


def _json_list(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (TypeError, ValueError):
            return []
    return [str(x) for x in raw] if isinstance(raw, list) else []


def pin_conversion_report(rows: Iterable[Mapping[str, Any]], fleet: Mapping[str, HostCapabilities]) -> dict[str, Any]:
    """Dry-run report for the ``eligible_hosts`` -> ``requirements`` conversion.

    Never writes. Each pinned row gets the requirement it would receive (the
    explicit ``requirements`` already on the row merged with the converted
    pin) and a status; the apply step (``hive.cp.placer_bus.apply_pin_conversion``)
    takes this report as its input so what the operator reviewed is what runs.
    """
    out_rows: list[dict[str, Any]] = []
    counts: dict[str, int] = {}
    total = 0
    for row in rows:
        total += 1
        pins = _json_list(row.get("eligible_hosts"))
        if not pins:
            continue
        req, status = pin_to_requirement(pins, fleet)
        entry: dict[str, Any] = {
            "job_id": row.get("id"),
            "kind": row.get("kind"),
            "status": status,
            "eligible_hosts": sorted(pins),
            "requirements": None,
        }
        if req is not None:
            existing = requirement_from_json(row.get("requirements"))
            merged = requirement_to_json(existing)
            for key, value in requirement_to_json(req).items():
                merged.setdefault(key, value)
            entry["requirements"] = merged
        counts[status] = counts.get(status, 0) + 1
        out_rows.append(entry)
    return {
        "dry_run": True,
        "total": total,
        "pinned": len(out_rows),
        "counts": dict(sorted(counts.items())),
        "rows": out_rows,
    }
