"""Read-only band selection. Admission remains the claim path's responsibility.

The selector consumes one snapshot, never reserves a slot or writes a lease.
Provider telemetry is supplied by HIVE_ROUTE_STATE_FILE; missing plan ownership
always excludes plan routes. Existing review filters run before this selector.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import socket
import time
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from hive.core import paid_review
from hive.core.model_bands import BANDS, ModelBands


def enabled():
    return os.environ.get("HIVE_ROUTE_SELECT", "off").lower() == "on"


@dataclass(frozen=True)
class Candidate:
    id: str
    model: str
    provider: str
    family: str
    capacity: int
    launch: str = ""
    cost: float = math.inf
    enabled: bool = True
    served: bool = True
    lanes: tuple = ("coding", "bulk", "hard", "review")
    plan: bool = False
    in_flight: int = 0
    route_capacity: int | None = None
    route_in_flight: int = 0
    weekly_spent: bool = False
    blocked_until: float = 0
    rpm: int = 0
    rpm_cap: int = 0
    daily_remaining: float | None = None
    unavailable_reason: str = ""
    bounded_credit: bool = False


class Selector:
    def __init__(self, routes, *, bands=None, jobs=(), host=None, plan_lease=None, provider_slots=None, weights=None):
        self.routes = list(routes)
        self.bands = bands or ModelBands()
        self.jobs = list(jobs)
        self.host = host or socket.gethostname().split(".")[0]
        self.plan_lease = plan_lease or {}
        self.provider_slots = provider_slots or {}
        self.weights = weights if weights is not None else json.loads(os.environ.get("HIVE_ROUTE_WEIGHTS", "{}"))
        if any(not math.isfinite(float(v)) or float(v) <= 0 for v in self.weights.values()):
            raise ValueError("route weights must be finite positive numbers")
        self.skipped = []

    def select(self, need_band, lane, author_family="", exclude=(), now=None, *, job_id=""):
        if need_band not in BANDS or lane not in ("coding", "bulk", "hard", "review"):
            raise ValueError("invalid band or lane")
        now = time.time() if now is None else float(now)
        stamp = datetime.fromtimestamp(now, UTC)
        peak = stamp.weekday() < 5 and (1 <= stamp.hour < 4 or 6 <= stamp.hour < 10)
        exclude = set(exclude.split(",") if isinstance(exclude, str) else exclude)
        from hive import review_queue

        def family(name):
            name = name.strip().lower()
            return "alibaba" if name == "qwen" else name

        authors = {family(a) for a in author_family.split(",") if a.strip()}
        providers = Counter()
        models = Counter()
        for job in self.jobs:
            if job.get("status") not in ("claimed", "running"):
                continue
            model = self.bands.canonical(job.get("claimed_model"))
            provider = job.get("claimed_provider")
            if not provider:
                matches = {r.provider for r in self.routes if self.bands.canonical(r.model) == model}
                # Unattributed load is charged to every matching provider, conservatively.
            else:
                matches = {provider}
            for provider in matches:
                providers[provider] += 1
                models[provider, model] += 1
        caps = {}
        loads = {}
        for r in self.routes:
            caps[r.provider] = min(caps.get(r.provider, r.capacity), r.capacity)
            loads[r.provider] = max(loads.get(r.provider, 0), r.in_flight, providers[r.provider])
        for provider, slots in self.provider_slots.items():
            caps[provider] = slots["cap"]
            loads[provider] = slots["held"]
        plans = {r.provider for r in self.routes if r.plan and r.provider not in self.provider_slots}
        plan_busy = max(int(self.plan_lease.get("in_flight", 0)), sum(loads[p] for p in plans))
        available = []
        self.skipped = []
        for r in self.routes:
            band = self.bands.band(r.model)
            capacity = caps[r.provider]
            busy = loads[r.provider]
            reason = ""
            host_lease_required = r.plan and not (
                self.plan_lease.get("ledger_only") and r.provider in self.provider_slots
            )
            if r.id in exclude or r.provider in exclude or r.model in exclude:
                reason = "excluded"
            elif not r.enabled:
                reason = "provider_disabled"
            elif not r.served:
                reason = "model_not_served"
            elif r.family.lower() in review_queue.FORBIDDEN_FAMILIES and not (lane == "review" and r.bounded_credit):
                reason = "forbidden_family"
            elif lane not in r.lanes:
                reason = "lane_not_allowed"
            elif lane == "review" and (not authors or not r.family or family(r.family) in authors):
                reason = "author_family"
            elif lane == "review" and (r.family.lower() in ("mimo", "xiaomi") or "mimo" in r.model.lower()):
                reason = "mimo_not_reviewer"
            elif host_lease_required and (
                not self.plan_lease.get("holder") or float(self.plan_lease.get("expires_at", 0)) <= now
            ):
                reason = "plan_lease_unavailable"
            elif host_lease_required and self.plan_lease["holder"].lower() != self.host.lower():
                reason = "plan_lease_other_host"
            elif r.plan and (self.provider_slots.get(r.provider, {}).get("cooling_until") or 0) > now:
                reason = "quota_or_circuit_window"
            elif r.plan and (
                (r.provider in self.provider_slots and busy >= capacity)
                or (r.provider not in self.provider_slots and plan_busy >= int(self.plan_lease.get("capacity", 3)))
            ):
                reason = "plan_lane_at_cap"
            elif r.weekly_spent:
                reason = "minimax_weekly_spent"
            elif r.blocked_until > now:
                reason = "quota_or_circuit_window"
            elif r.unavailable_reason:
                reason = r.unavailable_reason
            elif "deepseek" in r.provider.lower() and lane == "bulk" and peak:
                reason = "deepseek_peak_bulk"
            elif r.rpm_cap and r.rpm >= r.rpm_cap:
                reason = "rpm_at_cap"
            elif r.daily_remaining is not None and r.daily_remaining <= 0:
                reason = "daily_budget_spent"
            elif capacity <= busy:
                reason = "provider_at_cap"
            elif (
                r.route_capacity is not None
                and max(r.route_in_flight, models[r.provider, self.bands.canonical(r.model)]) >= r.route_capacity
            ):
                reason = "route_at_cap"
            elif BANDS.index(band) > BANDS.index(need_band):
                reason = "below_requested_band"
            item = {
                "id": r.id,
                "model": r.model,
                "provider": r.provider,
                "family": r.family,
                "launch": r.launch or r.id,
                "band": band,
                "in_flight": busy,
                "capacity": capacity,
                "load_ratio": busy / capacity if capacity > 0 else None,
                "cost": r.cost if math.isfinite(r.cost) else None,
            }
            if reason:
                self.skipped.append({**item, "reason": reason})
            else:
                available.append(item)
        if available and lane == "review" and paid_review.admission_enabled():
            from hive import review_policy

            billing = review_policy.review_provider_billing()

            def billing_rank(item):
                return review_policy.REVIEW_BILLING_RANK.get(billing.get(item["provider"]), 3)

            cheapest = min(map(billing_rank, available))
            self.skipped.extend(
                {**r, "reason": "cheaper_review_route_available"} for r in available if billing_rank(r) > cheapest
            )
            available = [r for r in available if billing_rank(r) == cheapest]
        # Use the weakest adequate band within the available billing tier.
        chosen_band = next(
            (b for b in reversed(BANDS[: BANDS.index(need_band) + 1]) if any(r["band"] == b for r in available)), None
        )
        picked = []
        for r in available:
            if r["band"] != chosen_band:
                self.skipped.append({**r, "reason": "lower_band_has_headroom"})
            else:
                picked.append(r)
        picked.sort(
            key=lambda r: (
                r["load_ratio"] / float(self.weights.get(r["provider"], 1)),
                r["cost"] if r["cost"] is not None else math.inf,
                hashlib.sha256(f"{job_id}:{r['provider']}:{r['id']}".encode()).hexdigest(),
            )
        )
        return picked


def read_state():
    path = os.environ.get("HIVE_ROUTE_STATE_FILE")
    return json.loads(Path(path).read_text()) if path else {}


def select(need_band, lane, author_family="", exclude=(), now=None, *, job_id="", selector=None, host=None):
    """Public ranked-list API; callers needing skipped reasons retain the Selector instance."""
    current = selector or runtime_selector(lane=lane, now=now, host=host)
    return current.select(need_band, lane, author_family, exclude, now, job_id=job_id)


def runtime_selector(*, lane, now=None, routes=None, jobs=(), host=None, state=None, ledger=()):
    """Adapt the master registry and route ledger to a shared selection snapshot.

    The fleet telemetry overlay names enabled providers and served model/alias ids.
    Pricing-only registry rows are not proof that a worker can launch a model.
    Review callers pass their already guarded roster, retaining every existing rule.
    """
    from hive import review_queue
    from hive.core import budget_gate, fleet_zoder, minimax_budget
    from hive.cp import routes as route_ledger

    now = time.time() if now is None else now
    bands = ModelBands()
    registry = bands.registry
    state = read_state() if state is None else state
    from hive.core.provider_manifest import load_manifest, manifest_selector, selector_enabled
    manifest = load_manifest() if selector_enabled() else None
    if manifest is not None:
        return manifest_selector(manifest, lane=lane, now=now, routes=routes, jobs=jobs,
                                 host=host, state=state, ledger=ledger)
    fleet = fleet_zoder.load_fleet_config()
    fleet_roles = {str(row["id"]): row for row in fleet.roles} if fleet else {}
    provider_state = state.get("providers", {})
    stale_providers = set(provider_state) if state and float(state.get("expires_at", 0)) <= now else set()
    if state and float(state.get("expires_at", 0)) <= now:
        provider_state = {}  # stale availability never enables a provider
    supplied = routes is not None
    roster = list(routes) if supplied else route_ledger.merge_ledger(route_ledger.routes_from_roster(), ledger)
    entries = {r.id: r for r in roster}
    covered = {(bands.canonical(r.model), r.provider) for r in roster}
    if not supplied:
        for m in registry.models:
            if m.model == "*" or (bands.canonical(m.model), m.provider) in covered:
                continue
            entries[m.key] = route_ledger.Route(
                id=m.key,
                model=m.model,
                family=review_queue.family_of(m.model),
                provider=m.provider,
                launch=m.model,
                price_in=m.price_in,
                price_out=m.price_out,
            )
    if not supplied:
        # Include coding-only roles (notably MiMo) omitted from the reviewer roster.
        for ident, role in fleet_roles.items():
            if ident not in entries:
                entries[ident] = route_ledger.route_from_roster(
                    {
                        "id": ident,
                        "model_id": role["model_id"],
                        "family": role["family"],
                        "provider_id": role.get("provider_id") or role.get("provider"),
                        "concurrency": role.get("concurrency", 0),
                        "roles": [ident],
                        "flags": role.get("extra_flags", {}),
                    }
                )
    # Multiple models on one provider share its slots and load; aliases never multiply load.
    ledger_load = {}
    for r in entries.values():
        key = (r.provider or "", bands.canonical(r.model))
        ledger_load[key] = max(ledger_load.get(key, 0), r.in_flight)
    busy = Counter()
    for (provider, _), count in ledger_load.items():
        busy[provider] += count
    provider_caps = {}
    for r in entries.values():
        provider_caps[r.provider] = max(provider_caps.get(r.provider, 0), r.concurrency)
    mm = minimax_budget.read_log_verdict(now=now)
    candidates = []
    for r in entries.values():
        provider = r.provider or ""
        role = fleet_roles.get(r.launch or r.id, fleet_roles.get(r.id, {}))
        declared = fleet.provider(provider) if fleet else None
        default = {}
        if declared:
            default = {
                "enabled": declared.get("enabled", True),
                "served": declared.get("serves", []),
                "capacity": declared.get("concurrency_cap", role.get("concurrency", provider_caps[provider])),
            }
        telemetry = {**default, **provider_state.get(provider, {})}
        if declared and declared.get("enabled") is False:
            telemetry["enabled"] = False
        model_state = telemetry.get("models", {}).get(r.model, {})
        served = {bands.canonical(m) for m in telemetry.get("served", [])}
        if declared:
            served.intersection_update(bands.canonical(m) for m in declared.get("serves", []))
        cap = int(telemetry.get("capacity", provider_caps[provider] if supplied else 0))
        if declared and declared.get("concurrency_cap") is not None:
            cap = min(cap, int(declared["concurrency_cap"]))
        if role.get("concurrency") is not None:
            cap = min(cap, int(role["concurrency"]))
        if provider in registry.concurrency_caps:
            cap = min(cap, registry.concurrency_caps[provider])
        is_mm = minimax_budget.is_minimax_model(r.model)
        plan = (
            provider in registry.plans
            or provider == "mimo-plan"
            or "mimo" in r.model.lower()
            or bool(telemetry.get("plan"))
        )
        unavailable = "quota_state_stale" if provider in stale_providers else ""
        if "contributor" in r.model.lower() and "rpm" not in telemetry:
            unavailable = unavailable or "rpm_unknown"
        if "mimo" in r.model.lower() and "daily_remaining" not in telemetry:
            unavailable = unavailable or "daily_budget_unknown"
        if is_mm and mm is None:
            unavailable = unavailable or "minimax_quota_unknown"
        if is_mm and mm and not (mm.get("review_slots") if lane == "review" else mm.get("authoring")):
            unavailable = "minimax_budget_gate"
        if is_mm and mm and mm.get("interval") is not None and mm["interval"] <= 0:
            unavailable = "minimax_5h_spent"
        # A supplied review pool has already passed the job-specific budget gate, including
        # its heavy/critical exception. Do not re-check it with the tier information discarded.
        if not (supplied and lane == "review") and budget_gate.blocks(r.model, "heavy" if lane == "hard" else None):
            unavailable = "monthly_budget_gate"
        lanes = tuple(model_state.get("lanes", telemetry.get("lanes", ("coding", "bulk", "hard", "review"))))
        # Registry role restrictions are upper bounds, never widened by telemetry.
        matches = [
            m
            for m in registry.models
            if m.provider == provider and bands.canonical(m.model) == bands.canonical(r.model)
        ]
        if any(m.routes and "zoder.coder" not in m.routes and "zeroclaw.default" not in m.routes for m in matches):
            lanes = tuple(x for x in lanes if x == "review")
        bounded_credit = bool(r.flags.get("bounded_credit"))
        if bounded_credit and not (supplied and getattr(r, "bounded_worker", False)):
            unavailable = "bounded_worker_required"
        if bounded_credit or r.flags.get("review_only") or r.flags.get("seat"):
            lanes = tuple(x for x in lanes if x == "review")
        if role:
            permissions = role.get("roles", [])
            if permissions and not any(p in permissions for p in ("code", "both")):
                lanes = tuple(x for x in lanes if x == "review")
            if role.get("review_eligible") is False:
                lanes = tuple(x for x in lanes if x != "review")
        if r.flags.get("operator_only") or role.get("location") == "worker":
            unavailable = "operator_only_route"
        if "nemotron" in r.model.lower():
            lanes = tuple(x for x in lanes if x == "review")
        if "mimo" in r.model.lower():
            lanes = tuple(x for x in lanes if x != "review")
        candidates.append(
            Candidate(
                id=r.id,
                model=r.model,
                provider=provider,
                family=r.family,
                launch=model_state.get("launch", r.launch or r.id),
                capacity=max(0, cap),
                route_capacity=r.concurrency if supplied else None,
                route_in_flight=r.in_flight,
                in_flight=max(busy[provider], int(telemetry.get("in_flight", 0))),
                cost=r.price_total() if r.price_total() is not None else math.inf,
                enabled=bool(telemetry.get("enabled", supplied)),
                served=(bands.canonical(r.model) in served) if "served" in telemetry or not supplied else True,
                lanes=lanes,
                plan=plan,
                weekly_spent=bool(telemetry.get("weekly_spent"))
                or bool(is_mm and mm and mm.get("weekly") is not None and mm["weekly"] <= 0),
                blocked_until=max(
                    float(r.burned_until or 0), float(r.saturated_until or 0), float(telemetry.get("blocked_until", 0))
                ),
                rpm=int(telemetry.get("rpm", 0)),
                rpm_cap=min(150, int(telemetry.get("rpm_cap", 150)))
                if "contributor" in r.model.lower()
                else int(telemetry.get("rpm_cap", 0)),
                daily_remaining=telemetry.get("daily_remaining"),
                unavailable_reason=unavailable,
                bounded_credit=bool(bounded_credit and supplied and getattr(r, "bounded_worker", False)),
            )
        )
    from hive.core.provider_slots import canonical

    fresh = float(state.get("expires_at", 0)) > now
    lease = state.get("plan_lease", {}) if fresh else {}
    slots = state.get("provider_slots", {}) if fresh else {}
    slots_by_route_provider = {
        route.provider: slots[account]
        for route in candidates
        if (account := canonical(route.provider)) in slots
    }
    return Selector(
        candidates, bands=bands, jobs=jobs, host=host, plan_lease=lease, provider_slots=slots_by_route_provider
    )
