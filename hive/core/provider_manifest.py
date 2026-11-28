"""Offline, validated provider overlay. Keys are never read by this module."""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
import tomllib
from functools import lru_cache
from pathlib import Path

DEFAULT_PATH = Path(__file__).with_name("provider-manifest.toml")
PROVIDER_FIELDS = set(
    [
        "endpoint",
        "billing",
        "concurrency_cap",
        "plan",
        "plan_lane",
        "quota_guard",
        "data_policy",
        "selector_provider",
        "family",
        "key_ref",
    ]
)
MODEL_FIELDS = set(
    [
        "provider",
        "family",
        "band",
        "lanes",
        "review_eligible",
        "launch",
        "serves",
        "corpus_leaf",
        "score",
        "price_in",
        "price_out",
        "source",
        "source_generated_at",
        "override",
    ]
)
SECRET_FIELDS = {"key", "secret", "token", "password", "api_key", "authorization"}
KEY_SHAPE = re.compile(
    r"(?i)(?:\bsk-[a-z0-9_-]+|\bbearer\s+\S+|\b[a-f0-9]{32,}\b|(?<![\w/])[a-z0-9+/]{48,}={0,2}(?!\w))"
)


def safe_tree(value):
    """Defence in depth for public responses, including untrusted telemetry."""
    if isinstance(value, dict):
        return {k: safe_tree(v) for k, v in value.items() if k.lower() not in SECRET_FIELDS and not KEY_SHAPE.search(k)}
    if isinstance(value, (list, tuple)):
        return [safe_tree(v) for v in value]
    if isinstance(value, str) and KEY_SHAPE.search(value):
        return "[redacted]"
    return value


def _no_secrets(value):
    if safe_tree(value) != value:
        raise ValueError("manifest contains forbidden secret material")


def score_band(score):
    if score is None:
        return "S4"
    return next((b for b, edge in [("S1", 0.8), ("S2", 0.7), ("S3", 0.6)] if score >= edge), "S4")


class Manifest:
    def __init__(self, data, raw):
        _no_secrets(data)
        if (
            not isinstance(data, dict)
            or not {"version", "provider", "model", "grant", "complexity"} <= data.keys()
            or any(not isinstance(data[k], dict) for k in ("provider", "model", "grant", "complexity"))
        ):
            raise ValueError("missing or malformed manifest tables")
        if set(data) - {"version", "provider", "model", "grant", "complexity"} or data.get("version") != 1:
            raise ValueError("unsupported manifest schema")
        for table in ("provider", "model", "grant", "complexity"):
            for ident, entry in data[table].items():
                if not isinstance(entry, dict):
                    raise ValueError(f"{table}.{ident} must be a table")
        self.data = data
        self.version = data["version"]
        self.hash = hashlib.sha256(raw).hexdigest()
        self.providers = data["provider"]
        self.models = data["model"]
        self.grants = data["grant"]
        for p in self.providers.values():
            if any(
                not isinstance(p.get(k), str)
                for k in ("endpoint", "data_policy", "family", "selector_provider", "key_ref")
            ):
                raise ValueError("provider text fields must be strings")
            if set(p) - PROVIDER_FIELDS:
                raise ValueError("unknown provider field")
            if not p.keys() >= PROVIDER_FIELDS:
                raise ValueError("missing provider field")
            ref = p["key_ref"]
            if (
                not isinstance(ref, str)
                or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]{0,47}", ref)
                or KEY_SHAPE.search(ref)
            ):
                raise ValueError("key_ref must be a bare identifier")
            if p["billing"] not in ("local", "free", "subscription", "metered") or p["quota_guard"] not in (
                "none",
                "minimax",
                "deepseek_peak",
                "mimo_budget",
                "alibaba",
            ):
                raise ValueError("invalid provider policy")
            if type(p["concurrency_cap"]) is not int or p["concurrency_cap"] < 0:
                raise ValueError("invalid capacity")
            if any(type(p[k]) is not bool for k in ("plan", "plan_lane")):
                raise ValueError("invalid plan flags")
            if p["selector_provider"] not in self.providers:
                raise ValueError("unmapped selector provider")
        for p in self.providers.values():
            target = self.providers[p["selector_provider"]]
            if (
                target["selector_provider"] != p["selector_provider"]
                or any(p[k] != target[k] for k in ("plan", "plan_lane", "billing"))
                or p["concurrency_cap"] not in (0, target["concurrency_cap"])
            ):
                raise ValueError("inconsistent provider alias")
        for ident, m in self.models.items():
            if any(
                not isinstance(m.get(k), str) for k in ("provider", "family", "launch", "source", "source_generated_at")
            ):
                raise ValueError("model text fields must be strings")
            if set(m) - MODEL_FIELDS:
                raise ValueError("unknown model field")
            if (
                not set(
                    [
                        "provider",
                        "family",
                        "band",
                        "lanes",
                        "review_eligible",
                        "launch",
                        "serves",
                        "corpus_leaf",
                        "source",
                        "source_generated_at",
                    ]
                )
                <= m.keys()
            ):
                raise ValueError("missing model field or band")
            if m["provider"] not in self.providers or m["band"] not in ("S1", "S2", "S3", "S4"):
                raise ValueError("invalid model provider or band")
            if not isinstance(m["lanes"], list) or any(
                lane not in ("code", "review", "bulk", "hard") for lane in m["lanes"]
            ):
                raise ValueError("invalid model lanes")
            if type(m["review_eligible"]) is not bool or ("review" in m["lanes"] and not m["review_eligible"]):
                raise ValueError("invalid review eligibility")
            if (
                "mimo" in ident.lower()
                or m["family"] in ("xiaomi", "mimo")
                or self.provider(m["provider"]) == "mimo-plan"
            ) and (m["review_eligible"] or "review" in m["lanes"]):
                raise ValueError("MiMo cannot review")
            for k in ("serves", "corpus_leaf"):
                if not isinstance(m[k], list) or not all(isinstance(x, str) for x in m[k]):
                    raise ValueError("invalid model list")
            for k in ("score", "price_in", "price_out"):
                if k in m and (
                    type(m[k]) not in (int, float) or not math.isfinite(m[k]) or m[k] < 0 or (k == "score" and m[k] > 1)
                ):
                    raise ValueError("invalid model numeric value")
            override = m.get("override")
            if override is not None and (
                not isinstance(override, dict)
                or set(override) != {"value", "reason"}
                or not isinstance(override["reason"], str)
                or not override["reason"].strip()
            ):
                raise ValueError("override requires value and reason")
            if not override and m["band"] != score_band(m.get("score")):
                raise ValueError("band disagrees with score")
        owners = {}
        for host, grant in self.grants.items():
            if any(
                not isinstance(grant.get(k), list) or not all(isinstance(x, str) for x in grant[k])
                for k in ("providers", "models")
            ):
                raise ValueError("grant ids must be lists of strings")
            if set(grant) != {"providers", "models"}:
                raise ValueError("invalid grant")
            if set(grant["providers"]) - self.providers.keys() or set(grant["models"]) - self.models.keys():
                raise ValueError("unknown provider or model in grant")
            for ident in grant["models"]:
                if "astra" in ident.lower() or "astra" in self.models[ident]["launch"].lower():
                    raise ValueError("astra cannot be granted")
                if self.provider(self.models[ident]["provider"]) not in {self.provider(p) for p in grant["providers"]}:
                    raise ValueError("model grant requires provider grant")
            for p in grant["providers"]:
                canonical = self.provider(p)
                if self.providers[p]["plan"]:
                    if canonical in owners and owners[canonical] != host:
                        raise ValueError("plan provider granted to multiple hosts")
                    owners[canonical] = host
        if set(data["complexity"]) != {"light", "standard", "heavy", "critical"}:
            raise ValueError("missing complexity tier")
        for policy in data["complexity"].values():
            if set(policy) != {"author_band", "reviewer_band", "min_reviewers", "distinct_reviewer_family"}:
                raise ValueError("invalid complexity policy")
            if (
                any(policy[k] not in ("S1", "S2", "S3", "S4") for k in ("author_band", "reviewer_band"))
                or policy["distinct_reviewer_family"] is not True
                or type(policy["min_reviewers"]) is not int
                or policy["min_reviewers"] < 1
            ):
                raise ValueError("invalid complexity requirements")
        if self.policy("critical")["min_reviewers"] < 2 or self.policy("critical")["reviewer_band"] != "S1":
            raise ValueError("critical requires two strong distinct reviewers including S1")

    def provider(self, ident):
        return self.providers.get(ident, {}).get("selector_provider", ident)

    def resolve(self, name, provider=None):
        name = str(name or "").strip().removeprefix("model:").removeprefix("route:")
        matches = [
            (i, m)
            for i, m in self.models.items()
            if name in (i, m["launch"], *m["serves"])
            and (
                not provider
                or self.provider(provider) == self.provider(m["provider"])
                or (provider == "local" and self.providers[m["provider"]]["billing"] == "local")
            )
        ]
        if not matches:
            spellings = {
                alias
                for i, m in self.models.items()
                for alias in (i, m["launch"], *m["serves"])
                if alias.casefold() == name.casefold()
            }
            if len(spellings) == 1 and name not in spellings:
                return self.resolve(next(iter(spellings)), provider)
        return matches[0] if matches else (None, None)

    def allowed(self, host, name, provider=None):
        ident, model = self.resolve(name, provider)
        grant = self.grants.get(str(host).lower().split(".")[0], {})
        if model:
            return ident in grant.get("models", []) and self.provider(model["provider"]) in {
                self.provider(p) for p in grant.get("providers", [])
            }
        return False

    def policy(self, tier=None):
        return self.data["complexity"][tier or "standard"]

    def view(self, host=None, holder=None):
        data = dict(self.data)
        if host is not None:
            host = host.lower().split(".")[0]
            grant = self.grants.get(host, {"providers": [], "models": []})
            data.update(
                provider={p: self.providers[p] for p in grant["providers"]},
                model={m: self.models[m] for m in grant["models"]},
                grant={host: grant},
                host=host,
                plan_lease_holder=host == holder,
            )
        # Hash is deliberately added after redaction: it is a digest, not key material.
        return {**safe_tree(data), "hash": self.hash, "version": self.version}


def load_manifest(path=None):
    path = Path(path or os.environ.get("HIVE_PROVIDER_MANIFEST", DEFAULT_PATH))
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return None
    return _parse_manifest(raw)


@lru_cache(maxsize=8)
def _parse_manifest(raw):
    manifest = Manifest(tomllib.loads(raw.decode()), raw)
    validate_seed_inventory(manifest)
    return manifest


def guard_enabled():
    return os.getenv("HIVE_PROVIDER_MANIFEST_GUARD", "off").lower() == "on"


def selector_enabled():
    return os.getenv("HIVE_ROUTE_SELECT", "off").lower() == "on" and bool(os.getenv("HIVE_PROVIDER_MANIFEST"))


def complexity_bands(tier=None):
    manifest = load_manifest()
    if manifest is None:
        return None
    policy = manifest.policy(tier)
    return policy["author_band"], policy["reviewer_band"]


class ManifestBands:
    """Manifest values dominate the legacy strength snapshot, including unknown S4 rows."""

    def __init__(self, manifest):
        from hive.core.model_bands import ModelBands

        self.manifest = manifest
        self.fallback = ModelBands()
        self.registry = self.fallback.registry

    def canonical(self, model):
        ident, row = self.manifest.resolve(model)
        return ident if row else self.fallback.canonical(model)

    def band(self, model):
        _, row = self.manifest.resolve(model)
        return (
            row["band"]
            if row and ("score" in row or row.get("override") or row["source"] == "no_corpus_row")
            else self.fallback.band(model)
        )

    def band_for_score(self, score):
        return score_band(score)


def manifest_selector(manifest, *, lane, now, routes, jobs, host, state, ledger):
    from collections import Counter

    from hive.bus import plan_lane
    from hive.core import budget_gate, minimax_budget, paid_review
    from hive.core.route_select import Candidate, Selector

    bands = ManifestBands(manifest)
    fresh = float(state.get("expires_at", 0)) > now
    overlays = state.get("providers", {}) if fresh else {}
    telemetry = {}
    for provider, value in overlays.items():
        canonical = manifest.provider(provider)
        telemetry[canonical] = {**telemetry.get(canonical, {}), **value}
    jobs = list(jobs)
    loads = Counter()
    for job in jobs:
        if job.get("status") not in ("claimed", "running"):
            continue
        p = job.get("claimed_provider")
        _, model = manifest.resolve(job.get("claimed_model"), p)
        if model:
            p = model["provider"]
        elif not p:
            p = ""
        loads[manifest.provider(p)] += 1
    lease = dict(state.get("plan_lease", {})) if fresh else {}
    slots = state.get("provider_slots", {}) if fresh else {}
    if not slots:
        lease["in_flight"] = max(
            int(lease.get("in_flight", 0)),
            plan_lane.count_claims(
                (j.get("claimed_model"), j.get("claimed_provider"))
                for j in jobs
                if j.get("status") in ("claimed", "running")
            ),
        )
    mm = minimax_budget.read_log_verdict(now=now)
    candidates = []
    sources = {}
    supplied = list(routes) if routes is not None else None
    entries = (
        [(r.id, *manifest.resolve(r.model, r.provider), r) for r in supplied]
        if supplied is not None
        else [(i, i, m, None) for i, m in manifest.models.items()]
    )
    ledger_by_model = {}
    from hive.cp import routes as route_ledger

    measured = (
        supplied if supplied is not None else route_ledger.merge_ledger(route_ledger.routes_from_roster(), ledger)
    )
    for route in measured:
        ident, model = manifest.resolve(route.model, route.provider)
        if model:
            key = (manifest.provider(model["provider"]), ident)
            ledger_by_model[key] = max(ledger_by_model.get(key, 0), route.in_flight)
    ledger_load = Counter()
    for (provider, _), count in ledger_by_model.items():
        ledger_load[provider] += count
    for provider, count in ledger_load.items():
        loads[provider] = max(loads[provider], count)
    for route_id, ident, model, route in entries:
        if not model:
            candidates.append(
                Candidate(
                    id=route_id,
                    model=route.model,
                    provider=route.provider or "",
                    family=route.family,
                    capacity=0,
                    unavailable_reason="unmapped_provider",
                )
            )
            continue
        provider = manifest.provider(model["provider"])
        p = manifest.providers[provider]
        t = telemetry.get(provider, {})
        mt = t.get("models", {}).get(ident, {})
        reason = ""
        bounded_credit = (
            provider in paid_review.CREDIT_PROVIDERS
            and route is not None
            and route.id == ident
            and getattr(route, "bounded_worker", False)
            and route.flags.get("bounded_credit") is True
        )
        if provider in paid_review.CREDIT_PROVIDERS and not bounded_credit:
            reason = "bounded_worker_required"
        ledger_plan = p["plan_lane"] and lease.get("ledger_only") and provider in slots
        if host and not ledger_plan and not manifest.allowed(host, ident, provider):
            reason = "grant_missing"
        if "astra" in ident.lower():
            reason = "operator_only_route"
        if p["quota_guard"] == "minimax":
            if mm is None:
                reason = reason or "minimax_quota_unknown"
            elif mm.get("interval") is not None and mm["interval"] <= 0:
                reason = reason or "minimax_5h_spent"
            elif not mm.get("review_slots" if lane == "review" else "authoring"):
                reason = reason or "minimax_budget_gate"
        if p["quota_guard"] == "mimo_budget":
            spent = telemetry.get("minimax", {}).get(
                "weekly_spent", bool(mm and mm.get("weekly") is not None and mm["weekly"] <= 0)
            )
            if not spent:
                reason = reason or "minimax_weekly_available"
            if "daily_remaining" not in t or not os.getenv("MIMO_DAILY_CREDIT_BUDGET"):
                reason = reason or "daily_budget_unknown"
            elif float(os.environ["MIMO_DAILY_CREDIT_BUDGET"]) <= 0:
                reason = reason or "daily_budget_spent"
        if budget_gate.blocks(ident, "heavy" if lane == "hard" else None) and not (
            supplied is not None and lane == "review"
        ):
            reason = reason or "monthly_budget_gate"
        lanes = tuple("coding" if v == "code" else v for v in model["lanes"])
        if "lanes" in mt or "lanes" in t:
            allowed = mt.get("lanes", t.get("lanes", []))
            lanes = tuple(v for v in lanes if v in allowed)
        cost = model.get("price_in", math.inf) + model.get("price_out", math.inf)
        source = ["manifest"]
        if "score" not in model and model["source"] != "no_corpus_row" and not model.get("override"):
            source.append("model-strength.json_fallback")
        if not math.isfinite(cost):
            fallback = bands.fallback.models.get(bands.fallback.canonical(ident), {})
            cost = model.get("price_in", fallback.get("price_in", math.inf)) + model.get(
                "price_out", fallback.get("price_out", math.inf)
            )
            source.append("model-strength.json_fallback" if math.isfinite(cost) else "price_unknown")
        if ident in telemetry or provider in telemetry:
            source.append("route_state")
        if model["source"] == "no_corpus_row":
            source.append("no_corpus_row")
        sources[provider] = sorted(set(sources.get(provider, []) + source))
        served = t.get("served")
        candidates.append(
            Candidate(
                id=route_id,
                model=ident,
                provider=provider,
                family=model["family"],
                launch=mt.get("launch", model["launch"]),
                capacity=max(0, int(t.get("capacity", p["concurrency_cap"]))),
                cost=cost,
                enabled=manifest.providers[model["provider"]]["concurrency_cap"] > 0 and bool(t.get("enabled", True)),
                served=served is None or bool(set([ident, model["launch"], *model["serves"]]) & set(served)),
                lanes=lanes,
                plan=p["plan_lane"],
                in_flight=max(loads[provider], int(t.get("in_flight", 0))),
                route_capacity=route.concurrency if route else None,
                route_in_flight=route.in_flight if route else 0,
                weekly_spent=bool(t.get("weekly_spent", False)),
                blocked_until=max(
                    float(t.get("blocked_until", 0)),
                    float(route.burned_until or 0) if route else 0,
                    float(route.saturated_until or 0) if route else 0,
                ),
                rpm=int(t.get("rpm", 0)),
                rpm_cap=int(t.get("rpm_cap", 0)),
                daily_remaining=t.get("daily_remaining"),
                unavailable_reason=reason,
                bounded_credit=bounded_credit,
            )
        )
    selector = Selector(candidates, bands=bands, host=host, plan_lease=lease, provider_slots=slots)
    selector.manifest = manifest
    selector.sources = sources
    return selector


def grant_reason(host, preferences, model=None, provider=None, *, holder=None):
    """Claim-time grant check; an unselected ordinary job keeps legacy admission."""
    from hive.bus import plan_lane

    if not guard_enabled():
        return ""
    host = str(host).lower().split(".")[0]
    if isinstance(preferences, str):
        try:
            preferences = json.loads(preferences)
        except ValueError:
            return "grant_missing"
    selected = next(iter(preferences or []), None)
    if selected and not plan_lane.legacy_hosts_enabled() and plan_lane.plan_model(preferences):
        return ""
    try:
        manifest = load_manifest()
    except (OSError, ValueError):
        logging.getLogger(__name__).error(
            "Provider manifest unavailable; plan claims held, ordinary claims use legacy admission"
        )
        return "grant_missing" if plan_lane.is_plan(selected or model, provider) else ""
    if manifest is None:
        # Existing plan lease admission remains binding even without the overlay.
        return (
            "grant_missing"
            if plan_lane.settings()[0]
            and holder is not None
            and plan_lane.is_plan(selected or model, provider)
            and host != holder
            else ""
        )
    if selected:
        return (
            ""
            if manifest.allowed(host, selected)
            or (not manifest.resolve(selected)[1] and not plan_lane.is_plan(selected))
            else "grant_missing"
        )
    if provider and not model and provider in manifest.providers:
        allowed = {manifest.provider(p) for p in manifest.grants.get(host, {}).get("providers", [])}
        return "" if manifest.provider(provider) in allowed else "grant_missing"
    if model and manifest.resolve(model, provider)[1]:
        return "" if manifest.allowed(host, model, provider) else "grant_missing"
    if plan_lane.is_plan(model, provider):
        return "grant_missing"
    return ""


async def claim_grant_reason(repo, tx, host, preferences, provider=None):
    """Use the live lease in the caller's transaction for absent-manifest fallback."""
    if not guard_enabled():
        return ""
    from hive.bus import plan_lane

    try:
        manifest = load_manifest()
    except (OSError, ValueError):
        return grant_reason(host, preferences, provider=provider)
    holder = plan_lane.settings()[0]
    if manifest is None and holder:
        if isinstance(preferences, str):
            try:
                preferences = json.loads(preferences)
            except ValueError:
                return "grant_missing"
        selected = next(iter(preferences or []), None)
        if plan_lane.is_plan(selected, provider):
            state = await repo.plan_lane_read(tx)
            holder = (state or {}).get("host", holder)
    return grant_reason(host, preferences, provider=provider, holder=holder)


def validate_seed_inventory(manifest):
    """Validate the checked-in inventory and overlapping family/cap facts.

    Scores are not drift-pinned to the historical seed. Registry prices remain
    authoritative for matching models. Custom minimal overlays need not contain
    the entire inventory.
    """
    core = DEFAULT_PATH.parent
    bands = json.loads((core / "model-bands.json").read_text())
    limits = json.loads((core / "provider-limits.json").read_text())
    if bands["schema_version"] != 1 or limits["schema_version"] != 1:
        raise ValueError("unsupported seed inventory")
    providers = {p["id"]: p for p in limits["providers"]}
    if len(providers) != len(limits["providers"]):
        raise ValueError("duplicate seed provider")
    for model in bands["models"]:
        if set(model["providers"]) - providers.keys():
            raise ValueError("seed references unknown provider")
        if model["score"] is not None and score_band(model["score"]) != model["band"]:
            raise ValueError("invalid seed band")
        for ident in (model["id"], *model["aliases"]):
            _, row = manifest.resolve(ident)
            if row and row["family"] != model["family"]:
                raise ValueError("manifest family disagrees with seed inventory")
    from hive.core.model_registry import load_registry

    registry = load_registry()
    for provider, cap in registry.concurrency_caps.items():
        if provider in manifest.providers and manifest.providers[provider]["concurrency_cap"] != cap:
            raise ValueError("manifest cap disagrees with registry")
    from hive.core.model_registry import price_for

    for ident, row in manifest.models.items():
        prices = next((price_for(name) for name in (ident, *row["serves"]) if price_for(name) is not None), None)
        if prices is not None and (row.get("price_in"), row.get("price_out")) != prices:
            raise ValueError("manifest price disagrees with registry")
