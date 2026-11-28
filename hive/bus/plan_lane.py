"""Provider slot routing and optional legacy single-host rollback."""

from __future__ import annotations

import json
import logging
import os
import tempfile
import time
from functools import lru_cache
from pathlib import Path

from hive.bus.provider_slots import summaries
from hive.core.model_registry import load_registry
from hive.core.provider_slots import caps, claim_provider

log = logging.getLogger(__name__)
PLAN_PROVIDERS = frozenset({"alibaba-plan", "mimo-plan"})


@lru_cache(maxsize=1)
def registry():
    return load_registry()


@lru_cache(maxsize=1)
def log_ignored_host():
    log.info("HIVE_PLAN_LANE_HOST is ignored in provider slot mode")


def legacy_hosts_enabled():
    return os.getenv("HIVE_PLAN_LANE_LEGACY_HOSTS") == "1"


def settings():
    if not legacy_hosts_enabled():
        if "HIVE_PLAN_LANE_HOST" in os.environ:
            log_ignored_host()
        return None, [], caps()["alibaba-plan"], 0
    host = os.getenv("HIVE_PLAN_LANE_HOST", "cerberus").strip().lower()
    hosts = list(
        dict.fromkeys(
            x.strip().lower()
            for x in os.getenv("HIVE_PLAN_LANE_HOSTS", "cerberus,proteus,hydra").split(",")
            if x.strip()
        )
    )
    if host and host not in hosts:
        hosts.append(host)
    try:
        delay = max(0, float(os.getenv("HIVE_PLAN_LANE_FAILOVER_MIN", "10"))) * 60
    except ValueError:
        delay = 600
    return host, hosts, caps()["alibaba-plan"], delay


def preferred_model(value):
    """Resolve the first known preference; never classify a later fallback."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError):
            value = [value]
    if isinstance(value, str):
        value = [value]
    if isinstance(value, dict) or not isinstance(value, (list, tuple)):
        return None
    if not value:
        return None
    try:
        reg = registry()
    except Exception:
        # Preserve known subscription pins while ordinary jobs fail open.
        for raw in value:
            name = str(raw).strip().lower().removeprefix("route:")
            if "deepseek" in name or name.startswith(("alibaba-plan/", "mimo-", "xiaomi/mimo-")):
                return name
        return None
    for raw in value:
        name = str(raw).strip().lower().removeprefix("route:")
        if not name:
            continue
        entry = next(
            (
                m
                for m in reg.models
                if name in (m.key.lower(), m.model.lower(), m.knemon_alias.lower(), *(r.lower() for r in m.routes))
            ),
            None,
        )
        if entry:
            return entry.key
        from hive.core.provider_manifest import guard_enabled, load_manifest

        try:
            manifest = load_manifest() if guard_enabled() else None
        except (OSError, ValueError):
            manifest = None
        if manifest is not None:
            ident, row = manifest.resolve(name)
            if row:
                return manifest.provider(row["provider"]) + "/" + ident
        if name.startswith("alibaba-plan/") or name.split("/")[-1].startswith("mimo-"):
            return name
    return None


def is_plan(model, provider=None):
    name = str(model or "").strip().lower().removeprefix("route:")
    from hive.core.provider_manifest import guard_enabled, load_manifest

    try:
        manifest = load_manifest() if guard_enabled() else None
        if manifest is not None:
            canonical = manifest.provider(provider)
            if canonical in manifest.providers and manifest.providers[canonical]["plan_lane"]:
                return True
            _, entry = manifest.resolve(name)
            if entry and manifest.providers[entry["provider"]]["plan_lane"]:
                return True
    except (OSError, ValueError):
        pass
    if "deepseek" in name:
        return False
    if name.split("/")[-1].startswith("mimo-") or (
        guard_enabled()
        and provider
        in (
            "mimo-plan",
            "mimo",
            "xiaomi",
            "xiaomi-mimo",
            "xiaomi-mimo-pro",
        )
    ):
        return True
    # Known compatibility routes remain classifiable during a registry outage.
    if name.startswith("alibaba-plan/") or provider == "alibaba-plan":
        return True
    try:
        reg = registry()
    except Exception:
        log.exception("Plan registry unavailable")
        return False
    if provider in reg.plans or name.split("/")[0] in reg.plans:
        return True
    return any(
        m.provider in reg.plans
        and name in (m.key.lower(), m.model.lower(), m.knemon_alias.lower(), *(r.lower() for r in m.routes))
        for m in reg.models
        if name
    )


def plan_model(preferences):
    """The first resolved preference when it selects a subscription route."""
    legacy = legacy_hosts_enabled()
    if legacy and not settings()[0]:
        return None
    if isinstance(preferences, str):
        try:
            preferences = json.loads(preferences)
        except (TypeError, ValueError):
            preferences = [preferences]
    if isinstance(preferences, str):
        preferences = [preferences]
    if isinstance(preferences, dict) or not isinstance(preferences, (list, tuple)):
        return None
    from hive.core import model_registry

    for preference in preferences or ():
        model = preferred_model([preference])
        if not model or model_registry.off_until_active(model):
            continue
        if is_plan(model) and (legacy or plan_provider(model) in PLAN_PROVIDERS):
            return model
        # Only a stopped preference is skipped. A live non-plan preference
        # retains the legacy first-resolved behavior.
        return None
    return None


def plan_provider(model):
    namespace, _, leaf = model.partition("/")
    return claim_provider(model, namespace if leaf else None) or namespace


def evolve(state, agents, now):
    host, hosts, _, delay = settings()
    if not state:
        state = dict(
            host=host,
            since=now,
            moved_from=None,
            reason="initial",
            updated_at=now,
            unhealthy_since=None,
            preferred_since=None,
        )
    state = dict(state)
    healthy = set()
    blocked = set()
    last_seen = {}
    for a in agents:
        if a.get("kind") != "zeroclaw" and a.get("runtime") != "zeroclaw":
            continue
        h = a["host"].lower()
        last_seen[h] = max(last_seen.get(h, 0), float(a.get("last_heartbeat") or 0))
        meta = a.get("metadata") or {}
        if isinstance(meta, str):
            meta = json.loads(meta)
        if 0 <= now - float(a.get("last_heartbeat") or 0) <= 120 and (
            meta.get("draining") or meta.get("drained") or meta.get("build_busy")
        ):
            blocked.add(h)
        if a.get("status") in ("online", "idle") and 0 <= now - float(a.get("last_heartbeat") or 0) <= 120:
            healthy.add(h)
    healthy -= blocked
    holder = state["host"]
    preferred = hosts[0] if hosts else host
    if holder in healthy:
        state["unhealthy_since"] = None
    elif state.get("unhealthy_since") is None:
        state["unhealthy_since"] = now if holder in blocked else min(now, last_seen.get(holder, state["since"]))
    if preferred in healthy:
        if state.get("preferred_since") is None:
            state["preferred_since"] = now
    else:
        state["preferred_since"] = None
    target = None
    reason = None
    return_ready = state.get("preferred_since") is not None and now - state["preferred_since"] >= delay
    if holder != preferred and return_ready:
        target, reason = preferred, "preferred host healthy"
    elif state.get("unhealthy_since") is not None and now - state["unhealthy_since"] >= delay:
        ordered = hosts[hosts.index(holder) + 1 :] + hosts[: hosts.index(holder)] if holder in hosts else hosts
        target = next((h for h in ordered if h in healthy and (h != preferred or return_ready)), None)
        reason = "holder unavailable or drained"
    move = None
    if target and target != holder:
        move = {"from": holder, "to": target, "reason": reason, "at": now}
        state.update(host=target, since=now, moved_from=holder, reason=reason, unhealthy_since=None)
    state["updated_at"] = now
    return state, move


async def refresh(repo, tx, now):
    await repo.plan_lane_lock(tx)
    state = await repo.plan_lane_read(tx)
    state, move = evolve(state, await repo.plan_lane_agents(tx), now)
    await repo.plan_lane_save(tx, state)
    if move:
        await repo.emit_event(tx, ts=now, kind="plan-lane.moved", payload_json=json.dumps(move), agent_urn=None)
    return state


async def admit(repo, tx, job_id, agent_urn, model, provider, now):
    """Resolve the plan pin and apply the host lease only in rollback mode."""
    legacy = legacy_hosts_enabled()
    if legacy and not settings()[0]:
        return True, model
    preferred = await repo.plan_lane_preference(tx, job_id)
    resolved = plan_model(preferred)
    if resolved and not legacy:
        return True, resolved

    from hive.core.provider_manifest import claim_grant_reason, guard_enabled

    parts = agent_urn.split(":")
    host = parts[3].lower() if len(parts) > 3 else ""
    preferred_provider = (
        await repo.manifest_preferred_provider(tx, job_id) if guard_enabled() and not preferred else None
    )
    if await claim_grant_reason(repo, tx, host, preferred, provider=preferred_provider):
        return False, model
    if not resolved:
        return True, model
    try:
        await repo.plan_lane_lock(tx)
        state = await repo.plan_lane_read(tx)
        if state is None:
            state = await refresh(repo, tx, now)
        if host != state["host"] or state.get("unhealthy_since") is not None:
            return False, model
        return True, resolved
    except Exception:
        log.exception("Plan lane claim held")
        return False, model


def count_claims(claims):
    """Compatibility count for route snapshots that lack bus slot telemetry."""
    return sum(is_plan(model, provider) for model, provider in claims)


def atomic_holder_file(host):
    path = Path(os.getenv("HIVE_PLAN_LANE_FILE", "/var/lib/graeae-hive/plan-lane-host"))
    content = host + "\n"
    try:
        if path.read_text() == content:
            return
    except FileNotFoundError:
        pass
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
            temporary = stream.name
            os.fchmod(stream.fileno(), 0o644)
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        temporary = None
    finally:
        if temporary is not None:
            os.unlink(temporary)


async def tick(repo):
    if not settings()[0]:
        return True
    try:
        async with repo.connection() as tx:
            await refresh(repo, tx, time.time())
            await tx.commit()
            # Keep the mutex while publishing to prevent a stale writer overtaking a move.
            await repo.plan_lane_lock(tx)
            current = await repo.plan_lane_read(tx)
            atomic_holder_file(current["host"])
            await tx.commit()
        return True
    except Exception:
        log.exception("Plan lane refresh failed")
        return False


async def status(repo, *, include_health=False, provider="alibaba-plan"):
    host, hosts, _, _ = settings()
    state = {}
    async with repo.connection() as tx:
        if host:
            state = await repo.plan_lane_read(tx) or {}
        slots = await summaries(tx)
        occupancy = slots[provider]
    result = dict(
        host=state.get("host", host),
        since=state.get("since"),
        failover_list=hosts,
        max=occupancy["cap"],
        in_flight=occupancy["held"],
        holders=occupancy.get("holders", []),
        moved_from=state.get("moved_from"),
        reason=state.get("reason"),
        updated_at=state.get("updated_at"),
    )

    if include_health:
        result["available"] = not legacy_hosts_enabled() or (
            bool(host) and bool(state) and state.get("unhealthy_since") is None
        )
        result["provider_slots"] = {
            name: {key: slot[key] for key in ("cap", "held", "cooling_until") if key in slot}
            for name, slot in slots.items()
        }
    return result
