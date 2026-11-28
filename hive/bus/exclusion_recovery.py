"""Release only the oldest failure exclusion when every capable live host failed.

Hard pins, requirements, quarantine, drain and routing eligibility remain gates.
Legacy histories without timestamps use durable list order (then host name).
"""

import json
import time

from hive.bus.domain.eligibility import agent_kind_aliases, job_agent_eligible
from hive.bus.domain.failure import engine_unavailable
from hive.cp import host_caps, placer_bus
from hive.cp.placer import Reason, host_decision


def _json(value, default):
    try:
        return json.loads(value) if isinstance(value, str) else (value if value is not None else default)
    except (ValueError, TypeError):
        return default


async def recover(repo, tx, job_id, *, denylist=()):
    row = await repo.failure_exclusion_snapshot(tx, job_id=job_id)
    if not row or row["status"] not in ("queued", "offered"):
        return False
    result = _json(row["result"], {})
    failed = _json(row["failed_hosts"], [])
    if not isinstance(result, dict) or not isinstance(failed, list):
        return False
    exclusions = list(dict.fromkeys(str(h).lower() for h in failed))
    previous = placer_bus.host_from_urn(result.get("last_failed_claimant")) if result.get("failure_class") else ""
    if previous:
        # A legacy list may have been sorted, or not updated by an off-mode
        # placer. The last failed claimant is the newest known failure.
        exclusions = [host for host in exclusions if host != previous] + [previous]
    if not exclusions:
        return False
    # A parked infrastructure retry still owns its cooldown; recovery must not
    # make that clock or host quarantine disappear.
    now = time.time()
    job = dict(row)
    for key in ("eligible_hosts", "eligible_kinds", "required_capabilities", "preferred_models", "preferred_providers"):
        job[key] = _json(row[key], [])
    pin = result.get("pinned_hosts")
    if pin:
        job["eligible_hosts"] = pin
    placement_job = placer_bus._job_from_row({**row, "eligible_hosts": job["eligible_hosts"], "failed_hosts": []})
    agents = await repo.list_agents(tx, include_offline=True)
    try:
        async with placer_bus.cp_scope(tx) as cp:
            await placer_bus.ensure_schema(cp)
            caps = await host_caps.read_host_caps(cp)
    except Exception:
        # Unknown health cannot justify removing an exclusion. Cancellation
        # remains visible to the caller's bounded read deadline.
        return False
    matching = set()
    for agent in agents:
        host = str(agent.get("host") or "").lower()
        if not host or host in denylist or agent.get("status") not in ("online", "idle"):
            continue
        if engine_unavailable(agent.get("metadata")):
            continue
        agent["eligible_aliases"] = agent_kind_aliases(agent["kind"], agent.get("runtime"))
        if not job_agent_eligible(job, agent)[0]:
            continue
        state = host_caps.to_host_state(caps.get(host) or host_caps.default_row(host, now=now), now=now)
        state.slots = max(1, state.slots)
        if host_decision(placement_job, state, now).reason == Reason.PLACED:
            matching.add(host)
    if not matching or matching - set(exclusions):
        return False
    times = result.get("failed_host_times") or {}
    if not isinstance(times, dict):
        return False
    try:
        oldest = min(matching, key=lambda h: (float(times.get(h, 0)), exclusions.index(h), h))
    except (ValueError, TypeError):
        return False
    return await repo.expire_failure_exclusion(tx, snapshot=row, host=oldest, now=now)
