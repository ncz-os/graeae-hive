"""Unsatisfiable host pins: the doctor's ``sweep_unclaimable_queued`` as a placer decision with an executor (row 10).

The legacy doctor re-dispatched a queued row no worker could ever claim: a row
pinned to ``eligible_hosts`` that named no host with an online worker agent
(2026-10-28: a build pinned to a host that ran no worker unit sat queued for
hours), unclaimed, not infrastructure-parked, not owner-protected and older
than its stale-queue window. It submitted a replacement with the pin removed.
The disposition engine names the control-plane answer -- ``Triage.PIN_UNSATISFIABLE``
-> ``Action.RELAX_PIN`` (``convert_pin_to_requirement``), owned by the placer --
but nothing produced the triage class and nothing executed the action.

This module is both halves:

* :func:`decision` is the doctor's predicate, pure, over one BUS row and the
  set of hosts with a live worker (:func:`worker_hosts` from the tick's agent
  listing). It refuses, by name, everything the doctor refused (claimed,
  parked, protected, young, unpinned, a pin a live worker host can still
  take) and two things the control plane adds: a row with a ``pin_reason``
  (a hardware pin is the submitter's word, never relaxed automatically) and
  a placer offer (``placement_reason`` ``live:offer:*`` is the control
  plane's own preference, not a submitter pin). Lane B is never touched.
* :func:`convert_pin_to_requirement` is the handler. Instead of minting a
  replacement row it calls the bus's own conversion
  (``POST /v1/admin/cp/pins/convert`` -> :func:`hive.cp.placer_bus.apply_pin_conversion`),
  which writes the requirement the pinned hosts imply beside the pin and
  clears the pin when the fleet proves the hosts interchangeable, on exactly
  this row. A conversion the bus did not apply (a pin naming a host no
  capability row knows) is a refusal with the bus's own status, never a
  guess.

The handler is registered for the ``placer`` loop (whose decide emits the
entry) and for the ``disposition`` loop (so the engine's own
``convert_pin_to_requirement`` answer is executable too). Executable, not
permitted: inert until ``convert_pin_to_requirement`` is on
``HIVE_CP_LIVE_ACTIONS_PLACER`` (or ``HIVE_CP_LIVE_ACTIONS`` for the engine's
entry). ``HIVE_CP_PIN_CONVERSION=0`` turns the stage off.
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Iterable, Mapping
from typing import Any

from hive.cp import bus_client, disposition, live_registry

LOGGER = logging.getLogger(__name__)

LOOP = "placer"
ACT_CONVERT = disposition.Action.RELAX_PIN.value
RULE = disposition.Triage.PIN_UNSATISFIABLE.value
ENV = "HIVE_CP_PIN_CONVERSION"
STALE_QUEUE_ENV = "HIVE_CP_PIN_STALE_QUEUE_SEC"
#: the doctor's ``STALE_QUEUE_SEC``: a queued row younger than this is still the claim path's
STALE_QUEUE_SEC_DEFAULT = 900.0
#: the doctor's ``_WORKER_KINDS``: the agent kinds that claim work
WORKER_KINDS = ("zeroclaw", "codex", "opencode")
STATUSES = frozenset({"queued"})
PIN_WILDCARD = "*"
OFFER_PREFIX = "live:offer:"


def enabled(env: Mapping[str, str] | None = None) -> bool:
    source = os.environ if env is None else env
    return str(source.get(ENV, "1")).strip().lower() not in {"0", "off", "false", "no"}


def stale_queue_sec(env: Mapping[str, str] | None = None) -> float:
    source = os.environ if env is None else env
    try:
        value = float(source.get(STALE_QUEUE_ENV, "") or STALE_QUEUE_SEC_DEFAULT)
    except (TypeError, ValueError):
        return STALE_QUEUE_SEC_DEFAULT
    return value if value >= 0 else STALE_QUEUE_SEC_DEFAULT


def _result(job: Mapping[str, Any]) -> dict[str, Any]:
    result = job.get("result")
    if isinstance(result, str):
        try:
            result = json.loads(result)
        except ValueError:
            return {}
    return dict(result) if isinstance(result, Mapping) else {}


def pinned_hosts(job: Mapping[str, Any]) -> list[str]:
    """The row's ``eligible_hosts`` as lower-cased names (a JSON string or a list; ``[]`` otherwise)."""
    hosts = job.get("eligible_hosts")
    if isinstance(hosts, str):
        try:
            hosts = json.loads(hosts)
        except ValueError:
            return []
    if not isinstance(hosts, (list, tuple)):
        return []
    return [str(h).strip().lower() for h in hosts if str(h or "").strip()]


def worker_hosts(agents: Iterable[Mapping[str, Any]] | None) -> set[str] | None:
    """The hosts with an ONLINE worker agent, or ``None`` when the listing cannot say (the doctor's rule).

    An empty listing is "cannot say", not "no worker anywhere": a failed or
    empty ``GET /v1/agents`` must not make every pinned row unclaimable.
    """
    if not agents:
        return None
    out: set[str] = set()
    for agent in agents:
        if not isinstance(agent, Mapping):
            continue
        if str(agent.get("status") or "").lower() == "offline":
            continue
        if str(agent.get("kind") or "") not in WORKER_KINDS:
            continue
        host = str(agent.get("host") or "").strip().lower().split(".")[0]
        if host:
            out.add(host)
    return out or None


def queued_for(job: Mapping[str, Any], now: float) -> float:
    """Seconds the row has been queued; a missing or unreadable ``started_at`` reads as "just now" (0)."""
    try:
        started = float(job.get("started_at") or now)
    except (TypeError, ValueError):
        return 0.0
    return max(0.0, float(now) - started)


def refusal(
    job: Mapping[str, Any],
    live_hosts: set[str] | None,
    *,
    now: float,
    env: Mapping[str, str] | None = None,
    age_checked: bool = True,
) -> str:
    """Why this row is NOT an unsatisfiable pin, or ``""`` when the doctor would have acted on it.

    ``age_checked=False`` skips the stale-queue window (the handler's re-check
    of a row the decide already found stale).
    """
    if not isinstance(job, Mapping):
        return "no_row"
    if str(job.get("status") or "") not in STATUSES:
        return f"not_queued:{job.get('status') or 'unknown'}"
    if str(job.get("claimed_by") or "").strip():
        return "claimed"
    if _result(job).get("infrastructure_parked"):
        return "infra_parked"
    if disposition.dlq_protected(job):
        return "dlq_protected"
    if disposition._lane_b_row(job) or job.get("lane_b_excluded") is True or bus_client.exclusion_reason(job):
        return bus_client.LANE_B_REASON
    pins = pinned_hosts(job)
    if not pins or set(pins) == {PIN_WILDCARD}:
        return "unpinned"  # unset eligibility is claimable by anyone
    if str(job.get("pin_reason") or "").strip():
        return "pin_reason"  # a reasoned (hardware) pin is the submitter's word
    if str(job.get("placement_reason") or "").startswith(OFFER_PREFIX):
        return "placer_offer"  # the control plane's own preference, not a pin
    if age_checked and queued_for(job, now) < stale_queue_sec(env):
        return "young"
    if live_hosts is None:
        return "workers_unknown"  # the bus could not say which hosts have a worker: never guess
    if set(pins) & live_hosts:
        return "pin_satisfiable"  # a live worker host can still take it
    return ""


def decision(
    job: Mapping[str, Any], live_hosts: set[str] | None, *, now: float, env: Mapping[str, str] | None = None
) -> dict[str, Any] | None:
    """One ``convert_pin_to_requirement`` entry for a queued row no worker can claim, or ``None``."""
    if not enabled(env) or refusal(job, live_hosts, now=now, env=env):
        return None
    pins = pinned_hosts(job)
    job_id = str(job.get("id") or job.get("job_id") or "")
    return {
        "job_id": job_id,
        "rule": RULE,
        "action": ACT_CONVERT,
        "tier": "automatic",
        "inputs": {
            "repo": job.get("repo") or None,
            "kind": job.get("kind") or None,
            "status": job.get("status") or None,
            "eligible_hosts": sorted(set(pins)),
            "worker_hosts": sorted(live_hosts or ()),
            "queued_for_s": queued_for(job, now),
            "reason": (
                f"pinned to {','.join(sorted(set(pins)))}, none of which runs a worker: convert the pin to the "
                "requirement the hosts imply so a capable host can claim it"
            ),
        },
        "outcome": {"evidence": {"eligible_hosts": sorted(set(pins)), "worker_hosts": sorted(live_hosts or ())}},
    }


def entries(bus: Any, *, now: float, env: Mapping[str, str] | None = None) -> list[dict[str, Any]]:
    """The tick's unsatisfiable-pin decisions from the bus snapshot and the agent listing."""
    if not enabled(env):
        return []
    rows = getattr(bus, "rows", None) or []
    reader = getattr(bus, "agents", None)
    live_hosts = worker_hosts(reader() if callable(reader) else None)
    out: list[dict[str, Any]] = []
    for job in rows:
        if not isinstance(job, Mapping):
            continue
        try:
            entry = decision(job, live_hosts, now=now, env=env)
        except Exception as exc:  # noqa: BLE001 - one malformed row never costs the other rows their decision
            LOGGER.warning("pin conversion not decided for %s: %s", job.get("id"), exc)
            continue
        if entry is not None:
            out.append(entry)
    return out


# ---------------------------------------------------------------------------
# the handler
# ---------------------------------------------------------------------------


def _lookup(client: Any, job_id: str) -> Mapping[str, Any] | None:
    rows = getattr(client, "bus_job_rows", None)
    for job in rows or []:
        if isinstance(job, Mapping) and str(job.get("id") or "") == job_id:
            return job
    reader = getattr(client, "list_jobs", None)
    if not callable(reader):
        return None
    found = reader(f"/v1/jobs/{job_id}")
    return found if isinstance(found, Mapping) and str(found.get("id") or "") else None


def convert_pin_to_requirement(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Convert one queued row's unsatisfiable pin through the bus; refuse anything the row no longer proves."""
    if not enabled():
        raise live_registry.Refused("pin_conversion_disabled")
    job = live_registry.bus_row_for(entry, row, lambda job_id: _lookup(client, job_id))
    job_id = str(job.get("id") or "")
    # the static guards re-checked on the live row (the worker set is the decide's: a host that came back
    # between the decision and the call takes the row through the claim path, and the conversion is harmless)
    why = refusal(job, None, now=0.0, age_checked=False)
    if why and why != "workers_unknown":
        raise live_registry.Refused(why)
    report = client.convert_pin(job_id, live_registry.reason_text(entry))
    applied = int(report.get("applied") or 0) if isinstance(report, Mapping) else 0
    if applied < 1:
        rows = report.get("rows") if isinstance(report, Mapping) and isinstance(report.get("rows"), list) else []
        status = next((str(r.get("status") or "") for r in rows if isinstance(r, Mapping)), "")
        skipped = (
            report.get("skipped") if isinstance(report, Mapping) and isinstance(report.get("skipped"), Mapping) else {}
        )
        reason = status or next((name for name, ids in skipped.items() if ids), "") or "not_applied"
        raise live_registry.Refused(f"not_converted:{reason}")
    return dict(report)


live_registry.register(LOOP, ACT_CONVERT, convert_pin_to_requirement)
# the engine's own answer (Triage.PIN_UNSATISFIABLE -> RELAX_PIN, owner placer) is recorded by the disposition
# loop only while a disposition handler exists for it; the same handler makes it executable there
live_registry.register("disposition", ACT_CONVERT, convert_pin_to_requirement)
