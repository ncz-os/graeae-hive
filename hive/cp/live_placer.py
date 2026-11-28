"""Live placer: perform an ``offer`` (2026-11-05, INBOX item 23 / TASK C).

The placer loop runs a scheduler over the bus's queued rows and the host rows
and emits one ``offer`` per job and host. Until this module existed every offer
was an observation. This is the handler that executes one when the loop is
live.

An offer is a host PREFERENCE, not a pin: ``POST /v1/admin/jobs/offer`` writes
the job's ``eligible_hosts`` (the list the claim path filters on) and records
the offer on the bus event log. The bus re-checks the guards it can see -- the
job is still ``queued``, it is not pinned, the host is a known worker, a
``pool-*`` host only for a job that asks for ``hard:pool:light``, and never a
host the job already failed on -- so a handler bug cannot offer a job to a
machine it must not run on.

The handler refuses without a call for a lane-B row, an entry with no host, and
a host the decision itself recorded as draining or quarantined (the placer
reads the host ledger before it schedules, so this is the race window between
the decision and the call, not the normal path).
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from hive.cp import bus_client, live_registry

LOOP = "placer"
ACT_OFFER = "offer"


def _offered_host(entry: Mapping[str, Any]) -> str:
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    return str(inputs.get("host") or "").strip()


def _host_state(entry: Mapping[str, Any]) -> Mapping[str, Any]:
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    state = inputs.get("host_state")
    return state if isinstance(state, Mapping) else {}


async def offer(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Ask the bus to prefer ``entry``'s host for ``entry``'s job.

    Refused without a call: a lane-B row; no host; a draining host; a host whose
    quarantine window the decision recorded as still open. The job's own
    eligibility (status, pin, known worker, pool rule, failed hosts) is the
    bus's check -- it is the only side that can see the job row atomically.
    """
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    if isinstance(row, Mapping) and row.get("lane_b_excluded"):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    excluded = bus_client.exclusion_reason(row or {})
    if excluded:
        raise live_registry.Refused(excluded)
    # A job with no hard requirement may run on ANY host: an offer would only pin it to one
    # machine (eligible_hosts is what the claim path filters on), so a queued review sat behind a
    # full ARGOS while every other host idled (2026-11-06).  Leave it unpinned for any worker.
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    requirement = inputs.get("requirement") if isinstance(inputs.get("requirement"), Mapping) else None
    if requirement is not None and not any(value for value in requirement.values()):
        raise live_registry.Refused("unconstrained_any_host_may_claim")
    host = _offered_host(entry)
    if not host:
        raise live_registry.Refused("no_host")
    state = _host_state(entry)
    if state.get("draining") is True:
        raise live_registry.Refused("host_draining")
    try:
        quarantined_until = float(state.get("quarantined_until") or 0.0)
    except (TypeError, ValueError):
        quarantined_until = 0.0
    offered_at = float((entry.get("outcome") or {}).get("offered_at") or 0.0)
    if quarantined_until and offered_at and quarantined_until > offered_at:
        raise live_registry.Refused("host_quarantined")
    try:
        return client.offer(job_id, [host], live_registry.reason_text(entry))
    except bus_client.BusCallError as exc:
        detail = str(getattr(exc, "detail", "") or "").strip()
        if detail in ("not_offerable", "pinned") or detail.startswith(("unknown_host", "ineligible_host", "failed_host")):
            raise live_registry.Refused(detail) from exc
        if getattr(exc, "status", None) is None:
            for marker in ("not_offerable", "pinned", "unknown_host", "ineligible_host", "failed_host"):
                if marker in str(exc):
                    raise live_registry.Refused(marker) from exc
        raise


live_registry.register(LOOP, ACT_OFFER, offer)
