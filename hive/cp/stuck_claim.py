"""Stuck-claim / lease remediation (06:07Z program, port 2).

A claimed job whose host is quarantined or draining is a STUCK CLAIM: the host
keeps heartbeating, so the lease renews, while the job can never run there.
Neither lease expiry (the bus reaper never sees the claim orphaned) nor a
failure PATCH (there was no attempt) frees the row -- it sits in ``running``
until a person notices. The doctor released such claims by hand
(``doctor._release_job``); the remediation now runs in the control plane:

* the placer decide (:func:`hive.cp.runner._claimed_requeues`) names the class
  ``claimed_host_unavailable`` and the executable action ``requeue_elsewhere``;
* the release rides the shared :func:`hive.cp.live_registry.requeue_elsewhere`
  executor -- the bus admin requeue accepts any non-done row and archives its
  result, recording the stranded host;
* it is not a retry: the claim never completed an attempt, so the release may
  override an exhausted retry budget (``override_max_retries``), audited by the
  bus as a requeue override. The override fields ride the shared executor from
  the decide's inputs (no loop check there): this release and the placer's
  ``claimed_host_unavailable`` requeue are the two blessed producers (review
  2026-11-10);
* the lane-B gate in :mod:`hive.cp.live_executor` refuses the owner's lane
  before any handler runs, so a lane-B row is never touched.

Kill switch: the action stays out of ``HIVE_CP_LIVE_ACTIONS_PLACER`` (the loop's
live actions are an allow-list) until the orchestrator adds it. The doctor's
release keeps only a thin wrapper over :func:`release_job`.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any


def release_kinds(
    eligible: Sequence[str] | None,
    *,
    releasable: frozenset[str] | set[str],
    default: Sequence[str],
) -> list[str]:
    """The ``eligible_kinds`` a released job may carry: real worker kinds only.

    An LLM-supplied job kind (``"fix:hive-one"``) or ``doctor`` would leave the
    job queued with nothing able to claim it -- or re-claimed by the doctor pool
    in a loop -- so anything outside ``releasable`` is dropped and an unusable
    result falls back to ``default``.
    """
    kinds = [k for k in eligible if k in releasable] if eligible and isinstance(eligible, list) else []
    return kinds or list(default)


def release_job(
    job_id: str,
    release_eligible_kinds: list | None,
    *,
    http: Callable[..., tuple[int, Any]],
    urn: str,
    dry_run: bool,
    releasable: frozenset[str] | set[str],
    default: Sequence[str],
) -> tuple[str, bool]:
    """Release ``job_id`` to the queue. Returns (summary, bus_accepted).

    The boolean is the AUTHORITY: a caller holding the job skips its terminal
    PATCH only when the bus actually accepted the requeue. A rejected step 1
    (e.g. 404: the job is gone or already terminal) reports False so the caller
    still terminates the job instead of leaving it in ``running`` until its
    claim lease expires.
    """
    new_kinds = release_kinds(release_eligible_kinds, releasable=releasable, default=default)
    if dry_run:
        return f"DRY_RUN: would release {job_id[:12]} with eligible_kinds={new_kinds}", True
    # Bus contract: eligible_kinds can only be updated on queued/offered jobs.
    # The job is 'running' (patched on claim), so release in TWO steps:
    # (1) status running -> queued (clears claimed_by), (2) PATCH eligible_kinds
    # on the now-queued job.
    code1, resp1 = http("PATCH", f"/v1/jobs/{job_id}", {"status": "queued", "claimed_by": urn})
    if code1 not in (200, 201, 204):
        return f"release step 1 FAILED code={code1} resp={str(resp1)[:200]}", False
    code2, resp2 = http("PATCH", f"/v1/jobs/{job_id}", {"status": "queued", "eligible_kinds": new_kinds})
    if code2 in (200, 201, 204):
        return f"released {job_id[:12]} → queued, eligible_kinds={new_kinds}", True
    # Step 1 already succeeded so the job IS released; the kind retag just failed.
    return (f"released {job_id[:12]} → queued (eligible_kinds retag failed code={code2} resp={str(resp2)[:200]})"), True
