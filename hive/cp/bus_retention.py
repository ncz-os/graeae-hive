"""The bus job-row retention planner as a control-plane loop (DOCTOR-RETIREMENT.md row 19, 2026-11-11).

The legacy doctor's ``run_retention_sweep`` (``hive/workers/doctor.py`` over the
pure planner in :mod:`hive.workers.retention`) capped the bus's TERMINAL job
rows per class -- ``failed`` 200, ``cancelled`` 500, ``report`` (review /
verify / triage children) 500 -- with a snapshot before every purge and a
per-class invariant after it. With zc-doctor retired nothing runs it: the bus
reaper's own sweep (``hive/bus/app.py``, ``RETAIN_DONE_JOBS_DAYS``) is age-only
(7 days), takes no snapshot, checks no invariant and does purge dead-letter and
lane-B rows once they are old. Measured 2026-11-11: 4,265 ``cancelled`` rows
against the planner's cap of 500.

This module is the move, a ``hive-cp-runner`` loop named ``bus_retention``. It
reuses the doctor's planner VERBATIM (:func:`hive.workers.retention.plan_retention_sweep`
and its protections: dead-letter, lane B, younger than ``RETENTION_MIN_AGE_S``,
referenced by an open row, active statuses, non-triage ``done``), so the two
can never disagree about which row is purgeable. What the loop adds:

* **bounded** -- at most ``HIVE_CP_BUS_RETENTION_MAX_PER_TICK`` ids (default
  50) per decision, and one purge action per decision, inside the loop's own
  hourly budget (a new loop starts ``off`` with a budget of 0);
* **dry-run evidence first** -- the decide step records the plan (ids, per-id
  reasons, per-class totals, the protected counts and the invariant) as a
  decision every tick, so ``/v1/cp/decisions`` shows exactly what a live tick
  would purge before anyone flips the loop live;
* **snapshot before purge** -- the live handler re-reads every candidate,
  re-applies the protections (against a FRESH open-row listing, not the plan's),
  writes the JSONL snapshot (``HIVE_RETENTION_DIR``, default
  ``~/.hive/retention``) and refuses the purge when the snapshot fails;
* **one purge contract** -- the ids go to ``/v1/jobs/purge`` through
  :mod:`hive.cp.gates` (intent ``retention_purge``: explicit ids, terminal
  statuses only; the route itself refuses active rows), and the removed count
  is the route's own;
* **invariant** -- after the purge the terminal listing is read again and
  re-planned: the response says whether any class is still over its cap with
  an eligible row left (``remaining_over_cap``), alongside the doctor's
  plan-level invariant.

Switches: the loop's ``loop_control`` mode is the control (``off`` / ``dry_run``
/ ``live``, plus its hourly budget); ``HIVE_CP_BUS_RETENTION=off`` silences the
decide step and ``=dry_run`` refuses every live purge (the env only
restricts); live actions need ``HIVE_CP_LIVE_ACTIONS_BUS_RETENTION=purge_terminal_rows``.
The doctor's ``RETENTION_*`` knobs (caps, TTLs, min age) are read unchanged.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import time
from collections.abc import Mapping, Sequence
from typing import Any, Protocol

from hive.cp import bus_client, gates, live_registry
from hive.workers import retention

LOGGER = logging.getLogger("hive.cp.bus_retention")

LOOP = "bus_retention"
ACT_PURGE = "purge_terminal_rows"
RULE_PLAN = "bus_retention:plan"
RULE_SUMMARY = "bus_retention:summary"
#: The observation action (a NON_ACTION: recorded, never budgeted).
ACTION_EXPLAINED = "decided"

MODE_ENV = "HIVE_CP_BUS_RETENTION"
MAX_PER_TICK_ENV = "HIVE_CP_BUS_RETENTION_MAX_PER_TICK"
DEFAULT_MAX_PER_TICK = 50
#: The bus's own listing cap (the route clamps ``limit`` to it).
LISTING_LIMIT = 1000
PURGE_REASON = "cp-bus-retention"

#: Statuses the plan reads: the terminal ones it may purge from, and the OPEN
#: ones whose ``depends_on`` / ``parent_job_id`` protect the rows they name.
TERMINAL_STATUSES: tuple[str, ...] = (*retention.DEAD_STATUSES, "done")
OPEN_STATUSES: tuple[str, ...] = tuple(sorted(retention.PROTECTED_ACTIVE_STATUSES))


def forced_mode(environ: Mapping[str, str] | None = None) -> str | None:
    """``HIVE_CP_BUS_RETENTION`` as ``off`` / ``dry_run`` / ``live``, or ``None``; it only ever restricts."""
    raw = str((os.environ if environ is None else environ).get(MODE_ENV) or "").strip().lower()
    return raw if raw in {"off", "dry_run", "live"} else None


def max_per_tick(environ: Mapping[str, str] | None = None) -> int:
    """The per-decision id cap; unset is the default, junk or negative is 0 (purge nothing)."""
    raw = str((os.environ if environ is None else environ).get(MAX_PER_TICK_ENV) or "").strip()
    if not raw:
        return DEFAULT_MAX_PER_TICK
    try:
        return max(int(raw), 0)
    except ValueError:
        return 0


class IncompleteListing(RuntimeError):
    """A listing failed, or an OPEN listing was truncated: a hidden open row could hide a reference."""


def read_rows(get: Any) -> list[dict[str, Any]]:
    """Every row the plan may look at, through ``get(path)`` (a bus GET; ``None`` for a 404).

    The doctor's fetch (``_fetch_retention_rows``), moved: the terminal statuses
    and ``done`` at the bus's cap, and the open statuses, which must not be
    truncated -- a missing open row could hide the reference that protects a
    terminal one, so the sweep must not run on that picture.
    """
    rows: list[dict[str, Any]] = []
    for status in (*TERMINAL_STATUSES, *OPEN_STATUSES):
        try:
            payload = get(f"/v1/jobs?status={status}&limit={LISTING_LIMIT}")
        except Exception as exc:  # noqa: BLE001 - any failed read stops the plan
            raise IncompleteListing(f"listing {status} failed: {type(exc).__name__}: {exc}") from exc
        if not isinstance(payload, Mapping) or not isinstance(payload.get("jobs"), list):
            raise IncompleteListing(f"listing {status} unreadable")
        jobs = [dict(job) for job in payload["jobs"] if isinstance(job, Mapping)]
        total = payload.get("total")
        if status in OPEN_STATUSES and isinstance(total, int) and total > len(jobs):
            raise IncompleteListing(f"listing {status} truncated ({len(jobs)} of {total})")
        rows.extend(jobs)
    return rows


def plan(rows: Sequence[Mapping[str, Any]], *, now: float, settings: Mapping[str, float] | None = None) -> dict:
    """The doctor's planner over ``rows`` with the ``RETENTION_*`` settings (pure)."""
    knobs = dict(retention.parse_env_settings() if settings is None else settings)
    return retention.plan_retention_sweep([dict(r) for r in rows], now=now, **knobs)


def plan_invariant(classes: Mapping[str, Mapping[str, Any]]) -> bool:
    """The doctor's per-class invariant: a class ends at its cap, or every eligible row was planned."""
    return all(
        int(c.get("over_cap_after", 0) or 0) == 0 or int(c.get("purge", 0) or 0) >= int(c.get("eligible", 0) or 0)
        for c in classes.values()
    )


def remaining_over_cap(plan_out: Mapping[str, Any]) -> int:
    """Eligible rows a plan would still remove to bring a class down to its cap (0 == invariant holds)."""
    return sum(1 for reason in (plan_out.get("reasons") or {}).values() if str(reason).startswith("cap-"))


def _batch_key(ids: Sequence[str]) -> str:
    digest = hashlib.sha256(json.dumps(sorted(ids)).encode()).hexdigest()[:16]
    return f"{LOOP}:{digest}"


async def decide(
    conn: Any,
    rows: Sequence[Mapping[str, Any]],
    *,
    now: float,
    get: Any = None,
    **_kwargs: Any,
) -> tuple[list[dict], str | None]:
    """One retention plan: ``(entries, skip_reason)``; never writes to the bus.

    ``get`` is the runner's bus GET (the tick's newest-500 window cannot carry
    the terminal backlog). Without it there is nothing to plan. The entries are
    one ``purge_terminal_rows`` action carrying at most ``max_per_tick()`` ids
    (keyed by a digest of the batch, so a changed plan is a new decision) and
    one summary observation carrying the whole plan's accounting.
    """
    del conn, rows
    forced = forced_mode()
    if forced == "off":
        return [], f"kill switch {MODE_ENV}=off: the {LOOP} loop is silent"
    if get is None:
        return [], "no bus listing reader: the retention plan needs the bus's own status filter"
    try:
        listing = read_rows(get)
    except IncompleteListing as exc:
        return [], f"incomplete listing: {exc}"
    settings = retention.parse_env_settings()
    out = plan(listing, now=now, settings=settings)
    cap = max_per_tick()
    batch = list(out["purge_ids"])[:cap]
    counts: dict[str, int] = {}
    for reason in out["reasons"].values():
        counts[reason] = counts.get(reason, 0) + 1
    summary = {
        "scanned": len(listing),
        "planned": len(out["purge_ids"]),
        "batch": len(batch),
        "max_per_tick": cap,
        "counts_by_reason": counts,
        "classes": out["classes"],
        "protected": out["protected"],
        "plan_invariant": plan_invariant(out["classes"]),
        "settings": settings,
        "kill_switch": forced,
    }
    entries: list[dict] = [
        {
            "job_id": None,
            "rule": RULE_SUMMARY,
            "action": ACTION_EXPLAINED,
            "tier": "automatic",
            "inputs": {"scanned": summary["scanned"], "planned": summary["planned"], "batch": summary["batch"]},
            "outcome": summary,
        }
    ]
    if batch:
        entries.append(
            {
                "job_id": _batch_key(batch),
                "rule": RULE_PLAN,
                "action": ACT_PURGE,
                "tier": "automatic",
                "inputs": {
                    "purge_ids": batch,
                    "reasons": {job_id: out["reasons"][job_id] for job_id in batch},
                    "planned_total": len(out["purge_ids"]),
                    "settings": settings,
                },
                "outcome": {"evidence": {"classes": out["classes"], "protected": out["protected"]}},
            }
        )
    return entries, None


# ---------------------------------------------------------------------------
# Live: re-read, snapshot, purge, recount.
# ---------------------------------------------------------------------------


class RetentionClient(Protocol):
    """What the live purge needs from the bus: the read seam and the explicit-id purge.

    Narrower than :class:`hive.cp.bus_client.BusClient` on purpose: only this
    loop purges terminal rows by id, so the general protocol does not grow a
    member every other loop's fake would have to carry.
    """

    def list_jobs(self, path: str) -> Mapping[str, Any]: ...

    def purge_jobs(self, job_ids: Sequence[str], reason: str) -> Mapping[str, Any]: ...


def _client_get(client: Any) -> Any:
    """A ``get(path)`` over the live client's read seam (``None`` for a 404)."""

    def get(path: str) -> Any:
        try:
            return client.list_jobs(path)
        except bus_client.BusCallError as exc:
            if exc.status == 404:
                return None
            raise

    return get


def purge_terminal_rows(client: RetentionClient, entry: Mapping[str, Any], row: Mapping[str, Any]) -> dict[str, Any]:
    """Purge one planned batch: re-read every id, snapshot, purge by explicit id, recount.

    Refusals (``live_registry.Refused``: nothing deleted, no budget spent): the
    env kill switch, a malformed decision, an incomplete open-row listing, and a
    snapshot that could not be written. A purge call that fails raises, so the
    executor records a failed attempt.
    """
    del row
    forced = forced_mode()
    if forced is not None and forced != "live":
        raise live_registry.Refused(f"kill_switch:{forced}")
    inputs = entry.get("inputs") if isinstance(entry, Mapping) and isinstance(entry.get("inputs"), Mapping) else None
    ids = [str(i) for i in (inputs or {}).get("purge_ids") or () if str(i or "").strip()]
    if inputs is None or not ids:
        raise live_registry.Refused("retention_malformed_decision")
    ids = ids[: max_per_tick()]
    if not ids:
        raise live_registry.Refused("retention_cap_zero")
    get = _client_get(client)
    settings = retention.parse_env_settings()
    stamp = time.time()
    # the open rows NOW, not the plan's: a dependent queued since the plan protects its parent
    open_rows: list[dict[str, Any]] = []
    for status in OPEN_STATUSES:
        payload = get(f"/v1/jobs?status={status}&limit={LISTING_LIMIT}")
        if not isinstance(payload, Mapping) or not isinstance(payload.get("jobs"), list):
            raise live_registry.Refused("retention_incomplete_listing")
        jobs = [dict(j) for j in payload["jobs"] if isinstance(j, Mapping)]
        total = payload.get("total")
        if isinstance(total, int) and total > len(jobs):
            raise live_registry.Refused("retention_incomplete_listing")
        open_rows.extend(jobs)
    referenced = retention.open_references(open_rows)
    keep: list[str] = []
    snapshot: list[dict[str, Any]] = []
    rechecked: dict[str, int] = {}
    reasons = inputs.get("reasons") if isinstance(inputs.get("reasons"), Mapping) else {}
    for job_id in ids:
        current = get(f"/v1/jobs/{job_id}")
        if not isinstance(current, Mapping) or not current:
            rechecked["gone"] = rechecked.get("gone", 0) + 1
            continue
        why = retention.protection_reason(dict(current), now=stamp, min_age=settings["min_age"], referenced=referenced)
        if why is not None:
            rechecked[why] = rechecked.get(why, 0) + 1
            continue
        keep.append(job_id)
        snapshot.append(retention._snapshot_entry(dict(current), str(reasons.get(job_id) or "planned"), stamp))
    evidence: dict[str, Any] = {
        "requested": len(ids),
        "rechecked_protected": rechecked,
        "to_purge": len(keep),
        "snapshot_file": None,
    }
    if not keep:
        return {"removed": 0, "evidence": evidence}
    try:
        path = retention.write_retention_snapshot(retention.default_snapshot_dir(), snapshot, ts=stamp)
    except Exception as exc:  # noqa: BLE001 - no snapshot, no purge
        LOGGER.error(
            "retention snapshot failed (%s: %s); purge refused for %d rows", type(exc).__name__, exc, len(keep)
        )
        raise live_registry.Refused("retention_snapshot_failed") from exc
    if path is None:
        raise live_registry.Refused("retention_snapshot_failed")
    evidence["snapshot_file"] = str(path)
    response = client.purge_jobs(keep, PURGE_REASON)
    result = gates.purge_result("retention_purge", response, keep)
    evidence.update(result)
    # the invariant on the LIVE bus after the purge (read-only): re-plan the recount
    try:
        after = plan(read_rows(get), now=time.time(), settings=settings)
        evidence["remaining_over_cap"] = remaining_over_cap(after)
        evidence["invariant_satisfied"] = evidence["remaining_over_cap"] == 0
        evidence["plan_invariant"] = plan_invariant(after["classes"])
        evidence["classes_after"] = after["classes"]
    except IncompleteListing as exc:
        evidence["invariant_satisfied"] = None
        evidence["recount_error"] = str(exc)
    LOGGER.info(
        "bus retention: purged %s of %d (rechecked %s) snapshot=%s remaining_over_cap=%s",
        result.get("removed"),
        len(ids),
        rechecked,
        evidence["snapshot_file"],
        evidence.get("remaining_over_cap"),
    )
    return {"removed": result.get("removed", 0), "evidence": evidence}


live_registry.register(LOOP, ACT_PURGE, purge_terminal_rows)
