"""Live pool manager: re-offer a job whose host is gone (2026-11-11); write the slot target the fleet reads.

The pool manager (:mod:`hive.cp.pool`) had no executor at all. Most of what it
decides is applied without one (:data:`hive.cp.action_coverage.APPLIED_IN_TICK`:
the capacity target the reconciler pulls, the quarantine the placer reads, the
advisory route figures). ``reoffer`` is the one decision that needs a
bus call: a claimed job whose host stopped heartbeating (or a temporary host
past its drain time) is put back in the queue so another host can take it.

The handler is the placer's stuck-claim release (``live_registry.requeue_elsewhere``
semantics) with the pool's own guards, all checked on the entry and the row
before any call:

* lane B is never touched;
* the decision must name a job and the host it left;
* a ``heartbeat_lost`` decision must carry a REAL heartbeat that went stale
  (``inputs.last_heartbeat > 0``): an unknown heartbeat is not a lost one. In
  production every one of 237 reoffers in 24 h named ``studio`` with
  ``last_heartbeat: 0`` -- live seat reviews run by orchestrator sessions, which
  have no worker heartbeat (fixed in :func:`hive.cp.pool.heartbeat_lost` too;
  this guard is the second wall);
* the row must still be claimed or running, by that host when the row names
  one: a row that moved since the decision is refused (``row_moved``), so a
  retry is idempotent.

The requeue overrides the retry budget the way the placer's stuck-claim
release does: a lost claim never completed an attempt. The executor's gates
(allow-list ``HIVE_CP_LIVE_ACTIONS_POOL_MANAGER``, tier, cooldown, hourly
budget) apply on top; nothing runs until ``reoffer`` is on that list.

``set_slot_target`` (DOCTOR-RETIREMENT row 25, 2026-11-11) is the second
executor. The pool's slot pass (:func:`hive.cp.pool.slot_target`: hard zeros
for a controller, a running build, a lost heartbeat, a draining host, a full
disk; then disk / RAM / load shedding on the static ceiling) was a dashboard
figure: the manager kept its last target in memory, so a live tick re-emitted
every host's target every tick and nothing the fleet reads ever carried it.
The handler writes the target into ``pool_host_ledger`` -- the table
``GET /v1/cp/capacity`` and ``GET /v1/cp/capacity/<host>`` serve to the
fleet-ops reconciler -- as the additive columns ``slot_target``,
``slot_reason`` and ``slot_decided_at``; ``target_workers`` stays the
capacity target (``set_target_workers``), so nothing the reconciler applies
changes until it chooses to read the slot columns. The decide reads the
written target back (:meth:`hive.cp.pool.PoolManager.restore_ledger`), so the
same target twice is no decision; a handler that still meets the same
target+reason in the ledger refuses ``unchanged`` (recorded, no budget spent).
Inert until ``set_slot_target`` is on ``HIVE_CP_LIVE_ACTIONS_POOL_MANAGER``.
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from hive.cp import bus_client, live_registry
from hive.cp.store import cp_connection

LOOP = "pool_manager"
ACT_REOFFER = "reoffer"
ACT_SLOT_TARGET = "set_slot_target"
#: the bus statuses a re-offer may move back to the queue (a queued, offered or
#: terminal row is not the pool's to touch)
REOFFER_STATUSES = frozenset({"claimed", "running"})
#: the additive ``pool_host_ledger`` columns the slot executor owns
SLOT_COLUMNS = (
    ("slot_target", "INTEGER"),
    ("slot_reason", "TEXT"),
    ("slot_decided_at", "REAL"),
)


def _inputs(entry: Mapping[str, Any]) -> Mapping[str, Any]:
    inputs = entry.get("inputs")
    return inputs if isinstance(inputs, Mapping) else {}


def _row_host(row: Mapping[str, Any]) -> str:
    """The host the row says holds it, or ``""`` (the runner's one rule for that)."""
    from hive.cp.runner import claimed_host  # local: the runner imports the registry

    return claimed_host(row).strip().lower()


def reoffer(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Requeue one claimed job off a host that is gone; refuse anything the decision cannot prove."""
    row = row if isinstance(row, Mapping) else {}
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    if row.get("lane_b_excluded") or bus_client.exclusion_reason(row):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    inputs = _inputs(entry)
    host = str(inputs.get("host") or "").strip().lower()
    if not host:
        raise live_registry.Refused("no_host")
    rule = str(entry.get("rule") or "")
    if rule == "heartbeat_lost":
        try:
            heartbeat = float(inputs.get("last_heartbeat") or 0.0)
        except (TypeError, ValueError):
            heartbeat = 0.0
        if heartbeat <= 0.0:
            raise live_registry.Refused("heartbeat_unknown")
    status = str(row.get("status") or "").strip()
    if status not in REOFFER_STATUSES:
        raise live_registry.Refused(f"not_claimed:{status or 'unknown'}")
    holder = _row_host(row)
    if holder and holder != host:
        raise live_registry.Refused("row_moved")
    reason = live_registry.reason_text(entry)
    return client.requeue(
        job_id,
        reason,
        failed_hosts=[host],
        override_max_retries=True,
        override_reason=f"pool reoffer: {rule or 'host gone'} on {host}; the claim never completed an attempt"[:200],
    )


live_registry.register(LOOP, ACT_REOFFER, reoffer)


# ---------------------------------------------------------------------------
# the slot target the fleet reads (row 25)
# ---------------------------------------------------------------------------


async def ensure_slot_columns(conn: Any) -> None:
    """Add the slot columns to ``pool_host_ledger`` (additive, idempotent; the table itself included)."""
    from hive.cp.runner import POOL_LEDGER_DDL  # local: the runner imports the registry

    await conn.execute(POOL_LEDGER_DDL)
    for name, kind in SLOT_COLUMNS:
        try:
            await conn.execute(f"ALTER TABLE pool_host_ledger ADD COLUMN {name} {kind}")
        except Exception as exc:  # noqa: BLE001 - the column exists: every backend's own spelling of it
            if "duplicate" not in str(exc).lower() and "exists" not in str(exc).lower():
                raise


async def read_slot_targets(conn: Any) -> dict[str, dict[str, Any]]:
    """``{host: {slot_target, slot_reason, slot_decided_at}}`` from the ledger; ``{}`` without the columns."""
    try:
        cursor = await conn.execute("SELECT host, slot_target, slot_reason, slot_decided_at FROM pool_host_ledger")
        rows = cursor.fetchall()
        if hasattr(rows, "__await__"):
            rows = await rows
    except Exception:  # noqa: BLE001 - no table or no slot columns yet: nothing applied
        return {}
    out: dict[str, dict[str, Any]] = {}
    for host, target, reason, decided in rows or []:
        if not host:
            continue
        out[str(host)] = {
            "slot_target": int(target) if target is not None else None,
            "slot_reason": str(reason or ""),
            "slot_decided_at": float(decided) if decided is not None else None,
        }
    return out


async def write_slot_target(conn: Any, host: str, target: int, reason: str, *, now: float) -> bool:
    """Write one host's slot target; ``False`` (no write) when the ledger already holds target and reason."""
    await ensure_slot_columns(conn)
    current = (await read_slot_targets(conn)).get(host)
    if current and current["slot_target"] == int(target) and current["slot_reason"] == str(reason or ""):
        return False
    await conn.execute(
        "INSERT INTO pool_host_ledger (host, slot_target, slot_reason, slot_decided_at, updated_at) "
        "VALUES (?, ?, ?, ?, ?) ON CONFLICT(host) DO UPDATE SET slot_target=excluded.slot_target, "
        "slot_reason=excluded.slot_reason, slot_decided_at=excluded.slot_decided_at, updated_at=excluded.updated_at",
        (str(host), int(target), str(reason or ""), float(now), float(now)),
    )
    await conn.commit()
    return True


def _slot_entry(entry: Mapping[str, Any], row: Mapping[str, Any]) -> tuple[str, int, str]:
    row = row if isinstance(row, Mapping) else {}
    if row.get("lane_b_excluded") or bus_client.exclusion_reason(row):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    inputs = _inputs(entry)
    host = str(inputs.get("host") or "").strip().lower()
    if not host:
        raise live_registry.Refused("no_host")
    outcome = entry.get("outcome") if isinstance(entry.get("outcome"), Mapping) else {}
    target = outcome.get("slots_target")
    if isinstance(target, bool) or not isinstance(target, int) or target < 0:
        raise live_registry.Refused("no_target")
    reason = str(outcome.get("reason") or "").strip()
    if not reason:
        raise live_registry.Refused("no_reason")
    return host, target, reason


async def set_slot_target(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Write the decided slot target into the ledger the fleet reads; refuse an unchanged one."""
    del client  # the ledger is the control plane's own store, not a bus call
    host, target, reason = _slot_entry(entry, row)
    now = time.time()
    async with cp_connection() as conn:
        written = await write_slot_target(conn, host, target, reason, now=now)
    if not written:
        raise live_registry.Refused("unchanged")
    return {"host": host, "slot_target": target, "slot_reason": reason, "slot_decided_at": now, "applied": True}


live_registry.register(LOOP, ACT_SLOT_TARGET, set_slot_target)
