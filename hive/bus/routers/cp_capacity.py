"""GET /v1/cp/capacity: the authoritative target the reconciler reads (INBOX 22).

``GET /v1/cp/capacity/<host>`` is the per-host form the fleet-ops reconciler
(gitops/zeroclaw/hive_workers_count.py ``--from-bus``) actually fetches: its
payload is ``{host, target_workers, current_workers, authoritative, reason,
updated_at, ttl_s}`` with ``updated_at`` an ISO-8601 string and ``ttl_s`` the
CP refresh cycle. The list route above answers the same ledger rows under the
dashboard's names; the per-host route translates to the consumer's contract.
"""

from __future__ import annotations

import datetime
import json

from fastapi import APIRouter, HTTPException

from hive.cp.store import cp_connection

router = APIRouter()

SCHEMA_VERSION = 1


def _decision_for(decisions: list[tuple], host: str, decided_at: float | None) -> tuple[dict, bool]:
    """The decision that produced this ledger row, and whether it matched.

    The ledger stores ``capacity_decided_at``; the decision that produced it has
    the same ``created_at`` (the tick's clock). A second decision for the same
    host in a later tick must not repaint an older target's reason, so the match
    is on that stamp first; when a store predates the stamp or the row was
    written by hand, the newest decision at or before it is used and ``matched``
    is false -- the caller can see the difference.
    """
    candidates = []
    for _job_id, action, outcome_json, created_at in decisions:
        if str(action or "") != "set_target_workers":
            continue
        try:
            outcome = json.loads(outcome_json or "{}")
        except (TypeError, ValueError):
            continue
        if not isinstance(outcome, dict) or str(outcome.get("host") or "") != host:
            continue
        candidates.append((float(created_at or 0.0), outcome))
    if not candidates:
        return {}, True  # no decision: the ledger target stands on its own
    stamp = None if decided_at is None else float(decided_at)
    if stamp is not None:
        for created_at, outcome in candidates:
            if abs(created_at - stamp) < 1e-6:
                return _row(outcome), True
    at_or_before = [item for item in candidates if stamp is None or item[0] <= stamp]
    if at_or_before:
        created_at, outcome = max(at_or_before, key=lambda item: item[0])
        return _row(outcome), False
    created_at, outcome = max(candidates, key=lambda item: item[0])
    return _row(outcome), False


def _row(outcome: dict) -> dict:
    return {
        "current": outcome.get("current"),
        "reason": str(outcome.get("reason") or ""),
        "authoritative": bool(outcome.get("authoritative")),
        "mode": str(outcome.get("mode") or ""),
    }


#: The CP refresh cycle the reconciler's freshness check reads (its
#: ``TTL_DEFAULT_SEC`` is the same 900 s, used only when the payload omits
#: the field). A target older than this is stale and the host falls back.
RECONCILER_TTL_S = 900


def _iso(value: float | None) -> str | None:
    """ISO-8601 UTC string for the reconciler's ``_iso_epoch`` (strings only)."""
    if value is None:
        return None
    try:
        stamp = datetime.datetime.fromtimestamp(float(value), tz=datetime.UTC)
    except (OverflowError, OSError, TypeError, ValueError):
        return None
    return stamp.isoformat().replace("+00:00", "Z")


async def _ledger_rows() -> tuple[list[dict], bool]:
    """Every host's joined row (ledger target + newest matching decision)."""
    rows: list[dict] = []
    store_present = False
    async with cp_connection() as conn:
        try:
            cursor = await conn.execute("SELECT host, capacity_target, capacity_decided_at FROM pool_host_ledger")
            ledger = [tuple(row) for row in await cursor.fetchall()]
            store_present = True
        except Exception:  # noqa: BLE001 - no table, no capacity
            ledger = []
        # the slot target the set_slot_target executor applied (DOCTOR-RETIREMENT row 25): additive
        # columns, absent until the executor first wrote one; the reconciler's fields are unchanged
        try:
            from hive.cp import live_pool  # local: the handler registry is the runner's, not the bus's

            slots = await live_pool.read_slot_targets(conn)
        except Exception:  # noqa: BLE001 - no slot columns yet
            slots = {}
        decisions: list[tuple] = []
        stamps = [float(row[2]) for row in ledger if row[2] is not None]
        if ledger and stamps:
            try:
                cursor = await conn.execute(
                    "SELECT job_id, action, outcome_json, created_at FROM decisions "
                    "WHERE action = 'set_target_workers' AND created_at >= ?",
                    (min(stamps) - 1.0,),
                )
                decisions = [tuple(row) for row in await cursor.fetchall()]
            except Exception:  # noqa: BLE001 - the ledger alone is still a valid answer
                decisions = []
    for host, target, decided_at in ledger:
        name = str(host or "")
        if not name:
            continue
        decision, matched = _decision_for(decisions, name, decided_at)
        rows.append(
            {
                "host": name,
                "target": int(target) if target is not None else None,
                "current": decision.get("current"),
                "reason": decision.get("reason") or "",
                "mode": decision.get("mode") or "",
                "authoritative": bool(decision.get("authoritative")),
                "decided_at": float(decided_at) if decided_at is not None else None,
                "matched": matched,
                **{key: value for key, value in (slots.get(name) or {}).items()},
            }
        )
    rows.sort(key=lambda row: row["host"])
    return rows, store_present


@router.get("/v1/cp/capacity")
async def list_cp_capacity():
    """The pool manager's last target per host, with whether it may be applied.

    ``authoritative`` is the decision's own flag: the live pool loop only marks
    a target authoritative for a host in ``HIVE_CP_POOL_LIVE_HOSTS``, so the
    reconciler applies what this endpoint says and nothing else. A store with no
    ledger answers an empty listing (``store_present: false``), never a 500.
    """
    rows, store_present = await _ledger_rows()
    return {"v": SCHEMA_VERSION, "count": len(rows), "store_present": store_present, "rows": rows}


@router.get("/v1/cp/capacity/{host}")
async def get_cp_capacity_host(host: str) -> dict:
    """One host's target in the exact shape the fleet-ops reconciler consumes.

    ``hive_workers_count.resolve_target`` reads ``authoritative`` (only JSON
    true is applied), ``updated_at`` (ISO-8601 string; its ``_iso_epoch`` finds
    an epoch float "unusable"), ``ttl_s`` (freshness window) and
    ``target_workers``. A host with no ledger row is a 404: the reconciler
    treats any transport error as "fall back to the local formula", so an
    honest absence never resizes a host.
    """
    rows, _store_present = await _ledger_rows()
    wanted = (host or "").strip().lower()
    row = next((item for item in rows if item["host"].lower() == wanted), None)
    if row is None:
        raise HTTPException(status_code=404, detail=f"no capacity target for host {wanted!r}")
    out = {
        "host": row["host"],
        "target_workers": row["target"],
        "current_workers": row["current"],
        "authoritative": bool(row["authoritative"]),
        "reason": row["reason"],
        "updated_at": _iso(row["decided_at"]),
        "ttl_s": RECONCILER_TTL_S,
    }
    if "slot_target" in row:
        # the applied slot target beside the reconciler's contract (row 25): additive, never renames a field
        out["slot_target"] = row["slot_target"]
        out["slot_reason"] = row.get("slot_reason") or ""
        out["slot_updated_at"] = _iso(row.get("slot_decided_at"))
    return out
