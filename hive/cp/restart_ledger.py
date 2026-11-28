"""The restart ledger: every attempted unit restart, durable before the effect.

DOCTOR-RETIREMENT.md row 32 (the doctor's restart allowlist, approvals and
rate caps, ported to the deployer, 2026-11-11). The legacy doctor kept a
durable SSH-action log (``MAX_SSH_PER_HOUR``, ``MIN_HOST_COOLDOWN``) and
consumed a single-use scoped grant before every restart. This table is the
control plane's copy of both:

* a row is RESERVED (``phase='reserved'``) and committed before the restart
  port is called, so a process that dies mid-restart still spent its budget
  (the doctor's "reserve before the effect" rule);
* the row is then settled to ``done`` or ``failed``; a reservation abandoned
  before the effect (the pre-restart notice could not be posted) is
  ``aborted`` and is the only phase the caps do not count;
* the approval a restart consumed is recorded on its row (``approval_at``),
  so the same approval can never authorise a second restart.

Pure SQL over the control-plane store (``hive.cp.store.cp_connection``); every
function takes the connection, so tests drive it on an in-memory database.
"""

from __future__ import annotations

import uuid
from typing import Any

#: Phases a ledger row moves through.
PHASE_RESERVED = "reserved"
PHASE_DONE = "done"
PHASE_FAILED = "failed"
PHASE_ABORTED = "aborted"
#: Phases that count as an ATTEMPT (the effect may have happened).
ATTEMPT_PHASES = (PHASE_RESERVED, PHASE_DONE, PHASE_FAILED)

DDL = """
CREATE TABLE IF NOT EXISTS cp_restart_ledger (
  id TEXT PRIMARY KEY,
  restart_key TEXT NOT NULL,
  host TEXT NOT NULL,
  service TEXT NOT NULL,
  approved_by TEXT,
  approval_at REAL,
  phase TEXT NOT NULL,
  detail TEXT,
  at REAL NOT NULL,
  updated_at REAL
);
CREATE INDEX IF NOT EXISTS idx_cp_restart_ledger_at ON cp_restart_ledger(at);
CREATE INDEX IF NOT EXISTS idx_cp_restart_ledger_key_at ON cp_restart_ledger(restart_key, at)
"""


async def ensure_schema(conn: Any) -> None:
    """Create the ledger if the store has not been migrated (idempotent)."""
    for statement in DDL.split(";"):
        if statement.strip():
            await conn.execute(statement)


async def _rows(conn: Any, sql: str, params: tuple) -> list[tuple]:
    cursor = await conn.execute(sql, params)
    rows = cursor.fetchall()
    if hasattr(rows, "__await__"):
        rows = await rows
    return [tuple(row) for row in rows or ()]


def _attempt_filter() -> str:
    return "phase IN ({})".format(",".join("?" for _ in ATTEMPT_PHASES))


async def attempts_since(conn: Any, since: float) -> int:
    """Restarts attempted (fleet-wide) at or after ``since``."""
    rows = await _rows(
        conn,
        f"SELECT COUNT(*) FROM cp_restart_ledger WHERE at >= ? AND {_attempt_filter()}",
        (float(since), *ATTEMPT_PHASES),
    )
    return int(rows[0][0] or 0) if rows else 0


async def last_attempt_on_host(conn: Any, host: str) -> float | None:
    """When a restart was last attempted on ``host`` (any unit), or ``None``."""
    rows = await _rows(
        conn,
        f"SELECT MAX(at) FROM cp_restart_ledger WHERE host = ? AND {_attempt_filter()}",
        (str(host), *ATTEMPT_PHASES),
    )
    value = rows[0][0] if rows else None
    return None if value is None else float(value)


async def approval_spent(conn: Any, restart_key: str, approval_at: float) -> bool:
    """Whether a restart already consumed the approval issued at ``approval_at`` for this key.

    An approval row is re-written (``ON CONFLICT DO UPDATE``) when the operator
    approves again, which moves its ``approved_at``; so "spent" is "an attempt
    of this key recorded at or after the approval was issued".
    """
    rows = await _rows(
        conn,
        f"SELECT COUNT(*) FROM cp_restart_ledger WHERE restart_key = ? AND at >= ? AND {_attempt_filter()}",
        (str(restart_key), float(approval_at), *ATTEMPT_PHASES),
    )
    return bool(rows and int(rows[0][0] or 0) > 0)


async def reserve(
    conn: Any,
    *,
    restart_key: str,
    host: str,
    service: str,
    approved_by: str,
    approval_at: float,
    now: float,
) -> str:
    """Write a ``reserved`` row and COMMIT it; return its id."""
    await ensure_schema(conn)
    ident = str(uuid.uuid4())
    await conn.execute(
        "INSERT INTO cp_restart_ledger (id, restart_key, host, service, approved_by, approval_at, phase, "
        "detail, at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            ident,
            str(restart_key),
            str(host),
            str(service),
            str(approved_by or ""),
            float(approval_at),
            PHASE_RESERVED,
            "",
            float(now),
            float(now),
        ),
    )
    await conn.commit()
    return ident


async def settle(conn: Any, ident: str, *, phase: str, detail: str = "", now: float) -> None:
    """Move one reserved row to its final phase and commit."""
    if phase not in (PHASE_DONE, PHASE_FAILED, PHASE_ABORTED):
        raise ValueError(f"unknown ledger phase {phase!r}")
    await conn.execute(
        "UPDATE cp_restart_ledger SET phase = ?, detail = ?, updated_at = ? WHERE id = ?",
        (phase, str(detail or "")[:500], float(now), str(ident)),
    )
    await conn.commit()
