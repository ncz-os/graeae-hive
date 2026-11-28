"""INBOX 34: pool_manager live must not kill the tick.

Live 2026-11-05 20:35Z: with loop_control.pool_manager=live (no executor for
that loop by design), every tick logged "live not enabled; running as dry_run"
and then `OperationalError: cannot start a transaction within a transaction`;
all loops stopped for ~3 minutes.

Cause: the pool manager's decider writes its ledgers on the tick's connection
(quarantine mirror + capacity dwell), and the tick then records the loop's
decisions through `record_decisions` -> `_begin_tick`, which issued a second
`BEGIN IMMEDIATE` on that already-open transaction.
"""

from __future__ import annotations

import asyncio
import sqlite3

import pytest

from hive.cp import loops, runner

NOW = 1_800_000_000.0


def _decisions():
    return [
        {
            "job_id": None,
            "rule": "capacity_target",
            "action": "set_target_workers",
            "tier": "automatic",
            "inputs": {"host": "hydra"},
            "outcome": {"host": "hydra", "target": 2, "current": 1, "reason": "grow:queue", "authoritative": True},
        }
    ]


async def _pool_live_tick(path: str):
    """The shape of a pool_manager tick: the decider's writes, then the recorder."""
    async with runner.sqlite_connection(path) as conn:
        await runner.ensure_schema(conn)
        await conn.commit()
        await conn.execute(
            "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
            "VALUES ('pool_manager', 'live', 10, 0, 0)"
        )
        await conn.commit()
        # what apply_pool_quarantine / save_pool_ledger do on the tick's connection
        await conn.execute(runner.POOL_LEDGER_DDL)
        await conn.execute(
            "INSERT INTO pool_host_ledger (host, capacity_target, capacity_decided_at, updated_at) "
            "VALUES ('hydra', 2, ?, ?)",
            (NOW, NOW),
        )
        # the live-not-enabled fallback records the loop's decisions here
        return await runner.record_decisions(conn, "pool_manager", _decisions(), now=NOW)


def _rows(path: str):
    conn = sqlite3.connect(path)
    try:
        decisions = conn.execute("SELECT COUNT(*) FROM decisions WHERE loop='pool_manager'").fetchone()[0]
        ledger = conn.execute("SELECT COUNT(*) FROM pool_host_ledger").fetchone()[0]
        return decisions, ledger
    finally:
        conn.close()


def test_pool_live_records_decisions_without_a_transaction_error(tmp_path):
    path = str(tmp_path / "cp.db")
    report = asyncio.run(_pool_live_tick(path))
    assert report["recorded"] == 1
    decisions, ledger = _rows(path)
    assert decisions == 1 and ledger == 1, "both the decider's write and the decision landed"


def test_begin_tick_twice_on_one_connection_is_not_an_error(tmp_path):
    path = str(tmp_path / "cp.db")

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            first = await loops._begin_tick(conn, "pool_manager", NOW)
            second = await loops._begin_tick(conn, "pool_manager", NOW + 1)
            await conn.commit()
            return first, second

    first, second = asyncio.run(work())
    assert first[0] == second[0]
