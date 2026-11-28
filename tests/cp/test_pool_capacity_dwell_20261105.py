"""The pool manager's capacity dwell never held across ticks (2026-11-05).

Orchestrator item 16(a) and 16(c), verified against the integrate tip:
``decide_pool_manager`` built ``PoolManager(PoolConfig(mode="dry_run"))`` fresh on
every tick, so the capacity ledger (``capacity_target`` / ``capacity_decided_at``)
lived in memory for exactly one tick. A brand-new manager always starts with
``capacity_decided_at = None``, so ``capacity_target()`` saw "no decision yet"
every single tick and the one-decision-per-``CAPACITY_DWELL_S`` rule could never
apply: a LIVE pool manager would re-decide (and, through set_target_workers,
thrash) on every tick around the thresholds.

16(c): ``route_loads`` cast ``saturated_until``/``burned_until`` with a raw
``float()``, so one non-numeric value in the routes ledger raised inside the
tick instead of being ignored.

The dwell state is now persisted per host in the control-plane store and read
back before every tick, and the pool config follows the loop's own mode instead
of a hardcoded ``dry_run``.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

from hive.cp import pool, runner

POOL = pool


def _manager(target: int, decided_at: float) -> POOL.PoolManager:
    # mode="live": the capacity ledger is only recorded when the loop is live
    # (pool.py), which is exactly why item 16(a) also asks the config to follow
    # the loop's mode -- a live manager wired with a dry_run config records
    # nothing, and the dwell can never hold.
    manager = POOL.PoolManager(POOL.PoolConfig(mode="live"))
    manager._host("h1").capacity_target = target
    manager._host("h1").capacity_decided_at = decided_at
    return manager


# ── 16(a): the ledger survives a new manager ───────────────────────────────


def test_a_snapshot_round_trips_into_a_fresh_manager():
    snapshot = _manager(3, 1_000.0).ledger_snapshot()
    assert snapshot == [{"host": "h1", "capacity_target": 3, "capacity_decided_at": 1_000.0}]
    fresh = POOL.PoolManager(POOL.PoolConfig(mode="live"))
    fresh.restore_ledger(snapshot)
    assert fresh._host("h1").capacity_target == 3
    assert fresh._host("h1").capacity_decided_at == 1_000.0


def test_an_empty_snapshot_is_safe():
    fresh = POOL.PoolManager(POOL.PoolConfig(mode="live"))
    fresh.restore_ledger([])
    fresh.restore_ledger([{}, {"host": ""}, {"host": "h2"}])
    assert fresh._host("h2").capacity_target is None


def test_restore_ignores_garbage_values():
    fresh = POOL.PoolManager(POOL.PoolConfig(mode="live"))
    fresh.restore_ledger([{"host": "h3", "capacity_target": "x", "capacity_decided_at": "y"}])
    assert fresh._host("h3").capacity_target is None
    assert fresh._host("h3").capacity_decided_at is None


# ── the dwell itself: a restored manager must not re-decide ───────────────


def _host() -> POOL.HostRecord:
    return POOL.HostRecord(
        host="h1",
        cpu_cores=16,
        ram_gb=64.0,
        classes=("build",),
        last_heartbeat=1_000.0,
    )


def _capacity() -> dict:
    return {"h1": {"load1": 50.0, "mem_available_gb": 60.0, "queue_pressure": 5, "overrides": {}}}


def test_a_restored_target_holds_through_the_dwell():
    """Tick 2 with the same inputs and a fresh manager: 'dwell', not a new target."""
    first = POOL.PoolManager(POOL.PoolConfig(mode="live"))
    first.act(now=1_000.0, hosts=[_host()], claimed=[], routes=[], capacity=_capacity())
    snapshot = first.ledger_snapshot()
    assert snapshot and snapshot[0]["capacity_decided_at"] == 1_000.0

    second = POOL.PoolManager(POOL.PoolConfig(mode="live"))
    second.restore_ledger(snapshot)
    decisions = second.act(now=1_000.0 + 30.0, hosts=[_host()], claimed=[], routes=[], capacity=_capacity())
    # the slot pass is a different rule and still runs; the CAPACITY decision is
    # the one the dwell holds back
    assert [d for d in decisions if d.rule == "capacity_target"] == [], decisions


def test_and_a_dry_run_manager_records_no_dwell_at_all():
    """The negative that proves why the mode must follow the loop (item 16a)."""
    manager = POOL.PoolManager(POOL.PoolConfig(mode="dry_run"))
    manager.act(now=1_000.0, hosts=[_host()], claimed=[], routes=[], capacity=_capacity())
    assert manager.ledger_snapshot() == []


# ── the runner persists it, and follows the loop's mode ───────────────────


async def _with_connection(path: Path, work):
    """Run ``work(conn)`` against an aiosqlite-style connection to ``path``."""
    async with runner.sqlite_connection(str(path)) as conn:
        return await work(conn)


def test_the_runner_round_trips_the_ledger_through_the_store(tmp_path):
    async def work(conn):
        await runner.save_pool_ledger(conn, _manager(4, 2_000.0).ledger_snapshot(), now=2_100.0)
        await conn.commit()
        return await runner.pool_ledger_rows(conn)

    rows = asyncio.run(_with_connection(tmp_path / "cp.db", work))
    assert rows == [{"host": "h1", "capacity_target": 4, "capacity_decided_at": 2_000.0}]


def test_an_absent_ledger_table_reads_as_empty(tmp_path):
    async def work(conn):
        return await runner.pool_ledger_rows(conn)

    assert asyncio.run(_with_connection(tmp_path / "cp.db", work)) == []


# ── 16(c): a non-numeric ledger timestamp is ignored, not fatal ───────────


def test_a_non_numeric_burned_until_does_not_raise():
    entry = {"id": "r1", "concurrency": 2, "in_flight": 0, "saturated_until": None, "burned_until": "n/a"}
    load = runner.route_load_from_entry(entry)
    assert load is not None and load.saturated_until == 0.0


def test_a_numeric_one_is_kept_and_the_later_wins():
    entry = {"id": "r1", "concurrency": 2, "in_flight": 1, "saturated_until": 50, "burned_until": 90.5}
    load = runner.route_load_from_entry(entry)
    assert load.saturated_until == 90.5


def test_an_entry_without_an_id_is_skipped():
    assert runner.route_load_from_entry({"concurrency": 1}) is None
