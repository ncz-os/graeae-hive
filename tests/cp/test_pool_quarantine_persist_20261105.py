"""A pool quarantine that is never persisted is not a quarantine (2026-11-05).

Cycle 12 gave the placer the ``host_caps`` ledger so it could see a quarantined
host -- but source says **nothing writes that column**: ``PoolManager`` keeps
``quarantined_until`` / ``level`` / ``faults`` in its in-memory ledger, and
``decide_pool_manager`` builds a fresh manager every tick (the same construction
item 16(a) fixed for the capacity dwell). So:

* a live quarantine lasted exactly one tick -- the next tick's manager started
  clean, so the backoff ladder never advanced and the host went straight back
  into rotation;
* the placer's ``host_caps`` ledger stayed empty, which made cycle 12's merge
  invisible;
* ``placer_bus``'s own ledger writer exists but has no caller.

The manager's own quarantine/release decisions are now mirrored into
``host_caps`` (the column the placer and ``merge_host_caps`` read), and the next
tick's manager is seeded from it, so the window and the ladder hold.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

from hive.cp import host_caps, pool, runner

NOW = 1_800_000_000.0
HOST = "hydra"


# ── mirroring the decisions into the store ────────────────────────────────


def _decision(rule: str, action: str, *, mode: str = "live", until: float | None = None, host: str = HOST):
    return pool.Decision(
        rule=rule,
        action=action,
        mode=mode,
        applied=mode == "live",
        created_at=NOW,
        tier="automatic",
        job_id=None,
        host=host,
        inputs={},
        outcome={} if until is None else {"until": until},
        loop="pool",
        id="d1",
    )


async def _schema(conn):
    await host_caps.ensure_schema(conn)
    await conn.execute(
        "INSERT OR IGNORE INTO host_caps (host, arch, cores, ram_gb, classes_json, temporary, draining, "
        "slots, state, source, updated_at) VALUES (?, 'amd64', 8, 16.0, '[\"general\"]', 0, 0, 2, 'admitted', 'default', ?)",
        (HOST, NOW),
    )
    await conn.commit()


def test_a_quarantine_decision_is_written_to_the_host_ledger(tmp_path):
    async def work(conn):
        await _schema(conn)
        written = await runner.apply_pool_quarantine(conn, [_decision("host_faults_in_window", "quarantine", until=NOW + 300)], now=NOW)
        await conn.commit()
        rows = await host_caps.read_host_caps(conn)
        return written, rows[HOST]

    written, row = asyncio.run(_run(tmp_path, work))
    assert written == 1
    assert float(row["quarantined_until"]) == NOW + 300
    assert int(row["consecutive_failures"]) == 1
    assert row["state"] == "quarantined"


def test_a_release_decision_clears_it(tmp_path):
    async def work(conn):
        await _schema(conn)
        await runner.apply_pool_quarantine(conn, [_decision("host_faults_in_window", "quarantine", until=NOW + 300)], now=NOW)
        await runner.apply_pool_quarantine(conn, [_decision("clean_job", "release_quarantine")], now=NOW + 301)
        await conn.commit()
        return (await host_caps.read_host_caps(conn))[HOST]

    row = asyncio.run(_run(tmp_path, work))
    assert float(row["quarantined_until"] or 0.0) == 0.0
    assert int(row["consecutive_failures"]) == 0
    assert row["state"] != "quarantined"


def test_a_dry_run_decision_writes_nothing(tmp_path):
    async def work(conn):
        await _schema(conn)
        written = await runner.apply_pool_quarantine(
            conn, [_decision("host_faults_in_window", "quarantine", mode="dry_run", until=NOW + 300)], now=NOW
        )
        await conn.commit()
        return written, (await host_caps.read_host_caps(conn))[HOST]

    written, row = asyncio.run(_run(tmp_path, work))
    assert written == 0
    assert float(row["quarantined_until"] or 0.0) == 0.0


# ── and the next tick's manager is seeded from it ─────────────────────────


def test_a_persisted_quarantine_holds_on_the_next_tick():
    manager = pool.PoolManager(pool.PoolConfig(mode="live"))
    seeded = runner.seed_pool_quarantine(manager, {HOST: {"quarantined_until": NOW + 300, "consecutive_failures": 1}}, now=NOW)
    assert seeded == 1
    ledger = manager._host(HOST)
    assert ledger.quarantined_until == NOW + 300
    assert ledger.level == 1


def test_an_expired_window_is_not_seeded():
    manager = pool.PoolManager(pool.PoolConfig(mode="live"))
    seeded = runner.seed_pool_quarantine(manager, {HOST: {"quarantined_until": NOW - 10, "consecutive_failures": 2}}, now=NOW)
    assert seeded == 0
    assert manager._host(HOST).quarantined_until is None


def test_the_ladder_level_comes_from_the_decision_not_a_blind_increment():
    """Review 2026-11-05: the level the decision reports IS this trip's level."""

    class _Conn:
        def __init__(self):
            self.calls = []

        async def execute(self, sql, params=()):
            self.calls.append((sql, params))

    decision = pool.Decision(
        rule="host_faults_in_window",
        action="quarantine",
        mode="live",
        applied=True,
        created_at=NOW,
        tier="automatic",
        job_id=None,
        host=HOST,
        inputs={"level": 2},
        outcome={"until": NOW + 3600},
        loop="pool",
        id="d2",
    )
    conn = _Conn()
    asyncio.run(runner.apply_pool_quarantine(conn, [decision], now=NOW))
    _sql, params = conn.calls[0]
    assert params[0] == 3, "level 2 is the third trip"


def test_a_host_with_no_quarantine_is_left_alone():
    manager = pool.PoolManager(pool.PoolConfig(mode="live"))
    assert runner.seed_pool_quarantine(manager, {HOST: {"quarantined_until": None, "consecutive_failures": 0}}, now=NOW) == 0


async def _run(tmp_path: Path, work):
    async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
        return await work(conn)
