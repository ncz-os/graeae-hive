"""A failed decision-log write never leaves part of a tick behind (2026-11-11).

``record_tick`` is fail-safe (a broken log never changes the tick), but it
inserted row by row and, on a failure half-way, returned ``None`` with the
rows already written still pending on the connection. The caller's next
``commit`` then persisted a partial tick: ``load_tick`` and the replay harness
treat a logged tick as complete, and the prune deletes whole ticks by their
shared ``at``. The write now runs inside a savepoint, so a failure rolls back
exactly the log rows and nothing the caller had pending.
"""

from __future__ import annotations

import asyncio
import sqlite3

from hive.cp import decision_log, runner

NOW = 1_794_400_000.0


class Flaky:
    """An aiosqlite connection whose ``fail_at``-th decision_log INSERT raises."""

    def __init__(self, conn, fail_at: int):
        self.conn = conn
        self.fail_at = fail_at
        self.inserts = 0

    async def execute(self, sql, params=()):
        if sql.lstrip().startswith("INSERT INTO decision_log"):
            self.inserts += 1
            if self.inserts == self.fail_at:
                raise sqlite3.OperationalError("database is locked")
        return await self.conn.execute(sql, params)

    async def commit(self):
        await self.conn.commit()

    async def rollback(self):
        await self.conn.rollback()


def _rows(path, sql):
    conn = sqlite3.connect(path)
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


def test_a_failed_write_leaves_no_partial_tick_and_keeps_the_callers_pending_work(tmp_path):
    path = str(tmp_path / "cp.db")
    entries = [{"job_id": f"j{i}", "rule": "r", "action": "wait"} for i in range(5)]

    async def scenario():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            # the caller's own pending write, as the tick leaves one before the log is written
            await conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json,"
                " created_at) VALUES ('outer', 'j', 'triage', 'r', 'wait', 'automatic', 'dry_run', '{}', '{}', ?)",
                (NOW,),
            )
            flaky = Flaky(conn, fail_at=3)
            out = await decision_log.record_tick(flaky, "triage", [], entries, now=NOW, tick_id="t1")
            await conn.commit()  # what the tick does next
            return out

    assert asyncio.run(scenario()) is None, "the write is still fail-safe"
    assert _rows(path, "SELECT count(*) FROM decision_log WHERE tick_id = 't1'") == [(0,)], "no partial tick"
    assert _rows(path, "SELECT id FROM decisions") == [("outer",)], "the caller's pending write survived"


def test_a_whole_tick_is_written_when_nothing_fails(tmp_path):
    path = str(tmp_path / "cp.db")
    entries = [{"job_id": f"j{i}", "rule": "r", "action": "wait"} for i in range(5)]

    async def scenario():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            return await decision_log.record_tick(Flaky(conn, fail_at=99), "triage", [], entries, now=NOW)

    assert asyncio.run(scenario()) is not None
    assert _rows(path, "SELECT count(*) FROM decision_log") == [(5,)]
    loaded = asyncio.run(_load(path))
    assert len(loaded["entries"]) == 5


async def _load(path):
    async with runner.sqlite_connection(path) as conn:
        tick_id = (await (await conn.execute("SELECT tick_id FROM decision_log LIMIT 1")).fetchone())[0]
        return await decision_log.load_tick(conn, tick_id)
