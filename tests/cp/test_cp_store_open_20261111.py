"""The control-plane store opener under contention (2026-11-11).

Live: the bus and the runner open the same ``cp.db`` from two processes. The
runner's tick holds the write lock while it records hundreds of decision rows;
the bus answers ``POST /v1/stats/api-usage/ingest`` on the same file. The
opener used aiosqlite's default 5 s connect timeout and set no
``busy_timeout``, so the bus logged ``sqlite3.OperationalError: database is
locked`` as a 500 several times an hour. And the file never handed a page
back: 20 GB with 91 % free pages, because the store was never in
``auto_vacuum = INCREMENTAL`` (the runner's incremental vacuum is a no-op on a
store without it).
"""

from __future__ import annotations

import asyncio
import sqlite3

from hive.cp import store


async def _pragma(conn, name: str):
    cursor = await conn.execute(f"PRAGMA {name}")
    row = await cursor.fetchone()
    return row[0]


def test_a_fresh_store_opens_with_a_busy_timeout_and_incremental_auto_vacuum(tmp_path):
    path = str(tmp_path / "cp.db")

    async def scenario():
        conn = await store._open_cp_db(path)
        try:
            return {
                "busy_timeout": await _pragma(conn, "busy_timeout"),
                "auto_vacuum": await _pragma(conn, "auto_vacuum"),
                "journal_mode": await _pragma(conn, "journal_mode"),
            }
        finally:
            await conn.close()

    out = asyncio.run(scenario())
    assert out["busy_timeout"] >= 30_000, "a bus write waits for the runner's tick instead of failing"
    assert out["auto_vacuum"] == 2, "INCREMENTAL: freed pages can be handed back"
    assert out["journal_mode"] == "wal"


def test_the_connect_timeout_is_at_least_the_busy_wait(tmp_path, monkeypatch):
    """aiosqlite's ``timeout`` is the wait sqlite3 applies before the first PRAGMA can run."""
    seen = {}
    real = store.aiosqlite.connect

    def connect(path, **kwargs):
        seen.update(kwargs)
        return real(path, **kwargs)

    monkeypatch.setattr(store.aiosqlite, "connect", connect)

    async def scenario():
        conn = await store._open_cp_db(str(tmp_path / "cp.db"))
        await conn.close()

    asyncio.run(scenario())
    assert float(seen.get("timeout") or 0) >= 30.0
    assert store.BUSY_TIMEOUT_S >= 30.0


def test_an_existing_store_keeps_its_vacuum_mode_until_the_one_time_vacuum(tmp_path):
    """SQLite honours ``auto_vacuum`` on a new file only; a populated store needs a manual VACUUM (the operator's)."""
    path = str(tmp_path / "cp.db")
    legacy = sqlite3.connect(path)
    legacy.execute("CREATE TABLE junk (x)")
    legacy.commit()
    legacy.close()

    async def scenario():
        conn = await store._open_cp_db(path)
        try:
            return await _pragma(conn, "auto_vacuum"), await _pragma(conn, "busy_timeout")
        finally:
            await conn.close()

    auto_vacuum, busy = asyncio.run(scenario())
    assert auto_vacuum == 0, "the pragma is a silent no-op on a populated store: documented, not hidden"
    assert busy >= 30_000, "the lock wait applies to the old file all the same"


def test_lock_errors_are_told_apart_from_other_operational_errors():
    assert store.is_locked_error(sqlite3.OperationalError("database is locked"))
    assert store.is_locked_error(sqlite3.OperationalError("database table is locked: decisions"))
    assert not store.is_locked_error(sqlite3.OperationalError("disk I/O error"))
    assert not store.is_locked_error(sqlite3.OperationalError("no such table: decisions"))
    assert not store.is_locked_error(RuntimeError("database is locked"))


def _filled(path, *, incremental):
    conn = sqlite3.connect(path)
    try:
        if incremental:
            conn.execute("PRAGMA auto_vacuum = INCREMENTAL")
        conn.execute("CREATE TABLE junk (x TEXT)")
        conn.executemany("INSERT INTO junk VALUES (?)", [("x" * 2000,) for _ in range(500)])
        conn.commit()
        conn.execute("DELETE FROM junk")
        conn.commit()
        return conn.execute("PRAGMA freelist_count").fetchone()[0]
    finally:
        conn.close()


def test_reclaim_pages_is_one_bounded_step_on_an_incremental_store(tmp_path):
    path = str(tmp_path / "cp.db")
    free = _filled(path, incremental=True)
    assert free > 50

    async def scenario():
        conn = await store._open_cp_db(path)  # the schema it applies reuses some free pages: measure after it
        try:
            before = await _pragma(conn, "freelist_count")
            handed = await store.reclaim_pages(conn, pages=50)
            await conn.commit()
            return before, handed, await _pragma(conn, "freelist_count")
        finally:
            await conn.close()

    before, handed, left = asyncio.run(scenario())
    assert before > 50 and handed == 50 and left == before - 50


def test_reclaim_pages_is_a_no_op_without_incremental_vacuum(tmp_path):
    path = str(tmp_path / "cp.db")
    free = _filled(path, incremental=False)

    async def scenario():
        conn = await store._open_cp_db(path)
        try:
            before = await _pragma(conn, "freelist_count")
            return before, await store.reclaim_pages(conn), await _pragma(conn, "freelist_count")
        finally:
            await conn.close()

    before, handed, left = asyncio.run(scenario())
    assert 0 < before <= free and handed == 0 and left == before
