"""Opening the control-plane store must not need the write lock (2026-11-12).

Live (2026-11-12 03:29-03:35Z): the bus answered HTTP 500
``sqlite3.OperationalError: database is locked`` on READ endpoints
(``GET /v1/cp/loops``, ``/v1/cp/questions``, ``/v1/cp/upstream``,
``/v1/cp/decisions``, the review-dispatch head lookup) about ten times per
fifty minutes, the traceback inside ``hive.cp.store._open_cp_db``. The store
is WAL with a 30 s busy timeout, so a plain read never waits for a writer; the
opener did. Measured on a WAL file that already holds the schema while another
connection sits in ``BEGIN IMMEDIATE``: ``PRAGMA auto_vacuum=INCREMENTAL`` is
the one open-time statement that fails with ``database is locked`` (SQLite
compiles it as a write transaction that reads and sets a header cookie, even
on a populated store where the change is a documented no-op), and it ran on
EVERY open while the runner's tick held the lock for minutes. The schema
script, ``PRAGMA journal_mode=WAL`` on a WAL file and the merge_lanes column
check run as read transactions, but they were also repeated on every open.

The opener now applies the schema (and the file-mode pragmas) once per process
per file, sets ``auto_vacuum`` only on a brand-new file (the only time SQLite
honours it), switches to WAL only when the file is not WAL yet, and offers
``read_only=True`` (SQLite URI ``mode=ro``) for the listings.
"""

from __future__ import annotations

import asyncio
import os
import sqlite3
import tempfile
import unittest
from unittest import mock

import pytest

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.bus.routers import cp_lifecycle  # noqa: E402
from hive.cp import lifecycle_view, store  # noqa: E402

#: a blocked open fails in this long instead of waiting the production 30 s
SHORT_WAIT_S = 0.2


@pytest.fixture(autouse=True)
def _forget_ensured_schemas():
    store.forget_schema()
    yield
    store.forget_schema()


async def _pragma(conn, name: str):
    cursor = await conn.execute(f"PRAGMA {name}")
    row = await cursor.fetchone()
    return row[0]


async def _count(conn, table: str) -> int:
    cursor = await conn.execute(f"SELECT COUNT(*) FROM {table}")
    row = await cursor.fetchone()
    return int(row[0])


def _open_once(path: str, **kwargs) -> None:
    async def scenario():
        conn = await store._open_cp_db(path, **kwargs)
        await conn.close()

    asyncio.run(scenario())


def _hold_write_lock(path: str) -> sqlite3.Connection:
    """A second connection in ``BEGIN IMMEDIATE``: it holds the RESERVED lock until released."""
    writer = sqlite3.connect(path, timeout=0.1, isolation_level=None)
    writer.execute("BEGIN IMMEDIATE")
    return writer


def _release(writer: sqlite3.Connection) -> None:
    writer.execute("ROLLBACK")
    writer.close()


class _Recording:
    """An aiosqlite connection that logs every statement the opener issues."""

    def __init__(self, conn, log: list[str]):
        self._conn = conn
        self._log = log

    def execute(self, sql, *args, **kwargs):
        self._log.append(sql)
        return self._conn.execute(sql, *args, **kwargs)

    def executescript(self, sql, *args, **kwargs):
        self._log.append("<schema script>")
        return self._conn.executescript(sql, *args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._conn, name)


def _record_opens(monkeypatch) -> list[list[str]]:
    opens: list[list[str]] = []
    real = store.aiosqlite.connect

    async def connect(path, **kwargs):
        log: list[str] = []
        opens.append(log)
        return _Recording(await real(path, **kwargs), log)

    monkeypatch.setattr(store.aiosqlite, "connect", connect)
    return opens


def _mode_statements(log: list[str]) -> list[str]:
    return [
        s
        for s in log
        if s == "<schema script>" or s.startswith(("PRAGMA auto_vacuum=", "PRAGMA journal_mode=", "ALTER "))
    ]


# ---- the lock ----------------------------------------------------------------------


def test_a_second_open_while_another_connection_writes_does_not_meet_the_lock(tmp_path, monkeypatch):
    """The live failure: a read endpoint's open behind the runner's write transaction."""
    path = str(tmp_path / "cp.db")
    _open_once(path)
    monkeypatch.setattr(store, "BUSY_TIMEOUT_S", SHORT_WAIT_S)
    writer = _hold_write_lock(path)
    try:

        async def scenario():
            conn = await store._open_cp_db(path)
            try:
                return await _count(conn, "lifecycle"), await _pragma(conn, "journal_mode")
            finally:
                await conn.close()

        assert asyncio.run(scenario()) == (0, "wal")
    finally:
        _release(writer)


def test_the_first_open_of_this_process_on_a_populated_store_does_not_meet_the_lock_either(tmp_path, monkeypatch):
    """A bus restart in the middle of a runner tick: the schema is present, so ensuring it is reads only."""
    path = str(tmp_path / "cp.db")
    _open_once(path)
    store.forget_schema()  # as a fresh process sees it
    monkeypatch.setattr(store, "BUSY_TIMEOUT_S", SHORT_WAIT_S)
    writer = _hold_write_lock(path)
    try:

        async def scenario():
            conn = await store._open_cp_db(path)
            try:
                return await _count(conn, "decisions")
            finally:
                await conn.close()

        assert asyncio.run(scenario()) == 0
        assert store.schema_ensured(path)
    finally:
        _release(writer)


# ---- once per process -----------------------------------------------------------------


def test_the_schema_is_applied_once_per_process_per_file(tmp_path, monkeypatch):
    calls: list[int] = []
    real = store.ensure_cp_schema

    async def counting(conn):
        calls.append(1)
        await real(conn)

    monkeypatch.setattr(store, "ensure_cp_schema", counting)
    path = str(tmp_path / "cp.db")
    assert not store.schema_ensured(path)
    for _ in range(3):
        _open_once(path)
    assert len(calls) == 1
    assert store.schema_ensured(path)

    store.forget_schema(path)
    _open_once(path)
    assert len(calls) == 2

    monkeypatch.setenv(store.SCHEMA_ALWAYS_ENV, "1")  # the escape hatch: every open applies it
    _open_once(path)
    _open_once(path)
    assert len(calls) == 4


def test_a_later_open_issues_no_ddl_and_no_file_mode_pragma(tmp_path, monkeypatch):
    opens = _record_opens(monkeypatch)
    path = str(tmp_path / "cp.db")
    _open_once(path)
    _open_once(path)
    first, second = opens
    assert "<schema script>" in first
    assert "PRAGMA auto_vacuum=INCREMENTAL" in first, "a new file: the only time SQLite honours it"
    assert "PRAGMA journal_mode=WAL" in first
    assert _mode_statements(second) == [], second
    assert any(s.startswith("PRAGMA busy_timeout=") for s in second), "the lock wait still applies to every open"


def test_a_deleted_and_recreated_file_gets_its_schema_again(tmp_path):
    path = str(tmp_path / "cp.db")
    _open_once(path)
    for suffix in ("", "-wal", "-shm"):
        if os.path.exists(path + suffix):
            os.remove(path + suffix)
    assert not store.schema_ensured(path), "the path alone is not the file"

    async def scenario():
        conn = await store._open_cp_db(path)
        try:
            return await _count(conn, "lifecycle")
        finally:
            await conn.close()

    assert asyncio.run(scenario()) == 0


# ---- the pragmas -----------------------------------------------------------------------


def _legacy_file(path: str) -> None:
    """A populated store in rollback-journal mode, as the first deployments left it."""
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE junk (x)")
    conn.commit()
    conn.close()


def test_wal_is_set_only_when_the_file_is_not_wal_yet(tmp_path, monkeypatch):
    opens = _record_opens(monkeypatch)
    path = str(tmp_path / "cp.db")
    _legacy_file(path)
    _open_once(path)
    store.forget_schema()
    _open_once(path)
    first, second = opens
    assert "PRAGMA journal_mode=WAL" in first
    assert "PRAGMA journal_mode" in second and "PRAGMA journal_mode=WAL" not in second
    assert sqlite3.connect(path).execute("PRAGMA journal_mode").fetchone()[0] == "wal"


def test_auto_vacuum_is_never_issued_on_a_populated_store(tmp_path, monkeypatch):
    """On a populated file the pragma changes nothing but still takes the write lock: do not issue it."""
    opens = _record_opens(monkeypatch)
    path = str(tmp_path / "cp.db")
    _legacy_file(path)
    _open_once(path)
    assert not any(s.startswith("PRAGMA auto_vacuum=") for s in opens[0]), opens[0]


# ---- read-only opens -------------------------------------------------------------------


def test_a_read_only_open_reads_and_cannot_write(tmp_path):
    path = str(tmp_path / "cp.db")

    async def scenario():
        conn = await store._open_cp_db(
            path, read_only=True
        )  # a fresh path: the schema is created through a writable open first
        try:
            rows = await _count(conn, "lifecycle")
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                await conn.execute("CREATE TABLE junk (x)")
            return rows, await _pragma(conn, "busy_timeout")
        finally:
            await conn.close()

    rows, busy = asyncio.run(scenario())
    assert rows == 0
    assert busy >= int(store.BUSY_TIMEOUT_S * 1000)
    assert store.schema_ensured(path)


def test_a_read_only_open_behind_a_writer_does_not_wait(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")
    _open_once(path)
    monkeypatch.setattr(store, "BUSY_TIMEOUT_S", SHORT_WAIT_S)
    writer = _hold_write_lock(path)
    try:

        async def scenario():
            conn = await store._open_cp_db(path, read_only=True)
            try:
                return await _count(conn, "loop_control")
            finally:
                await conn.close()

        assert asyncio.run(scenario()) == 0
    finally:
        _release(writer)


def test_cp_connection_read_only_on_the_file_store(tmp_path):
    path = str(tmp_path / "cp.db")
    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_DB": path}

    async def scenario():
        async with store.cp_connection(env, read_only=True) as conn:
            rows = await _count(conn, "lifecycle")
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                await conn.execute("CREATE TABLE junk (x)")
        async with store.cp_connection(env) as conn:
            await conn.execute("CREATE TABLE junk (x)")
            await conn.commit()
        return rows

    assert asyncio.run(scenario()) == 0


def test_a_read_only_open_of_a_fresh_path_leaves_a_usable_store_behind(tmp_path):
    """The first read of a deployment must not fail with 'unable to open database file'."""
    path = str(tmp_path / "nested" / "cp.db")

    async def scenario():
        conn = await store._open_cp_db(path, read_only=True)
        try:
            return await _pragma(conn, "journal_mode"), await _count(conn, "decisions")
        finally:
            await conn.close()

    assert asyncio.run(scenario()) == ("wal", 0)
    assert os.path.exists(path)


# ---- the listings on the file store, behind a writer -------------------------------------


class FileStoreListingsBehindAWriterTests(unittest.TestCase):
    """``GET /v1/cp/{decisions,loops,questions,lifecycle,lanes}`` on the file store while a writer holds the lock."""

    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.bus_db = os.path.join(self._td.name, "bus.db")
        self.cp_db = os.path.join(self._td.name, "cp.db")
        env = mock.patch.dict(os.environ, {"AGENT_BUS_DB": self.bus_db, "HIVE_BACKEND": "sqlite"})
        env.start()
        self.addCleanup(env.stop)
        repo = mock.patch.object(_deps, "_HIVE_REPO", None)
        repo.start()
        self.addCleanup(repo.stop)
        asyncio.run(hive_repo().init())
        cache = mock.patch.dict(lifecycle_view.ROUTE_CACHE, {}, clear=True)
        cache.start()
        self.addCleanup(cache.stop)
        inflight = mock.patch.dict(cp_lifecycle._inflight, {}, clear=True)
        inflight.start()
        self.addCleanup(inflight.stop)
        store.forget_schema()
        self.addCleanup(store.forget_schema)
        _open_once(self.cp_db)  # the schema exists before the writer takes the lock
        wait = mock.patch.object(store, "BUSY_TIMEOUT_S", SHORT_WAIT_S)
        wait.start()
        self.addCleanup(wait.stop)

    def _get(self, path, params=None):
        async def _do():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.get(path, params=params)
                return r.status_code, r.json()

        return asyncio.run(_do())

    def test_every_listing_answers_while_a_writer_holds_the_lock(self):
        writer = _hold_write_lock(self.cp_db)
        try:
            with mock.patch.dict(os.environ, {"HIVE_BACKEND": "oracle", "HIVE_CP_DB": self.cp_db}):
                for route in (
                    "/v1/cp/decisions",
                    "/v1/cp/loops",
                    "/v1/cp/questions",
                    "/v1/cp/lifecycle",
                    "/v1/cp/lanes",
                ):
                    code, body = self._get(route)
                    self.assertEqual(code, 200, route)
                    self.assertTrue(body.get("store_present"), route)
        finally:
            _release(writer)


if __name__ == "__main__":
    unittest.main()
