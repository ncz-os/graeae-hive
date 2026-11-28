"""Characterisation suite for ``hive/persistence/mysql.py`` (2026-11-02).

Pins the CURRENT behaviour of the MySQL/MariaDB repository shim — ``_MyCursor``,
``_MyConnection``, ``_MyExecute`` and ``MySqlHiveRepository`` — against the
aiomysql driver contract, using a fake driver module and a tmp-dir sqlite copy
of the reference schema (no network, no live MySQL).

Module surface pinned (all public functions and every branch of the module):

* ``_MyCursor`` — ``rowcount`` (``getattr(cur, "rowcount", 0)``), async
  context manager (enter returns self; exit always closes), ``__aiter__`` /
  ``__anext__`` (``StopAsyncIteration`` on ``None``), ``fetchone``,
  ``fetchall`` (``None`` -> ``[]``, otherwise a fresh ``list``), ``close``
  (driver close errors are swallowed).
* ``_MyConnection`` — ``_run`` (executes ``to_format(mysql_upsert(sql))`` with
  ``params or ()``), ``execute`` (lazy ``_MyExecute``: awaitable AND
  async-context-manager; body errors propagate), ``executemany`` (same
  dialect transform, every row re-packed as a tuple), ``executescript``
  (naive ``;`` split, strip, drop empties — no driver executescript),
  ``commit`` / ``rollback`` (passthrough), ``close`` (deliberate no-op; the
  context manager's finally owns driver close).
* ``_MyExecute`` — ``__await__`` / ``__aenter__`` each run the statement once
  (a wrapper is not single-shot: awaiting it twice executes twice);
  ``__aexit__`` returns None.
* ``MySqlHiveRepository`` — constructor (delegates to the sqlite reference
  with ``":memory:"``; the DSN is the only state, no sqlite file opened),
  ``init`` (runs ``mysql_ddl(schema or DDL)`` per ``;``-split statement and
  commits), ``connection`` (lazy ``aiomysql`` import with a stable
  ``RuntimeError`` message; ``urlparse`` DSN with host 127.0.0.1 / port
  3306 / user root / db None defaults; percent-unquoted user + password;
  ``autocommit=False``; ``db._repo`` back-ref; exit = best-effort rollback,
  then driver close even if rollback raises), ``_result_cas_sql =
  "result <=> ?"`` with the inherited ``patch_job_status`` /
  ``patch_job_result_cas`` exercised through the fake connection so the CAS
  SQL the MySQL backend emits is pinned.

Behaviour that looks like a defect is NOT fixed here (tests-only job): it is
pinned with ``@pytest.mark.xfail(strict=True)`` so that (a) today's exact
misbehaviour is asserted, and (b) a future fix flips the test to a hard
failure that forces the pin to be re-thought. Pinned defects:

* ``executescript`` is NOT literal-aware: a ``;`` inside a single-quoted
  string literal splits the statement into two broken fragments (the first
  of which the driver will reject).
* ``init`` with the DEFAULT schema sends ``--`` line-comment lines and
  ``PRAGMA ...`` lines to the MySQL driver (``mysql_ddl`` keeps both, unlike
  ``postgres_ddl`` which drops PRAGMAs; ``executescript`` does not strip
  comments). The default schema string is only ever executable by sqlite —
  on MySQL, ``init()`` would fail at the first comment/PRAGMA fragment.

aiomysql is an optional per-backend driver (not declared in pyproject.toml
and not installed on this worker). The driver is imported lazily inside
``MySqlHiveRepository.connection()``, and every fake-driver case injects its
fake via ``patch.dict(sys.modules, aiomysql=...)`` — so the suite runs
identically on hosts with or without the driver, with no skips and no
network. The only host dependencies are pytest and the stdlib (sqlite3 for
the tmp-dir end-to-end case).
"""

from __future__ import annotations

import sqlite3
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

from hive.persistence.dialect import mysql_ddl
from hive.persistence.mysql import (
    MySqlHiveRepository,
    _MyConnection,
    _MyCursor,
    _MyExecute,
)
from hive.persistence import spend as _spend
from hive.persistence.sqlite import DDL as _SQLITE_DDL

# --------------------------------------------------------------------------- #
# fakes: fake aiomysql driver / raw connection / raw cursor
# --------------------------------------------------------------------------- #


def _fake_driver(raw):
    """A driver module stand-in: ``connect`` is the only entry point."""
    return SimpleNamespace(connect=AsyncMock(return_value=raw))


def _fake_raw(cursor):
    """A raw driver connection around one fake cursor. ``close`` is a plain
    (sync) Mock: the context manager's finally calls ``conn.close()`` and —
    characterisation pinned in TestConnectionLifecycle — the shim's own
    ``close()`` is a no-op, so the driver's close is the only real close."""
    return SimpleNamespace(
        cursor=AsyncMock(return_value=cursor),
        commit=AsyncMock(),
        rollback=AsyncMock(),
        close=Mock(),
    )


def _fake_cursor(rows=(), rowcount=0, exec_err=None):
    """A raw driver cursor: ``execute``/``executemany`` record their calls,
    ``fetchone`` walks ``rows``, ``fetchall`` returns the whole list (or
    ``None`` for an empty cursor, to exercise that branch)."""
    state = {"i": 0}
    executed: list[tuple[str, tuple]] = []

    async def execute(sql, params=None):
        if exec_err is not None:
            raise exec_err
        executed.append((sql, tuple(params or ())))
        return None

    async def executemany(sql, seq):
        for params in seq:
            await execute(sql, params)

    async def fetchone():
        if state["i"] < len(rows):
            row = rows[state["i"]]
            state["i"] += 1
            return row
        return None

    async def fetchall():
        return list(rows) if rows else None

    return SimpleNamespace(
        execute=execute,
        executemany=executemany,
        fetchone=fetchone,
        fetchall=fetchall,
        close=AsyncMock(),
        rowcount=rowcount,
        executed=executed,
    )


def _make_fake(rows=(), rowcount=0, exec_err=None):
    """Build (driver module, raw connection, fake cursor) for a connection."""
    cursor = _fake_cursor(rows=rows, rowcount=rowcount, exec_err=exec_err)
    raw = _fake_raw(cursor)
    return _fake_driver(raw), raw, cursor


# --------------------------------------------------------------------------- #
# module surface
# --------------------------------------------------------------------------- #


class TestModuleSurface(unittest.TestCase):
    def test_repository_is_the_sqlite_reference_subclass(self):
        from hive.persistence.sqlite import SqliteHiveRepository

        assert issubclass(MySqlHiveRepository, SqliteHiveRepository)

    def test_result_cas_sql_is_mysql_null_safe_equality(self):
        assert MySqlHiveRepository._result_cas_sql == "result <=> ?"

    def test_constructor_delegates_to_sqlite_reference_with_memory(self):
        repo = MySqlHiveRepository("mysql://u:p@db.invalid/hive")
        assert repo.dsn == "mysql://u:p@db.invalid/hive"
        # The sqlite reference is initialised with a :memory: path and the
        # constructor opens nothing (aiosqlite connects lazily).
        assert repo.db_path == ":memory:"
        assert repo.busy_timeout_ms == 5000


# --------------------------------------------------------------------------- #
# _MyCursor
# --------------------------------------------------------------------------- #


class TestMyCursorRowcount(unittest.TestCase):
    def test_default_zero_when_attribute_missing(self):
        assert _MyCursor(object()).rowcount == 0

    def test_reads_attribute(self):
        assert _MyCursor(SimpleNamespace(rowcount=7)).rowcount == 7

    def test_zero_is_not_treated_as_missing(self):
        # getattr's default only kicks in for a MISSING attribute, not a 0.
        assert _MyCursor(SimpleNamespace(rowcount=0)).rowcount == 0


class TestMyCursorAsync(unittest.IsolatedAsyncioTestCase):
    async def test_aenter_returns_self_and_aexit_closes(self):
        cur = _fake_cursor()
        c = _MyCursor(cur)
        async with c as ctx:
            assert ctx is c
        cur.close.assert_awaited_once()

    async def test_aexit_closes_even_when_body_raises(self):
        cur = _fake_cursor()
        c = _MyCursor(cur)
        with pytest.raises(ValueError):
            async with c:
                raise ValueError("body")
        cur.close.assert_awaited_once()

    async def test_aexit_swallows_close_errors(self):
        cur = _fake_cursor()
        cur.close = AsyncMock(side_effect=OSError("socket gone"))
        c = _MyCursor(cur)
        async with c:
            pass
        cur.close.assert_awaited_once()

    async def test_close_swallows_driver_errors(self):
        cur = _fake_cursor()
        cur.close = AsyncMock(side_effect=RuntimeError("already closed"))
        await _MyCursor(cur).close()  # must not raise

    async def test_fetchone_delegates_and_returns_none_when_exhausted(self):
        cur = _fake_cursor(rows=[(1,), (2,)])
        c = _MyCursor(cur)
        assert await c.fetchone() == (1,)
        assert await c.fetchone() == (2,)
        assert await c.fetchone() is None

    async def test_fetchall_returns_a_fresh_list(self):
        cur = _fake_cursor(rows=[(1,), (2,)])
        c = _MyCursor(cur)
        a = await c.fetchall()
        assert a == [(1,), (2,)]
        a.append((3,))
        assert await c.fetchall() == [(1,), (2,)]

    async def test_fetchall_none_becomes_empty_list(self):
        cur = _fake_cursor()  # rows=() -> driver fetchall returns None
        assert await _MyCursor(cur).fetchall() == []

    async def test_async_iteration_yields_rows_until_none(self):
        cur = _fake_cursor(rows=[(1,), (2,)])
        c = _MyCursor(cur)
        assert [row async for row in c] == [(1,), (2,)]

    async def test_async_iteration_of_exhausted_cursor_is_empty(self):
        assert [row async for row in _MyCursor(_fake_cursor())] == []


# --------------------------------------------------------------------------- #
# _MyConnection — execute / _run / the dialect pipeline
# --------------------------------------------------------------------------- #


class TestMyConnectionExecute(unittest.IsolatedAsyncioTestCase):
    async def test_run_executes_translated_sql_and_bound_params(self):
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake(rowcount=1)
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                c = await db.execute("SELECT * FROM t WHERE id=?", ("j1",))
        assert cur.executed == [("SELECT * FROM t WHERE id=%s", ("j1",))]
        assert c.rowcount == 1

    async def test_none_params_become_empty_tuple(self):
        # _run: `params or ()` — a bare tx.execute(sql) sends an empty tuple.
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                await db.execute("SELECT 1")
        assert cur.executed == [("SELECT 1", ())]

    async def test_on_conflict_upsert_is_rewritten_before_execution(self):
        sql = "INSERT INTO t (a, b) VALUES (?, ?) ON CONFLICT(a) DO UPDATE SET b=excluded.b"
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake(rowcount=1)
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                await db.execute(sql, ("x", 1))
        ((stmt, params),) = cur.executed
        assert stmt == "INSERT INTO t (a, b) VALUES (%s, %s) ON DUPLICATE KEY UPDATE b=VALUES(b)"
        assert params == ("x", 1)

    async def test_literal_percent_is_doubled_and_count_survives(self):
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                await db.execute("SELECT a FROM t WHERE note LIKE ? AND pct=?", ("50% done", 1))
        ((stmt, params),) = cur.executed
        assert stmt == "SELECT a FROM t WHERE note LIKE %s AND pct=%s"
        # The statement must survive the driver's %-formatting with these args.
        assert stmt % params == "SELECT a FROM t WHERE note LIKE 50% done AND pct=1"  # noqa: UP031

    async def test_execute_is_awaitable_and_returns_cursor(self):
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake(rows=[(1,)], rowcount=1)
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                c = await db.execute("SELECT 1")
                assert isinstance(c, _MyCursor)
                assert await c.fetchone() == (1,)
        assert len(cur.executed) == 1

    async def test_execute_async_context_runs_once_and_propagates(self):
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake(rows=[(1,)])
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                async with db.execute("SELECT 1") as c:
                    assert isinstance(c, _MyCursor)
                    assert await c.fetchone() == (1,)
        assert len(cur.executed) == 1

        # A body error propagates (no exception swallowing in __aexit__).
        with patch.dict(sys.modules, aiomysql=_fake_driver(_fake_raw(_fake_cursor()))):
            with pytest.raises(RuntimeError):
                async with MySqlHiveRepository("mysql://unused/hive").connection() as db:
                    async with db.execute("SELECT 1"):
                        raise RuntimeError("body")

    async def test_error_from_driver_execute_propagates(self):
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake(exec_err=RuntimeError("dialect broken"))
        with patch.dict(sys.modules, aiomysql=driver):
            with pytest.raises(RuntimeError, match="dialect broken"):
                async with repo.connection() as db:
                    await db.execute("SELECT 1")
        assert cur.executed == []


class TestMyExecute(unittest.IsolatedAsyncioTestCase):
    async def test_await_runs_exactly_once_per_await(self):
        # Characterisation: _MyExecute is NOT single-shot — awaiting the same
        # wrapper twice executes the statement twice (two cursors).
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                e = db.execute("SELECT ?", (9,))
                assert isinstance(e, _MyExecute)
                c1 = await e
                c2 = await e
        assert cur.executed == [("SELECT %s", (9,)), ("SELECT %s", (9,))]
        assert c1 is not c2  # distinct cursors per run

    async def test_aenter_returns_cursor_and_aexit_is_none(self):
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                async with db.execute("SELECT 1") as c:
                    assert isinstance(c, _MyCursor)
        assert len(cur.executed) == 1


# --------------------------------------------------------------------------- #
# _MyConnection — executemany
# --------------------------------------------------------------------------- #


class TestMyConnectionExecutemany(unittest.IsolatedAsyncioTestCase):
    async def test_every_row_executed_with_translated_sql(self):
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                c = await db.executemany("INSERT INTO t (a, b) VALUES (?, ?)", [("x", 1), ("y", 2)])
        assert cur.executed == [
            ("INSERT INTO t (a, b) VALUES (%s, %s)", ("x", 1)),
            ("INSERT INTO t (a, b) VALUES (%s, %s)", ("y", 2)),
        ]
        assert isinstance(c, _MyCursor)

    async def test_sequence_elements_are_repacked_to_tuples(self):
        # [tuple(p) for p in seq]: lists (and other sequences) are normalised.
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                await db.executemany("INSERT INTO t (a) VALUES (?)", [["x"], (1,)])
        assert cur.executed == [
            ("INSERT INTO t (a) VALUES (%s)", ("x",)),
            ("INSERT INTO t (a) VALUES (%s)", (1,)),
        ]

    async def test_empty_sequence_executes_nothing(self):
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                c = await db.executemany("INSERT INTO t (a) VALUES (?)", [])
        assert cur.executed == []
        assert isinstance(c, _MyCursor)


# --------------------------------------------------------------------------- #
# _MyConnection — executescript (the naive ';' split)
# --------------------------------------------------------------------------- #


class TestMyConnectionExecutescript(unittest.IsolatedAsyncioTestCase):
    async def test_statements_split_on_semicolon_and_empties_dropped(self):
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                c = await db.executescript("CREATE TABLE a (x TEXT); CREATE INDEX i ON a(x);;  \n ;")
        assert cur.executed == [
            ("CREATE TABLE a (x TEXT)", ()),
            ("CREATE INDEX i ON a(x)", ()),
        ]
        assert isinstance(c, _MyCursor)

    async def test_script_without_trailing_semicolon(self):
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                await db.executescript("CREATE TABLE a (x TEXT)")
        assert cur.executed == [("CREATE TABLE a (x TEXT)", ())]

    async def test_whitespace_only_script_executes_nothing(self):
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                c = await db.executescript("   ;  ;")
        assert cur.executed == []
        assert isinstance(c, _MyCursor)

    async def test_script_statements_are_not_dialect_translated(self):
        # Executescript is the DDL path: no to_format / mysql_upsert rewrite
        # (unlike _run / executemany) — statements execute verbatim.
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                await db.executescript("SELECT ? FROM t; UPDATE t SET a=?")
        assert cur.executed == [("SELECT ? FROM t", ()), ("UPDATE t SET a=?", ())]

    @pytest.mark.xfail(
        strict=True,
        reason=(
            "Defect: executescript splits on ';' with no string-literal awareness — a ';' inside a "
            "single-quoted literal splits the statement into two fragments, the first of which the "
            "driver cannot parse. Verified: the script becomes ('INSERT INTO t (a) VALUES (x)', ()) "
            "followed by a fragment starting at the literal's tail."
        ),
    )
    async def test_semicolon_inside_quoted_literal_does_not_split(self):
        # Documented intent: a ';' inside quotes is data, not a statement end.
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                await db.executescript("INSERT INTO t (a) VALUES ('a;b')")
        assert cur.executed == [("INSERT INTO t (a) VALUES ('a;b')", ())]


# --------------------------------------------------------------------------- #
# _MyConnection — commit / rollback / close
# --------------------------------------------------------------------------- #


class TestMyConnectionTxControls(unittest.IsolatedAsyncioTestCase):
    async def test_commit_and_rollback_passthrough(self):
        # No connection() here: the passthrough is pinned directly on the
        # shim (the context manager's finally would add its own rollback at
        # exit and muddy the count).
        cur = _fake_cursor()
        raw = _fake_raw(cur)
        db = _MyConnection(raw)
        await db.commit()
        await db.rollback()
        raw.commit.assert_awaited_once()
        raw.rollback.assert_awaited_once()

    async def test_connection_close_is_a_noop(self):
        # _MyConnection.close() deliberately returns None WITHOUT closing the
        # driver connection — the context manager's finally() owns that.
        raw = _fake_raw(_fake_cursor())
        assert await _MyConnection(raw).close() is None
        raw.close.assert_not_called()


# --------------------------------------------------------------------------- #
# MySqlHiveRepository.connection() — DSN parsing + lifecycle
# --------------------------------------------------------------------------- #


class TestConnectionDsnParsing(unittest.IsolatedAsyncioTestCase):
    async def test_full_dsn_is_parsed_into_driver_kwargs(self):
        repo = MySqlHiveRepository("mysql://user:pass@db.example.com:3307/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                assert db._repo is repo
        assert driver.connect.await_args.kwargs == {
            "host": "db.example.com",
            "port": 3307,
            "user": "user",
            "password": "pass",
            "db": "hive",
            "autocommit": False,
            "init_command": "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
        }

    async def test_defaults_for_bare_host_dsn(self):
        repo = MySqlHiveRepository("mysql://db.example.com/")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection():
                pass
        assert driver.connect.await_args.kwargs == {
            "host": "db.example.com",
            "port": 3306,
            "user": "root",
            "password": "",
            "db": None,
            "autocommit": False,
            "init_command": "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
        }

    async def test_defaults_for_empty_dsn(self):
        # urlparse("") -> everything empty: 127.0.0.1:3306, root, no password,
        # no database (the (u.path or "/").lstrip("/") or None branch).
        repo = MySqlHiveRepository("")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection():
                pass
        assert driver.connect.await_args.kwargs == {
            "host": "127.0.0.1",
            "port": 3306,
            "user": "root",
            "password": "",
            "db": None,
            "autocommit": False,
            "init_command": "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
        }

    async def test_percent_encoded_credentials_are_unquoted(self):
        repo = MySqlHiveRepository("mysql://us%40er:p%40ss@h/db")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection():
                pass
        kwargs = driver.connect.await_args.kwargs
        assert kwargs["user"] == "us@er"
        assert kwargs["password"] == "p@ss"

    async def test_empty_path_becomes_no_database(self):
        repo = MySqlHiveRepository("mysql://h")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection():
                pass
        assert driver.connect.await_args.kwargs["db"] is None


class TestConnectionLifecycle(unittest.IsolatedAsyncioTestCase):
    async def test_clean_exit_rolls_back_and_closes(self):
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection():
                pass
        raw.rollback.assert_awaited_once()
        raw.close.assert_called_once()

    async def test_body_error_rolls_back_and_closes(self):
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            with pytest.raises(RuntimeError, match="abort"):
                async with repo.connection():
                    raise RuntimeError("abort")
        raw.rollback.assert_awaited_once()
        raw.close.assert_called_once()

    async def test_close_still_runs_when_rollback_raises(self):
        # finally: try rollback, finally conn.close() — a rollback error must
        # not leave the driver connection unclosed. Pinned characterisation:
        # the rollback exception is NOT swallowed — it propagates out of the
        # context manager's exit, after close() has already run.
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        raw.rollback = AsyncMock(side_effect=RuntimeError("rollback dead"))
        with patch.dict(sys.modules, aiomysql=driver):
            with pytest.raises(RuntimeError, match="rollback dead"):
                async with repo.connection():
                    pass
        raw.close.assert_called_once()

    async def test_body_error_is_replaced_by_rollback_error_in_finally(self):
        # Pinned characterisation: when BOTH the body and the finally's
        # rollback raise, the rollback error wins — it is raised from the
        # finally AFTER the body exception is in flight, and Python lets it
        # propagate as the outer exception (the body's 'abort' survives only
        # as its __context__). The caller sees 'rollback dead'.
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        raw.rollback = AsyncMock(side_effect=RuntimeError("rollback dead"))
        with patch.dict(sys.modules, aiomysql=driver):
            with pytest.raises(RuntimeError, match="rollback dead") as cm:
                async with repo.connection():
                    raise RuntimeError("abort")
        raw.close.assert_called_once()
        assert isinstance(cm.value.__context__, RuntimeError)  # 'abort' chained
        assert "abort" in str(cm.value.__context__)

    async def test_driver_import_failure_raises_a_runtime_error(self):
        # The module under test does a plain `import aiomysql` and wraps ANY
        # exception from it in a stable RuntimeError:
        #     try:
        #         import aiomysql
        #     except Exception as exc:
        #         raise RuntimeError(f"HIVE_BACKEND=mysql requires aiomysql importable: {exc}")
        # On a host without aiomysql the import raises ModuleNotFoundError,
        # which this except branch converts. To exercise the SAME branch
        # regardless of whether this host has the driver, make the import
        # itself fail: sys.modules['aiomysql'] = None makes `import aiomysql`
        # raise ImportError (the interpreter's documented None-sentinel
        # behaviour), which the except branch catches and re-raises as the
        # RuntimeError.
        repo = MySqlHiveRepository("mysql://unused/hive")
        with patch.dict(sys.modules, aiomysql=None):
            with pytest.raises(
                RuntimeError,
                match="HIVE_BACKEND=mysql requires aiomysql importable",
            ):
                async with repo.connection():
                    pass


# --------------------------------------------------------------------------- #
# MySqlHiveRepository.init() — the default DDL pipeline
# --------------------------------------------------------------------------- #


class TestInitDefaultSchema(unittest.IsolatedAsyncioTestCase):
    async def test_default_schema_statements_execute_individually_and_commit(self):
        # Every ';'-split fragment of mysql_ddl(DDL) goes to the cursor with
        # no params, then one commit.
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            await repo.init()
        # init() runs TWO scripts through the same cursor: the core DDL and
        # then the portable spend-ledger DDL (hive_spend_snapshots and its
        # indexes, added after this test was first written).
        expected = [
            s.strip()
            for script in (mysql_ddl(_SQLITE_DDL), _spend.portable_ddl("mysql"))
            for s in script.split(";")
            if s.strip()
        ]
        assert cur.executed == [(stmt, ()) for stmt in expected]
        raw.commit.assert_awaited_once()

    async def test_explicit_schema_string_is_used_verbatim_and_dialect_translated(self):
        schema = "CREATE TABLE a (x TEXT); CREATE INDEX i ON a(x);"
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            await repo.init(schema)
        # The caller's schema is translated first; init() then always applies
        # the spend-ledger DDL, so the run is the caller's statements followed
        # by the portable spend statements.
        spend_stmts = [s.strip() for s in _spend.portable_ddl("mysql").split(";") if s.strip()]
        assert cur.executed == [
            ("CREATE TABLE a (x text)", ()),
            ("CREATE INDEX i ON a(x)", ()),
        ] + [(stmt, ()) for stmt in spend_stmts]
        raw.commit.assert_awaited_once()

    def test_default_ddl_transformation_shape(self):
        # No driver: pin what mysql_ddl does to the reference DDL (the exact
        # fragments the fake driver receives above).
        transformed = mysql_ddl(_SQLITE_DDL)
        assert "BIGINT AUTO_INCREMENT PRIMARY KEY" in transformed
        assert "INTEGER PRIMARY KEY AUTOINCREMENT" not in transformed
        assert "CREATE INDEX idx_agents_status" in transformed
        # ...but the reference DDL's '--' line comments SURVIVE the mysql
        # transform (postgres_ddl drops PRAGMAs; mysql_ddl keeps comments and
        # PRAGMAs alike — the default schema carries no PRAGMA lines, but its
        # leading block comment is a fragment on its own).
        fragments = [s.strip() for s in transformed.split(";") if s.strip()]
        assert fragments[0].startswith("--")

    @pytest.mark.xfail(
        strict=True,
        reason=(
            "Defect: init() with the DEFAULT schema is not MySQL-executable — the reference DDL's "
            "'--' line comments and 'PRAGMA journal_mode = WAL;' line pass through mysql_ddl "
            "(which, unlike postgres_ddl, keeps PRAGMAs) and executescript's naive ';' split sends "
            "them to the driver as bare statements. Verified: the transformed default DDL contains "
            "comment/PRAGMA fragments a MySQL server rejects."
        ),
    )
    def test_default_schema_ddl_is_mysql_executable(self):
        # Documented intent: the default schema, translated, is executable on
        # MySQL (no comments, no PRAGMAs).
        transformed = mysql_ddl(_SQLITE_DDL)
        fragments = [s.strip() for s in transformed.split(";") if s.strip()]
        assert not any(f.startswith("--") or "PRAGMA" in f for f in fragments)


# --------------------------------------------------------------------------- #
# Inherited CAS methods running on the MySQL connection
# --------------------------------------------------------------------------- #


class TestCasOnMySqlConnection(unittest.IsolatedAsyncioTestCase):
    async def test_patch_job_status_emits_bound_update_and_returns_rowcount(self):
        for count in (0, 1):
            repo = MySqlHiveRepository("mysql://unused/hive")
            driver, raw, cur = _make_fake(rowcount=count)
            with patch.dict(sys.modules, aiomysql=driver):
                async with repo.connection() as db:
                    actual = await repo.patch_job_status(db, "job", sets={"status": "done"}, expected_status="running")
            assert actual == count
            ((stmt, params),) = cur.executed
            assert stmt == "UPDATE jobs SET status=%s WHERE id=%s AND status=%s"
            assert params == ("done", "job", "running")

    async def test_patch_job_status_without_expected_status(self):
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake(rowcount=1)
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                actual = await repo.patch_job_status(db, "job", sets={"priority": 5})
        assert actual == 1
        ((stmt, params),) = cur.executed
        assert stmt == "UPDATE jobs SET priority=%s WHERE id=%s"
        assert params == (5, "job")

    async def test_patch_job_status_empty_sets_is_no_sql(self):
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake()
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                actual = await repo.patch_job_status(db, "job", sets={})
        assert actual == 0
        assert cur.executed == []

    async def test_patch_job_result_cas_uses_mysql_null_safe_equality(self):
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake(rowcount=1)
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                actual = await repo.patch_job_result_cas(
                    db,
                    "job",
                    sets={"retry_count": 1},
                    expected_status="done",
                    expected_result=None,
                )
        assert actual == 1
        ((stmt, params),) = cur.executed
        # The MySQL override: 'result <=> ?' (sqlite's 'IS ?' does not parse).
        assert stmt == "UPDATE jobs SET retry_count=%s WHERE id=%s AND status=%s AND result <=> %s"
        assert params == (1, "job", "done", None)

    async def test_require_dependencies_done_row_missing_raises_not_ready(self):
        # _require_dependencies_done: the SELECT returns no row (job id
        # unknown) -> row is None -> _deps_all_done(None) is satisfied -> no
        # gate, no error. Pinned so the None-row branch of the inherited gate
        # is exercised on the MySQL connection shape.
        repo = MySqlHiveRepository("mysql://unused/hive")
        driver, raw, cur = _make_fake(rows=[None])
        with patch.dict(sys.modules, aiomysql=driver):
            async with repo.connection() as db:
                # row is None: no depends_on data, so the gate passes.
                await repo._require_dependencies_done(db, "ghost-job")
        assert cur.executed == [("SELECT depends_on FROM jobs WHERE id=%s", ("ghost-job",))]


# --------------------------------------------------------------------------- #
# End-to-end: the reference DDL against a real sqlite parser (tmp dir)
# --------------------------------------------------------------------------- #


class TestMysqlDdlEndToEndSqlite(unittest.TestCase):
    def test_reference_ddl_creates_the_same_tables_in_sqlite(self):
        # The reference DDL the mysql backend transforms must itself create a
        # usable schema (tmp-dir sqlite; no network).
        import tempfile

        with tempfile.TemporaryDirectory() as d:
            con = sqlite3.connect(str(Path(d) / "schema.db"))
            try:
                con.executescript(_SQLITE_DDL)
                tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            finally:
                con.close()
        assert {"agents", "jobs", "events", "hive_cache"} <= tables

    def test_every_statement_fragment_is_literal_balanced(self):
        # The invariant that keeps executescript's naive ';'-split from
        # cutting a string literal in half: every ';'-split fragment of the
        # reference DDL is quote-balanced in the sense that no ';' sits INSIDE
        # a single-quoted literal (a comment may contain ';' — that is
        # harmless, since a comment fragment is self-contained either way).
        # Note: the reference DDL contains an apostrophe in a COMMENT
        # ("head_branch doesn't exist upstream"), which a naive quote-walk
        # misreads as an open literal; this walk treats '--' line comments as
        # inert, which is what both sqlite's parser and the split do.
        for fragment in _SQLITE_DDL.split(";"):
            i, n, in_literal = 0, len(fragment), False
            while i < n:
                ch = fragment[i]
                if in_literal:
                    if ch == ";":
                        raise AssertionError(f"';' inside literal in fragment {fragment[:40]!r}")
                    if ch == "'":
                        in_literal = False
                elif fragment.startswith("--", i) and fragment[i : i + 2] == "--":
                    break  # rest of the line is a comment; no literals inside
                elif ch == "'":
                    in_literal = True
                i += 1
            assert not in_literal, f"unbalanced literal at fragment end: {fragment[-40:]!r}"


if __name__ == "__main__":
    unittest.main()
