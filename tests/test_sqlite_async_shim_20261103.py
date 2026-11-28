"""Characterisation of ``hive/persistence/_sqlite_async.py`` (+ the new create_function).

FB85 found the shim (the aiosqlite stand-in used when aiosqlite is absent)
lacked ``create_function``, so the JSON_VALUE registration in
``hive/persistence/sqlite.py`` (``await db.create_function("JSON_VALUE", 2,
_json_value, deterministic=True)``) raised AttributeError on a stock-sqlite
host. FB127 pins the shim's observable surface first, then adds and pins
``create_function`` with the aiosqlite signature, including a parity run
against real aiosqlite when it is importable.

Pinned gaps documented here, NOT fixed by FB127:
* ``connect`` silently drops every keyword except ``timeout`` /
  ``check_same_thread`` (aiosqlite forwards unknown kwargs to
  ``sqlite3.connect``); no ``row_factory`` support.
* The executor is synchronous on the caller's event-loop thread (aiosqlite
  runs each operation in a worker thread).
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import unittest

from hive.persistence import _sqlite_async as shim

try:
    import aiosqlite
except ModuleNotFoundError:  # aiosqlite is a declared dependency; the parity
    # tests just skip when the venv deliberately drops it — the shim itself
    # must not need it.
    aiosqlite = None  # type: ignore[assignment]


from hive.persistence.sqlite import _json_value  # noqa: E402  (same-module import order like sqlite.py)


def run(coro):
    return asyncio.run(coro)


class ShimConnectTests(unittest.TestCase):
    def setUp(self):
        # Temporary on-disk DB per test so commit/persist assertions are real.
        import tempfile

        self.dir = tempfile.mkdtemp()
        self.db = f"{self.dir}/shim.db"

    def test_connect_returns_shim_connection_with_defaults(self):
        async def _do():
            conn = await shim.connect(self.db)
            return conn

        conn = run(_do())
        self.assertIsInstance(conn, shim.Connection)
        self.assertIsInstance(conn._conn, sqlite3.Connection)
        conn._conn.close()

    def test_connect_accepts_and_drops_unknown_kwargs(self):
        async def _do():
            conn = await shim.connect(self.db, timeout=0.01, check_same_thread=False, some_kwarg=7)
            await conn.execute("CREATE TABLE t(a)")
            await conn.commit()
            await conn.close()

        run(_do())  # did not raise: unknown kwargs are silently dropped (pinned gap)

    def test_row_factory_assignment_is_a_silent_no_op_pinned_gap(self):
        """Pin: the shim ignores row_factory (aiosqlite forwards it to sqlite3)."""
        import tempfile

        dir_ = tempfile.mkdtemp()
        path = f"{dir_}/rowfactory.db"

        async def _do():
            conn = await shim.connect(path, check_same_thread=False)
            try:
                await conn.execute("CREATE TABLE t(v)")
                await conn.execute("INSERT INTO t(v) VALUES ('x')")
                await conn.commit()
                conn.row_factory = sqlite3.Row  # wrapper attr set, never used
                cur = await conn.execute("SELECT v FROM t")
                row = await cur.fetchone()
                # aiosqlite would yield a sqlite3.Row here; the shim yields the
                # plain tuple the underlying connection defaults to.
                return type(row).__name__, tuple(row)
            finally:
                await conn.close()

        run_result = run(_do())
        self.assertEqual(run_result, ("tuple", ("x",)), "pin: row_factory is silently dropped")


class ShimExecuteTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        import tempfile

        self.dir = tempfile.mkdtemp()
        self.path = f"{self.dir}/shim.db"
        self.conn = await shim.connect(self.path, check_same_thread=False)
        await self.conn.execute("CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)")

    async def asyncTearDown(self):
        await self.conn.close()

    async def test_awaited_execute_with_and_without_params(self):
        cur = await self.conn.execute("INSERT INTO t(v) VALUES (?)", ("a",))
        self.assertEqual(cur.rowcount, 1)
        cur2 = await self.conn.execute("SELECT count(*) FROM t")
        row = await cur2.fetchone()
        self.assertEqual(row, (1,))

    async def test_execute_async_context_manager_closes_cursor(self):
        async with self.conn.execute("SELECT 1") as cur:
            row = await cur.fetchone()
            self.assertEqual(row, (1,))
            self.assertIsInstance(cur, shim.Cursor)
        # After __aexit__ the cursor is closed (sqlite3 semantics: further
        # fetches raise ProgrammingError("Cannot operate on a closed cursor"))
        with self.assertRaises(sqlite3.ProgrammingError):
            await cur.fetchone()

    async def test_cursor_fetchone_fetchall_iteration_and_metadata(self):
        await self.conn.executemany("INSERT INTO t(v) VALUES (?)", [(str(i),) for i in range(5)])
        await self.conn.commit()
        cur = await self.conn.execute("SELECT v FROM t ORDER BY k")
        first = await cur.fetchone()
        rows = await cur.fetchall()
        self.assertEqual(first, ("0",))
        self.assertEqual(rows, [("1",), ("2",), ("3",), ("4",)])
        # fresh cursor: async iteration mirrors aiosqlite (self + StopAsyncIteration)
        cur2 = await self.conn.execute("SELECT v FROM t WHERE k <= 2 ORDER BY k")
        collected = [row async for row in cur2]
        self.assertEqual(collected, [("0",), ("1",)])
        # metadata mirrors survive from the execute call
        cur3 = await self.conn.execute("INSERT INTO t(v) VALUES (?)", ("x",))
        self.assertEqual(cur3.lastrowid, 6)
        self.assertEqual(cur3.rowcount, 1)

    async def test_cursor_async_context_manager_and_reentry(self):
        cur = await self.conn.execute("SELECT 1")
        async with cur as c:
            self.assertIs(c, cur)
        # __aexit__ closes; close() itself is idempotent for these wrappers
        await cur.close()

    async def test_executemany_and_executescript(self):
        cur = await self.conn.executemany("INSERT INTO t(v) VALUES (?)", [("p",), ("q",)])
        self.assertIsInstance(cur, shim.Cursor)
        await self.conn.commit()
        await self.conn.executescript("CREATE TABLE u(x INTEGER); INSERT INTO u(x) VALUES (3);")
        cur2 = await self.conn.execute("SELECT x FROM u")
        self.assertEqual(await cur2.fetchall(), [(3,)])

    async def test_commit_rollback_close_and_use_after_close(self):
        await self.conn.execute("INSERT INTO t(v) VALUES ('keep')")
        await self.conn.commit()
        await self.conn.rollback()  # made no changes; committed stuff stays
        await self.conn.close()
        with self.assertRaises(sqlite3.ProgrammingError):
            await self.conn.execute("SELECT 1")
        # re-open: the committed row persisted; fresh connect/close twice ok
        conn2 = await shim.connect(self.path, check_same_thread=False)
        rows = await (await conn2.execute("SELECT v FROM t")).fetchall()
        self.assertEqual(rows, [("keep",)])
        await conn2.close()
        await conn2.close()  # double close: aiosqlite-compatible no-op
        # connection async context manager: __aexit__ closes
        conn3 = await shim.connect(self.path, check_same_thread=False)
        async with conn3:
            pass
        with self.assertRaises(sqlite3.ProgrammingError):
            await conn3.execute("SELECT 1")

    async def test_concurrent_tasks_serialize_on_the_loop_thread(self):
        import asyncio as aio

        async def insert(tag, n):
            for i in range(n):
                await self.conn.execute("INSERT INTO t(v) VALUES (?)", (f"{tag}{i}",))
                await aio.sleep(0)  # yield to the other task mid-burst

        await aio.gather(insert("A", 25), insert("B", 25))
        await self.conn.commit()
        rows = await (await self.conn.execute("SELECT v FROM t ORDER BY k")).fetchall()
        values = [v for (v,) in rows]
        # Every row landed exactly once — the synchronous executor cannot
        # lose a row even when tasks interleave between awaits.
        self.assertEqual(sorted(v[0] for v in values), ["A"] * 25 + ["B"] * 25)
        self.assertEqual(len(values), 50)


class CreateFunctionTests(unittest.IsolatedAsyncioTestCase):
    """FB127 acceptance: JSON_VALUE works through the shim (and matches aiosqlite)."""

    async def test_json_value_through_the_shim(self):
        conn = await shim.connect(":memory:", check_same_thread=False)
        try:
            # the EXACT production call site shape from hive/persistence/sqlite.py
            await conn.create_function("JSON_VALUE", 2, _json_value, deterministic=True)
            await conn.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, result TEXT)")
            await self._seed(conn)
            rows = await (
                await conn.execute("SELECT id, JSON_VALUE(result, '$.agent_alias') FROM docs ORDER BY id")
            ).fetchall()
            self.assertEqual(rows, [(1, "alpha"), (2, None), (3, "beta")])
            # nested/array scalars come back the same as the direct UDF
            row = await (
                await conn.execute("SELECT JSON_VALUE(?, '$.l[0].k')", (json.dumps({"l": [{"k": "v"}, 2]}),))
            ).fetchone()
            self.assertEqual(row, ("v",))
            bad = await (await conn.execute("SELECT JSON_VALUE('not json', '$.a')")).fetchone()
            self.assertEqual(bad, (None,))
        finally:
            await conn.close()

    async def test_create_function_matches_aiosqlite_signature(self):
        async def _run(create_fn):
            conn = await create_fn()
            try:
                await create_fn_call(conn)
                await conn.execute("CREATE TABLE t(v)")
                await conn.execute("INSERT INTO t(v) VALUES ('x')")
                rows = await (await conn.execute("SELECT upper2(v) FROM t")).fetchall()
                return rows
            finally:
                await conn.close()

        async def create_fn_call(conn):
            await conn.create_function("upper2", 1, lambda s: s.upper() * 2, deterministic=True)

        shim_rows = await _run(lambda: shim.connect(":memory:", check_same_thread=False))
        self.assertEqual(shim_rows, [("XX",)])
        if aiosqlite is None:
            self.skipTest("aiosqlite not importable; parity unproven")
        real_rows = await _run(lambda: aiosqlite.connect(":memory:", check_same_thread=False))
        self.assertEqual(real_rows, [("XX",)])

    async def _seed(self, conn):
        await conn.executemany(
            "INSERT INTO docs(id, result) VALUES (?, ?)",
            [
                (1, json.dumps({"agent_alias": "alpha"})),
                (2, json.dumps({"other": "no alias"})),
                (3, '{"agent_alias": "beta"}'),
            ],
        )
        await conn.commit()

    # real-aiosqlite parity for the production JSON_VALUE registration itself
    async def test_json_value_parity_with_real_aiosqlite(self):
        if aiosqlite is None:
            self.skipTest("aiosqlite not importable; parity unproven")

        async def select_all(create_conn):
            conn = await create_conn
            try:
                await conn.create_function("JSON_VALUE", 2, _json_value, deterministic=True)
                await conn.execute("CREATE TABLE d(id INTEGER PRIMARY KEY, result TEXT)")
                await conn.execute("INSERT INTO d(id, result) VALUES (1, ?)", (json.dumps({"a": {"b": 3}}),))
                return await (await conn.execute("SELECT JSON_VALUE(result, '$.a.b') FROM d")).fetchall()
            finally:
                await conn.close()

        shim_rows = await select_all(shim.connect(":memory:", check_same_thread=False))
        real_rows = await select_all(aiosqlite.connect(":memory:", check_same_thread=False))
        self.assertEqual(shim_rows, real_rows)
        self.assertEqual(shim_rows, [(3,)])


if __name__ == "__main__":
    unittest.main()
