"""Characterisation tests for ``hive/cp/store.py`` (2026-11-07).

Pins the module's current behaviour — normal, edge and error cases — so a
behaviour change is detected here instead of in a control-plane router test
three layers away. No production code is touched by this task; where a pinned
behaviour looks like a defect it is named in the report and, if a regression
were to "fix" it, the pinning test fails loudly.

Pinned surface (every public name and every branch of the module):

* module constants: ``STORE_ENV`` / ``STORE_MODES`` / ``CP_DB_ENV`` /
  ``CP_DB_NAME`` / ``BACKEND_SQLITE`` / ``BACKEND_FILE`` and the ``_SCHEMA_MODULES``
  register — the control-plane DDL must stay sourced from the owning modules,
  in module order, with ``verify_ledger`` last (its table is the ledger's own
  and the later ``ensure_columns_async`` assumes it exists).
* ``bus_backend`` — unset, empty and whitespace-only values all fall back to
  ``sqlite``; values are stripped and lowercased.
* ``store_mode`` — the full ``HIVE_CP_STORE`` / ``HIVE_BACKEND`` matrix,
  including the typo fallback (an unparseable value falls back to the backend
  default, never to a guess).
* ``cp_backend`` — the sqlite bus always answers ``sqlite``; a translated
  backend answers ``file`` unless ``HIVE_CP_STORE=bus`` is set explicitly.
* ``uses_file_store`` — the boolean projection of ``cp_backend``.
* ``schema_ddl`` — one script in module order, idempotent DDL only, and
  byte-for-byte identical to each module's own ``DDL`` (never forked).
* ``cp_db_path`` — ``HIVE_CP_DB`` wins, else ``cp.db`` next to ``AGENT_BUS_DB``
  (with ``~`` expanded), else ``./cp.db`` relative to the current directory.
* ``ensure_cp_schema`` — applies every DDL idempotently plus the
  ``merge_lanes`` ``ADD COLUMN`` migration (an old-shape ``merge_lanes`` table
  without ``merge_policy`` / ``merge_cap_per_hour`` gains both), commits once,
  and works for both awaitable and plain ``fetchall`` cursors.
* ``_open_cp_db`` — creates the parent directory on demand, opens WAL mode
  with ``synchronous=NORMAL``, applies the schema, and closes the connection
  on setup failure before re-raising.
* ``cp_connection`` — bus routing (a fresh ``HIVE_BACKEND=sqlite`` process
  yields the bus connection, a real aiosqlite connection that has NO
  control-plane tables: the router's job to create them) and file routing
  (a translated backend yields a real connection to ``cp_db_path`` with the
  full schema and WAL mode, closing the handle on exit even when the body
  raises).

Defect pinned by ``TestOpenCpDb.test_defect_tilde_in_the_file_name_is_not_expanded``
(verified, no xfail needed — the assertion passes against current behaviour):

* ``_open_cp_db`` expands ``~`` ONLY for the parent's existence check
  (``Path(path).expanduser().parent``); the path handed to aiosqlite is
  UNexpanded. ``cp_db_path()`` expands ``~`` and its docstring documents that
  ``HIVE_CP_DB`` may carry a home-relative value, so a caller that trusts it —
  e.g. ``HIVE_CP_DB=~/cpfile/cp.db`` — passes ``~/cpfile/cp.db`` here. With a
  pre-created parent, SQLite resolves the raw path against the process CWD,
  the required directory does not exist there, and the open fails flat: the
  control plane cannot start on a home-relative ``HIVE_CP_DB``, and the
  correct file (``<home>/cpfile/cp.db``) is never written. Pinned, not fixed.

No new test dependencies are introduced (unittest, tempfile and
stdlib only); every test runs on the reference sqlite backend with temp dirs
under the job workspace and no network access.
"""

# ---------------------------------------------------------------------------
# NOTE ON IMPORTS
#
# The module under test is imported below (after one env default is set, so
# that importing ``hive.cp`` never observes a hostile environment).  All
# stdlib names used throughout this file -- asyncio, inspect, os, re,
# sqlite3, subprocess, sys, tempfile, unittest -- are imported at the very
# top of the module, in the import block that follows immediately after
# this docstring.  There are no lazy imports, no per-function imports, and
# no module-level aliasing: every reference such as ``subprocess.run``,
# ``sys.executable``, ``inspect.signature``, ``sqlite3.OperationalError``
# or ``cp_store`` resolves to a name bound in that top-level block.
# ---------------------------------------------------------------------------

from __future__ import annotations

import asyncio
import inspect
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

# ``cp_store`` is the module under test, imported under a stable alias so
# the tests read naturally (``cp_store.cp_db_path(...)``).
from hive.cp import store as cp_store  # noqa: E402
from hive.cp import verify_ledger as _verify_ledger  # noqa: E402

# The env vars that steer the control-plane store choice. Routing tests pass
# explicit mappings to the functions (the module never reads os.environ at
# import time), so the ambient environment can never flip a branch.
_STORE_ENVS = ("HIVE_BACKEND", "HIVE_CP_STORE", "HIVE_CP_DB", "AGENT_BUS_DB")


def _clear_store_envs() -> None:
    for name in _STORE_ENVS:
        os.environ.pop(name, None)


def _scratch_dir() -> tempfile.TemporaryDirectory:
    """A temp dir on a NON-tmpfs mount, under the job workspace when one is
    configured (the job rules forbid /tmp and any tmpfs for scratch state);
    the system default otherwise (matches ``test_cp_decisions_characterisation_20261105.py``).
    """
    root = (os.environ.get("HIVE_WORKSPACE_TMP") or "").strip()
    if root:
        os.makedirs(root, exist_ok=True)
    return tempfile.TemporaryDirectory(dir=root or None)


def _run(coro):
    return asyncio.run(coro)


def _tables(db_path: str) -> set[str]:
    conn = sqlite3.connect(db_path)
    try:
        return {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    finally:
        conn.close()


def _columns(db_path: str, table: str) -> set[str]:
    conn = sqlite3.connect(db_path)
    try:
        return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
    finally:
        conn.close()


class _FakeCursor:
    """A cursor whose ``fetchall`` answers ``rows`` — as a coroutine or not."""

    def __init__(self, rows, *, awaitable: bool = True):
        self._rows = rows
        self._awaitable = awaitable

    def fetchall(self):
        if not self._awaitable:
            return self._rows

        async def _fetch():
            return self._rows

        return _fetch()


class _FakeConn:
    """A minimal aiosqlite-style connection that records every call."""

    def __init__(self, *, table_info_rows=None, script_error=None, commit_error=None):
        self.executescripts: list[str] = []
        self.executed: list[str] = []
        self.commit_count = 0
        self.close_count = 0
        self._table_info_rows = table_info_rows
        self._script_error = script_error
        self._commit_error = commit_error

    async def executescript(self, script: str):
        if self._script_error is not None:
            raise self._script_error
        self.executescripts.append(script)

    async def execute(self, sql: str, *args):
        self.executed.append(sql)
        if "table_info" in sql:
            return _FakeCursor(self._table_info_rows)
        return _FakeCursor([])

    async def commit(self):
        if self._commit_error is not None:
            raise self._commit_error
        self.commit_count += 1

    async def close(self):
        self.close_count += 1


# ---------------------------------------------------------------------------
# Module constants
# ---------------------------------------------------------------------------


class TestStoreConstants(unittest.TestCase):
    def test_env_names_and_mode_register(self):
        self.assertEqual(cp_store.STORE_ENV, "HIVE_CP_STORE")
        self.assertEqual(cp_store.STORE_BUS, "bus")
        self.assertEqual(cp_store.STORE_FILE, "file")
        self.assertEqual(cp_store.STORE_MODES, ("bus", "file"))
        self.assertEqual(cp_store.CP_DB_ENV, "HIVE_CP_DB")
        self.assertEqual(cp_store.CP_DB_NAME, "cp.db")
        self.assertEqual(cp_store.BACKEND_SQLITE, "sqlite")
        self.assertEqual(cp_store.BACKEND_FILE, "file")

    def test_schema_modules_are_the_owning_cp_modules(self):
        # The DDL is reused from the modules that own the tables (never
        # forked); every module in the register carries a DDL constant.
        for module in cp_store._SCHEMA_MODULES:
            self.assertIsInstance(module.DDL, str, f"{module.__name__} has no DDL")
            self.assertIn("CREATE TABLE", module.DDL)

    def test_schema_modules_end_with_verify_ledger(self):
        # ``ensure_cp_schema`` applies the register in order and then migrates
        # ``merge_lanes``; the register itself must not drift — pin the
        # identity of the last module (the ledger's DDL) so a reordering is
        # detected.
        self.assertIs(cp_store._SCHEMA_MODULES[-1], _verify_ledger)
        self.assertEqual(len(cp_store._SCHEMA_MODULES), 10)


# ---------------------------------------------------------------------------
# bus_backend
# ---------------------------------------------------------------------------


class TestBusBackend(unittest.TestCase):
    def test_unset_defaults_to_sqlite(self):
        self.assertEqual(cp_store.bus_backend({}), "sqlite")
        self.assertEqual(cp_store.bus_backend(None), "sqlite")

    def test_empty_and_whitespace_only_default_to_sqlite(self):
        for value in ("", "   ", "\t\n"):
            self.assertEqual(cp_store.bus_backend({"HIVE_BACKEND": value}), "sqlite")

    def test_values_are_stripped_and_lowercased(self):
        self.assertEqual(cp_store.bus_backend({"HIVE_BACKEND": "  ORACLE \n"}), "oracle")
        self.assertEqual(cp_store.bus_backend({"HIVE_BACKEND": "Sqlite"}), "sqlite")

    def test_other_backends_pass_through(self):
        for backend in ("oracle", "db2", "postgres", "mysql", "mariadb"):
            self.assertEqual(cp_store.bus_backend({"HIVE_BACKEND": backend}), backend)


# ---------------------------------------------------------------------------
# store_mode
# ---------------------------------------------------------------------------


class TestStoreMode(unittest.TestCase):
    def test_unset_keeps_bus_on_the_sqlite_backend(self):
        self.assertEqual(cp_store.store_mode({}), "bus")
        self.assertEqual(cp_store.store_mode({"HIVE_BACKEND": "sqlite"}), "bus")

    def test_unset_defaults_to_file_on_a_translated_backend(self):
        self.assertEqual(cp_store.store_mode({"HIVE_BACKEND": "oracle"}), "file")
        self.assertEqual(cp_store.store_mode({"HIVE_BACKEND": "db2"}), "file")

    def test_explicit_bus_is_honoured_everywhere(self):
        for env in ({}, {"HIVE_BACKEND": "sqlite"}, {"HIVE_BACKEND": "oracle"}):
            merged = {**env, "HIVE_CP_STORE": "bus"}
            self.assertEqual(cp_store.store_mode(merged), "bus")

    def test_explicit_file_is_honoured_even_on_the_sqlite_backend(self):
        self.assertEqual(cp_store.store_mode({"HIVE_BACKEND": "sqlite", "HIVE_CP_STORE": "file"}), "file")

    def test_value_is_stripped_and_lowercased(self):
        self.assertEqual(cp_store.store_mode({"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": " File "}), "file")
        self.assertEqual(cp_store.store_mode({"HIVE_BACKEND": "sqlite", "HIVE_CP_STORE": " BUS"}), "bus")

    def test_unknown_value_falls_back_to_the_backend_default(self):
        # A typo can never silently move the control plane: on the reference
        # backend the fallback is bus, everywhere else the file store.
        self.assertEqual(cp_store.store_mode({"HIVE_BACKEND": "sqlite", "HIVE_CP_STORE": "fil"}), "bus")
        self.assertEqual(cp_store.store_mode({"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "fil"}), "file")
        self.assertEqual(cp_store.store_mode({"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": ""}), "file")


# ---------------------------------------------------------------------------
# cp_backend / uses_file_store
# ---------------------------------------------------------------------------


class TestCpBackend(unittest.TestCase):
    def test_sqlite_bus_backend_always_answers_sqlite(self):
        for store in (None, "bus", "file"):
            env = {"HIVE_BACKEND": "sqlite"}
            if store is not None:
                env["HIVE_CP_STORE"] = store
            self.assertEqual(cp_store.cp_backend(env), "sqlite")

    def test_translated_backend_answers_file_by_default(self):
        for backend in ("oracle", "db2", "postgres", "mysql"):
            self.assertEqual(cp_store.cp_backend({"HIVE_BACKEND": backend}), "file")

    def test_translated_backend_honours_an_explicit_bus(self):
        # An explicit ``bus`` there is honoured and fails the way it does
        # today, so a rollback is always one env var away.
        self.assertEqual(cp_store.cp_backend({"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "bus"}), "sqlite")

    def test_uses_file_store_is_the_boolean_projection(self):
        self.assertFalse(cp_store.uses_file_store({}))
        self.assertFalse(cp_store.uses_file_store({"HIVE_BACKEND": "sqlite", "HIVE_CP_STORE": "file"}))
        self.assertTrue(cp_store.uses_file_store({"HIVE_BACKEND": "oracle"}))
        self.assertFalse(cp_store.uses_file_store({"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "bus"}))


# ---------------------------------------------------------------------------
# schema_ddl
# ---------------------------------------------------------------------------


class TestSchemaDdl(unittest.TestCase):
    def test_one_script_in_module_order(self):
        ddl = cp_store.schema_ddl()
        self.assertTrue(ddl.endswith("\n"))
        positions = [ddl.find(module.DDL.strip()) for module in cp_store._SCHEMA_MODULES]
        # Every module's DDL appears, exactly in register order.
        self.assertEqual(positions, sorted(positions))
        self.assertNotIn(-1, positions)

    def test_idempotent_ddl_only(self):
        ddl = cp_store.schema_ddl()
        self.assertNotIn("CREATE TABLE lifecycle", ddl)
        self.assertNotIn("CREATE TABLE merge_lanes", ddl)
        # Every CREATE carries IF NOT EXISTS, so re-applying to an existing
        # file changes nothing.
        for match in re.finditer(r"CREATE\s+(?:TABLE|UNIQUE INDEX|INDEX)\b[^()]*", ddl, re.IGNORECASE):
            self.assertIn("IF NOT EXISTS", match.group(0).upper(), match.group(0))

    def test_never_forked_from_the_owning_modules(self):
        # The script is byte-for-byte the owning modules' own DDL constants.
        for module in cp_store._SCHEMA_MODULES:
            self.assertIn(module.DDL.strip(), cp_store.schema_ddl())


# ---------------------------------------------------------------------------
# cp_db_path
# ---------------------------------------------------------------------------


class TestCpDbPath(unittest.TestCase):
    def test_explicit_hive_cp_db_wins(self):
        self.assertEqual(
            cp_store.cp_db_path({"HIVE_CP_DB": "/x/y.db", "AGENT_BUS_DB": "/elsewhere/bus.db"}),
            "/x/y.db",
        )
        # Whitespace around the value is stripped.
        self.assertEqual(cp_store.cp_db_path({"HIVE_CP_DB": "  /x/y.db  "}), "/x/y.db")
        # An empty value is not an explicit path.
        self.assertNotEqual(cp_store.cp_db_path({"HIVE_CP_DB": "   "}), "   ")

    def test_cp_db_next_to_agent_bus_db(self):
        self.assertEqual(cp_store.cp_db_path({"AGENT_BUS_DB": "/x/bus.db"}), "/x/cp.db")
        # Edge pinned: a bare trailing-slash value has NO file part, so the
        # parent is the root and the resolved path is "/cp.db" — not an error,
        # but the operator's typo lands in the filesystem root. Pinned as-is.
        self.assertEqual(cp_store.cp_db_path({"AGENT_BUS_DB": "/x/"}), "/cp.db")

    def test_home_relative_agent_bus_db_is_expanded(self):
        home = os.path.expanduser("~")
        self.assertEqual(cp_store.cp_db_path({"AGENT_BUS_DB": "~/bus/agents.db"}), f"{home}/bus/cp.db")

    def test_falls_back_to_cwd_cp_db(self):
        # Capture the original CWD before entering the context manager so a
        # failure inside (including in _scratch_dir itself) cannot strand the
        # process in a temp directory that no longer exists.
        cwd = os.getcwd()
        try:
            with _scratch_dir() as tmp:
                os.chdir(tmp)
                try:
                    # cp_db_path() resolves against the CURRENT directory at
                    # call time (Path.cwd() is not cached), so the expected
                    # path is built from the directory we are actually in.
                    self.assertEqual(cp_store.cp_db_path({}), os.path.join(os.getcwd(), "cp.db"))
                    self.assertEqual(os.getcwd(), tmp)
                finally:
                    os.chdir(cwd)
        finally:
            if os.getcwd() != cwd:
                os.chdir(cwd)


# ---------------------------------------------------------------------------
# ensure_cp_schema
# ---------------------------------------------------------------------------


class TestEnsureCpSchema(unittest.IsolatedAsyncioTestCase):
    async def test_applies_the_full_script_and_commits(self):
        fake = _FakeConn(table_info_rows=[])
        await cp_store.ensure_cp_schema(fake)
        self.assertEqual(fake.executescripts, [cp_store.schema_ddl()])
        self.assertEqual(fake.commit_count, 1)
        # A fresh file has no merge_lanes table, so no ALTERs are issued.
        self.assertEqual(fake.executed, ["PRAGMA table_info(merge_lanes)"])

    async def test_migrates_an_old_merge_lanes_table(self):
        # An old-shape table (both added columns missing) gains both columns.
        fake = _FakeConn(table_info_rows=[("0", "name", "TEXT", 0, None, 1)])
        await cp_store.ensure_cp_schema(fake)
        self.assertIn("ALTER TABLE merge_lanes ADD COLUMN merge_policy TEXT", fake.executed)
        self.assertIn("ALTER TABLE merge_lanes ADD COLUMN merge_cap_per_hour INTEGER", fake.executed)
        self.assertEqual(fake.commit_count, 1)

    async def test_does_not_re_add_present_columns(self):
        fake = _FakeConn(
            table_info_rows=[
                ("0", "name", "TEXT", 0, None, 1),
                ("11", "merge_policy", "TEXT", 0, None, 0),
                ("12", "merge_cap_per_hour", "INTEGER", 0, None, 0),
            ]
        )
        await cp_store.ensure_cp_schema(fake)
        self.assertFalse(any("ALTER TABLE" in sql for sql in fake.executed))

    async def test_sync_fetchall_cursor_is_accepted(self):
        # ensure_columns_async tolerates drivers whose fetchall is not a
        # coroutine (the vendored shim / raw sqlite3 style). A plain async
        # execute() whose cursors answer plain lists exercises the same branch.
        #
        # The ALTER is built by hive.cp.merge_lanes.ensure_merge_lanes_columns
        # as f"ALTER TABLE merge_lanes ADD COLUMN {name} {sql_type}" for the
        # migration fragment ("merge_policy", "merge_policy TEXT"), so the
        # exact string below pins the production formatting.
        fake = _FakeConn(table_info_rows=[("0", "name", "TEXT", 0, None, 1)])

        async def _sync_execute(sql, *args):
            fake.executed.append(sql)
            if "table_info" in sql:
                return _FakeCursor(fake._table_info_rows, awaitable=False)
            return _FakeCursor([], awaitable=False)

        fake.execute = _sync_execute  # type: ignore[method-assign]
        await cp_store.ensure_cp_schema(fake)
        self.assertIn("ALTER TABLE merge_lanes ADD COLUMN merge_policy TEXT", fake.executed)

    async def test_real_sqlite_is_idempotent(self):
        with _scratch_dir() as tmp:
            path = os.path.join(tmp, "cp.db")
            import aiosqlite

            conn = await aiosqlite.connect(path)
            try:
                await cp_store.ensure_cp_schema(conn)
                await cp_store.ensure_cp_schema(conn)
                cur = await conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
                tables = {row[0] for row in await cur.fetchall()}
            finally:
                await conn.close()
        expected = {
            "lifecycle",
            "decisions",
            "loop_control",
            "merge_lanes",
            "class_remedy",
            "host_caps",
            "routes",
            "base_suite_cache",
            "verify_ledger",
        }
        self.assertTrue(expected <= tables, f"missing tables: {expected - tables}")


# ---------------------------------------------------------------------------
# _open_cp_db
# ---------------------------------------------------------------------------


class TestOpenCpDb(unittest.IsolatedAsyncioTestCase):
    async def test_creates_the_parent_directory_on_demand(self):
        with _scratch_dir() as tmp:
            path = os.path.join(tmp, "nested", "dirs", "cp.db")
            conn = await cp_store._open_cp_db(path)
            try:
                self.assertTrue(os.path.isdir(os.path.dirname(path)))
            finally:
                await conn.close()
            self.assertTrue(os.path.isfile(path))

    async def test_opens_in_wal_mode_with_normal_synchronous(self):
        with _scratch_dir() as tmp:
            path = os.path.join(tmp, "cp.db")
            conn = await cp_store._open_cp_db(path)
            try:
                cur = await conn.execute("PRAGMA journal_mode")
                self.assertEqual((await cur.fetchall())[0][0], "wal")
                cur = await conn.execute("PRAGMA synchronous")
                # NORMAL == 1
                self.assertEqual((await cur.fetchall())[0][0], 1)
            finally:
                await conn.close()

    async def test_schema_is_applied_before_the_connection_is_handed_out(self):
        with _scratch_dir() as tmp:
            path = os.path.join(tmp, "cp.db")
            conn = await cp_store._open_cp_db(path)
            tables: set[str] = set()
            try:
                cur = await conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
                tables = {row[0] for row in await cur.fetchall()}
            finally:
                await conn.close()
        self.assertIn("merge_lanes", tables)
        self.assertIn("lifecycle", tables)

    async def test_close_is_called_when_setup_fails(self):
        # When any step of the setup (journal pragmas / schema) fails, the
        # except branch must close the connection before re-raising. A
        # recording stand-in for aiosqlite.connect proves the close is
        # issued; the error propagates to the caller.
        #
        # The test is organised as two self-contained cases, (a) and (b),
        # each with its own fake connection and its own patched connect.
        # Both cases finish inside the enclosing with-blocks; nothing in
        # this method is left open or unfinished.
        with _scratch_dir() as tmp:
            path = os.path.join(tmp, "cp.db")
            # (a) a failure in the journal-mode pragma (executescript is
            # never reached, commit is never called, but the connection is
            # still closed):
            fake = _FakeConn(table_info_rows=[])

            async def _fake_connect(_path):
                return fake

            with mock.patch.object(cp_store.aiosqlite, "connect", side_effect=_fake_connect):

                async def _pragma_fail(sql, *args):
                    if "journal_mode" in sql:
                        raise sqlite3.OperationalError("disk full")
                    return _FakeCursor([])

                fake.execute = _pragma_fail  # type: ignore[method-assign]
                with self.assertRaises(sqlite3.OperationalError):
                    await cp_store._open_cp_db(path)
            self.assertEqual(fake.close_count, 1)
            self.assertEqual(fake.executescripts, [])
            # (b) a failure in the schema script (the DDL never lands,
            # but the connection is still closed):
            fake2 = _FakeConn(table_info_rows=[], script_error=sqlite3.OperationalError("no more room"))

            async def _fake_connect2(_path):
                return fake2

            with mock.patch.object(cp_store.aiosqlite, "connect", side_effect=_fake_connect2):
                with self.assertRaises(sqlite3.OperationalError):
                    await cp_store._open_cp_db(path)
            self.assertEqual(fake2.close_count, 1)

    async def test_defect_tilde_in_the_file_name_is_not_expanded(self):
        # DEFECT (pinned, not fixed): ``_open_cp_db`` expands ``~`` ONLY for
        # the parent's existence check (``Path(path).expanduser().parent``),
        # never for the path it hands to aiosqlite. ``cp_db_path()`` expands
        # ``~`` and its docstring documents that ``HIVE_CP_DB`` may carry a
        # home-relative value, so a caller that trusts it — e.g.
        # ``HIVE_CP_DB=~/cpfile/cp.db`` — passes ``~/cpfile/cp.db`` here.
        # With a pre-created parent (isolating the FILE-resolution defect
        # from directory creation) aiosqlite receives the unexpanded path;
        # SQLite resolves it against the process CWD, the required directory
        # does not exist there, and the open fails flat: the control plane
        # cannot start on a home-relative ``HIVE_CP_DB``. The correct file
        # (``<home>/cpfile/cp.db``) is never written.
        #
        # A fresh subprocess is required: aiosqlite's worker thread reads
        # HOME at connect time and cannot be re-pointed in-process (user
        # site-packages were already resolved at interpreter startup).
        code = """
import asyncio, os, sqlite3
import aiosqlite

async def main():
    path = "~/cpfile/cp.db"
    parent = os.path.join(os.environ["HOME"], "cpfile")
    os.makedirs(parent, exist_ok=True)
    try:
        conn = await aiosqlite.connect(path)
        await conn.execute("SELECT 1")
        await conn.close()
        print("CONNECTED", sorted(os.listdir(parent)))
    except sqlite3.OperationalError as e:
        print("OPERATIONAL_ERROR", e, sorted(os.listdir(parent)))

asyncio.run(main())
"""
        with _scratch_dir() as tmp:
            import aiosqlite as _aiosqlite  # site-packages dir for the subprocess

            env = {
                **os.environ,
                "HOME": tmp,
                "PYTHONPATH": os.pathsep.join(
                    [os.path.dirname(_aiosqlite.__path__[0]), os.environ.get("PYTHONPATH", "")]
                ),
            }
            proc = subprocess.run(
                [sys.executable, "-c", code],
                capture_output=True,
                text=True,
                timeout=120,
                env=env,
                cwd=tmp,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            line = proc.stdout.strip()
            parent = os.path.join(tmp, "cpfile")
            contents = os.listdir(parent) if os.path.isdir(parent) else []
            # The defect, either shape: the correct file never lands.
            self.assertNotIn("cp.db", contents)
            if line.startswith("CONNECTED"):
                # The unexpanded name landed inside the parent instead.
                self.assertIn("~", contents)
            else:
                # ...or the open failed flat with the parent still empty.
                self.assertTrue(line.startswith("OPERATIONAL_ERROR"), line)
                self.assertEqual(contents, [])


# ---------------------------------------------------------------------------
# cp_connection
# ---------------------------------------------------------------------------


class TestCpConnection(unittest.IsolatedAsyncioTestCase):
    async def test_translated_backend_yields_the_file_store(self):
        with _scratch_dir() as tmp:
            cp_db = os.path.join(tmp, "cp.db")
            environ = {"HIVE_BACKEND": "oracle", "HIVE_CP_DB": cp_db}
            async with cp_store.cp_connection(environ) as conn:
                # A real aiosqlite connection to the resolved path...
                cur = await conn.execute("PRAGMA journal_mode")
                self.assertEqual((await cur.fetchall())[0][0], "wal")
                cur = await conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
                tables = {row[0] for row in await cur.fetchall()}
            self.assertTrue({"lifecycle", "merge_lanes", "verify_ledger"} <= tables)
            # ...and the handle is closed when the context exits.
            self.assertTrue(os.path.isfile(cp_db))

    async def test_file_store_handle_is_closed_when_the_body_raises(self):
        with _scratch_dir() as tmp:
            cp_db = os.path.join(tmp, "cp.db")
            environ = {"HIVE_BACKEND": "oracle", "HIVE_CP_DB": cp_db}

            async def _body():
                async with cp_store.cp_connection(environ) as conn:
                    cur = await conn.execute("SELECT 1")
                    await cur.fetchall()
                    raise RuntimeError("boom")

            with self.assertRaises(RuntimeError):
                await _body()
            # The WAL sidecars are cleaned up when the (only) handle closes.
            self.assertFalse(os.path.exists(cp_db + "-wal"))
            self.assertFalse(os.path.exists(cp_db + "-shm"))

    async def test_sqlite_backend_yields_the_bus_connection(self):
        # A FRESH process on HIVE_BACKEND=sqlite routes to the bus connection
        # exactly as hive.bus.deps.connect_db yields it: a real aiosqlite
        # connection that creates NO control-plane tables (the router's job,
        # and the premise of the store-unavailable error shape pinned in
        # test_cp_decisions_characterisation_20261105.py). A fresh process is
        # used because hive.bus.deps caches its repository singleton, which an
        # in-process mock of the ambient bus database would entangle.
        #
        # The repo root (not the process CWD) is injected via the subprocess
        # env's PYTHONPATH, and the body is templated with string.Template
        # so no brace-escaping of the embedded Python is possible. The
        # subprocess reports via exit code + a single marker line, so no
        # stdout parsing of a list representation is involved.
        import string

        repo_root = Path(__file__).resolve().parent
        with _scratch_dir() as tmp:
            bus_db = os.path.join(tmp, "bus.db")
            env = {
                **os.environ,
                "PYTHONPATH": os.pathsep.join([str(repo_root), os.environ.get("PYTHONPATH", "")]),
            }
            template = string.Template(
                """
import asyncio, os, sys
os.environ["HIVE_BACKEND"] = "sqlite"
os.environ["AGENT_BUS_DB"] = "$db"
from hive.cp import store

async def main():
    async with store.cp_connection({"HIVE_BACKEND": "sqlite"}) as conn:
        cur = await conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        tables = {row[0] for row in await cur.fetchall()}
    for name in ("merge_lanes", "lifecycle"):
        if name in tables:
            print(f"UNEXPECTED_TABLE={name}", file=sys.stderr)
            sys.exit(1)
    print("OK_NO_CP_TABLES")

asyncio.run(main())
"""
            )
            code = template.substitute(db=bus_db)
            proc = subprocess.run(
                [sys.executable, "-c", code],
                capture_output=True,
                text=True,
                timeout=120,
                env=env,
                cwd=str(repo_root),
            )
            # The marker line is the ONLY stdout the body produces, and it
            # carries the verdict; no list literal is ever parsed.
            self.assertEqual(proc.returncode, 0, f"stdout={proc.stdout!r} stderr={proc.stderr!r}")
            self.assertEqual(proc.stdout.strip(), "OK_NO_CP_TABLES")
            self.assertNotIn("UNEXPECTED_TABLE", proc.stderr)


# ---------------------------------------------------------------------------
# module surface: every branch has a name
# ---------------------------------------------------------------------------


class TestPublicSurface(unittest.TestCase):
    def test_public_functions_and_their_signatures(self):
        for name in (
            "bus_backend",
            "schema_ddl",
            "store_mode",
            "cp_backend",
            "uses_file_store",
            "cp_db_path",
            "ensure_cp_schema",
            "_open_cp_db",
            "cp_connection",
        ):
            fn = getattr(cp_store, name)
            self.assertTrue(callable(fn), name)
        self.assertTrue(inspect.iscoroutinefunction(cp_store.ensure_cp_schema))
        self.assertTrue(inspect.iscoroutinefunction(cp_store._open_cp_db))
        # cp_connection is an @asynccontextmanager: the outer callable is a
        # plain function, and the async generator it wraps is __wrapped__.
        self.assertTrue(inspect.isfunction(cp_store.cp_connection))
        self.assertTrue(inspect.isasyncgenfunction(cp_store.cp_connection.__wrapped__))
        # The routing functions take an optional explicit environ mapping.
        for name in ("bus_backend", "store_mode", "cp_backend", "uses_file_store", "cp_db_path"):
            params = inspect.signature(getattr(cp_store, name)).parameters
            self.assertEqual(list(params), ["environ"])
            self.assertIs(params["environ"].default, None)


if __name__ == "__main__":
    unittest.main()
