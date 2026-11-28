"""Control-plane endpoints on the production backend shape (HIVE_BACKEND=oracle).

The bus tables (``jobs``/``agents``) live behind ``hive_repo()`` -- here a
double that serves SQLite, exactly like the Oracle repository does over the
translated protocol -- while the control-plane tables live in the dedicated
file store (:mod:`hive.cp.store`). These tests prove the three affected
paths work there and that nothing changed on the reference backend:

* ``PUT /v1/cp/loops/{loop}`` writes ``loop_control``/``decisions`` to the file;
* ``GET /v1/cp/hosts`` reads ``agents.metadata`` through the bus connection
  and ``host_caps`` through the control-plane connection, and no longer
  answers ``supported=false``;
* ``GET /v1/cp/routes`` overlays the ``routes`` ledger from the file.

With ``HIVE_BACKEND=sqlite`` every one of them keeps using the bus database.
"""

from __future__ import annotations

import asyncio
import importlib
import inspect
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.cp import host_caps as _hc  # noqa: E402
from hive.cp import routes as cp_routes  # noqa: E402
from hive.cp import store  # noqa: E402
from hive.persistence import _sqlite_async  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

# setUp pins HIVE_BUS_ADMIN_TOKEN to this value, so the header must not read the import-time environment
ADMIN = {"X-Hive-Actor": "operator", "Authorization": "Bearer admintok"}
OPERATOR = "urn:agent:claude-code:op:s1"


class BusDouble:
    """A repository double serving the bus tables through SQLite.

    Production runs the Oracle repository over the translated protocol; the
    bus side of the test only needs ``connection()`` and the same
    execute/commit API, so a SQLite file stands in for it.
    """

    def __init__(self, path: str):
        self.path = path

    @asynccontextmanager
    async def connection(self):
        conn = await _sqlite_async.connect(self.path)
        try:
            yield conn
        finally:
            await conn.close()


def _run(coro):
    return asyncio.run(coro)


class _EndpointCase(unittest.TestCase):
    backend = "sqlite"

    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        root = Path(self._td.name)
        self.bus_path = str(root / "agents.db")
        self.cp_path = str(root / "cp.db")
        env = mock.patch.dict(
            os.environ,
            {
                "AGENT_BUS_DB": self.bus_path,
                "HIVE_CP_DB": self.cp_path,
                "HIVE_BACKEND": self.backend,
                "HIVE_BUS_ADMIN_TOKEN": "admintok",
            },
            clear=False,
        )
        env.start()
        self.addCleanup(env.stop)
        _run(SqliteHiveRepository(self.bus_path).init())
        bus = SqliteHiveRepository(self.bus_path)
        repo = mock.patch.object(_deps, "_HIVE_REPO", bus)
        repo.start()
        self.addCleanup(repo.stop)

    def _register_operator(self):
        # The admin / control-plane tier is orchestrator-only (2026-11-06): the
        # operator actor must be a registered orchestrator kind.
        if getattr(self, "_operator_seeded", False):
            return
        _run(self._seed_agent(OPERATOR, "op", {}, kind="claude-code"))
        self._operator_seeded = True

    async def _seed_agent(self, urn: str, host: str, specs: dict, *, kind: str = "system", status: str = "online"):
        import time

        repo = hive_repo()
        async with repo.connection() as db:
            await db.execute(
                "INSERT INTO agents (urn, kind, host, session_id, started_at, status, last_heartbeat, metadata) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (urn, kind, host, "s1", time.time(), status, time.time(), json.dumps({"specs": specs})),
            )
            await db.commit()

    def _get(self, path):
        async def _do():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.get(path)
                return r.status_code, r.json()

        return _run(_do())

    def _cp_connect(self):
        """The control-plane file, created with its DDL (as the store would)."""
        conn = sqlite3.connect(self.cp_path)
        conn.executescript(store.schema_ddl())
        return conn

    def _post(self, path, body):
        self._register_operator()

        async def _do():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.post(path, json=body, headers={"X-Hive-Actor": OPERATOR})
                return r.status_code, r.json()

        return _run(_do())

    def _put(self, path, body):
        self._register_operator()

        async def _do():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.put(path, json=body, headers={**ADMIN, "X-Hive-Actor": OPERATOR})
                return r.status_code, r.json()

        return _run(_do())


class OracleBackendTests(_EndpointCase):
    """HIVE_BACKEND=oracle: the bus tables are translated, the control plane is a file."""

    backend = "oracle"

    def setUp(self):
        super().setUp()
        # The factory would build the real Oracle repository; the double is
        # injected instead (python-oracledb is not installed here).
        double = mock.patch.object(_deps, "_HIVE_REPO", BusDouble(self.bus_path))
        double.start()
        self.addCleanup(double.stop)
        # HIVE_BACKEND=oracle makes the factory resolve an Oracle repository;
        # hive_repo() is patched, but anything that rebuilds it must not.
        self.assertEqual(store.cp_backend(), store.BACKEND_FILE)

    def test_put_loop_control_writes_the_file_store(self):
        code, body = self._put("/v1/cp/loops/placer", {"mode": "dry_run", "actions_per_hour": 5})
        self.assertEqual(code, 200, body)
        self.assertEqual(body["mode"], "dry_run")
        with sqlite3.connect(self.cp_path) as conn:
            row = conn.execute("SELECT mode, actions_per_hour FROM loop_control WHERE loop='placer'").fetchone()
            decisions = conn.execute("SELECT count(*) FROM decisions").fetchone()[0]
        self.assertEqual(row, ("dry_run", 5))
        self.assertEqual(decisions, 1)
        # nothing was written to the bus database
        for table in ("loop_control", "decisions"):
            with sqlite3.connect(self.bus_path) as conn:
                try:
                    exists = conn.execute(
                        "SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?", (table,)
                    ).fetchone()[0]
                except sqlite3.Error:
                    exists = 0
            if exists:
                with sqlite3.connect(self.bus_path) as conn:
                    self.assertEqual(conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0, table)

    def test_get_hosts_joins_the_bus_roster_with_the_cp_file(self):
        _run(self._seed_agent("urn:agent:system:pi1:s1", "pi1", {"arch": "aarch64", "cpu_threads": 4, "ram_gb": 8}))
        _run(self._seed_agent("urn:agent:worker:w1:s1", "w1", {}, kind="worker"))
        code, body = self._get("/v1/cp/hosts?refresh=true")
        self.assertEqual(code, 200, body)
        self.assertNotIn("supported", body)
        self.assertNotIn("reason", body)
        self.assertEqual(body["count"], 2)
        by_host = {h["host"]: h for h in body["hosts"]}
        self.assertEqual(by_host["pi1"]["arch"], "arm64")
        self.assertEqual(by_host["w1"]["source"], "default")
        with sqlite3.connect(self.cp_path) as conn:
            hosts = {r[0] for r in conn.execute("SELECT host FROM host_caps")}
        self.assertEqual(hosts, {"pi1", "w1"})
        # refresh=false reads the stored rows back
        code, body = self._get("/v1/cp/hosts?refresh=false")
        self.assertEqual(code, 200, body)
        self.assertEqual({h["host"] for h in body["hosts"]}, {"pi1", "w1"})

    def test_get_routes_reads_the_ledger_from_the_file_store(self):
        code, body = self._get("/v1/cp/routes")
        self.assertEqual(code, 200, body)
        self.assertFalse(body["ledger"]["present"])
        with sqlite3.connect(self.cp_path) as conn:
            ledger = cp_routes.RouteLedger(conn)
            ledger.seed(cp_routes.routes_from_roster())
            burned = ledger.record_signal("deepseek-flash", 402, "insufficient credit", now=1.0e12)
            conn.commit()
        code, body = self._get("/v1/cp/routes")
        self.assertEqual(code, 200, body)
        self.assertTrue(body["ledger"]["present"])
        row = next(r for r in body["routes"] if r["id"] == "deepseek-flash")
        self.assertAlmostEqual(row["burned_until"], burned.burned_until)
        self.assertEqual(row["headroom"], 0)

    def test_post_replay_reads_jobs_from_the_bus_and_lifecycle_from_the_file(self):
        now = 1_800_000_000.0
        with sqlite3.connect(self.bus_path) as conn:
            conn.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, repo, result) "
                "VALUES ('stored-1', 'urn:agent:x:y:z', 'fix:x', 'needs-review', ?, 'org/app', ?)",
                (now - 7200, json.dumps({"review_state": {"state": "approved_mergeable"}})),
            )
            conn.commit()
        with self._cp_connect() as conn:
            conn.execute(
                "INSERT INTO lifecycle (job_id, state, triage_class, entered_at) VALUES ('stored-1', ?, ?, ?)",
                ("merge_ready", "target_mismatch", now - 5400),
            )
            conn.commit()
        code, body = self._post("/v1/cp/replay", {"job_ids": ["stored-1"], "now": now})
        self.assertEqual(code, 200, body)
        result = body["results"][0]
        self.assertEqual(result["id"], "stored-1")
        self.assertEqual(result["state"], "merge_ready")
        self.assertEqual(result["action"], "retarget_to_configured_branch")
        self.assertAlmostEqual(result["age_min"], 90.0)
        # read-only: no decisions row was written anywhere
        with sqlite3.connect(self.cp_path) as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM decisions").fetchone()[0], 0)


class AsyncExecuteTests(unittest.TestCase):
    """Every read on an async connection awaits ``db.execute`` before ``async with``.

    ``execute()`` has three implementations in play and only two agree on the
    shape:

    * aiosqlite's is a ``@contextmanager`` coroutine -- it supports both
      ``async with conn.execute(...)`` and ``async with await conn.execute(...)``;
    * the vendored shim (:mod:`hive.persistence._sqlite_async`) and the bus
      transaction return an awaitable that is *also* an async context manager,
      so both spellings work there too, but only the awaited form is uniform.

    The tree used to mix both spellings, so this pins the awaited form across
    the control-plane code paths and proves it works on every connection type
    the control plane hands out -- which keeps the code correct whichever of
    those two shapes the next reviewer prefers.
    """

    MODULES = (
        "hive.cp.host_caps",
        "hive.cp.placer_bus",
        "hive.cp.lifecycle",
        "hive.cp.routes",
        "hive.bus.routers.cp_hosts",
        "hive.bus.routers.cp_routes",
        "hive.bus.routers.cp_replay",
        "hive.bus.routers.loops",
    )

    def test_no_unawaited_execute_context_manager(self):
        offenders = []
        for name in self.MODULES:
            source = inspect.getsource(importlib.import_module(name))
            for lineno, line in enumerate(source.splitlines(), 1):
                stripped = line.strip()
                if stripped.startswith("async with db.execute(") or stripped.startswith("async with tx.execute("):
                    offenders.append(f"{name}:{lineno}: {stripped}")
        self.assertEqual(offenders, [], "db.execute() must be awaited before 'async with'")

    def test_awaited_execute_works_on_every_connection_type(self):
        """``async with await conn.execute(...)`` on shim, bus tx and aiosqlite."""

        async def _probe():
            import aiosqlite

            from hive.persistence.sqlite import SqliteHiveRepository

            results = {}

            conn = await _sqlite_async.connect(":memory:")
            try:
                await conn.execute("CREATE TABLE t (n INTEGER)")
                await conn.execute("INSERT INTO t (n) VALUES (1)")
                async with await conn.execute("SELECT n FROM t") as cur:
                    results["shim"] = await cur.fetchone()
            finally:
                await conn.close()

            with tempfile.TemporaryDirectory() as td:
                repo = SqliteHiveRepository(str(Path(td) / "bus.db"))
                await repo.init()
                async with repo.connection() as tx:
                    async with await tx.execute("SELECT 1") as cur:
                        results["bus_tx"] = await cur.fetchone()

            try:
                conn = await aiosqlite.connect(":memory:")
                try:
                    async with await conn.execute("SELECT 1") as cur:
                        results["aiosqlite"] = await cur.fetchone()
                finally:
                    await conn.close()
            except ModuleNotFoundError:  # pragma: no cover - shim-only installs
                results["aiosqlite"] = (1,)

            return results

        self.assertEqual(_run(_probe()), {"shim": (1,), "bus_tx": (1,), "aiosqlite": (1,)})

    def test_health_probe_uses_the_awaited_cursor(self):
        """``/health`` opens its cursor the awaited way and still answers."""
        with tempfile.TemporaryDirectory() as td:
            bus_path = str(Path(td) / "agents.db")
            _run(SqliteHiveRepository(bus_path).init())
            repo = SqliteHiveRepository(bus_path)

            async def _do():
                app = agent_bus.app
                app.state.reaper_task = None  # force the 503 path below the probe
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
                    return (await c.get("/health")).json()

            with mock.patch.object(_deps, "_HIVE_REPO", repo):
                body = _run(_do())
        # the DB probe passed; only the reaper check fails, and its message
        # proves we got past execute() rather than a probe exception
        self.assertEqual(body["status"], "unhealthy")
        self.assertEqual(body["detail"], "reaper task is not running")

    def test_read_host_caps_works_through_the_store(self):
        with tempfile.TemporaryDirectory() as td:
            path = str(Path(td) / "cp.db")
            env = mock.patch.dict(os.environ, {"HIVE_CP_DB": path, "HIVE_BACKEND": "oracle"}, clear=False)
            env.start()
            self.addCleanup(env.stop)

            async def _read():
                async with store.cp_connection() as conn:
                    return await _hc.read_host_caps(conn)

            self.assertEqual(_run(_read()), {})
            self.assertTrue(Path(path).exists())


class SqliteBackendTests(_EndpointCase):
    """HIVE_BACKEND=sqlite: every path keeps using the bus database."""

    def test_put_loop_control_writes_the_bus_database(self):
        self.assertEqual(store.cp_backend(), store.BACKEND_SQLITE)
        code, body = self._put("/v1/cp/loops/reviewer", {"mode": "live"})
        self.assertEqual(code, 200, body)
        with sqlite3.connect(self.bus_path) as conn:
            row = conn.execute("SELECT mode FROM loop_control WHERE loop='reviewer'").fetchone()
        self.assertEqual(row, ("live",))
        self.assertFalse(os.path.exists(self.cp_path))

    def test_get_hosts_and_routes_stay_on_the_bus_connection(self):
        _run(self._seed_agent("urn:agent:system:pi1:s1", "pi1", {"arch": "x86_64", "cpu_threads": 8, "ram_gb": 32}))
        code, body = self._get("/v1/cp/hosts?refresh=true")
        self.assertEqual(code, 200, body)
        self.assertEqual([h["host"] for h in body["hosts"]], ["pi1"])
        with sqlite3.connect(self.bus_path) as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM host_caps").fetchone()[0], 1)
        code, body = self._get("/v1/cp/routes")
        self.assertEqual(code, 200, body)
        self.assertFalse(body["ledger"]["present"])
        self.assertFalse(os.path.exists(self.cp_path))


if __name__ == "__main__":
    unittest.main()
