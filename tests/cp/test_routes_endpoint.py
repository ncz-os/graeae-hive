"""``GET /v1/cp/routes``: anonymous, read-only, roster merged with the ledger when one exists."""

from __future__ import annotations

import asyncio
import os
import sqlite3
import tempfile
import unittest
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.cp import routes as cp_routes  # noqa: E402


class RoutesEndpointTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.db_path = os.path.join(self._td.name, "routes.db")
        env = mock.patch.dict(os.environ, {"AGENT_BUS_DB": self.db_path, "HIVE_BACKEND": "sqlite"})
        env.start()
        self.addCleanup(env.stop)
        repo = mock.patch.object(_deps, "_HIVE_REPO", None)
        repo.start()
        self.addCleanup(repo.stop)
        asyncio.run(hive_repo().init())

    def _get(self, path):
        async def _do():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.get(path)
                return r.status_code, r.json()

        return asyncio.run(_do())

    def test_anonymous_read_lists_roster_routes_without_a_ledger(self):
        code, body = self._get("/v1/cp/routes")
        self.assertEqual(code, 200)
        self.assertEqual(body["v"], cp_routes.SCHEMA_VERSION)
        self.assertFalse(body["ledger"]["present"])
        ids = {r["id"] for r in body["routes"]}
        self.assertIn("deepseek-flash", ids)
        for route in body["routes"]:
            self.assertIn(route["price_source"], (None, cp_routes.PRICE_SOURCE_REGISTRY))
            self.assertIn("saturated_until", route)
            self.assertIn("burned_until", route)
            self.assertIn("headroom", route)
        # Listing never creates the ledger table.
        with sqlite3.connect(self.db_path) as conn:
            tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertNotIn("routes", tables)

    def test_ledger_rows_overlay_the_roster_when_the_table_exists(self):
        with sqlite3.connect(self.db_path) as conn:
            ledger = cp_routes.RouteLedger(conn)
            ledger.seed(cp_routes.routes_from_roster())
            burned = ledger.record_signal("deepseek-flash", 402, "insufficient credit", now=1.0e12)
            conn.commit()
        code, body = self._get("/v1/cp/routes")
        self.assertEqual(code, 200)
        self.assertTrue(body["ledger"]["present"])
        row = next(r for r in body["routes"] if r["id"] == "deepseek-flash")
        self.assertAlmostEqual(row["burned_until"], burned.burned_until)
        self.assertEqual(row["last_signal"], cp_routes.QUOTA)
        self.assertEqual(row["headroom"], 0)


if __name__ == "__main__":
    unittest.main()


def test_unreadable_roster_degrades_to_an_empty_listing(monkeypatch):
    import asyncio

    from hive.bus.routers import cp_routes
    from hive.cp import routes as cp_routes_mod

    def boom(*a, **k):
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(cp_routes_mod, "routes_from_roster", boom)

    class _Tx:
        async def execute(self, *a, **k):
            raise RuntimeError("no table")

    class _Conn:
        async def __aenter__(self):
            return _Tx()

        async def __aexit__(self, *a):
            return False

    conn = _Conn()
    monkeypatch.setattr(cp_routes, "cp_connection", lambda: conn)
    out = asyncio.run(cp_routes.build_routes(now=1.0))
    assert out["routes"] == [] and "PermissionError" in out["roster_error"]
