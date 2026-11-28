"""Tests for the two new anonymous control-plane listings.

``GET /v1/cp/decisions`` (newest first, loop/job filters, max 500) and
``GET /v1/cp/loops`` (modes, budgets, heartbeats, last tick). Both are reads
like the other listings: no credential, and neither one creates a table.
"""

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
from hive.bus.routers import cp_decisions  # noqa: E402
from hive.cp.lifecycle import DDL  # noqa: E402


class CpReadEndpointsTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.db_path = os.path.join(self._td.name, "cp.db")
        env = mock.patch.dict(os.environ, {"AGENT_BUS_DB": self.db_path, "HIVE_BACKEND": "sqlite"})
        env.start()
        self.addCleanup(env.stop)
        repo = mock.patch.object(_deps, "_HIVE_REPO", None)
        repo.start()
        self.addCleanup(repo.stop)
        asyncio.run(hive_repo().init())

    def _get(self, path, params=None):
        async def _do():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.get(path, params=params)
                return r.status_code, r.json()

        return asyncio.run(_do())

    def _seed(self):
        conn = sqlite3.connect(self.db_path)
        conn.executescript(DDL)
        for i in range(6):
            conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, "
                "created_at) VALUES (?, ?, ?, 'r', 'wait', 'automatic', 'dry_run', '{}', '{}', ?)",
                (f"d{i}", f"j{i % 3}", "placer" if i < 4 else "reviewer", float(1000 + i)),
            )
        conn.execute(
            "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, window_started_at, "
            "heartbeat_at, updated_at) VALUES ('placer', 'dry_run', 25, 3, 990.0, 995.0, 995.0)"
        )
        conn.commit()
        conn.close()

    def test_decisions_is_newest_first_and_filters(self):
        self._seed()
        code, body = self._get("/v1/cp/decisions")
        self.assertEqual(code, 200)
        self.assertEqual(body["count"], 6)
        self.assertEqual([d["id"] for d in body["decisions"]], ["d5", "d4", "d3", "d2", "d1", "d0"])
        self.assertEqual(body["decisions"][0]["loop"], "reviewer")
        self.assertEqual(body["loops"], ["placer", "reviewer"])
        self.assertEqual(body["last_tick"], 1005.0)
        code, body = self._get("/v1/cp/decisions", {"loop": "placer"})
        self.assertEqual(code, 200)
        self.assertEqual(body["count"], 4)
        code, body = self._get("/v1/cp/decisions", {"job_id": "j1"})
        self.assertEqual(body["count"], 2)
        code, body = self._get("/v1/cp/decisions", {"limit": 0})
        self.assertEqual(code, 422)
        code, body = self._get("/v1/cp/decisions", {"limit": 501})
        self.assertEqual(code, 422)
        code, body = self._get("/v1/cp/decisions", {"limit": 2})
        self.assertEqual([d["id"] for d in body["decisions"]], ["d5", "d4"])

    def test_loops_lists_every_known_loop_with_defaults(self):
        self._seed()
        code, body = self._get("/v1/cp/loops")
        self.assertEqual(code, 200)
        rows = {row["loop"]: row for row in body["loops"]}
        self.assertEqual(set(rows), set(body["known_loops"]))
        self.assertEqual(rows["placer"]["mode"], "dry_run")
        self.assertEqual(rows["placer"]["actions_per_hour"], 25)
        self.assertEqual(rows["placer"]["actions_in_window"], 3)
        self.assertEqual(rows["placer"]["heartbeat_at"], 995.0)
        self.assertEqual(rows["reviewer"]["mode"], "off")
        self.assertIsNone(rows["reviewer"]["heartbeat_at"])
        self.assertEqual(body["last_tick"], 1005.0)

    def test_empty_store_is_an_empty_listing_never_a_500(self):
        """The bus init creates the control-plane tables; empty is an answer, not an error."""
        code, body = self._get("/v1/cp/decisions")
        self.assertEqual(code, 200)
        self.assertEqual(body["count"], 0)
        self.assertEqual(body["decisions"], [])
        self.assertIsNone(body["last_tick"])
        code, body = self._get("/v1/cp/loops")
        self.assertEqual(code, 200)
        self.assertEqual({row["mode"] for row in body["loops"]}, {"off"})
        self.assertTrue(all(not row["configured"] for row in body["loops"]))

    def test_last_tick_tolerates_degenerate_aggregate_rows(self):
        """A store may answer no rows, a NULL row, or a row with no columns: all mean "no tick"."""
        for rows in ([], [(None,)], [None], [()]):
            self.assertIsNone(cp_decisions._last_tick(rows))
        self.assertEqual(cp_decisions._last_tick([(1005.0,)]), 1005.0)

    def test_an_aggregate_that_answers_no_rows_is_not_an_indexerror(self):
        """A back end may answer zero rows for ``SELECT MAX(...)``: that is "no tick", not a 500."""

        class _EmptyCursor:
            async def fetchall(self):
                return []

            async def execute(self, sql, *a):
                return self

        class _EmptyDb:
            async def execute(self, sql, *a):
                return _EmptyCursor()

            async def __aenter__(self):
                return self

            async def __aexit__(self, *a):
                return False

        with mock.patch.object(cp_decisions, "cp_connection", lambda **_: _EmptyDb()):
            code, body = self._get("/v1/cp/decisions")
            self.assertEqual(code, 200)
            self.assertEqual(body["decisions"], [])
            self.assertIsNone(body["last_tick"])
            code, body = self._get("/v1/cp/loops")
            self.assertEqual(code, 200)
            self.assertIsNone(body["last_tick"])
            self.assertEqual(len(body["loops"]), len(body["known_loops"]))

    def test_a_back_end_without_the_store_reports_store_present_false(self):
        """An explicit HIVE_CP_STORE=bus on a translated back end cannot read SQLite DDL: answer, never ORA-00942."""
        with mock.patch.dict(os.environ, {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "bus"}):
            code, body = self._get("/v1/cp/decisions")
        self.assertEqual(code, 200)
        self.assertFalse(body["store_present"])
        self.assertEqual(body["decisions"], [])
        with mock.patch.dict(os.environ, {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "bus"}):
            code, body = self._get("/v1/cp/loops")
        self.assertEqual(code, 200)
        self.assertFalse(body["store_present"])
        self.assertEqual(len(body["loops"]), len(body["known_loops"]))

    def test_a_translated_back_end_reads_the_dedicated_control_plane_file(self):
        cp_db = os.path.join(os.path.dirname(self.db_path), "cp-file-store.db")
        with mock.patch.dict(os.environ, {"HIVE_BACKEND": "oracle", "HIVE_CP_DB": cp_db}):
            code, body = self._get("/v1/cp/loops")
            self.assertEqual(code, 200)
            self.assertTrue(body["store_present"])
            code, body = self._get("/v1/cp/decisions")
            self.assertEqual(code, 200)
            self.assertTrue(body["store_present"])
            self.assertEqual(body["decisions"], [])


if __name__ == "__main__":
    unittest.main()
