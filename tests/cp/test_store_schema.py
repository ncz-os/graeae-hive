"""The dedicated control-plane file carries every control-plane table.

Fixture-shape guard for :mod:`hive.cp.store`: the DDL is reused from the
modules that own it, so the file store must be able to answer the one read
each module issues. Fails on the base (no ``hive/cp/store.py``) and guards
against a table added to a module but never to ``_SCHEMA_MODULES``.
"""

from __future__ import annotations

import asyncio
import os
import sqlite3
import tempfile
import unittest
from unittest import mock

from hive.cp import store

#: One read per control-plane module, as the module itself spells it.
PROBES = (
    "SELECT job_id, state FROM lifecycle LIMIT 1",
    "SELECT id, loop, mode FROM decisions LIMIT 1",
    "SELECT loop, mode, actions_per_hour FROM loop_control LIMIT 1",
    "SELECT name, repo, target FROM merge_lanes LIMIT 1",
    "SELECT id, state, triage_class FROM class_remedy LIMIT 1",
    "SELECT host, arch, cores FROM host_caps LIMIT 1",
    "SELECT id, model, saturated_until FROM routes LIMIT 1",
    "SELECT repo, tip_sha FROM base_suite_cache LIMIT 1",
)


class FileStoreSchemaTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.path = os.path.join(self._td.name, "cp.db")
        env = mock.patch.dict(os.environ, {"HIVE_CP_DB": self.path, "HIVE_BACKEND": "oracle"})
        env.start()
        self.addCleanup(env.stop)

    def test_file_store_has_every_control_plane_table(self):
        async def scenario():
            async with store.cp_connection() as conn:
                for probe in PROBES:
                    async with conn.execute(probe) as cur:
                        self.assertEqual(await cur.fetchall(), [], probe)

        asyncio.run(scenario())
        with sqlite3.connect(self.path) as conn:
            tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
        self.assertLessEqual({"lifecycle", "decisions", "loop_control"}, tables)
        self.assertEqual(mode.lower(), "wal")


if __name__ == "__main__":
    unittest.main()
