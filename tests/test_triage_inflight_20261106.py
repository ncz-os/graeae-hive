"""Rows with a review or verify job in flight show it on the board (operator 2026-11-06).

The board said '13 waiting for review, 0 checking' while review and verify children were claimed:
the triage view only read the legacy doctor's doctor_next field and never looked at children.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus
from hive.bus.routers import live_status
from hive.core import triage_view
from hive.persistence.sqlite import SqliteHiveRepository

NOW = 1_800_000_000.0


def _row(**over):
    row = {
        "id": "p1",
        "status": "needs-review",
        "kind": "build:zeroclaw",
        "repo": "graeae-hive",
        "started_at": NOW - 600,
        "result": {},
    }
    row.update(over)
    return row


class ClassifyTests(unittest.TestCase):
    def test_live_review_child_is_reviewing(self):
        t = triage_view.classify(
            _row(),
            now=NOW,
            live_child={
                "kind": "review:build:zeroclaw",
                "status": "claimed",
                "preferred_models": ["muse-spark-1.3-contributor"],
            },
        )
        self.assertEqual(t["category"], triage_view.REVIEWING)
        self.assertEqual(t["model"], "muse-spark-1.3-contributor")

    def test_live_verify_child_is_checking(self):
        t = triage_view.classify(
            _row(),
            now=NOW,
            live_child={"kind": "verify:build:zeroclaw", "status": "queued", "claimed_model": "hydra-verifier"},
        )
        self.assertEqual(t["category"], triage_view.VERIFYING)
        self.assertEqual(t["model"], "hydra-verifier")
        self.assertEqual(t["model_role"], "verifier")
        self.assertIn("verify", t["sub"])

    def test_no_child_keeps_the_old_category(self):
        self.assertEqual(triage_view.classify(_row(), now=NOW)["category"], triage_view.NEW)

    def test_lane_b_wins_over_a_child(self):
        t = triage_view.classify(
            _row(repo="riskyeats"), now=NOW, live_child={"kind": "review:build:zeroclaw", "status": "claimed"}
        )
        self.assertEqual(t["category"], triage_view.LANE_B)

    def test_reviewing_is_a_listed_category(self):
        self.assertIn(triage_view.REVIEWING, [c["key"] for c in triage_view.CATEGORIES])
        self.assertIn(triage_view.REVIEWING, triage_view.counts([]))

    def test_triage_rows_uses_children_by_parent(self):
        rows = triage_view.triage_rows([_row()], now=NOW, children={"p1": {"kind": "review:x", "status": "claimed"}})
        self.assertEqual(rows[0]["triage"]["category"], triage_view.REVIEWING)


class BuildTriageTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "t.db"))
        await self.repo.init(agent_bus.SCHEMA)
        async with self.repo.connection() as tx:
            rows = [
                ("p1", None, "build:zeroclaw", "needs-review"),
                ("c1", "p1", "review:build:zeroclaw", "claimed"),
                ("p2", None, "build:zeroclaw", "needs-review"),
                ("c2", "p2", "verify:build:zeroclaw", "queued"),
                ("p3", None, "build:zeroclaw", "needs-review"),
            ]
            for jid, parent, kind, st in rows:
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, status, started_at, repo, result) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (jid, "urn:s", parent, kind, st, time.time() - 60, "graeae-hive", json.dumps({})),
                )
            await tx.commit()

    async def test_build_triage_marks_rows_with_children_in_flight(self):
        with mock.patch.object(live_status, "hive_repo", lambda: self.repo):
            out = await live_status.build_triage(100)
        cats = {r["id"]: r["triage"]["category"] for r in out["rows"]}
        self.assertEqual(cats["p1"], triage_view.REVIEWING)
        self.assertEqual(cats["p2"], triage_view.VERIFYING)
        self.assertEqual(cats["p3"], triage_view.NEW)
        self.assertEqual(out["counts"][triage_view.REVIEWING], 1)


if __name__ == "__main__":
    unittest.main()
