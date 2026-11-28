"""The review dispatch closes an empty-diff row instead of creating a review child.

Operator 2026-11-10: "before dispatching a review, if head is already in the
base (or the diff is empty) close the review as nothing-to-review/merged with
evidence instead of running zoder".  The dispatch is the one review dispatch
(`needs-review-followup:<job>`), so the close lives here: the row lands ``done``
with ``closure_evidence`` and NO review child is ever created -- zoder never
runs on an empty diff again.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from pathlib import Path

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus
from hive.bus.domain.review_dispatch import dispatch_needs_review
from hive.persistence.sqlite import SqliteHiveRepository

MARKER = "review incomplete: no review chunks were generated"


class EmptyDiffDispatchCloseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "close.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _insert(self, job_id, *, status, kind="fix:test", result=None, parent=None, key=None, description=""):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, status, started_at, claimed_model, repo, result, dedup_hash, description) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    "urn:s",
                    parent,
                    kind,
                    status,
                    time.time(),
                    "qwen38",
                    "graeae-hive",
                    json.dumps(result) if result is not None else None,
                    key,
                    description,
                ),
            )
            await tx.commit()

    async def _dispatch(self, job_id="job-1"):
        async with self.repo.connection() as tx:
            out = await dispatch_needs_review(tx, self.repo, job_id, now=time.time())
            await tx.commit()
        return out

    async def _row(self, job_id="job-1"):
        async with self.repo.connection() as tx:
            _t, rows = await self.repo.list_jobs(tx, limit=1000)
        return next(r for r in rows if r["id"] == job_id)

    async def _children(self, job_id="job-1"):
        async with self.repo.connection() as tx:
            _t, rows = await self.repo.list_jobs(tx, parent_job_id=job_id, limit=50)
        return rows

    def _result(self, row):
        raw = row.get("result")
        return json.loads(raw) if isinstance(raw, str) and raw else (raw or {})

    async def test_the_empty_delivery_row_closes_and_no_child_is_created(self):
        await self._insert(
            "job-1",
            status="needs-review",
            result={"commits": [], "files_changed": [], "head_sha": "a" * 40, "base_sha": "a" * 40},
        )
        out = await self._dispatch()
        self.assertIsNone(out)
        row = await self._row()
        self.assertEqual(row["status"], "done")
        evidence = self._result(row).get("closure_evidence") or {}
        self.assertEqual(evidence.get("reason"), "nothing_to_review")
        self.assertEqual(evidence.get("head_sha"), "a" * 40)
        self.assertEqual(await self._children(), [])

    async def test_the_marker_row_closes_and_no_child_is_created(self):
        await self._insert(
            "job-1",
            status="needs-review",
            result={"error": MARKER, "head_sha": "b" * 40, "commits": [{"sha": "b" * 40}], "files_changed": ["x.py"]},
        )
        out = await self._dispatch()
        self.assertIsNone(out)
        row = await self._row()
        self.assertEqual(row["status"], "done")
        self.assertEqual((self._result(row).get("closure_evidence") or {}).get("reason"), "nothing_to_review")
        self.assertEqual(await self._children(), [])

    async def test_the_merged_fact_closes_as_merged_into_target(self):
        await self._insert(
            "job-1",
            status="needs-review",
            result={"head_merged_into_target": True, "head_sha": "c" * 40, "commits": [{"sha": "c" * 40}]},
        )
        out = await self._dispatch()
        self.assertIsNone(out)
        row = await self._row()
        self.assertEqual(row["status"], "done")
        self.assertEqual((self._result(row).get("closure_evidence") or {}).get("reason"), "merged_into_target")

    async def test_a_dead_review_child_that_found_nothing_closes_the_parent(self):
        # live shape (FB1008, 2026-11-10): the parent delivered commits; the
        # review child's zoder run found the review diff empty ("no review
        # chunks were generated") and died -- the retry must close, not re-run.
        await self._insert(
            "job-1",
            status="needs-review",
            result={"head_sha": "d" * 40, "commits": [{"sha": "d" * 40}], "files_changed": ["x.py"]},
        )
        await self._insert(
            "c0",
            status="failed",
            parent="job-1",
            kind="review:fix:test",
            result={"error": MARKER, "head_sha": "d" * 40},
            key="k0",
            description=f"READ-ONLY review. Review branch x at HEAD {'d' * 40} against base y.",
        )
        out = await self._dispatch()
        self.assertIsNone(out)
        row = await self._row()
        self.assertEqual(row["status"], "done")
        self.assertEqual((self._result(row).get("closure_evidence") or {}).get("reason"), "nothing_to_review")

    async def test_a_delivered_row_still_gets_its_review(self):
        await self._insert(
            "job-1",
            status="needs-review",
            result={"head_sha": "e" * 40, "base_sha": "f" * 40, "commits": [{"sha": "e" * 40}], "files_changed": ["x.py"]},
        )
        out = await self._dispatch()
        self.assertTrue(out)
        row = await self._row()
        self.assertEqual(row["status"], "needs-review")
        kids = await self._children()
        self.assertEqual(len(kids), 1)
        self.assertTrue(str(kids[0]["kind"]).startswith("review:"))
        self.assertEqual((self._result(row).get("auto_review_job_id")), out)

    async def test_a_dead_review_child_of_an_older_head_does_not_close_the_new_head(self):
        await self._insert(
            "job-1",
            status="needs-review",
            result={"head_sha": "e" * 40, "base_sha": "f" * 40, "commits": [{"sha": "e" * 40}], "files_changed": ["x.py"]},
        )
        await self._insert(
            "c0",
            status="failed",
            parent="job-1",
            kind="review:fix:test",
            result={"error": MARKER, "head_sha": "0" * 40},
            key="k0",
            description=f"READ-ONLY review. Review branch x at HEAD {'0' * 40} against base y.",
        )
        out = await self._dispatch()
        self.assertTrue(out)  # a fresh review of the NEW head, not a close


if __name__ == "__main__":
    unittest.main()
