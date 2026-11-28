"""A submitted-upstream row leaves the queue (INBOX 26, part 1).

The record is written twice on purpose: on the bus job (result.upstream_pr, so
the dashboard sees the PR) and in the control plane (the upstream_prs row and
the lifecycle state the triage view counts on).
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus
from hive.bus.routers import upstream as upstream_router
from hive.core import triage_view
from hive.cp import runner, upstream
from hive.cp.lifecycle import DDL
from hive.persistence.sqlite import SqliteHiveRepository

ACTOR = "urn:agent:opencode:operator:1"
URL = "https://github.com/zeroclaw-labs/zeroclaw/pull/4242"


def test_the_store_records_the_pr_and_moves_the_state(tmp_path):
    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await conn.execute(DDL.split(";")[0])
            await conn.execute("INSERT INTO lifecycle (job_id, state, updated_at) VALUES ('j1', 'awaiting_review', 0)")
            await conn.commit()
            pr = await upstream.mark_submitted(conn, job_id="j1", url=URL, repo="zeroclaw", number=4242, now=100.0)
            await conn.commit()
            row = await upstream.get(conn, "j1")
            async with await conn.execute("SELECT state FROM lifecycle WHERE job_id='j1'") as cur:
                state = (await cur.fetchone())[0]
            return pr, row, state

    pr, row, state = asyncio.run(work())
    assert pr["state"] == "open"
    assert row["url"] == URL and row["number"] == 4242
    assert state == upstream.SUBMITTED_UPSTREAM


def _row(job_id="j1", *, status="needs-review", result=None, branch="hv/x"):
    return {"id": job_id, "status": status, "result": result or {}, "repo": "zeroclaw", "head_branch": branch}


def test_a_filed_row_is_its_own_category_not_owner_wait():
    row = _row(result={"upstream_pr": {"url": URL, "repo": "zeroclaw", "number": 4242}})
    triage = triage_view.classify(row, now=100.0)
    assert triage["category"] == triage_view.UPSTREAM
    assert triage["state"] == "submitted_upstream"


def test_the_upstream_category_is_counted_apart_from_owner_wait():
    rows = [
        _row("a", result={"upstream_pr": {"url": URL}}),
        _row("b", result={"doctor_next": {"reason": "decision_needed", "owner": "operator"}}),
    ]
    listed = triage_view.triage_rows(rows, now=100.0)
    counts = triage_view.counts(listed)
    assert counts[triage_view.UPSTREAM] == 1
    assert counts[triage_view.OWNER_WAIT] == 1


def test_a_lane_b_row_keeps_its_lane_b_category_even_with_a_pr():
    row = _row(result={"upstream_pr": {"url": URL}}, branch="test/lane-b")
    assert triage_view.classify(row, now=100.0)["category"] == triage_view.LANE_B


def test_a_failed_row_is_still_failed():
    row = _row(status="failed", result={"upstream_pr": {"url": URL}})
    assert triage_view.classify(row, now=100.0)["category"] == triage_view.FAILED


class UpstreamEndpointTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.cp = Path(self.temp.name) / "cp.db"
        from contextlib import asynccontextmanager

        import aiosqlite

        @asynccontextmanager
        async def _cp():
            conn = await aiosqlite.connect(str(self.cp))
            try:
                yield conn
            finally:
                await conn.close()

        self.env = mock.patch.object(upstream_router, "cp_connection", _cp)
        self.env.start()
        self.addCleanup(self.env.stop)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "bus.db"))
        await self.repo.init(agent_bus.SCHEMA)
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at) VALUES ('j1', 'urn:s', 'fix:test', 'needs-review', ?)",
                (time.time(),),
            )
            await tx.commit()

    async def _post(self, **overrides):
        with mock.patch.object(upstream_router, "hive_repo", lambda: self.repo):
            return await upstream_router.record_upstream(
                agent_bus.UpstreamRequest(**{"job_id": "j1", "url": URL, **overrides}), actor=ACTOR
            )

    async def _job(self):
        async with self.repo.connection() as tx:
            _total, rows = await self.repo.list_jobs(tx, limit=10)
        return next(r for r in rows if r["id"] == "j1")

    async def test_the_endpoint_records_the_pr_on_both_sides(self):
        out = await self._post(repo="zeroclaw", number=4242)
        self.assertTrue(out["ok"])
        job = await self._job()
        result = job["result"]
        if isinstance(result, str):
            result = json.loads(result)
        self.assertEqual(result["upstream_pr"]["url"], URL)
        conn = sqlite3.connect(self.cp)
        try:
            row = conn.execute("SELECT url, state FROM upstream_prs WHERE job_id='j1'").fetchone()
        finally:
            conn.close()
        assert row is not None and row[0] == URL

    async def test_a_bus_failure_still_leaves_the_row_out_of_the_queue(self):
        """The cp write is first on purpose: the doctor must stop even if the dashboard copy fails."""

        class _BrokenRepo:
            def connection(self):
                raise RuntimeError("bus store down")

        with mock.patch.object(upstream_router, "hive_repo", lambda: _BrokenRepo()):
            pass  # the pre-read would fail before the cp write; patch the second call instead
        with mock.patch.object(upstream_router, "hive_repo", lambda: self.repo):
            with mock.patch.object(self.repo, "patch_job_status", side_effect=RuntimeError("bus write failed")):
                with self.assertRaises(RuntimeError):
                    await self._post()
        conn = sqlite3.connect(self.cp)
        try:
            row = conn.execute("SELECT url FROM upstream_prs WHERE job_id='j1'").fetchone()
        finally:
            conn.close()
        assert row is not None and row[0] == URL

    async def test_a_non_http_url_is_refused(self):
        from fastapi import HTTPException

        with self.assertRaises(HTTPException):
            await self._post(url="git@github.com:x/y.git")

    async def test_an_unknown_job_is_404(self):
        from fastapi import HTTPException

        with mock.patch.object(upstream_router, "hive_repo", lambda: self.repo):
            with self.assertRaises(HTTPException) as ctx:
                await upstream_router.record_upstream(agent_bus.UpstreamRequest(job_id="nope", url=URL), actor=ACTOR)
        self.assertEqual(ctx.exception.status_code, 404)
