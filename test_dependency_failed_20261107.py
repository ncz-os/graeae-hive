"""A dependent of a dead dependency fails closed (lane B, 2026-11-07).

Lane B submitted a share-card job with ``depends_on: [<badge job>]``. The badge
job failed because its head branch was never pushed; the bus then emitted
``job.dependency_released`` with ``dep_status: failed``, stripped the edge and
made the share-card job claimable, so it ran on a base that never existed.

Now a queued/offered dependent of a failed / dead-lettered / cancelled /
purged-while-unfinished dependency is CANCELLED with reason
``dependency_failed`` and the evidence (dependency id and status); the cancel
cascades; a dependency cancelled-by-supersede re-points the edge to its
replacement; a dependency purged while done still releases. This file also
pins the admin-requeue ``job.queued`` event and the PATCH ``expected_status``
precondition the hive-reviewer timer needs.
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
os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")
os.environ.setdefault("HIVE_BUS_ADMIN_TOKEN", "test-admin-token")

from fastapi import HTTPException  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as bus_deps  # noqa: E402
from hive.bus.deps import release_dependencies  # noqa: E402
from hive.bus.routers import admin as admin_router  # noqa: E402
from hive.bus.routers import jobs as jobs_router  # noqa: E402
from hive.bus.schemas import JobUpdate  # noqa: E402
from hive.persistence import sqlite as sqlite_mod  # noqa: E402
from hive.persistence.sqlite import DependencyNotReady  # noqa: E402

WORKER = "urn:agent:zeroclaw:host:depfail"


class _Case(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.repo = sqlite_mod.SqliteHiveRepository(str(Path(td.name) / "depfail.db"))
        await self.repo.init(agent_bus.SCHEMA)
        self.events: list[tuple[str, dict]] = []

    async def _emit(self, db, kind, payload, *, commit=True):
        self.events.append((kind, dict(payload)))

    async def _mk(self, job_id, *, status="queued", deps=None, claimed_by=None, result=None, kind="build"):
        async with self.repo.connection() as db:
            await db.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, depends_on, claimed_by, "
                "result, max_retries) VALUES (?, 'urn:submitter', ?, ?, ?, ?, ?, ?, 0)",
                (
                    job_id,
                    kind,
                    status,
                    time.time(),
                    json.dumps(deps) if deps else None,
                    claimed_by,
                    json.dumps(result) if result is not None else None,
                ),
            )
            await db.commit()

    async def _row(self, job_id):
        async with self.repo.connection() as db:
            async with db.execute("SELECT status, depends_on, result FROM jobs WHERE id=?", (job_id,)) as cur:
                r = await cur.fetchone()
        if not r:
            return None
        return r[0], (json.loads(r[1]) if r[1] else None), (json.loads(r[2]) if r[2] else None)

    async def _settle(self, dep_id, status):
        async with self.repo.connection() as tx:
            await tx.execute("UPDATE jobs SET status=? WHERE id=?", (status, dep_id))
            out = await release_dependencies(tx, dep_id, status, emit_event=self._emit)
            await tx.commit()
        return out

    async def _agent(self):
        now = time.time()
        async with self.repo.connection() as db:
            await db.execute(
                "INSERT INTO agents (urn, kind, host, session_id, capabilities, started_at, last_heartbeat, "
                "status, runtime, cost_tier) VALUES (?, 'zeroclaw', 'host', 's', '[]', ?, ?, 'online', "
                "'zeroclaw', 'B')",
                (WORKER, now, now),
            )
            await db.commit()


class DependencyFailedTests(_Case):
    async def test_lane_b_share_card_is_cancelled_not_released(self):
        """Badge job fails (head branch never pushed): share-card must not run."""
        await self._agent()
        await self._mk("badge", status="claimed", claimed_by=WORKER, kind="code-edit")
        await self._mk("share-card", deps=["badge"], kind="code-edit")
        with (
            mock.patch.object(jobs_router, "hive_repo", lambda: self.repo),
            mock.patch.object(jobs_router, "emit_event", self._emit),
        ):
            out = await jobs_router.update_job(
                "badge",
                JobUpdate(status="failed", claimed_by=WORKER, result={"failure_reason": "branch_not_found"}),
            )
        self.assertTrue(out["ok"])
        status, edge, result = await self._row("share-card")
        self.assertEqual(status, "cancelled")
        self.assertEqual(edge, ["badge"], "the edge is kept as provenance")
        self.assertEqual(result["reason"], "dependency_failed")
        self.assertEqual(result["dependency_failed"], {"dependency_id": "badge", "dependency_status": "failed"})
        kinds = [k for k, _ in self.events]
        self.assertNotIn("job.dependency_released", kinds)
        self.assertIn("job.dependency_failed", kinds)
        cancelled = [p for k, p in self.events if k == "job.cancelled" and p.get("id") == "share-card"]
        self.assertEqual(cancelled[0]["reason"], "dependency_failed")
        self.assertEqual(cancelled[0]["dependency_id"], "badge")
        # Never claimable.
        async with self.repo.connection() as tx:
            with self.assertRaises(DependencyNotReady):
                await self.repo._require_dependencies_done(tx, "share-card")

    async def test_every_dead_status_cancels_the_dependent(self):
        for dead in ("failed", "failed_completion", "dead-letter", "cancelled"):
            with self.subTest(dead=dead):
                await self._mk(f"dep-{dead}", status="claimed", claimed_by=WORKER)
                await self._mk(f"w-{dead}", deps=[f"dep-{dead}"])
                out = await self._settle(f"dep-{dead}", dead)
                self.assertEqual([r["action"] for r in out], ["cancelled"])
                self.assertEqual((await self._row(f"w-{dead}"))[0], "cancelled")

    async def test_cancel_cascades_down_a_chain(self):
        await self._mk("a", status="claimed", claimed_by=WORKER)
        await self._mk("b", deps=["a"])
        await self._mk("c", deps=["b"])
        out = await self._settle("a", "failed")
        self.assertEqual([(r["dependent_id"], r["failed_dep_id"]) for r in out], [("b", "a"), ("c", "b")])
        self.assertEqual((await self._row("c"))[2]["dependency_failed"]["dependency_id"], "b")

    async def test_running_dependent_untouched(self):
        await self._mk("dep", status="claimed", claimed_by=WORKER)
        await self._mk("w", status="running", deps=["dep"], claimed_by=WORKER)
        self.assertEqual(await self._settle("dep", "failed"), [])
        self.assertEqual((await self._row("w"))[0], "running")

    async def test_supersede_with_replacement_repoints_the_edge(self):
        await self._mk("new")
        await self._mk("old", status="claimed", claimed_by=WORKER, result={"superseded_by_job": "new"})
        await self._mk("w", deps=["old", "other"])
        await self._mk("other")
        out = await self._settle("old", "cancelled")
        self.assertEqual(out[0]["action"], "repointed")
        self.assertEqual(out[0]["replacement_id"], "new")
        status, edge, _ = await self._row("w")
        self.assertEqual((status, edge), ("queued", ["new", "other"]))
        self.assertIn("job.dependency_repointed", [k for k, _ in self.events])

    async def test_supersede_naming_a_missing_row_fails_closed(self):
        await self._mk("old", status="claimed", claimed_by=WORKER, result={"superseded_by_job": "ghost"})
        await self._mk("w", deps=["old"])
        out = await self._settle("old", "cancelled")
        self.assertEqual(out[0]["action"], "cancelled")

    async def test_failed_dep_with_supersede_key_still_fails_closed(self):
        await self._mk("new")
        await self._mk("old", status="claimed", claimed_by=WORKER, result={"resubmitted_as": "new"})
        await self._mk("w", deps=["old"])
        out = await self._settle("old", "failed")
        self.assertEqual(out[0]["action"], "cancelled")

    async def test_bulk_purge_of_done_dep_releases_and_of_failed_dep_cancels(self):
        await self._mk("done-dep", status="done")
        await self._mk("failed-dep", status="failed")
        await self._mk("w-done", deps=["done-dep"])
        await self._mk("w-failed", deps=["failed-dep"])
        with (
            mock.patch.object(bus_deps, "_HIVE_REPO", self.repo),
            mock.patch.object(admin_router, "emit_event", self._emit),
        ):
            out = await admin_router.purge_jobs(agent_bus.JobPurgeRequest(ids=["done-dep", "failed-dep"]))
        self.assertEqual(out["deleted"], 2)
        self.assertEqual(await self._row("w-done"), ("queued", None, None))
        self.assertEqual((await self._row("w-failed"))[0], "cancelled")
        self.assertEqual((await self._row("w-failed"))[2]["dependency_failed"]["dependency_status"], "failed")


class ReclassifySupersedeTests(_Case):
    async def _reclassify(self, job_id, **fields):
        with (
            mock.patch.object(admin_router, "hive_repo", lambda: self.repo),
            mock.patch.object(admin_router, "emit_event", self._emit),
        ):
            return await admin_router.admin_reclassify_jobs(
                agent_bus.ReclassifyRequest(job_ids=[job_id], status="cancelled", reason="superseded", **fields),
                actor="urn:agent:doctor:pythia:1",
            )

    async def test_reclassify_supersede_repoints_dependent(self):
        await self._mk("new")
        await self._mk("old", status="failed")
        await self._mk("w", deps=["old"])
        out = await self._reclassify("old", fields={"superseded_by_job": "new"})
        self.assertEqual(out["ok"], ["old"])
        self.assertEqual(await self._row("w"), ("queued", ["new"], None))

    async def test_reclassify_cancel_without_replacement_cancels_dependent(self):
        await self._mk("old", status="failed")
        await self._mk("w", deps=["old"])
        await self._reclassify("old")
        self.assertEqual((await self._row("w"))[0], "cancelled")


class RequeueEventTests(_Case):
    async def test_admin_requeue_emits_job_queued_with_actor_and_reason(self):
        await self._mk("j", status="failed", claimed_by=WORKER)
        async with self.repo.connection() as db:
            await db.execute("UPDATE jobs SET max_retries=3 WHERE id='j'")
            await db.commit()
        with (
            mock.patch.object(admin_router, "hive_repo", lambda: self.repo),
            mock.patch.object(admin_router, "emit_event", self._emit),
        ):
            out = await admin_router.admin_requeue_jobs(
                agent_bus.RequeueRequest(job_ids=["j"], reason="retry after fix"),
                actor="urn:agent:claude-code:studio:1",
            )
        self.assertEqual(out["ok"], ["j"])
        queued = [p for k, p in self.events if k == "job.queued"]
        self.assertEqual(len(queued), 1)
        self.assertEqual(queued[0]["id"], "j")
        self.assertEqual(queued[0]["reason"], "retry after fix")
        self.assertEqual(queued[0]["from_status"], "failed")
        self.assertEqual(queued[0]["from_claimed_by"], WORKER)
        self.assertTrue(queued[0]["actor"])


class ExpectedStatusTests(_Case):
    async def test_stale_status_echo_is_refused(self):
        """The reviewer read 'queued'; the row is now claimed: its echo must 409."""
        await self._agent()
        await self._mk("j", status="claimed", claimed_by=WORKER)
        with mock.patch.object(jobs_router, "hive_repo", lambda: self.repo):
            with self.assertRaises(HTTPException) as ctx:
                await jobs_router.update_job(
                    "j",
                    JobUpdate(status="claimed", claimed_by=WORKER, expected_status="queued", result={"x": 1}),
                )
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertIn("status_changed", str(ctx.exception.detail))
        self.assertEqual((await self._row("j"))[0], "claimed")

    async def test_matching_expected_status_is_accepted(self):
        await self._agent()
        await self._mk("j", status="claimed", claimed_by=WORKER)
        with (
            mock.patch.object(jobs_router, "hive_repo", lambda: self.repo),
            mock.patch.object(jobs_router, "emit_event", self._emit),
        ):
            out = await jobs_router.update_job(
                "j", JobUpdate(status="claimed", claimed_by=WORKER, expected_status="claimed", result={"x": 1})
            )
        self.assertTrue(out["ok"])


if __name__ == "__main__":
    unittest.main()
