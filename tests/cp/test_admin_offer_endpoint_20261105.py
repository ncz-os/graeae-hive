"""POST /v1/admin/jobs/offer: the bus side of the live placer (INBOX 23).

The endpoint writes the job's `eligible_hosts` (the claim path's filter) and
records `job.offer`. It refuses what the bus can see for itself: a job that is
not queued, a pinned job, an unknown or ineligible host, a pool host the job
did not ask for, and a host the job already failed on.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from fastapi import HTTPException

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus
from hive.bus.routers import admin as admin_router
from hive.persistence.sqlite import SqliteHiveRepository

ACTOR = "urn:agent:opencode:operator:1"
HOST = "hydra"


class OfferEndpointTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "offer.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _agent(self, host: str, *, kind="zeroclaw", runtime="zeroclaw", status="online"):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO agents (urn, kind, host, session_id, started_at, last_heartbeat, status, runtime) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (f"urn:agent:{host}", kind, host, f"s-{host}", time.time(), time.time(), status, runtime),
            )
            await tx.commit()

    async def _job(self, job_id="job-1", *, status="queued", kind="fix:test", requirements=None,
                   capabilities=None, eligible_hosts=None, failed_hosts=None):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, requirements, "
                "required_capabilities, eligible_hosts, failed_hosts) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    "urn:submitter",
                    kind,
                    status,
                    time.time(),
                    json.dumps(requirements) if requirements is not None else None,
                    json.dumps(capabilities) if capabilities is not None else None,
                    json.dumps(eligible_hosts) if eligible_hosts is not None else None,
                    json.dumps(failed_hosts) if failed_hosts is not None else None,
                ),
            )
            await tx.commit()
        return job_id

    async def _offer(self, job_id="job-1", hosts=None, reason="placed:hydra"):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_offer_job(
                agent_bus.OfferRequest(job_id=job_id, hosts=hosts or [HOST], reason=reason), actor=ACTOR
            )

    async def _row(self, job_id="job-1"):
        async with self.repo.connection() as tx:
            _total, rows = await self.repo.list_jobs(tx, limit=1000)
        return next(row for row in rows if row["id"] == job_id)

    # ── success ────────────────────────────────────────────────────────────

    async def test_an_offer_writes_the_host_preference(self):
        await self._job()
        await self._agent(HOST)
        out = await self._offer()
        self.assertEqual(out["eligible_hosts"], [HOST])
        row = await self._row()
        self.assertEqual(row["eligible_hosts"], [HOST])

    async def test_a_second_offer_may_replace_our_own_preference(self):
        """The first offer must not freeze the job's host set (review, 2026-11-05)."""
        await self._job()
        await self._agent(HOST)
        await self._agent("achilles")
        await self._offer(hosts=[HOST])
        out = await self._offer(hosts=["achilles"])
        self.assertEqual(out["eligible_hosts"], ["achilles"])
        row = await self._row()
        self.assertEqual(row["eligible_hosts"], ["achilles"])

    async def test_host_names_are_canonicalised_to_the_fleet_spelling(self):
        await self._job()
        await self._agent(HOST)
        out = await self._offer(hosts=["HYDRA"])
        self.assertEqual(out["hosts"], [HOST])
        row = await self._row()
        self.assertEqual(row["eligible_hosts"], [HOST])

    # ── refusals ───────────────────────────────────────────────────────────

    async def test_a_claimed_job_is_refused(self):
        await self._job(status="claimed")
        await self._agent(HOST)
        with self.assertRaises(HTTPException) as ctx:
            await self._offer()
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertEqual(ctx.exception.detail, "not_offerable")

    async def test_a_hardware_pinned_job_is_refused(self):
        await self._job(requirements={"hardware_id": "other-host"})
        await self._agent(HOST)
        with self.assertRaises(HTTPException) as ctx:
            await self._offer()
        self.assertEqual(ctx.exception.detail, "pinned")

    async def test_a_submit_time_pin_is_not_widened(self):
        await self._job(eligible_hosts=["other-host"])
        await self._agent(HOST)
        with self.assertRaises(HTTPException) as ctx:
            await self._offer()
        self.assertEqual(ctx.exception.detail, "pinned")

    async def test_an_offer_cannot_leave_the_submitter_pin_after_a_first_offer(self):
        """The first offer must not erase the submitter's pin for later offers."""
        await self._job(eligible_hosts=["achilles", HOST])
        await self._agent(HOST)
        await self._agent("achilles")
        await self._agent("cerberus")
        await self._offer(hosts=[HOST])
        with self.assertRaises(HTTPException) as ctx:
            await self._offer(hosts=["cerberus"])
        self.assertEqual(ctx.exception.detail, "pinned")

    async def test_a_subset_of_a_submit_time_pin_is_allowed(self):
        await self._job(eligible_hosts=["other-host", HOST])
        await self._agent(HOST)
        out = await self._offer()
        self.assertEqual(out["eligible_hosts"], [HOST])

    async def test_an_unknown_host_is_refused(self):
        await self._job()
        with self.assertRaises(HTTPException) as ctx:
            await self._offer()
        self.assertEqual(ctx.exception.detail, f"unknown_host:{HOST}")

    async def test_a_pool_host_is_refused_unless_the_job_asks_for_it(self):
        await self._job()
        await self._agent("pool-a")
        with self.assertRaises(HTTPException) as ctx:
            await self._offer(hosts=["pool-a"])
        self.assertEqual(ctx.exception.detail, "ineligible_host:pool-a")

    async def test_a_pool_host_is_allowed_with_the_pool_light_capability(self):
        await self._job(capabilities=["hard:pool:light"])
        await self._agent("pool-a")
        out = await self._offer(hosts=["pool-a"])
        self.assertEqual(out["hosts"], ["pool-a"])

    async def test_a_host_the_job_already_failed_on_is_refused(self):
        await self._job(failed_hosts=[HOST])
        await self._agent(HOST)
        with self.assertRaises(HTTPException) as ctx:
            await self._offer()
        self.assertEqual(ctx.exception.detail, f"failed_host:{HOST}")

    async def test_an_orchestrator_agent_host_is_refused(self):
        await self._job()
        await self._agent(HOST, kind="opencode", runtime="opencode")
        with self.assertRaises(HTTPException) as ctx:
            await self._offer()
        self.assertEqual(ctx.exception.detail, f"ineligible_host:{HOST}")

    async def test_an_offline_host_is_refused(self):
        await self._job()
        await self._agent(HOST, status="offline")
        with self.assertRaises(HTTPException) as ctx:
            await self._offer()
        self.assertEqual(ctx.exception.detail, f"unknown_host:{HOST}")

    async def test_an_empty_host_list_is_refused(self):
        await self._job()
        with self.assertRaises(HTTPException) as ctx:
            await self._offer(hosts=["  "])
        self.assertEqual(ctx.exception.detail, "no_hosts")

    # ── admission guard: quarantine and drain (INBOX 23, 2026-11-09) ──────

    async def _seed_host_caps(self, host, *, draining=0, drain_at=None, quarantined_until=None):
        """One ``host_caps`` row on the control-plane connection.

        The reference backend serves the control plane from the bus database
        (``cp_backend`` always answers ``sqlite`` there), so the row goes on
        the same store the endpoint's ``cp_connection`` will read.
        """
        from hive.cp import host_caps as _hc

        async with self.repo.connection() as db:
            await _hc.ensure_schema(db)
            await db.execute(
                "INSERT INTO host_caps (host, draining, drain_at, quarantined_until, updated_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (host, draining, drain_at, quarantined_until, time.time()),
            )
            await db.commit()

    def _caps_guard(self):
        """Point the control-plane connection at the test store (bus DB)."""
        import hive.bus.deps as _deps

        return mock.patch.object(_deps, "hive_repo", lambda: self.repo)

    async def test_a_quarantined_host_is_refused(self):
        await self._job()
        await self._agent(HOST)
        await self._seed_host_caps(HOST, quarantined_until=time.time() + 3600)
        with self._caps_guard():
            with self.assertRaises(HTTPException) as ctx:
                await self._offer()
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertEqual(ctx.exception.detail, f"quarantined_host:{HOST}")

    async def test_a_draining_host_is_refused(self):
        await self._job()
        await self._agent(HOST)
        await self._seed_host_caps(HOST, draining=1)
        with self._caps_guard():
            with self.assertRaises(HTTPException) as ctx:
                await self._offer()
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertEqual(ctx.exception.detail, f"draining_host:{HOST}")

    async def test_a_drain_at_that_has_arrived_is_refused(self):
        await self._job()
        await self._agent(HOST)
        await self._seed_host_caps(HOST, drain_at=time.time() - 1)
        with self._caps_guard():
            with self.assertRaises(HTTPException) as ctx:
                await self._offer()
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertEqual(ctx.exception.detail, f"draining_host:{HOST}")

    async def test_an_expired_quarantine_is_offerable_again(self):
        await self._job()
        await self._agent(HOST)
        await self._seed_host_caps(HOST, quarantined_until=time.time() - 1)
        with self._caps_guard():
            out = await self._offer()
        self.assertTrue(out["ok"])

    async def test_an_admitted_caps_row_does_not_block_the_offer(self):
        await self._job()
        await self._agent(HOST)
        await self._seed_host_caps(HOST)
        with self._caps_guard():
            out = await self._offer()
        self.assertEqual(out["eligible_hosts"], [HOST])

    async def test_a_host_caps_store_that_cannot_be_read_never_blocks_the_offer(self):
        """Fail-open (host_caps_ledger principle): the guard is defence in depth."""
        await self._job()
        await self._agent(HOST)
        with mock.patch.object(admin_router, "cp_connection", side_effect=RuntimeError("store down")):
            out = await self._offer()
        self.assertTrue(out["ok"])
