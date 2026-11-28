"""Claim liveness regressions through the actual HTTP and repository paths."""

import asyncio
import json
import os
from unittest import mock

from hive.bus.deps import hive_repo
from hive.bus.routers import jobs
from test_submitter_controls_20261025 import _BusCase


class ClaimStarvationTests(_BusCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        patch = mock.patch.object(jobs, "CLAIM_SCAN_WINDOW", 256)
        patch.start()
        self.addCleanup(patch.stop)

    async def _queue(self, blocker):
        submitter = await self._register("opencode", "studio")
        worker = await self._register("zeroclaw", "studio")
        tail = await self._submit(submitter)
        repo = hive_repo()
        async with repo.connection() as tx:
            for i in range(300):
                await tx.execute(
                    "INSERT INTO jobs (id,kind,description,submitter_urn,status,priority,started_at,"
                    "eligible_hosts,depends_on) VALUES (?,?,?,?,'queued',10,?,?,?)",
                    (
                        f"blocked-{i:04}",
                        "code-edit",
                        "blocked",
                        submitter,
                        i,
                        json.dumps(["other"]) if blocker == "host" else None,
                        json.dumps(["missing-dependency"]) if blocker == "dependency" else None,
                    ),
                )
            await tx.commit()
        return worker, tail["id"]

    async def test_unclaimable_host_prefix_does_not_hide_tail(self):
        worker, tail = await self._queue("host")
        response = await self.client.post("/v1/jobs/next", params={"agent_urn": worker})
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["id"], tail)

    async def test_dependency_prefix_does_not_hide_tail(self):
        worker, tail = await self._queue("dependency")
        response = await self.client.post("/v1/jobs/next", params={"agent_urn": worker})
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["id"], tail)

    async def test_scan_budget_is_reported(self):
        worker, _ = await self._queue("host")
        with mock.patch.dict(os.environ, {"HIVE_CLAIM_MAX_SCAN": "100"}):
            response = await self.client.post("/v1/jobs/next", params={"agent_urn": worker})
        self.assertEqual(response.status_code, 204)
        self.assertIn("scan_limit", response.headers["X-Hive-Claim-Held"])

    async def test_only_matching_host_failed_recovers_with_audit(self):
        submitter = await self._register("opencode", "studio")
        worker = await self._register("zeroclaw", "studio")
        job = await self._submit(submitter)
        repo = hive_repo()
        async with repo.connection() as tx:
            await repo.patch_job_status(
                tx,
                job["id"],
                sets={
                    "failed_hosts": json.dumps(["studio"]),
                    "result": json.dumps({"failure_class": "infra", "last_failed_claimant": worker}),
                },
            )
            await tx.commit()
        response = await self.client.post("/v1/jobs/next", params={"agent_urn": worker})
        self.assertEqual(response.status_code, 200, response.text)
        async with repo.connection() as tx:
            async with tx.execute("SELECT patch FROM job_audit_log WHERE job_id=?", (job["id"],)) as cur:
                audits = await cur.fetchall()
        self.assertTrue(any("all_eligible_hosts_excluded" in r[0] for r in audits))

    async def test_stalled_placement_releases_claim_connection_by_deadline(self):
        submitter = await self._register("opencode", "studio")
        worker = await self._register("zeroclaw", "studio")
        await self._submit(submitter)

        async def stalled(*args, **kwargs):
            await asyncio.Event().wait()

        with (
            mock.patch.object(jobs._placer_bus, "prepare_claim", stalled),
            mock.patch.dict(os.environ, {"HIVE_CLAIM_READ_TIMEOUT_S": "0.02"}),
        ):
            response = await asyncio.wait_for(
                self.client.post("/v1/jobs/next", params={"agent_urn": worker}),
                timeout=1,
            )
        self.assertEqual(response.status_code, 503)

    async def test_oldest_exclusion_recovers_with_live_placer_and_keeps_newer(self):
        submitter = await self._register("opencode", "studio")
        worker = await self._register("zeroclaw", "studio")
        newer = await self._register("zeroclaw", "other")
        job = await self._submit(submitter)
        repo = hive_repo()
        async with repo.connection() as tx:
            await repo.patch_job_status(
                tx,
                job["id"],
                sets={
                    "failed_hosts": json.dumps(["studio", "other"]),
                    "result": json.dumps(
                        {
                            "failure_class": "infra",
                            "last_failed_claimant": newer,
                            "failed_host_times": {"studio": 10, "other": 20},
                        }
                    ),
                },
            )
            await tx.commit()
        with mock.patch.dict(os.environ, {"HIVE_LOOP_PLACER_MODE": "live"}):
            response = await self.client.post("/v1/jobs/next", params={"agent_urn": worker})
        self.assertEqual(response.status_code, 200, response.text)
        async with repo.connection() as tx:
            async with tx.execute("SELECT failed_hosts, result FROM jobs WHERE id=?", (job["id"],)) as cur:
                failed, result = await cur.fetchone()
        self.assertEqual(json.loads(failed), ["other"])
        # claim_job deliberately clears the prior attempt result; the durable
        # exclusion for the newer failure must still survive.
        self.assertIsNone(result)

    async def test_recovery_does_not_clear_a_new_failure_or_a_pin(self):
        from hive.bus import exclusion_recovery

        submitter = await self._register("opencode", "studio")
        await self._register("zeroclaw", "studio")
        job = await self._submit(submitter)
        repo = hive_repo()
        async with repo.connection() as tx:
            await repo.patch_job_status(
                tx,
                job["id"],
                sets={
                    "failed_hosts": json.dumps(["studio"]),
                    "eligible_hosts": json.dumps(["unavailable"]),
                },
            )
            self.assertFalse(await exclusion_recovery.recover(repo, tx, job["id"]))
            snapshot = await repo.failure_exclusion_snapshot(tx, job_id=job["id"])
            await repo.patch_job_status(tx, job["id"], sets={"failed_hosts": json.dumps(["studio", "other"])})
            self.assertFalse(await repo.expire_failure_exclusion(tx, snapshot=snapshot, host="studio", now=99))
            async with tx.execute("SELECT failed_hosts FROM jobs WHERE id=?", (job["id"],)) as cur:
                self.assertEqual(json.loads((await cur.fetchone())[0]), ["studio", "other"])

    async def test_equal_keys_page_without_duplicates_and_own_offer_first(self):
        from hive.persistence.oracle import OracleHiveRepository, _translate_sql

        worker, tail = await self._queue("host")
        repo = hive_repo()
        async with repo.connection() as tx:
            await repo.patch_job_status(tx, tail, sets={"status": "offered", "claimed_by": worker, "priority": 0})
            await tx.execute("UPDATE jobs SET started_at=0 WHERE status='queued'")
            # Run each production repository method. Oracle's SQL translation
            # is checked at this boundary; execution here uses SQLite, not a live Oracle.
            for backend in (repo, OracleHiveRepository.__new__(OracleHiveRepository)):
                with self.subTest(backend=type(backend).__name__):
                    cursor, seen = None, []
                    while True:
                        rows, cursor = await backend.claim_candidate_page(
                            tx, agent_urn=worker, now=1e12, limit=17, after=cursor
                        )
                        if not rows:
                            break
                        seen.extend(r[0] for r in rows)
                    self.assertEqual(seen[0], tail)
                    self.assertEqual(len(seen), 301)
                    self.assertEqual(len(set(seen)), 301)

            # Compile the actual generated page (including the cursor predicates).
            class RecordingTx:
                def execute(inner, sql, args):
                    translated, binds = _translate_sql(sql, args)
                    self.assertIn("FETCH FIRST", translated)
                    self.assertNotIn("?", translated)
                    self.assertEqual(tuple(args), binds)
                    return tx.execute(sql, args)

            await OracleHiveRepository.claim_candidate_page(
                repo, RecordingTx(), agent_urn=worker, now=1e12, limit=17, after=(1, -10, 0, "blocked-0001")
            )

    async def test_admin_offer_recovers_oldest_exclusion(self):
        import agent_bus
        from hive.bus.routers import admin

        submitter = await self._register("opencode", "studio")
        await self._register("zeroclaw", "studio")
        job = await self._submit(submitter)
        repo = hive_repo()
        async with repo.connection() as tx:
            await repo.patch_job_status(tx, job["id"], sets={"failed_hosts": '["studio"]'})
            await tx.commit()
        offered = await admin.admin_offer_job(
            agent_bus.OfferRequest(job_id=job["id"], hosts=["studio"], reason="retry"),
            actor=submitter,
        )
        self.assertEqual(offered["hosts"], ["studio"])
        async with repo.connection() as tx:
            async with tx.execute("SELECT patch FROM job_audit_log WHERE job_id=?", (job["id"],)) as cur:
                self.assertTrue(any("all_eligible_hosts_excluded" in row[0] for row in await cur.fetchall()))

    async def test_last_failed_claimant_is_newer_than_legacy_list_order(self):
        submitter = await self._register("opencode", "studio")
        newest = await self._register("zeroclaw", "studio")
        oldest = await self._register("zeroclaw", "other")
        job = await self._submit(submitter)
        repo = hive_repo()
        async with repo.connection() as tx:
            await repo.patch_job_status(
                tx,
                job["id"],
                sets={
                    "failed_hosts": '["studio", "other"]',
                    "result": json.dumps({"failure_class": "infra", "last_failed_claimant": newest}),
                },
            )
            await tx.commit()
        with mock.patch.dict(os.environ, {"HIVE_LOOP_PLACER_MODE": "live"}):
            response = await self.client.post("/v1/jobs/next", params={"agent_urn": oldest})
        self.assertEqual(response.status_code, 200, response.text)
        async with repo.connection() as tx:
            async with tx.execute("SELECT failed_hosts FROM jobs WHERE id=?", (job["id"],)) as cur:
                self.assertEqual(json.loads((await cur.fetchone())[0]), ["studio"])
