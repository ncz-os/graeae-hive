"""Actor-reachable exits, including corrupt ownerless claims."""

from hive.bus.deps import hive_repo
from hive.bus.domain.jobs import STATUS_TRANSITIONS
from hive.bus.routers.jobs import TERMINAL_JOB_STATUSES
from test_submitter_controls_20261025 import _BusCase


class StatusExitTests(_BusCase):
    async def test_every_nonterminal_has_an_authorized_exit(self):
        submitter = await self._register("opencode", "studio")
        worker = await self._register("zeroclaw", "studio")
        nonterminal = set(STATUS_TRANSITIONS) - set(TERMINAL_JOB_STATUSES) - {"failed_completion"}
        self.assertEqual(nonterminal, {"queued", "offered", "claimed", "running", "needs-review"})
        for status in sorted(nonterminal):
            for owned in (False, True):
                with self.subTest(status=status, owned=owned):
                    job = await self._submit(submitter)
                    # Exercise the real eligibility/claim CAS before constructing
                    # each persisted lifecycle state (including orphaned rows).
                    await self._claim(worker, job["id"])
                    async with hive_repo().connection() as tx:
                        await hive_repo().patch_job_status(
                            tx,
                            job["id"],
                            sets={
                                "status": status,
                                "claimed_by": worker if owned else None,
                            },
                        )
                        await tx.commit()
                    self.assertIn("cancelled", STATUS_TRANSITIONS[status])
                    denied = await self.client.patch(
                        f"/v1/jobs/{job['id']}",
                        json={
                            "status": "cancelled",
                            "cancel_actor": "urn:unknown",
                            "reason": "stop",
                        },
                    )
                    self.assertEqual(denied.status_code, 403, denied.text)
                    response = await self.client.patch(
                        f"/v1/jobs/{job['id']}",
                        json={
                            "status": "cancelled",
                            "cancel_actor": submitter,
                            "reason": "superseded",
                        },
                    )
                    self.assertEqual(response.status_code, 200, response.text)
                    row = (await self.client.get(f"/v1/jobs/{job['id']}")).json()
                    self.assertEqual(row["status"], "cancelled")

    async def test_deferred_writes_release_repository_connection(self):
        from contextlib import asynccontextmanager
        from unittest import mock

        from hive.bus.routers import jobs

        submitter = await self._register("opencode", "studio")
        job = await self._submit(submitter)
        repository = hive_repo()
        connection = repository.connection
        active = 0

        @asynccontextmanager
        async def tracked_connection():
            nonlocal active
            async with connection() as tx:
                active += 1
                try:
                    yield tx
                finally:
                    active -= 1

        async def deferred_writes(items):
            # A committed transaction still owns its pooled connection until
            # the context exits. File-lock waits must not retain that slot.
            self.assertEqual(active, 0)

        with (
            mock.patch.object(repository, "connection", tracked_connection),
            mock.patch.object(jobs, "run_after_commit", deferred_writes),
        ):
            response = await self.client.patch(
                f"/v1/jobs/{job['id']}",
                json={
                    "status": "cancelled",
                    "cancel_actor": submitter,
                    "reason": "stop",
                },
            )
        self.assertEqual(response.status_code, 200, response.text)
