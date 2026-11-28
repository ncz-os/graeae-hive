"""GPU role-slot pool under concurrency: 30 parallel dequeues never exceed the cap.

The cap lives in the claim UPDATE (hive/persistence/sqlite.py), so two claims
that race re-count inside the same write. This test drives the REAL dequeue
route (POST /v1/jobs/next) from 30 concurrent tasks and asserts the number of
pool leases never exceeds the registry's hard ceiling for the role.
"""

from __future__ import annotations

import asyncio
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402

REGISTRY = Path(__file__).resolve().parent / "role_pool_registry_test.toml"
POOL_MODEL = "test-coder"
CAP = 3  # role_pool_registry_test.toml: pool_hard_ceiling


def _run(coro):
    return asyncio.run(coro)


class RolePoolConcurrencyTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        env = mock.patch.dict(
            os.environ,
            {
                "AGENT_BUS_DB": os.path.join(self._td.name, "q.db"),
                "HIVE_BACKEND": "sqlite",
                "HIVE_ROLE_REGISTRY": str(REGISTRY),
            },
        )
        env.start()
        self.addCleanup(env.stop)
        for var in (
            "MNEMOS_URL",
            "MNEMOS_TOKEN",
            "HIVE_SHARED_SECRET",
            "HIVE_BUS_ADMIN_TOKEN",
            "HIVE_GPU_SLOTS",
            "HIVE_GPU_METRICS_URL",
        ):
            os.environ.pop(var, None)
        repo = mock.patch.object(_deps, "_HIVE_REPO", None)
        repo.start()
        self.addCleanup(repo.stop)
        _run(hive_repo().init())
        self.orch = self._register(
            {"kind": "opencode", "host": "ctl", "runtime": "opencode", "status": "online", "capabilities": ["code"]}
        )
        self.worker = self._register(
            {
                "kind": "zeroclaw",
                "host": "qhost",
                "runtime": "zeroclaw",
                "status": "online",
                "capabilities": ["code"],
                "model": POOL_MODEL,
                "provider": "local",
                "cost_tier": "B",
            }
        )

    def _register(self, payload):
        async def _do():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.post("/v1/agents/register", json=payload)
                return r.json()["urn"]

        return _run(_do())

    def _submit_many(self, n):
        async def _do():
            ids = []
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                for i in range(n):
                    r = await c.post(
                        "/v1/jobs",
                        json={
                            "kind": "loop",
                            "description": f"authoring #{i}",
                            "submitter_urn": self.orch,
                            "priority": 10,
                        },
                    )
                    ids.append(r.json()["id"])
            return ids

        return _run(_do())

    def test_thirty_parallel_dequeues_never_exceed_the_cap(self):
        self._submit_many(30)

        async def _fire():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                return await asyncio.gather(
                    *[
                        c.post("/v1/jobs/next", params={"agent_urn": self.worker})
                        for _ in range(30)
                    ],
                    return_exceptions=True,
                )

        responses = _run(_fire())
        claimed = sum(1 for r in responses if not isinstance(r, Exception) and r.status_code == 200)

        async def _count():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.get("/v1/jobs", params={"status": "claimed", "limit": 100})
                return [j for j in r.json()["jobs"] if str(j.get("claimed_model") or "").lower() == POOL_MODEL]

        rows = _run(_count())
        self.assertLessEqual(claimed, CAP, f"claimed {claimed} > cap {CAP}")
        self.assertLessEqual(len(rows), CAP, f"{len(rows)} pool leases > cap {CAP}")
        self.assertEqual(claimed, len(rows))


if __name__ == "__main__":
    unittest.main()
