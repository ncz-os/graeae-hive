"""GPU role-slot pool through the ASGI app: ``POST /v1/jobs/next``.

Authoring claims by pool-registered workers stop at the authoring ceiling; a
review job still claims from the reserve; non-pool workers are unaffected.
The caps come from the role-slot registry (``HIVE_ROLE_REGISTRY``), never from
a model-named constant.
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


def _run(coro):
    return asyncio.run(coro)


class RolePoolClaimTests(unittest.TestCase):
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
        self.p = [self._pool_worker(f"h{i}") for i in range(5)]

    def _call(self, method, path, json_body=None, params=None):
        async def _do():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.request(method, path, json=json_body, params=params)
                try:
                    body = r.json()
                except Exception:
                    body = None
                return r.status_code, body, dict(r.headers)

        return _run(_do())

    def _register(self, payload):
        code, data, _ = self._call("POST", "/v1/agents/register", payload)
        self.assertEqual(code, 200, data)
        return data["urn"]

    def _pool_worker(self, host, model=POOL_MODEL):
        return self._register(
            {
                "kind": "zeroclaw",
                "host": host,
                "runtime": "zeroclaw",
                "status": "online",
                "capabilities": ["code"],
                "model": model,
                "provider": "local",
                "cost_tier": "B",
            }
        )

    def _submit(self, kind, **extra):
        self._n = getattr(self, "_n", 0) + 1
        body = {"kind": kind, "description": f"{kind} #{self._n}", "submitter_urn": self.orch, "priority": 10}
        body.update(extra)
        code, data, _ = self._call("POST", "/v1/jobs", body)
        self.assertIn(code, (200, 201), data)
        return data["id"]

    def _next(self, urn):
        return self._call("POST", "/v1/jobs/next", params={"agent_urn": urn})

    def test_authoring_stops_at_cap(self):
        for _ in range(4):
            self._submit("loop")
        self.assertEqual([self._next(self.p[0])[0] for _ in range(2)], [200, 200])
        code, _body, headers = self._next(self.p[0])
        self.assertEqual(code, 204)
        self.assertEqual(headers.get("x-hive-claim-result"), "role_pool_saturated")
        # finishing a job frees a slot
        code, body, _ = self._call("GET", "/v1/jobs", params={"status": "claimed", "limit": 10})
        first = body["jobs"][0]
        self._call(
            "PATCH",
            f"/v1/jobs/{first['id']}",
            {"status": "failed", "claimed_by": first["claimed_by"], "result": {"failure_reason": "t"}},
        )
        self.assertEqual(self._next(self.p[0])[0], 200)

    def test_job_pinned_to_other_model_ignores_the_pool_cap(self):
        # a pin to a hosted-API model runs on its own zoder agent, never on the shared engine (2026-11-08)
        for _ in range(3):
            self._submit("loop")
        for _ in range(2):
            self.assertEqual(self._next(self.p[0])[0], 200)
        self.assertEqual(self._next(self.p[0])[0], 204)  # authoring held back at the cap
        pinned = self._submit("loop", preferred_models=["deepseek-flash"])
        code, body, _ = self._next(self.p[0])
        self.assertEqual(code, 200, body)
        self.assertEqual(body["id"], pinned)

    def test_non_pool_worker_is_not_throttled(self):
        for _ in range(4):
            self._submit("loop")
        for _ in range(2):
            self.assertEqual(self._next(self.p[0])[0], 200)
        self.assertEqual(self._next(self.p[0])[0], 204)
        other = self._pool_worker("otherhost", model="deepseek-flash")
        self.assertEqual(self._next(other)[0], 200)


if __name__ == "__main__":
    unittest.main()
