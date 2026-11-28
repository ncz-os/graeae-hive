"""The engine gate out of the box (operator 2026-11-09 06:50Z: regression in dep-0381).

dep-0381 (role-slot GPU caps as merged) made every pool gate contingent on a
registry ROLE, and the shipped registry declares ``models = []`` ("without
them no job matches this pool and nothing is capped"). Production has no
overlay, so every claim resolved ``role=None`` and no cap, no engine gate and
no local-reviewer rule applied: 58 qwen38 claims held 16 vLLM slots (dep-0380
gated on the claim model itself, ``qwen_claim_takes_slot``). These tests pin
the restored contract with the SHIPPED registry (no ``HIVE_ROLE_REGISTRY``
overlay), which is what production runs: while the engine reports
running+waiting at or above ``HIVE_QWEN_ENGINE_MAX_QUEUE``, no claim that
loads it is handed out -- unpinned, pinned to qwen38/coder, or pinned to a
LOCAL reviewer route (cerberus-reviewer/tydeus-reviewer) -- and a replay of
the 58-claim scenario stops at the limit.
"""

from __future__ import annotations

import asyncio
import os
import tempfile
import unittest
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.core import role_slots  # noqa: E402
from hive.cp import gpu_slots  # noqa: E402


def _run(coro):
    return asyncio.run(coro)


class DefaultRegistryEngineGateTests(unittest.TestCase):
    """POST /v1/jobs/next through the real claim path with the shipped registry."""

    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        env = mock.patch.dict(
            os.environ,
            {
                "AGENT_BUS_DB": os.path.join(self._td.name, "q.db"),
                "HIVE_BACKEND": "sqlite",
                # the reproduction spec: the engine metrics are configured and
                # the gate limit is the deployed 16
                "HIVE_QWEN_ENGINE_METRICS_URL": "http://engine.invalid/metrics",
                "HIVE_QWEN_ENGINE_MAX_QUEUE": "16",
            },
        )
        env.start()
        self.addCleanup(env.stop)
        for var in (
            "HIVE_ROLE_REGISTRY",  # THE point: production runs without an overlay
            "MNEMOS_URL",
            "MNEMOS_TOKEN",
            "HIVE_SHARED_SECRET",
            "HIVE_BUS_ADMIN_TOKEN",
            "HIVE_GPU_SLOTS",
            "HIVE_GPU_METRICS_URL",
            "HIVE_QWEN38_SLOTS",
            "HIVE_QWEN38_METRICS_URL",
        ):
            os.environ.pop(var, None)
        repo = mock.patch.object(_deps, "_HIVE_REPO", None)
        repo.start()
        self.addCleanup(repo.stop)
        _run(hive_repo().init())
        self.orch = self._register(
            {"kind": "opencode", "host": "ctl", "runtime": "opencode", "status": "online", "capabilities": ["code"]}
        )
        self.p = self._pool_worker("poolh", model="qwen38")
        gpu_slots._ENGINE_CACHE.update({"at": 0.0, "load": None})

    def _register(self, payload):
        code, data, _ = self._call("POST", "/v1/agents/register", payload)
        self.assertEqual(code, 200, data)
        return data["urn"]

    def _pool_worker(self, host, model):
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

    def _submit(self, kind="loop", **extra):
        self._n = getattr(self, "_n", 0) + 1
        body = {"kind": kind, "description": f"{kind} #{self._n}", "submitter_urn": self.orch, "priority": 10}
        body.update(extra)
        code, data, _ = self._call("POST", "/v1/jobs", body)
        self.assertIn(code, (200, 201), data)
        return data["id"]

    def _next(self, urn):
        gpu_slots._ENGINE_CACHE.update({"at": 0.0, "load": None})  # every claim sees a fresh engine reading
        return self._call("POST", "/v1/jobs/next", params={"agent_urn": urn})

    def _engine(self, load):
        return mock.patch.object(gpu_slots, "_engine_load_blocking", lambda url, timeout=1.5: load)

    # ── the shipped registry ──────────────────────────────────────────────

    def test_the_shipped_registry_gates_a_qwen38_claim_without_an_overlay(self):
        role = gpu_slots.route_pool_role(role_slots.load_default(), "qwen38")
        self.assertIsNotNone(role, "a qwen38 claim must resolve to a pool role out of the box")

    # ── the reproduction: engine full, nothing that loads it may claim ────

    def test_no_loading_claim_is_handed_out_while_the_engine_is_full(self):
        for pins in (None, ["qwen38"], ["coder"], ["cerberus-reviewer"], ["tydeus-reviewer"]):
            self._submit("loop", **({"preferred_models": pins} if pins else {}))
        with self._engine((16.0, 0.0)):  # running + waiting >= HIVE_QWEN_ENGINE_MAX_QUEUE (16)
            for _ in range(5):
                code, _body, _headers = self._next(self.p)
                self.assertEqual(code, 204, f"a claim with pins={pins!r} was handed out while the engine is full")

    def test_a_local_reviewer_pin_still_takes_a_pool_slot(self):
        role = gpu_slots.route_pool_role(role_slots.load_default(), "qwen38")
        for pins in (["cerberus-reviewer"], ["tydeus-reviewer"], ["qwen38"], ["coder"], None):
            self.assertTrue(gpu_slots.claim_takes_slot("qwen38", pins, role), pins)

    def test_a_hosted_api_pin_runs_off_the_pool(self):
        role = gpu_slots.route_pool_role(role_slots.load_default(), "qwen38")
        self.assertFalse(gpu_slots.claim_takes_slot("qwen38", ["deepseek-flash"], role))

    # ── the replay of the 58-claim scenario ───────────────────────────────

    def test_a_replay_of_the_58_claim_scenario_stops_at_the_limit(self):
        for i in range(58):
            kind = "loop" if i % 2 == 0 else "review:build:zeroclaw"
            pins = ["cerberus-reviewer"] if i % 5 == 0 else (["qwen38"] if i % 5 == 1 else None)
            self._submit(kind, **({"preferred_models": pins} if pins else {}))
        handed = 0  # claims that load the qwen38 engine
        off_pool = 0  # reviews pinned to another local engine run there (worker 2026-11-09)

        def _load(url, timeout=1.5):
            return (float(handed), 0.0)  # each loading claim is one engine request

        with mock.patch.object(gpu_slots, "_engine_load_blocking", _load):
            for _ in range(58):
                code, body, _headers = self._next(self.p)
                if code != 200:
                    break
                job = body.get("job", body) if isinstance(body, dict) else {}
                if str(job.get("kind") or "").startswith("review") and "cerberus-reviewer" in str(
                    job.get("preferred_models")
                ):
                    off_pool += 1
                else:
                    handed += 1
        self.assertGreater(handed, 0)
        self.assertGreater(off_pool, 0, "reviews pinned to another local engine must still be handed out")
        self.assertLessEqual(handed, 16, f"{handed} qwen38 claims were handed out for a 16-slot engine")

    # -- per local engine cap (2026-11-09: 37 reviews claimed on the 16-slot gpt-oss engine) --

    def test_reviews_pinned_to_a_local_engine_stop_at_its_slot_cap(self):
        for _ in range(5):
            self._submit("review:build:zeroclaw", preferred_models=["cerberus-reviewer"])
        with mock.patch.dict(os.environ, {gpu_slots.LOCAL_ROUTE_CAPS_ENV: "cerberus-reviewer=2"}):
            handed = 0
            for _ in range(5):
                code, _body, _headers = self._next(self.p)
                if code == 200:
                    handed += 1
        self.assertEqual(handed, 2)

    def test_the_route_caps_parse_and_ignore_junk(self):
        caps = gpu_slots.local_route_caps({gpu_slots.LOCAL_ROUTE_CAPS_ENV: "a=16, b=12,bad name=3,c=x"})
        self.assertEqual(caps, {"a": 16, "b": 12})


if __name__ == "__main__":
    unittest.main()
