"""Client clocks are not trusted; stale is decided on the server clock (2026-11-09).

Five urn:agent:zeroclaw:contract:* agents with a fixed 2027 test-fixture
heartbeat lived in the production registry as live zeroclaw slots for days: the
client clock was accepted by the persistence call and every staleness cutoff is
a "< cutoff" comparison a future value never ages into. This pins the guards:
register/heartbeat REJECT a client clock more than a few minutes in the future
(the server stamps time), and the reaper sweeps any agent whose heartbeat is
outside the server-clock live window to stale "regardless of value".
"""

from __future__ import annotations

import os
import tempfile
import time
import unittest
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.app import (  # noqa: E402
    HEARTBEAT_FUTURE_TOLERANCE_SEC,
    reap_agent_heartbeats,
)
from hive.bus.deps import hive_repo  # noqa: E402

FUTURE = 1_800_000_000.0  # a fixed test-fixture NOW in 2027: the phantom stamp
FAR_FUTURE = time.time() + 86_400.0


class ClockGuardRouteTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        env = mock.patch.dict(os.environ, {"AGENT_BUS_DB": os.path.join(self._td.name, "clock.db")})
        env.start()
        self.addCleanup(env.stop)
        repository = mock.patch.object(_deps, "_HIVE_REPO", None)
        repository.start()
        self.addCleanup(repository.stop)
        await hive_repo().init()
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t")
        self.addCleanup(self.client.aclose)

    def _reg(self, **over):
        body = {
            "kind": "zeroclaw", "runtime": "zeroclaw", "host": "contract",
            "auth_method": "api", "model": "contract-model", "provider": "contract-provider",
        }
        body.update(over)
        return body

    async def _register_ok(self):
        r = await self.client.post("/v1/agents/register", json=self._reg())
        assert r.status_code in (200, 201), r.text
        return r.json()["urn"]

    # -- (3) register rejects absurd future client clocks ---------------------

    async def test_register_with_future_client_clock_is_rejected(self):
        r = await self.client.post("/v1/agents/register", json=self._reg(last_heartbeat=FUTURE))
        self.assertEqual(r.status_code, 422)
        self.assertIn("client clock", r.json()["detail"])

    async def test_host_slots_use_one_fresh_worker_measurement(self):
        now = time.time()
        for pid, age, status, target in (
            (10, 10, "online", 4),
            (11, 5, "online", 2),
            (12, 120, "online", 9),
            (13, 1, "offline", 20),
        ):
            slots = {"model": {"used": 1, "target": 3}, "verify": {"used": 0, "target": target}}
            response = await self.client.post("/v1/agents/register", json=self._reg(pid=pid, metadata={"slots": slots}))
            self.assertEqual(response.status_code, 200, response.text)
            async with hive_repo().connection() as tx:
                await tx.execute(
                    "UPDATE agents SET last_heartbeat=?, status=? WHERE urn=?",
                    (now - age, status, response.json()["urn"]),
                )
                await tx.commit()
        listing = await self.client.get("/v1/agents?include_offline=true")
        self.assertEqual(listing.status_code, 200)
        self.assertEqual(
            listing.json()["slots_by_host"]["contract"],
            {"model": {"used": 1, "target": 3}, "verify": {"used": 0, "target": 2}, "workers": 2},
        )

    async def test_register_with_far_future_client_clock_is_rejected(self):
        r = await self.client.post("/v1/agents/register", json=self._reg(last_heartbeat=FAR_FUTURE))
        self.assertEqual(r.status_code, 422)

    async def test_register_with_future_metadata_clock_is_rejected(self):
        r = await self.client.post(
            "/v1/agents/register", json=self._reg(metadata={"last_heartbeat": FUTURE, "suite": "x"})
        )
        self.assertEqual(r.status_code, 422)

    async def test_register_with_sane_advisory_clock_is_accepted_and_server_stamped(self):
        before = time.time()
        r = await self.client.post("/v1/agents/register", json=self._reg(last_heartbeat=before - 1.0))
        self.assertIn(r.status_code, (200, 201))
        urn = r.json()["urn"]
        async with hive_repo().connection() as tx:
            rows = await tx.execute("SELECT last_heartbeat FROM agents WHERE urn=?", (urn,))
            stored = [row[0] async for row in rows]
        self.assertEqual(len(stored), 1)
        # the server stamp, not the client value
        self.assertGreaterEqual(stored[0], before - 5.0)
        self.assertLessEqual(stored[0], time.time() + 5.0)

    async def test_register_without_clock_still_works(self):
        await self._register_ok()

    # -- (3) heartbeat rejects absurd future client clocks --------------------

    async def test_heartbeat_with_future_ts_is_rejected(self):
        urn = await self._register_ok()
        r = await self.client.post("/v1/agents/heartbeat", json={"urn": urn, "ts": FUTURE})
        self.assertEqual(r.status_code, 422)

    async def test_heartbeat_with_future_last_heartbeat_is_rejected(self):
        urn = await self._register_ok()
        r = await self.client.post("/v1/agents/heartbeat", json={"urn": urn, "last_heartbeat": FAR_FUTURE})
        self.assertEqual(r.status_code, 422)

    async def test_heartbeat_with_future_metadata_clock_is_rejected(self):
        urn = await self._register_ok()
        r = await self.client.post(
            "/v1/agents/heartbeat", json={"urn": urn, "metadata": {"ts": FUTURE}}
        )
        self.assertEqual(r.status_code, 422)

    async def test_heartbeat_with_present_clock_is_accepted(self):
        urn = await self._register_ok()
        r = await self.client.post(
            "/v1/agents/heartbeat", json={"urn": urn, "ts": time.time() - 1.0, "status": "idle"}
        )
        self.assertEqual(r.status_code, 200)


class ClockSkewSweepTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        env = mock.patch.dict(os.environ, {"AGENT_BUS_DB": os.path.join(self._td.name, "sweep.db")})
        env.start()
        self.addCleanup(env.stop)
        repository = mock.patch.object(_deps, "_HIVE_REPO", None)
        repository.start()
        self.addCleanup(repository.stop)
        await hive_repo().init()

    async def _agent(self, urn, *, last_heartbeat, status="online"):
        now = time.time()
        async with hive_repo().connection() as tx:
            await hive_repo().register_agent(
                tx,
                urn=urn,
                kind="zeroclaw",
                runtime="zeroclaw",
                model="contract-model",
                provider="contract-provider",
                cost_tier="B",
                autonomy_level="interactive",
                auth_method="api",
                plan_cap_usd=10.0,
                subscription_pools_json=None,
                host="contract",
                session_id=urn.rsplit(":", 1)[-1],
                pid=None,
                capabilities_json=None,
                version="contract-1",
                started_at=now,
                last_heartbeat=now,
                metadata_json=None,
            )
            await tx.execute(
                "UPDATE agents SET last_heartbeat=?, status=? WHERE urn=?",
                (last_heartbeat, status, urn),
            )
            await tx.commit()

    async def _status(self, urn):
        async with hive_repo().connection() as tx:
            rows = await tx.execute("SELECT status FROM agents WHERE urn=?", (urn,))
            return [row[0] async for row in rows][0]

    async def _reap(self):
        async with _deps.connect_db() as db:
            await reap_agent_heartbeats(db, time.time())

    async def test_future_stamped_agent_is_swept_to_stale(self):
        # THE phantom shape: a fixture NOW in 2027 never ages into any cutoff.
        await self._agent("urn:agent:zeroclaw:contract:past1", last_heartbeat=FUTURE)
        await self._reap()
        self.assertEqual(await self._status("urn:agent:zeroclaw:contract:past1"), "stale")

    async def test_far_future_stamped_agent_is_swept_to_stale(self):
        await self._agent("urn:agent:zeroclaw:contract:past2", last_heartbeat=FAR_FUTURE)
        await self._reap()
        self.assertEqual(await self._status("urn:agent:zeroclaw:contract:past2"), "stale")

    async def test_sweep_reaps_all_five_phantoms(self):
        for i in range(5):
            await self._agent(f"urn:agent:zeroclaw:contract:batch{i}", last_heartbeat=FUTURE)
        await self._reap()
        for i in range(5):
            self.assertEqual(await self._status(f"urn:agent:zeroclaw:contract:batch{i}"), "stale")

    async def test_live_agent_is_left_alone(self):
        await self._agent("urn:agent:zeroclaw:contract:fresh", last_heartbeat=time.time() - 5.0)
        await self._reap()
        self.assertEqual(await self._status("urn:agent:zeroclaw:contract:fresh"), "online")

    async def test_offline_agent_is_not_resurrected(self):
        await self._agent(
            "urn:agent:zeroclaw:contract:gone", last_heartbeat=time.time() - 86_400.0, status="offline"
        )
        await self._reap()
        self.assertEqual(await self._status("urn:agent:zeroclaw:contract:gone"), "offline")

    async def test_ten_minute_old_heartbeat_is_not_live_after_a_reap(self):
        # pin of the order's flat rule: age beyond 10 min is stale regardless of
        # value (the ordinary 90s/5m tiered cutoffs already retire it)
        await self._agent("urn:agent:zeroclaw:contract:old", last_heartbeat=time.time() - 700.0)
        await self._reap()
        self.assertNotIn(await self._status("urn:agent:zeroclaw:contract:old"), ("online", "idle"))

    async def test_the_sweep_settles_each_row_once_no_reemit(self):
        # review finding (muse-spark high): a repeat sweep must not re-emit
        # agent.stale on every reap interval
        await self._agent("urn:agent:zeroclaw:contract:once", last_heartbeat=FUTURE)
        await self._reap()
        await self._reap()
        await self._reap()
        async with hive_repo().connection() as tx:
            rows = await tx.execute(
                "SELECT COUNT(*) FROM events WHERE kind='agent.stale' AND payload LIKE '%contract:once%'"
            )
            count = [row[0] async for row in rows][0]
        self.assertEqual(count, 1)
        self.assertEqual(await self._status("urn:agent:zeroclaw:contract:once"), "stale")

    async def test_future_tolerance_boundary_is_respected(self):
        inside = time.time() + HEARTBEAT_FUTURE_TOLERANCE_SEC - 60.0
        await self._agent("urn:agent:zeroclaw:contract:edge1", last_heartbeat=inside)
        await self._reap()
        self.assertEqual(await self._status("urn:agent:zeroclaw:contract:edge1"), "online")
