"""A heartbeat does not revive a deregistered agent (2026-11-11 audit H5).

``heartbeat_agent`` updated ``status`` for any URN that existed, so a worker
that kept heartbeating after an admin deregistered it came straight back
``online`` (and kept claiming). The deregistered record in the agent's
metadata is the flag: the storage layer refuses (rowcount 0) and the route
answers 409, which the worker's main loop treats as "re-register".
"""

from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

import httpx

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

URN = "urn:agent:zeroclaw:h5host:sess1"


def _fields(now: float) -> dict:
    return {
        "urn": URN,
        "kind": "zeroclaw",
        "runtime": "zeroclaw",
        "model": "m",
        "provider": "p",
        "cost_tier": "A",
        "autonomy_level": "autonomous",
        "auth_method": "api_key",
        "plan_cap_usd": 0.0,
        "host": "h5host",
        "session_id": "sess1",
        "started_at": now,
        "last_heartbeat": now,
    }


class DeregisteredAgentStaysOffline(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = str(Path(self.temp.name) / "h5.db")
        self.repo = SqliteHiveRepository(self.path)
        await self.repo.init(agent_bus.SCHEMA)
        self.now = time.time() - 5
        async with self.repo.connection() as tx:
            await self.repo.register_agent(tx, **_fields(self.now))
            await tx.commit()

    async def _deregister(self):
        record = {"reason": "audit", "deregistered_at": self.now, "deregistered_by": "admin"}
        async with self.repo.connection() as tx:
            await tx.execute(
                "UPDATE agents SET status='offline', metadata=? WHERE urn=?",
                (json.dumps({"deregistered": record}), URN),
            )
            await tx.commit()

    async def _status(self) -> str:
        async with self.repo.connection() as tx:
            async with tx.execute("SELECT status FROM agents WHERE urn=?", (URN,)) as cur:
                return (await cur.fetchone())[0]

    async def test_live_agent_heartbeat_still_updates(self):
        async with self.repo.connection() as tx:
            rc = await self.repo.heartbeat_agent(tx, urn=URN, ts=self.now + 1, status="idle")
            await tx.commit()
        assert rc == 1
        assert await self._status() == "idle"

    async def test_heartbeat_refuses_a_deregistered_agent(self):
        await self._deregister()
        for patch in (None, {"cwd": "/x"}):
            async with self.repo.connection() as tx:
                rc = await self.repo.heartbeat_agent(
                    tx, urn=URN, ts=self.now + 2, status="online", metadata_patch=patch
                )
                await tx.commit()
            assert rc == 0, patch
        assert await self._status() == "offline"

    async def test_an_offline_agent_without_the_record_may_come_back(self):
        """A heartbeat-timeout offline (the reaper) is not a deregistration."""
        async with self.repo.connection() as tx:
            await tx.execute("UPDATE agents SET status='offline' WHERE urn=?", (URN,))
            await tx.commit()
        async with self.repo.connection() as tx:
            rc = await self.repo.heartbeat_agent(tx, urn=URN, ts=self.now + 2, status="online")
            await tx.commit()
        assert rc == 1
        assert await self._status() == "online"

    async def test_a_deregister_between_the_read_and_the_write_still_wins(self):
        """An agent already offline (reaper) is deregistered after the heartbeat read it: the write is refused."""
        async with self.repo.connection() as tx:
            await tx.execute("UPDATE agents SET status='offline' WHERE urn=?", (URN,))
            await tx.commit()
        deregister = self._deregister

        class _RacingTx:
            def __init__(self, inner):
                self._inner, self._raced = inner, False

            def execute(self, sql, params=()):
                return self._inner.execute(sql, params)

            async def commit(self):
                await self._inner.commit()

        async with self.repo.connection() as tx:
            racing = _RacingTx(tx)
            real_execute = racing.execute

            def execute(sql, params=()):
                if sql.startswith("UPDATE agents SET last_heartbeat") and not racing._raced:
                    racing._raced = True
                    # the admin deregister commits on its own connection between the read and the write
                    return _deregister_then(real_execute, sql, params)
                return real_execute(sql, params)

            async def _deregister_then(run, sql, params):
                await deregister()
                return await run(sql, params)

            racing.execute = execute
            rc = await self.repo.heartbeat_agent(racing, urn=URN, ts=self.now + 3, status="online")
        assert rc == 0
        assert await self._status() == "offline"

    async def test_route_answers_409_so_the_worker_re_registers(self):
        await self._deregister()
        with (
            mock.patch.dict(os.environ, {"AGENT_BUS_DB": self.path, "HIVE_BACKEND": "sqlite"}),
            mock.patch.object(_deps, "_HIVE_REPO", self.repo),
        ):
            transport = httpx.ASGITransport(app=agent_bus.app)
            async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
                r = await c.post("/v1/agents/heartbeat", json={"urn": URN, "status": "online"})
        assert r.status_code == 409, r.text
        assert await self._status() == "offline"
