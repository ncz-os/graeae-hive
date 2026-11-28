"""One lease predicate for every pool-slot count (2026-11-11 audit H4).

The Postgres pool-cap count and ``pool_occupancy`` ignored a lease that had
expired; the sqlite atomic claim counted it. A worker whose claim died without
a release then held a GPU slot for ever on sqlite and not on Postgres. The
"slot in use" test is written once (``ACTIVE_LEASE_PREDICATE``) and every
count binds the same ``now``.
"""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

sys.path.insert(0, str(Path(__file__).parent / "persistence_contract"))
import contract_support as cs  # noqa: E402

import agent_bus  # noqa: E402
from hive.persistence import postgres as pg_mod  # noqa: E402
from hive.persistence import sqlite as sqlite_mod  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

NOW = 1_700_000_000.0


class SqlitePoolCapHonoursLeaseExpiry(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "h4.db"))
        await self.repo.init(agent_bus.SCHEMA)
        self.urn = "urn:agent:zeroclaw:h4:1"
        async with self.repo.connection() as tx:
            await self.repo.register_agent(tx, **cs.agent_fields(self.urn, "h4", NOW))
            for job_id in ("j1", "j2"):
                await self.repo.submit_job(tx, **cs.job_fields(job_id, self.urn, NOW))
            await tx.commit()

    async def _claim(self, job_id: str, *, now: float, lease: float) -> int:
        async with self.repo.connection() as tx:
            won = await self.repo.claim_job(
                tx,
                job_id=job_id,
                agent_urn=self.urn,
                now=now,
                lease_expires_at=lease,
                runtime="zeroclaw",
                model="pool-gpu",
                provider="local",
                cost_tier="B",
                pool_cap=1,
                pool_models=["pool-gpu"],
            )
            await tx.commit()
            return won

    async def test_a_live_lease_fills_the_slot(self):
        assert await self._claim("j1", now=NOW, lease=NOW + 600) == 1
        assert await self._claim("j2", now=NOW + 10, lease=NOW + 610) == 0

    async def test_an_expired_lease_frees_the_slot(self):
        assert await self._claim("j1", now=NOW, lease=NOW + 600) == 1
        assert await self._claim("j2", now=NOW + 700, lease=NOW + 1300) == 1

    async def test_pool_occupancy_uses_the_same_predicate(self):
        assert await self._claim("j1", now=NOW, lease=NOW + 600) == 1
        async with self.repo.connection() as tx:
            live = await self.repo.pool_occupancy(tx, provider=None, model="pool-gpu", now=NOW + 10)
            gone = await self.repo.pool_occupancy(tx, provider=None, model="pool-gpu", now=NOW + 700)
        assert [r[1] for r in live] == ["j1"]
        assert gone == []


class _Cursor:
    def __init__(self, row):
        self._row = row

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return None

    async def fetchone(self):
        return self._row


class _Tx:
    def __init__(self):
        self.calls: list[tuple[str, tuple]] = []

    def execute(self, sql, params=()):
        self.calls.append((sql, tuple(params)))
        return _Cursor((0,))


class PostgresCountBindsTheSharedPredicate(unittest.IsolatedAsyncioTestCase):
    async def test_count_sql_carries_the_predicate_and_now(self):
        repo = pg_mod.PostgresHiveRepository(":memory:")
        tx = _Tx()
        with mock.patch.object(sqlite_mod.SqliteHiveRepository, "claim_job", mock.AsyncMock(return_value=1)):
            won = await repo.claim_job(
                tx,
                job_id="j1",
                agent_urn="urn:agent:zeroclaw:h4:1",
                now=NOW,
                lease_expires_at=NOW + 600,
                runtime="zeroclaw",
                model="pool-gpu",
                provider="local",
                cost_tier="B",
                pool_cap=1,
                pool_models=["pool-gpu"],
            )
        assert won == 1
        count_sql, params = next((s, p) for s, p in tx.calls if s.lstrip().upper().startswith("SELECT COUNT"))
        assert sqlite_mod.ACTIVE_LEASE_PREDICATE in count_sql, count_sql
        assert params[params.index("j1") - 1] == NOW or NOW in params, params

    def test_the_predicate_is_the_lease_rule(self):
        pred = sqlite_mod.ACTIVE_LEASE_PREDICATE
        assert "status IN ('offered','claimed','running')" in pred
        assert "claim_lease_expires_at IS NULL OR claim_lease_expires_at > ?" in pred
