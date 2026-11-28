"""Plan-facts store: read-only access, auth, and staleness (operator 2026-11-21)."""

from __future__ import annotations

import json
import time
import unittest
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException

from hive.bus.deps import is_orchestrator_kind, require_orchestrator_actor
from hive.bus.domain import plan_facts
from hive.bus.routers import providers as providers_router

HERE = Path(__file__).resolve().parent.parent


def _make_repo():
    import tempfile

    from hive.persistence.sqlite import SqliteHiveRepository

    path = Path(tempfile.mkdtemp(prefix="hive-pfacts-")) / "bus.sqlite"
    repo = SqliteHiveRepository(str(path))
    return repo, path


async def _init_repo(repo):
    await repo.init()


async def _register_agent(repo, kind, urn, host="studio"):
    async with repo.connection() as tx:
        await repo.register_agent(
            tx,
            urn=urn,
            kind=kind,
            runtime=kind,
            model="fixture-model",
            provider="local",
            cost_tier="A",
            autonomy_level="autonomous",
            auth_method="unknown",
            plan_cap_usd=50.0,
            subscription_pools_json="[]",
            host=host,
            session_id="fixture-session",
            pid=1234,
            capabilities_json="[]",
            version="test",
            started_at=time.time(),
            last_heartbeat=time.time(),
            metadata_json=json.dumps({"cwd": "/workspace"}),
        )
        await tx.commit()


class TestPlanFactsPure(unittest.TestCase):
    def test_parse_row_valid(self):
        row = plan_facts.parse_row(
            {
                "provider_family": "codex",
                "metric": "weekly_quota_remaining_pct",
                "value": 62.5,
                "unit": "%",
                "as_of": 1763900000.0,
                "expires_at": None,
                "source_note": "fixture",
            }
        )
        self.assertIsNotNone(row)
        self.assertEqual(row["provider_family"], "codex")
        self.assertEqual(row["value"], 62.5)

    def test_parse_row_rejects_non_numeric_value(self):
        # Never seed real numbers; 'unknown' is not a fact.
        self.assertIsNone(
            plan_facts.parse_row(
                {
                    "provider_family": "codex",
                    "metric": "weekly_quota_remaining_pct",
                    "value": "unknown",
                    "unit": "%",
                    "as_of": 1763900000.0,
                }
            )
        )

    def test_parse_row_drops_non_finite_or_string_timestamp(self):
        base = {
            "provider_family": "codex",
            "metric": "weekly_quota_remaining_pct",
            "value": 62.5,
            "unit": "%",
            "expires_at": None,
        }
        for as_of in (float("nan"), float("inf"), float("-inf"), "1763900000"):
            with self.subTest(as_of=as_of):
                self.assertIsNone(plan_facts.parse_row({**base, "as_of": as_of}))

    def test_parse_row_requires_family_and_metric(self):
        self.assertIsNone(plan_facts.parse_row({"value": 1, "unit": "x", "as_of": 1.0}))
        self.assertIsNone(plan_facts.parse_row({"provider_family": "codex", "value": 1, "unit": "x", "as_of": 1.0}))

    def test_stale_after_36_hours(self):
        now = 1763900000.0
        fresh = {"provider_family": "codex", "metric": "m", "value": 1.0, "unit": "", "as_of": now - 10, "expires_at": None, "source_note": None}
        stale = {"provider_family": "codex", "metric": "m", "value": 1.0, "unit": "", "as_of": now - (plan_facts.STALE_AFTER_SECONDS + 60), "expires_at": None, "source_note": None}
        out = plan_facts.with_stale([fresh, stale], now)
        self.assertFalse(out[0]["stale"])
        self.assertTrue(out[1]["stale"])

    def test_card_section_no_data_has_reason(self):
        section = plan_facts.card_section("codex", [], 1763900000.0, reason="no collector running")
        self.assertFalse(section["available"])
        self.assertEqual(section["reason"], "no collector running")

    def test_card_section_with_rows(self):
        rows = [{"provider_family": "openai", "metric": "credit_grant_balance_usd", "value": 25.0, "unit": "USD", "as_of": 1763900000.0, "expires_at": None, "source_note": "fixture"}]
        section = plan_facts.card_section("openai", rows, 1763900000.0)
        self.assertTrue(section["available"])
        self.assertEqual(len(section["facts"]), 1)
        self.assertFalse(section["stale"])


class TestPlanFactsEndpoint(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from unittest.mock import patch

        self.repo, self._path = _make_repo()
        await _init_repo(self.repo)
        await _register_agent(self.repo, "claude-code", "urn:agent:claude-code:studio:fixture-session")
        await _register_agent(self.repo, "zeroclaw", "urn:agent:zeroclaw:studio:worker-session")
        deps_patch = patch("hive.bus.deps.hive_repo", lambda: self.repo)
        router_patch = patch.object(providers_router, "hive_repo", lambda: self.repo)
        deps_patch.start()
        router_patch.start()
        self._patches = (deps_patch, router_patch)

    async def asyncTearDown(self):
        for p in self._patches:
            p.stop()

    async def test_read_is_empty_without_seeding(self):
        out = await providers_router.provider_facts_read()
        self.assertEqual(out["facts"], [])
        self.assertEqual(out["stale_after_seconds"], plan_facts.STALE_AFTER_SECONDS)

    async def test_get_creates_table_on_fresh_database(self):
        async with self.repo.connection() as tx:
            async with tx.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='hive_plan_facts'"
            ) as cur:
                self.assertIsNone(await cur.fetchone())
        app = FastAPI()
        app.include_router(providers_router.router)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/v1/stats/provider-facts")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["facts"], [])
        self.assertEqual(response.json()["stale_after_seconds"], plan_facts.STALE_AFTER_SECONDS)
        async with self.repo.connection() as tx:
            async with tx.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='hive_plan_facts'"
            ) as cur:
                self.assertIsNotNone(await cur.fetchone())

    async def test_read_ensures_and_commits_before_select(self):
        from contextlib import asynccontextmanager
        from unittest.mock import patch

        class UndefinedTableError(Exception):
            pass

        class Transaction:
            ensured = False
            committed = False

            async def execute_ddl(self):
                self.ensured = True

            def execute(self, sql):
                if sql.startswith("CREATE TABLE"):
                    return self.execute_ddl()
                if not self.ensured:
                    raise UndefinedTableError("missing table")
                if not self.committed:
                    raise AssertionError("table creation was not committed")
                return self

            async def commit(self):
                self.committed = True

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                pass

            async def fetchall(self):
                return []

        tx = Transaction()

        class Repository:
            @asynccontextmanager
            async def connection(self):
                yield tx

        with patch.object(providers_router, "hive_repo", return_value=Repository()):
            out = await providers_router.provider_facts_read()
        self.assertEqual(out["facts"], [])
        self.assertTrue(tx.ensured)
        self.assertTrue(tx.committed)

    async def test_record_requires_orchestrator_kind(self):
        # Worker actor (zeroclaw) gets 403 orchestrator_only.
        with self.assertRaises(HTTPException) as ctx:
            await require_orchestrator_actor("urn:agent:zeroclaw:studio:worker-session")
        self.assertEqual(ctx.exception.status_code, 403)
        self.assertIn("orchestrator_only", ctx.exception.detail)

    async def test_record_as_orchestrator(self):
        # Fixed timestamp (not time.time()) so the staleness assertion is
        # deterministic regardless of clock skew or test duration.
        fixed_now = 1763900000.0
        out = await providers_router.provider_facts_record(
            {
                "provider_family": "codex",
                "metric": "weekly_quota_remaining_pct",
                "value": 75.0,
                "unit": "%",
                "as_of": fixed_now,
                "expires_at": None,
                "source_note": "fixture console read",
            },
            actor="urn:agent:claude-code:studio:fixture-session",
        )
        self.assertTrue(out["recorded"])
        self.assertEqual(out["fact"]["provider_family"], "codex")
        # Reading it back returns the row.
        back = await providers_router.provider_facts_read()
        self.assertEqual(len(back["facts"]), 1)
        self.assertEqual(back["facts"][0]["value"], 75.0)
        self.assertEqual(back["facts"][0]["as_of"], fixed_now)

    async def test_record_rejects_bad_row(self):
        with self.assertRaises(HTTPException) as ctx:
            await providers_router.provider_facts_record(
                {"provider_family": "codex", "metric": "m", "value": "unknown", "unit": "%", "as_of": 1.0},
                actor="urn:agent:claude-code:studio:fixture-session",
            )
        self.assertEqual(ctx.exception.status_code, 422)

    async def test_is_orchestrator_kind(self):
        self.assertTrue(is_orchestrator_kind("claude-code"))
        self.assertFalse(is_orchestrator_kind("zeroclaw"))


if __name__ == "__main__":
    unittest.main()
