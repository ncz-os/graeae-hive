"""Bus-side operator binding for per-job Codex model authorization (D8)."""

from __future__ import annotations

import asyncio
import os
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx

import agent_bus
from hive.bus import deps
from hive.persistence.db2 import DB2_DDL
from hive.persistence.dialect import mysql_ddl, postgres_ddl
from hive.persistence.oracle import _TABLE_MAP, OracleHiveRepository
from hive.persistence.sqlite import DDL, SqliteHiveRepository

ADMIN_TOKEN = "d8-admin-test-token"
WORKSPACE = Path(__file__).resolve().parents[1]


def _run(coro):
    return asyncio.run(coro)


class CodexAuthorizationTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory(dir=WORKSPACE)
        self.addCleanup(self._td.cleanup)
        self.db_path = str(Path(self._td.name) / "bus.db")
        env = mock.patch.dict(
            os.environ,
            {
                "AGENT_BUS_DB": self.db_path,
                "HIVE_BACKEND": "sqlite",
                "HIVE_BUS_ADMIN_TOKEN": ADMIN_TOKEN,
            },
            clear=False,
        )
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("HIVE_SHARED_SECRET", None)
        os.environ.pop("HIVE_ORCHESTRATOR_KINDS", None)
        self.repo = SqliteHiveRepository(self.db_path)
        _run(self.repo.init())
        patcher = mock.patch.object(deps, "_HIVE_REPO", self.repo)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.actor = self._agent("claude-code")
        self.worker = self._agent("zeroclaw")
        self.job_id = "job-d8-fixture"
        _run(self._insert_job())

    async def _insert_job(self):
        async with self.repo.connection() as db:
            await db.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, description, status, started_at, preferred_models) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (self.job_id, self.actor, "loop", "D8 fixture", "queued", time.time(), '["gpt-6-luna"]'),
            )
            await db.commit()

    def _agent(self, kind: str) -> str:
        urn = f"urn:agent:{kind}:host:d8-{kind}"

        async def _insert():
            async with self.repo.connection() as db:
                await db.execute(
                    "INSERT INTO agents (urn, kind, runtime, model, provider, cost_tier, capabilities, host, "
                    "session_id, started_at, last_heartbeat, status) "
                    "VALUES (?, ?, ?, 'local-model', 'local', 'A', '[\"code\"]', ?, ?, ?, ?, 'online')",
                    (urn, kind, kind, "host", kind, time.time(), time.time()),
                )
                await db.commit()

        _run(_insert())
        return urn

    def _call(self, method, path, body=None, *, actor=None, admin=True):
        headers = {}
        if actor is not False:
            headers["X-Hive-Actor"] = actor or self.actor
        if admin:
            headers["Authorization"] = f"Bearer {ADMIN_TOKEN}"

        async def _request():
            transport = httpx.ASGITransport(app=agent_bus.app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                response = await client.request(method, path, json=body, headers=headers)
                try:
                    payload = response.json()
                except ValueError:
                    payload = None
                return response.status_code, payload

        return _run(_request())

    def test_schema_is_created_on_startup_and_second_startup_is_a_noop(self):
        self.assertIn("CREATE TABLE IF NOT EXISTS job_codex_authorizations", DDL)

        async def _snapshot():
            async with self.repo.connection() as db:
                async with db.execute("SELECT type, name, sql FROM sqlite_master ORDER BY type, name") as cur:
                    return await cur.fetchall()

        before = _run(_snapshot())
        _run(self.repo.init())
        self.assertEqual(_run(_snapshot()), before)
        with sqlite3.connect(self.db_path) as conn:
            columns = [row[1] for row in conn.execute("PRAGMA table_info(job_codex_authorizations)")]
        self.assertEqual(columns, ["job_id", "model", "actor_urn", "created_at"])

    def test_authorization_ddl_is_present_for_each_supported_dialect(self):
        self.assertIn("CREATE TABLE IF NOT EXISTS job_codex_authorizations", DDL)
        self.assertIn("CREATE TABLE IF NOT EXISTS job_codex_authorizations", postgres_ddl(DDL))
        self.assertIn("CREATE TABLE IF NOT EXISTS job_codex_authorizations", mysql_ddl(DDL))
        self.assertIn("CREATE TABLE job_codex_authorizations", DB2_DDL)
        self.assertEqual(_TABLE_MAP["job_codex_authorizations"], "hive_job_codex_authorizations")
        import inspect

        self.assertIn(
            "_ensure_codex_authorizations_table(raw)", inspect.getsource(OracleHiveRepository._apply_migrations)
        )
        self.assertIn(
            "CREATE TABLE hive_job_codex_authorizations",
            inspect.getsource(OracleHiveRepository._ensure_codex_authorizations_table),
        )

    def test_requires_admin_and_orchestrator_actor(self):
        path = f"/v1/jobs/{self.job_id}/codex-authorization"
        status, _ = self._call("POST", path, {"model": "gpt-6-astra"}, admin=False)
        self.assertEqual(status, 403)
        status, _ = self._call("POST", path, {"model": "gpt-6-astra"}, actor=self.worker)
        self.assertEqual(status, 403)
        status, _ = self._call("POST", path, {"model": "gpt-6-astra"}, actor=False)
        self.assertEqual(status, 401)

    def test_unknown_job_and_unsupported_model_are_refused(self):
        status, _ = self._call("POST", "/v1/jobs/missing/codex-authorization", {"model": "gpt-6-astra"})
        self.assertEqual(status, 404)
        status, _ = self._call("POST", f"/v1/jobs/{self.job_id}/codex-authorization", {"model": "gpt-6-invented"})
        self.assertEqual(status, 400)

    def test_authorization_is_stored_and_read_by_get_routes(self):
        status, empty_detail = self._call("GET", f"/v1/jobs/{self.job_id}")
        self.assertEqual(status, 200)
        self.assertIsNone(empty_detail["codex_model_authorization"])
        status, empty_listing = self._call("GET", "/v1/jobs")
        self.assertEqual(status, 200)
        self.assertIsNone(empty_listing["jobs"][0]["codex_model_authorization"])
        status, payload = self._call("POST", f"/v1/jobs/{self.job_id}/codex-authorization", {"model": "gpt-6-astra"})
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["actor_urn"], self.actor)
        status, detail = self._call("GET", f"/v1/jobs/{self.job_id}")
        self.assertEqual(status, 200)
        self.assertEqual(detail["codex_model_authorization"], "gpt-6-astra")
        status, listing = self._call("GET", "/v1/jobs")
        self.assertEqual(status, 200)
        self.assertEqual(listing["jobs"][0]["codex_model_authorization"], "gpt-6-astra")
        self.assertEqual(listing["jobs"][0]["preferred_models"], ["gpt-6-luna"])

    def test_accepts_current_and_legacy_dispatch_models(self):
        path = f"/v1/jobs/{self.job_id}/codex-authorization"
        for model in ("gpt-6.2-astra", "gpt-6-astra", "gpt-6-sol"):
            with self.subTest(model=model):
                status, payload = self._call("POST", path, {"model": model})
                self.assertEqual(status, 200, payload)
                self.assertEqual(payload["model"], model)

    def test_forged_create_field_is_rejected_and_never_persisted(self):
        from hive.bus.schemas import JobCreate

        req = JobCreate(
            submitter_urn=self.actor,
            kind="loop",
            description="forgery",
            codex_model_authorization="gpt-6-astra",
        )
        self.assertEqual(req.codex_model_authorization, "gpt-6-astra")
        status, payload = self._call("POST", "/v1/jobs", {**req.model_dump(), "preferred_models": ["gpt-6-luna"]})
        self.assertEqual(status, 400, payload)
        self.assertIn("cannot be supplied", payload["detail"])

        async def _count():
            async with self.repo.connection() as db:
                async with db.execute("SELECT COUNT(*) FROM job_codex_authorizations") as cur:
                    return (await cur.fetchone())[0]

        self.assertEqual(_run(_count()), 0)

    def test_claim_returns_only_the_stored_authorization(self):
        status, _ = self._call("POST", f"/v1/jobs/{self.job_id}/codex-authorization", {"model": "gpt-6-astra"})
        self.assertEqual(status, 200)
        status, _ = self._call("POST", f"/v1/jobs/{self.job_id}/codex-authorization", {"model": "gpt-6-luna"})
        self.assertEqual(status, 200)
        status, claimed = self._call("POST", f"/v1/jobs/next?agent_urn={self.worker}", None, actor=self.worker)
        self.assertEqual(status, 200, claimed)
        self.assertEqual(claimed["codex_model_authorization"], "gpt-6-luna")
        self.assertEqual(claimed["preferred_models"], ["gpt-6-luna"])


if __name__ == "__main__":
    unittest.main()
