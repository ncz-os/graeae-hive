"""Authorized unclaimed needs-review rows can be retired with the cancel API."""
from __future__ import annotations

import asyncio
import os
import tempfile
import time
from unittest import mock

import httpx
import agent_bus
from hive.bus import deps
from hive.bus.deps import hive_repo

os.environ.setdefault("HIVE_BACKEND", "sqlite")
os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")


class NeedsReviewCancelTests:
    def setup_method(self):
        self.td = tempfile.TemporaryDirectory()
        self.env = mock.patch.dict(os.environ, {"AGENT_BUS_DB": os.path.join(self.td.name, "cancel.db")})
        self.env.start()
        self.repo_patch = mock.patch.object(deps, "_HIVE_REPO", None)
        self.repo_patch.start()
        asyncio.run(hive_repo().init())

    def teardown_method(self):
        self.repo_patch.stop()
        self.env.stop()
        self.td.cleanup()

    def call(self, coro):
        return asyncio.run(coro)

    def register(self, capabilities=("code",)):
        async def go():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.post("/v1/agents/register", json={"kind": "opencode", "host": "cancel-test", "runtime": "opencode", "capabilities": list(capabilities)})
                assert r.status_code == 200, r.text
                return r.json()["urn"]
        return self.call(go())

    def insert(self, jid, submitter, status="needs-review"):
        async def go():
            now = time.time()
            async with hive_repo().connection() as tx:
                await tx.execute("INSERT INTO jobs (id, submitter_urn, kind, description, status, repo, head_branch, started_at, last_update_at) VALUES (?,?,?,?,?,?,?,?,?)", (jid, submitter, "build:test", "cancel test", status, "graeae-hive", "hv/cancel-test", now, now))
                await tx.commit()
        self.call(go())

    def patch(self, jid, body):
        async def go():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.patch(f"/v1/jobs/{jid}", json=body)
                return r.status_code, r.json()
        return self.call(go())

    def test_submitter_can_cancel_unclaimed_needs_review(self):
        submitter = self.register()
        self.insert("needs-review-submitter", submitter)
        code, _ = self.patch("needs-review-submitter", {"status": "cancelled", "cancel_actor": submitter, "reason": "superseded"})
        assert code == 200

    def test_orchestrator_can_cancel_unclaimed_needs_review(self):
        submitter = self.register()
        orchestrator = self.register(("code", "orchestrator"))
        self.insert("needs-review-orchestrator", submitter)
        code, _ = self.patch("needs-review-orchestrator", {"status": "cancelled", "cancel_actor": orchestrator, "reason": "superseded"})
        assert code == 200

    def test_random_actor_is_refused(self):
        submitter, stranger = self.register(), self.register()
        self.insert("needs-review-stranger", submitter)
        code, _ = self.patch("needs-review-stranger", {"status": "cancelled", "cancel_actor": stranger, "reason": "x"})
        assert code == 403

    def test_extra_fields_are_refused(self):
        submitter = self.register()
        self.insert("needs-review-extra", submitter)
        code, _ = self.patch("needs-review-extra", {"status": "cancelled", "cancel_actor": submitter, "reason": "x", "result": {"bad": True}})
        assert code == 403

    def test_done_and_failed_unclaimed_jobs_are_refused(self):
        submitter = self.register()
        for status in ("done", "failed"):
            jid = f"needs-review-terminal-{status}"
            self.insert(jid, submitter, status)
            code, _ = self.patch(jid, {"status": "cancelled", "cancel_actor": submitter, "reason": "x"})
            assert code == 403
