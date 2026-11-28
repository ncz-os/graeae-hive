"""A job's submitter (or an orchestrator) may cancel it while it is still unclaimed.

2026-11-13: PATCH status=cancelled expected_status=queued answered 403 "cancelling an unclaimed
job requires claimed_by to match the current claimant", so a submitter whose brief was wrong had to
let the queued job run to completion.  The submitter-cancel elevation (status, reason, cancel_actor,
expected_status only) now also covers rows nobody holds; strangers still get 403.
"""

from __future__ import annotations

import asyncio
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")
os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402

HERE = Path(__file__).resolve().parent


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class UnclaimedCancelTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._td = tempfile.TemporaryDirectory()
        cls._env = mock.patch.dict(
            os.environ,
            {"AGENT_BUS_DB": os.path.join(cls._td.name, "unclaimed.db"), "HIVE_BACKEND": "sqlite"},
        )
        cls._env.start()
        for var in ("MNEMOS_URL", "MNEMOS_TOKEN", "HIVE_SHARED_SECRET", "HIVE_BUS_ADMIN_TOKEN"):
            os.environ.pop(var, None)
        cls._repo_patch = mock.patch.object(_deps, "_HIVE_REPO", None)
        cls._repo_patch.start()
        _run(hive_repo().init())

        async def _register():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                reg = {"kind": "opencode", "host": "unclaimed-test", "runtime": "opencode", "capabilities": ["code"]}
                return (await c.post("/v1/agents/register", json=reg)).json()["urn"]

        cls.urn = _run(_register())

    @classmethod
    def tearDownClass(cls):
        cls._repo_patch.stop()
        cls._env.stop()
        cls._td.cleanup()

    # ---- harness ----
    def _insert(self, jid: str, status: str = "claimed", claimed_by: str | None = "self"):
        if claimed_by == "self":
            claimed_by = self.urn
        now = time.time()
        row = (
            jid,
            self.urn,
            "build:zeroclaw",
            "abort reason test",
            status,
            "graeae-hive",
            "hv/abort-test",
            now,
            claimed_by,
            now,
            now,
        )

        async def _do():
            async with hive_repo().connection() as tx:
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, description, status, repo, head_branch, "
                    "started_at, claimed_by, claimed_at, last_update_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    row,
                )
                await tx.commit()

        _run(_do())

    def _patch(self, jid: str, body: dict):
        async def _do():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.request("PATCH", f"/v1/jobs/{jid}", json=body, headers={"X-Hive-Actor": self.urn})
                return r.status_code, (r.json() if r.content else {})

        return _run(_do())

    def _get(self, jid: str):
        async def _do():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.get(f"/v1/jobs/{jid}")
                return r.json()

        return _run(_do())

    # ---- unclaimed cancel ----
    def test_submitter_cancels_its_own_queued_job(self):
        self._insert("01a1a100-0000-7000-8000-0000000000b1", status="queued", claimed_by=None)
        code, body = self._patch(
            "01a1a100-0000-7000-8000-0000000000b1",
            {"status": "cancelled", "cancel_actor": self.urn, "reason": "brief was wrong", "expected_status": "queued"},
        )
        self.assertEqual(code, 200, body)
        job = self._get("01a1a100-0000-7000-8000-0000000000b1")
        job = job.get("job", job)
        self.assertEqual(job["status"], "cancelled")

    def test_stranger_cannot_cancel_a_queued_job(self):
        self._insert("01a1a100-0000-7000-8000-0000000000b2", status="queued", claimed_by=None)
        code, body = self._patch(
            "01a1a100-0000-7000-8000-0000000000b2",
            {"status": "cancelled", "cancel_actor": "urn:agent:zeroclaw:nobody:1", "reason": "x"},
        )
        self.assertEqual(code, 403, body)

    def test_cancel_with_no_actor_on_a_queued_job_is_refused(self):
        self._insert("01a1a100-0000-7000-8000-0000000000b3", status="queued", claimed_by=None)
        code, body = self._patch("01a1a100-0000-7000-8000-0000000000b3", {"status": "cancelled", "reason": "x"})
        self.assertEqual(code, 403, body)

    def test_unclaimed_cancel_may_not_also_edit_other_fields(self):
        self._insert("01a1a100-0000-7000-8000-0000000000b4", status="queued", claimed_by=None)
        code, body = self._patch(
            "01a1a100-0000-7000-8000-0000000000b4",
            {"status": "cancelled", "cancel_actor": self.urn, "reason": "x", "eligible_hosts": ["somewhere"]},
        )
        self.assertEqual(code, 403, body)

    def test_expected_status_guard_still_applies(self):
        self._insert("01a1a100-0000-7000-8000-0000000000b5", status="queued", claimed_by=None)
        code, body = self._patch(
            "01a1a100-0000-7000-8000-0000000000b5",
            {"status": "cancelled", "cancel_actor": self.urn, "reason": "x", "expected_status": "claimed"},
        )
        self.assertNotEqual(code, 200, body)


if __name__ == "__main__":
    unittest.main()
