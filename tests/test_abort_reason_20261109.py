"""Every abort carries a reason (operator 2026-11-09 21:20Z).

"take a look at closed in completed, make sure these aren't aborted jobs, and
if they are aborted it needs a reason" -- of 208 completed work items 167 were
"closed" and NONE was a clean completion; 28 were cancelled with NO reason on
the row.

Pinned here:

1. A PATCH transition INTO an abort status (cancelled / failed / dead-letter)
   without a reason is refused (422). The reason is the PATCH ``reason=``, or
   ``result.close_reason.reason``, or ``result.failure_reason``.
2. With a reason, the bus stamps ``result.close_reason = {reason, actor, at}``
   so the ledger can show why the item is aborted (work_items reads it first).
3. ``done`` writes and same-status annotations are unaffected; an
   infrastructure-class failure still releases to queued (never an abort).
4. The doctor no longer PATCHes a bare ``{"status": "cancelled"}``.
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


class AbortReasonTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._td = tempfile.TemporaryDirectory()
        cls._env = mock.patch.dict(
            os.environ,
            {"AGENT_BUS_DB": os.path.join(cls._td.name, "abort.db"), "HIVE_BACKEND": "sqlite"},
        )
        cls._env.start()
        for var in ("MNEMOS_URL", "MNEMOS_TOKEN", "HIVE_SHARED_SECRET", "HIVE_BUS_ADMIN_TOKEN"):
            os.environ.pop(var, None)
        cls._repo_patch = mock.patch.object(_deps, "_HIVE_REPO", None)
        cls._repo_patch.start()
        _run(hive_repo().init())

        async def _register():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                reg = {"kind": "opencode", "host": "abort-test", "runtime": "opencode", "capabilities": ["code"]}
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

    # ---- 1. reason-less aborts are refused ----
    def test_cancel_without_a_reason_is_refused(self):
        self._insert("01a1a000-0000-7000-8000-0000000000a1")
        code, body = self._patch("01a1a000-0000-7000-8000-0000000000a1", {"status": "cancelled", "claimed_by": self.urn})
        self.assertEqual(code, 422, body)
        self.assertIn("abort_requires_reason", str(body.get("detail")))
        row = self._get("01a1a000-0000-7000-8000-0000000000a1")
        job = row.get("job", row)
        self.assertEqual(job["status"], "claimed")  # refused: nothing was written

    def test_failed_without_a_reason_is_refused(self):
        self._insert("01a1a000-0000-7000-8000-0000000000a2")
        code, body = self._patch(
            "01a1a000-0000-7000-8000-0000000000a2", {"status": "failed", "claimed_by": self.urn, "result": {}}
        )
        self.assertEqual(code, 422, body)
        self.assertIn("abort_requires_reason", str(body.get("detail")))

    def test_submitter_cancel_without_a_reason_is_refused(self):
        self._insert("01a1a000-0000-7000-8000-0000000000a3", claimed_by="urn:agent:zeroclaw:other:1")
        code, body = self._patch("01a1a000-0000-7000-8000-0000000000a3", {"status": "cancelled", "cancel_actor": self.urn})
        self.assertEqual(code, 422, body)
        self.assertIn("abort_requires_reason", str(body.get("detail")))

    # ---- 2. a reason is stamped into result.close_reason ----
    def test_cancel_with_a_reason_stamps_close_reason(self):
        self._insert("01a1a000-0000-7000-8000-0000000000a4")
        code, body = self._patch(
            "01a1a000-0000-7000-8000-0000000000a4",
            {"status": "cancelled", "claimed_by": self.urn, "reason": "superseded by 01a1c3"},
        )
        self.assertEqual(code, 200, body)
        job = self._get("01a1a000-0000-7000-8000-0000000000a4")
        job = job.get("job", job)
        self.assertEqual(job["status"], "cancelled")
        close = (job.get("result") or {}).get("close_reason") or {}
        self.assertEqual(close.get("reason"), "superseded by 01a1c3")
        self.assertEqual(close.get("actor"), self.urn)
        self.assertIsInstance(close.get("at"), (int, float))

    def test_failed_with_failure_reason_stamps_close_reason(self):
        self._insert("01a1a000-0000-7000-8000-0000000000a5")
        code, body = self._patch(
            "01a1a000-0000-7000-8000-0000000000a5",
            {"status": "failed", "claimed_by": self.urn, "result": {"failure_reason": "boom"}},
        )
        self.assertEqual(code, 200, body)
        job = self._get("01a1a000-0000-7000-8000-0000000000a5")
        job = job.get("job", job)
        close = (job.get("result") or {}).get("close_reason") or {}
        self.assertEqual(close.get("reason"), "boom")
        self.assertEqual(close.get("actor"), self.urn)

    def test_submitter_cancel_with_a_reason_stamps_the_actor(self):
        self._insert("01a1a000-0000-7000-8000-0000000000a6", claimed_by="urn:agent:zeroclaw:other:2")
        code, body = self._patch(
            "01a1a000-0000-7000-8000-0000000000a6",
            {"status": "cancelled", "cancel_actor": self.urn, "reason": "obsolete delivery"},
        )
        self.assertEqual(code, 200, body)
        job = self._get("01a1a000-0000-7000-8000-0000000000a6")
        job = job.get("job", job)
        close = (job.get("result") or {}).get("close_reason") or {}
        self.assertEqual((close.get("reason"), close.get("actor")), ("obsolete delivery", self.urn))

    def test_an_existing_close_reason_on_the_result_counts_as_the_reason(self):
        self._insert("01a1a000-0000-7000-8000-0000000000a7")
        code, body = self._patch(
            "01a1a000-0000-7000-8000-0000000000a7",
            {
                "status": "cancelled",
                "claimed_by": self.urn,
                "result": {"close_reason": {"reason": "already explained", "actor": "x", "at": 1.0}},
            },
        )
        self.assertEqual(code, 200, body)

    # ---- 3. non-aborts are unaffected ----
    def test_done_is_unaffected_and_same_status_annotations_pass(self):
        self._insert("01a1a000-0000-7000-8000-0000000000a8")
        code, body = self._patch(
            "01a1a000-0000-7000-8000-0000000000a8",
            {
                "status": "done",
                "claimed_by": self.urn,
                "result": {
                    "summary": "ran fine",
                    "head_sha": "4b8c1e0a7d92f36b58a0c1d4e7f9b2a3c6d8e0f1",
                    "commits": ["4b8c1e0a7d92f36b58a0c1d4e7f9b2a3c6d8e0f1"],
                    "files_changed": ["hive/x.py"],
                    "worktree_clean": True,
                },
            },
        )
        self.assertEqual(code, 200, body)
        # annotate the cancelled row in place: not a transition, no reason demanded
        self._insert("01a1a000-0000-7000-8000-0000000000a9")
        self._patch(
            "01a1a000-0000-7000-8000-0000000000a9",
            {"status": "cancelled", "claimed_by": self.urn, "reason": "r"},
        )
        code, body = self._patch(
            "01a1a000-0000-7000-8000-0000000000a9",
            {"status": "cancelled", "claimed_by": self.urn, "result": {"note": "annotated later"}},
        )
        self.assertEqual(code, 200, body)

    def test_dead_letter_is_not_a_patch_transition(self):
        """A PATCH cannot dead-letter a row (the thrash guard does it internally,
        with its own reason); the enforcement covers it defensively."""
        self._insert("01a1a000-0000-7000-8000-0000000000aa")
        code, body = self._patch(
            "01a1a000-0000-7000-8000-0000000000aa", {"status": "dead-letter", "claimed_by": self.urn, "reason": "r"}
        )
        self.assertEqual(code, 409, body)

    def test_infra_failures_release_without_becoming_aborts(self):
        self._insert("01a1a000-0000-7000-8000-0000000000ab")
        code, body = self._patch(
            "01a1a000-0000-7000-8000-0000000000ab",
            {
                "status": "failed",
                "claimed_by": self.urn,
                "result": {
                    "failure_reason": "daemon_lost",
                    "error": "ConnectionRefusedError: [Errno 111] Connection refused",
                },
            },
        )
        self.assertEqual(code, 200, body)
        job = self._get("01a1a000-0000-7000-8000-0000000000ab")
        job = job.get("job", job)
        self.assertEqual(job["status"], "queued")  # infra class: released, not aborted


class DoctorCallerTests(unittest.TestCase):
    def test_the_doctor_no_longer_cancels_without_a_reason(self):
        src = (HERE.parent / "hive" / "workers" / "doctor.py").read_text(encoding="utf-8")
        self.assertNotIn('{"status": "cancelled"}', src)


if __name__ == "__main__":
    unittest.main()
