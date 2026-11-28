"""Optional result compare-and-set on the bus writes (doctor autonomy, 2026-11-02).

The doctor's closure annotates a needs-review row with a whole-result PATCH,
and its obsolete-delivery settle cancels through admin reclassify. Both
decide on a row they read first; a newer review decision (or delivery)
written in between must never be overwritten or cancelled. Both routes take
an optional ``expected_result_fields`` that is checked in the write's own
transaction (and the write is a result CAS); absent keeps the old behaviour.
"""

from __future__ import annotations

import asyncio
import os
import tempfile
import unittest
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")
os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402

REAL_HEAD = "4b8c1e0a7d92f36b58a0c1d4e7f9b2a3c6d8e0f1"
COMPOSITE = "4b8c1e0a7d92f36b58a0c1d4e7f9" + "0a1c9f3e"  # never resolved a commit


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


class ResultCasTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._td = tempfile.TemporaryDirectory()
        cls._env = mock.patch.dict(
            os.environ,
            {"AGENT_BUS_DB": os.path.join(cls._td.name, "cas.db"), "HIVE_BACKEND": "sqlite"},
        )
        cls._env.start()
        for var in ("MNEMOS_URL", "MNEMOS_TOKEN", "HIVE_SHARED_SECRET", "HIVE_BUS_ADMIN_TOKEN"):
            os.environ.pop(var, None)
        cls._repo_patch = mock.patch.object(_deps, "_HIVE_REPO", None)
        cls._repo_patch.start()
        _run(hive_repo().init())

        async def _register():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                reg = {
                    "kind": "opencode",
                    "host": "m1",
                    "runtime": "opencode",
                    "status": "online",
                    "capabilities": ["code"],
                    "cost_tier": "B",
                }
                return (await c.post("/v1/agents/register", json=reg)).json()["urn"]

        cls.urn = _run(_register())

    @classmethod
    def tearDownClass(cls):
        cls._repo_patch.stop()
        cls._env.stop()
        cls._td.cleanup()

    # ---- harness ----
    @classmethod
    def _call(cls, method, path, body=None):
        async def _do():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                r = await c.request(method, path, json=body, headers={"X-Hive-Actor": cls.urn})
                return r.status_code, r.json()

        return _run(_do())

    def _submit_with_result(self, result):
        """A failed row carrying ``result`` -- the shape the doctor reads."""
        code, data = self._call(
            "POST", "/v1/jobs", {"kind": "loop", "description": "field patch", "submitter_urn": self.urn}
        )
        self.assertIn(code, (200, 201), data)
        jid = data["id"]

        async def _seed():
            async with hive_repo().connection() as tx:
                await hive_repo().patch_job_status(
                    tx,
                    jid,
                    sets={"status": "failed", "result": __import__("json").dumps(result)},
                )
                await tx.commit()

        _run(_seed())
        return jid

    def _result(self, jid):
        code, row = self._call("GET", f"/v1/jobs/{jid}")
        self.assertEqual(code, 200, row)
        return row.get("result") or {}

    # ---- the contract ----
    def test_cleanup_warning_preserves_finished_delivery(self):
        delivery = {"held_ref": "refs/heads/delivered", "commit": REAL_HEAD}
        jid = self._needs_review(delivery)

        async def claim():
            async with hive_repo().connection() as tx:
                await hive_repo().patch_job_status(tx, jid, sets={"claimed_by": self.urn, "retry_count": 0})
                await tx.commit()

        _run(claim())
        warning = {"path": "/workspace/job", "errno": 1, "error": "PermissionError"}
        path = f"/v1/jobs/{jid}/cleanup-warning"
        self.assertEqual(self._call("PATCH", path, {**warning, "claimed_by": "another"})[0], 403)
        self.assertEqual(self._call("PATCH", path, {**warning, "claimed_by": self.urn, "retry_count": 1})[0], 409)
        self.assertEqual(self._call("PATCH", path, {**warning, "claimed_by": self.urn, "retry_count": 0})[0], 200)
        _, row = self._call("GET", f"/v1/jobs/{jid}")
        self.assertEqual(row["status"], "needs-review")
        self.assertEqual(row["result"], {**delivery, "cleanup_warning": warning})

    def _needs_review(self, result):
        jid = self._submit_with_result(result)

        async def _move():
            async with hive_repo().connection() as tx:
                await hive_repo().patch_job_status(tx, jid, sets={"status": "needs-review"})
                await tx.commit()

        _run(_move())
        return jid

    def test_reclassify_cancels_when_the_proven_fields_still_hold(self):
        jid = self._submit_with_result({"head_sha": "a" * 40, "commits": [{"sha": "a" * 40}]})
        code, data = self._call(
            "POST",
            "/v1/admin/jobs/reclassify",
            {
                "job_ids": [jid],
                "status": "cancelled",
                "reason": "doctor-remediate:obsolete",
                "fields": {"obsolete_evidence": {"outcome": "merged"}},
                "expected_result_fields": {"head_sha": "a" * 40, "commits": [{"sha": "a" * 40}]},
            },
        )
        self.assertEqual(code, 200, data)
        self.assertIn(jid, data["ok"], data)
        self.assertEqual(self._result(jid)["obsolete_evidence"], {"outcome": "merged"})

    def test_reclassify_refuses_when_the_delivery_changed(self):
        jid = self._submit_with_result({"head_sha": "b" * 40, "commits": [{"sha": "b" * 40}]})
        code, data = self._call(
            "POST",
            "/v1/admin/jobs/reclassify",
            {
                "job_ids": [jid],
                "status": "cancelled",
                "reason": "doctor-remediate:obsolete",
                "fields": {"obsolete_evidence": {"outcome": "merged"}},
                "expected_result_fields": {"head_sha": "a" * 40},
            },
        )
        self.assertEqual(code, 200, data)
        self.assertIn(jid, data["skipped_conflict"], data)
        _code, row = self._call("GET", f"/v1/jobs/{jid}")
        self.assertEqual(row["status"], "failed")
        self.assertNotIn("obsolete_evidence", row.get("result") or {})

    def test_patch_refuses_when_the_review_state_changed(self):
        jid = self._needs_review({"head_sha": "c" * 40, "review_state": {"state": "changes_requested"}})
        code, data = self._call(
            "PATCH",
            f"/v1/jobs/{jid}",
            {
                "status": "needs-review",
                "result": {"head_sha": "c" * 40, "review_state": {"state": "approved_mergeable"}},
                "expected_result_fields": {"review_state": {"state": "awaiting_review"}},
            },
        )
        self.assertEqual(code, 409, data)
        self.assertEqual(self._result(jid)["review_state"], {"state": "changes_requested"})

    def test_patch_writes_when_the_result_still_holds(self):
        jid = self._needs_review({"head_sha": "d" * 40, "review_state": {"state": "awaiting_review"}})
        code, data = self._call(
            "PATCH",
            f"/v1/jobs/{jid}",
            {
                "status": "needs-review",
                "result": {"head_sha": "d" * 40, "review_state": {"state": "awaiting_review"}, "doctor_next": {"r": 1}},
                "expected_result_fields": {"review_state": {"state": "awaiting_review"}},
            },
        )
        self.assertEqual(code, 200, data)
        self.assertEqual(self._result(jid)["doctor_next"], {"r": 1})

    def test_patch_without_the_field_keeps_the_old_behaviour(self):
        jid = self._needs_review({"head_sha": "e" * 40})
        code, data = self._call("PATCH", f"/v1/jobs/{jid}", {"status": "needs-review", "result": {"x": 1}})
        self.assertEqual(code, 200, data)

    def test_accepted_risk_a_requeue_archives_the_previous_result(self):
        """docs/DOCTOR_CLOSURE.md "Not defended": the WIP-only requeue has no result CAS,
        but the bus ARCHIVES the result it clears, so a delivery it overtook is recoverable."""
        jid = self._needs_review({"head_sha": "f" * 40, "commits": [{"sha": "f" * 40}]})
        code, data = self._call(
            "POST",
            "/v1/admin/jobs/reclassify",
            {"job_ids": [jid], "status": "queued", "reason": "doctor-remediate:obsolete_delivery:empty"},
        )
        self.assertEqual(code, 200, data)
        self.assertIn(jid, data["ok"], data)

        async def _history():
            async with hive_repo().connection() as tx:
                return await hive_repo().list_job_result_history(tx, job_id=jid, limit=50)

        history = _run(_history())
        self.assertTrue(history, "the cleared result must be archived")
        self.assertIn("f" * 40, str(history))


if __name__ == "__main__":
    unittest.main()
