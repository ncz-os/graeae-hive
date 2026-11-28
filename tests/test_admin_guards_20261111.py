"""Admin-tier guards from the 2026-11-11 audit (M12-M17).

M12 the reviewer family rule resolves the author by the legacy lookup and
refuses an unknown author; M13 requeue/reclassify skip claimed/running rows
unless forced (or planned from that status); M14 plan-reset needs the
orchestrator actor and the admin tier; M15 host maintenance fails closed
without an admin token; M16 a dead-letter purge checks its rowcount and
cascades the audit log; M17 an anonymous GET /v1/cp/hosts does not write.
"""

from __future__ import annotations

import os
import sqlite3
import sys
import time
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

sys.path.insert(0, str(Path(__file__).parent / "cp"))
from test_orchestrator_only_admin_20261106 import ADMIN_TOKEN, _BusCase, _run  # noqa: E402

from hive import review_queue  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.routers import admin as admin_router  # noqa: E402

ORCH = "claude-code"


class ReviewerFamilyRule(unittest.TestCase):
    route = {"family": "deepseek", "model_id": "deepseek-flash"}

    def test_an_unknown_author_is_refused(self):
        assert admin_router._reviewer_family_ok(self.route, None) is False
        assert admin_router._reviewer_family_ok(self.route, "") is False

    def test_a_known_cross_family_author_passes_and_same_family_is_refused(self):
        assert admin_router._reviewer_family_ok(self.route, "qwen38") is True
        assert admin_router._reviewer_family_ok(self.route, "deepseek-flash") is False

    def test_the_legacy_lookup_reads_the_result_when_claimed_model_is_unset(self):
        author = review_queue.legacy_author_model({"claimed_model": None}, {"models": {"author": "qwen38"}})
        assert author == "qwen38"
        assert admin_router._reviewer_family_ok(self.route, author) is True


class _AdminCase(_BusCase):
    def _job(self, job_id: str, status: str, *, claimed_by: str | None = None, max_retries: int = 3) -> None:
        async def _seed():
            async with _deps.hive_repo().connection() as db:
                await db.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_by, claimed_at, "
                    "retry_count, max_retries, result) VALUES (?, 'urn:s', 'fix:test', ?, ?, ?, ?, 0, ?, '{\"x\": 1}')",
                    (job_id, status, time.time(), claimed_by, time.time() if claimed_by else None, max_retries),
                )
                await db.execute(
                    "INSERT INTO job_audit_log (job_id, ts, actor_urn, old_status, new_status, patch) "
                    "VALUES (?, ?, 'urn:s', 'queued', ?, '{}')",
                    (job_id, time.time(), status),
                )
                await db.commit()

        _run(_seed())

    def _col(self, sql: str) -> list:
        with sqlite3.connect(self.bus_path) as conn:
            return [r[0] for r in conn.execute(sql)]


class RequeueAndReclassifyRefuseLiveWork(_AdminCase):
    def test_requeue_skips_a_claimed_row_and_keeps_its_claim(self):
        actor = self._agent(ORCH)
        self._job("live", "running", claimed_by="urn:agent:zeroclaw:h:1")
        code, body = self._call("POST", "/v1/admin/jobs/requeue", {"job_ids": ["live"], "reason": "t"}, actor=actor)
        self.assertEqual(code, 200, body)
        self.assertEqual(body["skipped_in_flight"], ["live"])
        self.assertEqual(body["ok"], [])
        self.assertEqual(self._col("SELECT claimed_by FROM jobs WHERE id='live'"), ["urn:agent:zeroclaw:h:1"])

    def test_force_requeues_a_claimed_row(self):
        actor = self._agent(ORCH)
        self._job("live", "claimed", claimed_by="urn:agent:zeroclaw:h:1")
        code, body = self._call(
            "POST", "/v1/admin/jobs/requeue", {"job_ids": ["live"], "reason": "t", "force": True}, actor=actor
        )
        self.assertEqual(code, 200, body)
        self.assertEqual(body["ok"], ["live"])
        self.assertEqual(self._col("SELECT status FROM jobs WHERE id='live'"), ["queued"])

    def test_a_failed_row_is_still_requeued(self):
        actor = self._agent(ORCH)
        self._job("dead", "failed")
        code, body = self._call("POST", "/v1/admin/jobs/requeue", {"job_ids": ["dead"], "reason": "t"}, actor=actor)
        self.assertEqual(body["ok"], ["dead"], body)

    def test_reclassify_skips_a_running_row_unless_planned_from_it(self):
        actor = self._agent(ORCH)
        self._job("live", "running", claimed_by="urn:agent:zeroclaw:h:1")
        req = {"job_ids": ["live"], "status": "needs-review", "reason": "t"}
        code, body = self._call("POST", "/v1/admin/jobs/reclassify", req, actor=actor)
        self.assertEqual(code, 200, body)
        self.assertEqual(body["skipped_in_flight"], ["live"])
        code, body = self._call("POST", "/v1/admin/jobs/reclassify", {**req, "expected_status": "running"}, actor=actor)
        self.assertEqual(code, 200, body)
        self.assertEqual(body["skipped_in_flight"], [])
        self.assertEqual(body["ok"], ["live"])


class PlanResetIsAdminOnly(_AdminCase):
    def test_anonymous_call_is_refused(self):
        urn = self._agent("zeroclaw")
        code, body = self._call("POST", f"/v1/agents/{urn}/plan-reset", headers={"Authorization": ""})
        self.assertIn(code, (401, 403), body)

    def test_a_worker_actor_is_refused(self):
        urn = self._agent("zeroclaw")
        code, body = self._call("POST", f"/v1/agents/{urn}/plan-reset", actor=urn)
        self.assertOrchestratorOnly(code, body)

    def test_an_orchestrator_without_the_admin_token_is_refused(self):
        actor = self._agent(ORCH)
        urn = self._agent("zeroclaw")
        code, body = self._call(
            "POST", f"/v1/agents/{urn}/plan-reset", actor=actor, headers={"Authorization": "Bearer nope"}
        )
        self.assertEqual(code, 403, body)

    def test_an_orchestrator_with_the_admin_token_resets(self):
        actor = self._agent(ORCH)
        urn = self._agent("zeroclaw")
        code, body = self._call("POST", f"/v1/agents/{urn}/plan-reset", actor=actor)
        self.assertEqual(code, 200, body)
        self.assertTrue(body["ok"])


class HostMaintenanceFailsClosed(_AdminCase):
    def test_no_admin_token_configured_means_nobody_is_admin(self):
        actor = self._agent(ORCH)
        with mock.patch.dict(os.environ, {"HIVE_BUS_ADMIN_TOKEN": ""}):
            code, body = self._call(
                "POST", "/v1/admin/hosts/hostx/maintenance", {"reap": True}, actor=actor, headers={"Authorization": ""}
            )
        self.assertEqual(code, 403, body)
        self.assertIn("admin tier", str(body))

    def test_the_admin_token_still_passes_the_gate(self):
        actor = self._agent(ORCH)
        code, body = self._call("POST", "/v1/admin/hosts/hostx/maintenance", {"reap": True}, actor=actor)
        self.assertNotEqual(code, 403, body)  # 404: no live worker on that host, past the gate
        assert ADMIN_TOKEN


class DeadLetterPurgeCascades(_AdminCase):
    def test_purge_removes_the_row_and_its_audit_log(self):
        actor = self._agent(ORCH)
        self._job("dl", "dead-letter")
        self._job("keep", "failed")
        code, body = self._call("POST", "/v1/admin/jobs/purge", {"job_ids": ["dl", "keep", "nope"]}, actor=actor)
        self.assertEqual(code, 200, body)
        self.assertEqual(body["ok"], ["dl"])
        self.assertEqual(body["skipped_not_dead_letter"], ["keep"])
        self.assertEqual(body["not_found"], ["nope"])
        self.assertEqual(self._col("SELECT id FROM jobs ORDER BY id"), ["keep"])
        self.assertEqual(self._col("SELECT job_id FROM job_audit_log ORDER BY job_id"), ["keep"])


class CpHostsReadIsReadOnly(_AdminCase):
    def test_default_get_does_not_write_host_caps(self):
        self._agent("system", status="online")
        code, body = self._call("GET", "/v1/cp/hosts", headers={"Authorization": ""})
        self.assertEqual(code, 200, body)
        self.assertEqual(body["count"], 0, "stored rows only: nothing was synced by the read")
        code, body = self._call("GET", "/v1/cp/hosts?refresh=true", headers={"Authorization": ""})
        self.assertEqual(code, 200, body)
        self.assertGreaterEqual(body["count"], 1)
