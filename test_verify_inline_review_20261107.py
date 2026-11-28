"""No inline brief review on verify jobs; a same-status re-PATCH keeps ``ended_at`` (2026-11-07).

Live 72 h: 173 of 538 done verify rows carried a hive-reviewer brief review (EIH Nemotron, every one
APPROVE of a control-plane-generated brief). The reviewer PATCHes the row with its status echoed
back, and the bus re-stamped ``ended_at`` on every terminal write, so those rows ended 5 h after the
run (p50 lag 304 min): the "verify p90 328 min" was the review's timestamp, not the suite's.
"""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")
os.environ.setdefault("AGENT_BUS_DB", os.path.join(tempfile.mkdtemp(prefix="hive-verify-inline-"), "t.db"))

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.bus.routers import jobs as jobs_router  # noqa: E402

BRIEF = {"model": "nvidia/nemotron-3-ultra-550b-a55b", "review_text": "VERDICT: APPROVE", "reviewed_at": 1.0}
MEASURED = {
    "via": "hive_worker",
    "verify": True,
    "repo": "mnemos",
    "head_sha": "886d637161610c24564c69ed12f1bfb81a9c62f5",
    "base_sha": "a" * 40,
    "tests_base": {"passed": 6192, "failed": 9},
    "tests_head": {"passed": 6192, "failed": 9},
    "verdict": {"verdict": "measured"},
    "deliverable": "base 6192 passed/9 failed; head 6192 passed/9 failed",
    "attribution": {"status": "not_applicable"},
}


class BriefReviewHelperTests(unittest.TestCase):
    def test_a_new_brief_entry_is_an_addition(self):
        self.assertTrue(jobs_router._adds_brief_review({}, {"hive_reviews": [BRIEF]}))
        self.assertTrue(jobs_router._adds_brief_review(json.dumps({"x": 1}), {"hive_reviews": [BRIEF]}))

    def test_carried_entries_and_delivery_records_are_not(self):
        self.assertFalse(jobs_router._adds_brief_review({"hive_reviews": [BRIEF]}, {"hive_reviews": [BRIEF]}))
        self.assertFalse(jobs_router._adds_brief_review({}, {"hive_reviews": [{"stage": "delivery", "model": "m"}]}))
        self.assertFalse(jobs_router._adds_brief_review({}, {"tests_head": {}}))
        self.assertFalse(jobs_router._adds_brief_review({}, None))

    def test_the_switch_defaults_off(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop(jobs_router.VERIFY_INLINE_REVIEW_ENV, None)
            self.assertFalse(jobs_router.verify_inline_review_enabled())
        with mock.patch.dict(os.environ, {jobs_router.VERIFY_INLINE_REVIEW_ENV: "1"}):
            self.assertTrue(jobs_router.verify_inline_review_enabled())


class BusTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await hive_repo().init()
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t")
        c = self.client
        r = await c.post(
            "/v1/agents/register",
            json={
                "kind": "opencode",
                "host": "studio",
                "runtime": "opencode",
                "status": "online",
                "capabilities": ["code", "orchestrate"],
                "cost_tier": "C",
                "auth_method": "api",
            },
        )
        self.submitter = r.json()["urn"]
        r = await c.post(
            "/v1/agents/register",
            json={
                "kind": "zeroclaw",
                # one worker per test: the bus paces claims per worker, and a shared one gets 204 on the second test
                "host": f"hydra-{self._testMethodName[-24:]}",
                "runtime": "zeroclaw",
                "status": "online",
                "capabilities": ["code", "bash", "python"],
                "cost_tier": "B",
                "auth_method": "api",
            },
        )
        self.worker = r.json()["urn"]
        await c.post("/v1/agents/heartbeat", json={"urn": self.worker})

    async def asyncTearDown(self):
        await self.client.aclose()

    async def _done_job(self, kind: str, description: str, result: dict) -> tuple[str, float]:
        c = self.client
        r = await c.post(
            "/v1/jobs",
            json={
                "kind": kind,
                # the bus answers an identical (kind, description) from its result cache: one brief per test
                "description": f"{description} ({self._testMethodName})",
                "submitter_urn": self.submitter,
                "priority": 99,
                "eligible_kinds": ["zeroclaw"],
                "max_retries": 0,
                "zero_retry_reason": "test terminal disposition without automatic retry",
                # identical briefs coalesce onto the first job; each test needs its own
                "idempotency_key": f"test:{self._testMethodName}",
            },
        )
        self.assertEqual(r.status_code, 200, r.text)
        jid = r.json()["id"]
        # a targeted claim: the suite shares one bus database, and /v1/jobs/next may hand out another test's job
        r = await c.post(f"/v1/jobs/{jid}/claim", params={"by": self.worker})
        self.assertEqual(r.status_code, 200, r.text)
        r = await c.patch(f"/v1/jobs/{jid}", json={"status": "done", "claimed_by": self.worker, "result": result})
        self.assertEqual(r.status_code, 200, r.text)
        row = (await c.get(f"/v1/jobs/{jid}")).json()
        return jid, float(row["ended_at"])

    async def _reviewer_patch(self, jid: str):
        """What /opt/hive-reviewer.py sends: the row's status echoed, the result plus its brief review."""
        c = self.client
        row = (await c.get(f"/v1/jobs/{jid}")).json()
        result = row["result"] if isinstance(row["result"], dict) else json.loads(row["result"])
        result["hive_reviews"] = [BRIEF]
        return await c.patch(
            f"/v1/jobs/{jid}", json={"status": row["status"], "result": result, "claimed_by": row["claimed_by"]}
        )

    async def test_a_verify_job_refuses_the_brief_review_and_keeps_its_end(self):
        jid, ended = await self._done_job(
            "verify:build:zeroclaw", "[verify] read-only verification of 886d63716161. Run the suite.", dict(MEASURED)
        )
        with mock.patch.dict(os.environ, {jobs_router.VERIFY_INLINE_REVIEW_ENV: "0"}):
            r = await self._reviewer_patch(jid)
        self.assertEqual(r.status_code, 409, r.text)
        row = (await self.client.get(f"/v1/jobs/{jid}")).json()
        result = row["result"] if isinstance(row["result"], dict) else json.loads(row["result"])
        self.assertNotIn("hive_reviews", result)
        self.assertEqual(float(row["ended_at"]), ended)

    async def test_the_kill_switch_restores_the_review_but_never_moves_the_end(self):
        jid, ended = await self._done_job(
            "verify:build:zeroclaw", "[verify] read-only verification of 886d63716161. Run the suite.", dict(MEASURED)
        )
        with mock.patch.dict(os.environ, {jobs_router.VERIFY_INLINE_REVIEW_ENV: "1"}):
            r = await self._reviewer_patch(jid)
        self.assertEqual(r.status_code, 200, r.text)
        row = (await self.client.get(f"/v1/jobs/{jid}")).json()
        result = row["result"] if isinstance(row["result"], dict) else json.loads(row["result"])
        self.assertEqual(result["hive_reviews"][0]["review_text"], "VERDICT: APPROVE")
        self.assertEqual(float(row["ended_at"]), ended, "a same-status write is not the job ending again")

    async def test_other_kinds_still_take_the_brief_review(self):
        jid, ended = await self._done_job(
            "test:brief-review", "BRIEF REVIEW STILL APPLIES TO ORDINARY JOBS", {"summary": "ok", "commits": []}
        )
        r = await self._reviewer_patch(jid)
        self.assertEqual(r.status_code, 200, r.text)
        row = (await self.client.get(f"/v1/jobs/{jid}")).json()
        self.assertEqual(float(row["ended_at"]), ended)


if __name__ == "__main__":
    unittest.main()
