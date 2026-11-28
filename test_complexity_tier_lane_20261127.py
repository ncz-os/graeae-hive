"""Fault 2026-11-27: a submitter could not declare an authoring job's complexity.

The worker routes on ``job.get("complexity_tier")`` (light|standard|heavy|critical)
and ``job.get("lane")``: a heavy or critical job asks the bus for the "hard"
lane on ``GET /v1/route/select``. But ``JobCreate`` had neither field, pydantic
dropped them on POST /v1/jobs, and no column stored them -- so EVERY authoring
job routed as the default coding lane and complex work landed on the free local
rung first. Live: a multi-backend persistence task and a RiskyEats queue fix
both went to local models and came back no_commits_author / failed_row_empty_diff.

These tests pin the whole chain:

  * the schema validates the tier against ``complexity.TAGS`` and the lane
    against the route-select lanes (an invalid tier is a 422, never a silent
    drop);
  * POST /v1/jobs stores both, GET /v1/jobs and GET /v1/jobs/{id} return them,
    and the claim payload carries them (the worker's own read);
  * an omitted tier/lane is NULL and keeps today's behaviour;
  * the worker asks for ``lane=hard`` for a heavy job (the existing worker
    test seam) and never downgrades a declared tier.
"""

from __future__ import annotations

import os
import tempfile
import unittest
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")
os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")
os.environ.setdefault("HIVE_BUS_ADMIN_TOKEN", "test-admin-token")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus.deps import hive_repo as _default_hive_repo  # noqa: E402
from hive.bus.schemas import JOB_LANES, JobCreate, JobOut  # noqa: E402
from hive.cp import complexity as cx  # noqa: E402

SUBMITTER = "urn:agent:opencode:studio:s1"
WORKER = "urn:agent:zeroclaw:studio:w1"


class SchemaValidationTests(unittest.TestCase):
    """The two fields are validated, not merely accepted."""

    def test_complexity_tier_is_validated_against_the_tier_table(self):
        for tier in cx.TAGS:
            req = JobCreate(submitter_urn="urn:s", kind="code-edit", complexity_tier=tier)
            self.assertEqual(req.complexity_tier, tier)

    def test_an_unknown_tier_is_refused(self):
        with self.assertRaises(Exception) as ctx:
            JobCreate(submitter_urn="urn:s", kind="code-edit", complexity_tier="enormous")
        self.assertIn("complexity_tier", str(ctx.exception))

    def test_the_lane_is_validated_against_the_route_select_lanes(self):
        for lane in JOB_LANES:
            req = JobCreate(submitter_urn="urn:s", kind="code-edit", lane=lane)
            self.assertEqual(req.lane, lane)

    def test_an_unknown_lane_is_refused(self):
        with self.assertRaises(Exception) as ctx:
            JobCreate(submitter_urn="urn:s", kind="code-edit", lane="freeway")
        self.assertIn("lane", str(ctx.exception))

    def test_both_fields_are_optional(self):
        req = JobCreate(submitter_urn="urn:s", kind="code-edit")
        self.assertIsNone(req.complexity_tier)
        self.assertIsNone(req.lane)

    def test_job_out_declares_both_fields(self):
        fields = JobOut.model_fields
        self.assertIn("complexity_tier", fields)
        self.assertIn("lane", fields)
        out = JobOut(id="j1", submitter_urn="urn:s", kind="code-edit", status="queued", complexity_tier="heavy")
        self.assertEqual(out.model_dump()["complexity_tier"], "heavy")
        legacy = JobOut(id="j2", submitter_urn="urn:s", kind="code-edit", status="queued")
        self.assertIsNone(legacy.model_dump()["complexity_tier"])


class RoundTripTests(unittest.IsolatedAsyncioTestCase):
    """The full ASGI app against a temp sqlite DB: POST -> GET -> claim."""

    async def asyncSetUp(self):
        from hive.bus import deps

        self._td = tempfile.TemporaryDirectory()
        env = mock.patch.dict(os.environ, {"AGENT_BUS_DB": os.path.join(self._td.name, "complexity.db")})
        env.start()
        self.addCleanup(env.stop)
        repository = mock.patch.object(deps, "_HIVE_REPO", None)
        repository.start()
        self.addCleanup(repository.stop)
        await _default_hive_repo().init()
        from hive.bus.domain import branch_admission as ba

        self._remote_patch = mock.patch.object(ba, "resolve_remote_url", return_value="ssh://git@example.test/repo")
        self._remote_patch.start()
        self.addCleanup(self._remote_patch.stop)
        self._admission_patch = mock.patch(
            "hive.bus.routers.jobs.branch_admission",
            side_effect=lambda **kwargs: ba.branch_admission(
                **kwargs,
                resolver=lambda repo: "ssh://git@example.test/repo",
                prober=lambda url, ref: "exists" if ref == "main" else "missing",
            ),
        )
        self._admission_patch.start()
        self.addCleanup(self._admission_patch.stop)
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t")

    async def asyncTearDown(self):
        await self.client.aclose()
        self._td.cleanup()

    async def _register(self, urn_kind: str, host: str) -> str:
        runtime = "opencode" if urn_kind == "opencode" else "zeroclaw"
        r = await self.client.post(
            "/v1/agents/register",
            json={
                "kind": urn_kind,
                "host": host,
                "runtime": runtime,
                "status": "online",
                "capabilities": ["code"],
                "cost_tier": "B",
                "auth_method": "api",
            },
        )
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()["urn"]

    async def _post(self, submitter: str, **extra):
        payload = {
            "kind": "code-edit",
            "description": "complexity-roundtrip",
            "submitter_urn": submitter,
            "site": "internal",
            "repo": "org/repo",
            "eligible_kinds": ["zeroclaw"],
        }
        payload.update(extra)
        return await self.client.post("/v1/jobs", json=payload)

    async def test_post_with_a_tier_stores_it_and_returns_it(self):
        submitter = await self._register("opencode", "studio")
        await self._register("zeroclaw", "studio")
        resp = await self._post(submitter, complexity_tier="heavy")
        self.assertEqual(resp.status_code, 200, resp.text)
        jid = resp.json()["id"]

        got = (await self.client.get(f"/v1/jobs/{jid}")).json()
        self.assertEqual(got["complexity_tier"], "heavy")
        self.assertIsNone(got["lane"])

        listed = (await self.client.get("/v1/jobs?limit=50")).json()["jobs"]
        row = next(j for j in listed if j["id"] == jid)
        self.assertEqual(row["complexity_tier"], "heavy")
        self.assertIn("lane", row)

    async def test_the_claim_payload_carries_the_tier_and_the_lane(self):
        submitter = await self._register("opencode", "studio")
        worker = await self._register("zeroclaw", "studio")
        resp = await self._post(submitter, complexity_tier="heavy", lane="hard")
        self.assertEqual(resp.status_code, 200, resp.text)

        claim = await self.client.post(f"/v1/jobs/next?agent_urn={worker}")
        self.assertEqual(claim.status_code, 200, claim.text)
        job = claim.json()
        self.assertEqual(job["status"], "claimed")
        # The key names ARE the contract with deploy/hive_worker.py:
        # job.get("complexity_tier") and job.get("lane").
        self.assertIn("complexity_tier", job)
        self.assertIn("lane", job)
        self.assertEqual(job["complexity_tier"], "heavy")
        self.assertEqual(job["lane"], "hard")

    async def test_an_invalid_tier_is_a_422(self):
        submitter = await self._register("opencode", "studio")
        await self._register("zeroclaw", "studio")
        resp = await self._post(submitter, complexity_tier="enormous")
        self.assertEqual(resp.status_code, 422, resp.text)

    async def test_an_invalid_lane_is_a_422(self):
        submitter = await self._register("opencode", "studio")
        await self._register("zeroclaw", "studio")
        resp = await self._post(submitter, lane="freeway")
        self.assertEqual(resp.status_code, 422, resp.text)

    async def test_an_omitted_tier_is_null_and_keeps_todays_behaviour(self):
        submitter = await self._register("opencode", "studio")
        worker = await self._register("zeroclaw", "studio")
        resp = await self._post(submitter)
        self.assertEqual(resp.status_code, 200, resp.text)
        jid = resp.json()["id"]

        got = (await self.client.get(f"/v1/jobs/{jid}")).json()
        self.assertIsNone(got["complexity_tier"])
        self.assertIsNone(got["lane"])

        claim = await self.client.post(f"/v1/jobs/next?agent_urn={worker}")
        job = claim.json()
        self.assertIn("complexity_tier", job)
        self.assertIsNone(job["complexity_tier"])
        self.assertIn("lane", job)
        self.assertIsNone(job["lane"])


class NeverDowngradeTests(unittest.TestCase):
    """The diff-based recomputation may RAISE the tier, never lower it."""

    def test_a_declared_tier_survives_a_smaller_diff(self):
        from hive.review_policy import tier_of

        row = {
            "complexity_tier": "heavy",
            "result": {"files_changed": ["docs/readme.md"], "diff_lines": 3},
        }
        self.assertEqual(tier_of(row), "heavy")

    def test_a_declared_tier_is_raised_by_a_bigger_diff(self):
        from hive.review_policy import tier_of

        row = {
            "complexity_tier": "light",
            "result": {"files_changed": ["hive/auth.py"], "diff_lines": 10},
        }
        self.assertEqual(tier_of(row), "critical")

    def test_the_effective_tag_rule_is_unchanged(self):
        self.assertEqual(cx.effective_tag("heavy", "light"), "heavy")
        self.assertEqual(cx.effective_tag("light", "critical"), "critical")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
