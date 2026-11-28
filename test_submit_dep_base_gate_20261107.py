"""Submit gate: a dependent job's non-default base must exist on origin (lane B, 2026-11-07).

A job submitted with ``depends_on`` and a ``base_branch`` that origin does not
have was accepted (with only a ``branch_not_verified`` warning when the bus
could not reach origin, or silently when ``head_branch`` already existed). It
then ran on a base that never existed. Now:

* base verifiably absent       -> 422 ``base_branch_missing``
* origin unreachable           -> 503 ``base_unverified_retryable`` (nothing queued)
* no trusted remote            -> 422 ``base_unverifiable``
* main-based / no depends_on   -> unchanged
* ``HIVE_SUBMIT_DEP_BASE_GATE=0`` -> the old behaviour (kill switch)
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
from hive.bus.domain import branch_admission as ba  # noqa: E402

REMOTE = "ssh://git@example.test/repo"


class GateUnitTests(unittest.TestCase):
    def test_applies_only_to_dependent_non_default_bases(self):
        self.assertTrue(ba.dep_base_gate_applies(depends_on=["d"], base_branch="feat/badge", env={}))
        self.assertFalse(ba.dep_base_gate_applies(depends_on=["d"], base_branch="main", env={}))
        self.assertFalse(ba.dep_base_gate_applies(depends_on=["d"], base_branch="master", env={}))
        self.assertFalse(ba.dep_base_gate_applies(depends_on=None, base_branch="feat/badge", env={}))
        self.assertFalse(ba.dep_base_gate_applies(depends_on=["d"], base_branch=None, env={}))
        self.assertFalse(
            ba.dep_base_gate_applies(
                depends_on=["d"], base_branch="lane/target", env={"HIVE_SUBMIT_DEFAULT_BASES": "lane/target"}
            )
        )
        self.assertFalse(
            ba.dep_base_gate_applies(depends_on=["d"], base_branch="feat/badge", env={"HIVE_SUBMIT_DEP_BASE_GATE": "0"})
        )

    def test_refusals(self):
        self.assertIsNone(ba.dep_base_gate(base_branch="b", base_state="exists"))
        self.assertEqual(ba.dep_base_gate(base_branch="b", base_state="missing")[0], 422)
        self.assertEqual(ba.dep_base_gate(base_branch="b", base_state="probe_unavailable")[0], 503)
        self.assertEqual(ba.dep_base_gate(base_branch="b", base_state="unresolvable")[0], 422)


class SubmitGateTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from hive.bus import deps

        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        env = mock.patch.dict(os.environ, {"AGENT_BUS_DB": os.path.join(self._td.name, "gate.db")})
        env.start()
        self.addCleanup(env.stop)
        repository = mock.patch.object(deps, "_HIVE_REPO", None)
        repository.start()
        self.addCleanup(repository.stop)
        await _default_hive_repo().init()
        self.present = {"main"}
        self.transport = False
        for p in (
            mock.patch.object(ba, "resolve_remote_url", side_effect=lambda repo: REMOTE),
            mock.patch.object(ba, "probe_remote_branch", side_effect=self._probe),
            mock.patch(
                "hive.bus.routers.jobs.branch_admission",
                side_effect=lambda **kw: ba.branch_admission(**kw, resolver=lambda repo: REMOTE, prober=self._probe),
            ),
        ):
            p.start()
            self.addCleanup(p.stop)
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t")
        self.addAsyncCleanup(self.client.aclose)
        self.submitter = await self._register()
        self.dep_id = (await self._submit(head_branch="feat/badge", base_branch="main")).json()["id"]

    def _probe(self, url, ref):
        if self.transport:
            return "probe_unavailable"
        return "exists" if ref in self.present else "missing"

    async def _register(self):
        r = await self.client.post(
            "/v1/agents/register",
            json={
                "kind": "opencode",
                "host": "studio",
                "runtime": "opencode",
                "status": "online",
                "capabilities": ["code"],
                "cost_tier": "B",
                "auth_method": "api",
            },
        )
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()["urn"]

    async def _submit(self, **fields):
        body = {
            "kind": "code-edit",
            "description": "dependent base gate test",
            "submitter_urn": self.submitter,
            "site": "internal",
            "repo": "org/repo",
            "priority": 5,
        }
        body.update(fields)
        return await self.client.post("/v1/jobs", json=body)

    async def test_missing_base_with_depends_on_is_rejected(self):
        r = await self._submit(head_branch="feat/share-card", base_branch="feat/badge", depends_on=[self.dep_id])
        self.assertEqual(r.status_code, 422, r.text)

    async def test_present_head_does_not_skip_the_base_check(self):
        self.present |= {"feat/share-card"}
        r = await self._submit(
            kind="review:brief",
            head_branch="feat/share-card",
            base_branch="feat/badge",
            depends_on=[self.dep_id],
        )
        self.assertEqual(r.status_code, 422, r.text)
        self.assertIn("base_branch_missing", r.text)

    async def test_unreachable_origin_fails_closed_retryable(self):
        self.transport = True
        r = await self._submit(head_branch="feat/share-card", base_branch="feat/badge", depends_on=[self.dep_id])
        self.assertEqual(r.status_code, 503, r.text)
        self.assertIn("base_unverified_retryable", r.text)

    async def test_no_head_branch_still_probes_the_base(self):
        r = await self._submit(base_branch="feat/badge", depends_on=[self.dep_id])
        self.assertEqual(r.status_code, 422, r.text)
        self.assertIn("base_branch_missing", r.text)

    async def test_present_base_is_accepted(self):
        self.present |= {"feat/badge"}
        r = await self._submit(head_branch="feat/share-card", base_branch="feat/badge", depends_on=[self.dep_id])
        self.assertEqual(r.status_code, 200, r.text)

    async def test_main_based_dependent_unchanged_when_unreachable(self):
        self.transport = True
        r = await self._submit(head_branch="feat/share-card", base_branch="main", depends_on=[self.dep_id])
        self.assertEqual(r.status_code, 200, r.text)

    async def test_kill_switch_restores_warning_only(self):
        self.transport = True
        with mock.patch.dict(os.environ, {"HIVE_SUBMIT_DEP_BASE_GATE": "0"}):
            r = await self._submit(head_branch="feat/share-card", base_branch="feat/badge", depends_on=[self.dep_id])
        self.assertEqual(r.status_code, 200, r.text)


if __name__ == "__main__":
    unittest.main()
