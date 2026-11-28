"""Job submission must carry the repo mapping its worker kind needs (2026-11-03).

Evidence: job 01a1a1cf-790f (build:zeroclaw, repo=None, project=None) was made
through MCP ``hive_job_create`` -- whose schema had no repo/project/branch
fields -- and dead-lettered after 20 workers declined it ``no_repo_mapping``.
"""

from __future__ import annotations

import os
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

from hive.bus.domain.jobs import repo_mapping_problem  # noqa: E402

try:
    from hive.mcp import bridge as bridge_mod
except Exception:  # pragma: no cover - needs mcp 2.x
    bridge_mod = None

NEW_FIELDS = (
    "repo",
    "project",
    "head_branch",
    "base_branch",
    "preferred_models",
    "eligible_kinds",
    "eligible_hosts",
    "pin_reason",
    "depends_on",
    "priority",
)


class RepoMappingProblemTests(unittest.TestCase):
    def test_repo_needing_kinds_without_repo_are_flagged(self):
        for kind in ("build:zeroclaw", "review:fix-1", "build:x", "review:doctor-owned"):
            msg = repo_mapping_problem(kind, None, None)
            self.assertIn("repo", msg or "", kind)
            self.assertIn(kind, msg)

    def test_blank_repo_is_missing_and_project_alone_is_not_enough(self):
        self.assertTrue(repo_mapping_problem("build:zeroclaw", "  ", "riskyeats"))
        self.assertTrue(repo_mapping_problem("build:zeroclaw", None, "riskyeats"))

    def test_repo_present_or_other_kind_is_fine(self):
        self.assertIsNone(repo_mapping_problem("build:zeroclaw", "riskyeats", None))
        self.assertIsNone(repo_mapping_problem("test:lifecycle", None, None))
        self.assertIsNone(repo_mapping_problem("research", None, None))


@unittest.skipIf(bridge_mod is None, "mcp 2.x not installed")
class ToolSchemaTests(unittest.IsolatedAsyncioTestCase):
    async def test_job_create_schema_declares_repo_fields_optional(self):
        tools = {t.name: t for t in await bridge_mod.handle_list_tools()}
        schema = tools["hive_job_create"].input_schema
        for f in NEW_FIELDS:
            self.assertIn(f, schema["properties"], f)
        self.assertEqual(set(schema["required"]), {"submitter_urn", "kind"})
        self.assertIn("repo", tools["hive_job_create"].description)


class SubmitPathTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        import agent_bus
        from hive.bus import deps

        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        for p in (
            mock.patch.dict(os.environ, {"AGENT_BUS_DB": os.path.join(self._td.name, "r.db")}),
            mock.patch.object(deps, "_HIVE_REPO", None),
        ):
            p.start()
            self.addCleanup(p.stop)
        await deps.hive_repo().init()
        self.c = httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t")

        async def reg(**kw):
            return await self.c.post(
                "/v1/agents/register",
                json={"host": "studio", "status": "online", "cost_tier": "B", "auth_method": "api", **kw},
            )

        r = await reg(kind="opencode", runtime="opencode", capabilities=["orchestrate"])
        self.sub = r.json()["urn"]
        await reg(kind="zeroclaw", runtime="zeroclaw", capabilities=["code", "heavy-repo", "linux-compile"])

    async def asyncTearDown(self):
        await self.c.aclose()

    def body(self, **kw):
        return {
            "kind": "build:zeroclaw",
            "description": "d",
            "submitter_urn": self.sub,
            "max_retries": 0,
            "zero_retry_reason": "test terminal disposition without automatic retry",
            **kw,
        }

    async def test_missing_repo_warns_by_default(self):
        r = await self.c.post("/v1/jobs", json=self.body())
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(any("no_repo_mapping" in w and "repo" in w for w in r.json()["warnings"]))

    async def test_strict_mode_rejects_with_422_naming_field(self):
        with mock.patch.dict(os.environ, {"HIVE_REQUIRE_JOB_REPO": "1"}):
            r = await self.c.post("/v1/jobs", json=self.body())
        self.assertEqual(r.status_code, 422, r.text)
        self.assertIn("repo", r.text)
        self.assertIn("build:zeroclaw", r.text)

    async def test_strict_mode_accepts_job_with_repo(self):
        with mock.patch.dict(os.environ, {"HIVE_REQUIRE_JOB_REPO": "1"}):
            r = await self.c.post("/v1/jobs", json=self.body(repo="riskyeats"))
        self.assertEqual(r.status_code, 200, r.text)
        self.assertFalse(any("no_repo_mapping" in w for w in r.json()["warnings"]))

    async def test_other_kinds_unaffected_in_strict_mode(self):
        with mock.patch.dict(os.environ, {"HIVE_REQUIRE_JOB_REPO": "1"}):
            r = await self.c.post("/v1/jobs", json=self.body(kind="test:lifecycle"))
        self.assertEqual(r.status_code, 200, r.text)


@unittest.skipIf(bridge_mod is None, "mcp 2.x not installed")
class ToolPassthroughTests(unittest.IsolatedAsyncioTestCase):
    async def test_new_fields_reach_the_bus_verbatim(self):
        from tests.test_mcp_bridge_characterisation_20261103 import _FakeBus

        bus = _FakeBus()
        orig = bridge_mod.client
        bridge_mod.client = bus
        self.addCleanup(setattr, bridge_mod, "client", orig)
        args = {
            "submitter_urn": "urn:a",
            "kind": "build:zeroclaw",
            "repo": "riskyeats",
            "project": "riskyeats",
            "head_branch": "hv/x",
            "base_branch": "main",
            "eligible_kinds": ["zeroclaw"],
            "depends_on": ["j1"],
            "priority": 2,
        }
        await bridge_mod.handle_call_tool("hive_job_create", dict(args))
        self.assertEqual(bus.calls[0]["json"], args)
