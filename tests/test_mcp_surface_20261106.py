"""The MCP surface is generated from the bus route table (operator, 2026-11-06).

"Expose all hive tools on the unified MCP layer": every bus route is an MCP
tool unless a hand-written bridge tool covers it or it sits on the deny list
with a reason. These tests pin that coverage, the naming, the tiers and the
request building. They need no MCP SDK (:mod:`hive.mcp.surface` is pure).
"""

from __future__ import annotations

import os
import pathlib
import sys
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

os.environ.setdefault("HIVE_BACKEND", "sqlite")

from hive.bus.app import app  # noqa: E402
from hive.mcp import surface  # noqa: E402

ORCH = "urn:agent:claude-code:studio:2bb420a1-e799-4062-a7b4-8278be4c4f52"
WORKER = "urn:agent:zeroclaw:hydra:1"

EXPECTED_ADMIN = {
    ("POST", "/v1/admin/jobs/requeue"),
    ("POST", "/v1/admin/jobs/requeue/v2"),
    ("POST", "/v1/agents/{urn_path}/plan-reset"),
    ("POST", "/v1/admin/jobs/review"),
    ("POST", "/v1/admin/jobs/review-reroute"),
    ("POST", "/v1/admin/jobs/offer"),
    ("POST", "/v1/admin/jobs/purge"),
    ("POST", "/v1/admin/jobs/reclassify"),
    ("POST", "/v1/admin/jobs/upstream"),
    ("POST", "/v1/admin/upstream/external"),
    ("POST", "/v1/admin/cp/approve"),
    ("POST", "/v1/admin/cp/pins/convert"),
    ("POST", "/v1/cp/questions/{question_id}/answer"),
    ("POST", "/v1/admin/hosts/{host}/maintenance"),
    ("GET", "/v1/admin/hosts/{host}/maintenance"),
    ("POST", "/v1/stats/provider-facts"),
    ("POST", "/v1/jobs/record"),
    ("GET", "/v1/admin/jobs/{job_id}/history"),
    ("POST", "/v1/jobs/purge"),
    ("POST", "/v1/jobs/{job_id}/codex-authorization"),
    ("PUT", "/v1/cp/loops/{loop}"),
    ("POST", "/v1/cp/replay"),
    ("POST", "/v1/cp/operations/apply"),
    ("POST", "/v1/cp/operations/receipts"),
}

EXPECTED_DESTRUCTIVE_ADMIN = {
    "hive_admin_jobs_requeue",
    "hive_admin_jobs_requeue_v2",
    "hive_cp_operations_apply",
    "hive_admin_jobs_purge",
    "hive_admin_jobs_reclassify",
    "hive_admin_cp_approve",
    "hive_admin_hosts_maintenance",
    "hive_jobs_purge",
}


class SurfaceCoverageTests(unittest.TestCase):
    def setUp(self):
        self.registry = surface.build_registry(app)
        self.by_route = {(t.method, t.path): t for t in self.registry.values()}

    def test_every_route_is_exposed_or_denied_with_a_reason(self):
        unaccounted = []
        for method, path, _route in surface.api_routes(app):
            key = (method, path)
            if key in self.by_route or key in surface.LEGACY_TOOLS:
                continue
            reason = surface.DENY.get(key)
            if not (reason and reason.strip()):
                unaccounted.append(f"{method} {path}")
        self.assertEqual(unaccounted, [], "route is neither an MCP tool nor on surface.DENY with a reason")

    def test_deny_and_legacy_entries_name_real_routes(self):
        live = {(m, p) for m, p, _ in surface.api_routes(app)}
        self.assertEqual(set(surface.DENY) - live, set(), "stale DENY entry")
        self.assertEqual(set(surface.LEGACY_TOOLS) - live, set(), "stale LEGACY_TOOLS entry")
        self.assertEqual(set(surface.DENY) & set(surface.LEGACY_TOOLS), set())

    def test_new_route_becomes_a_tool_by_default(self):
        from fastapi import FastAPI

        extra = FastAPI()

        @extra.get("/v1/widgets/{widget_id}")
        async def get_widget(widget_id: str, verbose: bool = False):
            """Fetch one widget."""
            return {}

        @extra.post("/v1/widgets/{widget_id}/polish")
        async def polish_widget(widget_id: str):
            return {}

        reg = surface.build_registry(extra)
        self.assertEqual(set(reg), {"hive_widgets_get", "hive_widgets_polish"})
        tool = reg["hive_widgets_get"]
        self.assertEqual(tool.tier, "read")
        self.assertEqual(tool.input_schema["required"], ["widget_id"])
        self.assertIn("verbose", tool.input_schema["properties"])
        self.assertIn("Fetch one widget.", tool.description)
        self.assertEqual(reg["hive_widgets_polish"].tier, "agent")

    def test_names_are_unique_prefixed_and_do_not_shadow_hand_written_tools(self):
        names = list(self.registry)
        self.assertEqual(len(names), len(set(names)))
        for name in names:
            self.assertRegex(name, r"^hive_[a-z0-9_]+$")
        self.assertEqual(set(names) & set(surface.LEGACY_TOOLS.values()), set())

    def test_a_name_collision_is_an_error(self):
        from fastapi import FastAPI

        clash = FastAPI()

        @clash.get("/v1/a-b")
        async def one():
            return {}

        @clash.get("/v1/a_b")
        async def two():
            return {}

        with self.assertRaises(ValueError):
            surface.build_registry(clash)

    def test_tool_schemas_are_self_contained_objects(self):
        for tool in self.registry.values():
            schema = tool.input_schema
            self.assertEqual(schema["type"], "object", tool.name)
            self.assertIsInstance(schema["properties"], dict, tool.name)
            for req in schema.get("required", []):
                self.assertIn(req, schema["properties"], f"{tool.name}: {req}")
            self.assertNotIn("$ref", repr(schema), f"{tool.name} has an unresolved $ref")
            for header in ("X-Hive-Actor", "X-Hive-Token", "authorization"):
                self.assertNotIn(header, schema["properties"], tool.name)
            self.assertTrue(tool.description, tool.name)


class SurfaceTierTests(unittest.TestCase):
    def setUp(self):
        self.registry = surface.build_registry(app)
        self.by_route = {(t.method, t.path): t for t in self.registry.values()}

    def test_admin_tier_is_exactly_the_orchestrator_gated_routes(self):
        admin = {(t.method, t.path) for t in self.registry.values() if t.tier == "admin"}
        self.assertEqual(admin, EXPECTED_ADMIN)

    def test_every_other_get_is_read_and_every_other_mutation_is_agent(self):
        for tool in self.registry.values():
            if tool.tier == "admin":
                continue
            self.assertEqual(tool.tier, "read" if tool.method == "GET" else "agent", tool.name)

    def test_destructive_annotation(self):
        destructive_admin = {t.name for t in self.registry.values() if t.destructive and t.tier == "admin"}
        self.assertEqual(destructive_admin, EXPECTED_DESTRUCTIVE_ADMIN)
        self.assertFalse(any(t.destructive for t in self.registry.values() if t.tier == "read"))
        self.assertTrue(self.registry["hive_schedules_delete"].destructive)

    def test_admin_tools_are_visible_only_to_an_orchestrator_session(self):
        everyone = surface.visible_tools(self.registry, orchestrator=False)
        self.assertFalse(any(t.tier == "admin" for t in everyone))
        self.assertTrue(any(t.tier == "read" for t in everyone))
        self.assertTrue(any(t.tier == "agent" for t in everyone))
        orch = surface.visible_tools(self.registry, orchestrator=True)
        self.assertEqual(len(orch), len(self.registry))

    def test_session_predicate_shares_the_bus_kinds(self):
        env = mock.patch.dict(os.environ)  # restores the whole environment afterwards
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("HIVE_ORCHESTRATOR_KINDS", None)
        self.assertTrue(surface.session_is_orchestrator(ORCH, True))
        for urn in ("urn:agent:codex:h:s", "urn:agent:opencode:h:s", "urn:agent:doctor:h:s", "urn:agent:system:h:s"):
            self.assertTrue(surface.session_is_orchestrator(urn, True), urn)
        self.assertFalse(surface.session_is_orchestrator(ORCH, False), "needs the bridge admin scope too")
        for urn in (WORKER, "urn:agent:freebuff:h:s", "urn:agent:verifier:h:s", "", None, "operator"):
            self.assertFalse(surface.session_is_orchestrator(urn, True), urn)
        with mock.patch.dict(os.environ, {"HIVE_ORCHESTRATOR_KINDS": "zeroclaw"}):
            self.assertTrue(surface.session_is_orchestrator(WORKER, True))
            self.assertFalse(surface.session_is_orchestrator(ORCH, True))


class SurfaceRequestTests(unittest.TestCase):
    def setUp(self):
        self.registry = surface.build_registry(app)

    def test_body_fields_path_and_query(self):
        req = surface.build_request(self.registry["hive_admin_jobs_requeue"], {"job_ids": ["j1"], "reason": "r"})
        self.assertEqual(
            req,
            {
                "method": "POST",
                "path": "/v1/admin/jobs/requeue",
                "params": {},
                "json": {"job_ids": ["j1"], "reason": "r"},
            },
        )
        req = surface.build_request(self.registry["hive_cp_loops_set"], {"loop": "placer", "mode": "dry_run"})
        self.assertEqual(req["method"], "PUT")
        self.assertEqual(req["path"], "/v1/cp/loops/placer")
        self.assertEqual(req["json"], {"mode": "dry_run"})
        req = surface.build_request(self.registry["hive_jobs_claim"], {"job_id": "a/b", "by": WORKER})
        self.assertEqual(req["path"], "/v1/jobs/a%2Fb/claim")
        self.assertEqual(req["params"], {"by": WORKER})
        self.assertNotIn("json", req)

    def test_urn_path_parameter_keeps_its_colons(self):
        req = surface.build_request(self.registry["hive_agents_throttle"], {"urn_path": WORKER})
        self.assertEqual(req["path"], f"/v1/agents/{WORKER}/throttle")

    def test_none_query_values_are_dropped_but_falsy_values_kept(self):
        tool = self.registry["hive_schedules_update"]
        req = surface.build_request(tool, {"sid": "s1", "enabled": False, "interval_seconds": None})
        self.assertEqual(req["params"], {"enabled": False})

    def test_missing_and_unknown_arguments_are_refused(self):
        with self.assertRaisesRegex(ValueError, "missing required"):
            surface.build_request(self.registry["hive_admin_jobs_requeue"], {})
        with self.assertRaisesRegex(ValueError, "unknown argument"):
            surface.build_request(self.registry["hive_admin_jobs_requeue"], {"job_ids": [], "bogus": 1})

    def test_bus_registry_is_cached_and_matches_build(self):
        self.assertIs(surface.bus_registry(), surface.bus_registry())
        self.assertEqual(set(surface.bus_registry()), set(self.registry))


if __name__ == "__main__":
    unittest.main()
