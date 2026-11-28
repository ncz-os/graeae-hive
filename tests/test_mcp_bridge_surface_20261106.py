"""The bridge serves the generated surface with tiers (operator, 2026-11-06).

* tools/list: the 18 hand-written tools first and unchanged, then every
  generated read/agent tool; admin / control-plane tools only for a session
  whose ``X-Hive-Actor`` is an orchestrator kind (and that holds the bridge
  admin scope). Read tools carry ``readOnlyHint``; purge / reclassify /
  requeue / approve / maintenance carry ``destructiveHint``.
* tools/call: an admin tool from a non-orchestrator session is refused with
  ``orchestrator_only`` and makes no bus call; from an orchestrator it forwards
  the actor as ``X-Hive-Actor`` with the bus admin token. Hand-written tools
  keep their exact wire behaviour.

Skips cleanly (with a reason) where the installed ``mcp`` is not the 2.x the
bridge requires, like the bridge characterisation suite.
"""

from __future__ import annotations

import json
import pathlib
import sys
import unittest
from typing import Any

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

import httpx  # noqa: E402
import pytest  # noqa: E402

try:
    from hive.mcp import bridge as bridge_mod
except Exception as _exc:  # pragma: no cover - exercised only without mcp 2.x
    _import_exc = _exc
    bridge_mod = None  # type: ignore[assignment]
else:
    _import_exc = None

pytestmark = pytest.mark.skipif(
    bridge_mod is None,
    reason=(
        "hive.mcp.bridge not importable in this environment "
        f"({type(_import_exc).__name__}: {_import_exc}); the module's own gate "
        "requires mcp>=2,<3 -- declared runtime dependency"
    ),
)

ORCH = "urn:agent:claude-code:studio:2bb420a1-e799-4062-a7b4-8278be4c4f52"
WORKER = "urn:agent:zeroclaw:hydra:1"

LEGACY = [
    "hive_agent_list",
    "hive_agent_register",
    "hive_job_create",
    "hive_job_next",
    "hive_job_list",
    "hive_job_update",
    "hive_message_publish",
    "hive_message_list",
    "mnemos_memory_search",
    "hive_repo_list",
    "hive_repo_get",
    "hive_repo_context",
    "mnemos_memory_create",
    "mnemos_memory_get",
    "graeae_consult",
    "graeae_muses",
    "graeae_modes",
    "graeae_get",
]


def _response(status_code: int = 200, json_data: Any = None):
    body = json.dumps(json_data if json_data is not None else {}).encode()
    return httpx.Response(status_code, request=httpx.Request("POST", "http://fake-bus/x"), content=body)


class _FakeBus:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def request(self, method: str, url: str, **kw: Any):
        self.calls.append({"method": method, "url": url, **kw})
        return _response(200, {"ok": True})


class _Ctx:
    """A request context the way the SDK hands it to the adapter."""

    def __init__(self, actor: str | None = None, scopes=("bridge:use", "bridge:admin")):
        headers = [(b"x-hive-actor", actor.encode())] if actor else []
        user = type("U", (), {"scopes": list(scopes)})()
        self.request = type("R", (), {"scope": {"user": user, "headers": headers}})()


class _Fixture(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self._swapped: list[tuple[str, Any]] = []
        self.bus = _FakeBus()
        self.swap(
            client=self.bus,
            HIVE_URL="http://fake-bus",
            HIVE_BUS_TOKEN="hive-tok",
            HIVE_BUS_ADMIN_TOKEN="hive-admin-tok",
            MCP_BRIDGE_TOKEN="",
            MCP_BRIDGE_ADMIN_TOKEN="",
        )

    def tearDown(self) -> None:
        for name, value in reversed(self._swapped):
            setattr(bridge_mod, name, value)

    def swap(self, **kw: Any) -> None:
        for name, value in kw.items():
            self._swapped.append((name, getattr(bridge_mod, name)))
            setattr(bridge_mod, name, value)

    @staticmethod
    def payload(outcome) -> dict:
        return json.loads(outcome.content[0].text)


class BridgeSurfaceListTests(_Fixture):
    async def test_hand_written_tools_come_first_and_unchanged(self):
        tools = await bridge_mod.handle_list_tools()
        self.assertEqual([t.name for t in tools[: len(LEGACY)]], LEGACY)

    async def test_default_listing_has_reads_and_agent_mutations_but_no_admin(self):
        names = {t.name for t in await bridge_mod.handle_list_tools()}
        self.assertIn("hive_jobs_get", names)
        self.assertIn("hive_cp_loops", names)
        self.assertIn("hive_agents_heartbeat", names)
        self.assertNotIn("hive_admin_jobs_requeue", names)
        self.assertNotIn("hive_cp_loops_set", names)
        self.assertNotIn("hive_jobs_purge", names)

    async def test_orchestrator_session_lists_the_admin_tier(self):
        tools = {t.name: t for t in await bridge_mod.handle_list_tools(actor=ORCH, admin_authorized=True)}
        for name in ("hive_admin_jobs_requeue", "hive_admin_jobs_reclassify", "hive_cp_loops_set", "hive_cp_replay"):
            self.assertIn(name, tools)
        self.assertTrue(tools["hive_admin_jobs_purge"].annotations.destructive_hint)
        self.assertTrue(tools["hive_admin_jobs_requeue"].annotations.destructive_hint)
        self.assertTrue(tools["hive_jobs_get"].annotations.read_only_hint)
        self.assertFalse(tools["hive_cp_replay"].annotations.destructive_hint)
        names = [t.name for t in await bridge_mod.handle_list_tools(actor=ORCH, admin_authorized=True)]
        self.assertEqual(len(names), len(set(names)))

    async def test_worker_or_unscoped_session_does_not_list_admin(self):
        for actor, scoped in ((WORKER, True), (ORCH, False), (None, True)):
            with self.subTest(actor=actor, scoped=scoped):
                names = {t.name for t in await bridge_mod.handle_list_tools(actor=actor, admin_authorized=scoped)}
                self.assertNotIn("hive_admin_jobs_requeue", names)

    async def test_the_sdk_adapter_reads_the_session_actor(self):
        self.assertEqual(bridge_mod._bridge_actor(_Ctx(ORCH)), ORCH)
        self.assertEqual(bridge_mod._bridge_actor(_Ctx()), "")
        self.assertEqual(bridge_mod._bridge_actor(type("C", (), {})()), "")


class BridgeSurfaceCallTests(_Fixture):
    async def test_admin_tool_refused_for_a_worker_without_a_bus_call(self):
        out = await bridge_mod.handle_call_tool(
            "hive_admin_jobs_requeue", {"job_ids": ["j"]}, admin_authorized=True, actor=WORKER
        )
        self.assertTrue(out.is_error)
        self.assertEqual(self.payload(out)["error"], "orchestrator_only")
        self.assertEqual(self.bus.calls, [])

    async def test_admin_tool_refused_without_the_bridge_admin_scope(self):
        out = await bridge_mod.handle_call_tool(
            "hive_admin_jobs_requeue", {"job_ids": ["j"]}, admin_authorized=False, actor=ORCH
        )
        self.assertTrue(out.is_error)
        self.assertEqual(self.bus.calls, [])

    async def test_admin_tool_forwards_the_orchestrator_actor_with_the_admin_token(self):
        out = await bridge_mod.handle_call_tool(
            "hive_admin_jobs_requeue", {"job_ids": ["j"], "reason": "r"}, admin_authorized=True, actor=ORCH
        )
        self.assertFalse(out.is_error, out.content[0].text)
        (call,) = self.bus.calls
        self.assertEqual(call["method"], "POST")
        self.assertEqual(call["url"], "http://fake-bus/v1/admin/jobs/requeue")
        self.assertEqual(call["json"], {"job_ids": ["j"], "reason": "r"})
        self.assertEqual(call["headers"]["X-Hive-Actor"], ORCH)
        self.assertEqual(call["headers"]["Authorization"], "Bearer hive-admin-tok")

    async def test_read_and_agent_tools_use_the_plain_token_and_forward_the_actor(self):
        await bridge_mod.handle_call_tool("hive_jobs_get", {"job_id": "j1"}, actor=WORKER)
        await bridge_mod.handle_call_tool("hive_jobs_release", {"job_id": "j1"}, actor=WORKER)
        get, release = self.bus.calls
        self.assertEqual((get["method"], get["url"]), ("GET", "http://fake-bus/v1/jobs/j1"))
        self.assertEqual((release["method"], release["url"]), ("POST", "http://fake-bus/v1/jobs/j1/release"))
        for call in (get, release):
            self.assertEqual(call["headers"]["Authorization"], "Bearer hive-tok")
            self.assertEqual(call["headers"]["X-Hive-Actor"], WORKER)

    async def test_no_actor_sends_no_actor_header(self):
        await bridge_mod.handle_call_tool("hive_jobs_summary", {})
        (call,) = self.bus.calls
        self.assertNotIn("X-Hive-Actor", call["headers"])

    async def test_bad_arguments_are_a_structured_error_without_a_bus_call(self):
        out = await bridge_mod.handle_call_tool("hive_jobs_get", {}, actor=WORKER)
        self.assertTrue(out.is_error)
        self.assertIn("missing required", self.payload(out)["msg"])
        self.assertEqual(self.bus.calls, [])

    async def test_hand_written_tools_keep_their_wire(self):
        await bridge_mod.handle_call_tool("hive_job_list", {"status": "queued"}, actor=ORCH, admin_authorized=True)
        (call,) = self.bus.calls
        self.assertEqual((call["method"], call["url"]), ("GET", "http://fake-bus/v1/jobs"))
        self.assertEqual(call["params"], {"status": "queued"})
        self.assertNotIn("X-Hive-Actor", call["headers"])

    async def test_unknown_tool_is_still_a_structured_error(self):
        out = await bridge_mod.handle_call_tool("hive_no_such_tool", {})
        self.assertTrue(out.is_error)
        self.assertIn("unknown tool", self.payload(out)["error"])


if __name__ == "__main__":
    unittest.main()
