"""Characterisation tests for hive/mcp/bridge.py (FB125, 2026-11-03).

Brief pins, via the module's public entry points (``handle_list_tools``,
``handle_call_tool``, ``BridgeBearerAuth``) with a fake bus transport — no
network, nothing dials a host:

* tools/list: every advertised tool has a name, description and a JSON-schema
  object type; required-field lists only reference declared properties.
* tools/call: the wire matrix per tool (method/path/body/params, including the
  falsy-param filter, the id-popping PATCH, the register default-fill, and the
  repo_context mnemos fanout that tolerates per-query failures).
* argument validation + bus error mapping: unknown tool, missing arguments,
  bus 4xx/5xx (HTTPStatusError gets its own shape with status+body) all come
  back as structured, JSON-serialisable tool errors — never a traceback and
  never a kill of the process.
* separate downstream buses: Hive calls hit HIVE_URL, mnemos calls hit
  MNEMOS_URL; the auth header wiring (orchestrator registration requires the
  admin token, everything else the plain bus token).
* ASGI middleware: anonymous-LAN default, bearer accept maps for user/admin
  tokens, 401 with WWW-Authenticate on bad credentials.

KNOWN-LIMIT pin (recorded, not xfailable — it IS the current behaviour):
only ``httpx.HTTPStatusError`` gets a distinct error shape; timeouts and
connection errors fall into the generic ``{"error": type-name, "msg": ...}``
shape (commented at the pin) — a candidate follow-up finding.

Module-level import gate: bridge.py refuses to import when mcp major != 2
(source raises RuntimeError at import), so the whole suite skips cleanly (with
a reason) in environments without mcp 2.x. All urls/tokens here are synthetic.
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
    from hive.mcp.bridge import BridgeBearerAuth, _bridge_scopes  # noqa: E402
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


def _fake_response(status_code: int = 200, json_data: Any = None,
                   text: str = ""):
    """Minimal httpx.Response stand-in for the fake bus; body defaults to
    {} so uncanned calls still satisfy r.json()."""
    body = text.encode() if text else (
        json.dumps(json_data).encode() if json_data is not None else b"{}")
    return httpx.Response(status_code, request=httpx.Request(
        "POST", "http://fake-bus/v1/whatever"), content=body)


class _FakeBus:
    """Replaces bridge.client: records wire calls, returns canned responses.

    Queue items are canned httpx.Response instances or Exception instances
    (raised exactly where the bridge would see a transport error). Uncanned
    calls get a bare 200 {} so every matrix pin stays intentional.
    """

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.queue: list[Any] = []

    async def request(self, method: str, url: str, **kw: Any):
        self.calls.append({"method": method, "url": url, **kw})
        if self.queue:
            item = self.queue.pop(0)
            if isinstance(item, Exception):
                raise item
            return item
        return _fake_response()


class _BridgeClientFixture(unittest.IsolatedAsyncioTestCase):
    """Shared fixture only (named so pytest's ``*Tests`` collector passes it
    over): swaps the module's bus client and env-token constants per test."""

    def setUp(self) -> None:
        assert bridge_mod is not None
        self._swapped: list[tuple[str, Any]] = []
        self.bus = _FakeBus()
        self.swap(client=self.bus)
        # Synthetic defaults; individual tests override via self.swap().
        self.swap(MNEMOS_URL="http://mnemos-fb125.local")
        self.swap(MNEMOS_TOKEN="mnemos-tok-fb125")
        self.swap(HIVE_BUS_TOKEN="hive-tok-fb125")
        self.swap(HIVE_BUS_ADMIN_TOKEN="hive-admin-tok-fb125")
        self.swap(MCP_BRIDGE_TOKEN="")
        self.swap(MCP_BRIDGE_ADMIN_TOKEN="")

    def tearDown(self) -> None:
        for name, value in reversed(self._swapped):
            setattr(bridge_mod, name, value)
        self._swapped.clear()

    # -- helpers -----------------------------------------------------------
    def swap(self, **kw: Any) -> None:
        for name, value in kw.items():
            self._swapped.append((name, getattr(bridge_mod, name)))
            setattr(bridge_mod, name, value)

    async def call(self, name: str, args: dict[str, Any] | None = None,
                   admin: bool = False):
        return await bridge_mod.handle_call_tool(name, args or {},
                                                 admin_authorized=admin)


def _payload(outcome) -> dict[str, Any]:
    """Decode the single TextContent payload of a ToolCallOutcome."""
    texts = [c.text for c in outcome.content]
    assert texts and all(isinstance(t, str) and t for t in texts)
    out = [json.loads(t) for t in texts]
    assert len(out) == 1
    return out[0]


def _down(seen: list):
    async def app(scope, receive, send):
        seen.append(scope)
    return app


def _recv():
    async def receive():
        return {"type": "http.request"}
    return receive


def _send(sent: list):
    async def send(message):
        sent.append(message)
    return send


class BridgeCharacterisationTests(_BridgeClientFixture):
    """The collected test class (convention: python_classes = ['*Tests'])."""

    # -- tools/list --------------------------------------------------------
    async def test_tools_list_schema_wellformedness(self):
        tools = await bridge_mod.handle_list_tools()
        names = [t.name for t in tools]
        assert len(names) == len(set(names)), "duplicate advertised tool"
        # 18 hand-written tools, listed first; the generated bus surface
        # (hive.mcp.surface, 2026-11-06) follows and must be well-formed too.
        hand_written = [t.name for t in bridge_mod._hand_written_tools()]
        assert len(hand_written) == 18, hand_written
        assert names[: len(hand_written)] == hand_written
        for t in tools:
            assert t.description, f"{t.name} has no description"
            schema = t.input_schema  # mcp 2.x attribute name (alias inputSchema)
            assert isinstance(schema, dict), f"{t.name} schema"
            assert schema.get("type") == "object", f"{t.name} type"
            props = schema.get("properties")
            assert isinstance(props, dict), f"{t.name} properties"
            for req in schema.get("required", []):
                assert req in props, f"{t.name} required {req} not declared"

    async def test_tools_list_required_schemas_pinned(self):
        tools = {t.name: t for t in await bridge_mod.handle_list_tools()}
        for name in ("hive_agent_register", "hive_job_next",
                     "hive_job_update", "mnemos_memory_search",
                     "mnemos_memory_create", "mnemos_memory_get",
                     "graeae_get", "hive_repo_get", "hive_repo_context"):
            assert tools[name].input_schema.get("required"), f"{name}"
        assert set(tools["hive_agent_register"].input_schema["required"]) == {
            "kind", "host"}
        assert set(tools["hive_job_create"].input_schema["required"]) == {
            "submitter_urn", "kind"}
        assert set(tools["hive_job_next"].input_schema["required"]) == {
            "agent_urn"}
        assert set(tools["hive_job_update"].input_schema["required"]) == {
            "id", "status"}
        assert set(tools["hive_message_publish"].input_schema["required"]) == {
            "from_urn", "topic", "payload"}
        assert set(tools["mnemos_memory_search"].input_schema["required"]) == {
            "query"}
        assert set(tools["mnemos_memory_create"].input_schema["required"]) == {
            "content", "category"}
        assert set(tools["mnemos_memory_get"].input_schema["required"]) == {
            "id"}
        assert set(tools["graeae_consult"].input_schema["required"]) == {
            "prompt"}
        assert set(tools["graeae_get"].input_schema["required"]) == {
            "consultation_id"}
        assert set(tools["hive_repo_get"].input_schema["required"]) == {
            "repo_id"}
        assert set(tools["hive_repo_context"].input_schema["required"]) == {
            "repo_id"}

    async def test_resources_and_prompts_advertise_empty(self):
        assert await bridge_mod._list_resources() == []
        assert await bridge_mod._list_prompts() == []

    # -- tools/call: hive wire matrix --------------------------------------
    async def test_agent_list_drops_falsy_params(self):
        out = await self.call("hive_agent_list",
                              {"kind": "x", "status": None,
                               "include_offline": False})
        assert not out.is_error
        call = self.bus.calls[0]
        assert call["method"] == "GET" and call["url"].endswith("/v1/agents")
        assert call["params"] == {"kind": "x"}

    async def test_job_create_posts_args_verbatim(self):
        args = {"submitter_urn": "urn:a", "kind": "m1", "priority": 3,
                "description": "d"}
        out = await self.call("hive_job_create", args)
        assert not out.is_error
        call = self.bus.calls[0]
        assert call["method"] == "POST" and call["url"].endswith("/v1/jobs")
        assert call["json"] == args

    async def test_job_next_posts_agent_urn_param(self):
        out = await self.call("hive_job_next", {"agent_urn": "urn:z"})
        assert not out.is_error
        call = self.bus.calls[0]
        assert call["method"] == "POST"
        assert call["url"].endswith("/v1/jobs/next")
        assert call["params"] == {"agent_urn": "urn:z"}

    async def test_job_next_204_maps_to_no_eligible_job(self):
        self.bus.queue.append(_fake_response(status_code=204))
        out = await self.call("hive_job_next", {"agent_urn": "urn:z"})
        assert not out.is_error
        assert _payload(out) == {"_status": 204, "_note": "no eligible job"}

    async def test_job_update_moves_id_into_path(self):
        out = await self.call("hive_job_update",
                              {"id": "job1", "status": "running",
                               "result": {"r": 1}})
        assert not out.is_error
        call = self.bus.calls[0]
        assert call["method"] == "PATCH"
        assert call["url"].endswith("/v1/jobs/job1")
        assert call["json"] == {"status": "running", "result": {"r": 1}}

    async def test_message_publish_and_list(self):
        args = {"from_urn": "urn:a", "topic": "t", "payload": {"p": 1}}
        out = await self.call("hive_message_publish", args)
        assert not out.is_error
        call = self.bus.calls[0]
        assert call["method"] == "POST"
        assert call["url"].endswith("/v1/messages")
        assert call["json"] == args
        await self.call("hive_message_list",
                        {"topic": "t", "since": None, "limit": 2})
        assert self.bus.calls[1]["params"] == {"topic": "t", "limit": 2}

    async def test_repo_list_and_repo_get(self):
        await self.call("hive_repo_list", {"owner": "o"})
        call = self.bus.calls[0]
        assert call["method"] == "GET" and call["url"].endswith("/v1/repos")
        assert call["params"] == {"owner": "o"}
        await self.call("hive_repo_get", {"repo_id": "r1", "host": "h1"})
        call = self.bus.calls[1]
        assert call["url"].endswith("/v1/repos/r1")
        assert call["params"] == {"host": "h1"}

    async def test_repo_context_fanout_tolerates_query_failure(self):
        self.bus.queue.append(_fake_response(json_data={
            "repo_id": "r1", "required_mnemos_queries": ["q1", "q2"]}))
        self.bus.queue.append(_fake_response(json_data={"results": [1, 2]}))
        self.bus.queue.append(httpx.ConnectError("mnemos down"))
        out = await self.call("hive_repo_context",
                              {"repo_id": "r1", "mnemos_limit": 2})
        assert not out.is_error
        payload = _payload(out)
        assert payload["repo"]["repo_id"] == "r1"
        assert payload["required_mnemos_queries"] == ["q1", "q2"]
        assert payload["mnemos"][0] == {"query": "q1",
                                        "results": {"results": [1, 2]}}
        assert "error" in payload["mnemos"][1]
        # both downstream buses were hit on their OWN endpoints
        urls = [c["url"] for c in self.bus.calls]
        assert urls[0].startswith(bridge_mod.HIVE_URL)
        assert urls[1].startswith(bridge_mod.MNEMOS_URL)
        assert urls[2].startswith(bridge_mod.MNEMOS_URL)

    # -- tools/call: agent register -----------------------------------------
    async def test_register_defaults_filled_at_bridge_layer(self):
        self.bus.queue.append(_fake_response(
            json_data={"urn": "urn:fb125", "session_id": "s"}))
        out = await self.call("hive_agent_register",
                              {"kind": "openclaw", "host": "h1"})
        assert not out.is_error
        assert self.bus.calls[0]["json"] == {
            "kind": "openclaw", "host": "h1", "runtime": "openclaw",
            "model": "unknown", "provider": "unknown",
            "autonomy_level": "unknown", "auth_method": "unknown"}

    async def test_register_explicit_values_not_clobbered(self):
        self.bus.queue.append(_fake_response(
            json_data={"urn": "urn:fb125", "session_id": "s"}))
        out = await self.call("hive_agent_register", {
            "kind": "zeroclaw", "host": "h1", "runtime": "zeroclaw",
            "model": "m", "provider": "p", "autonomy_level": "autonomous",
            "auth_method": "api"})
        assert not out.is_error
        assert self.bus.calls[0]["json"]["autonomy_level"] == "autonomous"

    async def test_register_orchestrator_requires_admin(self):
        out = await self.call("hive_agent_register",
                              {"kind": "opencode", "host": "h1"})
        assert out.is_error
        payload = _payload(out)
        assert payload["error"] == "PermissionError"
        assert "administrator MCP bridge credential required" in payload["msg"]
        assert self.bus.calls == [], "no bus call may be made"

    async def test_register_orchestrator_with_admin_uses_admin_token(self):
        self.bus.queue.append(_fake_response(
            json_data={"urn": "urn:fb125", "session_id": "s"}))
        out = await self.call("hive_agent_register",
                              {"kind": "opencode", "host": "h1"},
                              admin=True)
        assert not out.is_error
        call = self.bus.calls[0]
        # opencode IS an orchestrator runtime (hive.core.roles)
        assert call["headers"]["Authorization"] == \
            f"Bearer {bridge_mod.HIVE_BUS_ADMIN_TOKEN}"

    async def test_register_orchestrator_without_admin_token_configured(self):
        bridge_mod.HIVE_BUS_ADMIN_TOKEN = ""
        out = await self.call("hive_agent_register",
                              {"kind": "opencode", "host": "h1"},
                              admin=True)
        assert out.is_error
        payload = _payload(out)
        assert "HIVE_BUS_ADMIN_TOKEN is not configured" in payload["msg"]

    async def test_register_plain_kind_uses_plain_bus_token(self):
        self.bus.queue.append(_fake_response(
            json_data={"urn": "urn:fb125", "session_id": "s"}))
        out = await self.call("hive_agent_register",
                              {"kind": "openclaw", "host": "h1"})
        assert not out.is_error
        call = self.bus.calls[0]
        assert call["headers"]["Authorization"] == \
            f"Bearer {bridge_mod.HIVE_BUS_TOKEN}"

    async def test_register_response_without_urn_is_error(self):
        self.bus.queue.append(_fake_response(json_data={"ok": 1}))
        out = await self.call("hive_agent_register",
                              {"kind": "openclaw", "host": "h1"})
        assert out.is_error
        payload = _payload(out)
        assert payload["error"] == "RuntimeError"
        assert "register-incomplete" in payload["msg"]

    async def test_bus_call_without_token_sends_no_auth_header(self):
        bridge_mod.HIVE_BUS_TOKEN = ""
        await self.call("hive_job_list", {})
        assert "Authorization" not in self.bus.calls[0].get("headers", {})

    # -- tools/call: mnemos wire matrix --------------------------------------
    async def test_memory_search_hits_mnemos_with_token(self):
        args = {"query": "fts5", "limit": 2}
        out = await self.call("mnemos_memory_search", args)
        assert not out.is_error
        call = self.bus.calls[0]
        assert call["method"] == "POST"
        assert call["url"] == f"{bridge_mod.MNEMOS_URL}/v1/memories/search"
        assert call["json"] == args
        assert call["headers"]["Authorization"] == \
            f"Bearer {bridge_mod.MNEMOS_TOKEN}"

    async def test_memory_create_moves_tags_into_metadata(self):
        out = await self.call("mnemos_memory_create", {
            "content": "c", "category": "projects", "tags": ["a", "b"],
            "metadata": {"k": 1}})
        assert not out.is_error
        call = self.bus.calls[0]
        assert call["json"] == {"content": "c", "category": "projects",
                                "metadata": {"k": 1, "tags": ["a", "b"]}}
        await self.call("mnemos_memory_create",
                        {"content": "c", "category": "standards"})
        assert self.bus.calls[1]["json"] == {"content": "c",
                                             "category": "standards"}

    async def test_memory_get_by_id(self):
        out = await self.call("mnemos_memory_get", {"id": "mem_1"})
        assert not out.is_error
        assert self.bus.calls[0]["url"].endswith("/v1/memories/mem_1")

    async def test_graeae_consult_muses_modes_get(self):
        await self.call("graeae_consult", {"prompt": "p", "mode": "single"})
        await self.call("graeae_muses", {})
        await self.call("graeae_modes", {})
        await self.call("graeae_get", {"consultation_id": "c1"})
        urls = [c["url"] for c in self.bus.calls]
        assert urls == [
            f"{bridge_mod.MNEMOS_URL}/v1/consultations",
            f"{bridge_mod.MNEMOS_URL}/v1/consultations/muses",
            f"{bridge_mod.MNEMOS_URL}/v1/consultations/modes",
            f"{bridge_mod.MNEMOS_URL}/v1/consultations/c1",
        ]

    async def test_mnemos_env_gate_missing_url(self):
        bridge_mod.MNEMOS_URL = ""
        out = await self.call("mnemos_memory_search", {"query": "q"})
        assert out.is_error
        assert "MNEMOS_URL is not set" in _payload(out)["msg"]

    async def test_mnemos_env_gate_missing_token(self):
        bridge_mod.MNEMOS_TOKEN = ""
        out = await self.call("mnemos_memory_get", {"id": "mem_1"})
        assert out.is_error
        assert "MNEMOS_TOKEN is not set" in _payload(out)["msg"]

    # -- argument validation + error mapping ---------------------------------
    async def test_unknown_tool_structured_error(self):
        out = await self.call("not_a_real_tool", {})
        assert out.is_error
        assert _payload(out) == {"error": "unknown tool: not_a_real_tool"}

    async def test_missing_required_argument_is_structured_error(self):
        for name, args in (("hive_job_next", {}),
                           ("hive_job_next", None),
                           ("mnemos_memory_get", {"nope": 1}),
                           ("graeae_get", {})):
            self.bus.calls.clear()
            out = await self.call(name, args)
            assert out.is_error, f"{name} {args}"
            payload = _payload(out)
            assert payload["error"] == "KeyError", payload
            assert payload["msg"], payload

    async def test_missing_arg_makes_no_bus_call(self):
        self.bus.calls.clear()
        await self.call("hive_job_next", {})
        assert self.bus.calls == []

    async def test_bus_4xx_5xx_distinct_shape(self):
        for status in (404, 500):
            self.bus.queue.append(_fake_response(
                status_code=status, text="boom " * 120))
            out = await self.call("hive_job_list", {})
            assert out.is_error
            payload = _payload(out)
            assert payload["error"], payload
            assert payload["status"] == status
            assert payload["body"].startswith("boom ")
            assert len(payload["body"]) == 500  # truncated body

    async def test_transport_timeout_maps_to_generic_shape(self):
        """PIN (recorded limitation, see module docstring): HTTPStatusError is
        the ONLY distinctly mapped exception class; a read timeout surfaces as
        the generic {"error": <type name>, "msg": ...} shape rather than its
        own code — a candidate follow-up finding for distinct timeout codes."""
        self.bus.queue.append(httpx.ReadTimeout("timed out"))
        out = await self.call("hive_job_list", {})
        assert out.is_error
        payload = _payload(out)
        assert payload["error"] == "ReadTimeout"
        assert payload["msg"] == "timed out"

    async def test_error_payloads_always_json_serialisable(self):
        self.bus.queue.append(_fake_response(status_code=502,
                                             text="<html>x</html>"))
        self.bus.queue.append(httpx.ConnectError("conn"))
        for _ in range(2):
            out = await self.call("hive_job_list", {})
            assert isinstance(out.content[0].text, str)
            json.loads(out.content[0].text)  # every error is parseable JSON

    # -- ASGI auth middleware --------------------------------------------------
    async def test_middleware_lan_anonymous_default(self):
        bridge_mod.MCP_BRIDGE_TOKEN = ""
        seen: list[dict] = []
        scope = {"type": "http", "headers": []}
        await BridgeBearerAuth(_down(seen))(scope, _recv(), _send([]))
        assert len(seen) == 1
        assert "bridge:use" in seen[0]["user"].scopes
        assert "bridge:admin" in seen[0]["user"].scopes

    async def test_middleware_non_http_passthrough(self):
        seen: list[dict] = []
        scope = {"type": "websocket"}

        async def app(s, r, snd):
            seen.append(s)
            assert "user" not in s

        await BridgeBearerAuth(app)(scope, _recv(), _send([]))
        assert seen, "downstream must still be called for non-http scopes"

    async def test_middleware_accepts_user_token(self):
        bridge_mod.MCP_BRIDGE_TOKEN = "client-secret-fb125"
        seen: list[dict] = []
        scope = {"type": "http",
                 "headers": [(b"authorization", b"Bearer client-secret-fb125")]}
        await BridgeBearerAuth(_down(seen))(scope, _recv(), _send([]))
        assert seen[0]["user"].scopes == ["bridge:use"]

    async def test_middleware_accepts_admin_token(self):
        bridge_mod.MCP_BRIDGE_TOKEN = "user-secret-fb125"
        bridge_mod.MCP_BRIDGE_ADMIN_TOKEN = "admin-secret-fb125"
        seen: list[dict] = []
        scope = {"type": "http",
                 "headers": [(b"authorization", b"Bearer admin-secret-fb125")]}
        await BridgeBearerAuth(_down(seen))(scope, _recv(), _send([]))
        assert sorted(seen[0]["user"].scopes) == ["bridge:admin", "bridge:use"]

    async def test_middleware_rejects_bad_or_missing_credential(self):
        bridge_mod.MCP_BRIDGE_TOKEN = "user-secret-fb125"
        for headers in ([], [(b"authorization", b"Bearer wrong")]):
            sent: list[dict] = []
            downstream: list[dict] = []
            scope = {"type": "http", "headers": headers}
            await BridgeBearerAuth(_down(downstream))(scope, _recv(),
                                                       _send(sent))
            assert not downstream, "401 must not reach the app"
            assert sent[0]["status"] == 401, sent
            body = b"".join(m.get("body", b"") for m in sent
                            if m.get("type") == "http.response.body")
            assert b"invalid or missing MCP bridge credential" in body
            header_names = [k.lower() for k, _ in sent[0].get("headers", [])]
            assert b"www-authenticate" in header_names, sent

    async def test_bridge_scopes_reader(self):
        class _Ctx:
            def __init__(self, scopes):
                self.request = type("R", (), {"scope": {"user": type(
                    "U", (), {"scopes": scopes})()}})()

        assert _bridge_scopes(_Ctx(["bridge:use"])) == {"bridge:use"}
        assert _bridge_scopes(type("C2", (), {})()) == set()  # no request attr

    # -- app/route topology (shape-level) --------------------------------------
    def test_routes_table_pin(self):
        from starlette.routing import Mount, Route
        paths = {r.path for r in bridge_mod.app.routes}
        assert paths == {"/sse", "/messages"}  # Mount exposes its path sans /
        assert any(isinstance(r, Route) and r.path == "/sse"
                   for r in bridge_mod.app.routes)
        assert any(isinstance(r, Mount) and r.path == "/messages"
                   for r in bridge_mod.app.routes)
        middleware_cls = [m.cls for m in bridge_mod.app.user_middleware]
        assert BridgeBearerAuth in middleware_cls
        assert bridge_mod.app.router.lifespan_context.__name__ == "lifespan"
