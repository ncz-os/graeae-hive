"""Characterisation tests for ``hive/mcp/bridge.py`` (job 01a1baef, 2026-11-07).

A second pin, focused on the machinery the earlier pin
(``tests/test_mcp_bridge_characterisation_20261103.py``) leaves untested:

* ``BridgeBearerAuth`` — the four auth states as an ASGI middleware (open-LAN
  default user, admin-token / client-token scope mapping, 401 with
  ``WWW-Authenticate: Bearer`` on bad or missing credentials, non-HTTP
  scopes passed through untouched, ``Authorization: garbage`` rejected).
* ``_hive`` token selection and transport pins — bus token vs admin token
  vs no token; explicit caller headers survive; 204 maps to the no-eligible
  job note; bus 4xx becomes an ``HTTPStatusError`` pin.
* ``_mnemos`` — the no-URL / no-token runtimes, header wiring, and
  4xx propagation.
* ``_bridge_actor`` / ``_bridge_scopes`` — header case/whitespace handling
  (``X-Hive-Actor`` with surrounding spaces is stripped; a second header
  with a different case is NOT read, only the first match wins).
* ``lifespan`` — every configured-token-equals-downstream-token conflict is
  refused at startup; a distinct token set passes; the HTTP client is
  closed in the finally clause.
* ``_mcp_handler`` — adapter dispatch for the four registered methods and
  the RuntimeError for an unregistered one.
* ``handle_call_tool`` — the argument-mutation defect (``hive_job_update``
  mutates the caller's dict), the register-incomplete RuntimeError path,
  the bus-error / generic-error mapping including httpx transport errors,
  the repo_context mnemos fanout with per-query failure capture, and the
  generated-surface admin gate (orchestrator-only tool refused for a plain
  session; accepted for one, with the admin token and actor forwarded).

Everything is fake: the bus ``httpx.AsyncClient`` is replaced with a
recorder, the ASGI app under the middleware is a scope-capture stub, and
the generated route registry is swapped with in-test ``RouteTool`` fakes.
No network, no temp files.
"""

from __future__ import annotations

import json
import pathlib
import sys
import unittest
from typing import Any

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import httpx  # noqa: E402
import pytest  # noqa: E402

try:
    from mcp.types import CallToolRequestParams, PaginatedRequestParams  # noqa: E402

    from hive.mcp import bridge as bridge_mod
    from hive.mcp import surface as surface_mod  # noqa: E402
    from hive.mcp.bridge import (  # noqa: E402
        BridgeBearerAuth,
        _bridge_actor,
        _bridge_scopes,
    )
except Exception as _exc:  # pragma: no cover - exercised only without mcp 2.x
    _import_exc = _exc
    bridge_mod = None  # type: ignore[assignment]
    surface_mod = None  # type: ignore[assignment]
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


# ---------------------------------------------------------------------------
# fakes
# ---------------------------------------------------------------------------


def _fake_response(status_code: int = 200, json_data: Any = None, text: str = ""):
    """Minimal httpx.Response stand-in for the fake bus."""
    body = text.encode() if text else (json.dumps(json_data).encode() if json_data is not None else b"{}")
    return httpx.Response(
        status_code,
        request=httpx.Request("POST", "http://fake-bus.invalid/v1/whatever"),
        content=body,
    )


class _FakeBus:
    """Records wire calls; returns canned responses or raises canned errors."""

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

    async def aclose(self) -> None:
        self.closed = True


class _BridgeFixture:
    """Per-test swaps of the module-level constants (restored in tearDown)."""

    def setUp(self) -> None:
        assert bridge_mod is not None
        self._swapped: list[tuple[str, Any]] = []
        self.bus = _FakeBus()
        self.swap(client=self.bus)
        self.swap(
            MNEMOS_URL="http://mnemos-fake.invalid",
            MNEMOS_TOKEN="mnemos-tok",
            HIVE_BUS_TOKEN="hive-tok",
            HIVE_BUS_ADMIN_TOKEN="hive-admin-tok",
            MCP_BRIDGE_TOKEN="",
            MCP_BRIDGE_ADMIN_TOKEN="",
        )

    def tearDown(self) -> None:
        for name, value in reversed(self._swapped):
            setattr(bridge_mod, name, value)
        self._swapped.clear()

    def swap(self, **kw: Any) -> None:
        for name, value in kw.items():
            self._swapped.append((name, getattr(bridge_mod, name)))
            setattr(bridge_mod, name, value)

    async def call(self, name: str, args: dict[str, Any] | None = None, admin: bool = False, actor: str | None = None):
        return await bridge_mod.handle_call_tool(name, args or {}, admin_authorized=admin, actor=actor)


def _payload(outcome) -> dict[str, Any]:
    texts = [c.text for c in outcome.content]
    assert texts and all(isinstance(t, str) and t for t in texts)
    return json.loads(texts[0])


class _ScopeApp:
    """Minimal ASGI app that captures the scope it is called with."""

    def __init__(self) -> None:
        self.scopes: list[dict[str, Any]] = []

    async def __call__(self, scope, receive, send) -> None:
        self.scopes.append(scope)


def _send(sent: list):
    async def _s(message):
        sent.append(message)

    return _s


def _recv():
    async def _r():
        return {"type": "http.request"}

    return _r


# ---------------------------------------------------------------------------
# BridgeBearerAuth
# ---------------------------------------------------------------------------


def _client_id(scope) -> str:
    """The client_id as the bridge stores it: on ``scope["user"].access_token``.

    (The SDK's ``AuthenticatedUser`` exposes ``username``/``display_name`` but
    not ``client_id``; the bridge never reads that side.)
    """
    return scope["user"].access_token.client_id


def _user_scopes(scope) -> set[str]:
    return set(scope["user"].access_token.scopes)


class BridgeBearerAuthTests(_BridgeFixture, unittest.IsolatedAsyncioTestCase):
    async def test_no_token_sets_lan_trusted_user(self):
        app = _ScopeApp()
        mw = BridgeBearerAuth(app)
        scope = {"type": "http", "headers": []}
        await mw(scope, _recv(), _send([]))
        self.assertEqual(_client_id(scope), "mcp-bridge-lan")
        self.assertEqual(_user_scopes(scope), {"bridge:use", "bridge:admin"})
        self.assertEqual(len(app.scopes), 1)

    async def test_non_http_scope_bypasses_auth(self):
        app = _ScopeApp()
        mw = BridgeBearerAuth(app)
        scope = {"type": "lifespan"}
        await mw(scope, _recv(), _send([]))
        self.assertNotIn("user", scope)
        self.assertEqual(len(app.scopes), 1)

    async def test_admin_token_maps_to_admin_client(self):
        self.swap(MCP_BRIDGE_TOKEN="bridge-tok", MCP_BRIDGE_ADMIN_TOKEN="admin-tok")
        app = _ScopeApp()
        mw = BridgeBearerAuth(app)
        scope = {"type": "http", "headers": [(b"authorization", b"Bearer admin-tok")]}
        await mw(scope, _recv(), _send([]))
        self.assertEqual(_client_id(scope), "mcp-bridge-admin")
        self.assertEqual(_user_scopes(scope), {"bridge:use", "bridge:admin"})

    async def test_client_token_maps_to_client_scopes(self):
        self.swap(MCP_BRIDGE_TOKEN="bridge-tok", MCP_BRIDGE_ADMIN_TOKEN="admin-tok")
        app = _ScopeApp()
        mw = BridgeBearerAuth(app)
        scope = {"type": "http", "headers": [(b"authorization", b"Bearer bridge-tok")]}
        await mw(scope, _recv(), _send([]))
        self.assertEqual(_client_id(scope), "mcp-bridge-client")
        self.assertEqual(_user_scopes(scope), {"bridge:use"})

    async def test_wrong_token_401_with_www_authenticate(self):
        self.swap(MCP_BRIDGE_TOKEN="bridge-tok")
        app = _ScopeApp()
        mw = BridgeBearerAuth(app)
        scope = {"type": "http", "headers": [(b"authorization", b"Bearer nope")]}
        sent: list = []
        await mw(scope, _recv(), _send(sent))
        self.assertEqual(app.scopes, [], "the app must not run on a 401")
        self.assertNotIn("user", scope)
        headers = {k.lower(): v for k, v in sent[0]["headers"]}
        self.assertEqual(headers.get(b"www-authenticate"), b"Bearer")
        body = sent[-1]["body"] if sent[-1].get("body") else b""
        self.assertIn(b"invalid or missing MCP bridge credential", body)

    async def test_missing_authorization_header_401(self):
        self.swap(MCP_BRIDGE_TOKEN="bridge-tok")
        app = _ScopeApp()
        mw = BridgeBearerAuth(app)
        sent: list = []
        await mw({"type": "http", "headers": []}, _recv(), _send(sent))
        self.assertEqual(app.scopes, [])
        self.assertIn(b"www-authenticate", {k.lower() for k, _ in sent[0]["headers"]})

    async def test_malformed_authorization_header_401(self):
        self.swap(MCP_BRIDGE_TOKEN="bridge-tok")
        app = _ScopeApp()
        mw = BridgeBearerAuth(app)
        sent: list = []
        await mw(
            {"type": "http", "headers": [(b"authorization", b"Basic abc")]},
            _recv(),
            _send(sent),
        )
        self.assertEqual(app.scopes, [])
        self.assertEqual(sent[0]["status"], 401)

    async def test_scheme_is_case_insensitive(self):
        self.swap(MCP_BRIDGE_TOKEN="bridge-tok")
        app = _ScopeApp()
        mw = BridgeBearerAuth(app)
        scope = {"type": "http", "headers": [(b"authorization", b"BEARER bridge-tok")]}
        await mw(scope, _recv(), _send([]))
        self.assertEqual(_client_id(scope), "mcp-bridge-client")

    async def test_client_token_accepted_for_admin_check_order(self):
        """The client token must not be mistaken for the admin token even
        though both are compared with the constant-time compare."""
        self.swap(MCP_BRIDGE_TOKEN="tok-x", MCP_BRIDGE_ADMIN_TOKEN="tok-y")
        app = _ScopeApp()
        mw = BridgeBearerAuth(app)
        scope = {"type": "http", "headers": [(b"authorization", b"Bearer tok-x")]}
        await mw(scope, _recv(), _send([]))
        self.assertEqual(_client_id(scope), "mcp-bridge-client")


# ---------------------------------------------------------------------------
# _hive / _mnemos
# ---------------------------------------------------------------------------


class HiveTransportTests(_BridgeFixture, unittest.IsolatedAsyncioTestCase):
    async def test_plain_call_uses_bus_token(self):
        r = await bridge_mod._hive("GET", "/v1/agents")
        self.assertEqual(r, {})
        call = self.bus.calls[0]
        self.assertEqual(call["headers"]["Authorization"], "Bearer hive-tok")

    async def test_orchestrator_register_uses_admin_token(self):
        r = await bridge_mod._hive(
            "POST",
            "/v1/agents/register",
            json={"kind": "human", "runtime": "human"},
            admin_authorized=True,
        )
        self.assertEqual(r, {})
        call = self.bus.calls[0]
        self.assertEqual(call["headers"]["Authorization"], "Bearer hive-admin-tok")

    async def test_orchestrator_register_requires_admin(self):
        with self.assertRaises(PermissionError) as ctx:
            await bridge_mod._hive(
                "POST",
                "/v1/agents/register",
                json={"kind": "human", "runtime": "human"},
            )
        self.assertIn("administrator", str(ctx.exception))
        self.assertEqual(self.bus.calls, [])

    async def test_orchestrator_register_without_admin_token_configured(self):
        self.swap(HIVE_BUS_ADMIN_TOKEN="")
        with self.assertRaises(RuntimeError) as ctx:
            await bridge_mod._hive(
                "POST",
                "/v1/agents/register",
                json={"runtime": "claude"},
                admin_authorized=True,
            )
        self.assertIn("HIVE_BUS_ADMIN_TOKEN", str(ctx.exception))

    async def test_non_orchestrator_register_uses_bus_token(self):
        await bridge_mod._hive("POST", "/v1/agents/register", json={"kind": "human", "runtime": "zeroclaw"})
        call = self.bus.calls[0]
        self.assertEqual(call["headers"]["Authorization"], "Bearer hive-tok")

    async def test_no_token_configured_sends_no_header(self):
        self.swap(HIVE_BUS_TOKEN="")
        await bridge_mod._hive("GET", "/v1/jobs")
        call = self.bus.calls[0]
        self.assertNotIn("headers", call)

    async def test_caller_headers_are_preserved_and_authorization_respected(self):
        await bridge_mod._hive("GET", "/v1/jobs", headers={"X-Custom": "1", "Authorization": "Bearer caller-tok"})
        call = self.bus.calls[0]
        self.assertEqual(call["headers"]["Authorization"], "Bearer caller-tok")
        self.assertEqual(call["headers"]["X-Custom"], "1")

    async def test_204_maps_to_no_eligible_job(self):
        self.bus.queue.append(_fake_response(status_code=204))
        r = await bridge_mod._hive("POST", "/v1/jobs/next")
        self.assertEqual(r, {"_status": 204, "_note": "no eligible job"})

    async def test_4xx_raises_http_status_error(self):
        self.bus.queue.append(_fake_response(status_code=403, text='{"detail": "nope"}'))
        with self.assertRaises(httpx.HTTPStatusError):
            await bridge_mod._hive("GET", "/v1/admin/jobs")

    async def test_url_is_base_plus_path(self):
        await bridge_mod._hive("GET", "/v1/jobs/abc")
        self.assertEqual(self.bus.calls[0]["url"], f"{bridge_mod.HIVE_URL}/v1/jobs/abc")


class MnemosTransportTests(_BridgeFixture, unittest.IsolatedAsyncioTestCase):
    async def test_missing_url_raises(self):
        self.swap(MNEMOS_URL="")
        with self.assertRaises(RuntimeError) as ctx:
            await bridge_mod._mnemos("GET", "/v1/memories/mem_1")
        self.assertIn("MNEMOS_URL", str(ctx.exception))

    async def test_missing_token_raises(self):
        self.swap(MNEMOS_TOKEN="")
        with self.assertRaises(RuntimeError) as ctx:
            await bridge_mod._mnemos("GET", "/v1/memories/mem_1")
        self.assertIn("MNEMOS_TOKEN", str(ctx.exception))

    async def test_token_is_sent_as_bearer(self):
        r = await bridge_mod._mnemos("GET", "/v1/memories/mem_1", json={"x": 1})
        self.assertEqual(r, {})
        call = self.bus.calls[0]
        self.assertEqual(call["url"], f"{bridge_mod.MNEMOS_URL}/v1/memories/mem_1")
        self.assertEqual(call["headers"]["Authorization"], "Bearer mnemos-tok")
        self.assertEqual(call["json"], {"x": 1})

    async def test_4xx_raises(self):
        self.bus.queue.append(_fake_response(status_code=404, text="nope"))
        with self.assertRaises(httpx.HTTPStatusError):
            await bridge_mod._mnemos("GET", "/v1/memories/mem_missing")


# ---------------------------------------------------------------------------
# _bridge_actor / _bridge_scopes
# ---------------------------------------------------------------------------


def _actor_context(headers: list[tuple[bytes, bytes]]) -> Any:
    class _Req:
        scope = {"headers": headers}

    class _Ctx:
        request = _Req()

    return _Ctx()


class ActorAndScopeTests(_BridgeFixture, unittest.TestCase):
    def test_actor_read_from_header(self):
        ctx = _actor_context([(b"x-hive-actor", b"urn:agent:human:a")])
        self.assertEqual(_bridge_actor(ctx), "urn:agent:human:a")

    def test_actor_header_is_stripped(self):
        ctx = _actor_context([(b"X-Hive-Actor", b"  urn:agent:human:a  ")])
        self.assertEqual(_bridge_actor(ctx), "urn:agent:human:a")

    def test_actor_missing_header_is_empty(self):
        ctx = _actor_context([(b"other", b"x")])
        self.assertEqual(_bridge_actor(ctx), "")

    def test_actor_none_context_is_empty(self):
        self.assertEqual(_bridge_actor(None), "")

    def test_actor_first_matching_header_wins(self):
        # Current behaviour: iteration stops at the FIRST match, so a second
        # header with different casing is ignored.
        ctx = _actor_context(
            [
                (b"X-HIVE-ACTOR", b"first"),
                (b"x-hive-actor", b"second"),
            ]
        )
        self.assertEqual(_bridge_actor(ctx), "first")

    def test_scopes_from_user(self):
        class _Tok:
            scopes = ("bridge:use", "bridge:admin")

        class _Req:
            scope = {"user": _Tok()}

        class _Ctx:
            request = _Req()

        self.assertEqual(_bridge_scopes(_Ctx()), {"bridge:use", "bridge:admin"})

    def test_scopes_without_request_is_empty(self):
        class _Ctx:
            request = None

        self.assertEqual(_bridge_scopes(_Ctx()), set())


# ---------------------------------------------------------------------------
# lifespan
# ---------------------------------------------------------------------------


class LifespanTests(_BridgeFixture, unittest.IsolatedAsyncioTestCase):
    async def _run_lifespan(self):
        async def _main():
            async with bridge_mod.lifespan(None):
                pass

        await _main()

    async def test_conflict_bridge_token_equals_bus_token(self):
        self.swap(MCP_BRIDGE_TOKEN="hive-tok")
        with self.assertRaises(RuntimeError) as ctx:
            await self._run_lifespan()
        self.assertIn("HIVE_BUS_TOKEN", str(ctx.exception))

    async def test_conflict_bridge_token_equals_admin_bus_token(self):
        self.swap(MCP_BRIDGE_TOKEN="hive-admin-tok")
        with self.assertRaises(RuntimeError) as ctx:
            await self._run_lifespan()
        self.assertIn("HIVE_BUS_ADMIN_TOKEN", str(ctx.exception))

    async def test_conflict_bridge_token_equals_mnemos_token(self):
        self.swap(MCP_BRIDGE_TOKEN="mnemos-tok")
        with self.assertRaises(RuntimeError) as ctx:
            await self._run_lifespan()
        self.assertIn("MNEMOS_TOKEN", str(ctx.exception))

    async def test_conflict_admin_equals_bridge(self):
        self.swap(MCP_BRIDGE_TOKEN="b-tok", MCP_BRIDGE_ADMIN_TOKEN="b-tok")
        with self.assertRaises(RuntimeError) as ctx:
            await self._run_lifespan()
        self.assertIn("MCP_BRIDGE_ADMIN_TOKEN and MCP_BRIDGE_TOKEN", str(ctx.exception))

    async def test_conflict_admin_equals_bus_token(self):
        self.swap(MCP_BRIDGE_ADMIN_TOKEN="hive-tok")
        with self.assertRaises(RuntimeError) as ctx:
            await self._run_lifespan()
        self.assertIn("HIVE_BUS_TOKEN", str(ctx.exception))

    async def test_distinct_tokens_pass_and_client_is_closed(self):
        self.swap(MCP_BRIDGE_TOKEN="b1", MCP_BRIDGE_ADMIN_TOKEN="a1")
        self.bus.closed = False
        await self._run_lifespan()
        self.assertTrue(self.bus.closed)


# ---------------------------------------------------------------------------
# _mcp_handler adapter dispatch
# ---------------------------------------------------------------------------


class McpHandlerAdapterTests(_BridgeFixture, unittest.IsolatedAsyncioTestCase):
    def _make_adapter(self, method: str, params_type: type, fn):
        captured: dict[str, Any] = {}

        self.swap(
            server=type(
                "S",
                (),
                {"add_request_handler": staticmethod(lambda m, p, a: captured.update(method=m, params=p, adapter=a))},
            )()
        )
        bridge_mod._mcp_handler(method, params_type)(fn)
        return captured

    def _admin_ctx(self, actor: str = "urn:agent:codex:x") -> Any:
        class _Tok:
            scopes = ("bridge:admin",)

        class _Req:
            scope = {"user": _Tok(), "headers": [(b"x-hive-actor", actor.encode())]}

        class _Ctx:
            request = _Req()

        return _Ctx()

    async def test_adapter_for_tools_list(self):
        from mcp.types import Tool

        seen: dict[str, Any] = {}

        async def fn(actor=None, admin_authorized=False):
            seen["actor"] = actor
            seen["admin"] = admin_authorized
            return [Tool(name="t1", description="d", inputSchema={"type": "object"})]

        cap = self._make_adapter("tools/list", PaginatedRequestParams, fn)
        result = await cap["adapter"](self._admin_ctx(), PaginatedRequestParams())
        # The adapter derives admin_authorized from the ctx user's scopes
        # and the actor from the X-Hive-Actor header.
        self.assertEqual(seen, {"actor": "urn:agent:codex:x", "admin": True})
        self.assertEqual(result.tools[0].name, "t1")

    async def test_adapter_for_tools_call(self):
        from mcp.types import TextContent

        from hive.mcp.bridge import ToolCallOutcome

        async def fn(name, args, admin_authorized=False, actor=None):
            return ToolCallOutcome(
                [
                    TextContent(
                        type="text",
                        text=json.dumps({"name": name, "args": args, "admin": admin_authorized, "actor": actor}),
                    )
                ],
                is_error=False,
            )

        cap = self._make_adapter("tools/call", CallToolRequestParams, fn)
        params = CallToolRequestParams(name="some_tool", arguments={"a": 1})
        ctx = _actor_context([(b"x-hive-actor", b"urn:agent:codex:x")])
        result = await cap["adapter"](ctx, params)
        self.assertEqual(
            json.loads(result.content[0].text),
            {"name": "some_tool", "args": {"a": 1}, "admin": False, "actor": "urn:agent:codex:x"},
        )

    async def test_adapter_for_resources_and_prompts(self):
        # fn returns [] (as the real handlers do) so ListResourcesResult /
        # ListPromptsResult validate cleanly; the adapter's passthrough is
        # then proven by the call reaching fn.
        seen = []

        async def fn():
            seen.append("resources")
            return []

        cap = self._make_adapter("resources/list", PaginatedRequestParams, fn)
        result = await cap["adapter"](None, PaginatedRequestParams())
        self.assertEqual(result.resources, [])
        self.assertIn("resources", seen)

        async def fn2():
            seen.append("prompts")
            return []

        cap = self._make_adapter("prompts/list", PaginatedRequestParams, fn2)
        result = await cap["adapter"](None, PaginatedRequestParams())
        self.assertEqual(result.prompts, [])
        self.assertIn("prompts", seen)

    async def test_unsupported_method_raises_on_call(self):
        # The decorator registers the adapter without raising; the
        # RuntimeError fires when the adapter is invoked with an
        # unregistered method name.
        cap = self._make_adapter("completions/complete", PaginatedRequestParams, lambda: None)
        with self.assertRaises(RuntimeError) as ctx:
            await cap["adapter"](None, PaginatedRequestParams())
        self.assertIn("unsupported MCP method registration", str(ctx.exception))


# ---------------------------------------------------------------------------
# handle_call_tool: error mapping, mutations, and generated-surface gating
# ---------------------------------------------------------------------------


class CallToolErrorMappingTests(_BridgeFixture, unittest.IsolatedAsyncioTestCase):
    async def test_unknown_tool_is_error(self):
        out = await self.call("not_a_tool", {})
        self.assertTrue(out.is_error)
        self.assertEqual(_payload(out), {"error": "unknown tool: not_a_tool"})
        self.assertEqual(self.bus.calls, [])

    async def test_http_status_error_shape(self):
        self.bus.queue.append(_fake_response(status_code=404, text="missing job"))
        out = await self.call("hive_agent_list", {})
        self.assertTrue(out.is_error)
        p = _payload(out)
        self.assertEqual(p["status"], 404)
        self.assertEqual(p["body"], "missing job")
        self.assertIn("404", p["error"])

    async def test_bus_body_truncated_to_500_chars(self):
        self.bus.queue.append(_fake_response(status_code=500, text="x" * 900))
        out = await self.call("hive_agent_list", {})
        self.assertEqual(len(_payload(out)["body"]), 500)

    async def test_generic_exception_shape(self):
        self.bus.queue.append(httpx.ConnectError("dial refused"))
        out = await self.call("hive_agent_list", {})
        self.assertTrue(out.is_error)
        p = _payload(out)
        self.assertEqual(p["error"], "ConnectError")
        self.assertEqual(p["msg"], "dial refused")

    async def test_job_update_mutates_caller_args_dict(self):
        """PINNED DEFECT: ``args.pop("id")`` mutates the caller's dict.

        The MCP ``tools/call`` adapter passes the same ``params.arguments``
        dict in, so after a single ``hive_job_update`` call the caller's
        arguments no longer contain ``id`` — a re-submitted or logged call
        loses the only field that identifies the job. Characterised, not
        fixed (production code is out of scope for this job).
        """
        args = {"id": "job1", "status": "done"}
        out = await self.call("hive_job_update", args)
        self.assertFalse(out.is_error)
        self.assertEqual(args, {"status": "done"})

    async def test_register_incomplete_response_is_error(self):
        # kind=human (an orchestrator runtime) forces admin_authorized=True:
        # the bus reply without a urn is then surfaced as register-incomplete.
        self.bus.queue.append(_fake_response(json_data={"session_id": "s1"}))
        out = await self.call("hive_agent_register", {"kind": "human", "host": "h"}, admin=True)
        self.assertTrue(out.is_error)
        p = _payload(out)
        self.assertEqual(p["error"], "RuntimeError")
        self.assertIn("register-incomplete", p["msg"])

    async def test_register_non_orchestrator_kind_without_admin_succeeds(self):
        # kind=zeroclaw is NOT an orchestrator runtime, so no PermissionError;
        # the bridge fills the urn-populating defaults and forwards with the
        # plain bus token (the token pin lives in
        # test_non_orchestrator_register_uses_bus_token).
        self.bus.queue.append(_fake_response(json_data={"urn": "u1"}))
        out = await self.call("hive_agent_register", {"kind": "zeroclaw", "host": "h"})
        self.assertFalse(out.is_error)
        self.assertEqual(_payload(out), {"urn": "u1"})
        self.assertEqual(self.bus.calls[0]["json"]["runtime"], "zeroclaw")
        self.assertEqual(self.bus.calls[0]["json"]["auth_method"], "unknown")
        self.assertEqual(self.bus.calls[0]["headers"]["Authorization"], "Bearer hive-tok")

    async def test_repo_context_captures_per_query_mnemos_failures(self):
        self.bus.queue.append(
            _fake_response(
                json_data={
                    "repo_id": "r1",
                    "required_mnemos_queries": ["q1", "q2"],
                }
            )
        )
        self.bus.queue.append(_fake_response(json_data={"results": []}))
        self.bus.queue.append(_fake_response(status_code=500, text="boom"))
        out = await self.call("hive_repo_context", {"repo_id": "r1"})
        self.assertFalse(out.is_error)
        p = _payload(out)
        self.assertEqual(p["required_mnemos_queries"], ["q1", "q2"])
        self.assertEqual(len(p["mnemos"]), 2)
        self.assertEqual(p["mnemos"][0]["results"], {"results": []})
        self.assertIn("error", p["mnemos"][1])

    async def test_repo_context_survives_repo_error(self):
        self.bus.queue.append(_fake_response(status_code=404, text="no repo"))
        out = await self.call("hive_repo_context", {"repo_id": "missing"})
        self.assertTrue(out.is_error)
        self.assertEqual(_payload(out)["status"], 404)


# ---------------------------------------------------------------------------
# generated (surface) tools through the real registry
# ---------------------------------------------------------------------------


def _reg_tool(registry: dict, **want: Any):
    """The first registry tool whose fields match ``want`` (deterministic:
    registry insertion order == route table order)."""
    tool = next(t for t in registry.values() if all(getattr(t, k) == v for k, v in want.items()))
    if not want:  # pragma: no cover
        raise AssertionError("pass at least one field to match on")
    return tool


class GeneratedSurfaceTests(_BridgeFixture, unittest.IsolatedAsyncioTestCase):
    """Runs the real ``surface.bus_registry()`` once per process (it is
    lru_cached) with the fake bus swapped in."""

    def setUp(self) -> None:
        super().setUp()
        assert surface_mod is not None

    async def test_admin_tool_refused_for_plain_session(self):
        registry = surface_mod.bus_registry()
        admin_tool = _reg_tool(registry, tier="admin", required=())
        out = await self.call(admin_tool.name, {})
        self.assertTrue(out.is_error)
        self.assertEqual(_payload(out)["error"], "orchestrator_only")
        self.assertEqual(self.bus.calls, [])

    async def test_admin_tool_refused_for_non_orchestrator_urn(self):
        registry = surface_mod.bus_registry()
        admin_tool = _reg_tool(registry, tier="admin", required=())
        out = await self.call(admin_tool.name, {}, admin=True, actor="urn:agent:zeroclaw:w")
        self.assertTrue(out.is_error)
        self.assertEqual(_payload(out)["error"], "orchestrator_only")

    async def test_admin_tool_accepted_for_orchestrator_session(self):
        registry = surface_mod.bus_registry()
        admin_tool = _reg_tool(registry, tier="admin", required=())
        out = await self.call(admin_tool.name, {}, admin=True, actor="urn:agent:codex:orch")
        self.assertFalse(out.is_error)
        call = self.bus.calls[0]
        self.assertEqual(call["headers"]["Authorization"], "Bearer hive-admin-tok")
        self.assertEqual(call["headers"]["X-Hive-Actor"], "urn:agent:codex:orch")
        self.assertEqual(call["method"], admin_tool.method)

    async def test_admin_tool_listed_only_for_orchestrator(self):
        # handle_list_tools takes actor as a plain string URN; admin_authorized
        # as a bool. A non-orchestrator actor (zeroclaw) with admin scope
        # should NOT see admin tools; an orchestrator actor (codex) should.
        tools_plain = await bridge_mod.handle_list_tools(actor="urn:agent:zeroclaw:w", admin_authorized=True)
        names_plain = {t.name for t in tools_plain}
        tools_admin = await bridge_mod.handle_list_tools(actor="urn:agent:codex:orch", admin_authorized=True)
        names_admin = {t.name for t in tools_admin}

        registry = surface_mod.bus_registry()
        admin_names = {t.name for t in registry.values() if t.tier == "admin"}
        self.assertTrue(admin_names)
        self.assertFalse(admin_names & names_plain)
        self.assertEqual(admin_names, admin_names & names_admin)

    async def test_generated_read_tool_call_shape(self):
        registry = surface_mod.bus_registry()
        read_tool = _reg_tool(registry, tier="read", path_params=(), query_params=())
        out = await self.call(read_tool.name, {})
        self.assertFalse(out.is_error)
        call = self.bus.calls[0]
        self.assertEqual(call["method"], "GET")
        self.assertEqual(call["url"], f"{bridge_mod.HIVE_URL}{read_tool.path}")
        self.assertEqual(call["headers"]["Authorization"], "Bearer hive-tok")
        self.assertNotIn("X-Hive-Actor", call["headers"])

    async def test_generated_tool_with_missing_required_arg(self):
        registry = surface_mod.bus_registry()
        tool = next(t for t in registry.values() if t.required and t.tier != "admin")
        out = await self.call(tool.name, {})
        self.assertTrue(out.is_error)
        p = _payload(out)
        self.assertEqual(p["error"], "ValueError")
        self.assertIn("missing required argument", p["msg"])


if __name__ == "__main__":
    unittest.main()
