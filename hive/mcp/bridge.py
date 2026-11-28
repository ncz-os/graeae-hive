"""
GRAEAE Hive Mind — MCP SSE bridge.

Exposes Hive (HYDRA :5005) + MNEMOS REST (PYTHIA :5002) as a single MCP server
on HYDRA :5006/sse. Speaks proper SSE MCP transport for opencode/Claude-Desktop.

Endpoint matrix:
  /sse  : SSE GET — server→client event stream
  /messages : POST — client→server JSON-RPC

Tools:
  hive.agent_list           -> GET /v1/agents on HIVE
  hive.agent_register       -> POST /v1/agents/register
  hive.job_create           -> POST /v1/jobs
  hive.job_next             -> POST /v1/jobs/next?agent_urn=
  hive.job_list             -> GET /v1/jobs
  hive.job_update           -> PATCH /v1/jobs/{id}
  hive.message_publish      -> POST /v1/messages
  hive.message_list         -> GET /v1/messages
  mnemos.memory_search      -> POST /v1/memories/search on PYTHIA
  mnemos.memory_create      -> POST /v1/memories
  mnemos.memory_get         -> GET /v1/memories/{id}

Plus one generated tool per remaining bus route (hive.mcp.surface, 2026-11-06).
Admin / control-plane tools (/v1/admin/*, purge, PUT /v1/cp/loops, cp replay)
are listed and callable only when the session sends an X-Hive-Actor header
whose kind is an orchestrator kind (HIVE_ORCHESTRATOR_KINDS); the actor is
forwarded to the bus, which re-checks the registered kind.
"""
from __future__ import annotations

import json
import logging
import os
import secrets

logger = logging.getLogger("mcp_bridge")
from contextlib import asynccontextmanager
from importlib.metadata import PackageNotFoundError, version
from typing import Any

import httpx
import uvicorn

from hive.core.roles import ORCHESTRATOR_RUNTIMES
from hive.mcp import surface

try:
    MCP_VERSION = version("mcp")
except PackageNotFoundError as exc:
    raise RuntimeError("mcp_bridge requires mcp>=2,<3") from exc
if MCP_VERSION.split(".", 1)[0] != "2":
    raise RuntimeError(f"mcp_bridge requires mcp>=2,<3; found {MCP_VERSION}")

from mcp.server import NotificationOptions, Server
from mcp.server.auth.middleware.auth_context import AuthenticatedUser
from mcp.server.auth.provider import AccessToken
from mcp.server.sse import SseServerTransport
from mcp.types import (
    CallToolRequestParams,
    CallToolResult,
    ListPromptsResult,
    ListResourcesResult,
    ListToolsResult,
    PaginatedRequestParams,
    Prompt,
    Resource,
    TextContent,
    Tool,
    ToolAnnotations,
)
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.responses import JSONResponse, Response
from starlette.routing import Mount, Route

HIVE_URL = os.environ.get("HIVE_URL", "http://127.0.0.1:5005")
# C1: bus transport auth bearer token (env-sourced). Injected only on bus calls
# (_hive), kept separate from the MNEMOS token used by _mnemos.
HIVE_BUS_TOKEN = os.environ.get("HIVE_BUS_TOKEN", "")
HIVE_BUS_ADMIN_TOKEN = os.environ.get("HIVE_BUS_ADMIN_TOKEN", "")
MCP_BRIDGE_TOKEN = os.environ.get("MCP_BRIDGE_TOKEN", "")
MCP_BRIDGE_ADMIN_TOKEN = os.environ.get("MCP_BRIDGE_ADMIN_TOKEN", "")
# The fleet runs on the local LAN and does not require auth (operator
# 2026-10-15). The bridge is OPEN by default. Setting MCP_BRIDGE_TOKEN is
# optional and, when present, is enforced.
MNEMOS_URL = os.environ.get("MNEMOS_URL", "")  # no baked-in address (operator rule 2026-10-29)
# MNEMOS bearer token comes from env. No source-baked default — having a
# token literal in source meant every clone of this repo carried a working
# Authorization header for the live MNEMOS instance. mnemos.* tool calls
# now require the operator to set MNEMOS_TOKEN explicitly (via systemd
# EnvironmentFile or container env); when missing, calls to /v1/memories/*
# return a clear MCP tool error instead of being silently unauthenticated.
MNEMOS_TOKEN = os.environ.get("MNEMOS_TOKEN", "")

server = Server("graeae-hive-mind")
client = httpx.AsyncClient(timeout=15.0)


class ToolCallOutcome:
    def __init__(self, content: list[TextContent], is_error: bool = False) -> None:
        self.content = content
        self.is_error = is_error


def _bridge_scopes(context: Any) -> set[str]:
    request = getattr(context, "request", None)
    user = request.scope.get("user") if request is not None else None
    return set(getattr(user, "scopes", ()))


def _bridge_actor(context: Any) -> str:
    """The session's ``X-Hive-Actor`` URN (``""`` when the client sent none).

    MCP clients set it as a header on their bridge connection (both the SSE GET
    and the message POSTs). It decides whether the admin / control-plane tier is
    listed (:func:`hive.mcp.surface.session_is_orchestrator`) and is forwarded
    to the bus, which re-checks the registered kind.
    """
    request = getattr(context, "request", None)
    scope = getattr(request, "scope", None) if request is not None else None
    if not isinstance(scope, dict):
        return ""
    for key, value in scope.get("headers") or ():
        if bytes(key).lower() == b"x-hive-actor":
            return bytes(value).decode("latin-1").strip()
    return ""


class BridgeBearerAuth:
    """Authenticate both halves of every MCP SSE session."""

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        if not MCP_BRIDGE_TOKEN:
            # LAN-trusted: no auth required (operator 2026-10-15). The bridge is
            # open by default; MCP_BRIDGE_TOKEN is optional and enforced below
            # when set.
            scope["user"] = AuthenticatedUser(
                AccessToken(token="lan", client_id="mcp-bridge-lan", scopes=["bridge:use", "bridge:admin"]),
            )
            await self.app(scope, receive, send)
            return
        headers = {key.lower(): value for key, value in scope.get("headers", ())}
        scheme, _, supplied = headers.get(b"authorization", b"").decode("latin-1").partition(" ")
        scopes: list[str] = []
        client_id = ""
        if scheme.lower() == "bearer" and supplied:
            if MCP_BRIDGE_ADMIN_TOKEN and secrets.compare_digest(supplied, MCP_BRIDGE_ADMIN_TOKEN):
                client_id, scopes = "mcp-bridge-admin", ["bridge:use", "bridge:admin"]
            elif secrets.compare_digest(supplied, MCP_BRIDGE_TOKEN):
                client_id, scopes = "mcp-bridge-client", ["bridge:use"]
        if not scopes:
            await JSONResponse(
                {"detail": "invalid or missing MCP bridge credential"},
                status_code=401,
                headers={"WWW-Authenticate": "Bearer"},
            )(scope, receive, send)
            return
        scope["user"] = AuthenticatedUser(
            AccessToken(token=supplied, client_id=client_id, scopes=scopes),
        )
        await self.app(scope, receive, send)


def _mcp_handler(method: str, params_type: type):
    """Register a typed request callback on the supported MCP 2.x server."""
    def decorate(fn):
        async def adapter(_context, params):
            if method == "tools/list":
                is_admin = "bridge:admin" in _bridge_scopes(_context)
                return ListToolsResult(tools=await fn(actor=_bridge_actor(_context), admin_authorized=is_admin))
            if method == "tools/call":
                is_admin = "bridge:admin" in _bridge_scopes(_context)
                outcome = await fn(
                    params.name, params.arguments or {}, admin_authorized=is_admin, actor=_bridge_actor(_context)
                )
                return CallToolResult(content=outcome.content, is_error=outcome.is_error)
            if method == "resources/list":
                return ListResourcesResult(resources=await fn())
            if method == "prompts/list":
                return ListPromptsResult(prompts=await fn())
            raise RuntimeError(f"unsupported MCP method registration: {method}")

        server.add_request_handler(method, params_type, adapter)
        return fn
    return decorate


@asynccontextmanager
async def lifespan(app):
    # LAN-trusted: no auth required (operator 2026-10-15). The bridge is open by
    # default. The checks below only run when a token IS configured, so an
    # operator who sets MCP_BRIDGE_TOKEN gets the distinctness guarantees
    # without any of it being required.
    _downstream = (
        ("HIVE_BUS_TOKEN", HIVE_BUS_TOKEN),
        ("HIVE_BUS_ADMIN_TOKEN", HIVE_BUS_ADMIN_TOKEN),
        ("MNEMOS_TOKEN", MNEMOS_TOKEN),
    )
    if MCP_BRIDGE_TOKEN:
        for name, downstream in _downstream:
            if downstream and secrets.compare_digest(MCP_BRIDGE_TOKEN, downstream):
                raise RuntimeError(f"MCP_BRIDGE_TOKEN and {name} must be distinct")
    if MCP_BRIDGE_ADMIN_TOKEN:
        if MCP_BRIDGE_TOKEN and secrets.compare_digest(MCP_BRIDGE_ADMIN_TOKEN, MCP_BRIDGE_TOKEN):
            raise RuntimeError("MCP_BRIDGE_ADMIN_TOKEN and MCP_BRIDGE_TOKEN must be distinct")
        for name, downstream in _downstream:
            if downstream and secrets.compare_digest(MCP_BRIDGE_ADMIN_TOKEN, downstream):
                raise RuntimeError(f"MCP_BRIDGE_ADMIN_TOKEN and {name} must be distinct")
    try:
        yield
    finally:
        await client.aclose()


async def _hive(method: str, path: str, *, admin_authorized: bool = False, **kw) -> dict:
    body = kw.get("json")
    registering_orchestrator = (
        path == "/v1/agents/register"
        and isinstance(body, dict)
        and str(body.get("runtime") or body.get("kind") or "").lower()
        in ORCHESTRATOR_RUNTIMES  # shared with agent_bus (hive.core.roles)
    )
    if registering_orchestrator and not admin_authorized:
        raise PermissionError("administrator MCP bridge credential required for orchestrator registration")
    token = HIVE_BUS_ADMIN_TOKEN if registering_orchestrator else HIVE_BUS_TOKEN
    if registering_orchestrator and not token:
        raise RuntimeError("HIVE_BUS_ADMIN_TOKEN is not configured")
    if token:
        headers = dict(kw.pop("headers", {}) or {})
        headers.setdefault("Authorization", f"Bearer {token}")
        kw["headers"] = headers
    r = await client.request(method, f"{HIVE_URL}{path}", **kw)
    r.raise_for_status()
    if r.status_code == 204:
        return {"_status": 204, "_note": "no eligible job"}
    return r.json()


async def _mnemos(method: str, path: str, **kw) -> dict:
    if not MNEMOS_URL:
        raise RuntimeError(
            "MNEMOS_URL is not set in the environment; the mcp_bridge carries no "
            "source-baked default. Configure MNEMOS_URL and MNEMOS_TOKEN via "
            "systemd EnvironmentFile (/etc/default/graeae-mcp-bridge) or container "
            "env before invoking mnemos.* tools."
        )
    if not MNEMOS_TOKEN:
        raise RuntimeError(
            "MNEMOS_TOKEN is not set in the environment. The mcp_bridge no "
            "longer carries a source-baked default; configure MNEMOS_TOKEN "
            "via systemd EnvironmentFile (/etc/default/graeae-mcp-bridge) "
            "or container env before invoking mnemos.* tools."
        )
    headers = kw.pop("headers", {})
    headers["Authorization"] = f"Bearer {MNEMOS_TOKEN}"
    r = await client.request(method, f"{MNEMOS_URL}{path}", headers=headers, **kw)
    r.raise_for_status()
    return r.json()


# ---------- tool definitions ----------

def _generated_tool(tool: surface.RouteTool) -> Tool:
    """One registry entry (:mod:`hive.mcp.surface`) as an MCP ``Tool``."""
    return Tool(
        name=tool.name,
        description=tool.description,
        inputSchema=tool.input_schema,
        annotations=ToolAnnotations(
            readOnlyHint=tool.tier == "read",
            destructiveHint=tool.destructive,
        ),
    )


def _generated_tools(*, orchestrator: bool) -> list[Tool]:
    """The route-table tools this session may see (empty, logged, if the registry fails)."""
    try:
        registry = surface.bus_registry()
    except Exception:  # noqa: BLE001 -- the hand-written tools must still list
        logger.exception("generated MCP surface unavailable; serving the hand-written tools only")
        return []
    return [_generated_tool(t) for t in surface.visible_tools(registry, orchestrator=orchestrator)]


@_mcp_handler("tools/list", PaginatedRequestParams)
async def handle_list_tools(actor: str | None = None, admin_authorized: bool = False) -> list[Tool]:
    """The hand-written tools (unchanged, first) plus the generated bus surface.

    Admin / control-plane tools are listed only when the session is an
    orchestrator (:func:`hive.mcp.surface.session_is_orchestrator`).
    """
    orchestrator = surface.session_is_orchestrator(actor, admin_authorized)
    return _hand_written_tools() + _generated_tools(orchestrator=orchestrator)


def _hand_written_tools() -> list[Tool]:
    return [
        Tool(name="hive_agent_list", description="List registered agents in the GRAEAE Hive Mind.",
             inputSchema={"type": "object", "properties": {
                 "kind": {"type": "string"},
                 "status": {"type": "string"},
                 "include_offline": {"type": "boolean"},
             }}),
        Tool(name="hive_agent_register",
             description="Register this session as an agent in the Hive. Returns urn + session_id. Bridge fills sensible defaults for runtime/model/provider/autonomy_level/auth_method so urn always populates.",
             inputSchema={"type": "object",
                          "properties": {
                              "kind": {"type": "string", "description": "claude/opencode/codex/zeroclaw/openclaw/hermes/ic-engine/mnemos/human"},
                              "host": {"type": "string"},
                              "capabilities": {"type": "array", "items": {"type": "string"}},
                              "version": {"type": "string"},
                              "metadata": {"type": "object"},
                              "runtime": {"type": "string", "description": "Claude-desktop / opencode / codex-cli / etc — defaults to kind."},
                              "model": {"type": "string"},
                              "provider": {"type": "string"},
                              "autonomy_level": {"type": "string", "enum": ["autonomous", "confirm-risky", "interactive", "unknown"]},
                              "auth_method": {"type": "string", "enum": ["subscription", "api", "free", "unknown"]},
                          }, "required": ["kind", "host"]}),
        Tool(name="hive_job_create",
             description=("Submit work into the Hive Mind triage queue. Eligible agents self-claim. "
                          "build:*/review:* jobs MUST set repo (registry slug, e.g. 'riskyeats'); "
                          "without it every worker declines no_repo_mapping and the job dead-letters. "
                          "project is only a label."),
             inputSchema={"type": "object",
                          "properties": {
                              "submitter_urn": {"type": "string"},
                              "kind": {"type": "string"},
                              "description": {"type": "string"},
                              "priority": {"type": "integer", "default": 0},
                              "required_capabilities": {"type": "array", "items": {"type": "string"}},
                              "eligible_kinds": {"type": "array", "items": {"type": "string"}},
                              "eligible_hosts": {"type": "array", "items": {"type": "string"},
                                                 "description": "Leave unset unless the job needs specific hardware; then set pin_reason."},
                              "pin_reason": {"type": "string", "description": "Why eligible_hosts is set; omit and the bus warns."},
                              "repo": {"type": "string", "description": "Registry slug or owner/name; REQUIRED for kinds that clone (build:*)."},
                              "project": {"type": "string", "description": "Label for filter/routing, not a capability."},
                              "head_branch": {"type": "string", "description": "Branch to check out / create."},
                              "base_branch": {"type": "string", "description": "Branch the worker clones when head_branch does not exist upstream."},
                              "preferred_models": {"type": "array", "items": {"type": "string"}},
                              "depends_on": {"type": "array", "items": {"type": "string"}},
                              "deadline": {"type": "number"},
                              "parent_job_id": {"type": "string"},
                              "target_workspace": {"type": "string"},
                              "max_retries": {"type": "integer", "minimum": 0, "maximum": 100},
                              "zero_retry_reason": {"type": "string"},
                              "max_cost_tier": {"type": "string"},
                              "preferred_providers": {"type": "array", "items": {"type": "string"}},
                              "mnemos_refs": {"type": "array", "items": {"type": "string"}},
                              "idempotency_key": {"type": "string"},
                              "site": {"type": "string", "description": "git_sites.json key (github/gitlab-ncz/codeberg/internal)."},
                              "pr_number": {"type": "integer"},
                              "complexity_tier": {"type": "string", "enum": ["light", "standard", "heavy", "critical"],
                                                 "description": "Declared complexity of the work; heavy/critical route onto the hard lane."},
                              "lane": {"type": "string", "enum": ["coding", "hard", "bulk", "review"],
                                       "description": "Routing lane the job asks for."},
                          }, "required": ["submitter_urn", "kind"]}),
        Tool(name="hive_job_next",
             description="Atomic dequeue: claim highest-priority eligible job for this agent. Returns job or {204: no work}.",
             inputSchema={"type": "object",
                          "properties": {"agent_urn": {"type": "string"}},
                          "required": ["agent_urn"]}),
        Tool(name="hive_job_list",
             description="List jobs in the Hive. Filter by status/agent/since.",
             inputSchema={"type": "object",
                          "properties": {
                              "status": {"type": "string"},
                              "agent_urn": {"type": "string"},
                              "since": {"type": "number"},
                              "limit": {"type": "integer", "default": 100},
                          }}),
        Tool(name="hive_job_update",
             description="Update job status/result. Status: queued/claimed/running/done/failed/cancelled.",
             inputSchema={"type": "object",
                          "properties": {
                              "id": {"type": "string"},
                              "status": {"type": "string"},
                              "result": {"type": "object"},
                              "claimed_by": {"type": "string"},
                          }, "required": ["id", "status"]}),
        Tool(name="hive_message_publish",
             description="Publish a Hive message. to_urn=null for broadcast.",
             inputSchema={"type": "object",
                          "properties": {
                              "from_urn": {"type": "string"},
                              "to_urn": {"type": "string"},
                              "topic": {"type": "string"},
                              "payload": {"type": "object"},
                              "in_reply_to": {"type": "string"},
                          }, "required": ["from_urn", "topic", "payload"]}),
        Tool(name="hive_message_list",
             description="List Hive messages. Filter by recipient/topic.",
             inputSchema={"type": "object",
                          "properties": {
                              "to_urn": {"type": "string"},
                              "topic": {"type": "string"},
                              "since": {"type": "number"},
                              "limit": {"type": "integer", "default": 100},
                          }}),
        Tool(name="mnemos_memory_search",
             description="Search MNEMOS memory (PYTHIA). Semantic+keyword.",
             inputSchema={"type": "object",
                          "properties": {
                              "query": {"type": "string"},
                              "category": {"type": "string"},
                              "limit": {"type": "integer", "default": 10},
                              "min_score": {"type": "number"},
                          }, "required": ["query"]}),
        # ---- repo registry (project catalog) ----
        Tool(name="hive_repo_list",
             description="List repos in the Hive project registry (built from GitLab/GitHub/ARGONAS/Buildkite/R2). Filter by status/language/owner/tag/source; pass host for per-host load instructions.",
             inputSchema={"type": "object", "properties": {
                 "status": {"type": "string"},
                 "language": {"type": "string"},
                 "owner": {"type": "string"},
                 "tag": {"type": "string"},
                 "source": {"type": "string", "description": "gitlab/github/argonas/buildkite/overlay"},
                 "host": {"type": "string"},
             }}),
        Tool(name="hive_repo_get",
             description="Get one repo: location, remotes, forges, Buildkite pipeline, per-host load recipe (pass host), and the REQUIRED MNEMOS queries.",
             inputSchema={"type": "object", "properties": {
                 "repo_id": {"type": "string"},
                 "host": {"type": "string"},
             }, "required": ["repo_id"]}),
        Tool(name="hive_repo_context",
             description="Full project awareness in one call: a repo's location/load recipe PLUS the results of its REQUIRED MNEMOS memory searches. Run this BEFORE working any project.",
             inputSchema={"type": "object", "properties": {
                 "repo_id": {"type": "string"},
                 "host": {"type": "string"},
                 "mnemos_limit": {"type": "integer", "default": 5},
             }, "required": ["repo_id"]}),
        Tool(name="mnemos_memory_create",
             description="Save a memory to MNEMOS. Category: infrastructure/solutions/patterns/decisions/projects/standards.",
             inputSchema={"type": "object",
                          "properties": {
                              "content": {"type": "string"},
                              "category": {"type": "string"},
                              "tags": {"type": "array", "items": {"type": "string"}},
                          }, "required": ["content", "category"]}),
        Tool(name="mnemos_memory_get",
             description="Get a MNEMOS memory by id (mem_XXX).",
             inputSchema={"type": "object",
                          "properties": {"id": {"type": "string"}}, "required": ["id"]}),
        Tool(name="graeae_consult",
             description="Submit a multi-LLM consensus consultation to GRAEAE (PYTHIA). Modes: auto/single/all/debate/majority.",
             inputSchema={"type": "object",
                          "properties": {
                              "prompt": {"type": "string"},
                              "task_type": {"type": "string", "description": "reasoning/architecture_design/code_generation/web_search"},
                              "mode": {"type": "string", "enum": ["auto","local","external","all","single","debate","majority"], "default": "auto"},
                              "models": {"type": "array", "items": {"type": "string"}, "description": "explicit model list (overrides mode)"},
                              "limit_chars": {"type": "integer"},
                              "format": {"type": "string", "default": "full"},
                          }, "required": ["prompt"]}),
        Tool(name="graeae_muses",
             description="List available GRAEAE muses (LLM providers + models).",
             inputSchema={"type": "object", "properties": {}}),
        Tool(name="graeae_modes",
             description="List GRAEAE consultation modes + their descriptions.",
             inputSchema={"type": "object", "properties": {}}),
        Tool(name="graeae_get",
             description="Get a previous GRAEAE consultation by id.",
             inputSchema={"type": "object",
                          "properties": {"consultation_id": {"type": "string"}},
                          "required": ["consultation_id"]}),
    ]


async def _call_generated(
    tool: surface.RouteTool, args: dict[str, Any], *, admin_authorized: bool, actor: str | None
) -> ToolCallOutcome | dict:
    """Run one generated tool; an admin tool needs an orchestrator session."""
    if tool.tier == "admin" and not surface.session_is_orchestrator(actor, admin_authorized):
        return ToolCallOutcome(
            [
                TextContent(
                    type="text",
                    text=json.dumps(
                        {
                            "error": "orchestrator_only",
                            "tool": tool.name,
                            "msg": (
                                "admin / control-plane tool: the session needs the bridge admin scope and an "
                                "X-Hive-Actor whose kind is an orchestrator kind (HIVE_ORCHESTRATOR_KINDS)"
                            ),
                        }
                    ),
                )
            ],
            is_error=True,
        )
    req = surface.build_request(tool, args)
    headers: dict[str, str] = {}
    if actor:
        headers["X-Hive-Actor"] = actor
    if tool.tier == "admin" and HIVE_BUS_ADMIN_TOKEN:
        headers["Authorization"] = f"Bearer {HIVE_BUS_ADMIN_TOKEN}"
    kw: dict[str, Any] = {"params": req["params"], "headers": headers}
    if "json" in req:
        kw["json"] = req["json"]
    return await _hive(req["method"], req["path"], **kw)


@_mcp_handler("tools/call", CallToolRequestParams)
async def handle_call_tool(
    name: str, args: dict[str, Any], *, admin_authorized: bool = False, actor: str | None = None,
) -> ToolCallOutcome:
    try:
        if name == "hive_agent_list":
            r = await _hive("GET", "/v1/agents", params={k: v for k, v in args.items() if v})
        elif name == "hive_agent_register":
            # REVIEW #5 fix: ensure urn-populating defaults at the bridge layer
            # so MCP clients that omit runtime/model/autonomy still get a
            # valid urn back. Server-side already defaults missing fields to
            # 'unknown' — this just keeps the bridge surface explicit.
            args.setdefault("runtime", args.get("kind", "unknown"))
            args.setdefault("model", "unknown")
            args.setdefault("provider", "unknown")
            args.setdefault("autonomy_level", "unknown")
            args.setdefault("auth_method", "unknown")
            r = await _hive(
                "POST", "/v1/agents/register", json=args,
                admin_authorized=admin_authorized,
            )
            # Defensive: if response somehow lacks urn (server bug / proxy
            # truncation), surface as explicit error rather than letting
            # the client cache urn=None and brick the session.
            if not isinstance(r, dict) or not r.get("urn"):
                raise RuntimeError(
                    f"register-incomplete: agent_bus returned response without urn: {r!r}"
                )
        elif name == "hive_job_create":
            r = await _hive("POST", "/v1/jobs", json=args)
        elif name == "hive_job_next":
            r = await _hive("POST", "/v1/jobs/next", params={"agent_urn": args["agent_urn"]})
        elif name == "hive_job_list":
            r = await _hive("GET", "/v1/jobs", params={k: v for k, v in args.items() if v})
        elif name == "hive_job_update":
            jid = args.pop("id")
            r = await _hive("PATCH", f"/v1/jobs/{jid}", json=args)
        elif name == "hive_message_publish":
            r = await _hive("POST", "/v1/messages", json=args)
        elif name == "hive_message_list":
            r = await _hive("GET", "/v1/messages", params={k: v for k, v in args.items() if v})
        elif name == "hive_repo_list":
            r = await _hive("GET", "/v1/repos", params={k: v for k, v in args.items() if v})
        elif name == "hive_repo_get":
            rid = args["repo_id"]
            params = {k: v for k, v in args.items() if k != "repo_id" and v}
            r = await _hive("GET", f"/v1/repos/{rid}", params=params)
        elif name == "hive_repo_context":
            rid = args["repo_id"]
            host = args.get("host")
            limit = args.get("mnemos_limit", 5)
            repo = await _hive("GET", f"/v1/repos/{rid}", params={"host": host} if host else {})
            queries = (repo or {}).get("required_mnemos_queries") or []
            memory: list[dict[str, Any]] = []
            for q in queries:
                try:
                    hits = await _mnemos("POST", "/v1/memories/search", json={"query": q, "limit": limit})
                    memory.append({"query": q, "results": hits})
                except Exception as e:  # noqa: BLE001 - surface, don't fail the whole context
                    memory.append({"query": q, "error": str(e)})
            r = {"repo": repo, "required_mnemos_queries": queries, "mnemos": memory}
        elif name == "mnemos_memory_search":
            r = await _mnemos("POST", "/v1/memories/search", json=args)
        elif name == "mnemos_memory_create":
            payload = dict(args)
            tags = payload.pop("tags", None)
            if tags is not None:
                metadata = dict(payload.get("metadata") or {})
                metadata["tags"] = tags
                payload["metadata"] = metadata
            r = await _mnemos("POST", "/v1/memories", json=payload)
        elif name == "mnemos_memory_get":
            r = await _mnemos("GET", f"/v1/memories/{args['id']}")
        elif name == "graeae_consult":
            r = await _mnemos("POST", "/v1/consultations", json=args)
        elif name == "graeae_muses":
            r = await _mnemos("GET", "/v1/consultations/muses")
        elif name == "graeae_modes":
            r = await _mnemos("GET", "/v1/consultations/modes")
        elif name == "graeae_get":
            r = await _mnemos("GET", f"/v1/consultations/{args['consultation_id']}")
        elif name in (generated := _generated_registry()):
            r = await _call_generated(generated[name], args, admin_authorized=admin_authorized, actor=actor)
            if isinstance(r, ToolCallOutcome):
                return r
        else:
            return ToolCallOutcome(
                [TextContent(type="text", text=json.dumps({"error": f"unknown tool: {name}"}))],
                is_error=True,
            )
        return ToolCallOutcome([TextContent(type="text", text=json.dumps(r, default=str))])
    except httpx.HTTPStatusError as e:
        return ToolCallOutcome(
            [TextContent(type="text", text=json.dumps({"error": str(e), "status": e.response.status_code, "body": e.response.text[:500]}))],
            is_error=True,
        )
    except Exception as e:
        return ToolCallOutcome(
            [TextContent(type="text", text=json.dumps({"error": type(e).__name__, "msg": str(e)}))],
            is_error=True,
        )


def _generated_registry() -> dict[str, surface.RouteTool]:
    try:
        return surface.bus_registry()
    except Exception:  # noqa: BLE001 -- an unknown name then reads as an unknown tool
        logger.exception("generated MCP surface unavailable")
        return {}


# Silence -32601 method-not-found warnings on opencode boot.
@_mcp_handler("resources/list", PaginatedRequestParams)
async def _list_resources() -> list[Resource]:
    return []


@_mcp_handler("prompts/list", PaginatedRequestParams)
async def _list_prompts() -> list[Prompt]:
    return []


# ---------- SSE transport ----------

sse = SseServerTransport("/messages/")


async def handle_sse(request):
    async with sse.connect_sse(request.scope, request.receive, request._send) as (read_stream, write_stream):
        options = server.create_initialization_options(
            notification_options=NotificationOptions(),
            experimental_capabilities={},
        )
        await server.run(read_stream, write_stream, options)
    # The endpoint MUST return a Response once the SSE stream closes: returning
    # None made Starlette call `await None(...)` (routing.py->await response(...))
    # and raise TypeError on every stream end — ~5000 log errors/day + churn.
    return Response()


app = Starlette(
    debug=False,
    lifespan=lifespan,
    routes=[
        Route("/sse", endpoint=handle_sse),
        Mount("/messages/", app=sse.handle_post_message),
    ],
    middleware=[Middleware(BridgeBearerAuth)],
)


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "5006")))
