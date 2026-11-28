"""Declarative MCP tool surface generated from the bus route table.

Every FastAPI route the bus serves becomes an MCP tool by default. The bridge
(:mod:`hive.mcp.bridge`) keeps its hand-written tools (``hive_agent_list`` ...
``hive_repo_context`` plus the ``mnemos_*`` / ``graeae_*`` proxies) unchanged;
this module adds one generated tool per remaining route, so a new bus route is
reachable over MCP without touching the bridge. A route is left out only when
it is covered by a hand-written tool (:data:`LEGACY_TOOLS`) or sits on
:data:`DENY` with a reason; ``tests/test_mcp_surface_20261106.py`` fails when a
route is neither exposed nor denied.

Tiers (decided from the route itself, never from a hand list):

* ``read``  -- GET routes not behind the orchestrator gate; always listed.
* ``agent`` -- any other mutation a registered agent may make (claim, heartbeat,
  schedules, ...); always listed.
* ``admin`` -- routes whose dependency tree contains
  :func:`hive.bus.deps.require_orchestrator_actor` (``/v1/admin/*``,
  ``POST /v1/jobs/purge``, ``PUT /v1/cp/loops/{loop}``, ``POST /v1/cp/replay``).
  Listed and callable only for a session whose actor is an orchestrator kind
  (:func:`session_is_orchestrator`, the same ``HIVE_ORCHESTRATOR_KINDS``
  predicate the bus enforces); the call forwards that actor as
  ``X-Hive-Actor`` so the bus re-checks the registered kind.

This module is pure data + request building: it does not import ``mcp``, so its
tests run without the MCP SDK.
"""

from __future__ import annotations

import copy
import re
import urllib.parse
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Any

from hive.bus.deps import is_orchestrator_kind, require_orchestrator_actor, urn_kind

#: Routes served by a hand-written bridge tool (route -> tool name). The bridge
#: keeps these names and their behaviour; no generated twin is emitted.
LEGACY_TOOLS: dict[tuple[str, str], str] = {
    ("GET", "/v1/agents"): "hive_agent_list",
    ("POST", "/v1/agents/register"): "hive_agent_register",
    ("POST", "/v1/jobs"): "hive_job_create",
    ("POST", "/v1/jobs/next"): "hive_job_next",
    ("GET", "/v1/jobs"): "hive_job_list",
    ("PATCH", "/v1/jobs/{job_id}"): "hive_job_update",
    ("POST", "/v1/messages"): "hive_message_publish",
    ("GET", "/v1/messages"): "hive_message_list",
    ("GET", "/v1/repos"): "hive_repo_list",
    ("GET", "/v1/repos/{repo_id}"): "hive_repo_get",
}

#: Routes deliberately NOT exposed, each with the reason.
DENY: dict[tuple[str, str], str] = {
    ("GET", "/"): "serves the dashboard HTML page, not a JSON API",
    ("GET", "/v1/events"): "server-sent event stream; an MCP tool call is a single request/response",
    ("GET", "/v2/events"): "durable SSE stream; the bounded /v2/events/log page is available as an MCP tool",
    ("POST", "/mcp"): "legacy JSON-RPC shim over the same handlers; as a tool it would be a tool that calls tools",
}

#: Explicit names where the generic rule reads badly.
NAME_OVERRIDES: dict[tuple[str, str], str] = {
    ("GET", "/health"): "hive_health",
    ("GET", "/v1/hive/status"): "hive_status",
    ("GET", "/v1/hive/triage"): "hive_triage",
    ("GET", "/v1/admin/hosts/{host}/maintenance"): "hive_admin_hosts_maintenance_get",
    ("POST", "/v1/stats/provider-facts"): "hive_stats_provider_facts_record",
}

#: Path words that make an admin route destructive (MCP ``destructiveHint``).
DESTRUCTIVE_WORDS = ("purge", "reclassify", "requeue", "approve", "maintenance")

#: Header parameters the bridge supplies itself; never tool arguments.
_BRIDGE_HEADERS = {"x-hive-actor", "x-hive-token", "authorization"}

ADMIN_NOTE = "Orchestrator-only (admin / control-plane tier): the bus re-checks the session actor's registered kind."


@dataclass(frozen=True)
class RouteTool:
    """One generated MCP tool and how to turn its arguments into a bus request."""

    name: str
    method: str
    path: str
    tier: str  # "read" | "agent" | "admin"
    destructive: bool
    description: str
    input_schema: dict[str, Any]
    path_params: tuple[str, ...] = ()
    query_params: tuple[str, ...] = ()
    #: "none" (no body), "fields" (body properties are top-level arguments) or
    #: "whole" (the body is the single ``body`` argument).
    body_mode: str = "none"
    body_fields: tuple[str, ...] = ()
    required: tuple[str, ...] = field(default_factory=tuple)


# ---- the shared tier predicate ---------------------------------------------------


def session_is_orchestrator(actor: str | None, admin_authorized: bool) -> bool:
    """True when an MCP session may see and call the admin tier.

    Needs BOTH the bridge's admin scope (``bridge:admin``; every session on an
    open LAN bridge has it) AND an actor URN whose kind is an orchestrator kind
    -- the same :func:`hive.bus.deps.is_orchestrator_kind` the bus enforces.
    """
    return bool(admin_authorized) and is_orchestrator_kind(urn_kind(actor))


# ---- generation -------------------------------------------------------------------


def _slug(segment: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", segment.lower()).strip("_")


def tool_name(method: str, path: str) -> str:
    """``hive_<area>_<verb>`` for one route (deterministic, see :data:`NAME_OVERRIDES`)."""
    override = NAME_OVERRIDES.get((method, path))
    if override:
        return override
    segs = [s for s in path.strip("/").split("/") if s]
    if segs and segs[0] == "v1":
        segs = segs[1:]
    literals = [_slug(s) for s in segs if not s.startswith("{")]
    ends_with_param = bool(segs) and segs[-1].startswith("{")
    verb = ""
    if method == "GET":
        verb = "get" if ends_with_param else ("list" if len(literals) == 1 else "")
    elif method == "POST":
        verb = "create" if (ends_with_param or len(literals) == 1) else ""
    elif method == "PATCH":
        verb = "update"
    elif method == "PUT":
        verb = "set"
    elif method == "DELETE":
        verb = "delete"
    parts = ["hive", *literals] + ([verb] if verb else [])
    return "_".join(p for p in parts if p)


def _resolve(schema: Any, components: dict[str, Any], seen: frozenset[str] = frozenset()) -> Any:
    """Inline every ``#/components/schemas`` ref so the tool schema stands alone."""
    if isinstance(schema, list):
        return [_resolve(item, components, seen) for item in schema]
    if not isinstance(schema, dict):
        return schema
    ref = schema.get("$ref")
    if isinstance(ref, str) and ref.startswith("#/components/schemas/"):
        name = ref.rsplit("/", 1)[-1]
        if name in seen:  # recursive model: stop at a plain object
            return {"type": "object"}
        return _resolve(copy.deepcopy(components.get(name, {"type": "object"})), components, seen | {name})
    return {key: _resolve(value, components, seen) for key, value in schema.items()}


def _unwrap_optional(schema: Any) -> Any:
    """``anyOf: [<object>, null]`` (an optional body model) -> the object schema."""
    if isinstance(schema, dict) and isinstance(schema.get("anyOf"), list):
        branches = [b for b in schema["anyOf"] if not (isinstance(b, dict) and b.get("type") == "null")]
        if len(branches) == 1 and isinstance(branches[0], dict):
            return branches[0]
    return schema


def _dependency_calls(dependant: Any) -> set[Any]:
    found: set[Any] = set()
    for dep in getattr(dependant, "dependencies", ()):
        if dep.call is not None:
            found.add(dep.call)
        found |= _dependency_calls(dep)
    return found


def route_is_admin(route: Any) -> bool:
    """True when the route's dependency tree contains the orchestrator gate."""
    return require_orchestrator_actor in _dependency_calls(route.dependant)


def _describe(method: str, path: str, operation: dict[str, Any], tier: str) -> str:
    text = (operation.get("description") or operation.get("summary") or "").strip()
    first = text.split("\n\n", 1)[0].replace("\n", " ").strip()
    if len(first) > 400:
        first = first[:397].rstrip() + "..."
    out = f"{first} [{method} {path}]" if first else f"{method} {path}"
    if tier == "admin":
        out = f"{out} {ADMIN_NOTE}"
    return out


def build_tool(
    method: str, path: str, operation: dict[str, Any], components: dict[str, Any], *, admin: bool
) -> RouteTool:
    """One :class:`RouteTool` from an OpenAPI operation."""
    properties: dict[str, Any] = {}
    required: list[str] = []
    path_params: list[str] = []
    query_params: list[str] = []
    for param in operation.get("parameters") or []:
        where = param.get("in")
        name = param.get("name")
        if not name or where not in ("path", "query") or name.lower() in _BRIDGE_HEADERS:
            continue
        prop = _resolve(copy.deepcopy(param.get("schema") or {}), components)
        if param.get("description"):
            prop.setdefault("description", param["description"])
        properties[name] = prop
        (path_params if where == "path" else query_params).append(name)
        if where == "path" or param.get("required"):
            required.append(name)

    body_mode, body_fields = "none", ()
    request_body = operation.get("requestBody") or {}
    body_schema = ((request_body.get("content") or {}).get("application/json") or {}).get("schema")
    if body_schema is not None:
        resolved = _unwrap_optional(_resolve(copy.deepcopy(body_schema), components))
        props = resolved.get("properties") if isinstance(resolved, dict) else None
        if isinstance(props, dict) and props and not (set(props) & set(properties)):
            body_mode, body_fields = "fields", tuple(props)
            properties.update(props)
            required.extend(r for r in resolved.get("required") or [] if r in props)
        else:
            body_mode = "whole"
            properties["body"] = resolved if isinstance(resolved, dict) and resolved else {"type": "object"}
            if request_body.get("required"):
                required.append("body")

    tier = "admin" if admin else ("read" if method == "GET" else "agent")
    lowered = path.lower()
    destructive = method == "DELETE" or (
        tier == "admin"
        and method != "GET"
        and (path == "/v1/cp/operations/apply" or any(word in lowered for word in DESTRUCTIVE_WORDS))
    )
    schema: dict[str, Any] = {"type": "object", "properties": properties}
    if required:
        schema["required"] = list(dict.fromkeys(required))
    return RouteTool(
        name=tool_name(method, path),
        method=method,
        path=path,
        tier=tier,
        destructive=destructive,
        description=_describe(method, path, operation, tier),
        input_schema=schema,
        path_params=tuple(path_params),
        query_params=tuple(query_params),
        body_mode=body_mode,
        body_fields=tuple(body_fields),
        required=tuple(dict.fromkeys(required)),
    )


def api_routes(app: Any) -> list[tuple[str, str, Any]]:
    """``(method, path_format, route)`` for every JSON API route of ``app`` (HEAD/OPTIONS skipped)."""
    from fastapi.routing import APIRoute

    out = []
    for route in app.routes:
        if not isinstance(route, APIRoute):
            continue
        for method in sorted(route.methods or ()):
            if method in ("HEAD", "OPTIONS"):
                continue
            out.append((method, route.path_format, route))
    return out


def build_registry(app: Any) -> dict[str, RouteTool]:
    """Every exposed route of ``app`` as a generated tool, keyed by tool name.

    Raises ``ValueError`` on a name collision (between two routes, or with a
    hand-written tool) so the surface can never silently shadow a tool.
    """
    spec = app.openapi()
    components = (spec.get("components") or {}).get("schemas") or {}
    legacy_names = set(LEGACY_TOOLS.values())
    registry: dict[str, RouteTool] = {}
    for method, path, route in api_routes(app):
        if (method, path) in LEGACY_TOOLS or (method, path) in DENY:
            continue
        if route.include_in_schema is False:
            raise ValueError(f"{method} {path} is hidden from OpenAPI; expose it in the schema or add it to DENY")
        operation = ((spec.get("paths") or {}).get(path) or {}).get(method.lower()) or {}
        tool = build_tool(method, path, operation, components, admin=route_is_admin(route))
        if tool.name in registry or tool.name in legacy_names:
            other = registry.get(tool.name)
            where = f"{other.method} {other.path}" if other else "a hand-written tool"
            raise ValueError(f"MCP tool name collision: {tool.name} ({method} {path} vs {where})")
        registry[tool.name] = tool
    return registry


@lru_cache(maxsize=1)
def bus_registry() -> dict[str, RouteTool]:
    """The registry for the bus app in this tree (built once, on first use)."""
    from hive.bus.app import app

    return build_registry(app)


def visible_tools(registry: dict[str, RouteTool], *, orchestrator: bool) -> list[RouteTool]:
    """The tools one session may list: every read/agent tool, admin only for an orchestrator."""
    return [tool for tool in registry.values() if orchestrator or tool.tier != "admin"]


# ---- calling ----------------------------------------------------------------------


def build_request(tool: RouteTool, args: dict[str, Any]) -> dict[str, Any]:
    """``{"method", "path", "params", "json"}`` for one call (``ValueError`` on bad args)."""
    args = dict(args or {})
    missing = [name for name in tool.required if args.get(name) is None]
    if missing:
        raise ValueError(f"{tool.name}: missing required argument(s): {', '.join(missing)}")
    known = set(tool.path_params) | set(tool.query_params) | set(tool.body_fields)
    if tool.body_mode == "whole":
        known.add("body")
    unknown = sorted(set(args) - known)
    if unknown:
        raise ValueError(f"{tool.name}: unknown argument(s): {', '.join(unknown)}")
    path = tool.path
    for name in tool.path_params:
        path = path.replace("{" + name + "}", urllib.parse.quote(str(args[name]), safe=":@"))
    params = {name: args[name] for name in tool.query_params if args.get(name) is not None}
    out: dict[str, Any] = {"method": tool.method, "path": path, "params": params}
    if tool.body_mode == "fields":
        out["json"] = {name: args[name] for name in tool.body_fields if name in args}
    elif tool.body_mode == "whole":
        out["json"] = args.get("body") if args.get("body") is not None else {}
    return out
