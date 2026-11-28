"""hive_job_create must expose every field the bus's JobCreate accepts.

The MCP tool listed only a subset, so MCP-submitted ``build:*`` jobs could not
carry repo/head_branch/base_branch (bus warned ``no_repo_mapping``) and could
not set preferred_models, depends_on, eligible_hosts or max_retries.

A second defect sat in the same schema: the properties dict listed eight keys
twice (``depends_on``, ``eligible_hosts``, ``pin_reason``, ``repo``,
``project``, ``head_branch``, ``base_branch`` and ``preferred_models``).  A
duplicate key in a dict literal is legal Python -- the later entry silently
wins -- so the schema still worked, but the shadowed entries were dead text
that read as if it were live, and a future edit to the shadowed copy would
have changed nothing.  ``test_no_tool_schema_has_a_duplicate_property_key``
pins that the literal stays duplicate-free.
"""

import ast
import asyncio
from pathlib import Path

from hive.bus.schemas import JobCreate
from hive.mcp import bridge

BRIDGE = Path(bridge.__file__)


def _job_create_props() -> dict:
    tools = asyncio.run(bridge.handle_list_tools())
    tool = next(t for t in tools if t.name == "hive_job_create")
    schema = getattr(tool, "input_schema", None) or tool.inputSchema
    return schema["properties"]


def test_every_jobcreate_field_is_exposed():
    missing = set(JobCreate.model_fields) - set(_job_create_props())
    assert not missing, f"hive_job_create schema is missing: {sorted(missing)}"


def test_repo_fields_present():
    props = _job_create_props()
    for key in ("repo", "head_branch", "base_branch", "preferred_models", "depends_on"):
        assert key in props


def test_the_pinned_hosts_field_keeps_its_description():
    """``eligible_hosts`` and ``pin_reason`` are a pair: pinning hosts without
    a reason is what the bus warns about, so the guidance must survive."""
    props = _job_create_props()
    assert "pin_reason" in props["eligible_hosts"]["description"]
    assert "eligible_hosts" in props["pin_reason"]["description"]


def _tool_property_dicts() -> list[tuple[str, list[str]]]:
    """``(tool name, property key list)`` for every Tool schema in the source.

    Read from the AST rather than the live tool list: a duplicate key is
    invisible at runtime (the dict collapses it), so only the source can show
    it.
    """
    tree = ast.parse(BRIDGE.read_text())
    found: list[tuple[str, list[str]]] = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and getattr(node.func, "id", "") == "Tool"):
            continue
        keywords = {kw.arg: kw.value for kw in node.keywords}
        name_node = keywords.get("name")
        schema_node = keywords.get("inputSchema")
        if not (isinstance(name_node, ast.Constant) and isinstance(schema_node, ast.Dict)):
            continue
        name = name_node.value
        for key, value in zip(schema_node.keys, schema_node.values, strict=True):
            if getattr(key, "value", None) == "properties" and isinstance(value, ast.Dict):
                found.append((name, [k.value for k in value.keys if isinstance(k, ast.Constant)]))
    return found


def test_no_tool_schema_has_a_duplicate_property_key():
    """No schema may list a property twice.

    The duplicate is legal Python and the schema still works, so nothing else
    catches it -- but the shadowed entry is unreachable and misleading, and it
    is where a real field's definition silently goes missing.
    """
    duplicates = {}
    for name, keys in _tool_property_dicts():
        seen = {key for key in keys if keys.count(key) > 1}
        if seen:
            duplicates[name] = sorted(seen)
    assert not duplicates, f"duplicate property keys in the Tool schemas: {duplicates}"


def test_every_tool_schema_is_reachable_by_the_parser():
    """The duplicate-key guard above must actually find the schemas.

    A parser change that stopped matching the Tool calls would make the
    duplicate test vacuously green.
    """
    names = {name for name, _ in _tool_property_dicts()}
    assert "hive_job_create" in names
    assert len(names) >= 10
