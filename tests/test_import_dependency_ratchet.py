"""Keep the existing import-cycle debt from growing.

The scanner intentionally considers imports below module scope as well as
literal ``importlib.import_module`` calls. Unresolved relative and computed
imports do not create edges.
"""

from __future__ import annotations

import ast
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "hive"
BASELINE = Path(__file__).with_name("import_cycle_baseline.json")


def _module_name(path: Path) -> str:
    parts = list(path.relative_to(ROOT).with_suffix("").parts)
    if parts[-1] == "__init__":
        parts.pop()
    return ".".join(parts)


def _resolve_internal(target: str | None, package: str, level: int = 0) -> str | None:
    """Return an existing hive module for an absolute or relative import."""
    if level:
        package_parts = package.split(".")
        # A module imports relative to its containing package.
        prefix = package_parts[: len(package_parts) - level + 1]
        if not prefix:
            return None
        base = ".".join(prefix + (target.split(".") if target else []))
    else:
        base = target or ""
    if not base.startswith("hive.") and base != "hive":
        return None
    candidate = ROOT.joinpath(*base.split("."))
    if candidate.with_suffix(".py").is_file() or (candidate / "__init__.py").is_file():
        return base
    return None


def _imports(tree: ast.AST, module: str) -> set[str]:
    package_path = PACKAGE.joinpath(*module.split(".")[1:], "__init__.py")
    package = module if package_path.is_file() else module.rpartition(".")[0]
    edges: set[str] = set()
    importlib_names = {"importlib"}
    direct_import_module_names: set[str] = set()

    # Import aliases are gathered first so call recognition is independent of
    # where the import appears in the file (including nested scopes).
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "importlib":
                    importlib_names.add(alias.asname or "importlib")
        elif isinstance(node, ast.ImportFrom) and node.module == "importlib":
            for alias in node.names:
                if alias.name == "import_module":
                    direct_import_module_names.add(alias.asname or alias.name)

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                resolved = _resolve_internal(alias.name, package)
                if resolved:
                    edges.add(resolved)
        elif isinstance(node, ast.ImportFrom):
            base = _resolve_internal(node.module, package, node.level)
            if base:
                edges.add(base)
                for alias in node.names:
                    child = _resolve_internal(f"{base}.{alias.name}", package)
                    if child:
                        edges.add(child)
        elif isinstance(node, ast.Call):
            is_import_module = (
                isinstance(node.func, ast.Name) and node.func.id in direct_import_module_names
            ) or (
                isinstance(node.func, ast.Attribute)
                and node.func.attr == "import_module"
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id in importlib_names
            )
            if is_import_module and node.args and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str):
                resolved = _resolve_internal(node.args[0].value, package)
                if resolved:
                    edges.add(resolved)
    return edges


def _graph() -> dict[str, set[str]]:
    modules = {
        _module_name(path): path
        for path in PACKAGE.rglob("*.py")
    }
    graph: dict[str, set[str]] = {module: set() for module in modules}
    for module, path in modules.items():
        graph[module] = _imports(ast.parse(path.read_text(encoding="utf-8")), module) & modules.keys()
    return graph


def _strongly_connected(graph: dict[str, set[str]]) -> list[list[str]]:
    index = 0
    indices: dict[str, int] = {}
    lowlinks: dict[str, int] = {}
    stack: list[str] = []
    on_stack: set[str] = set()
    components: list[list[str]] = []

    def visit(node: str) -> None:
        nonlocal index
        indices[node] = lowlinks[node] = index
        index += 1
        stack.append(node)
        on_stack.add(node)
        for target in graph[node]:
            if target not in indices:
                visit(target)
                lowlinks[node] = min(lowlinks[node], lowlinks[target])
            elif target in on_stack:
                lowlinks[node] = min(lowlinks[node], indices[target])
        if lowlinks[node] == indices[node]:
            component: list[str] = []
            while True:
                member = stack.pop()
                on_stack.remove(member)
                component.append(member)
                if member == node:
                    break
            if len(component) > 1 or node in graph[node]:
                components.append(sorted(component))

    for node in graph:
        if node not in indices:
            visit(node)
    return sorted(components)


def test_import_cycles_do_not_grow_past_baseline():
    baseline = json.loads(BASELINE.read_text(encoding="utf-8"))["components"]
    allowed = [set(component) for component in baseline]
    current = _strongly_connected(_graph())
    growth = [component for component in current if not any(set(component) <= known for known in allowed)]
    assert not growth, (
        "Import cycle ratchet exceeded. New or enlarged strongly connected components: "
        f"{growth}. To record an intentional cycle removal, update tests/import_cycle_baseline.json "
        "to the current component list after reviewing the graph."
    )


def test_scanner_finds_nested_imports_and_literal_import_module_calls():
    tree = ast.parse(
        """
def nested():
    import hive.bus.deps
    importlib.import_module('hive.bus.event_relay')
"""
    )
    assert _imports(tree, "hive.core.ids") >= {"hive.bus.deps", "hive.bus.event_relay"}


def test_scanner_ignores_computed_and_unresolved_relative_imports():
    tree = ast.parse(
        """
def nested(name):
    from .missing_module import symbol
    importlib.import_module(name)
"""
    )
    assert _imports(tree, "hive.core.ids") == set()

