#!/usr/bin/env python3
"""Keep the bus route-manifest template equal to the fleet-ops zoder config.

The single source of the worker model/provider tables is fleet-ops
``gitops/fleet/zoder-config/config.toml`` (reviewed in git). The bus serves it
to hosts through the route manifest, built from ``[route_manifest].zoder_template``
and ``[route_manifest.endpoints.default]`` in ``hive/core/model-registry.toml``.
This script regenerates those two blocks from the source file, so the registry
is never a second hand-kept copy.

    sync_zoder_template.py --source PATH/config.toml            # --check (default): exit 1 on drift
    sync_zoder_template.py --source PATH/config.toml --write    # rewrite the registry blocks
    ... --fleet-source PATH/config.fleet.toml                   # also keep [route_manifest].zoder_fleet_template

The fleet overlay (fleet-ops ``config.fleet.toml``) is installed beside config.toml on every host and must move with
it (2026-11-24: the gemini_neon config.toml next to an old overlay that still mapped google-gemini-argon failed zoder
validation). It is kept verbatim, credentials as placeholders, and published as ``sections.zoder_fleet_toml``.

Only a file path is taken as input. Provider endpoint URIs become ``@name@``
markers in the template and move to the default endpoint class; every other
byte of the source is kept. Credentials in the source stay environment-variable
placeholders. Idempotent: a second run changes nothing.
"""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from pathlib import Path

DEFAULT_REGISTRY = Path(__file__).resolve().parent.parent / "hive" / "core" / "model-registry.toml"
_HEADER = re.compile(r"^\[providers\.models\.custom\.([A-Za-z0-9_]+)\]\s*$")
_ANY_HEADER = re.compile(r"^\[")
_URI = re.compile(r'^uri\s*=\s*"([^"\n]*)"\s*$')
_TEMPLATE = re.compile(r"(?ms)^zoder_template = '''\n(.*?)^'''\n")
_ENDPOINTS = re.compile(r"(?ms)^\[route_manifest\.endpoints\.default\]\n(.*?)(?=^\[|\Z)")
_FLEET_TEMPLATE = re.compile(r"(?ms)^zoder_fleet_template = '''\n(.*?)^'''\n")


class SyncError(ValueError):
    pass


def paths(node, prefix=""):
    """Every dict key path, plus ``p[]`` for a non-empty list of dicts (same rule as the config audit)."""
    out = set()
    if isinstance(node, dict):
        for key, value in node.items():
            path = f"{prefix}.{key}" if prefix else str(key)
            out.add(path)
            out |= paths(value, path)
    elif isinstance(node, list) and node and all(isinstance(item, dict) for item in node):
        out.add(prefix + "[]")
        for item in node:
            out |= paths(item, prefix + "[]")
    return out


def to_template(source_text: str) -> tuple[str, dict[str, str]]:
    """The source with provider URIs replaced by markers, and the name -> URI map."""
    if "'''" in source_text:
        raise SyncError("source contains a literal-string delimiter")
    endpoints: dict[str, str] = {}
    lines = []
    current = None
    for line in source_text.splitlines():
        header = _HEADER.match(line)
        if header:
            current = header.group(1)
            if current != current.lower():
                raise SyncError(f"provider name {current} must be lowercase (endpoint markers are lowercase)")
        elif _ANY_HEADER.match(line):
            current = None
        elif current is not None:
            uri = _URI.match(line)
            if uri:
                if current in endpoints:
                    raise SyncError(f"provider {current} has two uri lines")
                endpoints[current] = uri.group(1)
                line = f'uri = "@{current}@"'
        lines.append(line)
    return "\n".join(lines) + "\n", endpoints


def render_fleet(registry_text: str, fleet_text: str) -> str:
    """The registry with ``zoder_fleet_template`` set to the fleet overlay, verbatim (inserted after the template)."""
    if "'''" in fleet_text:
        raise SyncError("fleet source contains a literal-string delimiter")
    parsed = tomllib.loads(fleet_text)
    # refuse a credential BEFORE anything is written to the tracked registry (the publish path checks again)
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from hive.core.route_manifest import check_for_secrets

    try:
        check_for_secrets(parsed)
    except ValueError as exc:
        raise SyncError(f"fleet source: {exc}") from None
    block = "zoder_fleet_template = '''\n" + fleet_text.rstrip("\n") + "\n'''\n"
    if _FLEET_TEMPLATE.search(registry_text):
        return _FLEET_TEMPLATE.sub(lambda _m: block, registry_text, count=1)
    match = _TEMPLATE.search(registry_text)
    if not match:
        raise SyncError("registry lacks the route_manifest template")
    return registry_text[: match.end()] + block + registry_text[match.end() :]


def render_registry(registry_text: str, source_text: str) -> str:
    template, endpoints = to_template(source_text)
    tomllib.loads(template.replace("\n", "\n"))  # the template must still parse (markers are strings)
    if not _TEMPLATE.search(registry_text) or not _ENDPOINTS.search(registry_text):
        raise SyncError("registry lacks the route_manifest template or default endpoints block")
    body = "".join(f"{name} = {_quote(uri)}\n" for name, uri in endpoints.items())
    out = _TEMPLATE.sub(lambda _m: "zoder_template = '''\n" + template + "'''\n", registry_text, count=1)
    out = _ENDPOINTS.sub(lambda _m: "[route_manifest.endpoints.default]\n" + body + "\n", out, count=1)
    return out


def _quote(value: str) -> str:
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'


def validate(registry_text: str) -> None:
    """The regenerated registry must still satisfy the manifest builder's own invariants."""
    reg = tomllib.loads(registry_text)
    route = reg["route_manifest"]
    template = route["zoder_template"]
    markers = set(re.findall(r'^uri = "@([a-z0-9_]+)@"$', template, re.M))
    default = set(route["endpoints"]["default"])
    if markers != default:
        raise SyncError("endpoint markers and default endpoint class differ")
    for name, entries in route["endpoints"].items():
        if set(entries) - markers:
            raise SyncError(f"endpoint class {name} names a provider the template lacks")
    unknown = set(route["endpoint_hostname_overlays"]) - markers
    if unknown:
        raise SyncError("an endpoint hostname overlay names a provider the template lacks")
    config = tomllib.loads(re.sub(r'^uri = "@([a-z0-9_]+)@"$', 'uri = "x"', template, flags=re.M))
    agents = config.get("agents", {})
    missing = [rung for rung in route["ladder"] if rung not in agents]
    if missing:
        raise SyncError("a worker ladder rung is not an agent in the source")


def drift(registry_text: str, source_text: str) -> list[str]:
    current = tomllib.loads(registry_text)["route_manifest"]["zoder_template"]
    cur_paths = paths(tomllib.loads(re.sub(r'^uri = "@([a-z0-9_]+)@"$', 'uri = "x"', current, flags=re.M)))
    src_paths = paths(tomllib.loads(source_text))
    lines = [f"missing from registry: {p}" for p in sorted(src_paths - cur_paths)]
    lines += [f"extra in registry: {p}" for p in sorted(cur_paths - src_paths)]
    return lines


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source", required=True, help="path to the fleet-ops zoder-config config.toml")
    parser.add_argument("--fleet-source", help="path to the fleet-ops zoder-config config.fleet.toml (optional)")
    parser.add_argument("--registry", default=str(DEFAULT_REGISTRY))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true", help="exit 1 with a table-level diff when out of sync (default)")
    mode.add_argument("--write", action="store_true", help="rewrite the registry blocks")
    args = parser.parse_args(argv)
    source_text = Path(args.source).read_text(encoding="utf-8")
    registry_path = Path(args.registry)
    registry_text = registry_path.read_text(encoding="utf-8")
    try:
        desired = render_registry(registry_text, source_text)
        if args.fleet_source:
            desired = render_fleet(desired, Path(args.fleet_source).read_text(encoding="utf-8"))
        validate(desired)
    except (SyncError, tomllib.TOMLDecodeError, KeyError) as exc:
        print(f"sync_zoder_template: refused: {exc}", file=sys.stderr)
        return 2
    if desired == registry_text:
        print("zoder template in sync")
        return 0
    if args.write:
        registry_path.write_text(desired, encoding="utf-8")
        print("registry template rewritten from source")
        return 0
    for line in drift(registry_text, source_text) or ["registry text differs (URIs or order)"]:
        print(line)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
