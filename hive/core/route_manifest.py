"""Render and sign the bus's worker routing snapshot."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import tomllib
from dataclasses import dataclass, field
from functools import lru_cache
from urllib.parse import urlsplit

from hive.core import fleet_inventory, model_registry, provider_slots

MASTER_ENV = "HIVE_MANIFEST_MASTER_KEY"
SCHEMA_VERSION = 1
HOST_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
ENDPOINT_MARKER = re.compile(r'^uri = "@([a-z0-9_]+)@"$', re.M)
KEY_ENV = re.compile(r"__[A-Z][A-Z0-9_]*_API_KEY__")
# Detect common provider credentials even if pasted into an unrelated field.
KEY_LIKE = re.compile(
    r"\b(?:sk-[\w-]{12,}|AIza[\w-]{20,}|(?:ghp_|github_pat_|glpat-|gsk_|nvapi-|xox[baprs]-)[\w-]{12,}"
    r"|(?:AKIA|ASIA)[A-Z0-9]{16})\b|\beyJ[\w-]{8,}\.[\w-]{8,}\.[\w-]{8,}\b|-----BEGIN [A-Z ]*PRIVATE KEY-----"
)
#: Fields where the fixed local-provider sentinel stands in for a credential (fleet overlay [providers.auth].token).
LOCAL_SENTINEL_FIELDS = {"api_key", "token"}
CREDENTIAL_FIELDS = {"api_key", "token", "password", "secret", "authorization"}
OPAQUE_KEY = re.compile(r"\b(?:[0-9A-Fa-f]{40}|[0-9A-Fa-f]{64})\b")
HASH_FIELDS = {"generated_from", "manifest_version"}
WORKER_ENV = {"HIVE_ZODER_AGENT", "HIVE_ZODER_REVIEWER", "HIVE_CODEX_REVIEWER", "ZODER_TIMEOUT_S"}


def canonical_json(document: dict) -> bytes:
    return json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode(
        "utf-8"
    )


def digest(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def normalize_host(value: str) -> str:
    labels = value.strip().lower().removesuffix(".").split(".")
    if not all(HOST_LABEL.fullmatch(label) for label in labels):
        raise ValueError("Invalid manifest host")
    return labels[0]


def derive_key(master: bytes, host: str) -> bytes:
    """RFC 5869 extract with an empty salt, then expand one SHA-256 block."""
    if not master:
        raise ValueError("Manifest signing master is unavailable")
    prk = hmac.digest(bytes(32), master, "sha256")
    return hmac.digest(prk, b"route-manifest:" + normalize_host(host).encode("ascii") + b"\x01", "sha256")


def master_key() -> bytes:
    return os.environ.get(MASTER_ENV, "").encode("utf-8")


def known_hosts(host_overrides) -> set[str]:
    """Use the bus inventory plus the explicitly configured registry hosts."""
    names = fleet_inventory.hosts().keys() | host_overrides.keys()
    return {host for host in names if host != "default" and HOST_LABEL.fullmatch(host)}


def is_known_host(host: str, snapshot: Snapshot) -> bool:
    return host != "default" and (host in snapshot.variants or host in known_hosts(snapshot.variants))


def _endpoint(value: str) -> None:
    uri = urlsplit(value)
    if uri.scheme not in {"https", "http"} or not uri.hostname or uri.username is not None or uri.query or uri.fragment:
        raise ValueError("Invalid or credential-bearing endpoint")


def check_for_secrets(value, field: str = "") -> None:
    """Refuse credentials in both structured data and parsed Zoder settings."""
    if field in CREDENTIAL_FIELDS and (
        not isinstance(value, str)
        or (not KEY_ENV.fullmatch(value) and (field not in LOCAL_SENTINEL_FIELDS or value != "local-none"))
    ):
        raise ValueError("Credential field must reference an environment variable")
    if isinstance(value, dict):
        for name, item in value.items():
            check_for_secrets(item, name.lower())
    elif isinstance(value, list | tuple):
        for item in value:
            check_for_secrets(item, field)
    elif isinstance(value, str):
        if KEY_LIKE.search(value) or (field not in HASH_FIELDS and OPAQUE_KEY.search(value)):
            raise ValueError("Credential-like manifest value")
        if field in {"endpoint", "uri"} and value:
            _endpoint(value)


@dataclass(frozen=True)
class Snapshot:
    generated_from: str
    generation: str
    variants: dict
    _documents: dict = field(default_factory=dict, init=False, repr=False, compare=False)

    def body(self, host: str) -> dict:
        if host not in self.variants:
            return _body(self.generated_from, host, self.variants["default"])
        if host not in self._documents:
            self._documents[host] = _body(self.generated_from, host, self.variants[host])
        return self._documents[host].copy()


def _body(source: str, host: str, variant: dict) -> dict:
    document = {"schema_version": SCHEMA_VERSION, "generated_from": source, "host": host, **variant}
    return {**document, "manifest_version": digest(canonical_json(document))}


def _render_variant(
    reg,
    host: str,
    config: str,
    worker_env: dict,
    reviewers: list,
    caps: dict,
    endpoint_overlays: list,
    fleet: str | None = None,
) -> dict:
    # Every host gets the SAME zoder tables (operator 2026-11-25: "EVERY HOST SHOULD HAVE THE SAME CONFIGURATION. No
    # snowflakes"; "pure centralized tables on the bus, so that we can deploy to all hosts simultaneously"). The
    # registry's [host.*] role rows are no longer appended per host: they added legacy router.providers tables and a
    # zoder_reviewer agent to cerberus/tydeus only. They still feed the registry's own generated outputs (model bands,
    # legacy fragments); a host differs only by its endpoint class and signed host name.
    zoder = tomllib.loads(config)
    overlays = [f"/sections/zoder_toml/providers/models/custom/{name}/uri/hostname" for name in endpoint_overlays]
    # Only loopback/private engine hostname substitutions and declared caps
    # are initially supported. Route identities and order are always signed.
    overlays.extend(f"/sections/provider_slots/{name}" for name in caps)
    sections = {
        "zoder_toml": config,
        "worker_route": worker_env,
        "reviewer_routes": reviewers,
        "provider_slots": caps,
        "off_until": {
            "providers": dict(reg.provider_off_until),
            "models": {model.key: model.off_until for model in reg.models if model.off_until},
        },
    }
    if fleet:
        # the fleet overlay installed beside config.toml (fleet-ops config.fleet.toml), verbatim; 2026-11-24
        check_for_secrets(tomllib.loads(fleet))
        sections["zoder_fleet_toml"] = fleet
    check_for_secrets(zoder)
    check_for_secrets(sections)
    return {"sections": sections, "overlay_keys": sorted(overlays)}


def _render(reg, caps: dict, source: str) -> Snapshot:
    route = reg.route_manifest
    if route["provider_slots"] != provider_slots.SLOT_CONFIG.name:
        raise ValueError("Invalid provider slot reference")
    template = route["zoder_template"]
    endpoints = route["endpoints"]
    expected = set(ENDPOINT_MARKER.findall(template))
    if set(endpoints["default"]) != expected or any(set(entries) - expected for entries in endpoints.values()):
        raise ValueError("Endpoint classes must cover the template's providers")
    for entries in endpoints.values():
        for uri in entries.values():
            _endpoint(uri)
            check_for_secrets(uri)
    classes = route.get("host_classes", {})
    if any(not HOST_LABEL.fullmatch(host) or host == "default" for host in classes) or (
        set(classes.values()) - endpoints.keys()
    ):
        raise ValueError("Unknown host or endpoint class")
    endpoint_overlays = route["endpoint_hostname_overlays"]
    if not isinstance(endpoint_overlays, list) or set(endpoint_overlays) - expected:
        raise ValueError("Unknown endpoint hostname overlay")
    worker_env = route["worker_env"]
    ladder = route["ladder"]
    if set(worker_env) != WORKER_ENV or any(not isinstance(v, str) or not v for v in worker_env.values()):
        raise ValueError("Invalid worker route environment")
    if not isinstance(ladder, list) or not ladder or len(ladder) != len(set(ladder)):
        raise ValueError("Invalid worker ladder")
    configs = {}
    for name, entries in endpoints.items():
        merged = endpoints["default"] | entries
        configs[name] = ENDPOINT_MARKER.sub(
            lambda match, uris=merged: f"uri = {json.dumps(uris[match[1]], ensure_ascii=False)}",
            template,
        )
    zoder = tomllib.loads(configs["default"])
    providers = zoder["providers"]["models"]["custom"]
    ladder = [
        rung
        for rung in ladder
        if not reg.off_until(
            rung,
            (ref := zoder["agents"][rung]["model_provider"].removeprefix("custom.")),
            providers[ref]["model"],
        )
    ]
    worker_env = {**worker_env, "HIVE_ZODER_LADDER": ",".join(ladder)}
    for rung in ladder:
        ref = zoder["agents"][rung]["model_provider"].removeprefix("custom.")
        if not providers[ref]["model"]:
            raise ValueError("Worker ladder rung has no model")
    reviewers = [
        {**row, "model": providers[row["provider"]]["model"]}
        for row in route["reviewer"]
        if not reg.off_until(row["route"], row["provider"], providers[row["provider"]]["model"])
    ]
    if any(
        set(row) != {"route", "provider", "model", "family"}
        or not all(isinstance(value, str) and value for value in row.values())
        for row in reviewers
    ) or len({row["route"] for row in reviewers}) != len(reviewers):
        raise ValueError("Invalid reviewer routes")
    variants = {
        host: _render_variant(
            reg,
            host,
            configs[classes.get(host, "default")],
            worker_env,
            reviewers,
            caps,
            endpoint_overlays,
            fleet=route.get("zoder_fleet_template") or None,
        )
        for host in ("default", *sorted(reg.hosts.keys() | classes.keys()))
    }
    generation = digest(
        canonical_json({host: _body(source, host, variant)["manifest_version"] for host, variant in variants.items()})
    )
    return Snapshot(source, generation, variants)


@lru_cache(maxsize=8)
def _snapshot(registry_content: bytes, slot_content: bytes, active_stops: bytes = b"{}") -> Snapshot:
    try:
        registry = model_registry.load_registry(content=registry_content)
        return _render(registry, provider_slots.read_caps(slot_content), digest(registry_content))
    except (KeyError, TypeError, AttributeError, ValueError) as exc:
        # Parsing exceptions can contain portions of the source.
        raise model_registry.RegistryError("Invalid route manifest registry") from exc


def snapshot() -> Snapshot:
    registry_content = model_registry.DEFAULT_REGISTRY.read_bytes()
    try:
        active_stops = model_registry.load_registry(content=registry_content).active_off_until()
    except (KeyError, TypeError, AttributeError, ValueError) as exc:
        raise model_registry.RegistryError("Invalid route manifest registry") from exc
    return _snapshot(
        registry_content,
        provider_slots.SLOT_CONFIG.read_bytes(),
        canonical_json(active_stops),
    )


def reset_cache() -> None:
    """Clear process-local manifest and registry-stop snapshots."""
    _snapshot.cache_clear()
    model_registry.reset_off_until_cache()
