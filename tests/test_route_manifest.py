import hashlib
import hmac
import os
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

from hive.core import model_registry, provider_slots, route_manifest
from hive.review_queue import family_of

FIXTURES = Path(__file__).with_name("fixtures") / "fleet_zoder_config"
FAKE_MASTER = "test-vector-master-not-a-secret"
VECTOR_KEY = "8ea7a531bdc9c4abaf65a71c53ad6d026429d74d86cd736efe30f29905b1046c"
VECTOR_MAC = "a0becf3b3df8610ec240c2f32c5587accef863dda3d153a95831bd3e8680f6c3"


def test_fixture_parity():
    """Compare parsed TOML so formatting and comments are ignored."""
    sections = route_manifest.snapshot().body("default")["sections"]
    original = tomllib.loads((FIXTURES / "config.toml").read_text())
    rendered = tomllib.loads(sections["zoder_toml"])
    assert rendered == original

    environment = dict(
        line.removeprefix("Environment=").split("=", 1)
        for line in (FIXTURES / "hive-worker-route.conf").read_text().splitlines()
        if line.startswith("Environment=")
    )
    assert sections["worker_route"] == environment
    for rung in environment["HIVE_ZODER_LADDER"].split(","):
        provider = original["agents"][rung]["model_provider"].removeprefix("custom.")
        assert (
            rendered["providers"]["models"]["custom"][provider]["model"]
            == (original["providers"]["models"]["custom"][provider]["model"])
        )

    routes = next(
        line
        for line in (FIXTURES / "hive-worker-reviewer-routes").read_text().splitlines()
        if line and not line.startswith("#")
    ).split(",")
    assert [f"{row['route']}={row['model']}" for row in sections["reviewer_routes"]] == routes
    assert all(row["family"] == family_of(row["model"]) for row in sections["reviewer_routes"])
    assert sections["provider_slots"] == provider_slots.DEFAULT_CAPS


def test_schema_and_host_variants():
    assert model_registry.load_registry().schema_version == 2
    snapshot = route_manifest.snapshot()
    assert snapshot is route_manifest.snapshot()
    default = snapshot.body("default")
    assert default["schema_version"] == 1
    assert default["generated_from"] == hashlib.sha256(model_registry.DEFAULT_REGISTRY.read_bytes()).hexdigest()
    assert "zoder_reviewer" not in tomllib.loads(default["sections"]["zoder_toml"])["agents"]
    distinct = {default["manifest_version"]}
    # 2026-11-25 (operator: no snowflakes): a registry host row no longer adds tables; every host's sections are the
    # default's, and only the signed host name (and so the version) differs.
    for host in ("tydeus", "cerberus"):
        document = snapshot.body(host)
        assert document["host"] == host
        distinct.add(document["manifest_version"])
        assert document["sections"] == default["sections"]
        assert "router" not in tomllib.loads(document["sections"]["zoder_toml"])
        assert tomllib.loads(document["sections"]["zoder_toml"])["schema_version"] == 3
        assert document["sections"]["worker_route"] == default["sections"]["worker_route"]
        assert document["sections"]["reviewer_routes"] == default["sections"]["reviewer_routes"]
        assert all(
            key.endswith("/hostname") or key.startswith("/sections/provider_slots/") for key in document["overlay_keys"]
        )
    assert len(distinct) == 3
    version = default.pop("manifest_version")
    assert hashlib.sha256(route_manifest.canonical_json(default)).hexdigest() == version
    assert route_manifest.canonical_json(dict(reversed(list(default.items())))) == route_manifest.canonical_json(
        default
    )
    assert route_manifest.canonical_json({"z": "é", "a": 1}) == '{"a":1,"z":"é"}'.encode()


def test_published_values_are_credential_free(monkeypatch):
    monkeypatch.setenv("HIVE_MANIFEST_MASTER_KEY", FAKE_MASTER)
    snapshot = route_manifest.snapshot()
    for host in snapshot.variants:
        document = snapshot.body(host)
        route_manifest.check_for_secrets(document)
        route_manifest.check_for_secrets(tomllib.loads(document["sections"]["zoder_toml"]))
        assert FAKE_MASTER.encode() not in route_manifest.canonical_json(document)
    for fake in (
        {"model": "sk-" + "x" * 24},
        {"api_key": "arbitrary-opaque-credential"},
        {"api_key": 1234},
        {"model": "a" * 64},
        {"uri": "https://example.test/v1?token=fake"},
    ):
        with pytest.raises(ValueError):
            route_manifest.check_for_secrets(fake)


def test_verify_only_vector():
    key = route_manifest.derive_key(FAKE_MASTER.encode(), " ExampleHost.example.test ")
    assert key.hex() == VECTOR_KEY
    assert hmac.digest(key, b'{"host":"examplehost"}', "sha256").hex() == VECTOR_MAC
    assert route_manifest.derive_key(FAKE_MASTER.encode(), "default") != key


def test_installer_script(monkeypatch):
    script = FIXTURES.parents[2] / "scripts" / "route-manifest-key"
    monkeypatch.delenv("HIVE_MANIFEST_MASTER_KEY", raising=False)
    monkeypatch.delenv("HIVE_FLEET_INVENTORY", raising=False)
    args = [sys.executable, str(script), " CERBERUS.example.test "]
    missing = subprocess.run(args, capture_output=True, check=False)
    assert missing.returncode and missing.stdout == b""
    result = subprocess.run(
        args, capture_output=True, check=True, env={**os.environ, "HIVE_MANIFEST_MASTER_KEY": FAKE_MASTER}
    )
    assert result.stdout == route_manifest.derive_key(FAKE_MASTER.encode(), "cerberus").hex().encode() + b"\n"
    assert result.stderr == b""
    unknown = subprocess.run(
        [sys.executable, str(script), "unknown"],
        capture_output=True,
        check=False,
        env={**os.environ, "HIVE_MANIFEST_MASTER_KEY": FAKE_MASTER},
    )
    assert unknown.returncode == 0 and unknown.stderr == b""
    assert unknown.stdout == route_manifest.derive_key(FAKE_MASTER.encode(), "unknown").hex().encode() + b"\n"


def test_host_class_and_provider_cap_changes():
    original = model_registry.DEFAULT_REGISTRY.read_bytes()
    caps = provider_slots.SLOT_CONFIG.read_bytes()
    content = (
        original
        + b"""
[route_manifest.host_classes]
examplehost = "alternate"

[route_manifest.endpoints.alternate]
coder = "http://engine.example.test/v1"
"""
    )
    snapshot = route_manifest._snapshot(content, caps)
    baseline = snapshot.body("default")["sections"]
    alternate = snapshot.body("examplehost")["sections"]
    default_providers = tomllib.loads(baseline["zoder_toml"])["providers"]["models"]["custom"]
    other_providers = tomllib.loads(alternate["zoder_toml"])["providers"]["models"]["custom"]
    assert other_providers == {
        **default_providers,
        "coder": {**default_providers["coder"], "uri": "http://engine.example.test/v1"},
    }
    assert alternate["worker_route"] == baseline["worker_route"]
    cap_changed = route_manifest._snapshot(content, caps.replace(b"minimax = 5", b"minimax = 6"))
    assert cap_changed.generation != snapshot.generation
    assert cap_changed.generated_from == snapshot.generated_from
    assert cap_changed.body("default")["sections"]["provider_slots"]["minimax"] == 6
