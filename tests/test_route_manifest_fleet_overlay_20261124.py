"""The route manifest publishes the fleet overlay (fleet-ops config.fleet.toml) beside config.toml (2026-11-24).

Live: a host applying the manifest's gemini_neon config.toml next to its old overlay (still mapping
google-gemini-argon -> custom.gemini_argon) fails zoder validation, so the two files must move together.
"""

import importlib.util
import re
from pathlib import Path

import pytest

from hive.core import model_registry, provider_slots, route_manifest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("sync_zoder_template", ROOT / "scripts" / "sync_zoder_template.py")
sync = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sync)

REGISTRY = model_registry.DEFAULT_REGISTRY.read_bytes()
SLOTS = provider_slots.SLOT_CONFIG.read_bytes()
FLEET_RE = re.compile(rb"(?ms)^zoder_fleet_template = '''\n.*?^'''\n")


def test_every_host_gets_the_fleet_overlay_verbatim():
    snap = route_manifest._snapshot(REGISTRY, SLOTS)
    fleet = model_registry.load_registry(content=REGISTRY).route_manifest["zoder_fleet_template"]
    for host in ("default", "hydra", "cerberus"):
        assert snap.body(host)["sections"]["zoder_fleet_toml"] == fleet


def test_a_registry_without_the_overlay_publishes_no_overlay_section():
    registry = FLEET_RE.sub(b"", REGISTRY, count=1)
    assert registry != REGISTRY
    snap = route_manifest._snapshot(registry, SLOTS)
    assert "zoder_fleet_toml" not in snap.body("default")["sections"]


def test_the_overlay_is_part_of_the_signed_version():
    with_fleet = route_manifest._snapshot(REGISTRY, SLOTS).body("default")["manifest_version"]
    without = route_manifest._snapshot(FLEET_RE.sub(b"", REGISTRY, count=1), SLOTS).body("default")["manifest_version"]
    assert with_fleet != without


def test_the_local_sentinel_token_is_accepted_and_a_real_token_is_refused():
    route_manifest.check_for_secrets({"providers": [{"auth": {"token": "local-none"}}]})
    route_manifest.check_for_secrets({"providers": [{"auth": {"token": "__MINIMAX_API_KEY__"}}]})
    with pytest.raises(ValueError):
        route_manifest.check_for_secrets({"providers": [{"auth": {"token": "plain-text-token"}}]})
    with pytest.raises(ValueError):
        route_manifest.check_for_secrets({"providers": [{"auth": {"password": "local-none"}}]})


def test_a_credential_pasted_into_the_overlay_rejects_the_whole_registry():
    registry = REGISTRY.replace(b'token = "local-none"', b'token = "sk-' + b"a" * 32 + b'"', 1)
    assert registry != REGISTRY
    with pytest.raises(model_registry.RegistryError):
        route_manifest._snapshot(registry, SLOTS)


def test_the_sync_inserts_then_replaces_the_overlay_idempotently():
    text = FLEET_RE.sub(b"", REGISTRY, count=1).decode()
    once = sync.render_fleet(text, "[acp]\nx = 1\n")
    assert "zoder_fleet_template = '''\n[acp]\nx = 1\n'''\n" in once
    assert sync.render_fleet(once, "[acp]\nx = 1\n") == once
    twice = sync.render_fleet(once, "[acp]\nx = 2\n")
    assert "x = 2" in twice and "x = 1" not in twice.split("zoder_fleet_template")[1].split("'''")[1]


def test_the_sync_refuses_an_overlay_it_cannot_embed():
    with pytest.raises(sync.SyncError):
        sync.render_fleet(REGISTRY.decode(), "a = '''x'''\n")


def test_the_sync_refuses_a_credential_before_writing_the_registry():
    overlay = '[[providers]]\nid = "x"\n[providers.auth]\ntoken = "plain-text-token"\n'
    with pytest.raises(sync.SyncError, match="fleet source"):
        sync.render_fleet(REGISTRY.decode(), overlay)
