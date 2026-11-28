"""The bus route-manifest template is generated from the fleet-ops zoder config."""

import importlib.util
import re
import sys
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "sync_zoder_template.py"
REGISTRY = ROOT / "hive" / "core" / "model-registry.toml"

spec = importlib.util.spec_from_file_location("sync_zoder_template", SCRIPT)
sync = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = sync
spec.loader.exec_module(sync)

SOURCE = """\
schema_version = 3
# a comment that must survive
[runtime_profiles.rp]
agentic = true

[providers.models.custom.local_a]
api_key = "__LOCAL_API_KEY__"
uri = "http://example.invalid:8006/v1"
model = "m-a"

[providers.models.custom.cloud_b]
api_key = "__CLOUD_API_KEY__"
uri = "https://api.example.invalid/v1"
model = "m-b"

[agents.coder]
runtime_profile = "rp"
model_provider = "custom.local_a"
[agents.coder.identity]
format = "openclaw"

[agents.cloud]
runtime_profile = "rp"
model_provider = "custom.cloud_b"
"""

REGISTRY_FIXTURE = """\
[route_manifest]
provider_slots = "provider-slots.toml"
endpoint_hostname_overlays = ["local_a"]
ladder = ["coder", "cloud"]
zoder_template = '''
schema_version = 1
'''

[route_manifest.worker_env]
HIVE_ZODER_AGENT = "coder"

[route_manifest.endpoints.default]
old = "https://old.invalid/v1"

[[route_manifest.reviewer]]
route = "r"
"""


def test_to_template_replaces_uris_with_markers_and_keeps_everything_else():
    template, endpoints = sync.to_template(SOURCE)
    assert endpoints == {"local_a": "http://example.invalid:8006/v1", "cloud_b": "https://api.example.invalid/v1"}
    assert 'uri = "@local_a@"' in template and 'uri = "@cloud_b@"' in template
    assert "# a comment that must survive" in template
    assert "__LOCAL_API_KEY__" in template and "example.invalid" not in template
    tomllib.loads(template)


def test_no_credential_value_or_address_reaches_the_template():
    template, _ = sync.to_template(SOURCE)
    assert not re.search(r"\d+\.\d+\.\d+\.\d+", template)
    assert "api_key = \"__" in template


def test_render_is_idempotent_and_validates():
    once = sync.render_registry(REGISTRY_FIXTURE, SOURCE)
    sync.validate(once)
    assert sync.render_registry(once, SOURCE) == once
    reg = tomllib.loads(once)
    assert set(reg["route_manifest"]["endpoints"]["default"]) == {"local_a", "cloud_b"}
    assert "[route_manifest.worker_env]" in once and "[[route_manifest.reviewer]]" in once


def test_check_mode_reports_a_table_level_diff(tmp_path, capsys):
    source = tmp_path / "config.toml"
    registry = tmp_path / "registry.toml"
    source.write_text(SOURCE)
    registry.write_text(REGISTRY_FIXTURE)
    assert sync.main(["--source", str(source), "--registry", str(registry)]) == 1
    assert "missing from registry: agents.cloud" in capsys.readouterr().out
    assert sync.main(["--source", str(source), "--registry", str(registry), "--write"]) == 0
    assert sync.main(["--source", str(source), "--registry", str(registry)]) == 0


def test_check_fails_when_a_table_is_added_or_removed(tmp_path, capsys):
    source = tmp_path / "config.toml"
    registry = tmp_path / "registry.toml"
    source.write_text(SOURCE)
    registry.write_text(REGISTRY_FIXTURE)
    sync.main(["--source", str(source), "--registry", str(registry), "--write"])
    source.write_text(SOURCE + '\n[agents.extra]\nruntime_profile = "rp"\nmodel_provider = "custom.cloud_b"\n')
    assert sync.main(["--source", str(source), "--registry", str(registry)]) == 1
    assert "agents.extra" in capsys.readouterr().out


def test_ladder_rung_missing_from_the_source_is_refused(tmp_path, capsys):
    source = tmp_path / "config.toml"
    registry = tmp_path / "registry.toml"
    source.write_text(SOURCE.replace("[agents.cloud]", "[agents.other]"))
    registry.write_text(REGISTRY_FIXTURE)
    assert sync.main(["--source", str(source), "--registry", str(registry), "--write"]) == 2
    assert "ladder rung" in capsys.readouterr().err
    assert registry.read_text() == REGISTRY_FIXTURE


def test_overlay_naming_a_missing_provider_is_refused(tmp_path):
    source = tmp_path / "config.toml"
    registry = tmp_path / "registry.toml"
    source.write_text(SOURCE.replace("custom.local_a", "custom.cloud_b").replace("[providers.models.custom.local_a]", "[providers.models.custom.zzz]"))
    registry.write_text(REGISTRY_FIXTURE)
    assert sync.main(["--source", str(source), "--registry", str(registry), "--write"]) == 2


def test_source_with_literal_delimiter_is_refused():
    with pytest.raises(sync.SyncError):
        sync.to_template(SOURCE + "\nnote = '''x'''\n")


def test_paths_matches_the_audit_rule():
    assert sync.paths({"a": {"b": 1}, "l": [{"k": 1}], "e": []}) == {"a", "a.b", "l", "l[]", "l[].k", "e"}


def test_committed_registry_template_is_internally_consistent():
    sync.validate(REGISTRY.read_text(encoding="utf-8"))


def test_uppercase_provider_name_is_refused():
    with pytest.raises(sync.SyncError, match="lowercase"):
        sync.to_template(SOURCE.replace("custom.local_a]", "custom.Local_a]"))
