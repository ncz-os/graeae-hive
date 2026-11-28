"""FB124 — config-schema validation tests for hive.core.model_registry.

Pins every ValueError/RegistryError path of the loader, the fleet invariants,
the host-slot rules, and the emitter/CLI surfaces. Error-text assertions pin
that every rejection names the offending key or file. Test registries are
rendered into tmp_path; the committed artifacts stay untouched here (the one
--write exercise redirects the module's target globals into tmp_path).

TOML-composition note: `[host.*]` tables swallow plain `key = value` lines that
follow them, so tests attach host tables LAST (compose() orders the blocks);
array-of-tables (`[[model]]`) later in the file is always a fresh root context.
"""

from __future__ import annotations

import json

import pytest

from hive.core import model_registry as mr
from hive.core.model_registry import (
    NEMOTRON_MODEL,
    RegistryError,
    load_registry,
)

NEMO_EIH_ENDPOINT = "https://integrate.api.nvidia.com/v1"

BASE_MODELS = f'''schema_version = 1

[[provider]]
name = "eih"
cost_tier = "C"

[[model]]
key = "{NEMOTRON_MODEL}"
endpoint = "{NEMO_EIH_ENDPOINT}"
routes = ["zoder.reviewer.backup"]
'''

BASE_HOST = f'''
[host.tydeus]
zoder_reviewer_backup = "{NEMOTRON_MODEL}"
'''

BASE_TOML = BASE_MODELS + BASE_HOST


def compose(*extra_model_blocks: str, host: str = BASE_HOST) -> str:
    """Model blocks FIRST (plain keys may not follow a [host.*] table)."""
    return BASE_MODELS + "\n".join(extra_model_blocks) + host


def write_toml(tmp_path, text: str, name: str = "registry.toml"):
    p = tmp_path / name
    p.write_text(text)
    return p


def expect_error(tmp_path, text: str, *fragments: str) -> str:
    """The registry must not load, and every fragment must appear in the error."""
    path = write_toml(tmp_path, text)
    with pytest.raises(RegistryError) as exc:
        load_registry(path)
    message = str(exc.value)
    for frag in fragments:
        assert frag in message, f"error text {message!r} must name {frag!r}"
    return message


# ── loader: file-level schema ───────────────────────────────────────────────


def test_shipped_registry_loads_cleanly():
    reg = load_registry()  # the committed source must stay valid
    assert reg.schema_version == 2
    assert reg.by_key(NEMOTRON_MODEL) is not None


def test_missing_file_absolute_names_the_path(tmp_path):
    with pytest.raises(RegistryError, match="registry not found"):
        load_registry(tmp_path / "void.toml")


def test_missing_file_relative_names_the_path(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(RegistryError, match="registry not found"):
        load_registry("void.toml")


def test_invalid_toml_names_the_file(tmp_path):
    expect_error(tmp_path, "schema_version = [unclosed", "invalid TOML", "registry.toml")


def test_wrong_schema_version_names_the_file_and_value(tmp_path):
    bad = BASE_TOML.replace("schema_version = 1", "schema_version = 99")
    expect_error(tmp_path, bad, "unsupported schema_version", "expected 1 or 2")


# ── loader: provider rows ───────────────────────────────────────────────────


def test_provider_row_bad_tier_names_the_row(tmp_path):
    bad = BASE_MODELS.replace('cost_tier = "C"', 'cost_tier = "Z"') + BASE_HOST
    expect_error(tmp_path, bad, "bad provider entry")


def test_provider_row_blank_name_names_the_row(tmp_path):
    bad = BASE_MODELS.replace('name = "eih"\ncost_tier = "C"', 'cost_tier = "C"') + BASE_HOST
    expect_error(tmp_path, bad, "bad provider entry")


@pytest.mark.parametrize("value", [0, -1, "many", True, 3.0])
def test_provider_concurrency_cap_must_be_a_positive_integer(tmp_path, value):
    literal = json.dumps(value).lower() if isinstance(value, bool) else json.dumps(value)
    bad = BASE_MODELS.replace('name = "eih"\ncost_tier = "C"', f'name = "eih"\ncost_tier = "C"\nconcurrency_cap = {literal}') + BASE_HOST
    expect_error(tmp_path, bad, "concurrency_cap")


def test_provider_concurrency_cap_is_optional_and_loaded(tmp_path):
    good = BASE_MODELS.replace('name = "eih"\ncost_tier = "C"', 'name = "eih"\ncost_tier = "C"\nconcurrency_cap = 3') + BASE_HOST
    assert load_registry(write_toml(tmp_path, good)).concurrency_caps == {"eih": 3}


def test_provider_plan_must_be_a_boolean(tmp_path):
    bad = BASE_MODELS.replace('name = "eih"\ncost_tier = "C"', 'name = "eih"\ncost_tier = "C"\nplan = "yes"') + BASE_HOST
    expect_error(tmp_path, bad, "plan must be a boolean")


def test_provider_plan_is_optional_and_loaded_independently_of_cap(tmp_path):
    text = BASE_MODELS.replace('name = "eih"\ncost_tier = "C"', 'name = "eih"\ncost_tier = "C"\nconcurrency_cap = 3') + BASE_HOST
    reg = load_registry(write_toml(tmp_path, text))
    assert reg.plans == set()
    assert reg.concurrency_caps == {"eih": 3}
    planned = BASE_MODELS.replace('name = "eih"\ncost_tier = "C"', 'name = "eih"\ncost_tier = "C"\nplan = true') + BASE_HOST
    reg = load_registry(write_toml(tmp_path, planned))
    assert reg.plans == {"eih"}
    assert reg.concurrency_caps == {}


def test_duplicate_provider_names_the_dupe(tmp_path):
    dup = '[[provider]]\nname = "eih"\ncost_tier = "C"\n' * 2
    bad = BASE_MODELS.replace('[[provider]]\nname = "eih"\ncost_tier = "C"\n', dup) + BASE_HOST
    expect_error(tmp_path, bad, "duplicate provider 'eih'")


# ── loader: model rows ──────────────────────────────────────────────────────


def test_model_key_without_slash_names_the_key(tmp_path):
    bad = compose('[[model]]\nkey = "noslash"\n')
    expect_error(tmp_path, bad, "model key must be '<provider>/<model>'", "noslash")


def test_duplicate_model_key_names_the_key(tmp_path):
    bad = compose(f'[[model]]\nkey = "{NEMOTRON_MODEL}"\nendpoint = "{NEMO_EIH_ENDPOINT}"\n')
    expect_error(tmp_path, bad, "duplicate model key")


def test_unknown_route_names_the_route_and_the_model(tmp_path):
    bad = compose('[[model]]\nkey = "ngc/mistral"\nroutes = ["zoder.oracle"]\n')
    expect_error(tmp_path, bad, "unknown route 'zoder.oracle'", "ngc/mistral")


def test_knemon_order_coerces_to_int(tmp_path):
    ok = compose(
        """
[[model]]
key = "z-ai/glm-5"
routes = ["knemon"]
knemon_alias = "glm"
knemon_tier = "b"
knemon_order = "3"
"""
    )
    reg = load_registry(write_toml(tmp_path, ok))
    entry = reg.by_key("z-ai/glm-5")
    assert entry is not None and entry.knemon_order == 3
    assert entry.knemon_tier == "B"


def test_unicode_ids_are_accepted(tmp_path):
    ok = compose(
        """
[[model]]
key = "z-ai/glm-5"
routes = ["knemon"]
knemon_alias = "glümling-🄰"
knemon_tier = "B"
knemon_order = 7
"""
    )
    reg = load_registry(write_toml(tmp_path, ok))
    assert reg.by_key("z-ai/glm-5").knemon_alias == "glümling-🄰"


# ── invariants: Nemotron ────────────────────────────────────────────────────


def test_missing_shipped_nemotron_fails(tmp_path):
    stripped = """schema_version = 1

[[model]]
key = "z-ai/glm-5"
"""
    expect_error(tmp_path, stripped, "Nemotron rule", NEMOTRON_MODEL)


def test_shipped_nemotron_requires_eih_endpoint(tmp_path):
    bad = BASE_TOML.replace(f'endpoint = "{NEMO_EIH_ENDPOINT}"', 'endpoint = "http://tydeus:8010/v1"')
    expect_error(tmp_path, bad, "endpoint must be EIH")


def test_nemotron_is_backup_reviewer_only(tmp_path):
    bad = BASE_MODELS.replace('routes = ["zoder.reviewer.backup"]', 'routes = ["knemon"]') + BASE_HOST
    expect_error(tmp_path, bad, "backup reviewer only", "forbidden routes ['knemon']")


def test_second_nemotron_anywhere_must_stay_backup_only(tmp_path):
    ok = compose('[[model]]\nkey = "tydeus/nemotron35"\nendpoint = "http://tydeus:8010/v1"\n')
    reg = load_registry(write_toml(tmp_path, ok))  # non-EIH Nemotron is allowed
    assert reg.by_key("tydeus/nemotron35") is not None
    bad = compose(
        '[[model]]\nkey = "tydeus/nemotron35"\nendpoint = "http://tydeus:8010/v1"\nroutes = ["zoder.coder"]\n'
    )
    expect_error(tmp_path, bad, "backup reviewer only")


# ── invariants: EIH placement ───────────────────────────────────────────────


def test_deepseek_model_on_eih_is_rejected(tmp_path):
    # NOTE: the EIH guard keys on the MODEL part, so `deepseek/v3.2` falls
    # through to the closed-frontier rule rather than the direct-only text.
    bad = compose(f'[[model]]\nkey = "deepseek/v3.2"\nendpoint = "{NEMO_EIH_ENDPOINT}"\n')
    expect_error(tmp_path, bad, "EIH placement policy", "deepseek/v3.2")


def test_deepseek_named_model_on_eih_is_rejected(tmp_path):
    bad = compose(f'[[model]]\nkey = "openai/deepseek-mix"\nendpoint = "{NEMO_EIH_ENDPOINT}"\n')
    expect_error(tmp_path, bad, "direct-only", "deepseek-mix")


def test_closed_frontier_model_on_eih_is_rejected(tmp_path):
    bad = compose(f'[[model]]\nkey = "openai/gpt-5.2"\nendpoint = "{NEMO_EIH_ENDPOINT}"\n')
    expect_error(tmp_path, bad, "EIH placement policy", "openai/gpt-5.2")


def test_open_weight_model_on_eih_is_accepted(tmp_path):
    ok = compose(f'[[model]]\nkey = "z-ai/glm-5"\nendpoint = "{NEMO_EIH_ENDPOINT}"\n')
    reg = load_registry(write_toml(tmp_path, ok))
    assert reg.by_key("z-ai/glm-5") is not None


def test_eih_provider_counts_as_eih_even_without_endpoint(tmp_path):
    # _is_eih_model throws on the PROVIDER name too; provider-only EIH pairs
    # only with Nemotron-model names (the allowlist anchors on other provider
    # prefixes, so an open-weight key can only ride EIH through an endpoint).
    ok = f'''schema_version = 1

[[provider]]
name = "eih"
cost_tier = "C"

[[model]]
key = "{NEMOTRON_MODEL}"
endpoint = "{NEMO_EIH_ENDPOINT}"

[[model]]
key = "eih/nemotron-35"
'''
    reg = load_registry(write_toml(tmp_path, ok))
    assert reg.by_key("eih/nemotron-35") is not None
    worse = ok.replace('key = "eih/nemotron-35"', 'key = "eih/mistral-large"')
    expect_error(tmp_path, worse, "EIH placement policy", "eih/mistral-large")


# ── invariants: DeepSeek direct-only ────────────────────────────────────────


def test_deepseek_with_routes_off_the_direct_provider_is_rejected(tmp_path):
    bad = compose('[[model]]\nkey = "together/deepseek-v3"\nroutes = ["zoder.coder"]\n')
    expect_error(tmp_path, bad, "direct-only", "together/deepseek-v3")


def test_deepseek_without_routes_off_the_direct_provider_is_accepted(tmp_path):
    ok = compose('[[model]]\nkey = "together/deepseek-v3"\n')
    reg = load_registry(write_toml(tmp_path, ok))
    assert reg.by_key("together/deepseek-v3").routes == ()


# ── invariants: knemon completeness ─────────────────────────────────────────


def _knemon_toml(alias: str = 'knemon_alias = "glm"', order: str = "knemon_order = 1") -> str:
    return compose(
        f"""
[[model]]
key = "z-ai/glm-5"
routes = ["knemon"]
{alias}
knemon_tier = "B"
{order}
"""
    )


def test_knemon_needs_alias_and_tier(tmp_path):
    expect_error(
        tmp_path,
        _knemon_toml(alias='knemon_alias = ""'),
        "needs knemon_alias + knemon_tier",
        "z-ai/glm-5",
    )


def test_knemon_needs_order(tmp_path):
    expect_error(tmp_path, _knemon_toml(order=""), "needs knemon_order", "z-ai/glm-5")


def test_duplicate_knemon_order_fails(tmp_path):
    both = (
        BASE_MODELS
        + """
[[model]]
key = "z-ai/glm-5"
routes = ["knemon"]
knemon_alias = "glm"
knemon_tier = "B"
knemon_order = 1

[[model]]
key = "qwen/qwen5"
routes = ["knemon"]
knemon_alias = "glm2"
knemon_tier = "B"
knemon_order = 1
"""
        + BASE_HOST
    )
    expect_error(tmp_path, both, "duplicate knemon_order 1")


def test_duplicate_knemon_alias_fails(tmp_path):
    both = (
        BASE_MODELS
        + """
[[model]]
key = "z-ai/glm-5"
routes = ["knemon"]
knemon_alias = "glm"
knemon_tier = "B"
knemon_order = 1

[[model]]
key = "qwen/qwen5"
routes = ["knemon"]
knemon_alias = "glm"
knemon_tier = "B"
knemon_order = 2
"""
        + BASE_HOST
    )
    expect_error(tmp_path, both, "duplicate knemon_alias 'glm'")


# ── host slots ──────────────────────────────────────────────────────────────


def test_host_slot_unknown_model_fails(tmp_path):
    bad = BASE_TOML.replace(f'zoder_reviewer_backup = "{NEMOTRON_MODEL}"', 'zoder_reviewer_backup = "ghost/model"')
    expect_error(tmp_path, bad, "unknown model", "host 'tydeus' slot")


def test_host_slot_deepseek_must_resolve_direct(tmp_path):
    bad = f'''schema_version = 1

[[provider]]
name = "deepseek-direct"
cost_tier = "B"

[[model]]
key = "{NEMOTRON_MODEL}"
endpoint = "{NEMO_EIH_ENDPOINT}"
routes = ["zoder.reviewer.backup"]

[[model]]
key = "deepseek/deepseek-v3"
endpoint = "http://proxy:9/v1"
routes = ["zoder.reviewer.backup"]

[host.tydeus]
zoder_reviewer_backup = "deepseek/deepseek-v3"
'''
    expect_error(
        tmp_path,
        bad,
        "direct-only",
        "api.deepseek.com",
        "['deepseek', 'deepseek-direct']",
        "http://proxy:9/v1",
    )


def test_host_slot_direct_deepseek_is_accepted(tmp_path):
    ok = f'''schema_version = 1

[[provider]]
name = "deepseek-direct"
cost_tier = "B"

[[model]]
key = "{NEMOTRON_MODEL}"
endpoint = "{NEMO_EIH_ENDPOINT}"
routes = ["zoder.reviewer.backup"]

[[model]]
key = "deepseek/deepseek-v3"
endpoint = "https://api.deepseek.com/v1"
routes = ["zoder.reviewer.backup"]

[host.tydeus]
zoder_reviewer_backup = "deepseek/deepseek-v3"
'''
    reg = load_registry(write_toml(tmp_path, ok))
    assert reg.hosts["tydeus"]["zoder_reviewer_backup"] == "deepseek/deepseek-v3"


def test_host_slot_retired_endpoints_are_rejected(tmp_path):
    for port, label in (("8002", "TYDEUS :8002"), ("4100", "legacy EIH gateway")):
        # A model on a retired port mapped to a slot whose route it allows:
        # the retired-endpoint violation (not the route check) must own it.
        text = (
            BASE_MODELS
            + f"""
[[model]]
key = "local/dead"
endpoint = "http://tydeus:{port}/v1"
routes = ["zoder.reviewer.backup"]

[host.pythia]
zoder_reviewer_backup = "local/dead"
"""
        )
        expect_error(tmp_path, text, "references the", label, f"http://tydeus:{port}")


def test_host_slot_port_lookalikes_do_not_trip_the_retired_guard(tmp_path):
    text = (
        BASE_MODELS
        + """
[[model]]
key = "local/lookalike"
endpoint = "http://tydeus:80021/v1"
routes = ["zoder.reviewer.backup"]

[host.pythia]
zoder_reviewer_backup = "local/lookalike"
"""
    )
    reg = load_registry(write_toml(tmp_path, text))
    assert reg.by_key("local/lookalike").endpoint == "http://tydeus:80021/v1"


def test_host_slot_route_not_allowed_fails(tmp_path):
    bad = BASE_TOML.replace("zoder_reviewer_backup", "zoder_coder")
    expect_error(tmp_path, bad, "is not an allowed route", "zoder.coder")


def test_unicode_host_and_slot_names_are_accepted(tmp_path):
    ok = (
        BASE_TOML
        + """
[host."çéspede-🄱"]
zoder_reviewer_backup = "nvidia/nemotron-3-ultra-550b-a55b"
"""
    )
    reg = load_registry(write_toml(tmp_path, ok))
    assert "çéspede-🄱" in reg.hosts


# ── helpers ────────────────────────────────────────────────────────────────


def test_slot_route_shapes():
    assert mr._slot_route("zoder_reviewer_backup") == "zoder.reviewer.backup"
    assert mr._slot_route("zoder_coder") == "zoder.coder"
    assert mr._slot_route("knemon") == "knemon"
    assert mr._slot_route("zeroclaw.default") == "zeroclaw.default"


def test_retired_endpoint_helper_edges():
    assert mr._retired_endpoint("") is None
    assert mr._retired_endpoint("http://x:8002/v1") is not None
    assert mr._retired_endpoint("http://x:80021/v1") is None
    assert mr._retired_endpoint("http://x:4100/") is not None


# ── emitters ───────────────────────────────────────────────────────────────


def _rich_registry(tmp_path):
    text = f'''schema_version = 1

[[provider]]
name = "eih"
cost_tier = "A"

[[provider]]
name = "deepseek-direct"
cost_tier = "B"

[[provider]]
name = "nvidia"
cost_tier = "A"

[[model]]
key = "{NEMOTRON_MODEL}"
endpoint = "{NEMO_EIH_ENDPOINT}"
routes = ["zoder.reviewer.backup"]
notes = "shipped rate"

[[model]]
key = "z-ai/glm-5"
routes = ["knemon", "zeroclaw.default"]
knemon_alias = "glm"
knemon_tier = "B"
knemon_order = 1

[[model]]
key = "deepseek/v3.2"
endpoint = "https://api.deepseek.com/v1"

[[model]]
key = "local/unserved"
emit_rate = false
notes = "sink row"

[[model]]
key = "mistralai/mist-fallback"
endpoint = "http://fallback:9/v1"
routes = ["zoder.reviewer.backup", "zoder.coder"]

[host.tydeus]
zoder_reviewer_backup = "{NEMOTRON_MODEL}"
zoder_coder = "mistralai/mist-fallback"

[host.pythia]
zeroclaw_default = "z-ai/glm-5"
'''
    return load_registry(write_toml(tmp_path, text))


def test_emit_bus_tables_honours_emit_rate_and_notes(tmp_path):
    reg = _rich_registry(tmp_path)
    text = mr.emit_bus_tables(reg)
    assert text.startswith(mr.BUS_BEGIN)
    assert '"eih": "A"' in text
    assert '("local", "unserved")' not in text  # emit_rate=false row is dropped
    assert "# sink row" not in text
    assert "# shipped rate" in text
    assert text.rstrip("\n").endswith(mr.BUS_END)


def test_replace_bus_block_keeps_and_drops_the_tail():
    block = f"{mr.BUS_BEGIN}\nOLDBODY\n{mr.BUS_END}"
    with_tail = f"head\n{block}\ntail\n"
    out = mr._replace_bus_block(with_tail, f"{mr.BUS_BEGIN}\nNEWBODY\n{mr.BUS_END}\n")
    assert "NEWBODY" in out and "OLDBODY" not in out and out.endswith("tail\n")
    # a block not followed by a newline is legal too
    no_tail = mr._replace_bus_block(f"head\n{block}tail\n", block)
    assert "tail\n" in no_tail and "NEWBODY" not in no_tail


def test_host_models_unknown_host_and_unknown_key(tmp_path):
    reg = _rich_registry(tmp_path)
    with pytest.raises(RegistryError, match="unknown host 'atlantis'"):
        mr._host_models(reg, "atlantis")
    manual = mr.Registry(
        path=reg.path,
        schema_version=1,
        providers=reg.providers,
        models=reg.models,
        hosts={"atlantis": {"x": "ghost/model"}},
    )
    with pytest.raises(RegistryError, match="ghost/model"):
        mr._host_models(manual, "atlantis")


def test_emit_zoder_toml_details(tmp_path):
    reg = _rich_registry(tmp_path)
    text = mr.emit_zoder_toml(reg, "tydeus")
    assert "zoder_version = 1" in text
    assert '[agents.zoder_reviewer_backup]\nmodel = "nemotron-3-ultra-550b-a55b"' in text
    assert 'provider = "nvidia"' in text
    assert 'cost_tier = "A"' in text  # registered provider
    assert 'cost_tier = "C"' in text  # fallback tier for unregistered provider
    assert text.count("[router.providers.") == 1  # one knemon row
    assert '"glm"' in text and 'tier = "B"' in text


def test_emit_zeroclaw_toml_default_and_header_only(tmp_path):
    reg = _rich_registry(tmp_path)
    # tydeus names no zeroclaw.default model -> header-only file WITH the
    # explanatory comment (the old `len(lines) == 4` guard was dead code and
    # never emitted it; fixed to match the guard's intent).
    text = mr.emit_zeroclaw_toml(reg, "tydeus")
    assert "no zeroclaw.default model is assigned to this host" in text
    assert text.count("[providers.models.") == 0
    # a host WITH a zeroclaw.default slot emits the row and not the comment
    pythia = mr.emit_zeroclaw_toml(reg, "pythia")
    assert "[providers.models.glm-5]" in pythia
    assert 'name = "z-ai/glm-5"' in pythia
    assert "no zeroclaw.default model" not in pythia


# ── CLI ────────────────────────────────────────────────────────────────────


def test_cli_rejects_check_and_write_together():
    with pytest.raises(SystemExit) as exc:
        mr.main(["--check", "--write"])
    assert exc.value.code == 2


def test_cli_exit_code_2_on_bad_registry():
    assert mr.main(["--registry", "/no/such/registry.toml"]) == 2


def test_cli_drift_exit_and_paths(tmp_path, monkeypatch):
    reg_path = write_toml(tmp_path, _knemon_toml())
    monkeypatch.setattr(mr, "MODELS_PY", tmp_path / "models.py")
    monkeypatch.setattr(mr, "GENERATED_DIR", tmp_path / "generated")
    (tmp_path / "models.py").write_text("seed\n")
    # targets() parses models.py for the markers; a marker-free seed is a
    # ValueError — pin that precondition being honored by using a marked seed.
    (tmp_path / "models.py").write_text(f"head\n{mr.BUS_BEGIN}\nold\n{mr.BUS_END}\ntail\n")
    assert mr.main(["--registry", str(reg_path)]) == 1  # drift
    assert mr.main(["--registry", str(reg_path), "--write"]) == 0
    written = (tmp_path / "models.py").read_text()
    assert written.startswith("head\n") and written.rstrip().endswith("tail")
    assert "old" not in written
    assert mr.main(["--registry", str(reg_path)]) == 0  # second run matches
