"""The doctor's chain and the review roster come from the fleet zoder config.

Operator rule 2026-11-01: the reviewer roster and the doctor's model chain are
built from the fleet zoder config (``gitops/fleet/zoder-config/`` -- the
``[[providers]]`` table, the ``hive-worker-reviewer-routes`` table and the role
table), NOT from hand-coded copies. Three things followed from that and each one
is pinned here:

1. **A loader.** ``hive.core.fleet_zoder`` reads a checkout / installed copy
   (``HIVE_ZODER_FLEET_CONFIG``, defaulting to ``~/.zoder/config.fleet.toml``
   then the repo-relative copy). It fails CLOSED: a missing config, a provider
   with no role row, no reviewer route, no Muse role or an unknown family all
   give ``None`` plus a logged reason, never a guessed row.
2. **The roster is a generated artifact.** ``hive/core/reviewer-roster.json`` is
   written from the loader and a consistency test fails the build when the two
   drift. The commit pins what the fleet config produced on 2026-11-01, so the
   repo's roster is still the data the queue ships with.
3. **The doctor's chain.** ``<local> -> <free> -> <paid>``, with the quota
   guards (``minimax-quota``, ``deepseek-window``), the slot reserve (one slot
   free across the aggregate pool), the Muse STANDARD tier as the only Muse rung
   and the contributor tier reachable only through the review queue for an
   operator-approved repo. Rungs name the ENV VAR a key lives in; no key value is
   ever written into a rung or into the doctor env.

The regression tests are the ones in the "regression" sections: they fail on the
base (no loader, hand-coded rungs) and pass with the loader wired in.
"""

from __future__ import annotations

import json
import os
import re
import tomllib
from pathlib import Path

import pytest

import hive.core.fleet_zoder as fz
from hive.review_queue import APPROVED_REPOS, load_roster
from hive.workers import doctor_models

ROOT = Path(__file__).resolve().parent
REPO_COPY = ROOT / "gitops" / "fleet" / "zoder-config" / "config.fleet.toml"
ROSTER = ROOT / "hive" / "core" / "reviewer-roster.json"

#: The fleet role table (``[[roles]]``), the schema agreed with the fleet-ops
#: job ``fo-zoder-config-modes`` (see docs/DOCTOR_MODELS.md).
FLEET_CONFIG = """
[[providers]]
id = "tydeus-coder"
engine_provider_ref = "custom.coder"
base_url = "http://192.0.2.73:8006/v1"
kind = "openai-chat"
auth = { type = "bearer", token = "local-none" }
paid = false
billing = "free"
serves = ["qwen38"]

[[providers]]
id = "cerberus-reviewer"
engine_provider_ref = "custom.reviewer"
base_url = "http://192.0.2.96:8080/v1"
kind = "openai-chat"
auth = { type = "bearer", token = "local-none" }
paid = false
billing = "free"
serves = ["cerberus-reviewer"]

[[providers]]
id = "minimax-m3"
engine_provider_ref = "custom.minimax"
base_url = "https://api.minimax.io/v1"
kind = "openai-chat"
auth = { type = "bearer", token = "local-none" }
paid = false
billing = "free"
serves = ["MiniMax-M3"]

[[providers]]
id = "deepseek-direct"
engine_provider_ref = "custom.deepseek"
base_url = "https://api.deepseek.com/v1"
kind = "openai-chat"
auth = { type = "bearer", token = "local-none" }
paid = true
billing = "metered"
serves = ["deepseek-flash"]

[[providers]]
id = "muse-contrib"
engine_provider_ref = "custom.muse_contrib"
base_url = "https://api.meta.invalid/v1"
kind = "openai-chat"
auth = { type = "bearer", token = "local-none" }
paid = true
billing = "metered"
serves = ["muse-spark-1.3-contributor"]

# The fleet worker's reviewer routes, highest first: every candidate the review
# queue may dispatch to, with the family-disjointness order it is tried in.
[[reviewer_routes]]
id = "tydeus-qwen38"
provider = "tydeus-coder"
mode = "local"
combo = "local"
roles = ["tydeus-qwen38"]

[[reviewer_routes]]
id = "cerberus-reviewer"
provider = "cerberus-reviewer"
mode = "local"
combo = "local"
roles = ["cerberus-reviewer", "cerberus-narrator"]

[[reviewer_routes]]
id = "minimax-m3"
provider = "minimax-m3"
mode = "free"
combo = "provider"
roles = ["minimax"]

[[reviewer_routes]]
id = "deepseek-flash"
provider = "deepseek-direct"
mode = "paid"
combo = "provider"
roles = ["deepseek"]

[[reviewer_routes]]
id = "muse-spark-1.3-contributor"
provider = "muse-contrib"
mode = "paid"
combo = "provider"
roles = ["muse"]
contributor_tier = ["graeae-hive", "fleet-ops", "tokenomics", "ncz-screensavers", "zoder"]

# The role table (fleet-ops job fo-zoder-config-modes): one row per role id.
[[roles]]
id = "tydeus-qwen38"
provider = "tydeus-coder"
provider_id = "tydeus-coder"
model_id = "qwen38"
family = "alibaba"
location = "local"
host = "tydeus"
port = 8006
server = "vllm"
concurrency = 4
cost_class = "A"

[[roles]]
id = "cerberus-reviewer"
provider = "cerberus-reviewer"
provider_id = "local"
model_id = "gpt-oss-20b"
family = "openai"
location = "local"
host = "cerberus"
port = 8080
server = "llama-server"
concurrency = 8
cost_class = "A"
review = "primary"

[[roles]]
id = "cerberus-narrator"
provider = "cerberus-reviewer"
provider_id = "local"
model_id = "gpt-oss-20b"
family = "openai"
location = "local"
host = "cerberus"
port = 8080
server = "llama-server"
concurrency = 8
cost_class = "A"

[[roles]]
id = "minimax"
provider = "minimax-m3"
provider_id = "minimax"
model_id = "MiniMax-M3"
family = "minimax"
location = "provider"
concurrency = 2
cost_class = "B"
quota_guard = "minimax-quota"

[[roles]]
id = "deepseek"
provider = "deepseek-direct"
provider_id = "deepseek"
model_id = "deepseek-flash"
family = "deepseek"
location = "provider"
concurrency = 2
cost_class = "B"
quota_guard = "deepseek-window"

[[roles]]
id = "muse"
provider = "muse-contrib"
provider_id = "meta"
model_id = "muse-spark-1.3-contributor"
family = "meta"
location = "provider"
concurrency = 2
cost_class = "B"
tier = "standard"
"""


@pytest.fixture
def fleet(tmp_path, monkeypatch):
    """A fleet zoder-config checkout, named by the loader's env var."""
    path = tmp_path / "config.fleet.toml"
    path.write_text(FLEET_CONFIG)
    monkeypatch.setenv(fz.FLEET_CONFIG_ENV, str(path))
    # The default path is the operator's real ~/.zoder/config.fleet.toml: a
    # test must never read it.
    monkeypatch.delenv(fz.INSTALLED_CONFIG_ENV, raising=False)
    monkeypatch.delenv(doctor_models.CHAIN_ENV, raising=False)
    return path


def _doc(text: str = FLEET_CONFIG) -> dict:
    return tomllib.loads(text)


# ── 1. the loader ──────────────────────────────────────────────────────────


def test_loader_reads_providers_and_the_role_table(fleet):
    cfg = fz.load_fleet_config(env={fz.FLEET_CONFIG_ENV: str(fleet)})
    assert cfg is not None
    assert cfg.path == str(fleet)
    assert {p["id"] for p in cfg.providers} >= {"tydeus-coder", "cerberus-reviewer", "minimax-m3", "deepseek-direct"}
    # The role table is the one source of a route's model/family/placement.
    assert fz.role(cfg, "cerberus-reviewer")["model_id"] == "gpt-oss-20b"
    assert fz.role(cfg, "cerberus-narrator")["model_id"] == "gpt-oss-20b"
    assert fz.role(cfg, "minimax")["quota_guard"] == "minimax-quota"


def test_the_path_defaults_to_the_installed_copy_then_the_repo_copy(tmp_path, monkeypatch):
    """No env var: ~/.zoder/config.fleet.toml first, then the repo-relative copy."""
    installed = tmp_path / "installed.toml"
    installed.write_text(FLEET_CONFIG)
    monkeypatch.setenv("HOME", str(tmp_path))
    (tmp_path / ".zoder").mkdir()
    (tmp_path / ".zoder" / "config.fleet.toml").write_text(FLEET_CONFIG)
    monkeypatch.setattr(fz, "REPO_COPY", tmp_path / "missing.toml")
    found = fz.default_config_path(env={}, home=tmp_path)
    assert found == str(tmp_path / ".zoder" / "config.fleet.toml")
    # Without the installed copy the repo-relative copy is the second choice.
    (tmp_path / ".zoder" / "config.fleet.toml").unlink()
    repo_copy = tmp_path / "repo-copy.toml"
    repo_copy.write_text(FLEET_CONFIG)
    monkeypatch.setattr(fz, "REPO_COPY", repo_copy)
    assert fz.default_config_path(env={}, home=tmp_path) == str(repo_copy)
    # Neither: no path at all (never a guess).
    repo_copy.unlink()
    assert fz.default_config_path(env={}, home=tmp_path) == ""


def test_the_path_expands_a_tilde_without_a_slash(tmp_path, monkeypatch):
    """``~user/...`` must expand, not collapse to the home dir itself.

    Only the literal "~/" form used to be stripped; any other tilde path fell
    through to ``root``, so the installed config was missed and the repo copy
    won -- the opposite of the documented precedence.
    """
    (tmp_path / ".zoder").mkdir()
    (tmp_path / ".zoder" / "config.fleet.toml").write_text(FLEET_CONFIG)
    monkeypatch.setattr(fz, "REPO_COPY", tmp_path / "missing.toml")
    assert fz.default_config_path(
        env={"HIVE_ZODER_INSTALLED_CONFIG": "~/.zoder/config.fleet.toml"}, home=tmp_path
    ) == str(tmp_path / ".zoder" / "config.fleet.toml")
    assert fz.default_config_path(
        env={"HIVE_ZODER_INSTALLED_CONFIG": "~.zoder/config.fleet.toml"}, home=tmp_path
    ) == str(tmp_path / ".zoder" / "config.fleet.toml")


def test_loader_fails_closed_when_the_file_is_missing(tmp_path, caplog):
    missing = tmp_path / "nope.toml"
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.load_fleet_config(env={fz.FLEET_CONFIG_ENV: str(missing)}) is None
    assert any("fleet zoder config" in r.getMessage() for r in caplog.records)


def test_loader_fails_closed_on_an_unparsable_file(tmp_path, caplog):
    bad = tmp_path / "bad.toml"
    bad.write_text("[[providers]\nid = ")
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.load_fleet_config(env={fz.FLEET_CONFIG_ENV: str(bad)}) is None


def test_a_reviewer_route_whose_provider_has_no_role_row_fails_closed(tmp_path, caplog):
    """The role table is required: a route without a row must refuse the whole
    load, never fall back to a guessed model/family."""
    broken = _doc().copy()
    broken["roles"] = [row for row in broken["roles"] if row["id"] != "minimax"]
    path = tmp_path / "broken.toml"
    path.write_text(_toml_without_roles(broken["roles"]))
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.load_fleet_config(env={fz.FLEET_CONFIG_ENV: str(path)}) is None
    assert any("minimax" in r.getMessage() for r in caplog.records)


def test_a_no_role_table_fails_closed(tmp_path, caplog):
    """A fleet config that predates the role table is not loadable."""
    text = FLEET_CONFIG.split("# The role table", 1)[0]
    path = tmp_path / "old.toml"
    path.write_text(text)
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.load_fleet_config(env={fz.FLEET_CONFIG_ENV: str(path)}) is None
    assert any("role" in r.getMessage().lower() for r in caplog.records)


def test_a_route_naming_an_unknown_provider_fails_closed(tmp_path, caplog):
    text = FLEET_CONFIG.replace('provider = "minimax-m3"', 'provider = "minimax-missing"')
    path = tmp_path / "broken.toml"
    path.write_text(text)
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.load_fleet_config(env={fz.FLEET_CONFIG_ENV: str(path)}) is None


def test_a_role_with_an_unknown_family_fails_closed(tmp_path, caplog):
    text = FLEET_CONFIG.replace('family = "alibaba"', 'family = "quantum"')
    path = tmp_path / "broken.toml"
    path.write_text(text)
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.load_fleet_config(env={fz.FLEET_CONFIG_ENV: str(path)}) is None


def test_entrypoint_returns_nothing_when_the_config_cannot_be_loaded(monkeypatch, caplog):
    monkeypatch.setenv(fz.FLEET_CONFIG_ENV, "/nonexistent/config.fleet.toml")
    with caplog.at_level("WARNING"):
        assert fz.fleet_roster(env={fz.FLEET_CONFIG_ENV: "/nonexistent/config.fleet.toml"}) is None
        assert fz.fleet_rungs(env={fz.FLEET_CONFIG_ENV: "/nonexistent/config.fleet.toml"}) is None


def _toml_without_roles(roles: list[dict]) -> str:
    """FLEET_CONFIG with the ``[[roles]]`` section replaced (keeps the schema)."""
    head = FLEET_CONFIG.split("# The role table", 1)[0]
    out = [head]
    for row in roles:
        out.append("[[roles]]")
        for key, value in row.items():
            out.append(f"{key} = {json.dumps(value)}")
        out.append("")
    return "\n".join(out)


# ── 2. the roster is a generated artifact ──────────────────────────────────


def test_the_roster_is_generated_by_the_loader_and_never_hand_edited(fleet):
    """CI drift check: the roster file is a generated artifact of the loader.

    The committed ``reviewer-roster.json`` is generated from the fleet-ops
    zoder config (10 routes across every local and provider model); that file
    is not in this repo, so the committed copy is pinned by
    ``test_review_queue_20261031.py`` instead. What is checked here is the
    generator itself: a config rendered twice is byte-identical, and the
    rendered rows are exactly the loader's routes -- so re-running the
    generator against the fleet cannot silently drop or reorder a route.
    """
    generated = fz.render_roster(_doc())
    again = fz.render_roster(_doc())
    assert json.dumps(generated, sort_keys=True) == json.dumps(again, sort_keys=True)
    assert [route["id"] for route in generated["routes"]] == [
        "tydeus-qwen38",
        "cerberus-reviewer",
        "minimax-m3",
        "deepseek-flash",
        "muse-spark-1.3-contributor",
    ]
    committed = json.loads(ROSTER.read_text())
    # Every rendered route keeps the row shape the queue reads from the file.
    for route in generated["routes"]:
        assert set(route) >= {"id", "provider_id", "model_id", "family", "location", "flags"}
    # The committed roster must contain every route the generator emits: a
    # route dropped from the file is the drift that silently narrows the pool.
    committed_ids = {route["id"] for route in committed["routes"]}
    assert {route["id"] for route in generated["routes"]} <= committed_ids


def test_the_render_is_stable_and_orders_routes_the_same_way(fleet):
    cfg = fz.load_fleet_config(env={fz.FLEET_CONFIG_ENV: str(fleet)})
    assert cfg is not None
    first = [route["id"] for route in fz.roster_routes(cfg)]
    second = [route["id"] for route in fz.roster_routes(cfg)]
    assert first == second
    assert first == [
        "tydeus-qwen38",
        "cerberus-reviewer",
        "minimax-m3",
        "deepseek-flash",
        "muse-spark-1.3-contributor",
    ]
    assert json.dumps(fz.render_roster(_doc()), sort_keys=True) == json.dumps(fz.render_roster(_doc()), sort_keys=True)


def test_the_committed_roster_keeps_the_fleet_rules():
    """The generated rows keep what the queue depends on: local routes carry
    host+port and no address, MiMo is absent, contributor tiers name only the
    operator-approved repos, and every family matches the family table."""
    from hive.review_queue import family_of

    for route in load_roster():
        assert route["family"] == family_of(route["model_id"]), route["id"]
        if route["location"] == "local":
            assert not route.get("base_url"), route["id"]
            assert route.get("host") and isinstance(route.get("port"), int), route["id"]
        assert not route["model_id"].lower().startswith("mimo"), route["id"]
        tier = route["flags"].get("contributor_tier")
        if tier is not None:
            assert set(tier["repos"]) <= set(APPROVED_REPOS), route["id"]


# ── 3. the doctor chain from the fleet config ──────────────────────────────


def _rungs(fleet, **kwargs):
    config = tomllib.loads(fleet.read_text())
    rungs = fz.doctor_rungs(config, **kwargs)
    assert rungs, "the fixture declares a local, a free and a paid rung"
    return rungs


def test_the_chain_order_is_local_then_free_then_paid(fleet):
    """Operator 2026-11-01: local -> free -> paid, never a paid rung first."""
    rungs = _rungs(fleet)
    order = [(rung.mode, rung.cost_class) for rung in rungs]
    assert order == [("local", "A"), ("local", "A"), ("free", "B"), ("paid", "B"), ("paid", "B")]
    assert [rung.id for rung in rungs] == [
        "tydeus-qwen38",
        "cerberus-reviewer",
        "minimax-m3",
        "deepseek-flash",
        "muse-spark-1.3-contributor",
    ]
    # A local rung carries no key env at all: it is an unauthenticated server.
    assert rungs[0].api_key_env is None
    assert rungs[1].api_key_env is None


def test_the_case_insensitive_mode_order_is_enforced():
    """A config that puts a paid route first is reordered, not trusted."""
    document = _doc()
    document["reviewer_routes"] = list(reversed(document["reviewer_routes"]))
    rungs = fz.doctor_rungs(document)
    modes = [rung.mode for rung in rungs]
    assert modes == sorted(modes, key=lambda m: (fz.DOCTOR_MODES.index(m), 0))


def test_the_quota_guards_come_from_the_role_table(fleet):
    document = tomllib.loads(fleet.read_text())
    guards = {row["id"]: row.get("quota_guard") for row in document["roles"]}
    assert guards["minimax"] == "minimax-quota"
    assert guards["deepseek"] == "deepseek-window"
    assert fz.QUOTA_GUARDS == ("minimax-quota", "deepseek-window")
    rungs = {rung.id: rung for rung in _rungs(fleet)}
    # The rung carries the guard in this module's spelling (one alias table).
    assert doctor_models.QUOTA_GUARD_ALIASES[rungs["minimax-m3"].quota_guard] == "minimax"
    assert doctor_models.QUOTA_GUARD_ALIASES[rungs["deepseek-flash"].quota_guard] == "deepseek_peak"
    # No other rung carries a guard: a guard is a role-table fact.
    assert rungs["tydeus-qwen38"].quota_guard is None
    assert rungs["cerberus-reviewer"].quota_guard is None


def test_one_slot_stays_free_across_the_aggregate_local_pool(fleet):
    """The slot reserve is at least one slot free across the LOCAL pool.

    The llama and vLLM rungs share the operator's GPU budget, so the doctor may
    never be the call that fills the last slot: the pool cap is the sum of the
    local rungs' concurrency and ``reserve`` is >= 1.
    """
    config = tomllib.loads(fleet.read_text())
    assert fz.slot_reserve(config) >= 1
    pool = fz.aggregate_slot_pool(config)
    assert pool >= 12  # 8 llama slots + 4 vLLM
    rungs = fz.doctor_rungs(config)
    assert fz.rungs_reserve(rungs) >= 1


def test_an_empty_local_pool_has_no_reserve():
    document = _doc()
    for row in document["roles"]:
        if row.get("location") == "local":
            row["location"] = "provider"
    assert fz.aggregate_slot_pool(document) == 0
    assert fz.slot_reserve(document) == 0


def test_the_muse_rung_is_the_contributor_tier_only(fleet):
    """Operator 2026-11-03: Muse runs on the contributor tier for every repo; the
    standard tier (~15x the price) is never a doctor rung, whatever the role row says."""
    rungs = {rung.id: rung for rung in _rungs(fleet)}
    assert rungs["muse-spark-1.3-contributor"].model == "muse-spark-1.3-contributor"
    assert rungs["muse-spark-1.3-contributor"].tier == "contributor"
    assert not [rung.model for rung in rungs.values() if rung.model == "muse-spark-1.3"]


def test_a_contributor_role_row_is_the_same_single_doctor_rung(fleet):
    document = _doc()
    for row in document["roles"]:
        if row["id"] == "muse":
            row["tier"] = "contributor"
    muse = [rung for rung in fz.doctor_rungs(document) if rung.family == "meta"]
    assert [rung.model for rung in muse] == ["muse-spark-1.3-contributor"]
    assert all(rung.tier == "contributor" for rung in muse)
    for repo in ("graeae-hive", "some-other-repo"):
        assert fz.muse_model_for_repo(repo) == doctor_models.MUSE_CONTRIBUTOR_MODEL


def test_a_local_rung_resolves_its_address_from_the_inventory(fleet):
    """The config names host+port; the address still comes from the inventory."""
    inventory = {"cerberus": {"address": "192.0.2.96"}, "tydeus": {"address": "192.0.2.73"}}
    rungs = {rung.id: rung for rung in _rungs(fleet, inventory=inventory)}
    assert rungs["cerberus-reviewer"].base_url == "http://192.0.2.96:8080/v1"
    assert rungs["tydeus-qwen38"].base_url == "http://192.0.2.73:8006/v1"
    # And an unknown host is skipped rather than guessed.
    empty = {rung.id: rung for rung in _rungs(fleet, inventory={})}
    assert empty["cerberus-reviewer"].base_url == ""
    assert empty["minimax-m3"].base_url == "https://api.minimax.io/v1"


# ── 4. keys are named, never written ───────────────────────────────────────


def test_a_rung_names_the_env_var_for_its_key(fleet, monkeypatch):
    rungs = {rung.id: rung for rung in _rungs(fleet)}
    # The assertion below is about the config shape, not the host: a real key in
    # the ambient env (HYDRA, an operator shell) must not make it fail.
    for rung in rungs.values():
        if rung.api_key_env:
            monkeypatch.delenv(rung.api_key_env, raising=False)
    assert rungs["minimax-m3"].api_key_env == "MINIMAX_API_KEY"
    assert rungs["deepseek-flash"].api_key_env == "DEEPSEEK_API_KEY"
    assert rungs["muse-spark-1.3-contributor"].api_key_env == "MUSE_API_KEY"
    for rung in rungs.values():
        if rung.api_key_env:
            assert re.fullmatch(r"[A-Z][A-Z0-9_]*", rung.api_key_env), rung.api_key_env
            assert not rung.api_key(), "a key VALUE was read from the ambient env"


def test_a_provider_token_never_reaches_a_rung(tmp_path):
    """A literal token in the fleet config stays in the config: a rung carries
    the env var NAME, so the doctor env never receives a hand-written key."""
    text = FLEET_CONFIG.replace(
        'id = "minimax-m3"\nengine_provider_ref = "custom.minimax"\nbase_url = "https://api.minimax.io/v1"\n'
        'kind = "openai-chat"\nauth = { type = "bearer", token = "local-none" }',
        'id = "minimax-m3"\nengine_provider_ref = "custom.minimax"\nbase_url = "https://api.minimax.io/v1"\n'
        'kind = "openai-chat"\nauth = { type = "bearer", token = "sk-live-1234567890" }',
    )
    assert "sk-live-1234567890" in text
    path = tmp_path / "config.fleet.toml"
    path.write_text(text)
    rungs = fz.doctor_rungs(tomllib.loads(text))
    for rung in rungs:
        assert "sk-live" not in json.dumps(rung.to_dict()), rung.id
        assert "sk-live" not in repr(rung), rung.id


def test_the_doctor_chain_refuses_a_rung_with_a_literal_key():
    with pytest.raises(ValueError):
        doctor_models.ChainRung.from_dict(
            {"id": "x", "model": "MiniMax-M3", "base_url": "http://x.invalid/v1", "api_key": "sk-nope"}
        )


# ── 5. the doctor falls back to the legacy path and says why ───────────────


def test_a_missing_fleet_config_keeps_the_legacy_chain_and_logs_why(monkeypatch, caplog):
    """No fleet config and no DOCTOR_MODEL_CHAIN: the legacy single-model path
    runs, and the reason is logged -- once, not per call."""
    monkeypatch.setenv(fz.FLEET_CONFIG_ENV, "/nonexistent/config.fleet.toml")
    monkeypatch.delenv(doctor_models.CHAIN_ENV, raising=False)
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert doctor_models.chain_from_env(env={}) is None
        assert doctor_models.rungs_from_env(env={}) is None
        assert doctor_models.chain_from_env(env={}) is None
    reasons = [r.getMessage() for r in caplog.records if "legacy" in r.getMessage()]
    assert len(reasons) == 1, reasons


def test_doctor_model_chain_env_still_wins(monkeypatch, tmp_path, fleet):
    """An explicit DOCTOR_MODEL_CHAIN file is still honoured ahead of the fleet."""
    path = tmp_path / "chain.toml"
    path.write_text(
        """
[[rungs]]
id = "only"
model = "gpt-oss-20b"
base_url = "http://127.0.0.1:8080/v1"
kind = "llama"
"""
    )
    chain = doctor_models.chain_from_env(env={doctor_models.CHAIN_ENV: str(path), fz.FLEET_CONFIG_ENV: str(fleet)})
    assert [rung.id for rung in chain.rungs] == ["only"]


# ── 6. regression: the chain is no longer hand-coded ───────────────────────


def test_every_name_the_module_exports_is_defined_at_module_level():
    """The chain module defines its own names: nothing is borrowed from another
    module at import time.

    Every name in ``__all__`` and every attribute the roster/chain tests reach
    for must already be bound in this module. Pinned because a missing
    definition here would be an import-time ``NameError`` that takes the whole
    doctor down, not a graceful fall-back to the legacy path.
    """

    module_names = set(vars(doctor_models))
    for name in doctor_models.__all__:
        assert name in module_names, f"{name} is exported by __all__ but not defined"
    # The specific names the fleet-config integration leans on.
    for name in ("CHAIN_ENV", "QUOTA_GUARD_ALIASES", "load_chain_file", "rungs_from_env", "chain_from_env"):
        assert hasattr(doctor_models, name), name
        assert name in doctor_models.__all__ or name.startswith("_"), f"{name} should be public"
    # A constant, not an import: this module owns the spelling.
    assert doctor_models.CHAIN_ENV == "DOCTOR_MODEL_CHAIN"


def test_the_fleet_loader_exports_the_env_names_it_reads():
    """``fleet_zoder`` names the env vars it looks at, and exports them.

    The tests build their environment from these constants, so a rename that
    forgets the export -- or a doc that invents a different name -- breaks
    config discovery silently. Pin the values: ``FLEET_CONFIG_ENV`` is the
    *explicit* path, not the installed one.
    """
    for name in fz.__all__:
        assert hasattr(fz, name), f"{name} is exported by __all__ but not defined"
    expected = {
        "FLEET_CONFIG_ENV": "HIVE_ZODER_FLEET_CONFIG",
        "INSTALLED_CONFIG_ENV": "HIVE_ZODER_INSTALLED_CONFIG",
    }
    for name, value in expected.items():
        assert name in fz.__all__, f"{name} must stay in fleet_zoder.__all__"
        assert getattr(fz, name) == value
    # INSTALLED_CONFIG_PATH is the default the loader falls back to; it is
    # module-level even though it is not re-exported.
    assert fz.INSTALLED_CONFIG_PATH == "~/.zoder/config.fleet.toml"
    assert fz.INSTALLED_CONFIG_ENV == "HIVE_ZODER_INSTALLED_CONFIG"
    assert fz.INSTALLED_CONFIG_PATH == "~/.zoder/config.fleet.toml"
    # The explicit path wins over everything: an env var is not a path guess.
    assert fz.default_config_path(env={fz.FLEET_CONFIG_ENV: "/explicit.toml"}) == "/explicit.toml"
    # The doc must name the same variables the code reads.
    doc = (fz.REPO_COPY.parents[3] / "docs" / "DOCTOR_MODELS.md").read_text()
    for name in (fz.FLEET_CONFIG_ENV, fz.INSTALLED_CONFIG_ENV):
        assert name in doc, f"{name} is read by the loader but missing from docs/DOCTOR_MODELS.md"


def test_the_quota_guard_aliases_cover_both_spellings():
    """Fleet config spells them minimax-quota / deepseek-window; this module
    spells them minimax / deepseek_peak. Both must resolve, so an older chain
    file keeps loading."""
    assert doctor_models.QUOTA_GUARD_ALIASES["minimax-quota"] == "minimax"
    assert doctor_models.QUOTA_GUARD_ALIASES["minimax"] == "minimax"
    assert doctor_models.QUOTA_GUARD_ALIASES["deepseek-window"] == "deepseek_peak"
    assert doctor_models.QUOTA_GUARD_ALIASES["deepseek_peak"] == "deepseek_peak"
    with pytest.raises(ValueError, match="unknown quota_guard"):
        doctor_models.ChainRung.from_dict({"id": "x", "model": "m", "quota_guard": "not-a-guard"})


def test_regression_doctor_rungs_come_from_the_fleet_config(fleet):
    """On the base this fails: ``default_rungs()`` is a hard-coded list of five
    rungs that ignore the fleet config entirely."""
    assert hasattr(fz, "doctor_rungs"), "no fleet-config loader exists"
    inventory = {"cerberus": {"address": "192.0.2.96"}, "tydeus": {"address": "192.0.2.73"}}
    rungs = doctor_models.rungs_from_env(
        inventory=inventory,
        env={fz.FLEET_CONFIG_ENV: str(fleet)},
        repo="graeae-hive",
    )
    assert rungs, "the doctor kept its hand-coded chain instead of the fleet config"
    by_id = {rung.id: rung for rung in rungs}
    # The quota guards come from the role table, not from a hard-coded rung
    # (this module spells them minimax / deepseek_peak -- QUOTA_GUARD_ALIASES).
    assert by_id["minimax-m3"].quota_guard == "minimax"
    assert by_id["deepseek-flash"].quota_guard == "deepseek_peak"
    assert fz.rungs_reserve(rungs) >= 1


def test_regression_legacy_default_rungs_survive_only_as_a_fallback():
    """The old hand-coded order is a FALLBACK, not the chain: it is still there
    (so a host with no fleet config keeps working) and it is marked as such."""
    assert doctor_models.LEGACY_DEFAULT_RUNGS_REASON
    rungs = doctor_models.default_rungs()
    assert [rung.id for rung in rungs] == [
        "cerberus-reviewer",
        "tydeus-qwen38",
        "minimax-m3",
        "deepseek-flash",
        "muse-spark",
    ]


def test_regression_muse_contributor_is_the_only_muse_in_the_chain(fleet):
    """The doctor chain carries exactly one Muse rung, on the contributor tier
    (operator 2026-11-03), for any repo argument."""
    rungs = doctor_models.rungs_from_env(
        inventory={"cerberus": {"address": "192.0.2.96"}, "tydeus": {"address": "192.0.2.73"}},
        env={fz.FLEET_CONFIG_ENV: str(fleet)},
        repo="graeae-hive",
    )
    muse = [rung for rung in rungs if rung.family == "meta"]
    assert muse, "the fleet config's Muse role is missing from the chain"
    assert [rung.model for rung in muse] == ["muse-spark-1.3-contributor"]


# ── 4. rung_mode fails CLOSED and the installed path expands like a shell ──
#
# Review round 2 (Muse, request_changes) raised two findings on this module.
# Both are pinned here: each test fails on the base it was raised against.


def _provider_only_doc(paid, *, mode="free", location="provider"):
    """A one-provider config; ``paid`` is written verbatim (or omitted)."""
    provider = {"id": "p1", "base_url": "https://api.example.invalid/v1"}
    if paid is not None:
        provider["paid"] = paid
    role = {"id": "r1", "family": "minimax", "model_id": "MiniMax-M3", "location": location}
    if location == "local":
        role["host"] = "tydeus"
    return {
        "providers": [provider],
        "roles": [role],
        "reviewer_routes": [{"id": "route1", "provider": "p1", "roles": ["r1"], "mode": mode}],
    }


def test_rung_mode_binds_its_config_local():
    """Pinning note for review finding "undefined variable ``cfg``" (disproved).

    The reviewer saw a diff hunk that elided ``cfg = _coerce(document)`` and
    reported a NameError. Verified against source: ``cfg`` IS bound as a local
    of ``rung_mode`` and the function runs; no code changed for that claim.
    This test fails if the binding ever really goes missing.
    """
    assert "cfg" in fz.rung_mode.__code__.co_varnames, "rung_mode no longer binds a local `cfg`"
    # The call itself is the real check: an unbound name would raise NameError.
    assert fz.rung_mode(None, {"id": "r", "provider": "p"}) == "paid"
    assert fz.rung_mode(None, {"id": "r", "provider": "p", "mode": "free"}) == "free"


def test_regression_rung_mode_fails_closed_to_paid():
    """An UNRESOLVABLE route is 'paid', never 'free' (review finding 1, HIGH).

    ``rung_mode`` documented "fail closed: paid" but returned 'free' whenever
    the provider could not be resolved -- no config, an unknown provider id, or
    a provider row that omits ``paid``. 'paid' is what gates spend in
    ``doctor_models._skip_reason``, so a guessed 'free' let an unvetted route
    past the paid gate.
    """
    # No config at all: nothing says this route is free.
    assert fz.rung_mode(None, {"id": "r", "provider": "p"}) == "paid"
    # The route names a provider the config does not carry.
    cfg, reason = fz.validate(_provider_only_doc(paid=False))
    assert cfg is not None, reason
    assert fz.rung_mode(cfg, {"id": "route1", "provider": "ghost"}) == "paid"
    # A provider row without a paid flag: absence is not a claim of "free".
    cfg, reason = fz.validate(_provider_only_doc(paid=None))
    assert cfg is not None, reason
    assert fz.rung_mode(cfg, {"id": "route1", "provider": "p1"}) == "paid"
    # A non-boolean truthy/falsey value is not a declaration of free either.
    cfg, reason = fz.validate(_provider_only_doc(paid="maybe"))
    assert cfg is not None, reason
    assert fz.rung_mode(cfg, {"id": "route1", "provider": "p1"}) == "paid"


def test_rung_mode_still_honours_explicit_modes_and_flags():
    """The pinning half: an explicit mode, a local role and a declared
    ``paid = false`` keep their meaning -- the fix changes only the unknown."""
    # An explicit route mode wins outright.
    for mode in fz.DOCTOR_MODES:
        assert fz.rung_mode(None, {"id": "r", "provider": "p", "mode": mode}) == mode
    assert fz.rung_mode(None, {"id": "r", "provider": "p", "mode": "  PAID "}) == "paid"
    # A route whose role row is LOCAL is a local rung.
    cfg, reason = fz.validate(_provider_only_doc(paid=None, mode="local", location="local"))
    assert cfg is not None, reason
    assert fz.rung_mode(cfg, {"id": "route1", "provider": "p1", "mode": "local"}) == "local"
    # ... and a route dict with NO mode (as doctor_rungs passes it) still says
    # local because the route's own role row is local.
    assert fz.rung_mode(cfg, dict(cfg.reviewer_routes[0])) == "local"
    # A declared paid = false is a real 'free' rung (the fleet's M3 route).
    cfg, reason = fz.validate(_provider_only_doc(paid=False))
    assert cfg is not None, reason
    assert fz.rung_mode(cfg, {"id": "route1", "provider": "p1"}) == "free"
    # A declared paid = true is 'paid'.
    cfg, reason = fz.validate(_provider_only_doc(paid=True))
    assert cfg is not None, reason
    assert fz.rung_mode(cfg, {"id": "route1", "provider": "p1"}) == "paid"


def test_regression_installed_path_expands_tilde_and_tilde_user(tmp_path, monkeypatch):
    """A REAL ``~user/...`` expands; it is never glued onto the home dir.

    The base expanded the path by hand (``installed[1:].lstrip("/")`` joined
    onto home), which turns ``~<realuser>/x`` into ``<home>/<realuser>/x`` -- a
    directory nobody wrote -- so the installed config was silently missed.
    """
    home = tmp_path / "home"
    (home / ".zoder").mkdir(parents=True)
    installed = home / ".zoder" / "config.fleet.toml"
    installed.write_text(FLEET_CONFIG)
    monkeypatch.setattr(fz, "REPO_COPY", tmp_path / "missing.toml")
    # The plain "~/" form is the baseline.
    assert fz.default_config_path(env={"HIVE_ZODER_INSTALLED_CONFIG": "~/.zoder/config.fleet.toml"}, home=home) == str(
        installed
    )
    # A real user is expanded through passwd, NOT joined onto home. Assert on
    # the RESOLVED path: an invented path is also "absent", which is what made
    # the base look fine.
    import getpass

    user = getpass.getuser()
    real = f"~{user}/.zoder/config.fleet.toml"
    resolved = fz._expand_tilde(real, home)
    assert resolved == Path.home() / ".zoder" / "config.fleet.toml"
    assert not str(resolved).startswith(f"{home}{os.sep}"), f"{real!r} was glued onto home: {resolved}"
    # An unresolvable name is not a user, so it keeps the documented
    # home-relative tail meaning and the loader simply does not find a file.
    assert fz.default_config_path(env={"HIVE_ZODER_INSTALLED_CONFIG": "~nosuchuser_fz9/x.toml"}, home=home) == ""


def test_the_installed_path_is_expanded_with_expanduser(tmp_path, monkeypatch):
    """``~user/`` resolves through the passwd entry, like a shell does.

    This is the positive half of finding 2: the current user's own tilde-user
    form names the very same directory as ``~``, so a config installed there is
    found under either spelling.
    """
    import getpass

    user = getpass.getuser()
    home = Path.home()
    target = home / ".zoder" / "config.fleet.toml"
    if not target.is_file():  # pragma: no cover -- the host has no installed copy
        pytest.skip("no installed fleet config on this host to point at")
    monkeypatch.setattr(fz, "REPO_COPY", tmp_path / "missing.toml")
    assert fz.default_config_path(
        env={"HIVE_ZODER_INSTALLED_CONFIG": f"~{user}/.zoder/config.fleet.toml"}, home=tmp_path / "elsewhere-indeed"
    ) == str(target)


def test_regression_a_bare_tilde_user_expands_to_that_users_home(tmp_path):
    """``~user`` with NO slash must be that user's home (review round 3).

    ``_expand_tilde`` split on "/" first, so a bare ``~user`` had ``sep == ""``
    and fell into the home-relative tail branch: it returned ``<home>/user``,
    gluing the username onto the caller's home instead of expanding it. The
    user exists, so the answer is simply ``~user`` expanded.
    """
    import getpass

    user = getpass.getuser()
    # A real user (this process's own) with no trailing slash at all.
    assert fz._expand_tilde(f"~{user}", tmp_path / "somewhere-else") == Path.home()
    # And the home override must NOT apply: "~user" is that user's home, not
    # "<home>/user" under the injected root.
    assert fz._expand_tilde(f"~{user}", tmp_path) != (tmp_path / user)
    # A name that is NOT a user keeps the historical home-relative tail.
    assert fz._expand_tilde("~nosuchuser_fz9", tmp_path) == tmp_path / "nosuchuser_fz9"
    # The dot-prefixed spelling stays home-relative (pinned elsewhere too).
    assert fz._expand_tilde("~.zoder", tmp_path) == tmp_path / ".zoder"


def test_the_dot_prefixed_tilde_tail_still_resolves(tmp_path, monkeypatch):
    """Pinning half: ``~.zoder/config.fleet.toml`` is NOT a user name.

    ``.zoder`` can never be a login name, so the historical home-relative
    meaning holds -- the behaviour the existing loader test relies on must
    survive the bare-``~user`` fix.
    """
    (tmp_path / ".zoder").mkdir()
    (tmp_path / ".zoder" / "config.fleet.toml").write_text(FLEET_CONFIG)
    monkeypatch.setattr(fz, "REPO_COPY", tmp_path / "missing.toml")
    assert fz.default_config_path(
        env={"HIVE_ZODER_INSTALLED_CONFIG": "~.zoder/config.fleet.toml"}, home=tmp_path
    ) == str(tmp_path / ".zoder" / "config.fleet.toml")


def test_module_imports_os_and_rung_mode_binds_its_cfg_local():
    """Pinning note for two DISPROVED round-3 findings.

    The reviewer reported a missing ``import os`` and an undefined local
    ``cfg`` in ``rung_mode``. Both were checked against the reviewed head and
    are false -- ``os`` has been imported since this module landed, and
    ``rung_mode`` binds ``cfg = _coerce(document)`` before first use. No
    production code was changed for either claim; these assertions fail only
    if the real defect ever appears.
    """
    import hive.core.fleet_zoder as module

    assert module.os is os, "fleet_zoder no longer imports os"
    assert "cfg" in fz.rung_mode.__code__.co_varnames, "rung_mode no longer binds a local `cfg`"
    # Exercising the paths that would NameError if either were really missing.
    assert fz.rung_mode(None, {"id": "r", "provider": "p"}) == "paid"
    assert fz._expand_tilde("~root") == Path("/root")


# ── 7. round 3: a malformed numeric field never takes the roster down ──────


def _local_doc(**role_overrides) -> dict:
    """A minimal config with ONE local reviewer route (so it is placed)."""
    role = {
        "id": "loc",
        "provider": "local1",
        "provider_id": "local1",
        "model_id": "gpt-oss-20b",
        "family": "openai",
        "location": "local",
        "host": "cerberus",
        "port": 8080,
        "server": "llama-server",
        "concurrency": 4,
        "cost_class": "A",
    }
    role.update(role_overrides)
    return {
        "providers": [{"id": "local1", "paid": False}],
        "roles": [role],
        "reviewer_routes": [{"id": "route1", "provider": "local1", "roles": ["loc"], "mode": "local"}],
    }


@pytest.mark.parametrize(
    "field,junk", [("concurrency", "oops"), ("concurrency", [1]), ("port", "eighty"), ("port", {})]
)
def test_regression_a_malformed_numeric_field_is_skipped_not_raised(field, junk, caplog):
    """Review finding (Muse, HIGH, round 3): the roster path called ``int()`` on
    an unvalidated role field, so one malformed ``concurrency``/``port`` (a
    string, a list) in ``config.fleet.toml`` raised ``ValueError`` and took the
    whole roster load down instead of dropping that one row.

    The contract is the loader's: skip the row, log it ONCE, never raise -- and
    fail closed, so the skipped route is not a usable/free route.
    """
    cfg, reason = fz.validate(_local_doc(**{field: junk}))
    assert cfg is not None, reason  # the loader still accepts the config shape
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        rows = fz.roster_routes(cfg)
        again = fz.roster_routes(cfg)
    assert rows == [] and again == [], f"the malformed row must be skipped, got {rows}"
    messages = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert len(messages) == 1, f"one log line per problem per process, got {messages}"
    assert field in messages[0] and "route1" in messages[0], messages[0]
    # Fail closed: nothing makes the skipped route look usable or cheap.
    assert fz.rung_mode(cfg, dict(cfg.reviewer_routes[0])) == "paid"


def test_regression_a_valid_row_survives_its_malformed_neighbour(caplog):
    """The skip is per ROW: one bad route must not take the good ones with it."""
    doc = _local_doc(concurrency=4)
    doc["roles"].append(
        {
            "id": "bad",
            "provider": "local1",
            "model_id": "gpt-oss-20b",
            "family": "openai",
            "location": "local",
            "host": "tydeus",
            "port": "eighty",
            "server": "llama-server",
            "concurrency": 2,
        }
    )
    doc["reviewer_routes"].append({"id": "route2", "provider": "local1", "roles": ["bad"], "mode": "local"})
    cfg, reason = fz.validate(doc)
    assert cfg is not None, reason
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        rows = fz.roster_routes(cfg)
    assert [row["id"] for row in rows] == ["route1"]
    assert rows[0]["concurrency"] == 4
    assert any("route2" in r.getMessage() for r in caplog.records if r.levelname == "WARNING")


def test_regression_malformed_numbers_do_not_break_the_chain_or_the_pool(caplog):
    """Same hole on the neighbouring production paths: the doctor's chain
    (``fleet_rungs``/``doctor_rungs``), the slot pool, the reserve and the
    roster render all read the same role row and all raised on the bad value."""
    cfg, reason = fz.validate(_local_doc(concurrency="oops", port="eighty"))
    assert cfg is not None, reason
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.doctor_rungs(cfg) == []
        assert fz.aggregate_slot_pool(cfg) == 0
        assert fz.slot_reserve(cfg) == 0
        assert fz.render_roster(cfg)["routes"] == []
    assert fz.rung_mode(cfg, dict(cfg.reviewer_routes[0])) == "paid"


def test_regression_numeric_coercion_keeps_the_declared_values():
    """Pinning half: a WELL-FORMED row keeps its declared numbers, so the fix
    cannot be 'drop every numeric field'. A numeric string is still a number."""
    rows = fz.roster_routes(_local_doc(concurrency="6", port=8080))
    assert len(rows) == 1
    assert rows[0]["port"] == 8080 and rows[0]["concurrency"] == 6
    # A route-level priority/slow value is coerced the same way.
    doc = _local_doc()
    doc["reviewer_routes"][0].update({"priority": "3", "slow": "12"})
    rows = fz.roster_routes(doc)
    assert rows[0]["flags"]["priority"] == -10  # a slow route is prioritised last
    assert rows[0]["flags"]["slow"] == {"measured_latency_s": 12}


# ── 8. round 3 review follow-ups (MiniMax-M3: request_changes) ─────────────


def test_regression_a_table_valued_slow_route_still_places():
    """Review finding 1 (HIGH): ``slow`` is declared either as a TABLE (copied
    through) or as a scalar latency. Numeric coercion must judge only the
    scalar: a non-empty table is a valid declaration, not a bad number.

    Against the intermediate fix the table form was read as a malformed number,
    so the route silently disappeared from the roster.
    """
    doc = _local_doc()
    declared = {"measured_latency_s": 40, "note": "measured 2026-10-26"}
    doc["reviewer_routes"][0]["slow"] = declared
    fz.reset_warned()
    rows = fz.roster_routes(doc)
    assert [row["id"] for row in rows] == ["route1"]
    assert rows[0]["flags"]["slow"] == declared
    assert rows[0]["flags"]["priority"] == -10
    assert not fz._warned, f"a valid table-valued slow must not warn: {fz._warned}"
    # ... and it survives the render and the chain, which read the same route.
    assert [r["id"] for r in fz.render_roster(doc)["routes"]] == ["route1"]
    assert [rung.id for rung in fz.doctor_rungs(doc)] == ["route1"]


def test_regression_a_malformed_route_number_fails_closed_in_rung_mode(caplog):
    """Review finding 2 (MEDIUM): the roster skipped a route whose own
    ``priority``/``slow`` was malformed while ``rung_mode`` still called it
    'free' from the route's declared mode -- a route no reviewer can be
    dispatched to must not look usable or cheap."""
    for bad in ({"priority": "urgent"}, {"hard_lane_priority": "urgent"}, {"slow": "soon"}):
        doc = _local_doc()
        doc["reviewer_routes"][0].update({"mode": "free", **bad})
        cfg, reason = fz.validate(doc)
        assert cfg is not None, reason
        fz.reset_warned()
        assert fz.roster_routes(cfg) == [], bad
        assert fz.doctor_rungs(cfg) == [], bad
        assert fz.rung_mode(cfg, dict(cfg.reviewer_routes[0])) == "paid", bad
    # A well-formed route-level number keeps its route and its mode.
    doc = _local_doc()
    doc["reviewer_routes"][0].update({"mode": "free", "priority": "2", "slow": 7})
    cfg, reason = fz.validate(doc)
    assert cfg is not None, reason
    rows = fz.roster_routes(cfg)
    assert rows[0]["flags"]["priority"] == -10 and rows[0]["flags"]["slow"] == {"measured_latency_s": 7}
    assert fz.rung_mode(cfg, dict(cfg.reviewer_routes[0])) == "free"


def test_regression_one_malformed_row_warns_once_across_every_reader(caplog):
    """Review finding 3 (LOW): the warning key was the route id, so a role used
    by two routes (or read by the slot pool as well) warned once per route and
    broke the documented one-line-per-problem rule. The key is the malformed
    ROW plus the field; the message still names the first route it skipped."""
    doc = _local_doc(concurrency="oops")
    doc["reviewer_routes"].append({"id": "route2", "provider": "local1", "roles": ["loc"], "mode": "local"})
    cfg, reason = fz.validate(doc)
    assert cfg is not None, reason
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.roster_routes(cfg) == []
        assert fz.roster_routes(cfg) == []
        assert fz.aggregate_slot_pool(cfg) == 0
        assert fz.slot_reserve(cfg) == 0
        assert fz.doctor_rungs(cfg) == []
    messages = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert len(messages) == 1, messages
    assert "route1" in messages[0] and "concurrency" in messages[0], messages[0]


def test_regression_rung_mode_judges_route_numbers_with_no_config_or_role():
    """Review finding (MiniMax-M3, MEDIUM, round 3): ``rung_mode`` returned the
    declared mode before looking at anything, and validated route-level numbers
    only when a config AND a role row resolved. A route whose own ``priority`` /
    ``slow`` is malformed is dropped by the roster, so it must fail closed even
    when it is inspected bare (no config, or a role id with no row)."""
    bare = {"id": "x", "provider": "p", "mode": "free"}
    assert fz.rung_mode(None, dict(bare)) == "free"  # pinning: a clean route keeps its mode
    for bad in ({"priority": "urgent"}, {"hard_lane_priority": "urgent"}, {"slow": "soon"}):
        assert fz.rung_mode(None, {**bare, **bad}) == "paid", bad
    cfg, reason = fz.validate(_local_doc())
    assert cfg is not None, reason
    # A role id the route names that has no row: the route cannot be placed.
    unresolved = {"id": "x", "provider": "local1", "roles": ["nope"], "mode": "free"}
    assert fz.rung_mode(cfg, dict(unresolved)) == "free"
    assert fz.rung_mode(cfg, {**unresolved, "slow": "soon"}) == "paid"


def test_regression_a_declared_falsey_slow_is_absent_not_a_warning(caplog):
    """Review finding (MiniMax-M3, MEDIUM, round 3): a FALSEY ``slow`` (0, "")
    must be judged consistently. It is read as "not declared" -- what it has
    always meant -- so the route keeps placing, exactly as on the base, and no
    misleading bad-number warning is emitted for it."""
    for value in (0, 0.0, "", None):
        doc = _local_doc()
        doc["reviewer_routes"][0]["slow"] = value
        fz.reset_warned()
        with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
            rows = fz.roster_routes(doc)
        assert [row["id"] for row in rows] == ["route1"], value
        assert "slow" not in rows[0]["flags"], value
        assert rows[0]["flags"]["priority"] == 0, value
        assert not fz._warned, (value, fz._warned)
        # Pinned on the base (d80783e) too: it ignores a falsey slow the same
        # way, so this test cannot fail there -- it guards the behaviour.
        assert fz.rung_mode(doc, dict(doc["reviewer_routes"][0])) == "local", value
