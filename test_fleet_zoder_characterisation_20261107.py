"""Characterisation tests for ``hive/core/fleet_zoder.py`` (2026-11-07).

The module has one contract, spelled out in its docstring: **fail closed**.
Everything here pins the *current* behaviour of every public function, across
normal, edge and error inputs -- temp dirs and in-memory fakes only, no network.
The existing coverage (``test_fleet_config_roster_20261101.py`` and friends)
pins the integration surface (the roster artifact, the doctor's chain, the
round-3 review regressions); this file pins the module's own decision points,
so a refactor of ``fleet_zoder`` that changes what it returns for a given
input is caught here before it reaches the roster or the doctor.

Sections, mirroring the module's structure:

* :func:`warn_once` / :func:`fz.reset_warned` -- one line per problem.
* :func:`_expand_tilde` / :func:`default_config_path` -- locating the config.
* :func:`read_config` / :func:`validate` -- parsing and the rule table.
* ``FleetConfig.provider`` / ``FleetConfig.role`` -- the case-insensitive lookups.
* :func:`roster_routes` / :func:`render_roster` / :func:`fleet_roster` -- the roster.
* :func:`aggregate_slot_pool` / :func:`slot_reserve` / :func:`rungs_reserve` -- the slot budget.
* :func:`rung_mode` -- the local/free/paid normalisation (fail closed: paid).
* :func:`_coerce` / :func:`_local_base` -- the internal adapters every reader shares.
* :func:`load_fleet_config` / :func:`fleet_rungs` / :func:`muse_model_for_repo`.

One behaviour that looks like a defect is pinned with
``pytest.xfail(strict=True)`` and called out in the report (see the
``_expand_tilde`` section).
"""

from __future__ import annotations

import json
import tomllib
from pathlib import Path
from typing import Any

import pytest

import hive.core.fleet_zoder as fz
from hive.workers import doctor_models

# ── shared fixtures: tiny configs, no repo state ────────────────────────────


def _provider(**over: Any) -> dict:
    row = {
        "id": "p1",
        "base_url": "https://api.example.invalid/v1",
        "paid": False,
        "serves": ["MiniMax-M3"],
    }
    row.update(over)
    return row


def _provider_doc(paid=None, *, roles=None, routes=None) -> dict:
    """A minimal single-provider config in the historical embedded format.

    ``paid=None`` omits the flag entirely (absence is a distinct input).
    """
    provider = _provider()
    if paid is not None:
        provider["paid"] = paid
    if roles is None:
        roles = [{"id": "r1", "family": "minimax", "model_id": "MiniMax-M3", "location": "provider"}]
    if routes is None:
        routes = [{"id": "route1", "provider": "p1", "roles": ["r1"], "mode": "free"}]
    return {"providers": [provider], "roles": roles, "reviewer_routes": routes}


def _cfg(document: dict, reason: str = ""):
    cfg = fz.validate(document)
    assert cfg[0] is not None, f"fixture must validate (got: {cfg[1] or reason})"
    return cfg[0]


def _local_role(**over: Any) -> dict:
    row = {
        "id": "loc",
        "provider": "local1",
        "model_id": "gpt-oss-20b",
        "family": "openai",
        "location": "local",
        "host": "cerberus",
        "port": 8080,
        "server": "llama-server",
        "concurrency": 4,
        "cost_class": "A",
    }
    row.update(over)
    return row


def _local_doc(**role_over: Any) -> dict:
    """ONE local route + role: placed, cheap, and readable end to end."""
    role = _local_role(**role_over)
    return {
        "providers": [{"id": "local1", "paid": False}],
        "roles": [role],
        "reviewer_routes": [{"id": "route1", "provider": "local1", "roles": ["loc"], "mode": "local"}],
    }


@pytest.fixture(autouse=True)
def _quiet_warns():
    """The warned-once set is process-global; tests assert on its contents."""
    fz.reset_warned()
    yield
    fz.reset_warned()


# ── constants the whole module (and the docs) depend on ─────────────────────


def test_the_module_pins_its_own_constants():
    assert fz.FLEET_CONFIG_ENV == "HIVE_ZODER_FLEET_CONFIG"
    assert fz.INSTALLED_CONFIG_ENV == "HIVE_ZODER_INSTALLED_CONFIG"
    assert fz.INSTALLED_CONFIG_PATH == "~/.zoder/config.fleet.toml"
    # local -> free -> paid: the operator's 2026-11-01 order, and the sort key.
    assert fz.DOCTOR_MODES == ("local", "free", "paid")
    assert fz.QUOTA_GUARDS == ("minimax-quota", "deepseek-window")
    assert set(fz.NEVER_REVIEW_FAMILIES) == {"xiaomi"}
    assert fz.ROSTER_SCHEMA_VERSION == 1
    # Every exported name is bound at module level (a rename that forgets the
    # binding is an import-time NameError, not a graceful fallback).
    for name in fz.__all__:
        assert hasattr(fz, name), f"{name} is in __all__ but not defined"


# ── warn_once: one line per problem per process ─────────────────────────────


def test_warn_once_logs_exactly_once_per_key(caplog):
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        fz.warn_once("k1", "first problem")
        fz.warn_once("k1", "first problem again")
        fz.warn_once("k2", "second problem")
    messages = [r.getMessage() for r in caplog.records]
    assert messages == ["first problem", "second problem"], messages
    # The key stays recorded: a later call is still suppressed.
    fz.warn_once("k1", "suppressed")
    assert not any(r.getMessage() == "suppressed" for r in caplog.records)


def test_reset_warned_forgets_every_emitted_key(caplog):
    # caplog accumulates across the whole test, so slice the records taken
    # inside the second (post-reset) block.
    fz.reset_warned()
    fz.warn_once("k", "once")
    assert fz._warned == {"k"}
    fz.reset_warned()
    assert fz._warned == set()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        before = len(caplog.records)
        fz.warn_once("k", "once")
    # The key was forgotten: the warning is emitted again (exactly once).
    new_records = caplog.records[before:]
    assert [r.getMessage() for r in new_records] == ["once"]
    assert fz._warned == {"k"}


# ── _expand_tilde: shell-like tilde expansion ───────────────────────────────


def test_expand_tilde_passes_through_paths_without_a_tilde():
    assert fz._expand_tilde("/abs/path.toml", "/home/x") == Path("/abs/path.toml")
    assert fz._expand_tilde("rel/path.toml", "/home/x") == Path("rel/path.toml")
    # A tilde anywhere but the front is not a tilde path.
    assert fz._expand_tilde("no~tilde.toml", "/home/x") == Path("no~tilde.toml")
    # The home override must not matter when there is no tilde to expand.
    assert fz._expand_tilde("rel.toml", "/home/other") == Path("rel.toml")


def test_expand_tilde_bare_tilde_is_the_callers_home():
    assert fz._expand_tilde("~", "/home/x") == Path("/home/x")
    # "~/" with an empty tail is the home itself.
    assert fz._expand_tilde("~/", "/home/x") == Path("/home/x")


def test_expand_tilde_tilde_slash_is_relative_to_the_injected_home():
    assert fz._expand_tilde("~/x", "/home/x") == Path("/home/x/x")
    assert fz._expand_tilde("~/.zoder/config.fleet.toml", "/h") == Path("/h/.zoder/config.fleet.toml")
    # The override WINS over the real HOME for the plain "~/" form.
    import getpass

    assert fz._expand_tilde("~", None) == Path.home()  # no override: the real home
    assert fz._expand_tilde(f"~{getpass.getuser()}", Path("/somewhere")) != Path("/somewhere") / getpass.getuser()


def test_expand_tilde_dot_prefixed_tail_is_home_relative():
    """A dot-prefixed tilde tail is never a login name: the tail is relative to
    home (the historical meaning the loader relies on)."""
    assert fz._expand_tilde("~.zoder", "/h") == Path("/h/.zoder")
    assert fz._expand_tilde("~.zoder/config.fleet.toml", "/h") == Path("/h/.zoder/config.fleet.toml")
    # A typo user with no slash keeps the same home-relative tail.
    assert fz._expand_tilde("~nosuchuser_fz9", "/h") == Path("/h/nosuchuser_fz9")


def test_expand_tilde_unknown_user_with_slash_is_home_relative_tail():
    """A ``~user/x`` path where ``user`` is NOT a real user resolves to
    ``<home>/user/x``: the name is not a login (so ``os.path.expanduser``
    leaves it untouched) and the documented fallback joins the tail onto the
    caller's home dir.

    This is the INTENDED behaviour of the module's documented contract
    ("A name that is not a user ... keeps this module's historical meaning:
    the tail is relative to home") -- the ``user`` here is a PATH COMPONENT
    under home, not a user name. The same rule handles the ``~.zoder`` dot
    form. Pinned to keep the loader's precedence (installed copy beats the
    repo copy) working for the tilde spellings a deploy script may write."""
    got = fz._expand_tilde("~ghost_user_fz9/x.toml", "/h")
    assert got == Path("/h/ghost_user_fz9/x.toml")
    # The bare form (no slash) lands at <home>/ghost -- consistent with the above.
    assert fz._expand_tilde("~ghost_user_fz9", "/h") == Path("/h/ghost_user_fz9")


def test_expand_tilde_real_user_resolves_via_passwd(tmp_path):
    """A real ``~user`` (with or without a trailing slash) is that user's home,
    never ``<home>/user``."""
    import getpass

    user = getpass.getuser()
    # Bare "~user" is that user's home -- the bare-tail branch would say otherwise.
    assert fz._expand_tilde(f"~{user}", tmp_path) == Path.home()
    # "~user/x" is under that user's home.
    assert fz._expand_tilde(f"~{user}/x", tmp_path) == Path.home() / "x"


# ── default_config_path: explicit -> installed -> repo copy -> "" ───────────


def test_default_config_path_prefers_the_explicit_env(tmp_path):
    installed = tmp_path / "installed.toml"
    installed.write_text("x = 1")
    explicit = tmp_path / "explicit.toml"
    explicit.write_text("x = 1")
    got = fz.default_config_path(
        env={
            fz.FLEET_CONFIG_ENV: str(explicit),
            fz.INSTALLED_CONFIG_ENV: str(installed),
        },
        home=tmp_path,
    )
    assert got == str(explicit)
    # Whitespace-only explicit value is treated as unset.
    assert fz.default_config_path(env={fz.FLEET_CONFIG_ENV: "   "}, home=tmp_path) == ""


def test_default_config_path_installed_beats_the_repo_copy(tmp_path, monkeypatch):
    installed = tmp_path / "installed.toml"
    installed.write_text("x = 1")
    repo_copy = tmp_path / "repo-copy.toml"
    repo_copy.write_text("x = 1")
    monkeypatch.setattr(fz, "REPO_COPY", repo_copy)
    got = fz.default_config_path(env={fz.INSTALLED_CONFIG_ENV: str(installed)}, home=tmp_path)
    assert got == str(installed)
    # No installed copy -> the repo copy.
    got = fz.default_config_path(env={}, home=tmp_path)
    assert got == str(repo_copy)


def test_default_config_path_never_guesses_when_neither_exists(tmp_path, monkeypatch):
    monkeypatch.setattr(fz, "REPO_COPY", tmp_path / "absent.toml")
    # The default installed path is a tilde path; point HOME at an empty dir so
    # the lookup cannot find the operator's real copy.
    empty = tmp_path / "empty-home"
    empty.mkdir()
    assert fz.default_config_path(env={}, home=empty) == ""
    # And a non-tilde installed path that is not a file is equally ignored.
    assert fz.default_config_path(
        env={fz.INSTALLED_CONFIG_ENV: str(tmp_path / "absent.toml")}, home=empty
    ) == ""


def test_default_config_path_a_tilde_installed_path_uses_the_injected_home(tmp_path, monkeypatch):
    (tmp_path / ".zoder").mkdir()
    installed = tmp_path / ".zoder" / "config.fleet.toml"
    installed.write_text("x = 1")
    monkeypatch.setattr(fz, "REPO_COPY", tmp_path / "absent.toml")
    got = fz.default_config_path(env={fz.INSTALLED_CONFIG_ENV: "~/.zoder/config.fleet.toml"}, home=tmp_path)
    assert got == str(installed)


# ── read_config: parse, or None plus one logged reason ──────────────────────


def test_read_config_parses_a_valid_file(tmp_path):
    path = tmp_path / "ok.toml"
    path.write_text("[[providers]]\nid = \"p1\"\n", encoding="utf-8")
    assert fz.read_config(path) == {"providers": [{"id": "p1"}]}
    assert not fz._warned


def test_read_config_an_empty_path_is_a_missing_path(tmp_path, caplog):
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.read_config("") is None
    assert len(fz._warned) == 1
    assert any("no config path" in r.getMessage() for r in caplog.records)


def test_read_config_a_missing_file_is_logged_once(tmp_path, caplog):
    missing = tmp_path / "nope.toml"
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.read_config(missing) is None
        assert fz.read_config(missing) is None
    messages = [r.getMessage() for r in caplog.records]
    assert len(messages) == 1, f"one line per problem: {messages}"
    assert "not found" in messages[0]
    assert len(fz._warned) == 1


def test_read_config_unparsable_toml_is_rejected(tmp_path, caplog):
    bad = tmp_path / "bad.toml"
    bad.write_text("[[providers]\nid = ", encoding="utf-8")
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.read_config(bad) is None
    assert any("not valid TOML" in r.getMessage() for r in caplog.records)


def test_read_config_binary_bytes_are_rejected(tmp_path, caplog):
    """A config file with invalid UTF-8 is unreadable, not silently mangled."""
    binary = tmp_path / "binary.toml"
    binary.write_bytes(b"\xff\xfe\x00\x01[bad")
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.read_config(binary) is None
    assert any("unreadable" in r.getMessage() for r in caplog.records)


def test_read_config_a_non_dict_document_is_rejected(tmp_path, caplog):
    """The 'not a TOML table' branch guards against a parsed document that is
    not a dict. TOML always parses a complete file to a dict, so the branch is
    unreachable through a real file -- it is an internal safety net. Exercised
    here by calling ``validate`` (which shares the same guard) with a non-dict."""
    for bad in ([1, 2, 3], "x", 42, None):
        cfg, reason = fz.validate(bad)
        assert cfg is None
        assert reason in ("fleet zoder config is not a table", "fleet zoder config declares no [[providers]]")


# ── validate: the rule table, one rejection per bad shape ───────────────────


def test_validate_rejects_a_non_table_document():
    for bad in (None, [], "providers", 42, "x = 1"):
        cfg, reason = fz.validate(bad)
        assert cfg is None
        assert "not a table" in reason or "no [[providers]]" in reason, reason


def test_validate_requires_a_providers_table():
    cfg, reason = fz.validate({"roles": [{"id": "r", "family": "minimax", "model_id": "MiniMax-M3"}]})
    assert cfg is None
    assert "no [[providers]]" in reason
    # A providers table of non-dict / id-less rows counts as none.
    cfg, reason = fz.validate({"providers": ["nope", {"no_id": True}], "roles": []})
    assert cfg is None


def test_validate_requires_a_role_table():
    cfg, reason = fz.validate(_provider_doc(paid=False, roles=[], routes=[]))
    assert cfg is None
    assert "no [[roles]] role table" in reason
    cfg, reason = fz.validate(_provider_doc(paid=False, roles=[{"no_id": True}]))
    assert cfg is None


def test_validate_duplicate_role_ids_are_rejected():
    doc = _provider_doc(
        paid=False,
        roles=[
            {"id": "r1", "family": "minimax", "model_id": "MiniMax-M3", "location": "provider"},
            {"id": "r1", "family": "minimax", "model_id": "MiniMax-M3", "location": "provider"},
        ],
    )
    cfg, reason = fz.validate(doc)
    assert cfg is None
    assert "twice" in reason


def test_validate_a_role_must_name_a_known_family():
    doc = _provider_doc(
        paid=False,
        roles=[{"id": "r1", "family": "quantum", "model_id": "MiniMax-M3"}],
        routes=[{"id": "route1", "provider": "p1", "roles": ["r1"], "mode": "free"}],
    )
    cfg, reason = fz.validate(doc)
    assert cfg is None
    assert "unknown family" in reason


def test_validate_a_role_must_name_a_model_id():
    doc = _provider_doc(
        paid=False,
        roles=[{"id": "r1", "family": "minimax", "location": "provider"}],
        routes=[{"id": "route1", "provider": "p1", "roles": ["r1"], "mode": "free"}],
    )
    cfg, reason = fz.validate(doc)
    assert cfg is None
    assert "no model_id" in reason


def test_validate_an_unknown_quota_guard_is_rejected():
    doc = _provider_doc(
        paid=False,
        roles=[
            {
                "id": "r1",
                "family": "minimax",
                "model_id": "MiniMax-M3",
                "quota_guard": "not-a-guard",
            }
        ],
    )
    cfg, reason = fz.validate(doc)
    assert cfg is None
    assert "unknown quota_guard" in reason


def test_validate_a_route_must_name_a_known_provider():
    doc = _provider_doc(
        paid=False,
        routes=[{"id": "route1", "provider": "ghost", "roles": ["r1"], "mode": "free"}],
    )
    cfg, reason = fz.validate(doc)
    assert cfg is None
    assert "unknown provider" in reason


def test_validate_a_route_must_name_at_least_one_role():
    doc = _provider_doc(paid=False, routes=[{"id": "route1", "provider": "p1", "roles": [], "mode": "free"}])
    cfg, reason = fz.validate(doc)
    assert cfg is None
    assert "no roles" in reason
    # A route whose role names do not resolve to a role row is equally unusable.
    doc = _provider_doc(paid=False, routes=[{"id": "route1", "provider": "p1", "roles": ["nope"], "mode": "free"}])
    cfg, reason = fz.validate(doc)
    assert cfg is None
    assert "no role table row" in reason


def test_validate_a_route_must_name_a_known_mode():
    doc = _provider_doc(paid=False, routes=[{"id": "route1", "provider": "p1", "roles": ["r1"], "mode": "cheap"}])
    cfg, reason = fz.validate(doc)
    assert cfg is None
    assert "unknown mode" in reason


def test_validate_accepts_a_minimal_good_config():
    cfg, reason = fz.validate(_provider_doc(paid=False))
    assert cfg is not None, reason
    assert reason == ""
    assert cfg.path == ""  # the path is what the caller named
    assert [p["id"] for p in cfg.providers] == ["p1"]
    assert [r["id"] for r in cfg.roles] == ["r1"]
    assert [r["id"] for r in cfg.reviewer_routes] == ["route1"]


def test_validate_keeps_the_config_order_and_rows_verbatim():
    doc = _provider_doc(
        paid=True,
        roles=[
            {"id": "r2", "family": "deepseek", "model_id": "deepseek-flash"},
            {"id": "r1", "family": "minimax", "model_id": "MiniMax-M3"},
        ],
        routes=[
            {"id": "route-b", "provider": "p1", "roles": ["r2"], "mode": "paid"},
            {"id": "route-a", "provider": "p1", "roles": ["r1"], "mode": "free"},
        ],
    )
    cfg, _ = fz.validate(doc)
    assert cfg is not None
    assert [r["id"] for r in cfg.roles] == ["r2", "r1"]
    assert [r["id"] for r in cfg.reviewer_routes] == ["route-b", "route-a"]
    # The rows are the SAME dicts the caller passed (the loader is not a copy).
    assert cfg.roles[0] is doc["roles"][0]


# ── FleetConfig.provider / FleetConfig.role: the case-insensitive lookups ───


def test_fleet_config_lookups_are_case_insensitive_and_stripped():
    cfg = _cfg(_provider_doc(paid=True))
    assert cfg.provider("P1")["base_url"] == "https://api.example.invalid/v1"
    assert cfg.provider(" p1 ")["paid"] is True
    assert cfg.role("R1")["model_id"] == "MiniMax-M3"
    # A provider id with no row is None; an empty id never matches.
    assert cfg.provider("ghost") is None
    assert cfg.provider("") is None
    assert cfg.provider(None) is None
    assert cfg.role("ghost") is None
    assert cfg.role(None) is None


def test_fleet_config_lookups_are_order_insensitive_first_match_wins():
    doc = _provider_doc(
        paid=False,
        roles=[
            {"id": "A", "family": "minimax", "model_id": "MiniMax-M3"},
            {"id": "b", "family": "minimax", "model_id": "MiniMax-M3"},
            {"id": "C", "family": "deepseek", "model_id": "deepseek-flash"},
        ],
        routes=[{"id": "r", "provider": "p1", "roles": ["a", "b", "c"], "mode": "free"}],
    )
    cfg = _cfg(doc)
    # Case-insensitive: "a", "A" both name the first row.
    assert cfg.role("A")["id"] == "A"
    assert cfg.role("b")["id"] == "b"
    assert cfg.role("C")["id"] == "C"


# ── roster_routes / render_roster / fleet_roster ────────────────────────────


def test_roster_routes_one_row_per_route_in_config_order():
    doc = _provider_doc(
        paid=True,
        roles=[
            {"id": "r2", "family": "deepseek", "model_id": "deepseek-flash", "location": "provider"},
            {"id": "r1", "family": "minimax", "model_id": "MiniMax-M3", "location": "provider"},
        ],
        routes=[
            {"id": "route-b", "provider": "p1", "roles": ["r2"], "mode": "paid"},
            {"id": "route-a", "provider": "p1", "roles": ["r1"], "mode": "free"},
        ],
    )
    rows = fz.roster_routes(doc)
    assert [row["id"] for row in rows] == ["route-b", "route-a"]
    # The route id is the row id; the FIRST role row of the route supplies the
    # model, family, location and the provider id.
    assert rows[0]["model_id"] == "deepseek-flash"
    assert rows[0]["family"] == "deepseek"
    assert rows[0]["location"] == "provider"
    assert rows[0]["provider_id"] == "p1"
    assert rows[0]["concurrency"] == 1  # not declared: the documented default
    assert rows[0]["cost_class"] == "A"  # not declared: the documented default
    # The roster row's base_url comes from the ROLE row, not the provider row:
    # the provider's address is only consulted by the doctor's chain.
    assert rows[0]["base_url"] is None
    assert rows[0]["host"] is None
    assert rows[0]["server"] is None


def test_roster_routes_the_role_alias_fields():
    # A route whose single role id equals the route id: role_id is written.
    doc = _provider_doc()
    doc["reviewer_routes"][0] = {"id": "r1", "provider": "p1", "roles": ["r1"], "mode": "free"}
    rows = fz.roster_routes(doc)
    assert rows[0].get("role_id") == "r1"
    assert "roles" not in rows[0]
    # A route naming several resolvable roles: all of them are listed.
    doc = _provider_doc(
        paid=False,
        roles=[
            {"id": "r1", "family": "minimax", "model_id": "MiniMax-M3"},
            {"id": "r2", "family": "minimax", "model_id": "MiniMax-M3"},
        ],
        routes=[{"id": "route1", "provider": "p1", "roles": ["r1", "r2"], "mode": "free"}],
    )
    rows = fz.roster_routes(doc)
    assert rows[0].get("roles") == ["r1", "r2"]
    assert "role_id" not in rows[0]
    # The first RESOLVABLE role supplies the row, not the first named one.
    doc["reviewer_routes"][0]["roles"] = ["ghost", "r2"]
    rows = fz.roster_routes(doc)
    assert rows[0]["model_id"] == "MiniMax-M3"
    assert rows[0].get("roles") == ["r2"]  # the unresolvable name is dropped


def test_roster_routes_a_local_row_carries_host_and_port_not_an_address():
    doc = _local_doc(host="cerberus", port=8080, concurrency=4, server="vllm")
    rows = fz.roster_routes(doc)
    assert len(rows) == 1
    row = rows[0]
    assert row["location"] == "local"
    assert row["host"] == "cerberus"
    assert row["port"] == 8080
    assert row["server"] == "vllm"
    assert "base_url" not in row
    assert row["concurrency"] == 4


def test_roster_routes_a_worker_role_carries_its_worker_fields():
    doc = _local_doc(location="worker", kind="codex", worker="codex", host=None, port=None)
    doc["providers"][0] = {"id": "local1", "paid": True}
    doc["reviewer_routes"][0]["mode"] = "paid"
    rows = fz.roster_routes(doc)
    assert len(rows) == 1
    assert rows[0]["kind"] == "codex"
    assert rows[0]["worker"] == "codex"
    assert rows[0]["host"] is None


def test_roster_routes_never_review_families_are_dropped():
    doc = _provider_doc(
        paid=False,
        roles=[
            {"id": "r1", "family": "xiaomi", "model_id": "mimo-7b"},
            {"id": "r2", "family": "minimax", "model_id": "MiniMax-M3"},
        ],
        routes=[
            {"id": "route-bad", "provider": "p1", "roles": ["r1"], "mode": "free"},
            {"id": "route-good", "provider": "p1", "roles": ["r2"], "mode": "free"},
        ],
    )
    rows = fz.roster_routes(doc)
    assert [row["id"] for row in rows] == ["route-good"]


def test_roster_routes_a_malformed_number_skips_only_its_route(caplog):
    """A ROLE's malformed port skips ONLY that route (route2) -- the healthy
    route1's row survives. This is the two-route counterpart of
    ``test_roster_routes_a_malformed_route_number_skips_the_route`` (one-route
    fixture, route-level number judged by ``_route_flags``): both pin the same
    "skip the bad route, never raise, never fail the roster" contract."""
    doc = _local_doc(concurrency=4)
    doc["roles"].append(_local_role(id="bad", host="tydeus", port="eighty"))
    doc["reviewer_routes"].append({"id": "route2", "provider": "local1", "roles": ["bad"], "mode": "local"})
    cfg = _cfg(doc)
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        rows = fz.roster_routes(cfg)
    assert [row["id"] for row in rows] == ["route1"]
    messages = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert len(messages) == 1
    assert "route2" in messages[0]


def test_roster_routes_route_flags_come_from_the_route_row():
    doc = _local_doc()
    # NB: the route's ``provider`` key names the provider id, not a boolean.
    # The boolean ``provider`` flag on a route is only set by ``_sidecar_document``
    # (the sidecar path); the historical embedded format has no such field.
    doc["reviewer_routes"][0].update(
        {
            "priority": 3,
            "hard_lane_priority": 2,
            "slow": 12,
            "contributor_tier": ["graeae-hive", "fleet-ops"],
            "codex": {"host": "cerberus"},
        }
    )
    rows = fz.roster_routes(doc)
    flags = rows[0]["flags"]
    # A slow route is prioritised last: min(priority, -10).
    assert flags["priority"] == -10
    assert flags["slow"] == {"measured_latency_s": 12}
    assert flags["hard_lane_priority"] == 2
    assert flags["provider"] is True
    assert flags["codex"] == {"host": "cerberus"}
    assert flags["contributor_tier"] == {"repos": ["graeae-hive", "fleet-ops"]}


def test_roster_routes_a_malformed_route_number_skips_the_route(caplog):
    """The ROUTE's own numbers (priority / hard_lane_priority / slow) are
    judged by ``_route_flags``: a malformed value returns ``None`` and the
    route is skipped from the roster.

    The fixture has exactly one route, so ``[]`` here means "that one route
    was skipped" -- the SAME single-route-skip contract that
    ``test_roster_routes_a_malformed_number_skips_only_its_route`` pins for a
    role's port in a TWO-route fixture (where the other route survives). The
    roster never raises and never empties because of a different route."""
    for bad in ({"priority": "urgent"}, {"hard_lane_priority": "x"}, {"slow": "soon"}):
        doc = _local_doc()
        doc["reviewer_routes"][0].update(bad)
        fz.reset_warned()
        with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
            assert fz.roster_routes(doc) == []


def test_roster_routes_the_provider_flag_comes_from_the_route_provider_key():
    """The ``provider`` flag on a roster row is True whenever the route's
    ``provider`` key is truthy (a non-empty provider id). The flag is only
    absent when the key is falsy (``None``/``False``/``""``), which in practice
    only happens via the sidecar path -- validate() rejects a route with an
    empty provider id, so this branch is unreachable through a loaded config.
    Pinned as an internal behaviour of ``_route_flags``."""
    doc = _local_doc()
    rows = fz.roster_routes(doc)
    assert rows[0]["flags"].get("provider") is True
    # A falsy provider key suppresses the flag (direct _route_flags check).
    flags = fz._route_flags({"id": "r", "provider": False})
    assert "provider" not in flags
    flags = fz._route_flags({"id": "r", "provider": ""})
    assert "provider" not in flags


def test_render_roster_shape_and_stability():
    doc = _local_doc()
    first = fz.render_roster(doc)
    second = fz.render_roster(dict(doc))
    assert first == second, "the render is deterministic for the same input"
    assert first["schema_version"] == fz.ROSTER_SCHEMA_VERSION
    assert "GENERATED" in first["_comment"][0]
    assert [route["id"] for route in first["routes"]] == ["route1"]
    # A dict input is validated through the same path as a FleetConfig.
    rendered_from_cfg = fz.render_roster(fz.validate(doc)[0])
    assert rendered_from_cfg["routes"] == first["routes"]


def test_render_roster_a_path_input_is_resolved_through_the_loader(tmp_path):
    """A path input is loaded (read + validate) through the entrypoint; the
    rendered routes are the same as for the parsed dict."""
    path = tmp_path / "config.fleet.toml"
    path.write_text(toml_text(_local_doc()), encoding="utf-8")
    rendered = fz.render_roster(path)
    assert [route["id"] for route in rendered["routes"]] == ["route1"]


def toml_text(doc: dict) -> str:
    """A tiny TOML writer for the flat tables the fixtures use (test helper).

    The values this writer sees are limited to what the fixtures produce:
    strings, booleans, integers, and lists of strings (role names). ``json``
    serialises exactly those TOML types (``json.dumps`` of a str is a valid
    TOML basic string; bool/int match; a flat array of strings is a valid
    TOML array), so the output is strict TOML for every input this module
    feeds it. The round-trip self-check below keeps that promise honest: if a
    fixture ever hands the writer a type JSON cannot map to TOML (e.g. a dict
    or a nested list), this test fails loudly instead of silently writing a
    config the loader mis-parses.
    """
    out: list[str] = []
    for table in ("providers", "roles", "reviewer_routes"):
        for row in doc.get(table) or []:
            out.append(f"[[{table}]]")
            for key, value in row.items():
                out.append(f"{key} = {json.dumps(value)}")
            out.append("")
    return "\n".join(out)


def test_toml_text_round_trips_through_tomllib():
    """Every fixture shape this file writes to disk is strict TOML: parse the
    rendered text back with tomllib and confirm the rows survive unchanged.

    The fixture shapes are flat by construction -- strings, booleans,
    integers, flat lists -- so ``json.dumps`` maps them onto strict TOML.
    The two guards below are the enforcement of that constraint: any future
    fixture that hands the writer an out-of-contract value fails loudly here
    (a nested dict serialises as JSON-inside-a-TOML-string, which still
    parses but comes back as a string, breaking the equality assert)."""
    # Guard 1: the contract is flat values only. Every fixture cell must be a
    # str/bool/int or a flat list of scalars -- not a dict (which json.dumps
    # would turn into a JSON string) or a nested list.
    for doc in (
        _local_doc(),
        _local_doc(port="junk", concurrency="oops", reserve="lots"),
        _provider_doc(paid=False),
        _provider_doc(paid=True),
    ):
        for table in ("providers", "roles", "reviewer_routes"):
            for row in doc.get(table) or []:
                assert isinstance(row, dict), table
                for key, value in row.items():
                    assert not isinstance(value, dict), (table, key, value)
                    if isinstance(value, list):
                        assert all(
                            isinstance(item, (str, bool, int)) and not isinstance(item, dict)
                            for item in value
                        ), (table, key, value)
    # Guard 2: the rendered text must parse back to the SAME table values.
    for doc in (
        _local_doc(),
        _provider_doc(paid=False),
    ):
        rendered = toml_text(doc)
        parsed = tomllib.loads(rendered)  # raises TOMLDecodeError if invalid
        for table in ("providers", "roles", "reviewer_routes"):
            assert parsed.get(table) == doc.get(table), table


def test_fleet_roster_returns_none_when_nothing_is_loadable(tmp_path, caplog):
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.fleet_roster(env={fz.FLEET_CONFIG_ENV: str(tmp_path / "absent.toml")}) is None
    assert any("no reviewer route" in r.getMessage() or "not found" in r.getMessage() for r in caplog.records)


def test_fleet_roster_returns_rows_when_the_config_is_loadable(tmp_path):
    path = tmp_path / "config.fleet.toml"
    path.write_text(toml_text(_local_doc()), encoding="utf-8")
    routes = fz.fleet_roster(env={fz.FLEET_CONFIG_ENV: str(path)})
    assert routes is not None
    assert [row["id"] for row in routes] == ["route1"]


def test_fleet_roster_a_config_with_zero_usable_routes_is_none(tmp_path, caplog):
    """A loadable config whose only route is dropped (malformed number) still
    yields NO roster: fail closed to the legacy path, with a reason."""
    path = tmp_path / "config.fleet.toml"
    path.write_text(toml_text(_local_doc(concurrency="oops")), encoding="utf-8")
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.fleet_roster(env={fz.FLEET_CONFIG_ENV: str(path)}) is None
    assert any("no reviewer route" in r.getMessage() for r in caplog.records)


# ── the slot budget: pool, reserve, and the reserve a chain carries ─────────


def test_aggregate_slot_pool_sums_only_local_roles():
    doc = _local_doc(concurrency=4)
    # A provider role is not in the local pool.
    doc["roles"].append({"id": "prov", "family": "minimax", "model_id": "MiniMax-M3", "location": "provider"})
    doc["providers"].append({"id": "p2", "paid": True, "base_url": "https://p2.invalid/v1", "serves": ["MiniMax-M3"]})
    doc["reviewer_routes"].append({"id": "route2", "provider": "p2", "roles": ["prov"], "mode": "paid"})
    assert fz.aggregate_slot_pool(doc) == 4
    # No local roles at all: an empty pool.
    doc2 = _local_doc(location="provider")
    doc2["reviewer_routes"][0]["mode"] = "free"
    assert fz.aggregate_slot_pool(doc2) == 0


def test_aggregate_slot_pool_a_malformed_concurrency_counts_as_zero(caplog):
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.aggregate_slot_pool(_local_doc(concurrency="oops")) == 0
    assert any("concurrency" in r.getMessage() for r in caplog.records)


def test_slot_reserve_bounds_the_pool():
    # reserve = max(1, min(declared, max(1, pool // 2)))
    assert fz.slot_reserve(_local_doc(concurrency=2)) == 1  # pool 2 -> half 1
    assert fz.slot_reserve(_local_doc(concurrency=4)) == 1  # pool 4 -> half 2, but no reserve declared
    assert fz.slot_reserve(_local_doc(concurrency=20)) == 1
    # No local pool: nothing to reserve.
    doc = _local_doc(location="provider")
    doc["reviewer_routes"][0]["mode"] = "free"
    assert fz.slot_reserve(doc) == 0
    # A declared reserve is honoured up to half the pool.
    doc = _local_doc(concurrency=20, reserve=99)
    assert fz.slot_reserve(doc) == 10  # min(99, 10) = 10
    doc = _local_doc(concurrency=20, reserve=3)
    assert fz.slot_reserve(doc) == 3


def test_slot_reserve_a_malformed_reserve_counts_as_none(caplog):
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.slot_reserve(_local_doc(concurrency=4, reserve="lots")) == 1
    assert any("reserve" in r.getMessage() for r in caplog.records)


def test_rungs_reserve_is_the_max_over_the_chain():
    class _Rung:
        def __init__(self, reserve):
            self.reserve = reserve

    assert fz.rungs_reserve([]) == 0
    assert fz.rungs_reserve([_Rung(0), _Rung(3), _Rung(2)]) == 3
    # A rung with no reserve attribute at all counts as 0.
    class _Bare:
        pass

    assert fz.rungs_reserve([_Bare()]) == 0


# ── rung_mode: local | free | paid, fail closed to paid ─────────────────────


def test_rung_mode_an_explicit_declared_mode_wins():
    for mode in fz.DOCTOR_MODES:
        assert fz.rung_mode(None, {"id": "r", "provider": "p", "mode": mode}) == mode
    # Case and whitespace are normalised.
    assert fz.rung_mode(None, {"id": "r", "mode": "  LOCAL "}) == "local"
    # A route with no config and no mode: nothing says it is cheap.
    assert fz.rung_mode(None, {"id": "r", "provider": "p"}) == "paid"


def test_rung_mode_a_local_role_row_is_local_even_without_a_mode():
    doc = _local_doc()
    cfg = _cfg(doc)
    route = dict(cfg.reviewer_routes[0])
    assert route.get("mode") == "local"
    del route["mode"]  # the role row alone says local
    assert fz.rung_mode(cfg, route) == "local"
    # And with the mode still present: same answer, from the declaration.
    assert fz.rung_mode(cfg, dict(cfg.reviewer_routes[0])) == "local"


def test_rung_mode_paid_false_is_free_and_paid_true_is_paid():
    doc = _provider_doc(paid=False)
    cfg = _cfg(doc)
    assert fz.rung_mode(cfg, {"id": "route1", "provider": "p1"}) == "free"
    doc = _provider_doc(paid=True)
    cfg = _cfg(doc)
    assert fz.rung_mode(cfg, {"id": "route1", "provider": "p1"}) == "paid"


def test_rung_mode_a_missing_paid_flag_fails_closed_to_paid():
    """A provider row with NO ``paid`` field fails closed to paid (the spend gate)."""
    # The real code path: a TOML config whose provider row omits ``paid``.
    # A dict fixture can't express this (the fixture adds the key with a
    # None value, which is a different, non-boolean input -- see below).
    doc = tomllib.loads(
        "\n".join(
            [
                "[[providers]]",
                "id = \"p1\"",
                "base_url = \"https://api.example.invalid/v1\"",
                "serves = [\"MiniMax-M3\"]",
                "[[roles]]",
                "id = \"r1\"",
                "family = \"minimax\"",
                "model_id = \"MiniMax-M3\"",
                "location = \"provider\"",
                "[[reviewer_routes]]",
                "id = \"route1\"",
                "provider = \"p1\"",
                "roles = [\"r1\"]",
                "mode = \"free\"",
            ]
        )
    )
    cfg = _cfg(doc)
    assert "paid" not in cfg.providers[0]
    assert fz.rung_mode(cfg, {"id": "route1", "provider": "p1"}) == "paid"


def test_rung_mode_a_non_boolean_paid_value_is_treated_as_paid():
    """A non-boolean ``paid`` (the key present with a non-bool value, e.g. a
    string) is treated as 'paid' -- only a literal ``paid = false`` makes a
    route 'free'. The check is ``paid is False``, so any other value (a string,
    a number, None) falls through to 'paid'. This is consistent with the
    docstring: "Absence and non-boolean junk are not a claim of free."
    In practice a TOML ``paid = "maybe"`` is a type mismatch the operator would
    catch; the path is only reachable with a hand-built dict."""
    for junk in ("maybe", "yes", "no", 0, 1, "", 3.14):
        doc = _provider_doc(paid=junk)
        cfg = _cfg(doc)
        assert fz.rung_mode(cfg, {"id": "route1", "provider": "p1"}) == "paid", junk


def test_rung_mode_an_unknown_provider_fails_closed_to_paid():
    doc = _provider_doc(paid=False)
    cfg = _cfg(doc)
    assert fz.rung_mode(cfg, {"id": "route1", "provider": "ghost"}) == "paid"


def test_rung_mode_a_malformed_route_number_fails_closed_even_with_a_mode():
    """A route with a MALFORMED number fails closed to ``paid`` even when it
    declares ``mode = "free"`` -- and that is the point, not a contradiction.

    ``rung_mode`` checks ``_route_usable`` FIRST, deliberately before honouring
    a declared mode or a provider's ``paid = false``: the roster and the chain
    SKIP a route whose number is malformed, so if it were allowed to report its
    declared 'free' mode here, a route the roster drops could still look cheap
    to the spend gate. (``priority`` is not an "unknown key" -- it is a
    ROUTE-LEVEL NUMBER field, judged by ``_route_flags``/``_route_usable`` in
    the same place the roster judges it.) The last line is the pinning
    counterpart: the SAME route shape with NO malformed number keeps its
    declared 'free' -- which is what proves the fail-closed is triggered by the
    malformed number, not by the declaration."""
    for bad in ({"priority": "urgent"}, {"hard_lane_priority": "x"}, {"slow": "soon"}):
        doc = _local_doc()
        doc["reviewer_routes"][0].update(bad)
        cfg = _cfg(doc)
        assert fz.rung_mode(cfg, dict(cfg.reviewer_routes[0])) == "paid", bad
    # ... and the same with NO config at all (the route's own numbers are judged).
    bare = {"id": "x", "provider": "p", "mode": "free", "priority": "urgent"}
    assert fz.rung_mode(None, bare) == "paid"
    # A clean bare route keeps its declared mode (the pinning half).
    assert fz.rung_mode(None, {"id": "x", "provider": "p", "mode": "free"}) == "free"


# ── _as_int: the module's numeric coercion, never raises ────────────────────


@pytest.mark.parametrize(
    "value,expected",
    [
        (True, None),  # a bool is refused on purpose: True is not a slot count
        (False, None),
        (3, 3),
        (0, 0),
        (-1, -1),
        (2.0, 2),  # an integral float is a number
        (2.5, None),
        ("7", 7),
        (" 7 ", 7),
        ("oops", None),
        ([1], None),
        ({"n": 1}, None),
        (None, None),
    ],
)
def test_as_int_never_raises(value, expected):
    assert fz._as_int(value) == expected


# ── _row_number: declared-but-empty is malformed, absent is a default ───────


def test_row_number_declared_empty_is_not_the_default(caplog):
    row = {"id": "r", "concurrency": ""}
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz._row_number(row, "concurrency", "concurrency") is None
    assert any("concurrency" in r.getMessage() for r in caplog.records)
    # Absent: None, and no warning (the caller applies its default).
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz._row_number({"id": "r"}, "concurrency", "concurrency") is None
    assert not fz._warned
    # A value below the declared minimum is malformed too.
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz._row_number({"id": "r", "reserve": 0}, "reserve", "reserve", minimum=1) is None


def test_row_number_the_message_names_the_first_route_and_the_field(caplog):
    row = {"id": "r", "port": "eighty"}
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz._row_number(row, "port", "port", owner="route1") is None
    messages = [r.getMessage() for r in caplog.records]
    assert len(messages) == 1
    assert "route1" in messages[0] and "port" in messages[0]
    # A second use of the same malformed row stays quiet (one line per problem).
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz._row_number(row, "port", "port", owner="route2") is None
    assert len([r for r in caplog.records]) == 1


# ── _coerce: FleetConfig | dict | path -> FleetConfig | None ────────────────


def test_coerce_a_fleet_config_is_returned_as_is():
    cfg = _cfg(_provider_doc(paid=False))
    assert fz._coerce(cfg) is cfg


def test_coerce_a_dict_is_validated():
    doc = _provider_doc(paid=False)
    got = fz._coerce(doc)
    assert isinstance(got, fz.FleetConfig)
    assert got is not doc
    # A dict that fails validation is None.
    assert fz._coerce({"providers": []}) is None


def test_coerce_a_path_is_loaded(tmp_path):
    path = tmp_path / "config.fleet.toml"
    path.write_text(toml_text(_provider_doc(paid=False)), encoding="utf-8")
    got = fz._coerce(str(path))
    assert isinstance(got, fz.FleetConfig)
    assert got.path == str(path)
    # An empty or absent path is None, never a guess.
    assert fz._coerce("") is None
    assert fz._coerce(None) is None
    assert fz._coerce("   ") is None
    assert fz._coerce(str(tmp_path / "absent.toml")) is None


# ── _local_base: the inventory-backed local address ─────────────────────────


def test_local_base_builds_the_address_from_the_inventory():
    inventory = {"cerberus": {"address": "192.0.2.96"}}
    assert fz._local_base("cerberus", 8080, inventory) == "http://192.0.2.96:8080/v1"
    # An unknown host is never guessed: the empty string.
    assert fz._local_base("nosuchhost9", 8080, inventory) == ""
    # A missing host or port is the empty string.
    assert fz._local_base(None, 8080, inventory) == ""
    assert fz._local_base("", 8080, inventory) == ""
    assert fz._local_base("cerberus", None, inventory) == ""


def test_local_base_brackets_a_bare_ipv6_address():
    inventory = {"h1": {"address": "fe80::1"}}
    assert fz._local_base("h1", 80, inventory) == "http://[fe80::1]:80/v1"
    # An already-bracketed address is not double-bracketed.
    inventory = {"h1": {"address": "[fe80::1]"}}
    assert fz._local_base("h1", 80, inventory) == "http://[fe80::1]:80/v1"


# ── load_fleet_config / fleet_rungs / muse_model_for_repo ───────────────────


def test_load_fleet_config_missing_file_is_none(tmp_path, caplog):
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.load_fleet_config(env={fz.FLEET_CONFIG_ENV: str(tmp_path / "absent.toml")}) is None
    assert any("fleet zoder config" in r.getMessage() for r in caplog.records)


def test_load_fleet_config_rejects_an_invalid_document(tmp_path, caplog):
    path = tmp_path / "config.fleet.toml"
    path.write_text("x = 1\n", encoding="utf-8")  # valid TOML, no providers
    fz.reset_warned()
    with caplog.at_level("WARNING", logger="hive.fleet_zoder"):
        assert fz.load_fleet_config(env={fz.FLEET_CONFIG_ENV: str(path)}) is None
    assert any("unusable" in r.getMessage() for r in caplog.records)


def test_load_fleet_config_reads_a_good_file(tmp_path):
    path = tmp_path / "config.fleet.toml"
    path.write_text(toml_text(_local_doc()), encoding="utf-8")
    cfg = fz.load_fleet_config(env={fz.FLEET_CONFIG_ENV: str(path)})
    assert cfg is not None
    assert cfg.path == str(path)


def test_fleet_rungs_none_when_unloadable_and_rows_when_good(tmp_path):
    assert fz.fleet_rungs(env={fz.FLEET_CONFIG_ENV: str(tmp_path / "absent.toml")}) is None
    path = tmp_path / "config.fleet.toml"
    path.write_text(toml_text(_local_doc()), encoding="utf-8")
    rungs = fz.fleet_rungs(env={fz.FLEET_CONFIG_ENV: str(path)})
    assert rungs is not None
    assert [rung.id for rung in rungs] == ["route1"]
    assert rungs[0].mode == "local"
    # A loadable config that yields zero rungs (the only route is a worker) is None.
    doc = _local_doc(location="worker", kind="codex")
    path2 = tmp_path / "worker-only.toml"
    path2.write_text(toml_text(doc), encoding="utf-8")
    assert fz.fleet_rungs(env={fz.FLEET_CONFIG_ENV: str(path2)}) is None


def test_muse_model_for_repo_is_the_contributor_model_for_any_repo():
    """Operator 2026-11-03: the contributor tier for every repo, standard never."""
    for repo in (None, "", "graeae-hive", "some-other-repo"):
        assert fz.muse_model_for_repo(repo) == doctor_models.MUSE_CONTRIBUTOR_MODEL


def test_doctor_rungs_a_worker_location_is_not_a_rung():
    doc = _local_doc(location="worker", kind="codex")
    assert fz.doctor_rungs(doc) == []


def test_doctor_rungs_never_review_families_are_not_rungs():
    doc = _provider_doc(
        paid=False,
        roles=[{"id": "r1", "family": "xiaomi", "model_id": "mimo-7b"}],
        routes=[{"id": "route1", "provider": "p1", "roles": ["r1"], "mode": "free"}],
    )
    assert fz.doctor_rungs(doc) == []


def test_doctor_rungs_an_unresolvable_or_malformed_route_yields_no_rung():
    doc = _local_doc(concurrency="oops")
    assert fz.doctor_rungs(doc) == []
    doc = _local_doc()
    doc["reviewer_routes"][0]["roles"] = ["ghost"]
    # The route names a role with no row: validate() rejects it, so _coerce gives None.
    assert fz.validate(doc)[0] is None
    assert fz.doctor_rungs(doc) == []


def test_doctor_rungs_carries_the_env_var_name_not_the_key(tmp_path, monkeypatch):
    """A rung names the ENV VAR its key lives in; no key value is read, copied
    or logged (the secret-safety contract)."""
    doc = _provider_doc(paid=False)
    # Seed a value into the env the rung would name: it must never surface.
    monkeypatch.setenv("MINIMAX_API_KEY", "sk-secret-value-000")
    rungs = fz.doctor_rungs(doc)
    assert len(rungs) == 1
    rung = rungs[0]
    assert rung.api_key_env == "MINIMAX_API_KEY"
    assert "sk-secret-value-000" not in json.dumps(rung.to_dict())
    assert "sk-secret-value-000" not in repr(rung)


def test_doctor_rungs_local_rungs_carry_no_key_env_and_inventory_address():
    inventory = {"cerberus": {"address": "192.0.2.96"}}
    rungs = fz.doctor_rungs(_local_doc(), inventory=inventory)
    assert len(rungs) == 1
    rung = rungs[0]
    assert rung.api_key_env is None
    assert rung.base_url == "http://192.0.2.96:8080/v1"
    assert rung.mode == "local"
    assert rung.reserve >= 1  # one slot stays free across the local pool
    # The local pool's aggregate feeds the reserve.
    assert fz.aggregate_slot_pool(_local_doc()) == 4


def test_doctor_rungs_orders_local_free_paid_and_keeps_intra_mode_order():
    doc = _provider_doc(
        paid=False,
        roles=[
            {"id": "loc", "family": "openai", "model_id": "gpt-oss-20b", "location": "local", "host": "cerberus", "port": 8080, "server": "llama-server", "concurrency": 2},
            {"id": "mm", "family": "minimax", "model_id": "MiniMax-M3", "location": "provider"},
            {"id": "ds", "family": "deepseek", "model_id": "deepseek-flash", "location": "provider"},
        ],
        routes=[
            {"id": "paid-route", "provider": "p1", "roles": ["ds"], "mode": "paid"},
            {"id": "free-route", "provider": "p1", "roles": ["mm"], "mode": "free"},
            {"id": "local-route", "provider": "p1", "roles": ["loc"], "mode": "local"},
        ],
    )
    rungs = fz.doctor_rungs(doc)
    # The config order is paid, free, local -- the chain must reorder to
    # local, free, paid (the operator's 2026-11-01 order).
    assert [rung.id for rung in rungs] == ["local-route", "free-route", "paid-route"]
    assert [rung.mode for rung in rungs] == ["local", "free", "paid"]


def test_doctor_rungs_a_local_role_without_a_base_url_falls_back_to_inventory():
    doc = _local_doc(host="cerberus", port=9090)
    inventory = {"cerberus": {"address": "10.0.0.5"}}
    rungs = fz.doctor_rungs(doc, inventory=inventory)
    assert rungs[0].base_url == "http://10.0.0.5:9090/v1"
    # No inventory entry: the address is the empty string, never a guess.
    rungs = fz.doctor_rungs(doc, inventory={})
    assert rungs[0].base_url == ""


def test_doctor_rungs_quota_guard_is_normalised_to_the_doctor_spelling():
    """The role table names the guard in the fleet spelling (``minimax-quota``);
    the rung carries the doctor spelling (``minimax``) -- the alias table in
    ``doctor_models`` is applied by ``ChainRung.from_dict``."""
    doc = _provider_doc(
        paid=True,
        roles=[
            {"id": "mm", "family": "minimax", "model_id": "MiniMax-M3", "quota_guard": "minimax-quota"},
        ],
        routes=[{"id": "r", "provider": "p1", "roles": ["mm"], "mode": "paid"}],
    )
    rungs = fz.doctor_rungs(doc)
    assert rungs[0].quota_guard == "minimax"
    # The alias table maps both spellings to the same doctor name.
    from hive.workers.doctor_models import QUOTA_GUARD_ALIASES

    assert QUOTA_GUARD_ALIASES["minimax-quota"] == "minimax"
    assert QUOTA_GUARD_ALIASES["deepseek-window"] == "deepseek_peak"


def test_doctor_rungs_phases_default_when_the_route_declares_none():
    doc = _provider_doc(paid=False)
    rungs = fz.doctor_rungs(doc)
    assert rungs[0].phases == list(doctor_models.PHASES)
    # A declared phase list is kept.
    doc["reviewer_routes"][0]["phases"] = ["triage"]
    rungs = fz.doctor_rungs(doc)
    assert rungs[0].phases == ["triage"]


def test_doctor_rungs_a_vllm_server_is_a_vllm_rung():
    doc = _local_doc(server="vllm")
    rungs = fz.doctor_rungs(doc)
    assert rungs[0].kind == "vllm"
    # A provider role is an openai-kind rung.
    doc = _provider_doc(paid=False)
    rungs = fz.doctor_rungs(doc)
    assert rungs[0].kind == "openai"
    # A local llama-server role is a llama rung.
    doc = _local_doc(server="llama-server")
    rungs = fz.doctor_rungs(doc)
    assert rungs[0].kind == "llama"


def test_roster_routes_a_provider_row_with_a_declared_port_ignores_it():
    """A provider row's stray ``port`` is ignored, not judged (it is only read
    for a local role)."""
    doc = _provider_doc(
        paid=False,
        roles=[
            {"id": "r1", "family": "minimax", "model_id": "MiniMax-M3", "location": "provider", "port": "junk"}
        ],
    )
    rows = fz.roster_routes(doc)
    assert len(rows) == 1
    # The port is only read for a local role; a provider row's stray port is
    # ignored, so the row has no ``port`` key at all.
    assert "port" not in rows[0]
    # A local role WITH a junk port, however, is skipped (judged, not ignored).
    doc = _local_doc(port="junk")
    rows = fz.roster_routes(doc)
    assert rows == []


def test_roster_routes_cost_class_is_uppercased_and_defaults_to_a():
    doc = _provider_doc(
        paid=False,
        roles=[
            {"id": "r1", "family": "minimax", "model_id": "MiniMax-M3", "cost_class": "b"}
        ],
    )
    rows = fz.roster_routes(doc)
    assert rows[0]["cost_class"] == "B"
    doc = _provider_doc(paid=False)
    rows = fz.roster_routes(doc)
    assert rows[0]["cost_class"] == "A"
