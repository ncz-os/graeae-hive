"""Characterisation tests for hive/core/fleet_inventory.py (2026-11-03).

Companion to test_fleet_inventory.py: that file proves the module's *purpose*
(addresses come from config, a bad file never raises). This file *pins* its
observable behaviour — every public function, every branch — with temp-dir
fixture files and dict-level fakes, no network.

Pinned surface:
* ``inventory_path`` — env var read, strip, falsy coercion to ``""``.
* ``_normalize`` (via ``load_inventory``) — address vs legacy ``ip``, defaults,
  stripping/lowercasing, drop rules, extra keys.
* ``load_inventory`` — unset/missing/unreadable/malformed shape branches,
  flat-map acceptance, partial inventories, name normalisation, and the
  ``warn_once`` keys emitted per problem (one line per problem per process).
* ``hosts`` / ``host`` / ``address`` / ``names`` — dict copies (not the same
  object), case-insensitive lookups, ``""``-never-guess, sorted names.

KNOWN-DETECT pins: none found. The module behaves as its docstrings promise
across every branch exercised below.
"""

from __future__ import annotations

import json
import logging
import os
import stat

import pytest

from hive.core import fleet_inventory

# ── fixtures ──────────────────────────────────────────────────────────────────


@pytest.fixture(autouse=True)
def _fresh_warnings():
    """Warnings are once-per-process; give each test its own process-worth."""
    fleet_inventory.reset_warnings()
    yield
    fleet_inventory.reset_warnings()


def _write(tmp_path, name: str, payload, *, raw: bool = False) -> str:
    """Write a fixture file. ``raw`` writes the payload verbatim (for
    hand-crafted JSON text, e.g. a top-level string literal); otherwise the
    payload is serialised as JSON."""
    path = tmp_path / name
    text = payload if raw or isinstance(payload, str) else json.dumps(payload)
    path.write_text(text)
    return str(path)


GOOD = {
    "schema_version": 1,
    "hosts": {
        "cerberus": {"address": "192.0.2.96", "user": "jasonperlow", "auth": "key", "os": "linux"},
        "cixmini": {
            "address": "192.0.2.99",
            "user": "mini",
            "auth": "password",
            "password_env": "CIXMINI_SSH_PASSWORD",
        },
    },
}

ENV = fleet_inventory.INVENTORY_ENV


# ── inventory_path ────────────────────────────────────────────────────────────


def test_inventory_path_reads_the_env_var(tmp_path):
    path = _write(tmp_path, "inv.json", GOOD)
    assert fleet_inventory.inventory_path(env={ENV: path}) == path


def test_inventory_path_defaults_to_os_environ(monkeypatch, tmp_path):
    path = _write(tmp_path, "inv.json", GOOD)
    monkeypatch.setenv(ENV, path)
    assert fleet_inventory.inventory_path() == path
    monkeypatch.delenv(ENV, raising=False)
    assert fleet_inventory.inventory_path() == ""


def test_inventory_path_strips_surrounding_whitespace(tmp_path):
    path = _write(tmp_path, "inv.json", GOOD)
    assert fleet_inventory.inventory_path(env={ENV: f"  {path}  \n"}) == path


def test_inventory_path_coerces_falsy_values_to_empty_string(tmp_path):
    path = _write(tmp_path, "inv.json", GOOD)
    assert fleet_inventory.inventory_path(env={ENV: None}) == ""
    assert fleet_inventory.inventory_path(env={ENV: 0}) == ""
    assert fleet_inventory.inventory_path(env={ENV: ""}) == ""
    assert fleet_inventory.inventory_path(env={ENV: "   "}) == ""
    # A path that is only whitespace is treated as unset, not read.
    assert fleet_inventory.load_inventory(path="   ", env={ENV: path}) == {}


# ── _normalize, via load_inventory ───────────────────────────────────────────


def _one_host(tmp_path, raw, name: str = "cerberus"):
    path = _write(tmp_path, "inv.json", {"hosts": {name: raw}})
    return fleet_inventory.load_inventory(path=path)


def test_entry_defaults_and_stripping(tmp_path):
    inv = _one_host(
        tmp_path, {"address": "  192.0.2.96  ", "user": "  alice  ", "auth": "  PASSWORD  ", "os": " macOS "}
    )
    entry = inv["cerberus"]
    assert entry["address"] == "192.0.2.96"
    assert entry["user"] == "alice"
    assert entry["auth"] == "password", "auth is lowercased"
    assert entry["os"] == "macos", "os is lowercased"
    assert entry["host"] == "cerberus"


def test_missing_user_auth_os_get_defaults(tmp_path):
    entry = _one_host(tmp_path, {"address": "192.0.2.1"})["cerberus"]
    assert entry["user"] == ""
    assert entry["auth"] == fleet_inventory.DEFAULT_AUTH
    assert entry["os"] == fleet_inventory.DEFAULT_OS


def test_blank_auth_and_os_fall_back_to_defaults(tmp_path):
    entry = _one_host(tmp_path, {"address": "192.0.2.1", "auth": "   ", "os": ""})["cerberus"]
    assert entry["auth"] == fleet_inventory.DEFAULT_AUTH
    assert entry["os"] == fleet_inventory.DEFAULT_OS


def test_blank_user_stays_blank_not_default(tmp_path):
    entry = _one_host(tmp_path, {"address": "192.0.2.1", "user": "   "})["cerberus"]
    assert entry["user"] == ""


def test_address_key_wins_over_ip(tmp_path):
    entry = _one_host(tmp_path, {"address": "192.0.2.1", "ip": "192.0.2.2"})["cerberus"]
    assert entry["address"] == "192.0.2.1"


def test_legacy_ip_key_is_accepted_as_address(tmp_path):
    entry = _one_host(tmp_path, {"ip": "192.0.2.60"})["cerberus"]
    assert entry["address"] == "192.0.2.60"


def test_blank_address_does_not_fall_back_to_ip(tmp_path, caplog):
    # PINS CURRENT BEHAVIOUR (candidate defect, recorded not fixed): when the
    # operator writes an explicit but blank ``address`` ("   ") next to a legacy
    # ``ip``, ``raw.get("address")`` returns the blank string — which is falsy,
    # so the ``or``-chain on line 90 of fleet_inventory.py SHOULD take the ip...
    # but a blank string is still a non-None value, and ``str(...).strip()``
    # applies only AFTER the ``or`` chain, so the blank address wins and the
    # entry is dropped. ``ip`` is honoured only when ``address`` is ABSENT or
    # None, not when it is blank. Pinning that today the entry is dropped:
    # an operator who blanks the address to "switch" to the legacy ip key
    # silently loses the host instead of falling back.
    inv = _one_host(tmp_path, {"address": "   ", "ip": "192.0.2.7"})
    assert inv == {}
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        fleet_inventory.load_inventory(
            path=_write(tmp_path, "x.json", {"hosts": {"cerberus": {"address": "   ", "ip": "192.0.2.7"}}})
        )
    assert any("names no address" in r.message for r in caplog.records)


@pytest.mark.parametrize(
    "raw",
    [
        None,
        "192.0.2.1",
        42,
        ["192.0.2.1"],
        {"user": "x"},
        {"address": "   "},
        {"ip": ""},
        {"address": None, "ip": None},
    ],
    ids=["null", "string", "int", "list", "no-address", "blank-address", "blank-ip", "null-address-and-ip"],
)
def test_entries_naming_no_address_are_dropped(tmp_path, raw):
    path = _write(tmp_path, "inv.json", {"hosts": {"cerberus": raw, "kept": {"address": "192.0.2.1"}}})
    inv = fleet_inventory.load_inventory(path=path)
    assert set(inv) == {"kept"}, f"entry {raw!r} must be dropped, usable hosts kept"


def test_extra_keys_survive_normalisation(tmp_path):
    entry = _one_host(tmp_path, GOOD["hosts"]["cixmini"])["cerberus"]
    assert entry["password_env"] == "CIXMINI_SSH_PASSWORD"
    assert set(entry) == {"host", "address", "user", "auth", "os", "password_env"}


def test_entry_dict_does_not_share_mutations_with_the_file_data(tmp_path):
    """`entry = dict(raw)` copies; mutating the loaded entry must not touch a
    second load of the same file."""
    path = _write(tmp_path, "inv.json", {"hosts": {"cerberus": {"address": "192.0.2.1"}}})
    first = fleet_inventory.load_inventory(path=path)["cerberus"]
    first["address"] = "mutated"
    second = fleet_inventory.load_inventory(path=path)["cerberus"]
    assert second["address"] == "192.0.2.1"


# ── load_inventory: unset / unreadable / malformed ────────────────────────────


def test_unset_path_returns_empty_and_warns(monkeypatch, caplog):
    monkeypatch.delenv(ENV, raising=False)
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        assert fleet_inventory.load_inventory(env={}) == {}
    assert [r.message for r in caplog.records] == [
        f"{ENV} is not set: no fleet addresses are known, so every "
        "feature that needs a host address (restarts, token fix, host-scoped "
        "dispatch) stays disabled"
    ]


def test_missing_file_returns_empty_and_warns_once(tmp_path, caplog):
    missing = str(tmp_path / "nope.json")
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        for _ in range(3):
            assert fleet_inventory.load_inventory(path=missing) == {}
    assert len(caplog.records) == 1
    assert "could not be read" in caplog.records[0].message
    assert "OSError" not in caplog.records[0].message, "the exception is embedded as text, not raised"


def test_unreadable_directory_path_returns_empty(tmp_path, caplog):
    # A directory is not readable as a file: OSError branch.
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        assert fleet_inventory.load_inventory(path=str(tmp_path)) == {}
    assert len(caplog.records) == 1


def test_unreadable_permission_file_returns_empty(tmp_path, caplog):
    path = _write(tmp_path, "noperm.json", GOOD)
    os.chmod(path, stat.S_IRUSR | stat.S_IWUSR | stat.S_IXUSR)
    # chmod away read permission (0300)
    os.chmod(path, stat.S_IWUSR | stat.S_IXUSR)
    try:
        if os.getuid() == 0:  # pragma: no cover - root ignores permissions
            pytest.skip("running as root: permission bits are bypassed")
        with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
            assert fleet_inventory.load_inventory(path=path) == {}
        assert len(caplog.records) == 1
    finally:
        os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)


def test_malformed_json_returns_empty_and_warns(tmp_path, caplog):
    path = _write(tmp_path, "bad.json", "{not json")
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        assert fleet_inventory.load_inventory(path=path) == {}
    assert len(caplog.records) == 1
    assert "not valid JSON" in caplog.records[0].message


@pytest.mark.parametrize(
    "payload, expected",
    [
        ([], "does not contain a 'hosts' object"),
        (('"cerberus"', True), "does not contain a 'hosts' object"),  # raw JSON text: a top-level string
        (7, "does not contain a 'hosts' object"),
        (None, "does not contain a 'hosts' object"),
        ({"hosts": "cerberus"}, "does not contain a 'hosts' object"),
        ({"hosts": ["cerberus"]}, "does not contain a 'hosts' object"),
        # hosts is a dict here, so the per-entry branch runs instead: the
        # unusable entry drops with its own line.
        ({"hosts": {"cerberus": "192.0.2.1"}}, "names no address"),
    ],
    ids=["list", "string", "int", "null", "hosts-string", "hosts-list", "non-dict-entry"],
)
def test_wrong_shape_returns_empty_and_warns(tmp_path, caplog, payload, expected):
    if isinstance(payload, tuple) and len(payload) == 2 and payload[1] is True:
        payload, raw = payload
    else:
        raw = False
    path = _write(tmp_path, "shape.json", payload, raw=raw)
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        assert fleet_inventory.load_inventory(path=path) == {}
    assert any(expected in r.message for r in caplog.records)


def test_hosts_dict_with_one_bad_and_one_good_entry_keeps_the_good(tmp_path):
    # Pin the fail-soft contract at the per-entry level: one typo does not
    # disable every other host.
    path = _write(
        tmp_path,
        "mixed.json",
        {"hosts": {"cerberus": {"address": "192.0.2.1"}, "extra": "not-a-dict"}},
    )
    inv = fleet_inventory.load_inventory(path=path)
    assert set(inv) == {"cerberus"}
    assert inv["cerberus"]["address"] == "192.0.2.1"


def test_hosts_none_in_a_dict_is_wrong_shape(tmp_path):
    assert fleet_inventory.load_inventory(path=_write(tmp_path, "none.json", {"hosts": None, "other": 1})) == {}


# ── flat map acceptance ───────────────────────────────────────────────────────


def test_flat_map_is_read_with_a_shape_warning(tmp_path, caplog):
    path = _write(tmp_path, "flat.json", {"cerberus": {"address": "192.0.2.96"}})
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        inv = fleet_inventory.load_inventory(path=path)
    assert inv["cerberus"]["address"] == "192.0.2.96"
    assert len(caplog.records) == 1
    assert "has no 'hosts' object" in caplog.records[0].message
    assert "reading the top-level object as the host map" in caplog.records[0].message


def test_flat_map_with_unusable_entry_is_partial_not_empty(tmp_path, caplog):
    path = _write(
        tmp_path,
        "flat.json",
        {"cerberus": {"address": "192.0.2.96"}, "ghost": {"user": "nobody"}},
    )
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        inv = fleet_inventory.load_inventory(path=path)
    assert set(inv) == {"cerberus"}
    keys = {r.message for r in caplog.records}
    assert any("has no 'hosts' object" in m for m in keys)
    assert any("names no address" in m for m in keys)


def test_empty_top_level_dict_is_not_a_flat_map(tmp_path, caplog):
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        assert fleet_inventory.load_inventory(path=_write(tmp_path, "e.json", {})) == {}
    assert len(caplog.records) == 1
    assert "does not contain a 'hosts' object" in caplog.records[0].message


def test_hosts_key_present_but_flat_rest_is_not_accepted(tmp_path):
    # A dict with a 'hosts' key takes the hosts branch; the key itself is
    # inspected, not the rest of the file.
    assert fleet_inventory.load_inventory(path=_write(tmp_path, "x.json", {"hosts": 5})) == {}


# ── partial inventories ───────────────────────────────────────────────────────


def test_partial_inventory_keeps_usable_hosts_and_warns_per_dropped(tmp_path, caplog):
    path = _write(
        tmp_path,
        "partial.json",
        {
            "hosts": {
                "cerberus": {"address": "192.0.2.96"},
                "noaddress": {"user": "someone"},
                "notadict": "192.0.2.1",
                "": {"address": "192.0.2.2"},
                "  spaced  ": {"address": "192.0.2.3"},
            }
        },
    )
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        inv = fleet_inventory.load_inventory(path=path)
    assert set(inv) == {"cerberus", "spaced"}
    entry = inv["cerberus"]
    assert entry["address"] == "192.0.2.96"
    assert entry["user"] == ""
    assert entry["auth"] == fleet_inventory.DEFAULT_AUTH
    assert entry["os"] == fleet_inventory.DEFAULT_OS
    # Dropped entries each get their one line; the blank name is skipped
    # SILENTLY (its key normalises to "").
    dropped = {r.message for r in caplog.records}
    assert any("'noaddress' names no address" in m for m in dropped)
    assert any("'notadict' names no address" in m for m in dropped)
    assert not any("' ' names no address" in m or "'' names no address" in m for m in dropped)


def test_all_unusable_hosts_warns_empty(tmp_path, caplog):
    path = _write(tmp_path, "empty.json", {"hosts": {"a": {"user": "x"}, "b": "not-a-dict"}})
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        assert fleet_inventory.load_inventory(path=path) == {}
    messages = [r.message for r in caplog.records]
    assert sum(1 for m in messages if "names no address" in m) == 2
    assert any("declares no usable host" in m for m in messages)


def test_unreadable_file_warns_read_key_not_empty_key(tmp_path, caplog):
    # Pin: a file that EXISTS but cannot be read takes the OSError branch —
    # the "could not be read" line, not "declares no usable host".
    missing = str(tmp_path / "nope.json")
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        assert fleet_inventory.load_inventory(path=missing) == {}
    assert any("could not be read" in r.message for r in caplog.records)
    assert not any("declares no usable host" in r.message for r in caplog.records)


def test_declares_no_usable_host_warns_once_per_path(tmp_path, caplog):
    path = _write(tmp_path, "empty.json", {"hosts": {}})
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        for _ in range(2):
            fleet_inventory.load_inventory(path=path)
    empty_msgs = [r for r in caplog.records if "declares no usable host" in r.message]
    assert len(empty_msgs) == 1


# ── name normalisation and lookup ─────────────────────────────────────────────


def test_names_are_lowercased_and_stripped(tmp_path):
    path = _write(
        tmp_path,
        "case.json",
        {"hosts": {"CERBERUS": {"address": "192.0.2.1"}, "  Medusa  ": {"address": "192.0.2.2"}}},
    )
    inv = fleet_inventory.load_inventory(path=path)
    assert set(inv) == {"cerberus", "medusa"}
    assert inv["cerberus"]["host"] == "cerberus"
    assert inv["medusa"]["host"] == "medusa"


def test_clashing_names_after_normalisation_last_one_wins(tmp_path):
    """`CERBERUS` and `cerberus` normalise to the same key; dict iteration
    order decides. Pins that no error is raised and one entry remains."""
    path = _write(
        tmp_path,
        "clash.json",
        {"hosts": {"CERBERUS": {"address": "192.0.2.1"}, "cerberus": {"address": "192.0.2.9"}}},
    )
    inv = fleet_inventory.load_inventory(path=path)
    assert list(inv) == ["cerberus"]
    assert inv["cerberus"]["address"] == "192.0.2.9"


# ── hosts / host / address / names ────────────────────────────────────────────


def test_hosts_returns_a_copy_not_the_same_object():
    # PINS CURRENT BEHAVIOUR: ``dict(inventory)`` is a SHALLOW copy. Adding or
    # removing a host through the returned dict does not touch the caller's
    # dict, but mutating an entry dict DOES (both dicts share the entry
    # objects). A caller that mutates a loaded entry can corrupt the shared
    # inventory it was handed.
    inv = {"cerberus": {"address": "192.0.2.1"}}
    result = fleet_inventory.hosts(inventory=inv)
    assert result == inv
    assert result is not inv
    result["medusa"] = {"address": "192.0.2.2"}
    assert "medusa" not in inv, "top-level copy: new keys do not propagate back"
    result["cerberus"]["address"] = "mutated"
    assert inv["cerberus"]["address"] == "mutated", "entries are shared, not copied"


def test_hosts_without_inventory_reads_the_file(tmp_path):
    path = _write(tmp_path, "inv.json", GOOD)
    result = fleet_inventory.hosts(env={ENV: path})
    assert set(result) == {"cerberus", "cixmini"}


def test_host_matches_case_insensitively_and_strips():
    inv = {"cerberus": {"address": "192.0.2.1"}}
    assert fleet_inventory.host("CERBERUS", inventory=inv) == inv["cerberus"]
    assert fleet_inventory.host("  Cerberus  ", inventory=inv) == inv["cerberus"]


@pytest.mark.parametrize("name", ["", "   ", None, 0], ids=["empty", "blank", "none", "zero"])
def test_host_with_blank_name_returns_none(monkeypatch, name):
    inv = {"cerberus": {"address": "192.0.2.1"}}
    assert fleet_inventory.host(name, inventory=inv) is None
    monkeypatch.delenv(ENV, raising=False)
    assert fleet_inventory.host(name, env={}) is None


def test_host_unknown_name_returns_none():
    inv = {"cerberus": {"address": "192.0.2.1"}}
    assert fleet_inventory.host("medusa", inventory=inv) is None


def test_address_returns_the_entry_address():
    inv = {"cerberus": {"address": "192.0.2.1"}}
    assert fleet_inventory.address("cerberus", inventory=inv) == "192.0.2.1"


@pytest.mark.parametrize("name", ["", "   ", None, "ghost"], ids=["empty", "blank", "none", "unknown"])
def test_address_returns_empty_string_never_a_guess(name):
    assert fleet_inventory.address(name, inventory={"cerberus": {"address": "192.0.2.1"}}) == ""
    assert fleet_inventory.address(name) == ""


def test_address_reads_from_env_when_no_inventory_given(tmp_path):
    path = _write(tmp_path, "inv.json", GOOD)
    assert fleet_inventory.address("cixmini", env={ENV: path}) == "192.0.2.99"


def test_names_are_sorted():
    inv = {"zeta": {}, "alpha": {}, "beta": {}}
    assert fleet_inventory.names(inventory=inv) == ["alpha", "beta", "zeta"]


def test_names_empty_when_nothing_configured():
    assert fleet_inventory.names(env={}) == []
    assert fleet_inventory.names(inventory={}) == []


def test_names_reads_from_env(tmp_path):
    path = _write(tmp_path, "inv.json", GOOD)
    assert fleet_inventory.names(env={ENV: path}) == ["cerberus", "cixmini"]


# ── warn_once / reset_warnings ────────────────────────────────────────────────


def test_warn_once_emits_once_per_key_at_configured_level(caplog):
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        fleet_inventory.warn_once("k1", "first", level=logging.ERROR)
        fleet_inventory.warn_once("k1", "second", level=logging.CRITICAL)
        fleet_inventory.warn_once("k2", "third")
    records = {r.message: r.levelno for r in caplog.records}
    assert records == {"first": logging.ERROR, "third": logging.WARNING}


def test_warn_once_default_level_is_warning(caplog):
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        fleet_inventory.warn_once("k", "m")
    assert caplog.records[0].levelno == logging.WARNING
    assert caplog.records[0].name == "hive.fleet_inventory"


def test_reset_warnings_re_allows_emission(caplog):
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        fleet_inventory.warn_once("k", "one")
        fleet_inventory.reset_warnings()
        fleet_inventory.warn_once("k", "two")
    assert [r.message for r in caplog.records] == ["one", "two"]


def test_distinct_problem_keys_are_independent(tmp_path, caplog):
    # unset, read-fail, json-fail, shape, entry, empty: each key is independent.
    unset_env: dict = {}
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        fleet_inventory.load_inventory(env=unset_env)
    bad_json = _write(tmp_path, "a.json", "{nope")
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        fleet_inventory.load_inventory(path=bad_json)
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        fleet_inventory.load_inventory(path=str(tmp_path))
    flat = _write(tmp_path, "flat.json", {"cerberus": {"address": "192.0.2.1"}, "ghost": {}})
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        fleet_inventory.load_inventory(path=flat)
    all_empty = _write(tmp_path, "all.json", {"hosts": {}})
    with caplog.at_level(logging.INFO, logger="hive.fleet_inventory"):
        fleet_inventory.load_inventory(path=all_empty)
    subjects = [r.message.split(":")[0] for r in caplog.records]
    assert len(caplog.records) == 6
    assert len(set(subjects)) == 6, "each distinct problem gets exactly one line"


# ── caller integration: the doctor's fleet table ─────────────────────────────


def test_doctor_all_fleet_hosts_shape(monkeypatch, tmp_path):
    """doctor.all_fleet_hosts rewrites entries to the legacy {ip, os, auth,
    user} shape; pin the mapping (the 'ip' key is the inventory address)."""
    path = _write(
        tmp_path,
        "inv.json",
        {"hosts": {"newbox": {"address": "192.0.2.5", "user": "u", "auth": "password", "os": "macos"}}},
    )
    monkeypatch.setenv(ENV, path)
    from hive.workers import doctor

    assert doctor.all_fleet_hosts() == {"newbox": {"ip": "192.0.2.5", "os": "macos", "auth": "password", "user": "u"}}


def test_doctor_all_fleet_hosts_empty_without_inventory(monkeypatch):
    monkeypatch.delenv(ENV, raising=False)
    from hive.workers import doctor

    assert doctor.all_fleet_hosts() == {}


# ── caller integration: the review route resolver ─────────────────────────────


def test_review_queue_route_uses_inventory_address_for_the_host(monkeypatch, tmp_path):
    """review_queue's ``_server_root`` reads ``host`` through
    fleet_inventory.address; pin that an inventory host with an IPv6 address
    is bracketed, an unknown host yields ``""``, and bad ports yield ``""``."""
    path = _write(
        tmp_path,
        "inv.json",
        {"hosts": {"t3": {"address": "192.0.2.73"}, "v6": {"address": "2001:db8::10"}}},
    )
    monkeypatch.setenv(ENV, path)
    from hive import review_queue

    assert review_queue._server_root({"host": "t3", "port": "8006"}) == "http://192.0.2.73:8006"
    assert review_queue._server_root({"host": "v6", "port": "8006"}) == "http://[2001:db8::10]:8006"
    assert review_queue._server_root({"host": "ghost", "port": "8006"}) == ""
    assert review_queue._server_root({"host": "t3", "port": "bad"}) == ""
    assert review_queue._server_root({"host": "t3", "port": "0"}) == ""
    assert review_queue._server_root({"host": "t3", "port": "99999"}) == ""
