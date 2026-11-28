"""Characterisation: `bus_backend` (FB915).

`HIVE_BACKEND` as the factory reads it: stripped, lowercased, and `sqlite` when
unset or empty.
"""

from __future__ import annotations

import pytest

from hive.cp.store import bus_backend

BACKEND_ENV = "HIVE_BACKEND"


@pytest.mark.parametrize("environ", [{}, {BACKEND_ENV: None}, {BACKEND_ENV: ""}, {BACKEND_ENV: "   "}])
def test_unset_or_empty_is_the_sqlite_default(environ):
    assert bus_backend(environ) == "sqlite"


@pytest.mark.parametrize(
    ("value", "backend"),
    [
        ("sqlite", "sqlite"),
        ("SQLITE", "sqlite"),
        (" SQLite ", "sqlite"),
        ("file", "file"),
        ("FILE", "file"),
        (" File ", "file"),
    ],
)
def test_the_documented_values_map_as_documented(value, backend):
    assert bus_backend({BACKEND_ENV: value}) == backend


@pytest.mark.parametrize("value", ["oracle", "postgres", "sqLite2", "my backend"])
def test_an_unknown_value_is_returned_verbatim(value):
    assert bus_backend({BACKEND_ENV: value}) == value.lower()


def test_an_unknown_value_is_neither_refused_nor_defaulted():
    assert bus_backend({BACKEND_ENV: "oracle"}) == "oracle"
    assert bus_backend({BACKEND_ENV: "oracle"}) != "sqlite"


def test_an_explicit_mapping_ignores_the_environment(monkeypatch):
    monkeypatch.setenv(BACKEND_ENV, "file")
    assert bus_backend({}) == "sqlite"
    assert bus_backend({"OTHER": "file"}) == "sqlite"


def test_none_reads_the_environment(monkeypatch):
    monkeypatch.setenv(BACKEND_ENV, "file")
    assert bus_backend() == "file"


def test_unrelated_keys_are_ignored():
    assert bus_backend({"SOMETHING_ELSE": "oracle"}) == "sqlite"


@pytest.mark.parametrize("value", ["sqlite", "file", "ORACLE", "  x  ", None, ""])
def test_the_result_is_a_non_empty_string(value):
    result = bus_backend({BACKEND_ENV: value})
    assert isinstance(result, str)
    assert result


@pytest.mark.parametrize("value", [42, True])
def test_a_non_string_value_raises(value):
    with pytest.raises(AttributeError):
        bus_backend({BACKEND_ENV: value})


def test_the_environment_value_is_only_trimmed_at_the_ends():
    assert bus_backend({BACKEND_ENV: "my backend"}) == "my backend"


def test_an_empty_string_value_means_the_default():
    assert bus_backend({BACKEND_ENV: "  "}) == "sqlite"
