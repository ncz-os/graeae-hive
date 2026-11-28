"""Characterisation: the excluded repositories (FB987)."""

from __future__ import annotations

import pytest

from hive.cp.bus_client import DEFAULT_EXCLUDE_REPOS, EXCLUDE_REPOS_ENV, excluded_repos


def test_the_default_set_is_the_three_named_repositories():
    assert frozenset({"riskyeats", "etlantis", "calliope"}) == DEFAULT_EXCLUDE_REPOS


def test_unset_is_the_default():
    assert excluded_repos({}) == DEFAULT_EXCLUDE_REPOS


def test_blank_is_the_default():
    assert excluded_repos({EXCLUDE_REPOS_ENV: ""}) == DEFAULT_EXCLUDE_REPOS
    assert excluded_repos({EXCLUDE_REPOS_ENV: "  "}) == DEFAULT_EXCLUDE_REPOS
    assert excluded_repos({EXCLUDE_REPOS_ENV: " , , "}) == DEFAULT_EXCLUDE_REPOS


def test_a_configured_name_is_added():
    assert excluded_repos({EXCLUDE_REPOS_ENV: "extra"}) == DEFAULT_EXCLUDE_REPOS | {"extra"}


def test_names_are_lower_cased():
    assert excluded_repos({EXCLUDE_REPOS_ENV: "EXTRA"}) == DEFAULT_EXCLUDE_REPOS | {"extra"}


def test_segments_are_trimmed_and_empties_dropped():
    assert excluded_repos({EXCLUDE_REPOS_ENV: " a , ,b ,, "}) == DEFAULT_EXCLUDE_REPOS | {"a", "b"}


def test_duplicates_collapse():
    assert excluded_repos({EXCLUDE_REPOS_ENV: "a,a"}) == DEFAULT_EXCLUDE_REPOS | {"a"}


def test_the_default_cannot_be_removed():
    for value in ("", "riskyeats", "extra", "ETLANTIS,extra"):
        assert excluded_repos({EXCLUDE_REPOS_ENV: value}) >= DEFAULT_EXCLUDE_REPOS


def test_naming_a_default_keeps_it():
    assert "riskyeats" in excluded_repos({EXCLUDE_REPOS_ENV: "riskyeats"})


def test_a_path_style_entry_is_kept_verbatim():
    result = excluded_repos({EXCLUDE_REPOS_ENV: "acme/extra"})
    assert "acme/extra" in result
    assert "extra" not in result


def test_a_dot_git_entry_is_kept_verbatim():
    result = excluded_repos({EXCLUDE_REPOS_ENV: "extra.git"})
    assert "extra.git" in result
    assert "extra" not in result


def test_the_result_is_a_frozenset():
    assert isinstance(excluded_repos({}), frozenset)
    assert isinstance(excluded_repos({EXCLUDE_REPOS_ENV: "extra"}), frozenset)


def test_a_non_string_value_raises_attribute_error():
    with pytest.raises(AttributeError):
        excluded_repos({EXCLUDE_REPOS_ENV: 5})


def test_the_process_environment_is_the_default_source(monkeypatch):
    monkeypatch.setenv(EXCLUDE_REPOS_ENV, "extra")
    assert "extra" in excluded_repos()


def test_the_mapping_is_not_mutated():
    env = {EXCLUDE_REPOS_ENV: " A , b "}
    excluded_repos(env)
    assert env == {EXCLUDE_REPOS_ENV: " A , b "}
