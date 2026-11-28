"""Characterisation: env access and the actor urn (FB983)."""

from __future__ import annotations

import os

import pytest

from hive.cp.bus_client import ACTOR_URN_ENV, _env, actor_urn


def test_the_env_constant_is_documented():
    assert ACTOR_URN_ENV == "HIVE_CP_ACTOR_URN"


def test_env_defaults_to_the_process_environment():
    assert _env(None) is os.environ


def test_env_returns_the_given_mapping_unchanged():
    env = {"HIVE_CP_ACTOR_URN": "urn:x"}
    assert _env(env) is env


def test_env_returns_an_empty_mapping_as_is():
    env: dict[str, str] = {}
    assert _env(env) is env


def test_env_does_not_validate_its_argument():
    for value in (5, "env", ["A"]):
        assert _env(value) is value


def test_actor_urn_reads_the_process_environment(monkeypatch):
    monkeypatch.setenv(ACTOR_URN_ENV, "  urn:hive:actor:x  ")
    assert actor_urn() == "urn:hive:actor:x"


def test_actor_urn_is_empty_when_unset():
    assert actor_urn({}) == ""


def test_actor_urn_is_empty_when_blank():
    assert actor_urn({ACTOR_URN_ENV: ""}) == ""
    assert actor_urn({ACTOR_URN_ENV: " \t\n "}) == ""


def test_actor_urn_is_stripped():
    assert actor_urn({ACTOR_URN_ENV: "  urn:x  "}) == "urn:x"


def test_actor_urn_keeps_case_and_punctuation():
    value = "URN:Hive:actor:Build-7@host"
    assert actor_urn({ACTOR_URN_ENV: value}) == value


def test_actor_urn_ignores_other_keys():
    assert actor_urn({"HIVE_CP_LIVE_ACTIONS": "requeue_elsewhere"}) == ""


def test_actor_urn_does_not_mutate_the_mapping():
    env = {ACTOR_URN_ENV: " urn:x "}
    assert actor_urn(env) == "urn:x"
    assert env == {ACTOR_URN_ENV: " urn:x "}


def test_actor_urn_carries_no_secret():
    env = {ACTOR_URN_ENV: "urn:hive:actor:x", "HIVE_BUS_TOKEN": "s3cret-token"}
    urn = actor_urn(env)
    assert urn == "urn:hive:actor:x"
    assert "s3cret-token" not in urn


def test_actor_urn_is_deterministic():
    env = {ACTOR_URN_ENV: "urn:x"}
    assert actor_urn(env) == actor_urn(env)


def test_a_non_string_value_raises_attribute_error():
    with pytest.raises(AttributeError):
        actor_urn({ACTOR_URN_ENV: 123})


def test_falsy_non_string_values_collapse_to_empty():
    for value in (None, 0, False):
        assert actor_urn({ACTOR_URN_ENV: value}) == ""
