"""Characterisation: the live cooldown (FB986)."""

from __future__ import annotations

import math

from hive.cp.bus_client import DEFAULT_LIVE_COOLDOWN_S, LIVE_COOLDOWN_ENV, live_cooldown_s


def test_the_default_constant():
    assert DEFAULT_LIVE_COOLDOWN_S == 1800.0


def test_unset_is_the_default():
    assert live_cooldown_s({}) == 1800.0


def test_blank_is_the_default():
    assert live_cooldown_s({LIVE_COOLDOWN_ENV: ""}) == 1800.0
    assert live_cooldown_s({LIVE_COOLDOWN_ENV: "   "}) == 1800.0


def test_a_value_is_parsed_as_seconds():
    assert live_cooldown_s({LIVE_COOLDOWN_ENV: "60"}) == 60.0
    assert live_cooldown_s({LIVE_COOLDOWN_ENV: "0.5"}) == 0.5
    assert live_cooldown_s({LIVE_COOLDOWN_ENV: "1e3"}) == 1000.0


def test_zero_is_honoured():
    value = live_cooldown_s({LIVE_COOLDOWN_ENV: "0"})
    assert value == 0.0
    assert value >= 0


def test_surrounding_whitespace_is_stripped():
    assert live_cooldown_s({LIVE_COOLDOWN_ENV: " 90 "}) == 90.0


def test_a_negative_value_falls_back_to_the_default():
    assert live_cooldown_s({LIVE_COOLDOWN_ENV: "-1"}) == 1800.0


def test_a_non_numeric_value_falls_back_to_the_default():
    assert live_cooldown_s({LIVE_COOLDOWN_ENV: "soon"}) == 1800.0


def test_a_missing_value_falls_back_to_the_default():
    assert live_cooldown_s({LIVE_COOLDOWN_ENV: None}) == 1800.0


def test_the_result_is_a_float():
    assert isinstance(live_cooldown_s({LIVE_COOLDOWN_ENV: "60"}), float)
    assert isinstance(live_cooldown_s({}), float)


def test_infinity_is_accepted_unbounded():
    value = live_cooldown_s({LIVE_COOLDOWN_ENV: "inf"})
    assert math.isinf(value)
    assert value > 0


def test_nan_falls_back_to_the_default():
    assert live_cooldown_s({LIVE_COOLDOWN_ENV: "nan"}) == 1800.0


def test_the_process_environment_is_the_default_source(monkeypatch):
    monkeypatch.setenv(LIVE_COOLDOWN_ENV, "120")
    assert live_cooldown_s() == 120.0


def test_the_mapping_is_not_mutated():
    env = {LIVE_COOLDOWN_ENV: " 30 "}
    assert live_cooldown_s(env) == 30.0
    assert env == {LIVE_COOLDOWN_ENV: " 30 "}
