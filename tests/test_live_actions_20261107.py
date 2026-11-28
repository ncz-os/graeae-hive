"""Characterisation: the per-loop live allow-list (FB985)."""

from __future__ import annotations

from hive.cp.bus_client import (
    DEFAULT_LIVE_ACTIONS,
    DISPOSITION_LOOP,
    LIVE_ACTIONS_ENV,
    live_actions,
    loop_actions_env,
)


def test_the_documented_defaults():
    assert frozenset({"requeue_elsewhere"}) == DEFAULT_LIVE_ACTIONS
    assert DISPOSITION_LOOP == "disposition"


def test_an_unset_global_value_yields_the_default():
    assert live_actions({}) == DEFAULT_LIVE_ACTIONS


def test_a_blank_or_empty_global_value_yields_the_default():
    assert live_actions({LIVE_ACTIONS_ENV: "   "}) == DEFAULT_LIVE_ACTIONS
    assert live_actions({LIVE_ACTIONS_ENV: " , , "}) == DEFAULT_LIVE_ACTIONS


def test_the_global_value_parses_into_a_frozenset():
    result = live_actions({LIVE_ACTIONS_ENV: "requeue_elsewhere,fail_job"})
    assert result == frozenset({"requeue_elsewhere", "fail_job"})
    assert isinstance(result, frozenset)


def test_segments_are_trimmed_and_empties_dropped():
    assert live_actions({LIVE_ACTIONS_ENV: " a , ,b ,, "}) == frozenset({"a", "b"})


def test_duplicates_collapse():
    assert live_actions({LIVE_ACTIONS_ENV: "a,a,b"}) == frozenset({"a", "b"})


def test_an_action_name_is_case_sensitive():
    assert live_actions({LIVE_ACTIONS_ENV: "REQUEUE_ELSEWHERE"}) == frozenset({"REQUEUE_ELSEWHERE"})


def test_a_named_loop_reads_its_own_key():
    env = {loop_actions_env("reviewer"): "submit_review"}
    assert live_actions(env, loop="reviewer") == frozenset({"submit_review"})


def test_a_named_loop_never_inherits_the_global_list():
    env = {LIVE_ACTIONS_ENV: "requeue_elsewhere"}
    assert live_actions(env, loop="reviewer") == frozenset()


def test_a_blank_per_loop_value_is_deny_all():
    env = {loop_actions_env("placer"): "   ", LIVE_ACTIONS_ENV: "requeue_elsewhere"}
    assert live_actions(env, loop="placer") == frozenset()


def test_the_disposition_loop_falls_back_to_the_global_list():
    env = {LIVE_ACTIONS_ENV: "fail_job"}
    assert live_actions(env, loop="disposition") == frozenset({"fail_job"})


def test_the_disposition_loop_defaults_when_nothing_is_set():
    assert live_actions({}, loop="disposition") == DEFAULT_LIVE_ACTIONS


def test_a_per_loop_value_beats_the_disposition_fallback():
    env = {LIVE_ACTIONS_ENV: "fail_job", loop_actions_env("disposition"): "requeue_elsewhere"}
    assert live_actions(env, loop="disposition") == frozenset({"requeue_elsewhere"})


def test_loop_names_are_stripped():
    env = {loop_actions_env("reviewer"): "submit_review"}
    assert live_actions(env, loop="  reviewer  ") == frozenset({"submit_review"})


def test_a_capitalised_disposition_does_not_fall_back():
    env = {LIVE_ACTIONS_ENV: "fail_job"}
    assert live_actions(env, loop="Disposition") == frozenset()


def test_an_empty_loop_reads_the_global_list():
    env = {LIVE_ACTIONS_ENV: "fail_job"}
    assert live_actions(env, loop="") == frozenset({"fail_job"})
    assert live_actions(env, loop="   ") == frozenset({"fail_job"})


def test_a_falsy_non_string_loop_reads_the_global_list():
    env = {LIVE_ACTIONS_ENV: "fail_job"}
    assert live_actions(env, loop=0) == frozenset({"fail_job"})
    assert live_actions(env, loop=False) == frozenset({"fail_job"})


def test_a_non_string_loop_is_stringified():
    env = {loop_actions_env("5"): "fail_job"}
    assert live_actions(env, loop=5) == frozenset({"fail_job"})


def test_the_process_environment_is_the_default_source(monkeypatch):
    monkeypatch.setenv(LIVE_ACTIONS_ENV, "fail_job")
    assert live_actions() == frozenset({"fail_job"})


def test_the_mapping_is_not_mutated():
    env = {LIVE_ACTIONS_ENV: " a , b "}
    live_actions(env)
    assert env == {LIVE_ACTIONS_ENV: " a , b "}
