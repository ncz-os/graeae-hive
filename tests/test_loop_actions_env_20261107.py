"""Characterisation: the per-loop action env key (FB984)."""

from __future__ import annotations

from hive.cp.bus_client import LIVE_ACTIONS_ENV, live_actions, loop_actions_env


def test_the_prefix_is_the_live_actions_constant():
    assert LIVE_ACTIONS_ENV == "HIVE_CP_LIVE_ACTIONS"
    assert loop_actions_env("reviewer") == f"{LIVE_ACTIONS_ENV}_REVIEWER"


def test_a_documented_loop_name():
    assert loop_actions_env("reviewer") == "HIVE_CP_LIVE_ACTIONS_REVIEWER"
    assert loop_actions_env("placer") == "HIVE_CP_LIVE_ACTIONS_PLACER"


def test_case_is_normalised_to_upper():
    assert loop_actions_env("Reviewer") == "HIVE_CP_LIVE_ACTIONS_REVIEWER"
    assert loop_actions_env("REVIEWER") == "HIVE_CP_LIVE_ACTIONS_REVIEWER"


def test_surrounding_whitespace_is_stripped():
    assert loop_actions_env("  placer \t") == "HIVE_CP_LIVE_ACTIONS_PLACER"
    assert loop_actions_env("\nreviewer\n") == "HIVE_CP_LIVE_ACTIONS_REVIEWER"


def test_inner_characters_are_not_sanitised():
    assert loop_actions_env("my loop") == "HIVE_CP_LIVE_ACTIONS_MY LOOP"
    assert loop_actions_env("disposition.v2") == "HIVE_CP_LIVE_ACTIONS_DISPOSITION.V2"
    assert loop_actions_env("merge-train") == "HIVE_CP_LIVE_ACTIONS_MERGE-TRAIN"


def test_an_empty_loop_yields_a_trailing_underscore():
    assert loop_actions_env("") == "HIVE_CP_LIVE_ACTIONS_"
    assert loop_actions_env("   ") == "HIVE_CP_LIVE_ACTIONS_"


def test_a_missing_loop_yields_a_trailing_underscore():
    assert loop_actions_env(None) == "HIVE_CP_LIVE_ACTIONS_"


def test_a_falsy_non_string_yields_a_trailing_underscore():
    assert loop_actions_env(0) == "HIVE_CP_LIVE_ACTIONS_"
    assert loop_actions_env(False) == "HIVE_CP_LIVE_ACTIONS_"


def test_non_strings_are_stringified():
    assert loop_actions_env(5) == "HIVE_CP_LIVE_ACTIONS_5"


def test_unicode_is_uppercased():
    assert loop_actions_env("réviewer") == "HIVE_CP_LIVE_ACTIONS_RÉVIEWER"


def test_the_result_always_carries_the_prefix():
    for loop in ("a", "B", "", None, "x y"):
        assert loop_actions_env(loop).startswith(f"{LIVE_ACTIONS_ENV}_")


def test_the_unsuffixed_key_is_never_returned():
    for loop in ("disposition", "", None):
        assert loop_actions_env(loop) != LIVE_ACTIONS_ENV


def test_the_key_round_trips_through_live_actions():
    key = loop_actions_env("reviewer")
    assert live_actions({key: "requeue_elsewhere"}, loop="reviewer") == frozenset({"requeue_elsewhere"})
    assert live_actions({key: "requeue_elsewhere, fail_job"}, loop="reviewer") == frozenset(
        {"requeue_elsewhere", "fail_job"}
    )


def test_the_helper_is_deterministic():
    assert loop_actions_env("x") == loop_actions_env("x")
