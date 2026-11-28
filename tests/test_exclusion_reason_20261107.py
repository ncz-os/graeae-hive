"""Characterisation: the lane-B exclusion reason (FB989)."""

from __future__ import annotations

from hive.cp.bus_client import LANE_B_REASON, exclusion_reason

REASON = "lane_b_excluded"


def test_the_reason_constant():
    assert LANE_B_REASON == REASON


def test_a_row_whose_repo_is_excluded():
    assert exclusion_reason({"repo": "riskyeats"}) == REASON


def test_the_repo_is_tokenised_before_the_comparison():
    for value in ("RiskyEats", "acme/riskyeats", "riskyeats.git", "  riskyeats "):
        assert exclusion_reason({"repo": value}) == REASON


def test_a_permitted_row():
    assert exclusion_reason({"repo": "graeae-hive", "head_branch": "main"}) == ""


def test_a_non_mapping_row_is_permitted():
    for value in (None, [], "riskyeats", 5, object()):
        assert exclusion_reason(value) == ""


def test_an_empty_row_is_permitted():
    assert exclusion_reason({}) == ""


def test_the_branch_names_the_lane():
    assert exclusion_reason({"head_branch": "riskyeats/hv-1"}) == REASON


def test_the_branch_is_lower_cased():
    assert exclusion_reason({"head_branch": "RISKYEATS/HV-1"}) == REASON


def test_a_hyphen_suffix_does_not_match():
    assert exclusion_reason({"head_branch": "riskyeats-fork/hv-1"}) == ""


def test_an_underscore_suffix_does_not_match():
    assert exclusion_reason({"head_branch": "riskyeats_fork/hv-1"}) == ""


def test_a_word_prefix_does_not_match():
    assert exclusion_reason({"head_branch": "xriskyeats/hv-1"}) == ""


def test_the_project_field():
    assert exclusion_reason({"project": "riskyeats"}) == REASON


def test_the_description_preamble():
    assert exclusion_reason({"description": "REPO: riskyeats ssh://host/path"}) == REASON


def test_a_declaration_beyond_the_prefix_window_is_ignored():
    description = "x" * 800 + " REPO: riskyeats"
    assert exclusion_reason({"description": description}) == ""


def test_the_branch_is_read_when_the_repo_is_not_excluded():
    assert exclusion_reason({"repo": "graeae-hive", "head_branch": "riskyeats/hv-1"}) == REASON


def test_an_added_exclusion_is_honoured():
    env = {"HIVE_CP_LIVE_EXCLUDE_REPOS": "extra"}
    assert exclusion_reason({"repo": "extra"}, env) == REASON


def test_the_result_is_only_the_reason_or_empty():
    for row in ({}, {"repo": "x"}, {"head_branch": "riskyeats/1"}, {"project": "x"}):
        assert exclusion_reason(row) in {"", REASON}


def test_the_check_is_pure_and_deterministic():
    row = {"repo": "riskyeats", "head_branch": "main"}
    before = dict(row)
    assert exclusion_reason(row) == exclusion_reason(row) == REASON
    assert row == before


def test_a_repo_with_a_trailing_slash_falls_through():
    assert exclusion_reason({"repo": "riskyeats/"}) == ""
