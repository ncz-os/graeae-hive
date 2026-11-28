"""Characterisation: `probe_outcome` (FB893).

A by-id read's HTTP status mapped to one of three probe outcomes: `gone` only
for a literal 404, `present` for any 2xx, `unreadable` for everything else.
"""

from __future__ import annotations

import pytest

from hive.cp.ghost_rows import GONE, PRESENT, UNREADABLE, probe_outcome


def test_a_404_is_gone():
    assert probe_outcome(404) == GONE


@pytest.mark.parametrize("status", [200, 201, 204, 206, 299])
def test_any_2xx_is_present(status):
    assert probe_outcome(status) == PRESENT


@pytest.mark.parametrize("status", [400, 401, 403, 405, 410, 429, 500, 502, 503])
def test_other_4xx_and_5xx_are_unreadable(status):
    assert probe_outcome(status) == UNREADABLE


@pytest.mark.parametrize("status", [0, 1, 99, 199, 300, 301, 304, 999, -1])
def test_non_2xx_non_404_statuses_are_unreadable(status):
    assert probe_outcome(status) == UNREADABLE


def test_no_response_is_unreadable_never_gone():
    assert probe_outcome(None) == UNREADABLE


def test_the_2xx_window_boundaries_are_inclusive():
    assert probe_outcome(200) == PRESENT
    assert probe_outcome(299) == PRESENT
    assert probe_outcome(199) == UNREADABLE
    assert probe_outcome(300) == UNREADABLE


def test_only_404_is_ever_gone():
    for status in (400, 401, 403, 405, 410, 429, 500, 503, 200, 204, None, 0):
        assert probe_outcome(status) != GONE


def test_the_module_constants_are_returned_unchanged():
    assert probe_outcome(404) is GONE
    assert probe_outcome(200) is PRESENT
    assert probe_outcome(None) is UNREADABLE


def test_the_outcome_is_always_one_of_the_three():
    for status in (None, 0, 200, 204, 299, 300, 404, 410, 500, 999):
        assert probe_outcome(status) in {GONE, PRESENT, UNREADABLE}


def test_a_float_404_is_gone():
    assert probe_outcome(404.0) == GONE


def test_a_string_status_raises_instead_of_being_classified():
    with pytest.raises(TypeError):
        probe_outcome("404")
    with pytest.raises(TypeError):
        probe_outcome("200")


def test_booleans_are_not_status_codes():
    assert probe_outcome(True) == UNREADABLE
    assert probe_outcome(False) == UNREADABLE
