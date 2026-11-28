"""Characterisation: the placer's id de-duplication (FB962)."""

from __future__ import annotations

import pytest

from hive.cp.placer_bus import _unique_ids


class _Ident:
    def __str__(self):
        return "ident-1"


def test_duplicates_collapse_keeping_the_first_order():
    assert _unique_ids(["a", "b", "a", "c", "b"]) == ["a", "b", "c"]


def test_the_result_is_a_list():
    assert isinstance(_unique_ids(["a"]), list)
    assert _unique_ids(["a"]) == ["a"]


def test_an_empty_input_gives_an_empty_list():
    assert _unique_ids([]) == []


def test_an_empty_string_is_kept():
    assert _unique_ids(["", "a", ""]) == ["", "a"]


def test_none_becomes_the_text_none():
    assert _unique_ids([None]) == ["None"]
    assert _unique_ids([None, "None"]) == ["None"]


def test_numbers_are_stringified():
    assert _unique_ids([1, "1", 2, 1]) == ["1", "2"]


def test_the_string_conversion_is_used():
    assert _unique_ids([_Ident(), "ident-1"]) == ["ident-1"]


def test_bytes_are_converted_by_repr():
    assert _unique_ids([b"a"]) == [str(b"a")]


@pytest.mark.parametrize("values", [("a", "b", "a"), ("a", "b", "a")])
def test_ordered_iterables_keep_their_order(values):
    assert _unique_ids(values) == ["a", "b"]


def test_a_generator_is_accepted():
    assert _unique_ids(job_id for job_id in ["a", "b", "a"]) == ["a", "b"]


def test_a_set_keeps_only_membership():
    assert sorted(_unique_ids({"a", "b"})) == ["a", "b"]


def test_whitespace_and_unicode_are_preserved():
    assert _unique_ids([" a", "a", "é"]) == [" a", "a", "é"]


def test_the_function_is_idempotent():
    once = _unique_ids(["b", "a", "b"])
    assert _unique_ids(once) == once
