"""Characterisation: `doctor.parse_doctor_response` (FB860).

The parser is the only door from model prose to an action dict, so it is pinned
twice: the documented shapes it accepts, and the safety property that no
truncation or corruption of a DESTRUCTIVE payload yields that action. The
destructive set is read from `doctor_gates.DESTRUCTIVE_ACTIONS`, not guessed.
"""

from __future__ import annotations

import inspect
import json

import pytest

from hive.workers import doctor
from hive.workers.doctor_gates import DESTRUCTIVE_ACTIONS

PARSE = doctor.parse_doctor_response

DECISION = {
    "action_type": "escalate",
    "confidence": 1.0,
    "reason": "disk full on TYDEUS",
    "evidence_quote": "No space left on device",
}
DESTRUCTIVE = {"action_type": "dispatch_codex_fix", "confidence": 1.0, "reason": "residue"}
DESTRUCTIVE_TEXT = json.dumps(DESTRUCTIVE)

assert DESTRUCTIVE["action_type"] in DESTRUCTIVE_ACTIONS


def destructive(result) -> bool:
    return isinstance(result, dict) and result.get("action_type") in DESTRUCTIVE_ACTIONS


# ── the documented shapes ─────────────────────────────────────────────────


def test_a_bare_object_parses_to_an_equal_dict():
    assert PARSE(DESTRUCTIVE_TEXT) == DESTRUCTIVE


def test_every_documented_field_survives():
    assert PARSE(json.dumps(DECISION)) == DECISION


def test_whitespace_around_the_object_is_irrelevant():
    assert PARSE("  \n\t" + DESTRUCTIVE_TEXT + "\n\t ") == DESTRUCTIVE


def test_an_empty_object_is_returned_rather_than_rejected():
    assert PARSE("{}") == {}


@pytest.mark.parametrize("text", ["", "   ", "\n\t ", None, False, 0])
def test_falsy_input_returns_none(text):
    assert PARSE(text) is None


@pytest.mark.parametrize("text", ["42", "true", "false", "null", '"a string"', "[]"])
def test_a_non_object_document_returns_none(text):
    assert PARSE(text) is None


def test_a_json_fence_is_parsed():
    assert PARSE("```json\n" + DESTRUCTIVE_TEXT + "\n```") == DESTRUCTIVE


def test_an_unlabelled_fence_is_parsed():
    assert PARSE("```\n" + DESTRUCTIVE_TEXT + "\n```") == DESTRUCTIVE


def test_an_uppercase_fence_label_is_parsed():
    assert PARSE("```JSON\n" + DESTRUCTIVE_TEXT + "\n```") == DESTRUCTIVE


def test_a_language_labelled_fence_still_parses_through_the_brace_span():
    assert PARSE("```yaml\n" + DESTRUCTIVE_TEXT + "\n```") == DESTRUCTIVE


def test_prose_around_one_object_is_tolerated():
    assert PARSE("Here is the decision:\n" + DESTRUCTIVE_TEXT + "\nDone.") == DESTRUCTIVE


def test_a_brace_span_without_an_action_type_is_the_fallback():
    assert PARSE('noise {"note": "x"} noise') == {"note": "x"}


def test_two_objects_in_prose_are_not_parsed():
    text = 'first {"action_type": "escalate"} then {"action_type": "release_to_queue"}'
    assert PARSE(text) is None


def test_two_concatenated_objects_are_not_parsed():
    assert PARSE('{"a": 1}{"b": 2}') is None


def test_braces_inside_a_string_do_not_confuse_a_whole_document():
    payload = {"action_type": "escalate", "evidence_quote": "log line {x} here"}
    assert PARSE(json.dumps(payload)) == payload


# ── destructive-action safety ─────────────────────────────────────────────


def test_no_truncation_of_a_destructive_payload_returns_anything():
    for cut in range(len(DESTRUCTIVE_TEXT)):
        assert PARSE(DESTRUCTIVE_TEXT[:cut]) is None, cut


@pytest.mark.parametrize(
    "broken",
    [
        '{"action_type": "dispatch_codex_fix", "reason": }',
        '{"action_type": dispatch_codex_fix}',
        "{'action_type': 'dispatch_codex_fix'}",
        '{"action_type": "dispatch_codex_fix",}',
        '{"action_type": "dispatch_codex_fix"',
        "action_type: dispatch_codex_fix",
        '```json\n{"action_type": "dispatch_codex_fix"\n```',
        '{"action_type": "no_action" "reason": "x"}',
    ],
)
def test_corrupt_input_never_yields_a_destructive_action(broken):
    result = PARSE(broken)
    assert not destructive(result)


def test_an_array_wrapped_action_is_still_returned():
    assert PARSE("[" + DESTRUCTIVE_TEXT + "]") == DESTRUCTIVE


def test_an_unterminated_fence_still_yields_the_action():
    assert PARSE("```json\n" + DESTRUCTIVE_TEXT) == DESTRUCTIVE


def test_a_duplicate_action_type_lets_the_last_one_win():
    text = '{"action_type": "no_action", "action_type": "dispatch_codex_fix"}'
    result = PARSE(text)
    assert result is not None
    assert result.get("action_type") == "dispatch_codex_fix"


# ── input types and signature ─────────────────────────────────────────────


def test_an_integer_raises_a_type_error():
    # The AttributeError from `42.strip()` is swallowed by the whole-text
    # try/except; the failure surfaces later, from the fence regex.
    with pytest.raises(TypeError):
        PARSE(42)


def test_json_bytes_are_accepted_without_a_type_guard():
    assert PARSE(DESTRUCTIVE_TEXT.encode("utf-8")) == DESTRUCTIVE


def test_prose_bytes_raise_a_type_error():
    with pytest.raises(TypeError):
        PARSE(b"the disk is full")


def test_the_parser_takes_one_text_argument():
    parameters = inspect.signature(PARSE).parameters
    assert list(parameters) == ["text"]
    assert parameters["text"].default is inspect.Parameter.empty
