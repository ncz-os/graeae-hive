"""FB583: decision decoding (``_decode`` in ``hive/bus/routers/cp_decisions.py``).

``_decode`` is how ``GET /v1/cp/decisions`` turns a row's ``inputs_json``/``outcome_json``
text columns into the ``inputs``/``outcome`` objects a reader gets. The pins: both columns
decode and their ``*_json`` names disappear, absent/blank columns become ``None``, JSON
scalars keep their type (``0``/``false``/``[]`` are values, not "missing"), and the rest of
the row is untouched.

DIVERGENCE 1: the brief says "the row is not mutated". ``_decode`` does ``pop(source)`` on
the dict it is given and assigns the decoded keys into it, returning the same object. The
listing passes a freshly built ``dict``, so the mutation is invisible there — but a direct
call rewrites its argument and the return value IS the argument (``assertIs`` below).

DIVERGENCE 2: the brief says malformed JSON "is reported, not silently dropped per the
documented rule". There is no rule and no report: the ``except`` writes ``None`` with no
exception, no marker and no error field, so a corrupt payload looks exactly like an absent
one and is silently lost. A non-string value (an int) is treated the same way via the caught
``TypeError``.
"""

from __future__ import annotations

import unittest

from hive.bus.routers.cp_decisions import _decode


class DecodeCase(unittest.TestCase):
    def test_both_json_columns_decode_and_are_renamed(self):
        out = _decode({"id": "d1", "inputs_json": '{"a": 1}', "outcome_json": '{"performed": true}'})
        self.assertEqual(out["inputs"], {"a": 1})
        self.assertEqual(out["outcome"], {"performed": True})
        self.assertNotIn("inputs_json", out)
        self.assertNotIn("outcome_json", out)

    def test_missing_columns_become_none(self):
        self.assertEqual(_decode({}), {"inputs": None, "outcome": None})

    def test_explicit_null_and_empty_string_become_none(self):
        out = _decode({"inputs_json": None, "outcome_json": ""})
        self.assertIsNone(out["inputs"])
        self.assertIsNone(out["outcome"])

    def test_json_scalars_are_values_not_missing(self):
        out = _decode({"inputs_json": "0", "outcome_json": "false"})
        self.assertEqual(out["inputs"], 0)
        self.assertIs(out["outcome"], False)
        self.assertEqual(_decode({"inputs_json": "[]"})["inputs"], [])

    def test_decoding_keeps_json_types(self):
        out = _decode({"inputs_json": '{"n": 1, "f": 1.5, "s": "x", "l": [1, 2], "z": null}'})
        self.assertEqual(out["inputs"], {"n": 1, "f": 1.5, "s": "x", "l": [1, 2], "z": None})
        self.assertIsInstance(out["inputs"]["n"], int)
        self.assertIsInstance(out["inputs"]["f"], float)

    def test_malformed_json_is_silently_none(self):
        """DIVERGENCE: no report, no error field — indistinguishable from absent."""
        out = _decode({"inputs_json": '{"a": ', "outcome_json": "not json"})
        self.assertIsNone(out["inputs"])
        self.assertIsNone(out["outcome"])
        self.assertEqual(set(out), {"inputs", "outcome"})

    def test_non_string_value_is_also_none(self):
        self.assertIsNone(_decode({"inputs_json": 42})["inputs"])

    def test_the_input_dict_is_mutated_in_place(self):
        """DIVERGENCE: the brief's "row is not mutated" is false."""
        row = {"id": "d1", "loop": "placer", "inputs_json": '{"a": 1}'}
        out = _decode(row)
        self.assertIs(out, row)
        self.assertNotIn("inputs_json", row)
        self.assertEqual(row["inputs"], {"a": 1})
        self.assertIn("outcome", row)  # the absent column is added as None

    def test_other_columns_pass_through_untouched(self):
        nested = {"review_state": {"attempt": 1}}
        row = {"id": "d1", "loop": "reviewer", "tier": "approval", "result": nested}
        out = _decode(row)
        self.assertEqual(out["id"], "d1")
        self.assertEqual(out["loop"], "reviewer")
        self.assertEqual(out["tier"], "approval")
        self.assertIs(out["result"], nested)


if __name__ == "__main__":
    unittest.main()
