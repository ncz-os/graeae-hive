"""Characterisation: ``clean_text`` and ``sanitize`` (FB617).

Pins how ``hive/core/live_status.py`` prepares a status record for display --
the 200-character line, the 48-character key, 24 list items, 5 levels of
nesting, and the key denylist -- and names three behaviour gaps as
``DIVERGENCE`` rather than papering over them.

Tests only: no production code is touched.
"""

from __future__ import annotations

import json
import unittest

from hive.core.live_status import _DENY_WORDS, REDACTED, clean_text, sanitize


class CleanTextTest(unittest.TestCase):
    def test_none_becomes_empty(self) -> None:
        self.assertEqual(clean_text(None), "")

    def test_non_strings_are_stringified(self) -> None:
        self.assertEqual(clean_text(1234), "1234")
        self.assertEqual(clean_text(True), "True")
        self.assertEqual(clean_text(1.5), "1.5")

    def test_control_characters_become_spaces_and_the_result_is_stripped(self) -> None:
        self.assertEqual(clean_text("a\nb\tc"), "a b c")
        self.assertEqual(clean_text("\x00abc\x00"), "abc")
        self.assertEqual(clean_text("ab\x7fcd"), "ab cd")
        self.assertEqual(clean_text("\n\t  "), "")

    def test_line_and_paragraph_separators_are_control_characters(self) -> None:
        # _CONTROL carries U+2028/U+2029 beyond the ASCII range: they are a display
        # line break, so a status line that contains one would render as two.
        self.assertEqual(clean_text("a\u2028b\u2029c"), "a b c")

    def test_zero_width_characters_are_not_stripped(self) -> None:
        # DIVERGENCE: _CONTROL does not carry U+200B/U+200C/U+200D/U+FEFF, so a
        # zero-width joiner or BOM survives into the rendered status line.
        self.assertEqual(clean_text("a\u200bb"), "a\u200bb")
        self.assertEqual(clean_text("a\ufeffb"), "a\ufeffb")

    def test_credentials_are_redacted(self) -> None:
        self.assertEqual(clean_text("token=hunter2"), REDACTED)
        self.assertNotIn("hunter2", clean_text("password=hunter2"))

    def test_the_limit_is_respected_and_marked(self) -> None:
        out = clean_text("x" * 250, 10)
        self.assertEqual(len(out), 10)
        self.assertEqual(out, "x" * 9 + "…")

    def test_the_default_limit_is_200(self) -> None:
        self.assertEqual(len(clean_text("y" * 500)), 200)
        self.assertEqual(clean_text("y" * 200), "y" * 200)
        self.assertEqual(clean_text("y" * 201), "y" * 199 + "…")

    def test_truncation_does_not_split_a_codepoint(self) -> None:
        out = clean_text("😀" * 50, 10)
        self.assertEqual(len(out), 10)
        self.assertEqual(out, "😀" * 9 + "…")
        self.assertNotIn("\ud83d", repr(out))

    def test_divergence_a_limit_below_two_overflows(self) -> None:
        # `text[:max(1, limit-1)] + "…"`: limit 1 and limit 0 both yield 2 characters.
        self.assertEqual(clean_text("abcdef", 1), "a…")
        self.assertEqual(clean_text("abcdef", 0), "a…")
        self.assertEqual(len(clean_text("abcdef", 1)), 2)

    def test_divergence_truncation_can_split_a_grapheme(self) -> None:
        # Codepoint-safe, not grapheme-safe: the combining accent of the 5th "e" is
        # cut off, leaving a bare "e". DELIBERATE characterisation pin, not an
        # endorsement — a fix must update this test in the same commit.
        out = clean_text("e\u0301" * 50, 10)
        self.assertEqual(out, "e\u0301" * 4 + "e…")
        self.assertTrue(out.endswith("e…"))


class SanitizeScalarsTest(unittest.TestCase):
    def test_none_and_bools_pass_through(self) -> None:
        self.assertIsNone(sanitize(None))
        self.assertIs(sanitize(True), True)
        self.assertIs(sanitize(False), False)

    def test_integers_pass_through_below_the_float_safe_limit(self) -> None:
        self.assertEqual(sanitize(0), 0)
        self.assertEqual(sanitize(2**53 - 1), 2**53 - 1)
        self.assertIsNone(sanitize(2**53))
        self.assertIsNone(sanitize(-(2**53)))

    def test_floats_are_rounded_or_dropped(self) -> None:
        self.assertEqual(sanitize(1.23456), 1.235)
        self.assertEqual(sanitize(1.0), 1.0)
        self.assertIsNone(sanitize(float("nan")))
        self.assertIsNone(sanitize(float("inf")))
        self.assertIsNone(sanitize(float("-inf")))

    def test_strings_are_cleaned(self) -> None:
        self.assertEqual(sanitize("token=hunter2"), REDACTED)
        self.assertEqual(len(sanitize("z" * 500)), 200)
        self.assertEqual(sanitize("a\nb"), "a b")

    def test_an_arbitrary_object_becomes_its_string_form(self) -> None:
        class Thing:
            def __str__(self) -> str:
                return "thing-display"

        self.assertEqual(sanitize(Thing()), "thing-display")
        # A set is neither a scalar nor a container the function knows, so it
        # falls through to clean_text(str(value)); the single element is the
        # only ordering-sensitive part and it only has one.
        self.assertEqual(sanitize({1}), "{1}")


class SanitizeMappingTest(unittest.TestCase):
    def test_every_configured_deny_word_drops_its_key(self) -> None:
        # Driven off the source set, not a hand-copied list: adding a word to
        # _DENY_WORDS without it actually dropping a key is a defect, and removing
        # one is caught here too.
        self.assertIn("token", _DENY_WORDS)
        for name in sorted(_DENY_WORDS):
            with self.subTest(name=name):
                self.assertEqual(sanitize({name: "leak-me", "keep": "ok"}), {"keep": "ok"})

    def test_denied_key_variants_are_dropped(self) -> None:
        # The word split and the apikey collapse, not just the literal lower-case
        # spelling: a caller's key arrives in whatever case/separator it likes.
        denied = [
            "tokens",
            "secrets",
            "password",
            "passwords",
            "api_key",
            "apikey",
            "apiKey",
            "API-KEY",
            "Authorization",
            "cookie",
            "credentials",
            "key",
            "prompts",
            "bodies",
            "diff",
            "stdout",
            "stderr",
            "tail",
            "bearer",
        ]
        for name in denied:
            with self.subTest(name=name):
                self.assertEqual(sanitize({name: "leak-me", "keep": "ok"}), {"keep": "ok"})

    def test_ordinary_keys_survive(self) -> None:
        record = {"phase": "sweeping", "tick": 5, "repo": "alpha", "monkey": "yes"}
        self.assertEqual(sanitize(record), record)

    def test_a_key_that_redacts_is_dropped(self) -> None:
        self.assertEqual(sanitize({"token=abc": 1, "keep": 2}), {"keep": 2})

    def test_keys_are_cleaned_and_capped_at_48(self) -> None:
        out = sanitize({"k" * 80: 1})
        (name,) = out
        self.assertEqual(len(name), 48)
        self.assertTrue(name.endswith("…"))

    def test_keys_differing_only_in_internal_spaces_both_survive(self) -> None:
        # clean_text strips the ends but does NOT collapse internal whitespace, so
        # these are two distinct keys rather than a collision.
        self.assertEqual(sanitize({"a b": 1, "a  b": 2}), {"a b": 1, "a  b": 2})

    def test_keys_colliding_only_after_truncation_keep_the_last(self) -> None:
        # Two 80-character keys with the same first 47 characters truncate to one name.
        base = "k" * 47
        self.assertEqual(sanitize({base + "a" * 33: 1, base + "b" * 33: 2}), {base + "…": 2})

    def test_values_are_sanitised_recursively(self) -> None:
        out = sanitize({"outer": {"inner": "token=hunter2", "n": 2**53}})
        self.assertEqual(out, {"outer": {"inner": REDACTED, "n": None}})

    def test_at_most_48_entries_are_kept(self) -> None:
        out = sanitize({f"k{i}": i for i in range(60)})
        self.assertEqual(len(out), 48)
        self.assertEqual(list(out)[:3], ["k0", "k1", "k2"])


class SanitizeSequenceTest(unittest.TestCase):
    def test_at_most_24_items_are_kept(self) -> None:
        out = sanitize(list(range(30)))
        self.assertEqual(len(out), 24)
        self.assertEqual(out[0], 0)
        self.assertEqual(out[-1], 23)

    def test_tuples_become_lists(self) -> None:
        out = sanitize(("a", 1, None))
        self.assertEqual(out, ["a", 1, None])
        self.assertIsInstance(out, list)

    def test_items_are_sanitised(self) -> None:
        out = sanitize([{"token": "x"}, "token=hunter2"])
        self.assertEqual(out, [{}, REDACTED])


class SanitizeDepthTest(unittest.TestCase):
    @staticmethod
    def _nested(levels: int) -> dict:
        node: dict = {"leaf": "value"}
        for _ in range(levels):
            node = {"child": node}
        return node

    def test_five_nested_mappings_terminate(self) -> None:
        # _nested(5) is six dicts deep: the outer five are reachable, the dict
        # offered at depth 5 is dropped.
        out = sanitize(self._nested(5))
        node = out
        for _ in range(4):
            node = node["child"]
        self.assertIsNone(node["child"])

    def test_scalars_survive_at_the_depth_boundary(self) -> None:
        # Scalars are handled before the depth check, so a string at depth 6 survives.
        out = sanitize(self._nested(8))
        node = out
        for _ in range(4):
            node = node["child"]
        self.assertEqual(node, {"child": None})

    def test_a_list_nested_too_deep_becomes_none(self) -> None:
        value: object = ["deep"]
        for _ in range(6):
            value = [value]
        out = sanitize(value)
        node = out
        for _ in range(4):
            node = node[0]
        self.assertIsNone(node[0])

    def test_a_cyclic_dict_terminates_and_stays_json_safe(self) -> None:
        node: dict = {"phase": "sweeping"}
        node["self"] = node
        out = sanitize(node)
        json.dumps(out)  # must not raise
        cursor = out
        for _ in range(4):
            cursor = cursor["self"]
        self.assertIsNone(cursor["self"])

    def test_a_cyclic_list_terminates(self) -> None:
        cycle: list = ["x"]
        cycle.append(cycle)
        out = sanitize(cycle)
        json.dumps(out)
        self.assertEqual(out[0], "x")


if __name__ == "__main__":
    unittest.main()
