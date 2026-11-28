"""Characterisation tests for ``hive/core/quota.py`` (2026-11-07).

``hive/core/quota.py`` (107 lines) is the worker-side telemetry capture for the
capacity ledger: the bus never sees the harness's LLM call, so the WORKER
captures per-call signals and reports them in the job PATCH ``quota`` block
(see ``docs/decision-capacity-ledger-20261015.md``). It is dependency-light on
purpose — pure functions over dicts/strs so any adapter can use it — and is
imported by the claude/codex harness adapters (``extract_tokens``,
``parse_cli_json``, ``quota_block``).

This file pins the CURRENT behaviour of every public function and every branch
worth pinning: normal, edge, and error cases. All tests run against in-memory
dicts and strings — no network, no subprocesses. The two adapter call sites
that would touch a subprocess are exercised with fakes (a stubbed
``subprocess.run`` returning a canned proc).

Public surface pinned:
  * ``parse_ratelimit_headers`` — the three header prefixes, case-insensitivity,
    int-vs-raw coercion, non-matching key filtering, falsy-input handling;
  * ``extract_tokens`` — the four naming shapes (OpenAI ``usage`` block, flat
    Anthropic, CLI ``tokens_in``/``tokens_out``, the CLI's own ``input``/
    ``output``), the per-side precedence chain, float coercion, the
    non-dict/no-tokens ``None`` cases;
  * ``parse_cli_json`` — bare object, object embedded in log lines, and every
    documented failure shape (empty / no braces / reversed braces / invalid
    json) returning ``{}``;
  * ``quota_block`` — the base shape, the zero-coercion of ``tokens_in``/
    ``tokens_out`` (including the bool trap: ``tokens_in=False`` collapses to
    ``0``), and the optional ``ratelimit``/``subscription`` sections
    (absent / falsy / present, all combinations).

Pinned defect (xfail strict=True):
  D1 — ``parse_cli_json`` (hive/core/quota.py:85) documents itself as
       "tolerates surrounding log lines", but the implementation is
       ``start = text.find("{")`` / ``end = text.rfind("}")`` with a single
       ``json.loads(text[start:end+1])``. It finds the FIRST ``{`` and the
       LAST ``}`` in the whole buffer, so a log line containing a brace in
       its TEXT (e.g. a shell/recipe echo like ``cmd {run: build} ok``)
       drags the braces into the candidate slice, the slice becomes invalid
       JSON, and the function returns ``{}`` — the embedded object is lost.
       The "tolerance" only covers log lines that themselves contain no
       braces. The strict xfail pins a realistic multi-line log around a
       clean json object; fixing the extractor (e.g. balanced-brace
       scanning) flips the xfail into a failure that is meant to be
       resolved by updating this pin, per the characterisation convention.

No new test dependencies: this file needs only the standard library and
pytest (already in the repo's dev extras).
"""

from __future__ import annotations

import subprocess
from unittest import mock

import pytest

from hive.core import quota
from hive.harness import claude as claude_harness
from hive.harness import codex as codex_harness


def _fake_proc(stdout: str, stderr: str = "", returncode: int = 0) -> subprocess.CompletedProcess:
    return subprocess.CompletedProcess(args=["harness"], returncode=returncode, stdout=stdout, stderr=stderr)


# ---------------------------------------------------------------------------
# Module constants
# ---------------------------------------------------------------------------


class TestModuleConstants:
    def test_header_prefixes_are_the_three_documented_families(self):
        # Order matters: the loop below picks the FIRST matching prefix, so
        # pin the tuple as written (anthropic-ratelimit- before ratelimit-).
        assert quota._HEADER_PREFIXES == ("x-ratelimit-", "anthropic-ratelimit-", "ratelimit-")


# ---------------------------------------------------------------------------
# parse_ratelimit_headers
# ---------------------------------------------------------------------------


class TestParseRatelimitHeaders:
    def test_x_ratelimit_prefix_strips_only_that_prefix(self):
        out = quota.parse_ratelimit_headers(
            {"x-ratelimit-remaining-tokens": "31877", "x-ratelimit-limit-tokens": "40000"}
        )
        assert out == {"remaining-tokens": 31877, "limit-tokens": 40000}

    def test_anthropic_prefix_does_not_leak_prefix_into_short_key(self):
        # The first (shortest-matching) prefix wins: the short key must NOT
        # keep a leftover "ratelimit-" fragment, and the value must coerce.
        out = quota.parse_ratelimit_headers({"anthropic-ratelimit-tokens-remaining": "95000"})
        assert out == {"tokens-remaining": 95000}

    def test_bare_ratelimit_prefix(self):
        out = quota.parse_ratelimit_headers({"ratelimit-remaining": "7"})
        assert out == {"remaining": 7}

    def test_matching_is_case_insensitive_and_short_key_lowered(self):
        out = quota.parse_ratelimit_headers({"X-Ratelimit-Remaining-Tokens": "12"})
        assert out == {"remaining-tokens": 12}

    def test_non_numeric_values_kept_raw(self):
        # Documented: "numeric where possible, else keep the raw (e.g. reset
        # timestamps)". A non-int string stays a string.
        out = quota.parse_ratelimit_headers({"x-ratelimit-reset": "Sat, 08 Nov 2026 12:00:00 GMT"})
        assert out == {"reset": "Sat, 08 Nov 2026 12:00:00 GMT"}

    def test_float_string_not_int_coerces_kept_raw(self):
        # int("1.5") raises ValueError -> raw, not 1 (flooring would be lossy).
        out = quota.parse_ratelimit_headers({"ratelimit-remaining": "1.5"})
        assert out == {"remaining": "1.5"}

    def test_none_value_kept_raw_via_type_error(self):
        # int(None) raises TypeError (caught alongside ValueError) -> raw None.
        out = quota.parse_ratelimit_headers({"x-ratelimit-remaining": None})
        assert out == {"remaining": None}

    def test_non_matching_headers_filtered(self):
        out = quota.parse_ratelimit_headers(
            {
                "content-type": "application/json",
                "retry-after": "5",
                "x-rate-limit-requests": "10",  # hyphen at "rate-limit", not "ratelimit-"
            }
        )
        assert out == {}

    def test_no_prefix_header_stays_raw(self):
        # "ratelimit" with no trailing dash is NOT in the prefix set.
        out = quota.parse_ratelimit_headers({"ratelimit": "10"})
        assert out == {}

    def test_empty_and_falsy_inputs(self):
        assert quota.parse_ratelimit_headers({}) == {}
        assert quota.parse_ratelimit_headers(None) == {}

    def test_mixed_matching_and_non_matching(self):
        out = quota.parse_ratelimit_headers(
            {
                "x-ratelimit-remaining-tokens": "9",
                "content-length": "42",
                "anthropic-ratelimit-input-tokens-remaining": "300000",
            }
        )
        assert out == {"remaining-tokens": 9, "input-tokens-remaining": 300000}

    def test_negative_and_zero_ints(self):
        out = quota.parse_ratelimit_headers({"ratelimit-remaining": "0", "ratelimit-used": "-3"})
        assert out == {"remaining": 0, "used": -3}


# ---------------------------------------------------------------------------
# extract_tokens
# ---------------------------------------------------------------------------


class TestExtractTokens:
    def test_openai_usage_block(self):
        assert quota.extract_tokens({"usage": {"prompt_tokens": 5, "completion_tokens": 7}}) == {"in": 5, "out": 7}

    def test_flat_anthropic_shape(self):
        assert quota.extract_tokens({"input_tokens": 3, "output_tokens": 4}) == {"in": 3, "out": 4}

    def test_cli_tokens_in_out_shape(self):
        assert quota.extract_tokens({"tokens_in": 1, "tokens_out": 2}) == {"in": 1, "out": 2}

    def test_cli_input_output_shape(self):
        assert quota.extract_tokens({"input": 10, "output": 20}) == {"in": 10, "out": 20}

    def test_usage_block_wins_over_flat_duplicates(self):
        # When a "usage" dict is present it SHADOWS the payload's own keys.
        p = {
            "usage": {"prompt_tokens": 1, "completion_tokens": 2},
            "input_tokens": 9,
            "tokens_in": 8,
            "input": 7,
        }
        assert quota.extract_tokens(p) == {"in": 1, "out": 2}

    def test_non_dict_usage_falls_back_to_payload(self):
        # payload.get("usage") is not a dict -> the payload itself is the
        # lookup namespace.
        assert quota.extract_tokens({"usage": "oops", "tokens_in": 4}) == {"in": 4, "out": 0}
        assert quota.extract_tokens({"usage": 5, "input": 6, "output": 8}) == {"in": 6, "out": 8}

    def test_in_only_defaults_out_to_zero(self):
        assert quota.extract_tokens({"prompt_tokens": 5}) == {"in": 5, "out": 0}

    def test_out_only_defaults_in_to_zero(self):
        assert quota.extract_tokens({"completion_tokens": 3}) == {"in": 0, "out": 3}

    def test_no_token_fields_returns_none(self):
        assert quota.extract_tokens({"nope": 1}) is None
        assert quota.extract_tokens({}) is None

    def test_non_dict_payload_returns_none(self):
        assert quota.extract_tokens(None) is None
        assert quota.extract_tokens("not a dict") is None
        assert quota.extract_tokens([{"prompt_tokens": 1}]) is None
        assert quota.extract_tokens(42) is None

    def test_float_values_coerced_to_int(self):
        # _get accepts (int, float) and returns int(v): floats are truncated
        # (not rounded) to the int floor.
        assert quota.extract_tokens({"usage": {"prompt_tokens": 2.9, "completion_tokens": 4.1}}) == {"in": 2, "out": 4}

    def test_precedence_prompt_over_input_over_tokensin_over_input(self):
        # All four "in" names present: the FIRST in the chain wins.
        p = {"prompt_tokens": 1, "input_tokens": 2, "tokens_in": 3, "input": 4}
        assert quota.extract_tokens(p)["in"] == 1
        del p["prompt_tokens"]
        assert quota.extract_tokens(p)["in"] == 2
        del p["input_tokens"]
        assert quota.extract_tokens(p)["in"] == 3
        del p["tokens_in"]
        assert quota.extract_tokens(p)["in"] == 4

    def test_non_numeric_values_ignored(self):
        # A string/None value does not satisfy _get; the side is reported as
        # missing (0 via the other side) or the whole call returns None.
        assert quota.extract_tokens({"prompt_tokens": "five"}) is None
        assert quota.extract_tokens({"prompt_tokens": None, "completion_tokens": 2}) == {"in": 0, "out": 2}
        assert quota.extract_tokens({"usage": {"prompt_tokens": "x", "completion_tokens": "y"}}) is None

    def test_bool_is_int_traps(self):
        # isinstance(True, int) is True, so bools ARE accepted and int(True)
        # is 1 / int(False) is 0. Pinned so a future type-tightening is a
        # visible change, not a silent one.
        assert quota.extract_tokens({"prompt_tokens": True, "completion_tokens": False}) == {"in": 1, "out": 0}


# ---------------------------------------------------------------------------
# parse_cli_json
# ---------------------------------------------------------------------------


class TestParseCliJson:
    def test_bare_object(self):
        assert quota.parse_cli_json('{"a": 1}') == {"a": 1}

    def test_object_with_whitespace_around(self):
        assert quota.parse_cli_json('  {"a": 1}  ') == {"a": 1}

    def test_object_embedded_in_log_lines(self):
        # The documented happy path: log noise that itself has NO braces.
        out = quota.parse_cli_json('log line\n{"usage":{"prompt_tokens":2,"completion_tokens":3}}\ntrailing')
        assert out == {"usage": {"prompt_tokens": 2, "completion_tokens": 3}}

    def test_nested_object_uses_first_brace_and_last_brace(self):
        assert quota.parse_cli_json('x\n{"a": {"b": 1}}\n') == {"a": {"b": 1}}

    def test_empty_string(self):
        assert quota.parse_cli_json("") == {}

    def test_whitespace_only(self):
        assert quota.parse_cli_json("   \n\t ") == {}

    def test_no_braces(self):
        assert quota.parse_cli_json("no json here") == {}

    def test_only_open_brace(self):
        assert quota.parse_cli_json("just { and no close") == {}

    def test_only_close_brace(self):
        assert quota.parse_cli_json("} then done") == {}

    def test_reversed_braces_returns_empty(self):
        # end < start (a "}" before a "{") -> {}
        assert quota.parse_cli_json("} {") == {}

    def test_invalid_json_between_braces_returns_empty(self):
        assert quota.parse_cli_json("{not valid json}") == {}

    def test_empty_object(self):
        assert quota.parse_cli_json("{}") == {}

    def test_json_value_that_is_not_an_object(self):
        # The brace scan finds no "{"/"}" in a bare number -> {}, even though
        # json.loads("5") would parse. The docstring assumes a SINGLE json
        # OBJECT; non-object stdout yields {}.
        assert quota.parse_cli_json("5") == {}

    def test_multi_object_stdout_parses_as_empty(self):
        # Documented: "Multi-object stdout (e.g. a progress object then a
        # result object) parses as {}". The brace scan grabs the whole span
        # "{...}{...}" which is invalid JSON.
        assert quota.parse_cli_json('{"progress": 1}\n{"result": 2}') == {}


@pytest.mark.xfail(
    strict=True,
    reason=(
        "D1 (defect, pinned 2026-11-07): parse_cli_json (hive/core/quota.py:85) "
        "documents 'tolerates surrounding log lines' but uses text.find('{') / "
        "text.rfind('}') over the WHOLE buffer. A log line whose text contains a "
        "brace (e.g. a shell/recipe echo 'cmd {run: build} ok') drags that brace "
        "into the slice, json.loads fails, and the embedded object is lost "
        "(returns {}). Tolerance only covers brace-free log noise."
    ),
)
def test_parse_cli_json_tolerates_braced_log_lines_around_object():
    """Want: a log line with braces in its text is tolerated (docstring
    says 'tolerates surrounding log lines'). Reality: the first "{" is in the
    log line, so the candidate slice is "{run: build} ok\\n{...}" — invalid
    JSON — and the function returns {} instead of the object. The WANT
    assertion fails under current code, which is the point of the xfail."""
    out = quota.parse_cli_json('cmd {run: build} ok\n{"usage": {"prompt_tokens": 2}}')
    assert out == {"usage": {"prompt_tokens": 2}}


# ---------------------------------------------------------------------------
# quota_block
# ---------------------------------------------------------------------------


class TestQuotaBlock:
    def test_base_shape(self):
        b = quota.quota_block(provider="openai", model="codex")
        assert b == {"provider": "openai", "model": "codex", "tokens": {"in": 0, "out": 0}}

    def test_tokens_populated(self):
        b = quota.quota_block(provider="anthropic", model="claude", tokens_in=2, tokens_out=3)
        assert b["tokens"] == {"in": 2, "out": 3}
        assert "ratelimit" not in b
        assert "subscription" not in b

    def test_none_tokens_coerce_to_zero(self):
        b = quota.quota_block(provider="openai", model="gpt", tokens_in=None, tokens_out=None)
        assert b["tokens"] == {"in": 0, "out": 0}

    def test_tokens_in_or_out_zero_only(self):
        assert quota.quota_block(provider="p", model="m", tokens_in=0)["tokens"] == {"in": 0, "out": 0}
        assert quota.quota_block(provider="p", model="m", tokens_out=9)["tokens"] == {"in": 0, "out": 9}

    def test_bool_false_token_coerces_to_zero(self):
        # `tokens_in or 0`: False is falsy -> 0 (same as None). True -> 1
        # (bool is int). Pinned so the truthiness coercion stays visible.
        assert quota.quota_block(provider="p", model="m", tokens_in=False)["tokens"] == {"in": 0, "out": 0}
        assert quota.quota_block(provider="p", model="m", tokens_in=True)["tokens"] == {"in": 1, "out": 0}

    def test_ratelimit_section_added_when_truthy(self):
        b = quota.quota_block(provider="p", model="m", ratelimit={"remaining-tokens": 9})
        assert b["ratelimit"] == {"remaining-tokens": 9}

    def test_ratelimit_section_omitted_when_falsy(self):
        assert "ratelimit" not in quota.quota_block(provider="p", model="m", ratelimit={})
        assert "ratelimit" not in quota.quota_block(provider="p", model="m", ratelimit=None)

    def test_subscription_section_added_when_truthy(self):
        sub = {"plan": "m3", "remaining_pct": 42}
        b = quota.quota_block(provider="minimax", model="m3", subscription=sub)
        assert b["subscription"] == sub

    def test_subscription_section_omitted_when_falsy(self):
        assert "subscription" not in quota.quota_block(provider="p", model="m", subscription={})
        assert "subscription" not in quota.quota_block(provider="p", model="m", subscription=None)

    def test_all_optional_sections_absent(self):
        b = quota.quota_block(provider="p", model="m")
        assert set(b.keys()) == {"provider", "model", "tokens"}

    def test_all_optional_sections_present(self):
        b = quota.quota_block(
            provider="anthropic",
            model="claude",
            tokens_in=100,
            tokens_out=200,
            ratelimit={"limit-tokens": 40000},
            subscription={"remaining_pct": 12},
        )
        assert b == {
            "provider": "anthropic",
            "model": "claude",
            "tokens": {"in": 100, "out": 200},
            "ratelimit": {"limit-tokens": 40000},
            "subscription": {"remaining_pct": 12},
        }


# ---------------------------------------------------------------------------
# Adapter integration: the real call sites use parse_cli_json + extract_tokens
# + quota_block. subprocess.run is faked — no network, no subprocess.
# ---------------------------------------------------------------------------


class TestAdapterIntegration:
    def test_claude_executor_builds_quota_from_canned_stdout(self, tmp_path):
        stdout = '{"usage": {"prompt_tokens": 10, "completion_tokens": 20}}'
        with mock.patch.object(claude_harness.subprocess, "run", return_value=_fake_proc(stdout)):
            executor = claude_harness.claude_executor(binary="echo", timeout=5, cwd=str(tmp_path))
            result = executor(urn="urn:job:1", job={"urn": "urn:job:1", "description": "do the thing"})
        assert result["harness"] == "claude"
        assert result["quota"]["tokens"] == {"in": 10, "out": 20}
        assert result["quota"]["provider"] == "anthropic"
        assert result["exit_code"] == 0

    def test_claude_executor_empty_stdout_yields_zero_tokens(self, tmp_path):
        with mock.patch.object(claude_harness.subprocess, "run", return_value=_fake_proc("")):
            executor = claude_harness.claude_executor(binary="echo", timeout=5, cwd=str(tmp_path))
            result = executor(urn="urn:job:1", job={"urn": "urn:job:1", "description": "x"})
        # extract_tokens({}) -> None -> `or {}` -> toks.get -> None -> quota_block 0/0
        assert result["quota"]["tokens"] == {"in": 0, "out": 0}

    def test_codex_executor_builds_quota_from_canned_stdout(self, tmp_path):
        stdout = '{"usage": {"prompt_tokens": 1, "completion_tokens": 2}}'
        with mock.patch.object(codex_harness.subprocess, "run", return_value=_fake_proc(stdout)):
            executor = codex_harness.codex_executor(binary="echo", timeout=5, cwd=str(tmp_path))
            result = executor(urn="urn:job:1", job={"urn": "urn:job:1", "description": "do the thing"})
        assert result["harness"] == "codex"
        assert result["quota"]["tokens"] == {"in": 1, "out": 2}
        assert result["quota"]["provider"] == "openai"
        assert result["exit_code"] == 0

    def test_codex_executor_non_numeric_usage_yields_zero_tokens(self, tmp_path):
        # A non-dict usage collapses to the payload; no token fields -> None
        # -> `or {}` -> 0/0. The quota block is still present with zeros.
        stdout = '{"usage": "broken", "summary": "done"}'
        with mock.patch.object(codex_harness.subprocess, "run", return_value=_fake_proc(stdout)):
            executor = codex_harness.codex_executor(binary="echo", timeout=5, cwd=str(tmp_path))
            result = executor(urn="urn:job:1", job={"urn": "urn:job:1", "description": "x"})
        assert result["quota"]["tokens"] == {"in": 0, "out": 0}


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main([__file__, "-v"]))
