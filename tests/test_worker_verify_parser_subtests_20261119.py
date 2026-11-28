"""Regression coverage for the verify-suite summary parser with pytest-subtests suffixes.

Live lines from the graeae-hive suite (pytest-subtests in use, base 5698aa4cd):

    12 failed, 10404 passed, 132 skipped, 1 xfailed, 322 subtests passed in 376.98s (0:06:16)
    21 failed, 10395 passed, 132 skipped, 1 xfailed, 3 warnings, 322 subtests passed in 373.36s (0:06:13)

The old ``_PYTEST_FINAL_RE`` (deploy/hive_worker.py) only accepted one-word
count elements, so every fully-run suite was reported ``suite_unmeasurable``
(RCA category 4). The ported fix accepts multi-word count elements and keeps
``_PYTEST_COUNT_RE`` unchanged: a number pairs only with its immediate
successor word, so "322 subtests passed" never counts as 322 passed.

The deterministic verifier agent (hive/workers/hive_verifier.py) mirrors the
same final-line pattern for its strict summary; it accepts multi-word count
elements too, so a fully-run suite's printed summary stays the measured line.
"""

from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

import pytest

from hive.workers import hive_verifier as hv

ROOT = Path(__file__).resolve().parent.parent
WORKER_PATH = ROOT / "deploy" / "hive_worker.py"


@pytest.fixture(scope="module")
def worker():
    budget = types.ModuleType("hive_budget")
    budget.FAILURE_REASON = "budget_exceeded"
    provenance = types.ModuleType("provenance")
    provenance.STATIC_AGENT_MODELS = {}
    provenance.KNOWN_COST_TIERS = set()
    originals = {n: sys.modules.get(n) for n in ("hive_budget", "provenance")}
    sys.modules["hive_budget"] = budget
    sys.modules["provenance"] = provenance
    for name in ("codex_delivery", "llm_roles", "push_policy", "review_evidence"):
        module = types.ModuleType("hive." + name)
        if name == "codex_delivery":
            module.fleet_git_env = lambda *a, **kw: {}
        if name == "push_policy":
            module.argonas_url_for_slug = lambda slug: slug
        originals["hive." + name] = sys.modules.get("hive." + name)
        sys.modules["hive." + name] = module
    spec = importlib.util.spec_from_file_location("hive_worker_parser_subtests", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


def test_live_subtests_summary_lines_parse_with_correct_counts(worker):
    line_one = "12 failed, 10404 passed, 132 skipped, 1 xfailed, 322 subtests passed in 376.98s (0:06:16)"
    assert worker._verify_count_from(line_one, 1) == {"passed": 10404, "failed": 12}
    line_two = "21 failed, 10395 passed, 132 skipped, 1 xfailed, 3 warnings, 322 subtests passed in 373.36s (0:06:13)"
    assert worker._verify_count_from(line_two, 1) == {"passed": 10395, "failed": 21}


def test_plain_summaries_still_parse(worker):
    assert worker._verify_count_from("10404 passed in 376.98s", 0) == {"passed": 10404, "failed": 0}
    assert worker._verify_count_from("12 failed, 10404 passed in 376.98s", 1) == {"passed": 10404, "failed": 12}
    # Zero-count summary flows to the verify result as passed=0/failed=0, not None.
    assert worker._verify_count_from("no tests ran in 0.12s", 0) == {"passed": 0, "failed": 0}


def test_prose_line_with_duration_does_not_parse(worker):
    assert worker._verify_count_from("everything finished in 12s with no surprises", 0) is None


def test_collection_interrupted_output_stays_unmeasured(worker):
    assert worker._verify_count_from("Interrupted: 2 errors during collection\n2 errors in 0.05s", 2) is None


def test_subtests_suffix_is_not_counted_as_passed(worker):
    # The 322 is followed by 'subtests', not 'passed' (or any count word).
    assert not worker._PYTEST_COUNT_RE.findall("322 subtests passed")
    tail = "12 failed, 10404 passed, 132 skipped, 1 xfailed, 322 subtests passed in 376.98s (0:06:16)"
    counts = worker._verify_count_from(tail, 1)
    assert counts is not None and counts["passed"] == 10404 and counts["failed"] == 12


def test_verifier_strict_summary_accepts_live_subtests_lines():
    line_one = "12 failed, 10404 passed, 132 skipped, 1 xfailed, 322 subtests passed in 376.98s (0:06:16)"
    assert hv.pytest_summary(line_one, strict=True) == line_one
    line_two = "21 failed, 10395 passed, 132 skipped, 1 xfailed, 3 warnings, 322 subtests passed in 373.36s (0:06:13)"
    assert hv.pytest_summary(line_two, strict=True) == line_two


def test_verifier_strict_summary_keeps_plain_and_zero_count_lines():
    assert hv.pytest_summary("==== 3 passed in 0.5s ====", strict=True) == "3 passed in 0.5s"
    assert hv.pytest_summary("no tests ran in 0.12s", strict=True) == "no tests ran in 0.12s"


def test_verifier_strict_summary_still_rejects_non_final_lines():
    # No timing tail: not a final line, multi-word or not.
    assert hv.pytest_summary("322 subtests passed", strict=True) == ""
    assert hv.pytest_summary("everything finished in 12s with no surprises", strict=True) == ""
