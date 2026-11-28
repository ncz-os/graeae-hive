"""Tests for _verify_count_from summary line parsing.

Task NG-GH-05: Worker verify counts must read only the final pytest summary line,
and must return None for collection-interrupted runs.
"""

from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

import pytest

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
    spec = importlib.util.spec_from_file_location("hive_worker_counts", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


def test_collection_interrupted_is_unmeasured(worker):
    output = (
        "!!! Interrupted: 1 error during collection !!!\n"
        "=== 1 error in 0.12s ===\n"
    )
    result = worker._verify_count_from(output, rc=1)
    # Must be unmeasured, not counted as 0 passed / 2 failed
    assert result is None, f"Expected None for interrupted collection, got {result}"


def test_collection_failed_hint_is_unmeasured(worker):
    output = (
        "ImportError: No module named 'foo'\n"
        "!!! Interrupted: 1 error during collection !!!\n"
        "collection failed: ImportError: No module named 'foo'\n"
        "=== 1 error in 0.12s ===\n"
    )
    result = worker._verify_count_from(output, rc=1)
    assert result is None, f"Expected None for collection failed, got {result}"


def test_short_summary_line_not_double_counted(worker):
    output = (
        "FAILED tests/t.py::test_a - AssertionError: assert 3 passed in out\n"
        "==== 1 failed, 9 passed in 0.5s ====\n"
    )
    result = worker._verify_count_from(output, rc=1)
    assert result is not None, "Expected counts"
    assert result["passed"] == 9 and result["failed"] == 1, f"Got {result}"


def test_normal_summary_parsed_correctly(worker):
    output = "=== 3 failed, 10 passed, 2 warnings in 1.2s ===\n"
    result = worker._verify_count_from(output, rc=1)
    assert result is not None
    assert result["passed"] == 10 and result["failed"] == 3, f"Got {result}"


def test_cargo_result_unchanged(worker):
    output = "test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n"
    result = worker._verify_count_from(output, rc=0)
    assert result is not None
    assert result["passed"] == 5 and result["failed"] == 0, f"Got {result}"


def test_all_collection_errors_is_unmeasured_not_failed(worker):
    """Every module failed to import: pytest prints 'N error(s)' and ran 0 tests.

    This is the dependency-base case: on a host that lacks a base package, the
    base and the head both print the exact same '2 errors in 0.05s' line.
    Counting those as 2 failed tests would make base and head equal and let the
    verify pass having tested nothing.
    """
    output = (
        "ERROR tests/test_a.py\n"
        "ERROR tests/test_b.py\n"
        "=========================== short test summary info ============================\n"
        "ERROR tests/test_a.py\n"
        "ERROR tests/test_b.py\n"
        "!!!!!!!!!!!!!!!!!!! Interrupted: 2 errors during collection !!!!!!!!!!!!!!!!!!!\n"
        "====================== 2 errors in 0.05s =======================\n"
    )
    result = worker._verify_count_from(output, rc=2)
    assert result is None, f"Expected None for a run that tested nothing, got {result}"


def test_collection_errors_with_passed_tests_are_partial_counts(worker):
    """Some tests ran, others failed to collect: the errors count, the run is partial."""
    output = (
        "ERROR tests/test_broken.py\n"
        "=================== 1 error, 3 passed in 0.40s ====================\n"
        "!!!!!!!!!!!! Interrupted: 1 error during collection !!!!!!!!!!!\n"
    )
    result = worker._verify_count_from(output, rc=1)
    assert result is not None, "Expected counts for a run that executed tests"
    assert result["passed"] == 3 and result["failed"] == 1, f"Got {result}"
    assert result.get("collection_errors") is True, f"Got {result}"


def test_clean_run_has_no_collection_errors_flag(worker):
    output = "=================== 4 passed in 0.20s ====================\n"
    result = worker._verify_count_from(output, rc=0)
    assert result is not None
    assert result == {"passed": 4, "failed": 0}, f"Got {result}"


def test_real_failures_have_no_collection_errors_flag(worker):
    output = "=================== 2 failed, 8 passed in 0.80s ====================\n"
    result = worker._verify_count_from(output, rc=1)
    assert result is not None
    assert result == {"passed": 8, "failed": 2}, f"Got {result}"
