"""A verify run must name the failing tests, not just count them.

Live 2026-11-07, one window: of 410 done verify children with counts, **360 heads
have at least one failing test** and **136 have `head_failed == base_failed > 0`**
-- the merge gate's `suite_verdict` calls those "not worse" on counts alone. It
cannot tell "the same pre-existing failures" from "one test fixed, one new
failure", which is exactly the hole the reference verifier closes with junit
failing-name diffs (`COMPARED_SUITES`).

The worker now asks pytest for a junit report and records the failing test ids
for the base and the head, plus `new_failures` (head minus base) on the row. It
is additive: counts and the class are unchanged, and a missing or unreadable
report simply means no names.
"""

from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
WORKER_PATH = ROOT / "deploy" / "hive_worker.py"

JUNIT = """<?xml version="1.0" encoding="utf-8"?>
<testsuites><testsuite name="pytest" errors="0" failures="2" skipped="0" tests="5">
<testcase classname="tests.test_a" name="test_ok" time="0.01"/>
<testcase classname="tests.test_a" name="test_bad" time="0.01"><failure message="assert False">x</failure></testcase>
<testcase classname="tests.test_b" name="test_err" time="0.01"><error message="boom">x</error></testcase>
<testcase classname="tests.test_b" name="test_ok2" time="0.01"/>
</testsuite></testsuites>
"""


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
            module.resolve_private_clone_url = lambda *a, **kw: None
        originals["hive." + name] = sys.modules.get("hive." + name)
        sys.modules["hive." + name] = module
    spec = importlib.util.spec_from_file_location("hive_worker_junit", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


def test_failing_ids_come_from_the_junit_report(worker, tmp_path):
    path = tmp_path / "j.xml"
    path.write_text(JUNIT, encoding="utf-8")
    ids = worker._junit_failures(str(path))
    assert ids == ["tests.test_a::test_bad", "tests.test_b::test_err"], ids


def test_a_missing_or_junk_report_yields_no_names(worker, tmp_path):
    assert worker._junit_failures(str(tmp_path / "nope.xml")) == []
    bad = tmp_path / "bad.xml"
    bad.write_text("{not xml", encoding="utf-8")
    assert worker._junit_failures(str(bad)) == []


def test_a_passing_report_has_no_names(worker, tmp_path):
    path = tmp_path / "ok.xml"
    path.write_text(
        '<?xml version="1.0"?><testsuites><testsuite><testcase classname="t" name="ok"/></testsuite></testsuites>',
        encoding="utf-8",
    )
    assert worker._junit_failures(str(path)) == []


def test_the_suite_run_records_the_failing_ids(worker, tmp_path):
    """A real pytest run: two failures, both named."""
    (tmp_path / "test_x.py").write_text(
        "def test_a():\n    assert False\n\ndef test_b():\n    assert 0\n\ndef test_ok():\n    assert True\n",
        encoding="utf-8",
    )
    measured = worker._verify_run_suites(str(tmp_path), [("tests", worker._PYTEST_ROOT + ["test_x.py"])])
    assert "unmeasured" not in measured, measured
    assert measured["failed"] == 2
    names = measured.get("failures") or []
    assert any(n.endswith("::test_a") for n in names) and any(n.endswith("::test_b") for n in names), names


def test_the_junit_file_does_not_pollute_the_tree(worker, tmp_path):
    (tmp_path / "test_y.py").write_text("def test_ok():\n    assert True\n", encoding="utf-8")
    worker._verify_run_suites(str(tmp_path), [("tests", worker._PYTEST_ROOT + ["test_y.py"])])
    assert not list(tmp_path.glob("*.xml")), list(tmp_path.glob("*.xml"))


def test_cached_counts_come_back_as_ints(worker):
    assert worker._counts_or_none({"passed": "5", "failed": "0"}) == {"passed": 5, "failed": 0}
    # everything else a fresh run sends (suites, failing ids) survives a cache hit
    kept = worker._counts_or_none({"passed": 3, "failed": 1, "failures": ["t::a"], "suites": {"tests": {"passed": 3}}})
    assert kept["failures"] == ["t::a"] and kept["suites"] == {"tests": {"passed": 3}}
    assert worker._counts_or_none({"passed": 0, "failed": 0}) is None
