"""A pytest invocation must print the summary line the verifier counts.

Live 2026-11-07: verify child 01a1b106-fd24 (repo graeae-hive) failed
``suite_unmeasurable`` with "suite tests produced no pass/fail summary (exit 1)"
on the BASE tree. graeae-hive's ``pyproject.toml`` already sets
``addopts = "-q"``; the worker added its own ``-q``, so pytest ran at ``-qq`` and
printed no counts line at all. The counts parser then answers "could not
measure", which is never a pass -- the row's gates stayed unknown and the
verification was re-requested.

The reference verifier (``hive/workers/hive_verifier.run_python_suite``) says
exactly this in its docstring, and the deployed worker on the rollout line does
not pass ``-q`` at all: it is only this tree's reference copy that drifts. The
tests below pin the invocation and then prove it end to end with real pytest.
"""

from __future__ import annotations

import importlib.util
import subprocess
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


def test_the_worker_does_not_add_its_own_quiet_flag(worker):
    """A repo whose addopts already say ``-q`` would run at ``-qq`` and print nothing."""
    assert "-q" not in worker._PYTEST_ROOT, worker._PYTEST_ROOT
    assert "--quiet" not in worker._PYTEST_ROOT
    # the parts that are not about verbosity stay
    assert worker._PYTEST_ROOT[:3] == ["python3", "-m", "pytest"]
    assert "-p" in worker._PYTEST_ROOT and "no:cacheprovider" in worker._PYTEST_ROOT


def _repo_with_a_quiet_addopts(tmp_path: Path) -> Path:
    (tmp_path / "pyproject.toml").write_text('[tool.pytest.ini_options]\naddopts = "-q"\n', encoding="utf-8")
    tests = tmp_path / "tests"
    tests.mkdir()
    (tests / "test_sample.py").write_text(
        "def test_ok():\n    assert True\n\ndef test_bad():\n    assert False\n", encoding="utf-8"
    )
    return tmp_path


def test_a_repo_whose_addopts_say_q_is_still_measured(worker, tmp_path):
    """The live shape: graeae-hive's own addopts are ``-q``; the counts must arrive."""
    workspace = _repo_with_a_quiet_addopts(tmp_path)
    measured = worker._verify_run_suites(str(workspace), [("tests", worker._PYTEST_ROOT + ["tests"])])
    assert "unmeasured" not in measured, measured
    assert measured["passed"] == 1 and measured["failed"] == 1, measured


def test_the_measurement_is_a_real_pytest_run(worker, tmp_path):
    """Control: the same tree measured with a quiet flag proves the parser's failure mode.

    This is what the worker used to run, and it is why the row said "could not
    measure": no summary line exists to parse.
    """
    workspace = _repo_with_a_quiet_addopts(tmp_path)
    proc = subprocess.run(
        ["python3", "-m", "pytest", "-q", "-p", "no:cacheprovider", "tests"],
        cwd=str(workspace),
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 1
    assert worker._verify_count_from((proc.stdout or "") + "\n" + (proc.stderr or ""), proc.returncode) is None
