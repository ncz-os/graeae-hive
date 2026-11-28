"""An unmeasurable suite keeps its output tail, so the next cycle can diagnose it.

Live 2026-11-07, twice: `suite root produced no pass/fail summary (exit 1)` on a
BASE tree whose root suite passes every certification run (400 s), and
`suite cargo produced no pass/fail summary (exit 101)`. The row says the parser
found no counts, and nothing else — the child's full result is purged from the
bus before anyone can read it, so the cause is unknowable after the fact. The
first one stayed unexplained for a whole cycle.

The worker now records a bounded, redacted tail of the run's output on the row
whenever it cannot measure a suite, under the key the doctor actually reads
(`result.tail`, rendered by hive/workers/doctor_supervisor.py). It is evidence,
not a verdict: the class and the gate are unchanged (no counts is still unknown,
never a pass).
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
            module.resolve_private_clone_url = lambda *a, **kw: None
        originals["hive." + name] = sys.modules.get("hive." + name)
        sys.modules["hive." + name] = module
    spec = importlib.util.spec_from_file_location("hive_worker_suite_tail", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


class _Done:
    returncode = 1
    stderr = ""


def test_an_unmeasured_suite_carries_its_tail(worker, tmp_path):
    _Done.stdout = "line one\nline two\nno counts anywhere\n"
    measured = worker._verify_run_suites(str(tmp_path), [("tests", ["python3", "x"])], runner=lambda *a, **k: _Done())
    assert "unmeasured" in measured
    assert "no counts anywhere" in measured["tail"], measured["tail"]


def test_the_tail_is_bounded(worker, tmp_path):
    _Done.stdout = "\n".join(f"line {i}" for i in range(5000))
    measured = worker._verify_run_suites(str(tmp_path), [("tests", ["python3", "x"])], runner=lambda *a, **k: _Done())
    assert len(measured["tail"]) <= worker.SUITE_TAIL_MAX, len(measured["tail"])


def test_the_tail_is_redacted(worker, tmp_path):
    _Done.stdout = "EIH_API_KEY=sk-live-abcdef0123456789\nsomething else broke\n"
    measured = worker._verify_run_suites(str(tmp_path), [("tests", ["python3", "x"])], runner=lambda *a, **k: _Done())
    assert "sk-live-abcdef0123456789" not in measured["tail"], measured["tail"]


def test_a_measured_suite_carries_no_tail(worker, tmp_path):
    class Ok:
        returncode = 0
        stdout = "3 passed in 0.1s"
        stderr = ""

    measured = worker._verify_run_suites(str(tmp_path), [("tests", ["python3", "x"])], runner=lambda *a, **k: Ok())
    assert "unmeasured" not in measured and "tail" not in measured


def test_the_row_key_is_the_one_the_doctor_reads():
    """The tail is only evidence if it lands where the doctor looks.

    The reviewer loop reads ``result["tail"]`` (``hive/cp/reviewer.py``
    ``verdict_completion_decision``; the retired doctor supervisor rendered the
    same key), and the deployed worker on the rollout line writes ``tail``. The serve copy used
    to write ``suite_output_tail`` here -- a key nothing reads, so the evidence
    was recorded and then invisible. The key is a contract, not a local choice.
    """
    src = WORKER_PATH.read_text()
    assert "suite_output_tail" not in src, "a private row key hides the tail from every reader"
    assert 'tail=measured.get("tail")' in src, "the unmeasured row must carry the tail"
    reader = (ROOT / "hive" / "cp" / "reviewer.py").read_text()
    assert 'result.get("tail")' in reader, "the reviewer loop's reader is the contract"
