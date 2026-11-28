"""When a suite cannot be measured, say WHY -- compile vs collection vs silence.

Live 2026-11-07 (two rows in one window): a zoder verify child failed
``suite_unmeasurable`` with "suite cargo produced no pass/fail summary (exit
101)", and a graeae-hive one with "suite tests produced no pass/fail summary
(exit 1)". Exit 101 from cargo is a **compile failure** (it never reaches
``test result:``), and pytest's exit 1 with no counts is a **collection** failure
(a fixture import blew up, so no test ran). Both were reported as the same
anonymous "could not measure", which tells an operator nothing and hides a red
tree behind an unknown.

The class stays ``suite_unmeasurable`` (the gate reads counts, and no counts is
still unknown — never a pass); only the message now leads with the cause and its
first error line.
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
    spec = importlib.util.spec_from_file_location("hive_worker_suite_hint", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


def test_a_cargo_compile_failure_names_itself(worker):
    out = (
        "   Compiling zoder v0.1.0\n"
        "error[E0432]: unresolved import `crate::missing`\n"
        " --> src/main.rs:3:5\n"
        "error: could not compile `zoder` (bin \"zoder\") due to 1 previous error\n"
    )
    hint = worker._suite_failure_hint(out)
    assert hint.startswith("compile failed"), hint
    assert "could not compile" in hint or "E0432" in hint, hint


def test_a_pytest_collection_failure_names_itself(worker):
    out = (
        "==================================== ERRORS ====================================\n"
        "____________________ ERROR collecting tests/test_x.py ____________________\n"
        "ImportError: cannot import name 'thing' from 'hive.core'\n"
        "!!!!!!!!!!!!!!!!!!! Interrupted: 1 error during collection !!!!!!!!!!!!!!!!!!!!\n"
    )
    hint = worker._suite_failure_hint(out)
    assert hint.startswith("collection failed"), hint
    assert "ImportError" in hint or "Interrupted" in hint, hint


def test_silence_stays_silence(worker):
    assert worker._suite_failure_hint("") == ""
    assert worker._suite_failure_hint("just some output\nwith nothing useful") == ""


def test_the_unmeasured_message_carries_the_hint(worker, tmp_path):
    class Done:
        returncode = 101
        stdout = "error: could not compile `zoder` (bin \"zoder\") due to 1 previous error\n"
        stderr = ""

    measured = worker._verify_run_suites(str(tmp_path), [("cargo", ["cargo", "test"])], runner=lambda *a, **k: Done())
    assert "unmeasured" in measured, measured
    message = measured["unmeasured"]
    assert "produced no pass/fail summary" in message and "compile failed" in message, message


def test_an_ordinary_failure_message_is_unchanged(worker, tmp_path):
    class Done:
        returncode = 1
        stdout = "some test output without markers\n"
        stderr = ""

    measured = worker._verify_run_suites(str(tmp_path), [("tests", ["python3", "x"])], runner=lambda *a, **k: Done())
    assert measured["unmeasured"] == "suite tests produced no pass/fail summary (exit 1)", measured
