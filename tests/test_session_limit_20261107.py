"""A refused session must read as a daemon fault, not as a delivery.

Live 2026-11-07: twenty-four `session_limit: daemon session capacity reached`
rows in one window, nineteen of them on ACHILLES, every one stuck as a hard
failure. The control plane already has the rule that turns such a row into a
re-offer (`hive/cp/disposition.py`, `daemon_fault_evidence` -> `session_limit`),
but it refuses any row whose text names the author's own outcome, and the worker
was printing exactly such a phrase:

    no commits on top of base <sha>; exit code 60: ... last recorded reason:
    session_limit: daemon session capacity reached

The author never started, so "no commits" is not a delivery fact. The delivery
statement is now suppressed when the loop's own teardown reason is
`session_limit`, which lets the existing control-plane rule see the row for what
it is.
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
    spec = importlib.util.spec_from_file_location("hive_worker_session_limit", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


NO_COMMITS_EVIDENCE = {"base_sha": "a" * 40, "commits": [], "head_sha": ""}


def test_a_refused_session_prints_no_delivery_statement(worker):
    text = worker.delivery_failure_reason(
        60, NO_COMMITS_EVIDENCE, {}, {}, {}, never_started=True
    )
    assert "no commits on top of base" not in text, text


def test_an_ordinary_run_still_states_the_missing_delivery(worker):
    text = worker.delivery_failure_reason(60, NO_COMMITS_EVIDENCE, {}, {}, {})
    assert "no commits on top of base" in text, text


def test_the_loop_reason_is_read_from_the_teardown(worker):
    record = {"teardown": {"reason": "session_limit: daemon sessions"}}
    assert worker.loop_final_reason(record) == "session_limit: daemon sessions"
    assert worker.loop_final_reason(None) == ""
    assert worker.loop_final_reason({}) == ""
    assert worker.loop_final_reason({"teardown": {"reason": "exhausted"}}) == "exhausted"


def test_a_malformed_teardown_is_still_an_empty_reason(worker):
    """The reader is on the failure path, so every malformed shape must read as "no category".

    ``loop_final_reason`` feeds the control plane's daemon-fault rules, which key
    on the category. A record arrives here half-written in exactly the cases that
    matter -- a driver killed mid-teardown, a hand-edited row, an older schema --
    so a ``teardown`` that is not a mapping, a ``reason`` that is null, or a
    record that is not a dict at all must be "" rather than an exception raised
    inside the handler that is trying to explain a failure.
    """
    assert worker.loop_final_reason({"teardown": "oops"}) == ""
    assert worker.loop_final_reason({"teardown": {"reason": None}}) == ""
    assert worker.loop_final_reason({"teardown": {}}) == ""
    assert worker.loop_final_reason([1, 2]) == ""
    assert worker.loop_final_reason({"teardown": {"reason": "  LIMIT "}}) == "limit"


def test_the_caller_asks_the_question(worker):
    """The composed reason for a refused session must not claim a delivery."""
    record = {"teardown": {"reason": "session_limit: daemon sessions"}}
    tail = "zoder: error: loop ended unresolved after 1 iteration(s); last recorded reason: session_limit: daemon session capacity reached"
    text = worker.build_failure_error("failed", 60, tail, record, NO_COMMITS_EVIDENCE, {}, {})
    assert "session_limit" in text.lower(), text
    assert "no commits on top of base" not in text, text


def test_an_ordinary_failure_still_names_the_missing_delivery(worker):
    text = worker.build_failure_error("failed", 60, "boom", {}, NO_COMMITS_EVIDENCE, {}, {})
    assert "no commits on top of base" in text, text
