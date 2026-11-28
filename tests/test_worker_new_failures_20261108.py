"""``new_failures`` must say "none" when it measured none — not "unknown".

Serve-line twin of ``hv/ltd-newfailures-contract-20261108`` (rollout). ``_run_verify_job()``
recorded the delta as ``new_failures or None``, so a verify run whose head fails nothing
new wrote ``null`` — the same value a run that never measured would write. 34 of the 38
name-carrying verify rows in the 2026-11-07 window are in that state, nearly all because
the base already fails the same tests.

Nothing consumes the field yet (the cp's ``suite_verdict`` wiring is still stood off), and
that is exactly why the contract is worth pinning now: a gate that treats ``null`` as
unknown refuses clean deliveries, one that treats it as empty passes unmeasured ones.
"""

from __future__ import annotations

import importlib.util
import os
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
WORKER_PATH = ROOT / "deploy" / "hive_worker.py"


@pytest.fixture(scope="module")
def worker():
    """Load ``deploy/hive_worker.py`` with the worker-lineage sidecars stubbed (same set
    ``tests/test_worker_attr_range_20261107.py`` uses; the serve checkout has no
    ``hive/codex_delivery.py``)."""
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
    old_kind = os.environ.get("WORKER_KIND")
    os.environ["WORKER_KIND"] = "zeroclaw"
    try:
        spec = importlib.util.spec_from_file_location("hive_worker_new_failures", WORKER_PATH)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        if old_kind is None:
            os.environ.pop("WORKER_KIND", None)
        else:
            os.environ["WORKER_KIND"] = old_kind
    yield module
    for name, original in originals.items():
        if original is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = original


def test_no_new_failures_is_an_empty_list_not_none(worker):
    assert worker.new_failures_of(["a", "b"], ["a", "b"]) == []


def test_a_subset_is_still_no_new_failures(worker):
    assert worker.new_failures_of(["a", "b", "c"], ["c"]) == []


def test_a_new_failure_is_named(worker):
    assert worker.new_failures_of(["a"], ["a", "b::test_x"]) == ["b::test_x"]


def test_base_only_failures_are_not_carried_over(worker):
    assert worker.new_failures_of(["old::test"], ["new::test"]) == ["new::test"]


def test_duplicates_collapse_and_order_is_stable(worker):
    assert worker.new_failures_of(["a"], ["z", "z", "b"]) == ["b", "z"]


def test_an_empty_suite_pair_is_empty(worker):
    assert worker.new_failures_of([], []) == []
