"""A read-only job never commits, so "no commits" is not a delivery verdict.

Live 2026-11-07: eleven of thirteen failures in one window were review children
carrying

    no commits on top of base <sha>; exit code 20: [zoder] session ... cancel not
    confirmed ... daemon did not acknowledge

The control plane has rules for exactly that shape (a cancelled session or a
refused one is a daemon fault, re-offer elsewhere), but they refuse any row whose
text names the author's own outcome -- and "no commits on top of base" is one of
those markers. A review never commits: the phrase says nothing about the author,
and it kept eleven review failures a window from being re-offered.

It is now suppressed for read-only kinds, while build jobs keep it.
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
    spec = importlib.util.spec_from_file_location("hive_worker_ro_delivery", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


NO_COMMITS = {"base_sha": "a" * 40, "commits": [], "head_sha": ""}
CANCEL_TAIL = (
    "[zoder] session 9c609c83 cancel not confirmed after 2 attempt(s) "
    "(daemon did not acknowledge session/cancel); zoder: error: loop ended unresolved"
)


def test_a_read_only_failure_does_not_claim_a_delivery(worker):
    text = worker.delivery_failure_reason(
        20, NO_COMMITS, {}, {}, {}, readonly=True
    )
    assert "no commits on top of base" not in text, text


def test_a_build_failure_still_states_the_missing_delivery(worker):
    text = worker.delivery_failure_reason(20, NO_COMMITS, {}, {}, {})
    assert "no commits on top of base" in text, text


def test_a_failed_review_keeps_the_cancel_shape(worker):
    """The composed reason must carry the cancel text and no delivery phrase."""
    text = worker.build_failure_error(
        "failed", 20, CANCEL_TAIL, {}, NO_COMMITS, {}, {}, readonly=True
    )
    assert "cancel not confirmed" in text, text
    assert "no commits on top of base" not in text, text


def test_the_call_site_asks_about_the_kind(worker):
    src = Path(worker.__file__).read_text()
    assert "readonly=is_readonly_kind(" in src
