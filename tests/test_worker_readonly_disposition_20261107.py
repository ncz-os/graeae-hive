"""A read-only row is never "delivered work awaiting review".

Live 2026-11-07: three ``review:`` children sat in ``needs-review`` (two with
``loop_unresolved_work_rescued``), and the doctor watch logged the class every
30 minutes as *"needs-review META rows swept as stale with no resolution"*
(four an hour). Nobody reviews a review: the worker's delivery mapping was
written for authoring jobs and applied to every kind, so a review whose zoder
loop ended unresolved was parked in the one queue that cannot answer it.

The mapping now takes the kind: a read-only row is ``done`` (the loop finished
and the artifact is complete) or ``failed`` with the loop's own reason, never
``needs-review``. Authoring kinds are unchanged.

The prefix list mirrors the bus's ``hive.bus.domain.jobs.READONLY_KINDS`` and
the test pins them together, so the worker cannot drift from the bus again.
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
    spec = importlib.util.spec_from_file_location("hive_worker_readonly", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


def _ready(worker, monkeypatch):
    """The evidence shape ``completion_ready`` accepts: commits, clean tree, pushed."""
    monkeypatch.setattr(worker, "completion_ready", lambda evidence: bool(evidence.get("ready")))


def test_a_readonly_row_that_failed_is_failed_not_needs_review(worker, monkeypatch):
    _ready(worker, monkeypatch)
    status, reason = worker.resolve_delivery_status(1, {"ready": True}, {}, readonly=True)
    assert (status, reason) == ("failed", "loop_unresolved")


def test_a_readonly_row_with_a_finished_loop_is_done(worker, monkeypatch):
    _ready(worker, monkeypatch)
    assert worker.resolve_delivery_status(0, {"ready": True}, {}, readonly=True) == ("done", None)


def test_a_readonly_row_that_finished_without_an_artifact_fails(worker, monkeypatch):
    _ready(worker, monkeypatch)
    status, reason = worker.resolve_delivery_status(0, {"ready": False}, {}, readonly=True)
    assert (status, reason) == ("failed", "completion_evidence_missing")


def test_authoring_dispositions_are_unchanged(worker, monkeypatch):
    _ready(worker, monkeypatch)
    # the rescued branch: delivered work that a person must look at
    assert worker.resolve_delivery_status(1, {"ready": True}, {}) == ("needs-review", "loop_unresolved_work_rescued")
    assert worker.resolve_delivery_status(0, {"ready": False}, {}) == ("needs-review", "completion_evidence_missing")
    assert worker.resolve_delivery_status(0, {"ready": True}, {}) == ("done", None)
    assert worker.resolve_delivery_status(1, {"ready": False}, {}) == ("failed", "loop_unresolved")


@pytest.mark.parametrize("kind", ["review:build:zeroclaw", "REVIEW:fix:test", "audit:x", "investigate:x", "probe:x", "verify:build:zeroclaw"])
def test_readonly_families_match_at_a_token_boundary(worker, kind):
    assert worker.is_readonly_kind(kind) is True


@pytest.mark.parametrize("kind", ["review", "reviewing", "reviewer-migration", "build:zeroclaw", "fix:test", "", None])
def test_authoring_families_are_not_matched(worker, kind):
    assert worker.is_readonly_kind(kind) is False


def test_the_worker_prefixes_are_the_bus_contract(worker):
    from hive.bus.domain.jobs import READONLY_KINDS

    assert tuple(worker.READONLY_KIND_PREFIXES) == tuple(READONLY_KINDS), (
        "the worker's read-only families drifted from hive.bus.domain.jobs.READONLY_KINDS"
    )
