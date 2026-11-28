"""A terminal PATCH must survive a transient bus error, not lose the job's result.

Live 2026-11-06T17:26Z: PYTHIA's Oracle instance lost its PMON and every bus
endpoint answered 500 (DPY-6001) for hours. `patch_job` sent its PATCH once: a
worker that finished a job during a blip lost the result entirely, the row stayed
`claimed`, and only the orphan reaper could rescue it -- with the work thrown
away. The same shape appears on every bus restart (the ASGI "returned without
completing response" lines are in-flight cuts).

The fix is bounded and narrow: a TERMINAL patch (done / needs-review / failed /
cancelled) that answers 5xx, a connection error (code 0) or a timeout is retried
a few times with a short backoff before the existing WARNING is printed. A 4xx
-- including the 409 a duplicate PATCH earns -- is never retried: it is an
answer, not a blip.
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
    spec = importlib.util.spec_from_file_location("hive_worker_patch_retry", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


@pytest.fixture
def quiet(worker, monkeypatch):
    monkeypatch.setattr(worker, "_urn", "urn:agent:zeroclaw:test:1")
    monkeypatch.setattr(worker, "_redact_tree", lambda value: value)
    monkeypatch.setattr(worker, "_claim_provenance", lambda job_id: {})
    monkeypatch.setattr(worker, "_terminal_patch_already_sent", lambda *a: False)
    monkeypatch.setattr(worker, "_note_terminal_posted", lambda *a: None)
    monkeypatch.setattr(worker.time, "sleep", lambda *_a, **_k: None)
    return worker


def _serve(monkeypatch, worker, codes):
    calls = []
    seq = list(codes)

    def fake_http(method, path, body=None, timeout=15):
        calls.append((method, path))
        return seq.pop(0) if seq else 200, None

    monkeypatch.setattr(worker, "_http", fake_http)
    return calls


def test_a_transient_500_is_retried_and_the_result_lands(quiet, monkeypatch):
    calls = _serve(monkeypatch, quiet, [500, 503, 200])
    assert quiet.patch_job("01a1c000-0000-7000-8000-000000000001", "done", {"commits": ["a"]}) is True
    assert len(calls) == 3, calls


def test_a_connection_error_is_retried(quiet, monkeypatch):
    calls = _serve(monkeypatch, quiet, [0, 200])
    assert quiet.patch_job("01a1c000-0000-7000-8000-000000000002", "failed", {}) is True
    assert len(calls) == 2, calls


def test_a_sustained_outage_still_fails_after_the_bound(quiet, monkeypatch):
    calls = _serve(monkeypatch, quiet, [500, 500, 500, 500, 500, 500])
    assert quiet.patch_job("01a1c000-0000-7000-8000-000000000003", "done", {}) is False
    assert len(calls) == quiet.TERMINAL_PATCH_ATTEMPTS, calls


def test_a_4xx_is_an_answer_not_a_blip(quiet, monkeypatch):
    calls = _serve(monkeypatch, quiet, [403])
    assert quiet.patch_job("01a1c000-0000-7000-8000-000000000004", "done", {}) is False
    assert len(calls) == 1, calls


def test_a_duplicate_patch_409_is_not_retried(quiet, monkeypatch):
    calls = _serve(monkeypatch, quiet, [409])
    assert quiet.patch_job("01a1c000-0000-7000-8000-000000000005", "done", {}) is False
    assert len(calls) == 1, calls


def test_a_running_patch_is_not_retried(quiet, monkeypatch):
    """Only a TERMINAL result is worth retrying; a claim renewal is not."""
    calls = _serve(monkeypatch, quiet, [500, 200])
    quiet.patch_job("01a1c000-0000-7000-8000-000000000006", "claimed", {})
    assert len(calls) == 1, calls


def test_the_retry_bound_is_small(quiet):
    assert 2 <= quiet.TERMINAL_PATCH_ATTEMPTS <= 5
    assert quiet.TERMINAL_PATCH_BACKOFF_S <= 2.0
