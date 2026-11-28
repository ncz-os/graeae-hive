"""An unset HIVE_URL is an unreachable bus, never a relative-URL ValueError.

The deployed worker guards this in `_http` (operator rule 2026-10-29: "no baked-in
bus"); this tree's reference copy relied on `main()` refusing to poll, so any
call that reached `_http` with the variable unset -- a sidecar invocation, a
unit whose environment is broken after startup, a test harness that exercises a
job path -- raised `ValueError: unknown url type` out of a job instead of
answering "the bus is not configured".

Live 2026-11-06/07, the bus can also be *unreachable* rather than unset (the
Oracle instance behind /v1/jobs went down at 17:26Z and every endpoint answered
500 DPY-6001). `_http` returns the code and the caller decides; that part is
shared. This pins only the "no bus at all" case.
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
    spec = importlib.util.spec_from_file_location("hive_worker_http_guard", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


def test_an_unset_bus_answers_zero_and_does_not_raise(worker, monkeypatch):
    monkeypatch.setattr(worker, "HIVE_URL", "")
    code, payload = worker._http("GET", "/v1/jobs?limit=1")
    assert code == 0 and payload is None


def test_an_unset_bus_never_opens_a_connection(worker, monkeypatch):
    import urllib.request

    monkeypatch.setattr(worker, "HIVE_URL", "")

    def boom(*a, **kw):
        raise AssertionError("no request may be attempted without a bus URL")

    monkeypatch.setattr(urllib.request, "urlopen", boom)
    assert worker._http("PATCH", "/v1/jobs/x", {"status": "failed"}) == (0, None)


def test_a_configured_bus_is_still_called(worker, monkeypatch):
    import urllib.request

    seen = {}

    class Resp:
        status = 200

        def read(self):
            return b'{"ok": true}'

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def fake_urlopen(request, timeout=None):
        seen["url"] = request.full_url
        return Resp()

    monkeypatch.setattr(worker, "HIVE_URL", "http://bus.invalid:5005")
    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    code, payload = worker._http("GET", "/v1/jobs?limit=1")
    assert code == 200 and payload == {"ok": True}
    assert seen["url"] == "http://bus.invalid:5005/v1/jobs?limit=1"
