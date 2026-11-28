"""The worker's heartbeat facts and the supervisor's host_health must agree.

Cycle 196 gave the reference worker the disk/reaper fields the deployed one
emits; `hive/workers/supervisor_tools.host_health` is their only reader in this
tree (the supervisor playbook's ``infra`` asks go through it). Nothing pinned the
two together, so either side could rename a key and the supervisor would simply
report nothing -- silently, because a read tool never fails the supervisor.

This drives the worker's own ``heartbeat_metadata()`` into ``host_health`` and
asserts the numbers the playbook asks for arrive: ``disk_pct``,
``reaper_last_run_age_sec`` and ``reap_ineffective``.
"""

from __future__ import annotations

import importlib.util
import json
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
    spec = importlib.util.spec_from_file_location("hive_worker_supervisor_contract", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


@pytest.fixture
def busy_host(worker, tmp_path, monkeypatch):
    """A full host whose last reap failed to help, as the worker would report it."""
    clean = tmp_path / ".hive-clean"
    clean.mkdir()
    (clean / "reaper-state.json").write_text(
        json.dumps({"reaper_last_run": 1000.0, "reaper_exit": 0, "reap_ineffective": True, "reap_trigger": "disk_gate"}),
        encoding="utf-8",
    )
    monkeypatch.setattr(worker, "_clean_dir", lambda: str(clean))
    monkeypatch.setattr(worker, "_disk_pct", lambda: 88.5)
    monkeypatch.setattr(worker, "disk_full", lambda *a, **k: "disk_full: 88.5% used")
    for name, value in (
        ("argonas_auth_state", lambda: {"ok": True}),
        ("draining", lambda: ""),
        ("build_busy", lambda: ""),
        ("accelerators", lambda: []),
    ):
        monkeypatch.setattr(worker, name, value)
    monkeypatch.setattr(worker, "_current_job_id", "01a1e000-0000-7000-8000-000000000001")
    return worker


def test_the_supervisor_sees_the_disk_and_reaper_facts(busy_host):
    from hive.workers.supervisor_tools import host_health

    now = 1600.0
    body = busy_host.heartbeat_metadata()
    out = host_health("hydra", [{"host": "hydra", "status": "online", "metadata": body, "last_heartbeat": now - 30}], now=now)
    assert out["disk_pct"] == 88.5, out
    assert out["reaper_last_run_age_sec"] == 600.0, out
    assert out["reap_ineffective"] is True, out
    assert out["busy"] == 1 and out["workers"] == 1


def test_a_recovered_disk_is_not_reported_as_an_ineffective_reap(busy_host, monkeypatch):
    from hive.workers.supervisor_tools import host_health

    monkeypatch.setattr(busy_host, "disk_full", lambda *a, **k: "")
    monkeypatch.setattr(busy_host, "_disk_pct", lambda: 40.0)
    now = 1600.0
    body = busy_host.heartbeat_metadata()
    out = host_health("hydra", [{"host": "hydra", "status": "online", "metadata": body, "last_heartbeat": now - 5}], now=now)
    assert out["disk_pct"] == 40.0
    assert out.get("reap_ineffective") is not True, "a later cleanup makes an old ineffective reap irrelevant"
    assert out["reaper_last_run_age_sec"] == 600.0


def test_the_tool_reports_a_host_with_no_heartbeats(busy_host):
    from hive.workers.supervisor_tools import host_health

    out = host_health("nowhere", [], now=1600.0)
    assert out["workers"] == 0 and "no agent heartbeats" in out["note"]
