"""The heartbeat must carry the disk/reaper facts the supervisor and doctor read.

The deployed worker reports the host's disk and reaper state on every heartbeat;
`hive/workers/supervisor_tools.py` (`host_health`: ``disk_pct``,
``reaper_last_run``, ``reap_ineffective``) and the doctor's ``doctor_disk`` pass
read exactly those fields, and the supervisor playbook's ``infra`` asks look for
them. The reference copy in this tree documented the gate and the accelerators
but not the reap facts, so the supervisor's disk asks could not be characterised
against it.

Ported: ``REAPER_HEARTBEAT_FIELDS``, the host-shared ``reaper-state.json``
reader, ``_reap_summary`` (the reaper's ``--json``), ``_disk_pct`` and
``reaper_heartbeat_fields``, plus a ``heartbeat_metadata()`` seam the loop calls
so the contract is testable. The reaper itself and the bus's reap/drain
directives stay where they are deployed — this is the reporting half only.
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
    spec = importlib.util.spec_from_file_location("hive_worker_heartbeat", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


@pytest.fixture
def state_file(worker, tmp_path, monkeypatch):
    """Point the host-shared reaper state at a temp dir."""
    clean = tmp_path / ".hive-clean"
    clean.mkdir()
    monkeypatch.setattr(worker, "_clean_dir", lambda: str(clean))
    return clean / "reaper-state.json"


def test_reap_summary_reads_the_reapers_json(worker):
    payload = json.dumps(
        {
            "removed_bytes": 1024,
            "refused_count": 3,
            "kept": [
                {"path": "/a", "bytes": 10, "kind": "dirty", "protected_by": "git status"},
                {"path": "/b", "bytes": 900, "kind": "busy", "protected_by": "busy marker"},
            ],
        }
    )
    out = worker._reap_summary(payload)
    assert out["reaper_freed_bytes"] == 1024 and out["reaper_refused"] == 3
    assert out["reaper_top_kept"][0]["path"] == "/b", "largest kept first"


def test_reap_summary_is_none_not_a_crash_on_junk(worker):
    for junk in ("", "not json", "[]", "null"):
        assert worker._reap_summary(junk) == {"reaper_freed_bytes": None}, junk


def test_the_state_file_is_read_and_corruption_is_empty(worker, state_file):
    state_file.write_text(json.dumps({"reaper_last_run": 123.0, "reaper_exit": 0}), encoding="utf-8")
    assert worker.reaper_state()["reaper_last_run"] == 123.0
    for bad in ("{not json", "[]", '"x"'):
        state_file.write_text(bad, encoding="utf-8")
        assert worker.reaper_state() == {}, bad
    state_file.unlink()
    assert worker.reaper_state() == {}


def test_the_heartbeat_reports_the_fields_the_supervisor_reads(worker, state_file, monkeypatch):
    state_file.write_text(
        json.dumps(
            {
                "reaper_last_run": 200.0,
                "reaper_exit": 0,
                "reaper_freed_bytes": 4096,
                "disk_pct_after": 61.0,
                "reap_trigger": "disk_gate",
                "reap_ineffective": True,
                "unknown_field": "dropped",
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(worker, "_disk_pct", lambda: 88.5)
    monkeypatch.setattr(worker, "disk_full", lambda *a, **k: "disk_full: still above the gate")
    fields = worker.reaper_heartbeat_fields()
    assert fields["disk_pct"] == 88.5
    assert fields["reaper_last_run"] == 200.0 and fields["reap_trigger"] == "disk_gate"
    assert fields["reap_ineffective"] is True
    assert fields["reap_enabled"] is True
    assert "unknown_field" not in fields, "only the documented fields ride the heartbeat"


def test_an_old_ineffective_reap_stops_mattering_once_the_disk_recovers(worker, state_file, monkeypatch):
    state_file.write_text(json.dumps({"reap_ineffective": True}), encoding="utf-8")
    monkeypatch.setattr(worker, "_disk_pct", lambda: 40.0)
    monkeypatch.setattr(worker, "disk_full", lambda *a, **k: "")
    assert worker.reaper_heartbeat_fields()["reap_ineffective"] is False


def test_the_metadata_block_carries_both_contracts(worker, state_file, monkeypatch):
    state_file.write_text(json.dumps({"reaper_last_run": 1.0}), encoding="utf-8")
    for name, value in (
        ("argonas_auth_state", lambda: {"ok": True}),
        ("draining", lambda: ""),
        ("build_busy", lambda: ""),
        ("disk_full", lambda *a, **k: ""),
        ("accelerators", lambda: []),
        ("_disk_pct", lambda: 55.0),
    ):
        monkeypatch.setattr(worker, name, value)
    body = worker.heartbeat_metadata()
    for key in ("current_job", "current_model", "argonas_auth", "draining", "build_busy", "disk_full", "accelerators"):
        assert key in body, key
    assert body["disk_pct"] == 55.0 and body["reaper_last_run"] == 1.0


def test_metadata_survives_an_unreadable_state(worker, monkeypatch):
    def boom():
        raise RuntimeError("state dir gone")

    monkeypatch.setattr(worker, "reaper_heartbeat_fields", boom)
    for name in ("argonas_auth_state", "draining", "build_busy", "disk_full", "accelerators"):
        monkeypatch.setattr(worker, name, lambda *a, _n=name, **k: "" if _n != "accelerators" else [])
    body = worker.heartbeat_metadata()
    assert "reaper_error" in body and "state dir gone" in body["reaper_error"]
