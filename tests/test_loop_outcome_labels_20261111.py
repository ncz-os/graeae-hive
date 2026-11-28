"""Loop outcomes say what will (or did) happen, not what was attempted (2026-11-11).

Two mislabels found auditing the runner's doctor loops:

* ``triage.decide`` counted a CAPPED entry (``allow_execute=False``, which the
  handler refuses) as ``acted``. The author-gap decide already settled this
  (review 2026-11-10): the summary counts what the sweep WILL do, so a capped
  entry is explained, not acted.
* ``continuation_sweep.apply_continuation`` returned ``executed: True`` for
  every outcome, including ``failed`` (the submit was rejected) and ``refused``
  (the core wrote nothing). The record now says ``executed: False`` for those
  and carries the core's error text.
"""

from __future__ import annotations

import asyncio
import types
from typing import Any

import pytest

from hive.core import doctor_core
from hive.cp import continuation_sweep, triage
from hive.workers import doctor
from hive.workers import doctor_remediation as dr

NOW = 1_762_000_000.0


class _State:
    loaded_ok = True
    persist_ok = True

    def __init__(self):
        self.data: dict = {}

    def value(self, key, default=None):
        return self.data.get(key, default)

    def set_value(self, key, value, ttl=None):
        self.data[key] = value


def _triage_row(jid: str) -> dict:
    return {
        "id": jid,
        "kind": "triage:build:zeroclaw",
        "status": "queued",
        "description": "3 fails on build:zeroclaw",
        "repo": "mnemos",
        "project": "mnemos",
        "result": {},
    }


@pytest.fixture
def triage_env(monkeypatch):
    monkeypatch.delenv(triage.MODE_ENV, raising=False)
    monkeypatch.setattr(doctor, "STATE", _State())
    monkeypatch.setattr(doctor, "process_triage_job", lambda job: {"exit_code": 0})
    monkeypatch.setattr(doctor, "patch_job", lambda *a, **k: None)
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **k: None)
    monkeypatch.setattr(doctor, "dlq_protected", lambda job: False)
    monkeypatch.setattr(doctor, "loop_attempts", lambda job_id, window=None, at=None: [])


def test_triage_counts_a_capped_entry_as_explained_not_acted(triage_env, monkeypatch):
    monkeypatch.setattr(triage, "MAX_PER_SWEEP", 2)
    rows = [_triage_row(f"01aaaaaa{n:04d}-0000") for n in range(3)]
    entries, reason = asyncio.run(triage.decide(None, rows, now=NOW))
    assert reason is None
    acts = [e for e in entries if e.get("action") == triage.ACT_PROCESS_TRIAGE]
    assert [e["inputs"]["allow_execute"] for e in acts] == [True, True, False]
    summary = entries[-1]
    assert summary["rule"] == triage.RULE_SUMMARY
    assert summary["outcome"]["scanned"] == 3
    assert summary["outcome"]["acted"] == 2
    assert summary["outcome"]["explained"] == 1
    assert summary["inputs"]["acted"] == 2
    assert summary["outcome"]["unexplained"] == []


def _bus_row() -> dict:
    return {
        "id": "01aaaaaaaaaa-0000",
        "kind": "build:widget",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/feature-x",
        "result": {},
    }


@pytest.fixture
def continuation_env(monkeypatch):
    monkeypatch.delenv(continuation_sweep.MODE_ENV, raising=False)
    monkeypatch.setattr(doctor, "STATE", _State())
    monkeypatch.setattr(doctor_core, "STATE", _State())
    monkeypatch.setattr(doctor, "_verify_head_probe_for", lambda job: None)
    monkeypatch.setattr(doctor, "EVAL_SKIP", None)
    monkeypatch.setattr(doctor_core, "verify_head_probe_for", lambda job: None)
    monkeypatch.setattr(doctor_core, "EVAL_SKIP", None)
    holder: dict[str, Any] = {}

    def continue_one(row, **kwargs):
        return holder["outcome"], holder.get("spec")

    monkeypatch.setattr(dr, "continue_one", continue_one)
    return holder


def _outcome(status: str, **extra: Any):
    return types.SimpleNamespace(status=status, cause="continuation", detail="detail", attempts=1, **extra)


def test_continuation_handler_reports_a_failed_submit_as_not_executed(continuation_env):
    continuation_env["outcome"] = _outcome(dr.FAILED, error="submit http=503")
    continuation_env["spec"] = {"kind": "fix"}
    out = continuation_sweep.apply_continuation(None, {"job_id": "01aaaaaaaaaa-0000", "inputs": {}}, _bus_row())
    assert out["status"] == dr.FAILED
    assert out["executed"] is False
    assert out["error"] == "submit http=503"


def test_continuation_handler_reports_a_core_refusal_as_not_executed(continuation_env):
    continuation_env["outcome"] = _outcome(dr.REFUSED, reason="lineage unknown")
    out = continuation_sweep.apply_continuation(None, {"job_id": "01aaaaaaaaaa-0000", "inputs": {}}, _bus_row())
    assert out["status"] == dr.REFUSED
    assert out["executed"] is False


@pytest.mark.parametrize("status", [dr.APPLIED, dr.NO_CHANGE, dr.ESCALATED, dr.GREEN])
def test_continuation_handler_keeps_executed_for_every_other_outcome(continuation_env, status):
    continuation_env["outcome"] = _outcome(status)
    out = continuation_sweep.apply_continuation(None, {"job_id": "01aaaaaaaaaa-0000", "inputs": {}}, _bus_row())
    assert out["status"] == status
    assert out["executed"] is True
    assert "error" not in out
