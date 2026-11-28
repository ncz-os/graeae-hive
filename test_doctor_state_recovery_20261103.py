"""Incident 2026-11-03 14:36Z: the doctor refused every durable action for good.

Live evidence (zc-doctor on PYTHIA, file backend at
``~/.local/state/hive-doctor/state.json``):

* 14:35:15  last successful write of state.json (mtime never moved again);
* 14:36:07  ``dlq remove refused ... dlq_remove needs a scoped operator grant``;
* 14:36:13  first ``review followup failed ...: review dispatch refused: durable
  state unavailable``; from then on remediation, closure, continuation and
  review dispatch all refused every cycle.

Two defects compose:

1. ``DurableStateStore.consume_grant`` (file branch) set ``persist_ok =
   accepted``. A grant that is simply absent is a correct REFUSAL, not a failed
   write, but it flipped the store's durability flag to False.
2. ``persist_ok`` only ever went back to True on a later successful SAVE, and a
   successful LOAD never retried the unpersisted writes. Every doctor write path
   is gated on ``persist_ok``, so after the first failure nothing ever saved
   again and the store could not recover: a single transient failure (a refused
   grant, a stale-writer conflict with the grant CLI, one 5xx from the bus)
   became a permanent outage with no log line naming the cause.

These tests pin: a refused grant leaves durability alone; one failed save heals
on the next successful load (pending writes retried); a genuinely down store
still refuses; the first failure is logged once with its reason and the refusal
names it.
"""

from __future__ import annotations

import json
import logging
import os
from unittest.mock import Mock

import pytest

from hive.workers import doctor_gates
from hive.workers.doctor_state import BusBackend, DurableStateStore, FileBackend, MemoryBackend


def _file_store(tmp_path, **kwargs):
    path = str(tmp_path / "state.json")
    return path, DurableStateStore(FileBackend(path), **kwargs)


def _on_disk(path, key):
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)["doctor.state"].get(key)


# ── defect 1: a refused grant is not a persistence failure ──────────────────


def test_missing_grant_refusal_leaves_the_store_durable(tmp_path):
    """The 14:36:07 dlq_remove refusal must not disable the doctor."""
    _path, state = _file_store(tmp_path)
    state.mark("dlq:seen", ttl=21600)
    assert state.loaded_ok and state.persist_ok
    gate = doctor_gates.ApprovalGate(state)
    refusal = gate.require("dlq_remove", job_ids=["01a1a1cf-790"])
    assert refusal is not None and "needs a scoped operator grant" in refusal
    assert state.loaded_ok
    assert state.persist_ok, "a refused grant flipped persist_ok to False"
    assert state.unavailable_reason is None


def test_valid_grant_is_spent_once_and_store_stays_durable(tmp_path):
    path, state = _file_store(tmp_path)
    gate = doctor_gates.ApprovalGate(state)
    digest = doctor_gates.action_digest("dlq_remove", job_ids=["j"])
    gate.record_approval("dlq_remove", digest)
    assert gate.require("dlq_remove", job_ids=["j"]) is None
    assert gate.require("dlq_remove", job_ids=["j"]) is not None, "single use"
    assert state.persist_ok
    assert _on_disk(path, f"approval:{digest}")["value"]["used"] is True


def test_grant_spend_that_cannot_be_written_refuses_and_marks_unavailable(tmp_path, monkeypatch):
    """Safety: if the spend itself cannot be persisted the grant is NOT honoured."""
    _path, state = _file_store(tmp_path)
    gate = doctor_gates.ApprovalGate(state)
    digest = doctor_gates.action_digest("dlq_remove", job_ids=["j"])
    gate.record_approval("dlq_remove", digest)
    monkeypatch.setattr(state.backend, "_replace", Mock(return_value=False))
    assert gate.require("dlq_remove", job_ids=["j"]) is not None
    assert not state.persist_ok


# ── defect 2: one failed save self-heals on the next successful load ────────


def test_file_store_recovers_after_one_stale_writer_conflict(tmp_path):
    """Another writer (the operator grant CLI) changes the file between our read
    and our write; the next cycle must reload, retry the pending write, and be
    durable again without any new write being needed to trigger it."""
    path = str(tmp_path / "state.json")
    doctor_store = DurableStateStore(FileBackend(path), refresh_secs=3600)
    cli_store = DurableStateStore(FileBackend(path), refresh_secs=3600)
    doctor_store.mark("loop:a", ttl=1800)
    cli_store.mark("approval:x", ttl=900)  # the file changes under the doctor
    doctor_store.mark("loop:b", ttl=1800)  # stale writer: refused, as designed
    assert not doctor_store.persist_ok
    assert "changed" in (doctor_store.unavailable_reason or "")
    # Next cycle: the gate reads loaded_ok first (as every doctor gate does).
    assert doctor_store.loaded_ok
    assert doctor_store.persist_ok, "store did not recover after a successful reload"
    assert doctor_store.unavailable_reason is None
    assert _on_disk(path, "loop:b") is not None, "the refused write was not retried"
    assert _on_disk(path, "approval:x") is not None, "the other writer's record survived"


def test_memory_store_recovers_after_one_failed_save():
    backend = MemoryBackend()
    state = DurableStateStore(backend, refresh_secs=3600)
    real_save = backend.save
    backend.save = Mock(return_value=False)
    state.mark("loop:j", ttl=1800)
    assert not state.persist_ok
    backend.save = real_save
    assert state.loaded_ok and state.persist_ok
    assert "loop:j" in backend._records


def test_bus_store_recovers_after_one_failed_post_and_retries_the_key():
    """One 503 on POST /v1/messages; the next cycle re-posts that key only."""
    journal: list[dict] = []
    fail_next = {"count": 0}

    def http(method, path, body=None):
        if method == "GET":
            return 200, {"messages": [{"payload": m, "ts": i} for i, m in enumerate(journal)]}
        if fail_next["count"]:
            fail_next["count"] -= 1
            return 503, {"detail": "unavailable"}
        journal.append(body["payload"])
        return 200, {"id": len(journal)}

    state = DurableStateStore(BusBackend(http), refresh_secs=3600)
    state.mark("loop:ok", ttl=1800)
    assert state.persist_ok
    fail_next["count"] = 1
    state.mark("loop:lost", ttl=1800)
    assert not state.persist_ok
    assert "503" in (state.unavailable_reason or "")
    assert state.loaded_ok and state.persist_ok, "bus store did not recover"
    assert [m["key"] for m in journal].count("loop:lost") == 1
    assert [m["key"] for m in journal].count("loop:ok") == 1, "unchanged keys must not be re-posted"


def test_bus_store_recovers_after_a_timeout_exception():
    calls = {"post": 0}

    def http(method, path, body=None):
        if method == "GET":
            return 200, {"messages": []}
        calls["post"] += 1
        if calls["post"] == 1:
            raise TimeoutError("timed out")
        return 200, {}

    state = DurableStateStore(BusBackend(http), refresh_secs=3600)
    state.mark("loop:j", ttl=1800)
    assert not state.persist_ok
    assert "TimeoutError" in (state.unavailable_reason or "")
    assert state.loaded_ok and state.persist_ok


def test_recovery_never_resurrects_a_revoked_grant_on_a_timestamp_tie():
    """Codex gpt-6-luna round 1: a pending local grant write merged over a
    durable revocation with the same timestamp must not win and be re-saved."""
    backend = MemoryBackend()
    state = DurableStateStore(backend, refresh_secs=3600, time_fn=lambda: 500.0)
    gate = doctor_gates.ApprovalGate(state)
    digest = doctor_gates.action_digest("dlq_remove", job_ids=["j"])
    real_save = backend.save
    backend.save = Mock(return_value=False)
    with pytest.raises(OSError):
        gate.record_approval("dlq_remove", digest)  # pending, not durable
    # Another writer revokes the grant at the very same instant.
    backend._records = {f"approval:{digest}": {"tombstone": True, "at": 500.0}}
    backend.save = real_save
    assert state.loaded_ok and state.persist_ok
    assert backend._records[f"approval:{digest}"].get("tombstone") is True
    assert gate.require("dlq_remove", job_ids=["j"]) is not None


# ── safety property: a store that is genuinely down keeps refusing ──────────


def test_store_whose_saves_always_fail_keeps_refusing():
    backend = MemoryBackend()
    state = DurableStateStore(backend, refresh_secs=0)
    backend.save = Mock(return_value=False)
    state.mark("loop:j", ttl=1800)
    for _ in range(3):
        assert state.loaded_ok
        assert not state.persist_ok
    assert state.unavailable_reason and "save" in state.unavailable_reason


def test_store_whose_loads_fail_keeps_refusing():
    backend = MemoryBackend()
    state = DurableStateStore(backend, refresh_secs=0)
    state.mark("loop:j", ttl=1800)
    backend.load = Mock(side_effect=OSError("disk gone"))
    assert not state.loaded_ok
    assert "disk gone" in (state.unavailable_reason or "")


def test_unwritable_file_keeps_refusing(tmp_path, monkeypatch):
    path, state = _file_store(tmp_path, refresh_secs=0)
    state.mark("loop:a", ttl=1800)
    monkeypatch.setattr(
        "hive.workers.doctor_state.tempfile.mkstemp", Mock(side_effect=OSError(28, "No space left on device"))
    )
    state.mark("loop:b", ttl=1800)
    assert not state.persist_ok
    assert state.loaded_ok and not state.persist_ok
    assert "No space left" in (state.unavailable_reason or "")
    assert _on_disk(path, "loop:b") is None


def test_unserialisable_value_is_rejected_before_it_can_poison_the_store(tmp_path):
    """A value no backend can store must not enter the cache: once cached, every
    later save would fail and the store would never be durable again."""
    path, state = _file_store(tmp_path)
    state.mark("loop:a", ttl=1800)
    with pytest.raises(TypeError, match="not JSON"):
        state.set_value("review:bad", {1, 2}, ttl=600)  # a set is not JSON
    assert state.value("review:bad") is None
    state.mark("loop:b", ttl=1800)
    assert state.persist_ok
    assert _on_disk(path, "loop:b") is not None


def test_file_backend_unserialisable_save_reports_and_leaves_no_temp_file(tmp_path):
    backend = FileBackend(str(tmp_path / "state.json"))
    backend.load("doctor.state")
    assert backend.save("doctor.state", {"review:bad": {"at": 1.0, "value": {1, 2}}}) is False
    assert "not JSON serializable" in (backend.last_error or "")
    assert [n for n in os.listdir(tmp_path) if n.startswith(".doctor-state-")] == []


# ── logging: the first failure's reason is logged once ──────────────────────


def test_first_failure_logged_once_with_reason_then_recovery(caplog):
    backend = MemoryBackend()
    state = DurableStateStore(backend, refresh_secs=0)
    real_save = backend.save
    backend.save = Mock(return_value=False)
    with caplog.at_level(logging.WARNING, logger="doctor.state"):
        state.mark("loop:j", ttl=1800)
        for _ in range(5):
            _ = state.loaded_ok
    failures = [r for r in caplog.records if "persistence failed" in r.getMessage()]
    assert len(failures) == 1, [r.getMessage() for r in caplog.records]
    caplog.clear()
    backend.save = real_save
    with caplog.at_level(logging.INFO, logger="doctor.state"):
        assert state.loaded_ok and state.persist_ok
    assert any("recovered" in r.getMessage() for r in caplog.records)


def test_doctor_refusal_names_the_cause(monkeypatch):
    from hive.workers import doctor

    backend = MemoryBackend()
    state = DurableStateStore(backend, refresh_secs=0)
    backend.save = Mock(return_value=False)
    state.mark("loop:j", ttl=1800)
    monkeypatch.setattr(doctor, "STATE", state)
    monkeypatch.setattr(doctor.doctor_remediation, "REMEDIATE_ENABLED", True)
    with pytest.raises(RuntimeError) as raised:
        doctor.run_remediation_sweep()
    message = str(raised.value)
    assert message.startswith("remediation refused: durable state unavailable")
    assert "save" in message and "not accepted" in message, message
