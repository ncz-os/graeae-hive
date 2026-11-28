"""The worker's claim gate narrows to light kinds while the reviewer engines are saturated (2026-11-15)."""

from __future__ import annotations

from test_worker_build_busy import worker  # noqa: F401

from hive.workers import reviewer_load_gate as gate

OPEN = {"mode": "all", "build_busy": "", "light_admitted": False, "load": {}, "reason": "idle"}


def test_open_gate_is_untouched_when_there_is_room(worker, monkeypatch):  # noqa: F811
    monkeypatch.setattr(gate, "reviewer_hold", lambda *a, **k: "")
    assert worker.reviewer_load_gate_apply(dict(OPEN)) == OPEN


def test_saturation_narrows_to_light_when_a_light_slot_is_free(worker, monkeypatch):  # noqa: F811
    monkeypatch.setattr(gate, "reviewer_hold", lambda *a, **k: "reviewer engines saturated: cerberus, tydeus")
    monkeypatch.setattr(worker, "light_running", lambda exclude_self=False: 0)
    monkeypatch.setattr(worker, "light_cap", lambda: 2)
    out = worker.reviewer_load_gate_apply(dict(OPEN))
    assert out["mode"] == "light" and out["light_admitted"] is True and "saturated" in out["reason"]


def test_saturation_claims_nothing_when_light_slots_are_full(worker, monkeypatch):  # noqa: F811
    monkeypatch.setattr(gate, "reviewer_hold", lambda *a, **k: "reviewer engines saturated: cerberus")
    monkeypatch.setattr(worker, "light_running", lambda exclude_self=False: 2)
    monkeypatch.setattr(worker, "light_cap", lambda: 2)
    assert worker.reviewer_load_gate_apply(dict(OPEN))["mode"] == "none"


def test_other_modes_pass_through_and_a_gate_error_claims_as_before(worker, monkeypatch):  # noqa: F811
    light = {**OPEN, "mode": "light"}
    assert worker.reviewer_load_gate_apply(dict(light)) == light

    def boom(*a, **k):
        raise RuntimeError("probe bug")

    monkeypatch.setattr(gate, "reviewer_hold", boom)
    assert worker.reviewer_load_gate_apply(dict(OPEN)) == OPEN


def test_a_light_slot_query_error_fails_open_and_never_escapes(worker, monkeypatch):  # noqa: F811
    monkeypatch.setattr(gate, "reviewer_hold", lambda *a, **k: "reviewer engines saturated: cerberus")

    def boom(exclude_self=False):
        raise OSError("light dir unreadable")

    monkeypatch.setattr(worker, "light_running", boom)
    assert worker.reviewer_load_gate_apply(dict(OPEN)) == OPEN
