"""HCP-02 phase 1 (2026-11-07): per-sweep kill switches for the legacy doctor.

Only the doctor functions a live control-plane loop already covers get a
switch (docs/control-plane/DOCTOR-RETIREMENT.md has the inventory and the
order). Every switch defaults ON: unset changes nothing. The doctor's activity
record gains a ``hooks`` section, the ``doctor --status`` view: which hooks
ran (count, last time) and which are switched off, and by which variable.
"""

from __future__ import annotations

import json

import pytest

from hive.workers import doctor_remediation as dr
from hive.workers import doctor_retire as rt
from hive.workers import doctor_scenarios
from hive.workers import doctor_status as ds

ALL_ENVS = [spec.env for spec in rt.SWITCHES.values()] + [rt.SCENARIOS_OFF_ENV]


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in ALL_ENVS:
        monkeypatch.delenv(name, raising=False)


# ── the switch table ───────────────────────────────────────────────────────


def test_every_switch_is_on_by_default():
    assert rt.disabled_hooks() == {}
    for hook in rt.SWITCHES:
        assert rt.enabled(hook) is True
    for sid in rt.MIGRATED_SCENARIOS:
        assert rt.scenario_enabled(sid) is True


def test_a_hook_without_a_switch_is_always_on():
    assert rt.enabled("handle_dead_letter_queue", {"HIVE_DOCTOR_SWEEP_DLQ": "0"}) is True


@pytest.mark.parametrize("value", ["0", "off", "false", "no", " OFF "])
def test_an_explicit_off_disables_one_hook(value):
    env = {"HIVE_DOCTOR_SWEEP_MERGED_SETTLE": value}
    assert rt.enabled("settle_merged_sweep", env) is False
    assert rt.enabled("prefetch_review_mirrors", env) is True
    assert rt.disabled_hooks(env) == {"settle_merged_sweep": "HIVE_DOCTOR_SWEEP_MERGED_SETTLE"}


@pytest.mark.parametrize("value", ["", "1", "on", "yes", "garbage"])
def test_anything_else_keeps_the_hook_on(value):
    assert rt.enabled("settle_merged_sweep", {"HIVE_DOCTOR_SWEEP_MERGED_SETTLE": value}) is True


def test_every_switch_names_the_loop_that_replaces_it():
    for spec in rt.SWITCHES.values():
        assert spec.env.startswith("HIVE_DOCTOR_SWEEP_")
        assert spec.covered_by and spec.loop
    for sid, owner in rt.MIGRATED_SCENARIOS.items():
        assert sid.startswith("S") and owner


def test_only_migrated_scenarios_can_be_switched_off():
    """A doctor-only scenario in the list is ignored: switching it off would drop the work."""
    env = {rt.SCENARIOS_OFF_ENV: "S12, s5,S6,S7,bogus"}
    assert rt.scenario_enabled("S12", env) is False
    assert rt.scenario_enabled("S5", env) is False
    assert rt.scenario_enabled("S6", env) is True  # doctor-only: never switched off here
    assert rt.scenario_enabled("S7", env) is True
    assert rt.disabled_scenarios(env) == ["S12", "S5"]
    assert rt.ignored_scenarios(env) == ["BOGUS", "S6", "S7"]


# ── the call sites ─────────────────────────────────────────────────────────


def test_the_mirror_prefetch_switch_skips_only_the_prefetch(monkeypatch):
    from hive.workers import doctor

    calls = []
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *_a, **_k: None)
    monkeypatch.setattr(doctor, "prefetch_review_mirrors", lambda: calls.append("prefetch"))
    monkeypatch.setattr(doctor, "run_remediation_sweep", lambda: calls.append("remediation") or {})
    doctor._remediation_cycle()
    assert calls == ["prefetch", "remediation"]
    calls.clear()
    monkeypatch.setenv("HIVE_DOCTOR_SWEEP_MIRROR_PREFETCH", "0")
    doctor._remediation_cycle()
    assert calls == ["remediation"]


def _remediation_wiring(monkeypatch):
    from hive.workers import doctor
    from hive.workers.doctor_state import DurableStateStore, MemoryBackend

    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor, "STATE", DurableStateStore(MemoryBackend(), refresh_secs=0))
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *_a, **_k: None)
    monkeypatch.setattr(doctor, "_review_route_health", lambda: lambda _r: True)
    monkeypatch.setattr(doctor, "fetch_remediable_rows", lambda **_k: [])
    monkeypatch.setattr(doctor.review_queue, "load_roster", lambda: [{"id": "m", "model_id": "m"}])
    return doctor


def test_the_merged_settle_switch_refuses_the_merged_pass(monkeypatch):
    doctor = _remediation_wiring(monkeypatch)
    monkeypatch.setenv("HIVE_DOCTOR_SWEEP_MERGED_SETTLE", "0")
    monkeypatch.setattr(
        doctor.doctor_remediation,
        "settle_merged_sweep",
        lambda *a, **k: pytest.fail("a switched-off merged settle must not run"),
    )
    summary = doctor.run_remediation_sweep(dry_run=False, now=1000.0)
    assert summary["merged_settle"] == {"enabled": False, "refused": "HIVE_DOCTOR_SWEEP_MERGED_SETTLE=0"}


def test_the_merged_settle_runs_when_the_switch_is_unset(monkeypatch):
    doctor = _remediation_wiring(monkeypatch)
    ran = []
    monkeypatch.setattr(
        doctor.doctor_remediation, "settle_merged_sweep", lambda rows, **k: ran.append(rows) or {"scanned": 0}
    )
    doctor.run_remediation_sweep(dry_run=False, now=1000.0)
    assert ran == [[]]


class _Decision:
    def __init__(self, scenario):
        self.scenario = scenario
        self.reason = "test"
        self.field_fix = {}


def test_a_switched_off_scenario_is_declined_without_a_bus_call(monkeypatch):
    from hive.workers import doctor

    monkeypatch.setattr(doctor, "_http", lambda *a, **k: pytest.fail("no bus call for a handed-over scenario"))
    monkeypatch.setenv(rt.SCENARIOS_OFF_ENV, "S12")
    with pytest.raises(doctor_scenarios.NoOpAction, match="S12 handed to"):
        doctor._scenario_executor("cancel", _Decision("S12"), {"id": "j-1", "status": "needs-review"})


def test_a_doctor_only_scenario_in_the_list_still_acts(monkeypatch):
    from hive.workers import doctor

    calls = []
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor, "scenario_sweep_dry_run", lambda: False)
    monkeypatch.setattr(doctor, "_http", lambda *a, **k: calls.append(a) or (200, {}))
    monkeypatch.setenv(rt.SCENARIOS_OFF_ENV, "S15")
    decision = _Decision("S15")
    decision.field_fix = {"cancel_children": ["c-1"]}
    doctor._scenario_executor("cancel", decision, {"id": "j-2", "status": "needs-review"})
    assert calls and calls[0][1] == "/v1/jobs/c-1"


# ── the status report (doctor --status) ────────────────────────────────────


def _rec():
    rec = ds.Recorder(clock=lambda: 1_000_000.0)
    rec.bind_owner()
    return rec


def test_the_activity_record_lists_which_hooks_ran_and_which_are_off(monkeypatch):
    rec = _rec()
    calls = []

    def handle_dead_letter_queue():
        calls.append("dlq")
        return {"scanned": 0}

    wrapped = ds._wrap(handle_dead_letter_queue, "sweep:dlq", rec=rec, detail="handle_dead_letter_queue")
    wrapped()
    wrapped()
    monkeypatch.setenv("HIVE_DOCTOR_SWEEP_MIRROR_PREFETCH", "0")
    monkeypatch.setenv(rt.SCENARIOS_OFF_ENV, "S12,S6")
    rec.note_hooks(["handle_dead_letter_queue", "prefetch_review_mirrors"])
    ds.sample_hooks(rec)
    snap = rec.snapshot()
    hooks = snap["hooks"]
    assert hooks["ran"]["handle_dead_letter_queue"]["n"] == 2
    assert hooks["ran"]["handle_dead_letter_queue"]["at"] == 1_000_000.0
    assert "prefetch_review_mirrors" not in hooks["ran"]
    assert hooks["disabled"] == {"prefetch_review_mirrors": "HIVE_DOCTOR_SWEEP_MIRROR_PREFETCH"}
    assert hooks["scenarios_off"] == ["S12"]
    assert hooks["scenarios_ignored"] == ["S6"]
    assert hooks["installed"] == 2
    assert calls == ["dlq", "dlq"]
    assert len(json.dumps(snap)) < 8192


def test_a_hook_that_raises_is_still_counted_as_run():
    rec = _rec()

    def boom():
        raise KeyError("x")

    wrapped = ds._wrap(boom, "sweep:x", rec=rec, detail="boom")
    with pytest.raises(KeyError):
        wrapped()
    ds.sample_hooks(rec)
    assert rec.snapshot()["hooks"]["ran"]["boom"]["n"] == 1


def test_a_skipped_hook_is_reported_as_skipped():
    rec = _rec()
    rec.note_skipped("prefetch_review_mirrors")
    rec.note_skipped("prefetch_review_mirrors")
    ds.sample_hooks(rec)
    assert rec.snapshot()["hooks"]["skipped"] == {"prefetch_review_mirrors": 2}


def test_the_catalog_hands_over_a_migrated_scenario_without_acting_or_paging(monkeypatch):
    """S12 (cancel): classified and logged, never acted on, recorded or persisted."""
    seen = []

    class D:
        scenario, action, skip_reason = "S12", "cancel", None

    rows = [{"job": {"id": "j-1", "status": "needs-review"}, "children": [], "facts": {}, "context": {}}]
    monkeypatch.setattr(doctor_scenarios, "classify_all", lambda _rows, now=None: [{"decision": D(), "job_id": "j-1"}])
    monkeypatch.setattr(doctor_scenarios, "_log_line", lambda d, j, acted, dry_run: {"scenario": d.scenario})
    summary = doctor_scenarios.sweep(
        rows,
        act=lambda *a: seen.append(a),
        persist=lambda *a: seen.append(("persist", a)),
        dry_run=False,
        keep_decisions=True,
        handed_over=["s12"],
    )
    assert seen == []
    assert summary["handed_over"] == 1 and summary["acted"] == 0 and summary["recorded"] == 0
    assert summary["decisions"][0]["wait"] == "handed_over"
