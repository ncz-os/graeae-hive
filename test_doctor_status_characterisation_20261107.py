"""Characterisation tests for hive/workers/doctor_status.py (2026-11-07).

Pins the CURRENT behaviour of the doctor's live-activity module:
pure helpers, Recorder write/read paths, report fillers, wrapper
transparency, install, and Publisher.  Uses fakes only; no network.

Two former defects (NF-GH-05, fixed 2026-11-12; both were pinned with
xfail(strict=True) and are now plain passing tests):
  D1 -- summarize rendered 0-valued counters; {'fixed': 0} == 'ok'
  D2 -- note_closure took heartbeat age from stats_line regex only,
        never from summary['slo']

NOTE: All imports are at the top of this file (lines 16-27):
  json, threading, time, types, Future, pytest, live_status, doctor_status as ds.
"""

from __future__ import annotations

import json
import threading
import time
import types
from concurrent.futures import Future

import pytest

from hive.core import live_status
from hive.workers import doctor_status as ds

# ── helpers ──────────────────────────────────────────────────────────────────


class Clock:
    def __init__(self, t: float = 1_000_000.0):
        self.t = t

    def __call__(self) -> float:
        return self.t


def _rec(t: float = 1_000_000.0):
    clock = Clock(t)
    rec = ds.Recorder(clock=clock)
    rec.bind_owner()
    return rec, clock


class State:
    """A memory-backed stand-in for the doctor's durable state."""

    def __init__(self, values, *, loaded_ok=True):
        self.values = values
        self.loaded_ok = loaded_ok

    def keys(self, prefix=""):
        return sorted(k for k in self.values if k.startswith(prefix))

    def value(self, key, default=None):
        return self.values.get(key, default)


def _state(**values):
    return State(values)


# ── pure helpers: row_ref / summarize ────────────────────────────────────────


def test_row_ref_names_and_bounded():
    ref = ds.row_ref({"id": "j-1", "kind": "code-edit", "repo": "r", "head_branch": "b"})
    assert ref == {"job": "j-1", "kind": "code-edit", "repo": "r", "branch": "b"}
    assert ds.row_ref({"id": "j", "project": "p"})["repo"] == "p"
    assert ds.row_ref(None) is None and ds.row_ref([1]) is None
    assert ds.row_ref({"kind": "k"}) is None and ds.row_ref({}) is None
    row = {"id": "x" * 300, "kind": "k" * 300, "repo": "r" * 300, "head_branch": "b" * 300}
    ref = ds.row_ref(row)
    assert len(ref["job"]) <= 64 and len(ref["kind"]) <= 80
    assert len(ref["repo"]) <= 80 and len(ref["branch"]) <= 120
    assert ds.row_ref({"id": "j", "kind": None, "repo": None})["kind"] == ""


def test_summarize_counters_and_types():
    assert ds.summarize({"patched": 2, "seen": 0}) == "patched=2 seen=0"  # D1: 0 rendered
    assert ds.summarize({"patched": 2, "dry_run": True}) == "patched=2"  # bool excluded
    assert ds.summarize({"patched": 2, "note": "x"}) == "patched=2"  # str excluded
    assert ds.summarize({"a": 1, "b": 2, "c": 3, "d": 4, "e": 5}) == "a=1 b=2 c=3 d=4"
    assert ds.summarize({"errors": ["e1", "e2"], "seen": 0}) == "seen=0 errors=2"
    assert ds.summarize({"errors": []}) == "ok" and ds.summarize({}) == "ok"
    assert ds.summarize([1, 2, 3]) == "3 items"
    assert ds.summarize(None) == "ok" and ds.summarize(7) == "int"


# D1 (NF-GH-05, fixed 2026-11-12): summarize renders every int counter,
# including zero — {'fixed': 0} is now distinguishable from a no-op sweep.
def test_D1_zero_counters_render():
    assert ds.summarize({"fixed": 0}) == "fixed=0"


# ── Recorder: phases ────────────────────────────────────────────────────────


def test_phase_stack_and_transitions():
    rec, clock = _rec()
    with rec.frame("sweep:closure", current={"job": "j-1"}, detail="d") as box:
        with rec.frame("settling", current={"job": "j-2"}):
            snap = rec.snapshot()
            assert snap["phase"] == "settling"
            assert snap["current"]["job"] == "j-2"
            assert snap["detail"] == "in sweep:closure"
        snap = rec.snapshot()
        assert snap["phase"] == "sweep:closure" and snap["detail"] == "d"
        box["result"] = {"patched": 1}
    assert rec.idle_since == clock.t
    assert rec.snapshot()["phase"] == "idle"


def test_main_sweep_period_and_stale_window():
    rec, clock = _rec()
    assert rec.period_sec is None and rec.stale_after() == ds.STALE_MIN_SEC
    with rec.frame(ds.MAIN_SWEEP):
        pass
    clock.t += 30
    with rec.frame(ds.MAIN_SWEEP):
        pass
    assert rec.period_sec == 30 and rec.stale_after() == ds.STALE_MIN_SEC
    clock.t += 20
    with rec.frame(ds.MAIN_SWEEP):
        pass
    assert rec.period_sec == 30  # max gap, not min
    clock.t += 10_000
    with rec.frame(ds.MAIN_SWEEP):
        pass
    assert rec.period_sec == 10_000 and rec.stale_after() == ds.STALE_MAX_SEC


def test_last_sweep_and_pop_noop():
    rec, clock = _rec()
    with rec.frame("sweep:closure"):
        clock.t += 2
        with rec.frame("sweep:dlq"):
            clock.t += 5
    snap = rec.snapshot()
    assert snap["health"]["last_sweep"] == "sweep:closure"
    assert snap["health"]["last_sweep_sec"] == pytest.approx(7.0)
    with rec.frame("settling"):
        pass
    assert rec.snapshot()["health"]["last_sweep"] == "sweep:closure"  # unchanged
    # pop below stack depth is a no-op
    rec.pop(3)
    assert rec._stack == [] and rec.tick == clock.t
    depth = rec.push("sweep:closure")
    rec.pop(5)
    assert rec.phase_now() == "sweep:closure"
    rec.pop(depth)
    assert rec.snapshot()["phase"] == "idle"


def test_progress_and_derived_phase():
    rec, clock = _rec()
    rec.progress(current={"job": "j"}, detail="d", step=[1, 3])
    assert rec.snapshot()["phase"] == "idle"  # no stack: no-op
    with rec.frame("triaging") as box:
        rec.progress(current={"job": "j-9"}, detail="step", step=[2, 5])
        snap = rec.snapshot()
        assert snap["current"]["job"] == "j-9" and snap["detail"] == "step" and snap["step"] == [2, 5]
        rec.progress(current="not-a-dict", detail=None)
        assert rec.snapshot()["current"] is None and rec.snapshot()["detail"] == "step"
        box["result"] = None
    rec.set_derived({"phase": "reviewing", "detail": "d", "step": 1, "since": clock.t - 5, "current": {"job": "j"}})
    snap = rec.snapshot()
    assert snap["phase"] == "reviewing" and snap["detail"] == "d" and snap["step"] == 1
    assert snap["current"]["job"] == "j" and snap["since"] == clock.t - 5
    rec.set_derived({"phase": "probing", "since": None})
    assert rec.snapshot()["since"] == rec.idle_since
    rec.set_derived(None)
    assert rec.snapshot()["phase"] == "idle"


def test_hook_bookkeeping():
    rec, clock = _rec()
    rec.note_run("Runner._dispatch")
    rec.note_run("Runner._dispatch")
    rec.note_skipped("settle_merged_sweep")
    rec.note_skipped("settle_merged_sweep")
    # note_hooks stringifies every element (source: [str(n) for n in names]),
    # so non-string hook names become their str() representation.
    rec.note_hooks(["a", 7, None])
    assert rec.hook_runs["Runner._dispatch"] == {"n": 2, "at": clock.t}
    assert rec.hook_skips == {"settle_merged_sweep": 2}
    assert rec.hooks_installed == ["a", "7", "None"]
    with pytest.raises(TypeError):
        rec.note_run("sweep", 5)
    assert rec.hook_runs == {"Runner._dispatch": {"n": 2, "at": clock.t}}


def test_action_outcomes_and_error_window():
    rec, clock = _rec()
    with rec.frame("sweep:needs_review") as box:
        box["result"] = {"seen": 0, "patched": 0}
    with rec.frame("sweep:closure") as box:
        box["result"] = {"patched": 2}
    with rec.frame("triaging", current={"job": "j-x"}) as box:
        box["result"] = 0
    acts = rec.snapshot()["last_actions"]
    assert [a["action"] for a in acts] == ["triaging", "sweep:closure"]
    # Error event #1: the ValueError raised inside the frame.
    with pytest.raises(ValueError):
        with rec.frame("sweep:dlq"):
            raise ValueError("boom")
    snap = rec.snapshot()
    assert snap["health"]["errors_1h"] == 1
    assert snap["last_actions"][0]["result"] == "error: ValueError"
    # Error event #2: a summary whose "errors" is a non-empty INT.
    with rec.frame("sweep:closure") as box:
        box["result"] = {"errors": 3, "patched": 1}
    assert rec.snapshot()["health"]["errors_1h"] == 2
    # A list-valued "errors" key is data, not an error signal.
    with rec.frame("sweep:closure") as box:
        box["result"] = {"errors": [], "seen": 0}
    assert rec.snapshot()["health"]["errors_1h"] == 2
    # The one-hour window slides on the injected clock.
    clock.t += 3601
    assert rec.snapshot()["health"]["errors_1h"] == 0
    assert rec.errors_last_hour(now=1) == 2


# ── Recorder: sections, health, snapshot shape ───────────────────────────────


def test_sections_and_snapshot_shape():
    rec, clock = _rec()
    rec.set_section("queue", {"a": 1})
    rec.merge_section("queue", {"b": 2})
    rec.merge_section("queue", "not-a-dict")  # no-op: non-dict merge
    assert rec.sections["queue"] == {"a": 1, "b": 2}
    for name, data in [
        ("reviews", [{"job": "r1"}]),
        ("routes", {"breakers": []}),
        ("switches", {"r": "live"}),
        ("slo", {"state": "ok"}),
        ("supervisor", {"state": "up"}),
        ("utilization", {"busy_frac": 0.5}),
        ("hooks", {"installed": 0}),
        ("health", {"extra": True}),
    ]:
        rec.set_section(name, data)
    snap = rec.snapshot()
    assert snap["queue"] == {"a": 1, "b": 2} and snap["reviews"] == [{"job": "r1"}]
    assert snap["v"] == live_status.SCHEMA_VERSION and snap["published_at"] == clock.t
    assert snap["stale_after_sec"] == ds.STALE_MIN_SEC
    for key in (
        "phase",
        "current",
        "detail",
        "step",
        "since",
        "tick",
        "reviews",
        "last_actions",
        "routes",
        "switches",
        "slo",
        "supervisor",
        "utilization",
        "hooks",
        "health",
    ):
        assert key in snap, key


def test_snapshot_sanitized_and_bounded():
    # live_status.clean_record: sanitize (redact + truncate strings, drop
    # 'prompt' keys) then bounded (halve lists until under MAX_BYTES).
    rec, _ = _rec()
    rec.set_section("reviews", [{"job": f"r{i}", "branch": "x" * 500, "prompt": "SECRET"} for i in range(60)])
    with rec.frame("sweep:closure", detail="api_key=hunter2hunter2 " * 20):
        pass
    snap = rec.snapshot()
    text = json.dumps(snap)
    # Redaction: 'api_key=...' pattern replaced with [redacted]
    assert "hunter2hunter2" not in text
    # Key removal: 'prompt' keys dropped by sanitize
    assert "prompt" not in json.dumps(snap.get("reviews") or [])
    # Size bound: bounded() halves lists until under MAX_BYTES
    assert len(text.encode()) <= live_status.MAX_BYTES


# ── hook failure accounting ──────────────────────────────────────────────────


def test_hook_failed_and_log_thresholds(caplog):
    import logging

    rec, clock = _rec()
    with caplog.at_level(logging.WARNING, logger="hive.doctor.status"):
        for _ in range(4):
            rec._hook_failed(RuntimeError("x"))
    assert rec.hook_errors == 4
    assert rec.hook_last == {"at": clock.t, "error": "RuntimeError: x"}
    msgs = [r for r in caplog.records if "doctor status hook failed" in r.getMessage()]
    assert len(msgs) == 3  # 1st..3rd logged, 4th silent
    with caplog.at_level(logging.WARNING, logger="hive.doctor.status"):
        for _ in range(96):
            rec._hook_failed(RuntimeError("y"))
    assert rec.hook_errors == 100
    assert len([r for r in caplog.records if "doctor status hook failed" in r.getMessage()]) == 4


def test_hook_failed_broken_clock_and_recording():
    rec, _ = _rec()

    def broken():
        raise RuntimeError("clock gone")

    rec.clock = broken
    rec._hook_failed(ValueError("msg"))
    assert rec.hook_errors == 1
    assert rec.hook_last == {"at": None, "error": "ValueError: msg"}
    rec.clock = Clock(1.0)
    with rec.frame("sweep:dlq"):
        pass
    assert rec.snapshot()["phase"] == "idle"
    # 300-char truncation
    rec._hook_failed(RuntimeError("x" * 500))
    assert len(rec.hook_last["error"]) == 300
    # Recorder paths swallow errors and count them
    rec.clock = broken
    rec.touch()
    assert rec.push("sweep:dlq") is None
    rec.pop(None)
    rec.progress(detail="x")
    with rec.frame("sweep:closure") as box:
        box["result"] = 1
    assert rec.hook_errors >= 3
    rec.clock = Clock(1.0)
    assert rec.snapshot()["phase"] == "idle" and rec.snapshot()["v"] == live_status.SCHEMA_VERSION


# ── sample_hooks (HCP-02 hooks report) ───────────────────────────────────────


def test_sample_hooks_reports():
    from hive.workers import doctor_retire as rt

    rec, clock = _rec()
    rec.note_hooks(["Runner._dispatch", "settle_merged_sweep"])
    rec.note_run("Runner._dispatch")
    rec.note_skipped("settle_merged_sweep")
    env = {"HIVE_DOCTOR_SWEEP_MERGED_SETTLE": "0", "HIVE_DOCTOR_SCENARIOS_OFF": "S5, S13"}
    ds.sample_hooks(rec, env=env)
    s = rec.sections["hooks"]
    assert s["installed"] == 2
    assert s["ran"] == {"Runner._dispatch": {"n": 1, "at": clock.t}}
    assert s["never_ran"] == ["settle_merged_sweep"]
    assert s["skipped"] == {"settle_merged_sweep": 1}
    assert s["disabled"] == {"settle_merged_sweep": "HIVE_DOCTOR_SWEEP_MERGED_SETTLE"}
    assert s["scenarios_off"] == ["S5"] and s["scenarios_ignored"] == ["S13"]
    # All kill switches off
    env2 = {
        "HIVE_DOCTOR_SWEEP_MERGED_SETTLE": "off",
        "HIVE_DOCTOR_SWEEP_MIRROR_PREFETCH": "no",
        "HIVE_DOCTOR_SCENARIOS_OFF": " S13 , S5, s12 ,S5",
    }
    ds.sample_hooks(rec, env=env2)
    s = rec.sections["hooks"]
    assert s["disabled"] == {
        "prefetch_review_mirrors": "HIVE_DOCTOR_SWEEP_MIRROR_PREFETCH",
        "settle_merged_sweep": "HIVE_DOCTOR_SWEEP_MERGED_SETTLE",
    }
    assert s["scenarios_off"] == ["S5", "S12"] and s["scenarios_ignored"] == ["S13"]
    # Failing retire module: swallowed as hook failure, section untouched
    saved = rt.disabled_hooks
    rt.disabled_hooks = lambda env=None: (_ for _ in ()).throw(RuntimeError("no retire"))
    try:
        before = rec.sections["hooks"]
        rec.hook_errors = 0
        ds.sample_hooks(rec, env=env)
    finally:
        rt.disabled_hooks = saved
    assert rec.hook_errors == 1 and rec.sections["hooks"] is before


# ── sample (reviews, breakers, spend, switches, derived) ─────────────────────


def _fake_reviewer(clock, *, in_flight=1, spent=1.234, budget=5.0, routes=None, tickets=None):
    routes = routes or ([], {"anthropic": "enabled $1", "xai-direct": "enabled cap $2"})
    tickets = tickets or {}
    return types.SimpleNamespace(
        _lock=threading.RLock(),
        queue=[],
        probing={},
        tickets=tickets,
        done=set(),
        in_flight=lambda: in_flight,
        spent_today=lambda now=None: spent,
        daily_budget=lambda: budget,
        extra_routes=lambda: routes,
    )


def test_sample_reviewer_sections_and_derived(monkeypatch):
    from hive.workers import doctor_author_gap as gap
    from hive.workers import doctor_review as review

    monkeypatch.setattr(review, "load_profiles", lambda *a, **k: {})
    monkeypatch.setattr(
        review, "extra_routes", lambda *a, **k: ([], {"anthropic": "enabled $1", "xai-direct": "enabled cap $2"})
    )
    monkeypatch.delenv("HIVE_DOCTOR_CODEX_REVIEW", raising=False)

    rec, clock = _rec()
    running, done = Future(), Future()
    done.set_result(None)
    ticket = types.SimpleNamespace(
        row_id="row-1",
        started_at=clock.t - 30,
        future=running,
        routes=[{"id": "deepseek-direct"}],
        row={"id": "row-1", "kind": "code-edit", "repo": "graeae-hive", "head_branch": "opus/x"},
    )
    reviewer = _fake_reviewer(clock, in_flight=1, tickets={"t1": ticket})
    probe_open, probe_closed = Future(), Future()
    probe_closed.set_result(None)
    reviewer.probing = {"p1": probe_open, "p2": probe_closed}
    state = _state(
        **{
            "breaker:muse": {"open": True, "kind": "rate_limit", "until": clock.t + 60},
            "breaker:eih": {"open": True, "kind": "overload", "until": clock.t - 1},
            "breaker:broken": {"open": True, "kind": "overload", "until": "not-a-number"},
            "breaker:ok": {},
            gap.OPEN_KEY: {"j1": {"at": clock.t - 10}, "j2": {"at": clock.t - gap.OPEN_TTL_SEC - 1}},
        }
    )
    mod = types.SimpleNamespace(_DOCTOR_REVIEWER=reviewer, STATE=state, DRY_RUN=True)
    ds.sample(mod, rec)
    snap = rec.snapshot()
    assert snap["phase"] == "reviewing"
    assert snap["current"]["job"] == "row-1" and snap["current"]["branch"] == "opus/x"
    assert snap["detail"] == "1 doctor-owned review(s) in flight on deepseek-direct"
    assert snap["queue"]["reviews_in_flight"] == 1 and snap["queue"]["fixes_open"] == 1
    assert snap["queue"]["fixes_max"] == gap.MAX_OPEN
    assert snap["routes"]["spend_today"] == 1.23 and snap["routes"]["spend_cap"] == 5.0
    # Breaker states (source doctor_status.py:470):
    #   half = isinstance(until, (int, float)) and until <= now
    #   state = "half-open" if half else "open"
    #   until = until if numeric else None
    # muse: until=clock.t+60 (future) -> open
    # eih:  until=clock.t-1  (past)   -> half-open
    # broken: until="not-a-number" (non-numeric) -> open, until=None
    breakers = {(b["route"], b["state"], b["until"]) for b in snap["routes"]["breakers"]}
    assert ("muse", "open", clock.t + 60) in breakers
    assert ("eih", "half-open", clock.t - 1) in breakers
    assert ("broken", "open", None) in breakers
    assert snap["switches"]["triage_actions"] == "dry-run"
    assert snap["switches"]["anthropic"] == "on" and snap["switches"]["xai"] == "on"
    # No in-flight, open probes -> probing
    running.set_result(None)
    reviewer.in_flight = lambda: 0
    ds.sample(mod, rec)
    assert rec.snapshot()["phase"] == "probing"
    # Probes closed, queued -> waiting_on_review_route
    reviewer.probing = {}
    reviewer.queue = [object()]
    ds.sample(mod, rec)
    snap = rec.snapshot()
    assert snap["phase"] == "waiting_on_review_route"
    assert snap["detail"] == "1 review(s) queued, no free route slot (3 breaker(s) open)"
    # State not loaded -> waiting_on_state
    reviewer.queue = []
    state.loaded_ok = False
    ds.sample(mod, rec)
    assert rec.snapshot()["phase"] == "waiting_on_state"
    # All fine -> idle
    state.loaded_ok = True
    ds.sample(mod, rec)
    assert rec.derived is None and rec.snapshot()["phase"] == "idle"


def test_sample_without_reviewer(monkeypatch):
    from hive.workers import doctor_review as review

    monkeypatch.setattr(review, "load_profiles", lambda *a, **k: {})
    monkeypatch.setattr(
        review, "extra_routes", lambda *a, **k: ([], {"anthropic": "disabled: X", "xai-direct": "disabled: Y"})
    )
    monkeypatch.delenv("HIVE_DOCTOR_CODEX_REVIEW", raising=False)
    rec, _ = _rec()
    ds.sample(types.SimpleNamespace(STATE=None, DRY_RUN=False), rec)
    snap = rec.snapshot()
    assert snap["switches"]["anthropic"] == "off" and snap["switches"]["xai"] == "off"
    assert snap["queue"]["reviews_in_flight"] == 0 and snap["routes"]["breakers"] == []
    assert "spend_today" not in snap["routes"]
    # A reviewer whose spend reads raise is counted, not fatal
    rec2, _ = _rec()
    bad = types.SimpleNamespace(
        _lock=threading.RLock(),
        queue=[],
        probing={},
        tickets={},
        done=set(),
        in_flight=lambda: 0,
        spent_today=lambda now=None: (_ for _ in ()).throw(RuntimeError("ledger down")),
        daily_budget=lambda: 1.0,
        extra_routes=lambda: ([], {}),
    )
    ds.sample(types.SimpleNamespace(_DOCTOR_REVIEWER=bad, STATE=None, DRY_RUN=False), rec2)
    assert rec2.hook_errors >= 1 and "spend_today" not in rec2.snapshot()["routes"]


def test_sample_switches_follow_modules(monkeypatch):
    from hive.workers import doctor_author_gap as gap
    from hive.workers import doctor_remediation as dr
    from hive.workers import doctor_review as review

    monkeypatch.setattr(review, "load_profiles", lambda *a, **k: {})
    monkeypatch.setattr(review, "extra_routes", lambda *a, **k: ([], {}))
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(dr, "DRY_RUN", False)
    monkeypatch.setattr(gap, "ENABLED", True)
    monkeypatch.setattr(gap, "DRY_RUN", False)
    monkeypatch.setattr(gap, "CODEX_ENABLED", True)
    monkeypatch.delenv("HIVE_DOCTOR_CODEX_REVIEW", raising=False)
    rec, _ = _rec()
    mod = types.SimpleNamespace(STATE=None, DRY_RUN=False)
    ds.sample(mod, rec)
    snap = rec.snapshot()
    assert snap["switches"]["remediate"] == "live" and snap["switches"]["triage_actions"] == "live"
    assert snap["switches"]["author_gap"] == "live" and snap["switches"]["author_gap_codex"] == "on"
    assert snap["switches"]["codex_review"] == "off"
    monkeypatch.setenv("HIVE_DOCTOR_CODEX_REVIEW", "yes")
    ds.sample(mod, rec)
    assert rec.snapshot()["switches"]["codex_review"] == "on"
    monkeypatch.setenv("HIVE_DOCTOR_CODEX_REVIEW", "maybe")
    ds.sample(mod, rec)
    assert rec.snapshot()["switches"]["codex_review"] == "off"


def test_sample_captures_reviewer_at_call_time(monkeypatch):
    from hive.workers import doctor_review as review

    monkeypatch.setattr(review, "load_profiles", lambda *a, **k: {})
    monkeypatch.setattr(review, "extra_routes", lambda *a, **k: ([], {}))
    monkeypatch.delenv("HIVE_DOCTOR_CODEX_REVIEW", raising=False)
    rec, clock = _rec()
    future = Future()
    ticket = types.SimpleNamespace(row_id="row-1", started_at=clock.t, future=future, routes=[], row={"id": "row-1"})
    reviewer_a = _fake_reviewer(clock, in_flight=1, tickets={"t": ticket}, routes=([], {}))
    mod = types.SimpleNamespace(_DOCTOR_REVIEWER=reviewer_a, STATE=None, DRY_RUN=False)
    ds.sample(mod, rec)
    assert rec.snapshot()["phase"] == "reviewing"
    mod._DOCTOR_REVIEWER = _fake_reviewer(clock, in_flight=0, routes=([], {}))
    ds.sample(mod, rec)
    assert rec.snapshot()["phase"] == "idle"


# ── note_closure ─────────────────────────────────────────────────────────────


def test_note_closure():
    rec, _ = _rec()
    for value in (None, 5, "slo=ok", ["x"]):
        ds.note_closure(value, rec)
    assert rec.sections == {}
    assert rec.snapshot()["health"].get("merge_pass_heartbeat_age_sec") is None
    ds.note_closure(
        {
            "backlog": {"size": 7, "oldest_age_sec": 3600.0, "oldest_job": "j-old"},
            "slo": {"breaches": ["backlog_age"]},
            "stats_line": "backlog=7 merge_pass_heartbeat=42s slo=backlog_age",
            "utilization": {"busy_frac": 0.5},
        },
        rec,
    )
    assert rec.sections["queue"] == {"backlog": 7, "oldest_age_sec": 3600.0, "oldest_job": "j-old"}
    assert rec.sections["slo"]["state"] == "alarm"
    assert rec.sections["utilization"] == {"busy_frac": 0.5}
    assert rec.snapshot()["health"]["merge_pass_heartbeat_age_sec"] == 42
    ds.note_closure({"stats_line": "backlog=0 merge_pass_heartbeat=9s"}, rec)
    snap = rec.snapshot()
    assert snap["health"]["merge_pass_heartbeat_age_sec"] == 9
    assert snap["queue"]["backlog"] == 7 and snap["slo"]["state"] == "alarm"
    ds.note_closure({"stats_line": "backlog=0"}, rec)
    assert rec.snapshot()["health"]["merge_pass_heartbeat_age_sec"] is None
    ds.note_closure({}, rec)
    assert rec.snapshot()["health"]["merge_pass_heartbeat_age_sec"] is None


# D2 (NF-GH-05, fixed 2026-11-12): note_closure reads the heartbeat age from
# summary['slo'] (the authoritative sweep result) when stats_line carries no
# readable ``merge_pass_heartbeat=<n>s`` marker.
def test_D2_slo_alarm_without_stats_marker():
    rec, _ = _rec()
    ds.note_closure({"slo": {"breaches": ["x"], "merge_pass_heartbeat_age_sec": 120}, "stats_line": "slo=x"}, rec)
    assert rec.snapshot()["health"]["merge_pass_heartbeat_age_sec"] == 120


# ── wrappers: transparent, idempotent, exception-safe ────────────────────────


def _fake_doctor():
    mod = types.ModuleType("fake_doctor")
    calls = []

    def run_needs_review_sweep(*, dry_run=False):
        calls.append("needs_review")
        return {"seen": 1}

    def process_triage_job(job, extra=None):
        calls.append(("triage", job.get("id"), extra))
        return {"exit_code": 0}

    def doctor_loop_body(last):
        last["n"] = last.get("n", 0) + 1

    def prefetch_review_mirrors():
        calls.append("prefetch")
        raise RuntimeError("prefetch down")

    mod.run_needs_review_sweep = run_needs_review_sweep
    mod.process_triage_job = process_triage_job
    mod.doctor_loop_body = doctor_loop_body
    mod.prefetch_review_mirrors = prefetch_review_mirrors
    mod.calls = calls
    return mod


def test_wrap_transparent_and_idempotent(monkeypatch):
    from hive.workers import doctor_author_gap as gap
    from hive.workers import doctor_remediation as dr

    for name in ds.REMEDIATION:
        monkeypatch.setattr(dr, name, getattr(dr, name))
    for name in [*ds.RUNNER, "pre"]:
        monkeypatch.setattr(gap.Runner, name, getattr(gap.Runner, name))

    rec, clock = _rec()
    mod = _fake_doctor()
    done = ds.instrument(mod, rec)
    assert set(done) >= {
        "run_needs_review_sweep",
        "prefetch_review_mirrors",
        "process_triage_job",
        "doctor_loop_body",
        "doctor_remediation.settle_merged_sweep",
        "doctor_remediation.settle_obsolete_sweep",
        "Runner._adopt",
        "Runner._dispatch",
        "Runner._supersede",
        "Runner._settle_verify",
        "Runner.pre",
    }
    assert "run_remediation_sweep" not in done
    first = mod.run_needs_review_sweep
    ds.instrument(mod, rec)  # idempotent
    assert mod.run_needs_review_sweep is first
    # Same arguments, same return value, kwargs pass through
    assert mod.run_needs_review_sweep(dry_run=True) == {"seen": 1}
    assert mod.process_triage_job({"id": "j-1", "kind": "code-edit", "repo": "r"}, extra=7) == {"exit_code": 0}
    assert mod.calls == ["needs_review", ("triage", "j-1", 7)]
    with pytest.raises(RuntimeError, match="prefetch down"):
        mod.prefetch_review_mirrors()
    assert rec.snapshot()["health"]["errors_1h"] == 1
    # Touch wrapper: advances tick, returns value untouched
    last = {}
    clock.t += 3
    before = rec.tick
    assert mod.doctor_loop_body(last) is None and last == {"n": 1}
    assert rec.tick == clock.t > before
    # Hook report and action trail
    assert rec.hook_runs["process_triage_job"]["n"] == 1
    assert rec.hook_runs["prefetch_review_mirrors"]["n"] == 1
    acts = [a["action"] for a in rec.snapshot()["last_actions"]]
    assert "triaging" in acts and "sweep:mirror_prefetch" in acts and "sweep:needs_review" in acts
    assert next(a for a in rec.snapshot()["last_actions"] if a["action"] == "triaging")["job"] == "j-1"


def test_wrap_row_arg_and_detail_variants():
    rec, _ = _rec()

    def fn(row):
        return "ok"

    wrapped = ds._wrap(fn, "adopting", rec=rec, row_arg=0, detail="adopt row", hook="adopt")
    with rec.frame("sweep:closure"):
        assert wrapped({"id": "j-1", "kind": "code-edit"}) == "ok"
    assert rec.hook_runs["adopt"]["n"] == 1
    acts = rec.snapshot()["last_actions"]
    assert [a["action"] for a in acts] == ["adopting"] and acts[0]["job"] == "j-1"
    # Non-dict row: no current, no hook error
    rec2, _ = _rec()
    rec2.bind_owner()
    w2 = ds._wrap(fn, "adopting", rec=rec2, row_arg=0, detail="adopt row")
    with rec2.frame("sweep:closure"):
        assert w2(None) == "ok"
    assert rec2.hook_errors == 0
    # Row arg out of range: not named
    rec3, _ = _rec()
    rec3.bind_owner()
    w3 = ds._wrap(fn, "adopting", rec=rec3, row_arg=5, detail="adopt row")
    assert w3({"id": "j-2"}) == "ok"
    assert rec3.snapshot()["last_actions"][0]["job"] is None
    # on_result failures swallowed as hook errors
    rec4, _ = _rec()
    rec4.bind_owner()
    w4 = ds._wrap(
        fn,
        "settling",
        rec=rec4,
        row_arg=None,
        detail="settle",
        on_result=lambda _r, _rc: (_ for _ in ()).throw(ValueError("broken")),
    )
    assert w4({"id": "j-3"}) == "ok" and rec4.hook_errors == 1
    # Already-wrapped function is not wrapped twice
    assert ds._wrap(w4, "settling", rec=rec4, detail="settle") is w4


def test_wrap_pre_counts_rows(monkeypatch):
    from hive.workers import doctor_author_gap as gap

    class Runner:
        def pre(self, row, *, closure=""):
            return {"seen": row.get("id")}

    monkeypatch.setattr(gap, "Runner", Runner)
    rec, _ = _rec()
    ds.instrument(types.ModuleType("empty"), rec)
    r = Runner()
    with rec.frame("sweep:closure"):
        assert r.pre({"id": "a"}) == {"seen": "a"}
        assert r.pre({"id": "b"}) == {"seen": "b"}
        # _wrap_pre updates the innermost frame's step to [rows, total]
        # and current to the row ref -- both observable in the snapshot.
        snap = rec.snapshot()
        assert snap["step"] == [2, None] and snap["current"]["job"] == "b"
    assert r.pre({"id": "d"}) == {"seen": "d"}  # outside sweep: no-op on record
    assert rec.snapshot()["phase"] == "idle"

    # Raising pre: hook counter runs, no hook error (raise is after progress)
    class Boom(Runner):
        def pre(self, row, *, closure=""):
            raise KeyError("row gone")

    b = Boom()
    with rec.frame("sweep:closure"):
        with pytest.raises(KeyError):
            b.pre({"id": "e"})
    assert rec.hook_errors == 0 and rec.hook_runs["Runner.pre"]["n"] == 3


# ── install ──────────────────────────────────────────────────────────────────


def test_install_disabled(monkeypatch):
    monkeypatch.setattr(ds, "ENABLED", False)
    mod = _fake_doctor()
    assert ds.install(mod, start=False) is None
    assert not getattr(mod.run_needs_review_sweep, ds._WRAPPED, False)


def test_install_never_raises(monkeypatch):
    mod = _fake_doctor()
    rec, _ = _rec()
    monkeypatch.setattr(ds, "instrument", lambda m, r: (_ for _ in ()).throw(RuntimeError("boom")))
    assert ds.install(mod, start=False, rec=rec) is None
    assert rec.hook_errors == 1 and "boom" in (rec.hook_last or {}).get("error", "")


def test_install_heartbeat_and_sampler(monkeypatch):
    rec, clock = _rec()
    mod = _fake_doctor()
    posted = []
    codes = iter([(200, {}), (500, {})])
    mod._urn = "urn:agent:doctor:pythia:abc"
    mod._http = lambda m, p, b=None: posted.append((m, p, b)) or next(codes)
    monkeypatch.setattr(ds, "sample", lambda m, r: None)
    pub = ds.install(mod, start=False, rec=rec)
    assert pub is not None and pub.step(clock.t) == "sent"
    assert posted[0][0] == "POST" and posted[0][1] == "/v1/agents/heartbeat"
    assert posted[0][2]["urn"] == mod._urn and set(posted[0][2]["metadata"]) == {ds.KEY}
    rec.hook_errors = 0
    pub.sent = 0
    pub.last_pub = 0.0
    assert pub.step(clock.t + 10) == "failed"
    assert pub.failures == 1 and rec.hook_errors == 1
    # No _urn: post skipped, step still "sent"
    mod2 = _fake_doctor()
    mod2._http = lambda *a, **k: pytest.fail("no _urn: nothing must be posted")
    rec2, clock2 = _rec()
    pub2 = ds.install(mod2, start=False, rec=rec2)
    assert pub2.step(clock2.t) == "sent"
    # Hooks recorded, sampler invoked at most every SAMPLE_SEC
    rec3, clock3 = _rec()
    mod3 = _fake_doctor()
    samples = []
    monkeypatch.setattr(ds, "sample", lambda m, r: samples.append((m, r)))
    monkeypatch.setattr(ds, "instrument", lambda m, r: [n for n in ds.SWEEPS if hasattr(m, n)])
    pub3 = ds.install(mod3, start=False, rec=rec3)
    assert rec3.hooks_installed == [n for n in ds.SWEEPS if hasattr(mod3, n)]
    assert pub3.step(clock3.t) == "sent" and samples == [(mod3, rec3)]
    pub3.step(clock3.t + 1)
    assert len(samples) == 1
    pub3.step(clock3.t + ds.SAMPLE_SEC)
    assert len(samples) == 2


# ── publisher ────────────────────────────────────────────────────────────────


def test_publisher_idle_and_busy():
    rec, clock = _rec()
    sent = []
    pub = ds.Publisher(rec, sent.append, clock=clock)
    assert pub.step() == "sent"
    clock.t += 10
    assert pub.step() == "held"
    clock.t += 20
    assert pub.step() == "sent"  # idle: every 30 s even unchanged
    assert len(sent) == 2
    clock.t += 1
    assert pub.step() == "held"
    # Busy: at least every BUSY_PUBLISH_SEC
    rec2, clock2 = _rec()
    sent2 = []
    pub2 = ds.Publisher(rec2, sent2.append, clock=clock2)
    pub2.step()
    with rec2.frame("sweep:closure"):
        clock2.t += ds.BUSY_PUBLISH_SEC
        assert pub2.step() == "sent"
        clock2.t += ds.BUSY_PUBLISH_SEC
        assert pub2.step() == "sent"
    assert len(sent2) == 3


def test_publisher_sampler_and_post_failure():
    rec, clock = _rec()
    sent = []
    pub = ds.Publisher(rec, sent.append, sampler=lambda: (_ for _ in ()).throw(RuntimeError("boom")), clock=clock)
    assert pub.step() == "sent"
    assert rec.hook_errors == 1 and rec.hook_last["error"] == "RuntimeError: boom"
    clock.t += ds.SAMPLE_SEC
    assert pub.step() == "sent" and rec.hook_errors == 2
    # Post failure: swallowed, counted
    rec2, clock2 = _rec()
    pub2 = ds.Publisher(rec2, lambda _: (_ for _ in ()).throw(OSError("bus down")), clock=clock2)
    assert pub2.step() == "failed"
    assert pub2.failures == 1 and rec2.hook_errors == 1 and pub2.sent == 0


def test_publisher_stale_boundary():
    SWEEP_INTERVAL, STALE_WINDOW = 300, 600
    rec, clock = _rec()
    for _ in range(3):
        with rec.frame(ds.MAIN_SWEEP):
            pass
        clock.t += SWEEP_INTERVAL
    assert rec.stale_after() == STALE_WINDOW
    sent = []
    pub = ds.Publisher(rec, sent.append, clock=clock)
    with rec.frame("sweep:closure"):
        pub.step()
        # Rewind tick (hung loop never touches the record again).
        # Stale check is now - tick > stale_after_sec (strict >).
        rec.tick -= 1
        clock.t += ds.IDLE_PUBLISH_SEC
        assert pub.step() == "sent"  # age ~31: inside window
        rec.tick = clock.t - (STALE_WINDOW - 1)
        clock.t += ds.IDLE_PUBLISH_SEC
        assert pub.step() == "stale"  # age over window
        clock.t += 1
        assert pub.step() == "stale"  # keeps firing
    assert len(sent) == 2


def test_run_forever_stops_and_swallows(monkeypatch):
    """run_forever stops on True and swallows step() exceptions."""
    rec, _ = _rec()
    pub = ds.Publisher(rec, lambda m: None)

    def boom():
        raise RuntimeError("step boom")

    stops = iter([False, False, True])
    monkeypatch.setattr(pub, "step", boom)
    monkeypatch.setattr(time, "sleep", lambda _s: None)
    pub.run_forever(lambda: next(stops))
    assert rec.hook_errors == 2  # two step() passes, each swallowed
