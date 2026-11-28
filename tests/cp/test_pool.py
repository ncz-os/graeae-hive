"""Resource-pool manager contract tests (WORK-BREAKDOWN rank 13).

Every behaviour of ``hive.cp.pool`` is pinned here: quarantine entry and
release, the backoff ladder, temporary-host drain and heartbeat-loss
re-offer, slot-target parity with the elastic fan-out formula, the review
reserve on saturated routes, the dashboard snapshot shape and the loop
contract (off / dry_run / live).
"""

from __future__ import annotations

import json
import sqlite3

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pool_doubles import FakeHostCapsTable, FakeLoopRunner

from hive.cp.lifecycle import create_schema
from hive.cp.pool import (
    BACKOFF_SCHEDULE_S,
    HOST_FAULT_REASONS,
    ClaimedJob,
    HostLoad,
    HostRecord,
    PoolConfig,
    PoolManager,
    RouteLoad,
    backoff_for_level,
    candidate_hosts,
    route_admits,
    slot_target,
    write_decisions,
)
from hive.workers.fanout import LOAD_SHED_THRESHOLD, desired_worker_count

T0 = 1_700_000_000.0


def host(name, *, cores=16, ram=64, now=T0, temporary=False, drain_at=None, hb_age=5.0, **load):
    return HostRecord(
        host=name,
        cpu_cores=cores,
        ram_gb=ram,
        classes=("build", "general"),
        temporary=temporary,
        drain_at=drain_at,
        last_heartbeat=now - hb_age,
        load=HostLoad(**load),
    )


def live_manager(**overrides) -> PoolManager:
    return PoolManager(PoolConfig(mode="live", **overrides), clock=lambda: T0)


# --------------------------------------------------------------- quarantine


def test_two_host_faults_within_window_quarantine_the_host():
    pm = live_manager()
    pm.report_job("x1", "j1", ok=False, reason="workspace_error", now=T0)
    pm.report_job("x1", "j2", ok=False, reason="disk_full", now=T0 + 60)
    decisions = pm.act(T0 + 61, hosts=[host("x1")])
    quarantines = [d for d in decisions if d.action == "quarantine"]
    assert len(quarantines) == 1
    assert quarantines[0].host == "x1"
    assert quarantines[0].tier == "automatic"
    assert quarantines[0].outcome["until"] == pytest.approx(T0 + 61 + BACKOFF_SCHEDULE_S[0])
    assert pm.snapshot()["hosts"][0]["slots_target"] == 0
    assert pm.snapshot()["hosts"][0]["reason"] == "quarantined"


def test_one_fault_or_two_faults_outside_the_window_never_quarantine():
    pm = live_manager(fault_window_s=600)
    pm.report_job("x1", "j1", ok=False, reason="workspace_error", now=T0)
    assert not [d for d in pm.act(T0 + 1, hosts=[host("x1")]) if d.action == "quarantine"]
    pm.report_job("x1", "j2", ok=False, reason="workspace_error", now=T0 + 601)
    assert not [d for d in pm.act(T0 + 602, hosts=[host("x1")]) if d.action == "quarantine"]
    assert pm.snapshot()["hosts"][0]["quarantined_until"] is None


def test_job_fault_failures_never_penalise_the_host():
    pm = live_manager()
    for i in range(4):
        pm.report_job("x1", f"j{i}", ok=False, reason="tests_failed", now=T0 + i)
    pm.report_job("x1", "j9", ok=False, reason="workspace_error", host_fault=False, now=T0 + 10)
    assert not [d for d in pm.act(T0 + 11, hosts=[host("x1")]) if d.action == "quarantine"]
    assert pm.snapshot()["hosts"][0]["slots_target"] > 0


def test_explicit_host_fault_flag_overrides_the_reason_table():
    assert "custom_reason" not in HOST_FAULT_REASONS
    pm = live_manager()
    pm.report_job("x1", "j1", ok=False, reason="custom_reason", host_fault=True, now=T0)
    pm.report_job("x1", "j2", ok=False, reason="custom_reason", host_fault=True, now=T0 + 1)
    assert [d for d in pm.act(T0 + 2, hosts=[host("x1")]) if d.action == "quarantine"]


def test_quarantine_is_released_after_the_window_with_one_probe_slot():
    pm = live_manager()
    pm.report_job("x1", "j1", ok=False, reason="workspace_error", now=T0)
    pm.report_job("x1", "j2", ok=False, reason="workspace_error", now=T0 + 1)
    pm.act(T0 + 2, hosts=[host("x1")])
    still = pm.act(T0 + 2 + BACKOFF_SCHEDULE_S[0] - 1, hosts=[host("x1")])
    assert not [d for d in still if d.action == "release_quarantine"]
    release_at = T0 + 2 + BACKOFF_SCHEDULE_S[0]
    released = pm.act(release_at, hosts=[host("x1", now=release_at)])
    rel = [d for d in released if d.action == "release_quarantine"]
    assert len(rel) == 1 and rel[0].rule == "quarantine_window_elapsed"
    snap = pm.snapshot()["hosts"][0]
    assert snap["quarantined_until"] is None
    assert snap["slots_target"] == 1 and snap["reason"] == "probe"


def test_clean_job_releases_quarantine_and_resets_the_ladder():
    pm = live_manager()
    pm.report_job("x1", "j1", ok=False, reason="workspace_error", now=T0)
    pm.report_job("x1", "j2", ok=False, reason="workspace_error", now=T0 + 1)
    pm.act(T0 + 2, hosts=[host("x1")])
    pm.report_job("x1", "j3", ok=True, now=T0 + 30)
    released = [d for d in pm.act(T0 + 31, hosts=[host("x1")]) if d.action == "release_quarantine"]
    assert len(released) == 1 and released[0].rule == "clean_job"
    assert pm.snapshot()["hosts"][0]["quarantined_until"] is None
    # the ladder restarts at 5m after a clean job
    pm.report_job("x1", "j4", ok=False, reason="workspace_error", now=T0 + 40)
    pm.report_job("x1", "j5", ok=False, reason="workspace_error", now=T0 + 41)
    again = [d for d in pm.act(T0 + 42, hosts=[host("x1")]) if d.action == "quarantine"][0]
    assert again.outcome["until"] == pytest.approx(T0 + 42 + BACKOFF_SCHEDULE_S[0])


def test_backoff_ladder_is_5m_15m_1h_4h_and_caps_at_4h():
    assert BACKOFF_SCHEDULE_S == (300, 900, 3600, 14400)
    assert [backoff_for_level(i) for i in range(6)] == [300, 900, 3600, 14400, 14400, 14400]
    pm = live_manager()
    now = T0
    seen = []
    for level in range(5):
        pm.report_job("x1", f"a{level}", ok=False, reason="workspace_error", now=now)
        pm.report_job("x1", f"b{level}", ok=False, reason="workspace_error", now=now + 1)
        now += 2
        q = [d for d in pm.act(now, hosts=[host("x1")]) if d.action == "quarantine"][0]
        seen.append(q.outcome["until"] - now)
        now = q.outcome["until"]
        rel = [d for d in pm.act(now, hosts=[host("x1")]) if d.action == "release_quarantine"]
        assert len(rel) == 1
    assert seen == [300, 900, 3600, 14400, 14400]


# ------------------------------------------------------ temporary hosts


def test_temp_host_stops_at_drain_at_and_its_claimed_jobs_are_reoffered():
    pm = live_manager()
    tmp = host("tmp1", temporary=True, drain_at=T0 + 100)
    claimed = [ClaimedJob("j1", "tmp1", started_at=T0), ClaimedJob("j2", "perm", started_at=T0)]
    before = pm.act(T0 + 50, hosts=[tmp, host("perm")], claimed=claimed)
    assert not [d for d in before if d.action == "reoffer"]
    assert {h["host"]: h["slots_target"] for h in pm.snapshot()["hosts"]}["tmp1"] > 0
    after = pm.act(T0 + 100, hosts=[tmp, host("perm")], claimed=claimed)
    reoffers = [d for d in after if d.action == "reoffer"]
    assert [(d.job_id, d.host) for d in reoffers] == [("j1", "tmp1")]
    assert reoffers[0].rule == "temp_host_drained"
    assert reoffers[0].outcome["exclude_hosts"] == ["tmp1"]
    snap = {h["host"]: h for h in pm.snapshot()["hosts"]}
    assert snap["tmp1"]["slots_target"] == 0 and snap["tmp1"]["reason"] == "draining"
    assert snap["tmp1"]["drain_at"] == T0 + 100


def test_heartbeat_loss_mid_job_reoffers_jobs_never_to_the_same_host():
    pm = live_manager(heartbeat_timeout_s=120)
    gone = host("gone", hb_age=121)
    ok = host("ok")
    claimed = [ClaimedJob("j1", "gone", started_at=T0 - 300), ClaimedJob("j2", "ok", started_at=T0)]
    decisions = pm.act(T0, hosts=[gone, ok], claimed=claimed)
    reoffers = [d for d in decisions if d.action == "reoffer"]
    assert [(d.job_id, d.rule) for d in reoffers] == [("j1", "heartbeat_lost")]
    assert reoffers[0].outcome["exclude_hosts"] == ["gone"]
    assert [h["host"] for h in candidate_hosts(pm.snapshot(), exclude=reoffers[0].outcome["exclude_hosts"])] == ["ok"]
    # the same job is not re-offered again on the next tick while nothing changed
    assert not [d for d in pm.act(T0 + 10, hosts=[gone, ok], claimed=claimed) if d.action == "reoffer"]
    # once the host heartbeats again it is back in the pool
    back = host("gone", hb_age=1, now=T0 + 20)
    pm.act(T0 + 20, hosts=[back, ok], claimed=[])
    assert {h["host"]: h["reason"] for h in pm.snapshot()["hosts"]}["gone"] == "ok"


def test_reoffer_candidates_exclude_failed_quarantined_draining_and_lost_hosts():
    pm = live_manager()
    pm.report_job("bad", "j1", ok=False, reason="workspace_error", now=T0)
    pm.report_job("bad", "j2", ok=False, reason="workspace_error", now=T0 + 1)
    hosts = [
        host("bad"),
        host("tmp", temporary=True, drain_at=T0),
        host("lost", hb_age=10_000),
        host("busy", build_busy="marker build-image.sh"),
        host("fine"),
        host("failed-here"),
    ]
    pm.act(T0 + 2, hosts=hosts)
    names = [h["host"] for h in candidate_hosts(pm.snapshot(), exclude=["failed-here"])]
    assert names == ["fine"]


# -------------------------------------------------------------- slot targets


@settings(max_examples=200, deadline=None)
@given(
    cores=st.integers(min_value=1, max_value=256),
    ram=st.floats(min_value=0.5, max_value=2048, allow_nan=False),
    gpus=st.integers(min_value=0, max_value=4),
    load1=st.floats(min_value=0.0, max_value=LOAD_SHED_THRESHOLD - 1e-6, allow_nan=False),
)
def test_slot_target_equals_the_elastic_formula_at_low_load(cores, ram, gpus, load1):
    record = HostRecord("h", cores, ram, gpus=gpus, load=HostLoad(load_1min=load1 * cores), last_heartbeat=T0)
    target, reason = slot_target(record, PoolConfig(), T0)
    expected = desired_worker_count(cpu_count=cores, mem_gb=ram, load_per_cpu=load1, gpus=gpus)
    assert target == expected
    assert target <= 16
    assert reason == "ok"


def test_slot_target_ceiling_is_min_of_cpu_and_ram_axes_capped_at_16():
    assert slot_target(host("a", cores=8, ram=64), PoolConfig(), T0) == (4, "ok")
    assert slot_target(host("b", cores=64, ram=8), PoolConfig(), T0) == (4, "ok")
    assert slot_target(host("c", cores=128, ram=512), PoolConfig(), T0) == (16, "ok")


def test_controller_host_gets_zero_slots():
    assert slot_target(host("pythia"), PoolConfig(), T0) == (0, "controller")
    assert slot_target(HostRecord("ctl", 16, 64, controller=True, last_heartbeat=T0), PoolConfig(), T0) == (
        0,
        "controller",
    )


def test_build_busy_host_gets_zero_new_slots():
    busy = host("b1", build_busy="marker build-image.sh (pid 4242)")
    assert slot_target(busy, PoolConfig(), T0) == (0, "build_busy")
    pm = live_manager()
    pm.act(T0, hosts=[busy], claimed=[ClaimedJob("j1", "b1", started_at=T0)])
    snap = pm.snapshot()["hosts"][0]
    assert snap["slots_target"] == 0 and snap["slots_used"] == 1 and snap["reason"] == "build_busy"


def test_load_ram_and_disk_pressure_shed_slots():
    cfg = PoolConfig()
    assert slot_target(host("l1", cores=16, ram=64, load_1min=16 * 0.75), cfg, T0) == (7, "load_shed")
    assert slot_target(host("l2", cores=16, ram=64, load_1min=16 * 0.95), cfg, T0) == (6, "load_shed")
    assert slot_target(host("r1", cores=16, ram=64, ram_used_pct=92), cfg, T0) == (4, "ram_pressure")
    assert slot_target(host("d1", cores=16, ram=64, disk_pct=86), cfg, T0) == (4, "disk_pressure")
    assert slot_target(host("d2", cores=16, ram=64, disk_pct=96), cfg, T0) == (0, "disk_full")
    # a small host never sheds below one slot under load alone, like the fan-out formula
    assert slot_target(host("s1", cores=2, ram=4, load_1min=2 * 0.95), cfg, T0) == (1, "load_shed")


def test_slot_target_decisions_are_emitted_only_on_change():
    pm = live_manager()
    first = [d for d in pm.act(T0, hosts=[host("x1")]) if d.action == "set_slot_target"]
    assert len(first) == 1 and first[0].outcome == {"slots_target": 8, "reason": "ok"}
    assert not [d for d in pm.act(T0 + 1, hosts=[host("x1")]) if d.action == "set_slot_target"]
    changed = [d for d in pm.act(T0 + 2, hosts=[host("x1", build_busy="marker x")]) if d.action == "set_slot_target"]
    assert len(changed) == 1 and changed[0].outcome == {"slots_target": 0, "reason": "build_busy"}


# ------------------------------------------------------------ review reserve


def test_review_reserve_keeps_review_slots_free_on_a_saturated_route():
    cfg = PoolConfig(review_reserve=1)
    route = RouteLoad("qwen-local", concurrency=4, in_flight=3)
    assert route_admits(route, "author", cfg, T0) == (False, "review_reserve")
    assert route_admits(route, "review", cfg, T0) == (True, "ok")
    roomy = RouteLoad("qwen-local", concurrency=4, in_flight=2)
    assert route_admits(roomy, "author", cfg, T0) == (True, "ok")
    full = RouteLoad("qwen-local", concurrency=4, in_flight=4)
    assert route_admits(full, "review", cfg, T0) == (False, "route_full")
    limited = RouteLoad("deepseek", concurrency=4, in_flight=0, saturated_until=T0 + 60)
    assert route_admits(limited, "review", cfg, T0) == (False, "route_saturated")
    assert route_admits(limited, "review", cfg, T0 + 60) == (True, "ok")


def test_review_reserve_is_configurable_and_zero_disables_it():
    route = RouteLoad("qwen-local", concurrency=4, in_flight=3)
    assert route_admits(route, "author", PoolConfig(review_reserve=0), T0) == (True, "ok")
    two = PoolConfig(review_reserve=2)
    assert route_admits(RouteLoad("r", 4, in_flight=2), "author", two, T0) == (False, "review_reserve")
    assert route_admits(RouteLoad("r", 4, in_flight=1), "author", two, T0) == (True, "ok")
    depth = PoolConfig(review_reserve=1, review_reserve_min_depth=5)
    assert route_admits(RouteLoad("r", 4, in_flight=3, review_depth=2), "author", depth, T0) == (True, "ok")
    assert route_admits(RouteLoad("r", 4, in_flight=3, review_depth=5), "author", depth, T0) == (
        False,
        "review_reserve",
    )


def test_route_reserve_decisions_track_entering_and_leaving_the_reserved_state():
    pm = live_manager(review_reserve=1)
    hold = [d for d in pm.act(T0, hosts=[], routes=[RouteLoad("r", 2, in_flight=1)]) if d.action == "hold_authoring"]
    assert len(hold) == 1 and hold[0].rule == "review_reserve"
    assert not [
        d for d in pm.act(T0 + 1, hosts=[], routes=[RouteLoad("r", 2, in_flight=1)]) if d.action == "hold_authoring"
    ]
    resume = [
        d for d in pm.act(T0 + 2, hosts=[], routes=[RouteLoad("r", 2, in_flight=0)]) if d.action == "resume_authoring"
    ]
    assert len(resume) == 1
    route = pm.snapshot()["routes"][0]
    assert route == {
        "route": "r",
        "concurrency": 2,
        "in_flight": 0,
        "review_reserve": 1,
        "author_admitted": True,
        "review_admitted": True,
        "saturated_until": None,
        "reason": "ok",
    }


# ----------------------------------------------------------------- snapshot


def test_snapshot_shape_is_dashboard_ready():
    pm = live_manager()
    pm.report_job("q", "j1", ok=False, reason="workspace_error", now=T0)
    pm.report_job("q", "j2", ok=False, reason="workspace_error", now=T0 + 1)
    hosts = [host("q"), host("tmp", temporary=True, drain_at=T0 + 900), host("w", cores=8, ram=32)]
    claimed = [ClaimedJob("j3", "w", started_at=T0), ClaimedJob("j4", "w", started_at=T0)]
    pm.act(T0 + 2, hosts=hosts, claimed=claimed, routes=[RouteLoad("r", 4, in_flight=1)])
    state = pm.snapshot()
    assert state["loop"] == "pool" and state["mode"] == "live" and state["generated_at"] == T0 + 2
    assert sorted(state) == ["generated_at", "hosts", "loop", "mode", "quarantined", "reoffer_pending", "routes"]
    keys = ["host", "class", "slots_target", "slots_used", "quarantined_until", "drain_at", "reason"]
    for entry in state["hosts"]:
        assert all(k in entry for k in keys)
    by_host = {h["host"]: h for h in state["hosts"]}
    assert by_host["q"]["quarantined_until"] == pytest.approx(T0 + 2 + 300) and by_host["q"]["slots_target"] == 0
    assert by_host["tmp"]["drain_at"] == T0 + 900 and by_host["tmp"]["temporary"] is True
    assert by_host["w"]["slots_used"] == 2 and by_host["w"]["slots_target"] == 4 and by_host["w"]["class"] == "build"
    assert state["quarantined"] == 1 and state["reoffer_pending"] == []
    json.dumps(state)


# ------------------------------------------------------------- loop contract


def test_mode_off_observes_but_decides_and_changes_nothing():
    pm = PoolManager(PoolConfig(mode="off"), clock=lambda: T0)
    pm.report_job("x1", "j1", ok=False, reason="workspace_error", now=T0)
    pm.report_job("x1", "j2", ok=False, reason="workspace_error", now=T0 + 1)
    claimed = [ClaimedJob("j1", "gone", started_at=T0)]
    assert pm.act(T0 + 2, hosts=[host("x1"), host("gone", hb_age=10_000)], claimed=claimed) == []
    snap = {h["host"]: h for h in pm.snapshot()["hosts"]}
    assert snap["x1"]["quarantined_until"] is None
    assert snap["x1"]["slots_target"] == 8 and snap["gone"]["reason"] == "heartbeat_lost"


def test_dry_run_records_decisions_without_changing_state():
    pm = PoolManager(PoolConfig(mode="dry_run"), clock=lambda: T0)
    pm.report_job("x1", "j1", ok=False, reason="workspace_error", now=T0)
    pm.report_job("x1", "j2", ok=False, reason="workspace_error", now=T0 + 1)
    decisions = pm.act(T0 + 2, hosts=[host("x1")])
    assert {d.action for d in decisions} >= {"quarantine", "set_slot_target"}
    assert all(d.mode == "dry_run" and d.applied is False for d in decisions)
    assert pm.snapshot()["hosts"][0]["quarantined_until"] is None
    # the same would-be quarantine is reported on every dry-run tick, never silently dropped
    assert [d for d in pm.act(T0 + 3, hosts=[host("x1")]) if d.action == "quarantine"]


def test_config_defaults_off_and_reads_the_loop_mode_env(monkeypatch):
    monkeypatch.delenv("HIVE_LOOP_POOL_MODE", raising=False)
    assert PoolConfig.from_env().mode == "off"
    monkeypatch.setenv("HIVE_LOOP_POOL_MODE", "Dry_Run")
    monkeypatch.setenv("HIVE_POOL_REVIEW_RESERVE", "2")
    monkeypatch.setenv("HIVE_POOL_CONTROLLER_HOSTS", "alpha, beta")
    cfg = PoolConfig.from_env()
    assert cfg.mode == "dry_run" and cfg.review_reserve == 2
    assert cfg.controller_hosts == frozenset({"alpha", "beta"})
    monkeypatch.setenv("HIVE_LOOP_POOL_MODE", "bogus")
    with pytest.raises(ValueError):
        PoolConfig.from_env()


def test_loop_runner_double_drives_act_with_mode_and_budget():
    pm = PoolManager(PoolConfig(), clock=lambda: T0)
    table = FakeHostCapsTable(
        [{"host": "x1", "cpu_cores": 16, "ram_gb": 64}, {"host": "x2", "cpu_cores": 4, "ram_gb": 8}]
    )
    table.heartbeat("x1", T0, load_1min=0.5)
    table.heartbeat("x2", T0, load_1min=0.1)
    runner = FakeLoopRunner(pm, mode="off", budget_per_hour=1)
    assert runner.tick(T0, hosts=table.records()) == []
    runner.set_mode("live")
    decisions = runner.tick(T0 + 1, hosts=table.records())
    assert [d.action for d in decisions] == ["set_slot_target", "set_slot_target"]
    assert [d.applied for d in decisions] == [True, False]
    assert decisions[1].outcome["budget_exhausted"] is True
    assert runner.heartbeat_at == T0 + 1 and runner.ticks == 2


def test_decisions_fit_the_lifecycle_decisions_table():
    pm = live_manager()
    pm.report_job("x1", "j1", ok=False, reason="workspace_error", now=T0)
    pm.report_job("x1", "j2", ok=False, reason="workspace_error", now=T0 + 1)
    decisions = pm.act(T0 + 2, hosts=[host("x1")], claimed=[ClaimedJob("j2", "x1", started_at=T0)])
    connection = sqlite3.connect(":memory:")
    create_schema(connection)
    assert write_decisions(connection, decisions) == len(decisions) > 0
    rows = connection.execute(
        "SELECT loop, rule, action, tier, mode, inputs_json, outcome_json FROM decisions"
    ).fetchall()
    assert all(row[0] == "pool" and row[4] == "live" for row in rows)
    assert all(json.loads(row[5]) is not None and json.loads(row[6]) is not None for row in rows)
    assert len({d.id for d in decisions}) == len(decisions)
