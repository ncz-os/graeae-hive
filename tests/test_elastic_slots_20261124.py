"""Elastic model/verify slots (operator order 2026-11-24).

69 of 81 queued jobs were verify:build:zeroclaw while ~63 of 121 workers
idled: only 8 fixed verify-only workers could take verify (HIVE_VERIFY_DEDICATED),
and the argos verify-only workers starved because the worker gate claims
NOTHING while the zoder daemon route is in cooldown -- even though verify
needs no daemon. These tests pin the fix:

* the per-host control law (one FLEET-FO-002 budget, model slots never eaten
  by verify, model jobs never waiting on verify slots, busy host -> 0 verify);
* bus eligibility: spare verify headroom admits verify under dedicated mode
  (fails on the old dedicated-only rule);
* worker: zoder cooldown drops to verify mode instead of none (fails on the
  old code), slot accounting, heartbeat metadata, targeted verify claims.

Hermetic: process table, /proc readers, load, RAM, CPU count and the clock
are injected, exactly like tests/test_worker_gate_load_20261107.py.
"""

import os

import pytest
from test_worker_build_busy import FakeProcTable, install_fake_proc, worker  # noqa: F401

from hive.bus.domain import elastic_slots as es
from hive.bus.domain import eligibility as el

GIB = 1024**3


# ── control law ──────────────────────────────────────────────────────────────


def test_budget_is_fleet_fo_002_standard_sizing():
    assert es.standard_budget(16, 32) == 8
    assert es.standard_budget(8, 64) == 4
    assert es.standard_budget(2, 2) == 1
    assert es.standard_budget(1, 1) == 1  # floor 1


def test_idle_host_grows_verify_up_to_the_budget():
    s = es.slot_targets(cores=16, ram_gib=32, load1=0.5, mem_free_gib=30.0)
    assert s["budget"] == 8
    # 0.85 load fraction reserves host headroom: floor((13.6-0.5)/2) = 6
    assert s["verify"]["target"] == 6
    assert s["model"]["target"] == 8  # nothing running: model may use all B
    # with the full core budget measurable, verify grows to B-1 (one model
    # slot always stays free)
    s = es.slot_targets(cores=16, ram_gib=32, load1=0.0, mem_free_gib=30.0, load_fraction=1.0)
    assert s["verify"]["target"] == 7


def test_busy_host_takes_no_verify():
    # load1 above the 0.85 fraction leaves no core room
    s = es.slot_targets(cores=16, ram_gib=32, load1=14.0, mem_free_gib=30.0)
    assert s["verify"]["target"] == 0
    # RAM reserve exhausted
    s = es.slot_targets(cores=16, ram_gib=32, load1=0.5, mem_free_gib=3.9)
    assert s["verify"]["target"] == 0


@pytest.mark.parametrize(
    "kw",
    [
        {"draining": True},
        {"hard_busy": True},
        {"disk_ok": False},
        {"load1": None},
        {"mem_free_gib": None},
    ],
)
def test_hard_gates_zero_verify(kw):
    base = dict(cores=16, ram_gib=32, load1=0.5, mem_free_gib=30.0)
    base.update(kw)
    assert es.slot_targets(**base)["verify"]["target"] == 0


def test_soft_build_caps_verify_at_one():
    s = es.slot_targets(cores=16, ram_gib=32, load1=0.5, mem_free_gib=30.0, build_busy="build-image.sh")
    assert s["verify"]["target"] == 1


def test_verify_never_eats_in_use_model_capacity():
    s = es.slot_targets(cores=16, ram_gib=32, load1=0.5, mem_free_gib=30.0, model_used=6)
    assert s["verify"]["target"] <= s["budget"] - 6
    s = es.slot_targets(cores=16, ram_gib=32, load1=0.5, mem_free_gib=30.0, model_used=8)
    assert s["verify"]["target"] == 0


def test_model_jobs_never_wait_on_verify_slots():
    # verify saturated the budget: model target still covers running model
    # jobs and is never preempted below them.
    s = es.slot_targets(cores=16, ram_gib=32, load1=0.5, mem_free_gib=30.0, model_used=3, verify_used=5)
    assert s["model"]["target"] >= 3
    s = es.slot_targets(cores=16, ram_gib=32, load1=0.5, mem_free_gib=30.0, model_used=8, verify_used=0)
    assert s["model"]["target"] == 8


def test_min_and_max_bound_verify():
    s = es.slot_targets(cores=16, ram_gib=32, load1=0.5, mem_free_gib=30.0, verify_max=3)
    assert s["verify"]["target"] == 3
    # the configured min is a floor WITHIN measured capacity: capacity 1,
    # min 2 -> 1 (min can never exceed headroom)
    s = es.slot_targets(cores=8, ram_gib=16, load1=1.0, mem_free_gib=7.0, verify_min=2)
    assert s["verify"]["target"] == 1
    # min raises a low max back up, but only within capacity
    s = es.slot_targets(cores=16, ram_gib=32, load1=1.0, mem_free_gib=28.0, verify_min=2, verify_max=1)
    assert s["verify"]["target"] == 2


def test_soft_build_cap_cannot_be_bypassed_by_verify_min():
    s = es.slot_targets(
        cores=16, ram_gib=32, load1=0.5, mem_free_gib=30.0, build_busy="build-image.sh", verify_min=3
    )
    assert s["verify"]["target"] == 1


def test_zero_headroom_stays_zero_with_verify_min():
    s = es.slot_targets(cores=16, ram_gib=32, load1=14.0, mem_free_gib=30.0, verify_min=3)
    assert s["verify"]["target"] == 0
    s = es.slot_targets(cores=16, ram_gib=32, load1=0.5, mem_free_gib=3.9, verify_min=3)
    assert s["verify"]["target"] == 0


def test_verify_target_never_exceeds_measured_capacity():
    # core room for exactly 1 slot; a large min must not invent headroom
    s = es.slot_targets(cores=16, ram_gib=32, load1=11.6, mem_free_gib=30.0, verify_min=5)
    assert s["verify"]["target"] == 1


def test_verify_target_never_exceeds_budget_ceiling():
    """Blocking review finding 1: verify_target must stay within the budget
    ceiling B - max(model_used, 1) and never bypass the soft build cap,
    regardless of how large VERIFY_MIN is configured."""
    # budget 8, model_used 0 -> ceiling 7; capacity 6 -> target 6 (min 50
    # raises up to floor=min(50,6,7)=6, but never beyond the budget ceiling)
    s = es.slot_targets(cores=16, ram_gib=32, load1=0.5, mem_free_gib=30.0, verify_min=50)
    assert s["verify"]["target"] == 6
    # model_used 6 -> ceiling 2; even with huge min, target is capped at 2
    s = es.slot_targets(cores=16, ram_gib=32, load1=0.5, mem_free_gib=30.0, model_used=6, verify_min=50)
    assert s["verify"]["target"] == 2
    # soft build cap is applied last: verify_min cannot bypass it
    s = es.slot_targets(
        cores=16, ram_gib=32, load1=0.5, mem_free_gib=30.0, build_busy="build-image.sh", verify_min=50
    )
    assert s["verify"]["target"] == 1
    # verify_max caps measured headroom (ceiling), not the configured floor
    s = es.slot_targets(cores=16, ram_gib=32, load1=0.5, mem_free_gib=30.0, verify_max=3, verify_min=1)
    assert s["verify"]["target"] == 3


def test_flag_defaults_off():
    assert es.elastic_enabled({}) is False
    assert es.elastic_enabled({"HIVE_ELASTIC_SLOTS": "0"}) is False
    assert es.elastic_enabled({"HIVE_ELASTIC_SLOTS": "1"}) is True


def test_headroom_admission_fails_closed_without_metadata():
    agent = {"capabilities": ["zeroclaw", es.VERIFY_HEADROOM_CAPABILITY]}
    assert es.agent_may_verify(agent) is False  # no heartbeat slots -> refused
    agent["slots"] = {"verify": {"used": 2, "target": 2}}
    assert es.agent_may_verify(agent) is False  # saturated -> refused
    agent["slots"] = {"verify": {"used": 1, "target": 4}}
    assert es.agent_may_verify(agent) is True
    assert es.agent_may_verify({"capabilities": ["zeroclaw"], "slots": agent["slots"]}) is False


def test_slots_from_metadata_accepts_json_and_dict():
    slots = {"verify": {"used": 0, "target": 2}}
    assert es.slots_from_metadata({"slots": slots}) == slots
    assert es.slots_from_metadata('{"slots": {"verify": {"used": 0, "target": 2}}}') == slots
    assert es.slots_from_metadata(None) is None
    assert es.slots_from_metadata("not json") is None
    assert es.slots_from_metadata({"load": {}}) is None


def test_latest_host_measurement_is_counted_once():
    metas = [
        {"slots": {"model": {"used": 1, "target": 4}, "verify": {"used": 2, "target": 6}}},
        {"slots": {"model": {"used": 0, "target": 4}, "verify": {"used": 1, "target": 6}}},
        {"load": {}},  # old worker: ignored
    ]
    totals = es.aggregate_host_slots(metas)
    assert totals == {
        "model": {"used": 1, "target": 4},
        "verify": {"used": 2, "target": 6},
        "workers": 2,
    }


# ── bus eligibility: dedicated semantics kept, headroom admitted ─────────────


def _verify_job():
    return {"id": "j1", "kind": "verify:build:zeroclaw", "required_capabilities": ["heavy-repo"]}


def _agent(caps, slots=None):
    agent = {
        "urn": "urn:hive:agent:hydra:zeroclaw:1",
        "host": "hydra",
        "kind": "zeroclaw",
        "runtime": "zeroclaw",
        "capabilities": caps,
        "cost_tier": "A",
        "eligible_aliases": sorted(el.agent_kind_aliases("zeroclaw", None)),
    }
    if slots is not None:
        agent["slots"] = slots
    return agent


SPARE = {"verify": {"used": 0, "target": 4}, "model": {"used": 0, "target": 4}}


def test_dedicated_still_refuses_plain_workers_with_flag_off(monkeypatch):
    monkeypatch.setenv(el.VERIFY_DEDICATED_ENV, "1")
    monkeypatch.delenv(es.ELASTIC_SLOTS_ENV, raising=False)
    ok, reason = el.job_agent_eligible(_verify_job(), _agent(["zeroclaw", "heavy-repo"]))
    assert not ok and el.VERIFY_ONLY_CAPABILITY in reason


def test_elastic_headroom_admits_verify_under_dedicated(monkeypatch):
    monkeypatch.setenv(el.VERIFY_DEDICATED_ENV, "1")
    monkeypatch.setenv(es.ELASTIC_SLOTS_ENV, "1")
    caps = ["zeroclaw", "heavy-repo", es.VERIFY_HEADROOM_CAPABILITY]
    ok, _ = el.job_agent_eligible(_verify_job(), _agent(caps, SPARE))
    assert ok
    # saturated heartbeat: refused even with the capability
    full = {"verify": {"used": 4, "target": 4}}
    ok, _ = el.job_agent_eligible(_verify_job(), _agent(caps, full))
    assert not ok
    # no metadata: fail closed
    ok, _ = el.job_agent_eligible(_verify_job(), _agent(caps))
    assert not ok


def test_verify_only_semantics_unchanged(monkeypatch):
    monkeypatch.setenv(el.VERIFY_DEDICATED_ENV, "1")
    monkeypatch.setenv(es.ELASTIC_SLOTS_ENV, "1")
    vo = _agent([el.VERIFY_ONLY_CAPABILITY, "heavy-repo"])
    ok, _ = el.job_agent_eligible(_verify_job(), vo)
    assert ok
    ok, reason = el.job_agent_eligible({"id": "j2", "kind": "build:zeroclaw"}, vo)
    assert not ok and "verify jobs only" in reason


# ── worker gate: the argos idle-verify fix + elastic admission ───────────────


@pytest.fixture
def egate(monkeypatch, worker, tmp_path):  # noqa: F811
    table = FakeProcTable()
    install_fake_proc(monkeypatch, worker, table)
    busy = tmp_path / "busy.d"
    busy.mkdir()
    monkeypatch.setattr(worker, "BUSY_DIR", str(busy))
    monkeypatch.setattr(worker, "LIGHT_DIR", str(tmp_path / "light.d"))
    monkeypatch.setattr(worker, "SLOT_DIR", str(tmp_path / "slots.d"))
    monkeypatch.setattr(worker, "DRAIN_FILE", str(tmp_path / "drain"))
    monkeypatch.setattr(worker, "BUSY_PROCS", ("build-image.sh",))
    monkeypatch.setattr(worker, "PIPELINE_PROCS", ())
    monkeypatch.setattr(worker, "_pipeline_uids", dict)
    monkeypatch.setattr(worker, "GATE_LIGHT_ENABLED", True)
    monkeypatch.setattr(worker, "GATE_LIGHT_LOAD_FRACTION", 0.6)
    monkeypatch.setattr(worker, "GATE_LIGHT_MIN_FREE_GIB", 4.0)
    monkeypatch.setattr(worker, "GATE_LIGHT_MAX", None)
    monkeypatch.setattr(worker, "WORKER_KIND", "zeroclaw")
    monkeypatch.setattr(worker, "ELASTIC_SLOTS_ENABLED", True)
    monkeypatch.setattr(worker, "ELASTIC_VERIFY_MIN", 1)
    monkeypatch.setattr(worker, "ELASTIC_VERIFY_MAX", None)
    monkeypatch.setattr(worker, "ELASTIC_LOAD_FRACTION", 0.85)
    monkeypatch.setattr(worker, "ELASTIC_CPU_PER_VERIFY", 2.0)
    monkeypatch.setattr(worker, "ELASTIC_RAM_PER_VERIFY_GIB", 2.0)
    monkeypatch.setattr(worker, "ELASTIC_RESERVE_GIB", 4.0)
    state = {"load": 1.0, "cores": 16, "mem": 28 * GIB, "total": 32 * GIB}
    monkeypatch.setattr(worker, "_read_load1", lambda: state["load"])
    monkeypatch.setattr(worker, "_cpu_count", lambda: state["cores"])
    monkeypatch.setattr(worker, "_read_mem_available", lambda: state["mem"])
    monkeypatch.setattr(worker, "_read_mem_total", lambda: state["total"])
    monkeypatch.setattr(worker, "disk_full", lambda *a, **kw: "")
    monkeypatch.setattr(worker, "zoder_route_hold", lambda now=None: None)
    ns = type("G", (), {})()
    ns.w, ns.table, ns.busy, ns.state, ns.tmp = worker, table, busy, state, tmp_path
    return ns


def _hold_route(g, monkeypatch):
    monkeypatch.setattr(
        g.w, "zoder_route_hold", lambda now=None: {"expires_at": 4102444800.0, "reason": "daemon unavailable"}
    )


def test_zoder_cooldown_starves_verify_on_old_behavior(egate, monkeypatch):
    """Flag OFF keeps the legacy gate: cooldown claims nothing (the bug)."""
    monkeypatch.setattr(egate.w, "ELASTIC_SLOTS_ENABLED", False)
    _hold_route(egate, monkeypatch)
    assert egate.w.claim_gate()["mode"] == "none"


def test_zoder_cooldown_drops_to_verify_mode_not_none(egate, monkeypatch):
    """THE ARGOS FIX: verify needs no daemon, so it keeps draining."""
    _hold_route(egate, monkeypatch)
    g = egate.w.claim_gate()
    assert g["mode"] == "verify"
    assert g["elastic_slots"]["verify"]["target"] > 0


def test_reviewer_gate_verify_mode_reason_reflects_admission(egate, monkeypatch):
    """reviewer_load_gate_apply must say verify was admitted, not keep the
    old light/none reason (blocking review finding: reason was left stale)."""
    import sys
    import types

    fake = types.ModuleType("hive.workers.reviewer_load_gate")
    fake.reviewer_hold = lambda: "reviewer engines saturated"
    monkeypatch.setitem(sys.modules, "hive.workers.reviewer_load_gate", fake)
    monkeypatch.setattr(egate.w, "light_running", lambda exclude_self=False: 2)
    monkeypatch.setattr(egate.w, "light_cap", lambda: 2)
    gate = {"mode": "all", "reason": "idle"}
    out = egate.w.reviewer_load_gate_apply(gate)
    assert out["mode"] == "verify"
    assert "elastic verify admitted" in out["reason"]
    assert "light running" not in out["reason"]


def test_hard_marker_still_blocks_verify(egate):
    (egate.busy / "kernel.hard").write_text("hard\n")
    g = egate.w.claim_gate()
    assert g["mode"] == "none"
    assert g["elastic_slots"]["verify"]["target"] == 0


def test_busy_host_admits_no_verify(egate):
    egate.state["load"] = 15.0
    g = egate.w.claim_gate()
    assert g["elastic_slots"]["verify"]["target"] == 0
    # model admission is unchanged (the build gate is about builds, not load);
    # the bus refuses verify for this worker because spare headroom is 0.
    assert g["mode"] == "all"
    assert es.spare_verify(g["elastic_slots"]) == 0


def test_model_saturation_bounds_verify(egate, monkeypatch):
    monkeypatch.setattr(egate.w, "_busy_marker_pid_alive", lambda pid: True)
    slots = egate.tmp / "slots.d"
    slots.mkdir(exist_ok=True)
    # 8 live model markers saturate the budget (B=8): verify target 0, and
    # light kinds hold no model slot, so they stay admitted (light mode).
    for i in range(8):
        (slots / str(90000 + i)).write_text(f"model\njob-{i}\n")
    g = egate.w.claim_gate()
    assert g["mode"] == "light" and "model slots full" in g["reason"]
    assert g["elastic_slots"]["verify"]["target"] == 0
    # 6 model markers: verify shrinks to the 2 remaining slots; model
    # admission stays open (model jobs never wait on verify slots).
    for i in range(6, 8):
        (slots / str(90000 + i)).unlink()
    g = egate.w.claim_gate()
    assert g["elastic_slots"]["verify"]["target"] == 2
    assert g["mode"] == "all"


def test_slot_accounting_separates_classes(egate, monkeypatch):
    monkeypatch.setattr(egate.w, "_busy_marker_pid_alive", lambda pid: pid == os.getpid())
    assert egate.w.acquire_slot("job-1", "verify") is True
    assert egate.w.slot_running() == {"model": 0, "verify": 1}
    assert egate.w.acquire_slot("job-1", "verify") is True  # idempotent relabel
    assert egate.w.slot_running() == {"model": 0, "verify": 1}
    egate.w.release_slot()
    assert egate.w.slot_running() == {"model": 0, "verify": 0}
    assert egate.w.acquire_slot("job-2", "gpu") is False  # unknown class refused


def test_acquire_verify_refused_at_target(egate, monkeypatch):
    monkeypatch.setattr(egate.w, "_busy_marker_pid_alive", lambda pid: True)
    monkeypatch.setattr(egate.w, "ELASTIC_VERIFY_MAX", 1)
    slots = egate.tmp / "slots.d"
    slots.mkdir(exist_ok=True)
    (slots / "91000").write_text("verify\nother-job\n")
    assert egate.w.acquire_slot("job-1", "verify") is False


def test_acquire_relabel_at_target_not_off_by_one(egate, monkeypatch):
    """The relabel after a claim counts only OTHER workers: with exactly one
    other live marker and target 2, our own marker must not make us look
    saturated (blocking review finding: off-by-one vs state used)."""
    monkeypatch.setattr(egate.w, "_busy_marker_pid_alive", lambda pid: True)
    monkeypatch.setattr(egate.w, "ELASTIC_VERIFY_MAX", 2)
    slots = egate.tmp / "slots.d"
    slots.mkdir(exist_ok=True)
    (slots / "91000").write_text("verify\nother-job\n")
    assert egate.w.acquire_slot("job-1", "verify") is True
    # state includes our marker (used=2 == target=2); the relabel compares
    # only the other worker (1 < 2) and succeeds.
    state = egate.w.elastic_slot_state()
    assert state["verify"]["used"] == 2 and state["verify"]["target"] == 2
    assert egate.w.acquire_slot("job-1", "verify") is True  # relabel
    assert egate.w.slot_running(exclude_self=True) == {"model": 0, "verify": 1}
    egate.w.release_slot()
    (slots / "91000").unlink()


def test_acquire_relabel_refused_when_others_saturate(egate, monkeypatch):
    """If another worker takes the last slot in the claim window, the relabel
    is refused and the job must be released, not run without a slot."""
    monkeypatch.setattr(egate.w, "_busy_marker_pid_alive", lambda pid: True)
    monkeypatch.setattr(egate.w, "ELASTIC_VERIFY_MAX", 1)
    slots = egate.tmp / "slots.d"
    slots.mkdir(exist_ok=True)
    assert egate.w.acquire_slot("claiming", "verify") is True
    (slots / "91001").write_text("verify\nother-job\n")
    try:
        assert egate.w.acquire_slot("job-1", "verify") is False
    finally:
        egate.w.release_slot()
        (slots / "91001").unlink()
    assert egate.w.slot_running() == {"model": 0, "verify": 0}


def test_heartbeat_metadata_carries_slot_counts(egate, monkeypatch):
    monkeypatch.setattr(egate.w, "_gate_facts", lambda: {})
    monkeypatch.setattr(egate.w, "reaper_heartbeat_fields", lambda: {})
    monkeypatch.setattr(egate.w, "accelerators", lambda: [])
    meta = egate.w.heartbeat_metadata()
    assert meta["slots"]["budget"] == 8
    assert meta["slots"]["verify"]["target"] == 6
    assert set(meta["slots"]["model"]) == {"used", "target"}
    monkeypatch.setattr(egate.w, "ELASTIC_SLOTS_ENABLED", False)
    assert "slots" not in egate.w.heartbeat_metadata()


class FakeBus:
    def __init__(self, jobs, refuse=()):
        self.jobs = jobs
        self.refuse = set(refuse)
        self.claims = []

    def __call__(self, method, path, body=None, timeout=15):
        if method == "GET" and path.startswith("/v1/jobs?"):
            return 200, {"jobs": self.jobs}
        if method == "POST" and "/claim?by=" in path:
            job_id = path.split("/")[3]
            self.claims.append(job_id)
            if job_id in self.refuse:
                return 403, {"detail": "not eligible"}
            return 200, {"claimed": True, "ts": 123.0}
        raise AssertionError(f"unexpected {method} {path}")


def _job(i, kind, prio=5, started=1.0, **kw):
    return {
        "id": f"0000000{i}-0000-0000-0000-000000000000",
        "kind": kind,
        "priority": prio,
        "started_at": started,
        "status": "queued",
        **kw,
    }


def test_verify_claim_takes_only_verify_into_a_verify_slot(egate, monkeypatch):
    monkeypatch.setattr(egate.w, "_urn", "urn:hive:agent:argos:zeroclaw:1")
    monkeypatch.setattr(egate.w, "_busy_marker_pid_alive", lambda pid: pid == os.getpid())
    bus = FakeBus(
        [
            _job(1, "build:zeroclaw", prio=9),
            _job(2, "review:build:zeroclaw", prio=9),
            _job(3, "verify:build:zeroclaw", prio=5, repo="zeroclaw"),
            _job(4, "verify:build:zeroclaw", prio=7, repo="zeroclaw"),
        ]
    )
    monkeypatch.setattr(egate.w, "_http", bus)
    job = egate.w.claim_verify_job()
    assert job["id"].startswith("00000004")  # highest-priority verify
    assert bus.claims == [job["id"]]
    assert egate.w.slot_running() == {"model": 0, "verify": 1}
    egate.w.release_slot()


def test_verify_claim_frees_slot_when_nothing_claimable(egate, monkeypatch):
    monkeypatch.setattr(egate.w, "_urn", "urn:hive:agent:argos:zeroclaw:1")
    monkeypatch.setattr(egate.w, "_busy_marker_pid_alive", lambda pid: pid == os.getpid())
    bus = FakeBus([_job(1, "build:zeroclaw", prio=9)])
    monkeypatch.setattr(egate.w, "_http", bus)
    assert egate.w.claim_verify_job() is None
    assert bus.claims == []
    assert egate.w.slot_running() == {"model": 0, "verify": 0}


def test_verify_claim_relabel_saturation_releases_marker(egate, monkeypatch):
    """Target saturated DURING the claim window: the relabel is refused, the
    job goes back without a retry burn, and no 'claiming' marker leaks."""
    monkeypatch.setattr(egate.w, "_urn", "urn:hive:agent:argos:zeroclaw:1")
    monkeypatch.setattr(egate.w, "_busy_marker_pid_alive", lambda pid: True)
    monkeypatch.setattr(egate.w, "ELASTIC_VERIFY_MAX", 2)
    slots = egate.tmp / "slots.d"
    slots.mkdir(exist_ok=True)
    (slots / "91000").write_text("verify\nother-1\n")
    released = []
    monkeypatch.setattr(
        egate.w, "release_without_retry", lambda job_id, result, reason: released.append((job_id, reason)) or True
    )

    class SaturatingBus(FakeBus):
        def __call__(self, method, path, body=None, timeout=15):
            if method == "POST" and "/claim?by=" in path:
                # another worker fills the last verify slot mid-claim
                (slots / "91001").write_text("verify\nother-2\n")
            return super().__call__(method, path, body, timeout)

    job = _job(1, "verify:build:zeroclaw", prio=5, repo="zeroclaw")
    monkeypatch.setattr(egate.w, "_http", SaturatingBus([job]))
    assert egate.w.claim_verify_job() is None
    assert released == [(job["id"], "elastic_slots_full")]
    assert not (slots / str(os.getpid())).exists()  # no leaked claiming marker
    assert egate.w.slot_running() == {"model": 0, "verify": 2}  # only the others


def test_claim_gate_shape_legacy_and_elastic(egate, monkeypatch):
    legacy = {"mode", "build_busy", "light_admitted", "load", "reason"}
    monkeypatch.setattr(egate.w, "ELASTIC_SLOTS_ENABLED", False)
    g = egate.w.claim_gate()
    assert set(g) == legacy  # flag OFF: byte-for-byte the old shape
    assert g["mode"] == "all" and isinstance(g["reason"], str)
    monkeypatch.setattr(egate.w, "ELASTIC_SLOTS_ENABLED", True)
    g = egate.w.claim_gate()
    assert legacy <= set(g) and "elastic_slots" in g
    assert g["mode"] in ("all", "light", "verify", "none")
    assert set(g["elastic_slots"]) == {"budget", "model", "verify", "reason"}


def test_loop_in_verify_mode_claims_verify_not_next(egate, monkeypatch):
    """End to end: zoder cooldown + elastic flag -> the loop drains verify."""
    from test_worker_gate_load_20261107 import _run_loop

    _hold_route(egate, monkeypatch)
    jobs = [_job(1, "build:zeroclaw", prio=9), _job(2, "verify:build:zeroclaw", prio=1, repo="zeroclaw")]
    events = _run_loop(egate, monkeypatch, jobs=jobs, mode_source=lambda: None)
    assert ("job", "00000002", 0) in events or any(
        isinstance(e, tuple) and e[1] == "00000002" for e in events
    )
    assert not any(isinstance(e, tuple) and e[1] == "00000001" for e in events)
    assert "next" not in events
    assert egate.w.slot_running() == {"model": 0, "verify": 0}


# --- run_job slot refusal (review of 9f574dd, 2026-11-24) -------------------------------------------------------


def test_run_job_refusal_clears_per_job_state_and_backs_off(egate, monkeypatch):
    """A refused slot used to return before the try/finally: _current_job_id stayed set, so the heartbeat kept renewing a
    queued job nobody ran, and there was no backoff, so the loop re-claimed the same job in a tight spin."""
    w = egate.w
    released, ran, failed = [], [], []
    monkeypatch.setattr(w, "acquire_slot", lambda job_id, cls: False)
    monkeypatch.setattr(w, "release_without_retry", lambda job_id, result, reason: released.append((job_id, reason)) or True)
    monkeypatch.setattr(w, "_run_job_inner", lambda job: ran.append(job))
    monkeypatch.setattr(w._placement_backoff, "fail", lambda *a, **k: failed.append(a))
    w.run_job({"id": "job-refused", "kind": "build:zeroclaw"})
    assert released == [("job-refused", "elastic_slots_full")]
    assert not ran, "a refused job must never run"
    assert w._current_job_id is None
    assert w._execution is None
    assert getattr(w._execution_local, "execution", None) is None
    assert w._job_budget is None
    assert failed, "the host is backed off so the loop does not spin on the same job"


def test_run_job_contains_no_loop_control_statements(egate):
    """Regression pin for a review finding (2026-11-24): `continue`/`break` are illegal inside run_job (it is not a
    loop) and would raise SyntaxError at import; a stray loop-control edit here also risks bypassing the per-job
    finally that clears _current_job_id, execution and budget."""
    import ast
    import inspect

    tree = ast.parse(inspect.getsource(egate.w.run_job))
    bad = [n for n in ast.walk(tree) if isinstance(n, (ast.Continue, ast.Break))]
    assert not bad, "run_job must not contain continue/break: it is a per-job function, not the main loop"


def test_light_jobs_take_no_elastic_slot_and_verify_takes_a_verify_slot(egate, monkeypatch):
    w = egate.w
    classes = []
    monkeypatch.setattr(w, "acquire_slot", lambda job_id, cls: classes.append(cls) or True)
    monkeypatch.setattr(w, "release_slot", lambda: None)
    monkeypatch.setattr(w, "_run_job_inner", lambda job: None)
    monkeypatch.setattr(w, "_check_claim", lambda: None)
    monkeypatch.setattr(w, "job_weight", lambda job: ("light", "test"))
    w.run_job({"id": "light-1", "kind": "doc:zeroclaw"})
    assert classes == [], "a light job is governed by the light-slot cap, not a model slot"
    monkeypatch.setattr(w, "job_weight", lambda job: ("heavy", "test"))
    w.run_job({"id": "heavy-1", "kind": "build:zeroclaw"})
    w.run_job({"id": "verify-1", "kind": "verify:build:zeroclaw"})
    assert classes == ["model", "verify"]


def test_worker_and_bus_agree_on_what_a_verify_kind_is(egate):
    w = egate.w
    cases = (("verify:build:zeroclaw", True), ("verify", True), ("verify_x", True), ("Verify:Foo", True),
             ("build:verify", False), ("review:build:zeroclaw", False), ("", False), (None, False))
    for kind, expected in cases:
        assert w._is_verify_kind(kind) is expected
        assert es.is_verify_kind(kind) is expected
        # every layer delegates to the single shared definition: the worker
        # alias, the bus eligibility gate and the provider-slot exclusion.
        from hive.persistence.sqlite import _verify_takes_no_provider_slot
        import hive.bus.domain.eligibility as _el
        import inspect as _inspect
        assert "is_verify_kind" in _inspect.getsource(w._is_verify_kind), "worker must delegate, not re-implement"
        assert "is_verify_kind" in _inspect.getsource(_el.job_agent_eligible), "bus must delegate, not re-implement"
        assert "is_verify_kind" in _inspect.getsource(_verify_takes_no_provider_slot), "claim path must delegate"


def test_full_model_slots_keep_light_claims_open(egate, monkeypatch):
    """Light kinds hold no model slot, so a full model class must admit them (light mode), not stop claiming."""
    w = egate.w
    full = {
        "budget": 4,
        "model": {"used": 4, "target": 4},
        "verify": {"used": 0, "target": 2},
        "reason": "",
    }
    monkeypatch.setattr(w, "elastic_slot_state", lambda now=None: full)
    monkeypatch.setattr(w, "_claim_gate_base", lambda now=None: {"mode": "all", "reason": "idle", "light_admitted": False})
    monkeypatch.setattr(w, "light_running", lambda exclude_self=False: 0)
    monkeypatch.setattr(w, "light_cap", lambda: 2)
    assert w.claim_gate()["mode"] == "light"
    monkeypatch.setattr(w, "light_running", lambda exclude_self=False: 2)
    assert w.claim_gate()["mode"] == "verify"
    full["verify"]["target"] = 0
    assert w.claim_gate()["mode"] == "none"
