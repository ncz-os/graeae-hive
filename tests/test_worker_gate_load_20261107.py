"""Load-aware build gate (2026-11-07, lifecycle review item #7).

The build/pipeline gate used to be binary: while a build orchestrator or a
pipeline ran, the worker claimed nothing, so HYDRA 0/8, ULTRA 0/5 and MINOS
2/4 slots sat idle for hours while review and verify jobs queued. A build or
pipeline now still blocks HEAVY kinds, but LIGHT kinds (review:*, triage,
report, verify without a suite) are admitted while the host has headroom.

Hermetic: the process table, /proc readers, load, RAM, CPU count and the clock
are all injected, so nothing here depends on what the test host is doing.
"""

import os
import time

import pytest
from test_worker_build_busy import FakeProcTable, install_fake_proc, worker  # noqa: F401

GIB = 1024**3


@pytest.fixture
def gate(monkeypatch, worker, tmp_path):  # noqa: F811
    table = FakeProcTable()
    install_fake_proc(monkeypatch, worker, table)
    busy = tmp_path / "busy.d"
    busy.mkdir()
    light = tmp_path / "light.d"
    monkeypatch.setattr(worker, "BUSY_DIR", str(busy))
    monkeypatch.setattr(worker, "LIGHT_DIR", str(light))
    monkeypatch.setattr(worker, "DRAIN_FILE", str(tmp_path / "drain"))
    monkeypatch.setattr(worker, "BUSY_PROCS", ("build-image.sh",))
    monkeypatch.setattr(worker, "PIPELINE_PROCS", ())
    monkeypatch.setattr(worker, "_pipeline_uids", dict)
    monkeypatch.setattr(worker, "GATE_LIGHT_ENABLED", True)
    monkeypatch.setattr(worker, "GATE_LIGHT_LOAD_FRACTION", 0.6)
    monkeypatch.setattr(worker, "GATE_LIGHT_MIN_FREE_GIB", 4.0)
    monkeypatch.setattr(worker, "GATE_LIGHT_MAX", None)
    state = {"load": 1.0, "cores": 16, "mem": 32 * GIB, "slots": 8}
    monkeypatch.setattr(worker, "_read_load1", lambda: state["load"])
    monkeypatch.setattr(worker, "_cpu_count", lambda: state["cores"])
    monkeypatch.setattr(worker, "_read_mem_available", lambda: state["mem"])
    monkeypatch.setattr(worker, "worker_slots", lambda: state["slots"])
    ns = type("Gate", (), {})()
    ns.w, ns.table, ns.busy, ns.light, ns.state, ns.tmp = (
        worker,
        table,
        busy,
        light,
        state,
        tmp_path,
    )
    return ns


def start_build(g):
    g.table.add(7001, ["bash", "build-image.sh", "--arch", "amd64"])


# ── job weight: kind + required_capabilities, unknown fails closed ───────────


@pytest.mark.parametrize(
    "job, weight",
    [
        ({"kind": "review:build:zeroclaw", "repo": "mnemos"}, "light"),
        ({"kind": "triage"}, "light"),
        ({"kind": "triage:queue"}, "light"),
        ({"kind": "report"}, "light"),
        ({"kind": "report:weekly"}, "light"),
        ({"kind": "verify:build:zeroclaw", "repo": "no-such-repo"}, "light"),
        ({"kind": "verify:build:zeroclaw", "repo": "mnemos"}, "heavy"),
        ({"kind": "verify:build:zeroclaw", "repo": "zoder"}, "heavy"),
        ({"kind": "verify:build:zeroclaw", "project": "graeae-hive"}, "heavy"),
        ({"kind": "build:zeroclaw", "repo": "mnemos"}, "heavy"),
        ({"kind": "build:codex"}, "heavy"),
        (
            {
                "kind": "review:build:zeroclaw",
                "required_capabilities": ["linux-compile"],
            },
            "heavy",
        ),
        (
            {"kind": "review:build:zeroclaw", "required_capabilities": ["pool:full"]},
            "heavy",
        ),
        ({"kind": "review:pool:full"}, "heavy"),
        ({"kind": "audit:something"}, "heavy"),
        ({"kind": "reviewer-x"}, "heavy"),
        ({"kind": "review"}, "heavy"),
        ({"kind": ""}, "heavy"),
        ({}, "heavy"),
        ({"kind": None}, "heavy"),
    ],
)
def test_job_weight_mapping(gate, job, weight):
    assert gate.w.job_weight(job)[0] == weight


def test_light_verify_repo_override(gate, monkeypatch):
    monkeypatch.setattr(gate.w, "GATE_LIGHT_VERIFY_REPOS", frozenset({"mnemos"}))
    assert gate.w.job_weight({"kind": "verify:build:zeroclaw", "repo": "mnemos"})[0] == "light"
    assert gate.w.job_weight({"kind": "verify:build:zeroclaw", "repo": "zoder"})[0] == "heavy"


# ── gate matrix ──────────────────────────────────────────────────────────────


def test_idle_host_claims_everything(gate):
    g = gate.w.claim_gate()
    assert g["mode"] == "all" and g["build_busy"] == "" and g["light_admitted"] is False


def test_build_with_headroom_admits_light_only(gate):
    start_build(gate)
    g = gate.w.claim_gate()
    assert g["mode"] == "light"
    assert g["light_admitted"] is True
    assert "build-image.sh" in g["build_busy"]
    assert g["load"]["load1"] == 1.0 and g["load"]["cores"] == 16


def test_pipeline_with_headroom_admits_light_only(gate, monkeypatch):
    monkeypatch.setattr(gate.w, "PIPELINE_PROCS", ("reprepro",))
    gate.table.add(7002, ["reprepro", "includedeb"])
    assert gate.w.claim_gate()["mode"] == "light"


def test_soft_marker_admits_light(gate):
    (gate.busy / "image").write_text("marker without pid\n")
    assert gate.w.claim_gate()["mode"] == "light"


@pytest.mark.parametrize("load, mode", [(9.5, "light"), (9.6, "none"), (12.0, "none")])
def test_load_threshold_is_point_six_of_cores(gate, load, mode):
    start_build(gate)
    gate.state["load"] = load
    g = gate.w.claim_gate()
    assert g["mode"] == mode
    if mode == "none":
        assert "load" in g["reason"]


@pytest.mark.parametrize("gib, mode", [(4.0, "light"), (3.9, "none"), (0.5, "none")])
def test_free_ram_floor_is_four_gib(gate, gib, mode):
    start_build(gate)
    gate.state["mem"] = int(gib * GIB)
    g = gate.w.claim_gate()
    assert g["mode"] == mode
    if mode == "none":
        assert "RAM" in g["reason"]


def test_unreadable_load_or_ram_fails_closed(gate, monkeypatch):
    start_build(gate)

    def boom():
        raise OSError("no /proc")

    monkeypatch.setattr(gate.w, "_read_load1", boom)
    assert gate.w.claim_gate()["mode"] == "none"
    monkeypatch.setattr(gate.w, "_read_load1", lambda: 1.0)
    monkeypatch.setattr(gate.w, "_read_mem_available", boom)
    assert gate.w.claim_gate()["mode"] == "none"


def test_unreadable_load_does_not_block_an_idle_host(gate, monkeypatch):
    def boom():
        raise OSError("no /proc")

    monkeypatch.setattr(gate.w, "_read_load1", boom)
    assert gate.w.claim_gate()["mode"] == "all"


def test_drain_blocks_everything(gate):
    (gate.tmp / "drain").write_text("drained\n")
    assert gate.w.claim_gate()["mode"] == "none"
    start_build(gate)
    g = gate.w.claim_gate()
    assert g["mode"] == "none" and "drain" in g["reason"]


@pytest.mark.parametrize(
    "name, body",
    [
        ("kernel.hard", "build\n"),
        ("kernel", "hard\n"),
        ("kernel", f"{os.getpid()}\nhard\n"),
    ],
)
def test_hard_marker_blocks_everything(gate, name, body):
    (gate.busy / name).write_text(body)
    g = gate.w.claim_gate()
    assert g["mode"] == "none" and "hard" in g["reason"]
    assert g["build_busy"]


def test_hard_marker_not_masked_by_an_earlier_soft_marker(gate):
    (gate.busy / "a-soft").write_text("soft\n")
    (gate.busy / "z.hard").write_text("x\n")
    assert gate.w.claim_gate()["mode"] == "none"


def test_dead_pid_hard_marker_is_stale(gate):
    (gate.busy / "old.hard").write_text("999999999\n")
    assert gate.w.claim_gate()["mode"] == "all"


def test_pidless_hard_marker_expires_with_the_ttl(gate):
    (gate.busy / "old.hard").write_text("hard\n")
    later = time.time() + gate.w.BUSY_MARKER_TTL + 5
    assert gate.w.claim_gate(now=later)["mode"] == "all"


def test_kill_switch_restores_the_binary_gate(gate, monkeypatch):
    start_build(gate)
    monkeypatch.setattr(gate.w, "GATE_LIGHT_ENABLED", False)
    g = gate.w.claim_gate()
    assert g["mode"] == "none" and "HIVE_WORKER_GATE_LIGHT=0" in g["reason"]
    gate.table.procs.clear()
    assert gate.w.claim_gate()["mode"] == "all"


def test_build_busy_string_is_unchanged(gate):
    assert gate.w.build_busy() == ""
    start_build(gate)
    assert gate.w.build_busy().startswith("process build-image.sh (pid 7001)")
    (gate.busy / "k.hard").write_text("x\n")
    assert "k.hard" in gate.w.build_busy()


# ── light slot accounting across worker processes ───────────────────────────


def test_light_cap_defaults_to_min_four_and_slots(gate, monkeypatch):
    gate.state["slots"] = 8
    assert gate.w.light_cap() == 4
    gate.state["slots"] = 2
    assert gate.w.light_cap() == 2
    gate.state["slots"] = 0
    assert gate.w.light_cap() == 1
    monkeypatch.setattr(gate.w, "GATE_LIGHT_MAX", 6)
    assert gate.w.light_cap() == 6


def _hold(g, pid):
    g.light.mkdir(exist_ok=True)
    (g.light / str(pid)).write_text("job\n")


def test_light_jobs_running_at_cap_block_more(gate, monkeypatch):
    start_build(gate)
    gate.state["slots"] = 2
    live = {111, 222}
    monkeypatch.setattr(gate.w, "_busy_marker_pid_alive", lambda pid: pid in live or pid == os.getpid())
    _hold(gate, 111)
    assert gate.w.claim_gate()["mode"] == "light"
    _hold(gate, 222)
    g = gate.w.claim_gate()
    assert g["mode"] == "none" and "light" in g["reason"]
    live.discard(222)  # that worker died: its slot is stale
    assert gate.w.claim_gate()["mode"] == "light"


def test_acquire_and_release_light_slot(gate, monkeypatch):
    gate.state["slots"] = 1
    monkeypatch.setattr(gate.w, "_busy_marker_pid_alive", lambda pid: pid == os.getpid())
    assert gate.w.acquire_light_slot("job-1") is True
    assert gate.w.light_running() == 1
    assert gate.w.acquire_light_slot("job-2") is True  # same process, same slot
    gate.w.release_light_slot()
    assert gate.w.light_running() == 0


def test_acquire_refused_at_cap(gate, monkeypatch):
    gate.state["slots"] = 1
    monkeypatch.setattr(gate.w, "_busy_marker_pid_alive", lambda pid: True)
    _hold(gate, 333)
    assert gate.w.acquire_light_slot("job-1") is False


# ── targeted light claim ─────────────────────────────────────────────────────


class FakeBus:
    def __init__(self, jobs, refuse=()):
        self.jobs = jobs
        self.refuse = set(refuse)
        self.claims = []

    def __call__(self, method, path, body=None, timeout=15):
        if method == "GET" and path.startswith("/v1/jobs?"):
            assert "status=queued" in path
            return 200, {"jobs": self.jobs}
        if method == "POST" and "/claim?by=" in path:
            job_id = path.split("/")[3]
            self.claims.append(job_id)
            if job_id in self.refuse:
                return 403, {"detail": "not eligible"}
            return 200, {
                "claimed": True,
                "ts": 123.0,
                "claimed_model": "m",
                "claimed_runtime": "r",
                "claimed_provider": "p",
                "claimed_cost_tier": "C",
            }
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


def test_light_claim_skips_heavy_and_takes_highest_priority_light(gate, monkeypatch):
    monkeypatch.setattr(gate.w, "_urn", "urn:hive:agent:hydra:zeroclaw:1")
    monkeypatch.setattr(gate.w, "_busy_marker_pid_alive", lambda pid: pid == os.getpid())
    bus = FakeBus(
        [
            _job(1, "build:zeroclaw", prio=9),
            _job(2, "verify:build:zeroclaw", prio=9, repo="mnemos"),
            _job(3, "review:build:zeroclaw", prio=3),
            _job(4, "review:build:zeroclaw", prio=7, started=5.0),
            _job(5, "review:build:zeroclaw", prio=7, started=2.0),
        ]
    )
    monkeypatch.setattr(gate.w, "_http", bus)
    job = gate.w.claim_light_job()
    assert job["id"].startswith("00000005")
    assert bus.claims == [job["id"]]
    assert job["status"] == "claimed" and job["claimed_by"] == "urn:hive:agent:hydra:zeroclaw:1"
    assert job["claimed_resources"]["model"] == "m"
    assert gate.w.light_running() == 1
    gate.w.release_light_slot()


def test_light_claim_falls_through_refusals_and_frees_slot_when_nothing_claimed(gate, monkeypatch):
    monkeypatch.setattr(gate.w, "_urn", "urn:hive:agent:hydra:zeroclaw:1")
    monkeypatch.setattr(gate.w, "_busy_marker_pid_alive", lambda pid: pid == os.getpid())
    a, b = _job(1, "review:build:zeroclaw", prio=9), _job(2, "triage", prio=1)
    bus = FakeBus([a, b], refuse={a["id"], b["id"]})
    monkeypatch.setattr(gate.w, "_http", bus)
    assert gate.w.claim_light_job() is None
    assert bus.claims == [a["id"], b["id"]]
    assert gate.w.light_running() == 0


def test_light_claim_skips_jobs_pinned_to_other_hosts(gate, monkeypatch):
    monkeypatch.setattr(gate.w, "_urn", "urn:hive:agent:hydra:zeroclaw:1")
    monkeypatch.setattr(gate.w, "AGENT_HOST", "hydra")
    monkeypatch.setattr(gate.w, "_busy_marker_pid_alive", lambda pid: pid == os.getpid())
    bus = FakeBus(
        [
            _job(1, "review:x", prio=9, eligible_hosts=["ultra"]),
            _job(2, "review:x", prio=1, eligible_hosts=["HYDRA"]),
        ]
    )
    monkeypatch.setattr(gate.w, "_http", bus)
    job = gate.w.claim_light_job()
    assert job["id"].startswith("00000002") and len(bus.claims) == 1
    gate.w.release_light_slot()


def test_light_claim_does_nothing_without_a_slot(gate, monkeypatch):
    monkeypatch.setattr(gate.w, "_urn", "urn:hive:agent:hydra:zeroclaw:1")
    monkeypatch.setattr(gate.w, "light_cap", lambda: 0)
    calls = []
    monkeypatch.setattr(gate.w, "_http", lambda *a, **k: calls.append(a) or (200, {"jobs": []}))
    assert gate.w.claim_light_job() is None
    assert calls == []


def test_light_claim_bus_unreachable_frees_slot(gate, monkeypatch):
    monkeypatch.setattr(gate.w, "_urn", "urn:hive:agent:hydra:zeroclaw:1")
    monkeypatch.setattr(gate.w, "_busy_marker_pid_alive", lambda pid: pid == os.getpid())
    monkeypatch.setattr(gate.w, "_http", lambda *a, **k: (0, None))
    assert gate.w.claim_light_job() is None
    assert gate.w.light_running() == 0


# ── heartbeat ────────────────────────────────────────────────────────────────


def test_heartbeat_fields_backward_compatible(gate):
    hb = gate.w.gate_heartbeat_fields()
    assert hb["build_busy"] == "" and hb["light_admitted"] is False
    assert set(hb) >= {
        "build_busy",
        "light_admitted",
        "load",
        "gate_reason",
        "light_running",
    }
    start_build(gate)
    hb = gate.w.gate_heartbeat_fields()
    assert isinstance(hb["build_busy"], str) and hb["build_busy"]
    assert hb["light_admitted"] is True
    assert hb["load"]["mem_free_gib"] == 32.0


# ── main loop: light mode claims by id, never /v1/jobs/next, never reaps ─────


def _run_loop(g, monkeypatch, *, jobs, mode_source):
    w = g.w
    events = []
    monkeypatch.setattr(w, "WORKER_KIND", "zeroclaw")
    monkeypatch.setattr(w, "HIVE_URL", "http://bus.invalid")
    monkeypatch.setattr(w, "POLL_INTERVAL", 0)
    monkeypatch.setattr(w, "_urn", "urn:hive:agent:hydra:zeroclaw:1")
    monkeypatch.setattr(w, "register", lambda: None)
    monkeypatch.setattr(w, "heartbeat_loop", lambda: None)
    monkeypatch.setattr(w, "restart_after_source_update", lambda: None)
    monkeypatch.setattr(w, "sweep_workspace_cleanup", lambda *a, **kw: 0)
    monkeypatch.setattr(w, "post_job_cleanup", lambda *a, **kw: events.append("cleanup"))
    # raising=False: the same file runs on the worker line and on integrate,
    # which lacks the drain directive, the proactive reaper and has an engine gate.
    monkeypatch.setattr(w, "honor_drain_directive", lambda: False, raising=False)
    monkeypatch.setattr(w, "engine_hold", lambda: "", raising=False)
    monkeypatch.setattr(w, "disk_gate", lambda *a, **kw: "")
    monkeypatch.setattr(w, "argonas_auth_ok", lambda: True)
    monkeypatch.setattr(w, "proactive_reap", lambda now=None: events.append("reap"), raising=False)
    monkeypatch.setattr(w, "_busy_marker_pid_alive", lambda pid: pid == os.getpid())
    bus = FakeBus(jobs)
    ticks = {"n": 0}

    def http(method, path, body=None, timeout=15):
        ticks["n"] += 1
        if ticks["n"] >= 6:
            w._running = False
        if "/v1/jobs/next" in path:
            events.append("next")
            return 204, None
        return bus(method, path, body, timeout)

    def run_job(job):
        events.append(("job", job["id"][:8], w.light_running()))
        bus.jobs = [j for j in bus.jobs if j["id"] != job["id"]]

    monkeypatch.setattr(w, "_http", http)
    monkeypatch.setattr(w, "run_job", run_job)
    real_sleep = w.time.sleep

    def sleep(s):
        ticks["n"] += 1
        if ticks["n"] >= 6:
            w._running = False
        real_sleep(0)

    monkeypatch.setattr(w.time, "sleep", sleep)
    mode_source()
    w._running = True
    w.main()
    return events


def test_loop_in_light_mode_runs_only_light_jobs(gate, monkeypatch):
    jobs = [_job(1, "build:zeroclaw", prio=9), _job(2, "review:build:zeroclaw", prio=1)]
    events = _run_loop(gate, monkeypatch, jobs=jobs, mode_source=lambda: start_build(gate))
    assert ("job", "00000002", 1) in events
    assert not any(e[1] == "00000001" for e in events if isinstance(e, tuple))
    assert "next" not in events and "reap" not in events
    assert gate.w.light_running() == 0  # slot released after the job


def test_loop_with_kill_switch_claims_nothing_while_busy(gate, monkeypatch):
    monkeypatch.setattr(gate.w, "GATE_LIGHT_ENABLED", False)
    jobs = [_job(2, "review:build:zeroclaw", prio=1)]
    events = _run_loop(gate, monkeypatch, jobs=jobs, mode_source=lambda: start_build(gate))
    assert not any(isinstance(e, tuple) for e in events) and "next" not in events


def test_loop_idle_host_uses_the_normal_claim(gate, monkeypatch):
    events = _run_loop(gate, monkeypatch, jobs=[], mode_source=lambda: None)
    assert "next" in events
    if hasattr(gate.w, "_proactive_reap_tick"):
        assert "reap" in events
