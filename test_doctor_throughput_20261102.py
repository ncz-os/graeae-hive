"""Doctor throughput (operator 2026-11-02: "How can we continue to improve doctor efficiency, multithreaded?").

Measured on the live doctor: sweeps take 4-7 s every ~68 s, so the sweep loop
is not the limit. These are:

A. reviewer capacity -- the doctor's strong list now equals the merge-pass
   quorum's (MiniMax via its quota guard and on the Flash tier, Nemotron Ultra
   and GLM on EIH as last-resort routes with measured health);
B. a review DISPATCHER -- the sweep only enqueues, slots are filled as they
   free, a finished verdict is recorded at once with the compare-and-set;
C. one board snapshot per cycle, and parallel mirror fetches;
D. an adaptive tick;
E. a lead-time KPI on the stats line.

Reviewers are fake HTTP servers on loopback, the bus is an in-memory fake with
a real compare-and-set, clocks are injected.
"""

from __future__ import annotations

import json
import sys
import threading
import time
import urllib.request
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

import pytest

import test_doctor_owned_review_20261102 as base
from hive import review_queue as rq
from hive.workers import board_snapshot as bs
from hive.workers import doctor_closure as dc
from hive.workers import doctor_head_match as hm
from hive.workers import doctor_remediation as dr
from hive.workers import doctor_review as rv
from hive.workers import route_health as rh
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

NOW = base.NOW
PARENT = base.PARENT
Clock = base.Clock
honest = base.honest
route = base.route
work_row = base.work_row
mark_probed = base.mark_probed
Bus = base.Bus
CONTRACT = Path(__file__).parent / "tests" / "fixtures" / "merge_pass_contract"

table_only = base.table_only
state = base.state
fleet = base.fleet
mirror = base.mirror


def rid_row(n: int) -> str:
    return f"01a19960-5829-7000-8000-{n:012d}"


def quota_urlopen(pct: float | None, *, fail: bool = False):
    """``urlopen`` that answers MiniMax's ``/coding_plan/remains`` and passes everything else on."""

    class R:
        def __init__(self, body):
            self.body = body

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return None

        def read(self, n=-1):
            return json.dumps(self.body).encode()

    asked = []

    def opener(req, timeout=None):
        url = getattr(req, "full_url", str(req))
        if url.endswith("/coding_plan/remains"):
            asked.append(url)
            if fail:
                raise OSError("down")
            return R(
                {
                    "model_remains": [
                        {
                            "current_interval_remaining_percent": pct,
                            "end_time": (NOW + 3600) * 1000,
                            "current_weekly_remaining_percent": 80,
                            "weekly_end_time": (NOW + 86400) * 1000,
                        }
                    ]
                }
            )
        return urllib.request.urlopen(req, timeout=timeout)

    opener.asked = asked
    return opener


def doer_for(state, fleet, routes, git_dir, **kw):
    return base.reviewer(state, fleet, routes, git_dir, **kw)


class Hold:
    """An executor whose tasks are released by the test (a review still running)."""

    def __init__(self):
        self.tasks = []

    def submit(self, fn, *a, **k):
        fut = Future()
        self.tasks.append((fn, a, k, fut))
        return fut

    def release(self, index=0):
        fn, a, k, fut = self.tasks.pop(index)
        fut.set_result(fn(*a, **k))


# ── A. the strong list is the merge-pass quorum's ──────────────────────────


QUORUM_PROBES = [
    "muse-spark-1.3",
    "muse-spark-1.3-contributor",
    "deepseek-flash",
    "MiniMax-M3",
    "MiniMax-M3.1-Flash",
    "MiniMax-M3.1-Flash-Preview",
    "nvidia/nemotron-3-ultra-550b-a55b",
    "nemotron35",
    "z-ai/glm-5.3",
    "cerberus-reviewer",
    "gpt-oss-20b",
    "qwen38",
    "gemma4-31b",
    "mimo-v2.6-flash",
    # fleet-ops 9eab45e/fc48bb4 (2026-11-02): GLM spellings, Claude and xAI
    "zai-org/glm-5.3-flash",
    "grok-4.7",
    "xai/grok-build-0.1",
    "claude-sonnet-5-5",
]

#: The zc-doctor container's review routes as its fleet config builds them
#: (read 2026-11-02, names only) and the key NAMES the container holds.
LIVE_ROUTES = [
    ("cerberus-reviewer", "cerberus-reviewer", "openai", None),
    ("tydeus-reviewer", "tydeus-reviewer", "google", None),
    ("tydeus-coder", "qwen38", "alibaba", None),
    ("nvidia-eih", "nvidia/nemotron-3-ultra-550b-a55b", "nvidia", "NVIDIA_API_KEY"),
    ("nvidia-eih-glm", "z-ai/glm-5.3", "zhipu", "NVIDIA_API_KEY"),
    ("minimax-m3", "MiniMax-M3", "minimax", "MINIMAX_API_KEY"),
    ("deepseek-direct", "deepseek-flash", "deepseek", "DEEPSEEK_API_KEY"),
    ("meta-muse", "muse-spark-1.3", "meta", "META_MUSE_API_KEY"),
]
CONTAINER_KEYS = {"DEEPSEEK_API_KEY": "x", "META_MUSE_API_KEY": "x", "MINIMAX_API_KEY": "x", "NVIDIA_API_KEY": "x"}


def _quorum(monkeypatch):
    monkeypatch.syspath_prepend(str(CONTRACT))
    for name in [m for m in sys.modules if m == "merge_pass" or m.startswith("merge_pass.")]:
        monkeypatch.delitem(sys.modules, name)
    from merge_pass import quorum

    return quorum


@pytest.mark.parametrize("model", QUORUM_PROBES)
def test_doctor_strong_equals_the_merge_pass_quorum_model_by_model(model, monkeypatch):
    quorum = _quorum(monkeypatch)
    assert dr.is_strong_reviewer(model) == quorum.QuorumPolicy().is_strong(model), model


def test_doctor_strong_route_families_are_the_quorum_families_minus_routes_it_cannot_use(
    state, fleet, mirror, monkeypatch
):
    """The live routes: every quorum family the container can reach is planned; the rest say why not."""
    quorum = _quorum(monkeypatch)
    git_dir, head = mirror
    routes = [
        route(fleet, rid, model, fam, api_key_env=key, **({"quota_guard": "minimax"} if fam == "minimax" else {}))
        for rid, model, fam, key in LIVE_ROUTES
    ]
    doer = doer_for(state, fleet, routes, git_dir, env=dict(CONTAINER_KEYS), urlopen=quota_urlopen(80))
    monkeypatch.setattr(rv, "ATTEMPT_MAX_ROUTES", 10)  # see every eligible route, not one attempt's ladder
    # Author outside every strong family: every reachable strong family is planned.
    plan = doer.plan(work_row(head, author="qwen38"), author="qwen38", now=NOW)
    planned = {quorum.canonical(r["model"]) for r in plan.routes}
    expected = set(quorum.STRONG_FAMILIES) - {"openai-codex"}  # Codex is the confined worker route, not a doctor call
    # no such route in this (2026-11-02) container route list; GLM reviews only
    # through Arcee since 2026-11-03 (EIH reviews only with Nemotron-ultra)
    unreachable = {"anthropic", "xai", "glm"}
    assert planned == expected - unreachable
    skipped = dict(plan.skipped)
    assert skipped["nvidia-eih-glm"].endswith("is never a reviewer")
    assert "cerberus-reviewer" not in skipped  # a weak local route is simply not a reviewer


def test_a_route_without_its_key_is_skipped_with_the_reason(state, fleet, mirror):
    git_dir, head = mirror
    routes = [route(fleet, "nvidia-eih", "nvidia/nemotron-3-ultra-550b-a55b", "nvidia", api_key_env="NVIDIA_API_KEY")]
    doer = doer_for(state, fleet, routes, git_dir, env={})
    plan = doer.plan(work_row(head), author="deepseek-flash", now=NOW)
    assert plan.routes == [] and dict(plan.skipped)["nvidia-eih"] == "key env NVIDIA_API_KEY not set"


def test_mimo_is_never_a_reviewer(state, fleet, mirror):
    git_dir, head = mirror
    doer = doer_for(state, fleet, [route(fleet, "xiaomi-mimo", "mimo-v2.6-flash", "xiaomi")], git_dir)
    plan = doer.plan(work_row(head), author="deepseek-flash", now=NOW)
    assert plan.routes == [] and dict(plan.skipped)["xiaomi-mimo"] == "family xiaomi is never a reviewer"


def test_nemotron_is_used_only_once_probed_and_only_after_muse(state, fleet, mirror):
    git_dir, head = mirror
    muse = route(fleet, "meta-muse", "muse-spark-1.3", "meta")
    nem = route(fleet, "nvidia-eih", "nvidia/nemotron-3-ultra-550b-a55b", "nvidia")
    doer = doer_for(state, fleet, [nem, muse], git_dir, probed=False)
    mark_probed(doer, muse, passed=True)
    plan = doer.plan(work_row(head, author="deepseek-flash"), author="deepseek-flash", now=NOW)
    assert [r["id"] for r in plan.routes] == ["meta-muse"]
    assert [r["id"] for r in plan.probe_due] == ["nvidia-eih"]
    mark_probed(doer, nem, passed=True)
    plan = doer.plan(work_row(head, author="deepseek-flash"), author="deepseek-flash", now=NOW)
    assert [r["id"] for r in plan.routes] == ["meta-muse", "nvidia-eih"]  # after Muse, though listed first
    # operator 2026-11-03 order: Nemotron by family order, not the last resort
    assert rv.profile_for(nem).timeout_sec == 90 and not rv.profile_for(nem).last_resort


def test_minimax_is_used_only_while_its_quota_guard_says_usable(state, fleet, mirror):
    git_dir, head = mirror
    mm = route(fleet, "minimax-m3", "MiniMax-M3", "minimax", api_key_env="MINIMAX_API_KEY", quota_guard="minimax")
    for pct, fail, want in ((3, False, "minimax quota exhausted until"), (None, True, "minimax quota unknown")):
        doer = doer_for(
            DurableStateStore(MemoryBackend(), refresh_secs=0.0),
            fleet,
            [mm],
            git_dir,
            env=dict(CONTAINER_KEYS),
            urlopen=quota_urlopen(pct, fail=fail),
        )
        plan = doer.plan(work_row(head, author="deepseek-flash"), author="deepseek-flash", now=NOW)
        assert plan.routes == [] and dict(plan.skipped)["minimax-m3"].startswith(want), plan.skipped
    opener = quota_urlopen(80)
    doer = doer_for(state, fleet, [mm], git_dir, env=dict(CONTAINER_KEYS), urlopen=opener)
    plan = doer.plan(work_row(head, author="deepseek-flash"), author="deepseek-flash", now=NOW)
    assert [r["id"] for r in plan.routes] == ["minimax-m3"]
    doer.plan(work_row(head, author="deepseek-flash"), author="deepseek-flash", now=NOW + 10)
    assert len(opener.asked) == 1  # the reading is cached, not asked per row


def test_the_minimax_review_route_sends_the_flash_id(state, fleet, mirror):
    git_dir, head = mirror
    mm = route(fleet, "minimax-m3", "MiniMax-M3", "minimax", api_key_env="MINIMAX_API_KEY", quota_guard="minimax")
    fleet.default["minimax-m3"] = honest("MiniMax-M3.1-Flash")
    doer = doer_for(state, fleet, [mm], git_dir, env=dict(CONTAINER_KEYS), urlopen=quota_urlopen(80))
    row, bus = work_row(head, author="deepseek-flash"), Bus()
    bus.sweep([row], state, doer)
    assert fleet.calls("minimax-m3")[0][1]["model"] == "MiniMax-M3.1-Flash"
    bus.sweep([row], state, doer)
    assert row["result"]["review_state"]["reviewer_model"] == "MiniMax-M3.1-Flash"


def test_the_retired_flash_preview_id_is_a_legacy_alias_of_the_same_family(state, fleet, mirror):
    assert rq.family_of("MiniMax-M3.1-Flash") == rq.family_of("MiniMax-M3.1-Flash-Preview") == "minimax"
    git_dir, head = mirror
    mm = route(fleet, "minimax-m3", "MiniMax-M3", "minimax", api_key_env="MINIMAX_API_KEY", quota_guard="minimax")
    doer = doer_for(state, fleet, [mm], git_dir, env=dict(CONTAINER_KEYS), urlopen=quota_urlopen(80))
    plan = doer.plan(work_row(head), author="MiniMax-M3.1-Flash-Preview", now=NOW)
    assert plan.routes == [] and dict(plan.skipped)["minimax-m3"] == "author family minimax"


# ── B. the dispatcher ──────────────────────────────────────────────────────


def test_when_minimax_is_spent_reviews_spread_across_the_other_strong_routes(state, fleet, mirror, monkeypatch):
    monkeypatch.setattr(rv, "MAX_CONCURRENT", 5)
    monkeypatch.setattr(rv, "ROUTE_CEILING", 1)  # one slot per route (no profile raise): the spread is the point
    git_dir, head = mirror
    routes = [
        route(fleet, "minimax-m3", "MiniMax-M3", "minimax", api_key_env="MINIMAX_API_KEY", quota_guard="minimax"),
        route(fleet, "meta-muse", "muse-spark-1.3", "meta"),
        route(fleet, "deepseek-direct", "deepseek-flash", "deepseek"),
        route(fleet, "nvidia-eih", "nvidia/nemotron-3-ultra-550b-a55b", "nvidia"),
    ]
    hold = Hold()
    doer = doer_for(state, fleet, routes, git_dir, env=dict(CONTAINER_KEYS), urlopen=quota_urlopen(2), executor=hold)
    rows = [work_row(head, author="qwen38", id=rid_row(n)) for n in range(1, 5)]
    out = Bus().sweep(rows, state, doer)
    bound = [doer.tickets[base.sr_of(r)["job_id"]].routes[0]["id"] for r in rows[:3]]
    assert sorted(bound) == ["deepseek-direct", "meta-muse", "nvidia-eih"], bound  # one per route, none piled
    assert bound.index("nvidia-eih") == 2  # EIH only once Muse and DeepSeek were busy
    assert out["outcomes"]["direct_review_waiting"] == 1  # the 4th: every route at its cap
    assert all(r["id"] != "minimax-m3" for t in doer.tickets.values() for r in t.routes)


def test_the_dispatcher_fills_a_freed_slot_between_sweeps(state, fleet, mirror, monkeypatch):
    monkeypatch.setattr(rv, "MAX_CONCURRENT", 1)  # the GLOBAL cap is what queues the second review
    git_dir, head = mirror
    routes = [
        route(fleet, "meta-muse", "muse-spark-1.3", "meta"),
        route(fleet, "deepseek-direct", "deepseek-flash", "deepseek"),
    ]
    fleet.default["meta-muse"] = honest("muse-spark-1.3")
    fleet.default["deepseek-direct"] = honest("deepseek-flash")
    hold = Hold()
    doer = doer_for(state, fleet, routes, git_dir, executor=hold)
    rows = [work_row(head, author="qwen38", id=rid_row(n)) for n in (1, 2)]
    out = Bus().sweep(rows, state, doer)
    assert out["outcomes"] == {"direct_review_started": 2}
    assert len(hold.tasks) == 1 and len(doer.queue) == 1  # one running, one queued
    hold.release()  # the first review finishes: NO sweep runs...
    assert len(hold.tasks) == 1 and doer.queue == []  # ...and the queued one is already started
    hold.release()
    assert len(doer.done) == 2


def test_one_review_per_row_and_head_however_often_it_is_enqueued(state, fleet, mirror):
    git_dir, head = mirror
    hold = Hold()
    doer = doer_for(state, fleet, [route(fleet, "meta-muse", "muse-spark-1.3", "meta")], git_dir, executor=hold)
    row = work_row(head, author="qwen38")
    plan = doer.plan(row, author="qwen38", now=NOW)
    first = doer.enqueue(row, plan)
    assert doer.enqueue(row, plan) == first and len(hold.tasks) == 1


def test_per_route_and_global_caps_hold_under_parallel_load(state, fleet, mirror, monkeypatch):
    monkeypatch.setattr(rv, "MAX_CONCURRENT", 3)
    git_dir, head = mirror
    live = {"now": 0, "max": 0}
    per: dict[str, list[int]] = {}
    lock = threading.Lock()

    def slow(model, rid):
        answer = honest(model)

        def run(body):
            with lock:
                live["now"] += 1
                live["max"] = max(live["max"], live["now"])
                per.setdefault(rid, [0, 0])
                per[rid][0] += 1
                per[rid][1] = max(per[rid][1], per[rid][0])
            time.sleep(0.15)
            with lock:
                live["now"] -= 1
                per[rid][0] -= 1
            return answer(body)

        return run

    routes = [
        route(fleet, "meta-muse", "muse-spark-1.3", "meta", max_concurrent=2),
        route(fleet, "deepseek-direct", "deepseek-flash", "deepseek"),
        route(fleet, "nvidia-eih", "nvidia/nemotron-3-ultra-550b-a55b", "nvidia"),
    ]
    for r in routes:
        fleet.default[r["id"]] = slow(r["model"] if r["family"] != "meta" else "muse-spark-1.3", r["id"])
    pool = ThreadPoolExecutor(max_workers=8)
    doer = doer_for(state, fleet, routes, git_dir, executor=pool)
    rows = [work_row(head, author="qwen38", id=rid_row(n)) for n in range(1, 9)]
    bus = Bus()
    deadline = time.time() + 30
    while len(doer.done) < 8 and time.time() < deadline:
        bus.sweep(rows, state, doer, now=NOW)  # sweeps only enqueue; the pool drains
        time.sleep(0.05)
    pool.shutdown(wait=True)
    assert len(doer.done) == 8
    assert live["max"] <= 3, live
    caps = {r["id"]: r["max_concurrent"] for r in routes}
    assert all(per[rid][1] <= caps[rid] for rid in per), per
    assert all(v == 0 for v in doer.route_in_flight.values())  # every slot given back


# ── B. recording the verdict at once, with the compare-and-set ─────────────


class FakeBus:
    """``_http_send`` for the doctor: rows by id, list GETs counted, PATCH with a real compare-and-set."""

    def __init__(self, rows):
        self.rows = {r["id"]: json.loads(json.dumps(r)) for r in rows}
        self.lock = threading.Lock()
        self.list_calls = 0
        self.patches = 0
        self.refused = 0

    def __call__(self, method, path, body=None, timeout=15.0):
        with self.lock:
            if method == "GET" and path.startswith("/v1/jobs/"):
                row = self.rows.get(path.rsplit("/", 1)[-1])
                return (200, json.loads(json.dumps(row))) if row else (404, None)
            if method == "GET" and path.startswith("/v1/jobs"):
                self.list_calls += 1
                jobs = [json.loads(json.dumps(r)) for r in self.rows.values()]
                return 200, {"count": len(jobs), "total": len(jobs), "jobs": jobs}
            if method == "PATCH":
                jid = path.rsplit("/", 1)[-1]
                current = self.rows[jid]["result"]
                for key, want in (body.get("expected_result_fields") or {}).items():
                    if current.get(key) != want:
                        self.refused += 1
                        return 409, {"detail": "stale"}
                self.rows[jid]["result"] = body["result"]
                self.patches += 1
                return 200, {}
            return 200, {}


@pytest.fixture
def wired(monkeypatch, state):
    from hive.workers import doctor

    monkeypatch.setattr(doctor, "STATE", state)
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **k: None)
    return doctor


def _requested(doer, row, head):
    """The row as the closure leaves it: its review enqueued, recorded on the row."""
    plan = doer.plan(row, author=dc.author_of(row), now=NOW)
    tid = doer.enqueue(row, plan)
    row["result"]["review_state"] = {
        "strong_review": {"mode": dc.MODE_DIRECT, "state": dc.SR_REQUESTED, "head": head, "job_id": tid, "attempt": 1}
    }
    return tid


def test_a_finished_verdict_is_recorded_on_the_row_at_once(state, fleet, mirror, wired, monkeypatch):
    git_dir, head = mirror
    fleet.default["meta-muse"] = honest("muse-spark-1.3")
    hold = Hold()
    doer = doer_for(state, fleet, [route(fleet, "meta-muse", "muse-spark-1.3", "meta")], git_dir, executor=hold)
    doer.on_complete = wired.record_direct_completion
    monkeypatch.setattr(wired, "_DOCTOR_REVIEWER", doer)
    row = work_row(head, author="qwen38")
    tid = _requested(doer, row, head)
    bus = FakeBus([row])
    monkeypatch.setattr(wired, "_http_send", bus)
    hold.release()
    rs = bus.rows[PARENT]["result"]["review_state"]
    assert rs["strong_review"]["state"] == dc.SR_REVIEWED and rs["doctor_reviews"][-1]["id"] == tid
    assert bus.patches == 1 and doer.unrecorded == set()


def test_a_verdict_for_a_head_that_moved_is_discarded_never_recorded(state, fleet, mirror, wired, monkeypatch):
    git_dir, head = mirror
    fleet.default["meta-muse"] = honest("muse-spark-1.3")
    hold = Hold()
    doer = doer_for(state, fleet, [route(fleet, "meta-muse", "muse-spark-1.3", "meta")], git_dir, executor=hold)
    doer.on_complete = wired.record_direct_completion
    monkeypatch.setattr(wired, "_DOCTOR_REVIEWER", doer)
    row = work_row(head, author="qwen38")
    _requested(doer, row, head)
    bus = FakeBus([row])
    bus.rows[PARENT]["result"]["head_sha"] = "e" * 40  # the branch advanced while the review ran
    monkeypatch.setattr(wired, "_http_send", bus)
    hold.release()
    rs = bus.rows[PARENT]["result"]["review_state"]
    assert not rs.get("doctor_reviews") and rs.get("state") != "approved_mergeable"
    assert rs["strong_review"]["last_failure"] == "stale_head"


def test_concurrent_completions_record_once_and_lose_no_update(state, fleet, mirror, wired, monkeypatch):
    """Several recorders race on one row: the compare-and-set lets exactly one write land."""
    git_dir, head = mirror
    fleet.default["meta-muse"] = honest("muse-spark-1.3")
    hold = Hold()
    doer = doer_for(state, fleet, [route(fleet, "meta-muse", "muse-spark-1.3", "meta")], git_dir, executor=hold)
    monkeypatch.setattr(wired, "_DOCTOR_REVIEWER", doer)
    row = work_row(head, author="qwen38")
    tid = _requested(doer, row, head)
    bus = FakeBus([row])
    real = wired._chain_job
    barrier = threading.Barrier(6)

    def chain_job(jid):  # every recorder reads BEFORE any of them writes
        got = real(jid)
        barrier.wait(timeout=5)
        return got

    monkeypatch.setattr(wired, "_http_send", bus)
    monkeypatch.setattr(wired, "_chain_job", chain_job)
    hold.release()  # done, nobody recorded (on_complete unset)
    results = []
    threads = [
        threading.Thread(target=lambda: results.append(wired.record_direct_completion(PARENT, tid))) for _ in range(6)
    ]
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=10)
    assert bus.patches == 1, (bus.patches, bus.refused)
    reviews = bus.rows[PARENT]["result"]["review_state"]["doctor_reviews"]
    assert [r["id"] for r in reviews] == [tid]
    assert results.count(True) == 1  # the others are refused and left for the drain, which finds nothing to do
    monkeypatch.setattr(wired, "_chain_job", real)
    assert wired.record_direct_completion(PARENT, tid) is True and bus.patches == 1


def test_a_lost_compare_and_set_is_retried_by_the_next_sweeps_drain(state, fleet, mirror, wired, monkeypatch):
    git_dir, head = mirror
    fleet.default["meta-muse"] = honest("muse-spark-1.3")
    hold = Hold()
    doer = doer_for(state, fleet, [route(fleet, "meta-muse", "muse-spark-1.3", "meta")], git_dir, executor=hold)
    doer.on_complete = wired.record_direct_completion
    monkeypatch.setattr(wired, "_DOCTOR_REVIEWER", doer)
    row = work_row(head, author="qwen38")
    tid = _requested(doer, row, head)
    bus = FakeBus([row])
    monkeypatch.setattr(wired, "_http_send", bus)
    real = wired._chain_job

    def racing(jid):  # another writer lands between the re-read and the write
        got = real(jid)
        bus.rows[jid]["result"]["doctor_next"] = {"reason": "someone else"}
        return got

    monkeypatch.setattr(wired, "_chain_job", racing)
    hold.release()
    assert tid in doer.unrecorded and bus.patches == 0
    monkeypatch.setattr(wired, "_chain_job", real)
    assert doer.drain() == 1
    res = bus.rows[PARENT]["result"]
    assert res["doctor_next"] == {"reason": "someone else"}  # the other writer's update is kept
    assert res["review_state"]["doctor_reviews"][-1]["id"] == tid


def test_shutdown_mid_call_records_nothing(state, fleet, mirror):
    git_dir, head = mirror
    gate = threading.Event()

    def blocked(body):
        gate.wait(timeout=10)
        return honest("muse-spark-1.3")(body)

    fleet.default["meta-muse"] = blocked
    fleet.default["deepseek-direct"] = blocked
    recorded = []
    pool = ThreadPoolExecutor(max_workers=2)
    doer = doer_for(
        state,
        fleet,
        [
            route(fleet, "meta-muse", "muse-spark-1.3", "meta"),
            route(fleet, "deepseek-direct", "deepseek-flash", "deepseek"),
        ],
        git_dir,
        executor=pool,
    )
    doer.on_complete = lambda row_id, tid: recorded.append(tid) or True
    monkeypatch_rows = [work_row(head, author="qwen38", id=rid_row(n)) for n in (1, 2, 3)]
    for row in monkeypatch_rows:
        plan = doer.plan(row, author="qwen38", now=NOW)
        if plan.routes:
            doer.enqueue(row, plan)
    deadline = time.time() + 5
    while not fleet.calls() and time.time() < deadline:
        time.sleep(0.01)
    assert doer.shutdown() >= 0 and doer.queue == []
    gate.set()
    pool.shutdown(wait=True)
    assert recorded == []  # the calls finished (or were abandoned) and nothing was recorded
    assert doer.enqueue(monkeypatch_rows[0], doer.plan(monkeypatch_rows[0], author="qwen38", now=NOW)) == ""


def test_a_dry_run_still_makes_no_call_and_no_write(state, fleet, mirror):
    git_dir, head = mirror
    hold = Hold()
    doer = doer_for(state, fleet, [route(fleet, "meta-muse", "muse-spark-1.3", "meta")], git_dir, executor=hold)
    bus = Bus()
    out = bus.sweep([work_row(head, author="qwen38")], state, doer, dry_run=True)
    assert out["outcomes"] == {"would_direct_review": 1}
    assert hold.tasks == [] and doer.queue == [] and bus.patches == [] and fleet.calls() == []


# ── route health: rolling success, demotion, hourly prior ──────────────────


def test_et_hour_buckets_across_midnight_and_the_dst_change():
    # 2026-11-01: EDT ends at 06:00Z. 05:30Z and 06:30Z are both 01:30 ET, one hour apart.

    a = datetime.fromisoformat("2026-11-01T05:30:00+00:00").timestamp()
    b = datetime.fromisoformat("2026-11-01T06:30:00+00:00").timestamp()
    assert rh.et_hour(a) == rh.et_hour(b) == 1 and rh.hour_start(a) != rh.hour_start(b)

    # midnight ET: 03:59Z (23 ET) and 04:01Z (00 ET) in EDT
    assert rh.et_hour(datetime.fromisoformat("2026-10-15T03:59:00+00:00").timestamp()) == 23
    assert rh.et_hour(datetime.fromisoformat("2026-10-15T04:01:00+00:00").timestamp()) == 0
    health = rh.RouteHealth(DurableStateStore(MemoryBackend(), refresh_secs=0.0))
    for t in (a, b):
        health.record("nvidia-eih", True, 10.0, now=t)
    assert len(health.history("nvidia-eih")) == 2  # two buckets, never merged
    assert health.hourly("nvidia-eih", now=b)[1][:2] == (2, 0)  # read together as 01 ET


def test_the_history_rolls_after_seven_days_and_stays_bounded(monkeypatch):
    health = rh.RouteHealth(DurableStateStore(MemoryBackend(), refresh_secs=0.0))
    health.record("r", False, 5.0, now=NOW)
    health.record("r", True, 5.0, now=NOW + rh.HISTORY_SEC + 3600)
    assert list(health.history("r")) == [str(rh.hour_start(NOW + rh.HISTORY_SEC + 3600))]
    monkeypatch.setattr(rh, "MAX_BUCKETS", 5)
    for h in range(12):
        health.record("s", True, 1.0, now=NOW + h * 3600)
    assert len(health.history("s")) == 5
    for _ in range(50):
        health.record("s", True, 1.0, now=NOW + 11 * 3600)
    assert len(health.history("s")[str(rh.hour_start(NOW + 11 * 3600))][2]) == rh.MAX_LATENCIES_PER_BUCKET


def test_a_failing_eih_route_is_demoted_to_probe_only_until_a_trial_succeeds(state, fleet, mirror):
    git_dir, head = mirror
    clock = Clock()
    nem = route(fleet, "nvidia-eih", "nvidia/nemotron-3-ultra-550b-a55b", "nvidia")
    doer = doer_for(state, fleet, [nem], git_dir, clock=clock)
    for ok in (False, False, False, True):
        doer.health.record("nvidia-eih", ok, 60.0)
    assert doer.health.is_demoted("nvidia-eih")
    plan = doer.plan(work_row(head), author="deepseek-flash", now=clock())
    assert [r["id"] for r in plan.routes] == ["nvidia-eih"] and plan.routes[0]["trial"]
    assert doer.health.take_trial("nvidia-eih")
    plan = doer.plan(work_row(head), author="deepseek-flash", now=clock())
    assert plan.routes == [] and "probe only" in dict(plan.waiting)["nvidia-eih"]
    doer.health.record("nvidia-eih", True, 20.0)  # the trial succeeded
    assert not doer.health.is_demoted("nvidia-eih")
    assert "nvidia-eih:ok=1/1" in doer.stats_line(["nvidia-eih"])


def test_the_hourly_prior_never_removes_a_route_or_jumps_the_family_order(state, fleet, mirror):
    """Operator 2026-11-03: the prior orders routes of one family; Nemotron never goes ahead of Muse."""
    git_dir, head = mirror
    nem = route(fleet, "nvidia-eih", "nvidia/nemotron-3-ultra-550b-a55b", "nvidia")
    muse = route(fleet, "meta-muse", "muse-spark-1.3", "meta")
    doer = doer_for(state, fleet, [nem, muse], git_dir)
    for ok in (True, False):
        for _ in range(4):  # this ET hour, measured days ago
            doer.health.record("nvidia-eih", ok, 15.0, now=NOW - 86400)
        doer.health.recent.clear()
        doer.health.demoted.clear()
        plan = doer.plan(work_row(head), author="deepseek-flash", now=NOW)
        assert [r["id"] for r in plan.routes] == ["meta-muse", "nvidia-eih"]  # both eligible, family order
    line = doer.health.summary("nvidia-eih", now=NOW)
    assert "best=" in line and "worst=" in line and "p50=15s" in line


# ── C. one board snapshot per cycle; parallel mirror fetches ───────────────


def test_one_board_listing_serves_every_sweep_of_a_cycle(wired, monkeypatch):
    doctor = wired
    rows = [
        {"id": rid_row(1), "status": "needs-review", "kind": "build:zeroclaw", "result": {}},
        {"id": rid_row(2), "status": "failed", "kind": "build:zeroclaw", "result": {}},
        {"id": rid_row(3), "status": "done", "kind": "review:x", "parent_job_id": rid_row(1), "result": {}},
    ]
    bus = FakeBus(rows)
    monkeypatch.setattr(doctor, "_http_send", bus)

    def cycle():
        doctor.fetch_remediable_rows()
        doctor.fetch_remediable_rows()
        doctor.fetch_triage_rows()
        doctor.fetch_needs_review_jobs()
        for jid in (rid_row(1), rid_row(2)):
            doctor._needs_review_child_jobs({"id": jid})
        doctor._list_all_jobs()

    cycle()
    before = bus.list_calls
    bus.list_calls = 0
    doctor.BOARD.begin()
    try:
        cycle()
        assert bus.list_calls == 1, bus.list_calls
        kids = doctor._needs_review_child_jobs({"id": rid_row(1)})
        assert [k["id"] for k in kids] == [rid_row(3)]
        failed, _ = doctor.fetch_triage_rows()
        failed[0]["result"]["mutated"] = True  # a copy: the snapshot is not changed
        assert "mutated" not in doctor.fetch_triage_rows()[0][0]["result"]
        doctor._http("PATCH", f"/v1/jobs/{rid_row(1)}", {"status": "needs-review", "result": {}})
        doctor.fetch_triage_rows()
        assert bus.list_calls == 2  # a write invalidates: the next listing is fresh
    finally:
        stats = doctor.BOARD.end()
    assert before >= 9 and stats["list_calls"] == 2
    bus.list_calls = 0
    doctor.fetch_triage_rows()
    assert bus.list_calls == 2  # outside a cycle every listing goes to the bus


def test_the_snapshot_is_never_used_for_a_truncated_board_or_another_thread():
    calls = []

    def fetch():
        calls.append(1)
        return 200, {"jobs": [{"id": "a", "status": "failed"}], "total": 5000}

    snap = bs.BoardSnapshot(fetch)
    snap.begin()
    assert snap.serve("/v1/jobs?status=failed&limit=200") is None
    assert snap.serve("/v1/jobs?status=failed&limit=200") is None and len(calls) == 1
    snap.end()
    snap = bs.BoardSnapshot(lambda: (200, {"jobs": [{"id": "a", "status": "failed"}], "total": 1}))
    snap.begin()
    got = []
    th = threading.Thread(target=lambda: got.append(snap.serve("/v1/jobs?status=failed&limit=200")))
    th.start()
    th.join()
    assert got == [None] and snap.serve("/v1/jobs?status=failed&limit=200")[0] == 200
    assert snap.serve("/v1/jobs?status=failed&limit=200&since=5") is None  # an unserved filter goes live
    assert snap.serve("/v1/jobs/a") is None


def test_mirror_fetches_run_in_parallel_and_one_failing_repo_blocks_no_other(tmp_path, monkeypatch):
    hm.reset_mirror_throttle()
    live = {"now": 0, "max": 0}
    lock = threading.Lock()

    def fetch(cache, url):
        with lock:
            live["now"] += 1
            live["max"] = max(live["max"], live["now"])
        try:
            time.sleep(0.2)
            if "broken" in url:
                raise RuntimeError("host refused")
            return True
        finally:
            with lock:
                live["now"] -= 1

    monkeypatch.setattr(hm, "_fetch_into_mirror", fetch)
    started = time.time()
    got = hm.refresh_mirrors(
        ["alpha", "beta", "broken", "gamma"], base="ssh://git.invalid/x", cache_root=str(tmp_path), workers=4
    )
    took = time.time() - started
    assert got == {"alpha": True, "beta": True, "broken": False, "gamma": True}
    assert live["max"] >= 2 and took < 0.7  # serial would be >= 0.8 s
    calls = []
    monkeypatch.setattr(hm, "_fetch_into_mirror", lambda c, u: calls.append(u) or True)
    hm.refresh_mirrors(["alpha"], base="ssh://git.invalid/x", cache_root=str(tmp_path))
    assert calls == []  # the per-repo interval still holds
    hm.reset_mirror_throttle()


# ── D. adaptive tick ───────────────────────────────────────────────────────


def test_the_tick_is_short_while_a_review_is_pending_and_long_when_idle(wired):
    doctor = wired
    waiting = {"closure": {"outcomes": {"direct_review_started": 1, "strong_approved": 3}, "submitted": 1}}
    idle = {"closure": {"outcomes": {"strong_approved": 3, "too_large": 1}, "submitted": 0, "patched": 0}}
    other = {"closure": {"outcomes": {"strong_review_failed": 1}, "patched": 1}}
    assert doctor.next_remediation_interval(waiting) == doctor.TICK_MIN_SEC == 15.0
    assert doctor.next_remediation_interval(idle) == doctor.TICK_MAX_SEC == 120.0
    assert doctor.TICK_MIN_SEC <= doctor.next_remediation_interval(other) <= doctor.TICK_MAX_SEC
    assert doctor.TICK_MIN_SEC <= doctor.next_remediation_interval(None) <= doctor.TICK_MAX_SEC

    class Busy:
        _lock = threading.Lock()
        queue = []
        unrecorded = set()

        def in_flight(self):
            return 1

    assert doctor.next_remediation_interval(idle, Busy()) == doctor.TICK_MIN_SEC
    last = {"last_remediation": 1000.0, "remediation_interval": 15.0}
    assert doctor.idle_sleep(last, now=1005.0) == 10.0
    assert doctor.idle_sleep(last, now=1100.0) == 1.0
    assert doctor.idle_sleep({"last_remediation": 1000.0, "remediation_interval": 120.0}, now=1000.0) == min(
        doctor.POLL_INTERVAL, 120.0
    )


# ── E. lead-time KPI ───────────────────────────────────────────────────────


def test_the_stats_line_carries_lead_times_per_stage(state, fleet, mirror, monkeypatch):
    monkeypatch.setattr(dc, "LEAD_TIMES", dc.LeadTimes())
    git_dir, head = mirror
    fleet.default["meta-muse"] = honest("muse-spark-1.3")
    doer = doer_for(state, fleet, [route(fleet, "meta-muse", "muse-spark-1.3", "meta")], git_dir)
    row, bus = work_row(head, author="qwen38", ended_at=NOW - 1800), Bus()
    out = bus.sweep([row], state, doer)
    assert "lead d>v=- v>m=- open_v=30m(1)" in out["stats_line"]
    bus.sweep([row], state, doer, now=NOW + 600)
    out = bus.sweep([row], state, doer, now=NOW + 900)
    # verdict recorded at +10 min (40 min after delivery), merge_ready in the same sweep
    assert "lead d>v=40m/40m(1) v>m=0m/0m(1) open_v=0m(0)" in out["stats_line"], out["stats_line"]


# ── A. the metered reseller GLM routes (data only) ─────────────────────────


def test_the_reseller_glm_profiles_are_data_with_their_prices_and_limits():
    flash = rv.profile_for({"id": "arcee-direct", "model": "zai-org/glm-5.3-flash", "family": "zhipu"})
    full = rv.profile_for({"id": "arcee-direct", "model": "zai-org/glm-5.3", "family": "zhipu"})
    assert (flash.name, flash.tier, flash.daily_cap_usd, flash.timeout_sec) == ("reseller-glm-flash", 3, 1.5, 60)
    assert (full.name, full.max_tokens, full.timeout_sec) == ("reseller-glm", 12000, 120)
    usage = {
        "prompt_tokens": 1_000_000,
        "completion_tokens": 1_000_000,
        "prompt_tokens_details": {"cached_tokens": 500_000},
    }
    assert rv.cost_of(usage, flash) == pytest.approx(0.5 * 0.15 + 0.5 * 0.03 + 0.50)
    assert rv.cost_of(usage, full) == pytest.approx(0.5 * 1.40 + 0.5 * 0.26 + 4.40)


def test_a_reseller_glm_route_counts_only_once_the_quorum_names_it_and_then_sorts_last(
    state, fleet, mirror, monkeypatch
):
    git_dir, head = mirror
    routes = [
        route(fleet, "arcee-direct", "zai-org/glm-5.3-flash", "zhipu", api_key_env="ARCEE_API_KEY"),
        route(fleet, "nvidia-eih", "nvidia/nemotron-3-ultra-550b-a55b", "nvidia"),
        route(fleet, "meta-muse", "muse-spark-1.3", "meta"),
    ]
    doer = doer_for(state, fleet, routes, git_dir, env={"ARCEE_API_KEY": "x"})
    plan = doer.plan(work_row(head), author="deepseek-flash", now=NOW)
    # The quorum names the spelling since fleet-ops 9eab45e; a table without it refuses the route.
    lookup, aliases = dc._QUORUM_LOOKUP, dc._QUORUM_FAMILY_ALIASES
    monkeypatch.setattr(dc, "_QUORUM_LOOKUP", {k: v for k, v in lookup.items() if v != "glm"})
    monkeypatch.setattr(dc, "_QUORUM_FAMILY_ALIASES", {k: v for k, v in aliases.items() if k != "glm"})
    refused = doer.plan(work_row(head), author="deepseek-flash", now=NOW)
    assert dict(refused.skipped)["arcee-direct"] == "zai-org/glm-5.3-flash is not strong in the merge-pass quorum"
    monkeypatch.setattr(dc, "_QUORUM_LOOKUP", lookup)
    monkeypatch.setattr(dc, "_QUORUM_FAMILY_ALIASES", aliases)
    plan = doer.plan(work_row(head), author="deepseek-flash", now=NOW)
    assert [r["id"] for r in plan.routes] == ["meta-muse", "nvidia-eih", "arcee-direct"]


def test_a_reseller_route_stops_at_its_own_daily_cap_and_records_actual_cost(state, fleet, mirror, monkeypatch):
    monkeypatch.setattr(dc, "_QUORUM_LOOKUP", {**dc._QUORUM_LOOKUP, "glm-5.3-flash": "glm"})
    git_dir, head = mirror
    arcee = route(fleet, "arcee-direct", "zai-org/glm-5.3-flash", "zhipu", api_key_env="ARCEE_API_KEY")
    fleet.default["arcee-direct"] = honest("zai-org/glm-5.3-flash")
    doer = doer_for(state, fleet, [arcee], git_dir, env={"ARCEE_API_KEY": "x"})
    row, bus = work_row(head, author="deepseek-flash"), Bus()
    bus.sweep([row], state, doer)
    one = doer.route_spent_today("arcee-direct")
    assert one == pytest.approx((1000 * 0.15 + 100 * 0.50) / 1e6)  # the fake's usage block x the profile
    assert doer.spent_today() == pytest.approx(one)
    doer._spend_route("arcee-direct", 1.50)
    plan = doer.plan(work_row(head, author="deepseek-flash"), author="deepseek-flash", now=NOW)
    assert plan.routes == [] and dict(plan.waiting)["arcee-direct"] == "route daily cap $1.50 spent"
    assert doer.spent_today() < rv.DAILY_BUDGET_USD  # the global cap is not what stopped it
    assert "arcee-direct=$1.50" in doer.stats_line(["arcee-direct"])


def test_a_thinking_model_that_runs_out_of_tokens_is_a_truncation_never_a_verdict(fleet):
    r = route(fleet, "arcee-direct", "zai-org/glm-5.3", "zhipu")
    head = "c" * 40
    fleet.default["arcee-direct"] = {"content": '{"verdict": "approve", "reviewed_head": "' + head, "finish": "length"}
    got = base._one(fleet, r, head)
    assert got["verdict"] is None and got["failure"] == "truncated"


def test_a_route_cap_overshoot_is_bounded_by_its_concurrency(state, fleet, mirror, monkeypatch):
    """Codex round 1 (documented, not reserved): spend is checked before each call, not reserved.

    Two reviews on a capped route can never run at once (its per-route slot), so
    the cap is overshot by at most ONE call's worth there; the global overshoot
    bound is MAX_CONCURRENT calls (docs/DOCTOR_CLOSURE.md, Not defended)."""
    monkeypatch.setattr(dc, "_QUORUM_LOOKUP", {**dc._QUORUM_LOOKUP, "glm-5.3-flash": "glm"})
    monkeypatch.setattr(rv, "MAX_CONCURRENT", 5)
    git_dir, head = mirror
    arcee = route(fleet, "arcee-direct", "zai-org/glm-5.3-flash", "zhipu", api_key_env="ARCEE_API_KEY")
    hold = Hold()
    doer = doer_for(state, fleet, [arcee], git_dir, env={"ARCEE_API_KEY": "x"}, executor=hold)
    rows = [work_row(head, author="deepseek-flash", id=rid_row(n)) for n in (1, 2, 3)]
    out = Bus().sweep(rows, state, doer)
    assert len(hold.tasks) == 1  # one call in flight on the capped route, the rest wait
    assert out["outcomes"]["direct_review_waiting"] == 2
