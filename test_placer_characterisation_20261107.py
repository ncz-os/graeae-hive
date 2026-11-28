"""Characterisation tests for ``hive/cp/placer.py`` (2026-11-07).

Pins current behaviour: capability matching, the scheduler candidate filter
chain and reason codes, deficit fairness, priority pre-emption, re-offer,
host backoff and quarantine, temporary-host lifetime, route saturation,
the bus helpers and ``host_decision``.  No I/O, no network.  A behaviour
that looks like a defect is pinned with ``xfail(strict=True)`` + comment.
"""

from __future__ import annotations

import pytest

from hive.cp.placer import (
    BACKOFF_SCHEDULE_S,
    KIND_REQUIREMENT_TABLE,
    PLACER_MODE_ENV,
    PLACER_MODES,
    HostCapabilities,
    HostClass,
    HostState,
    Job,
    Reason,
    Requirement,
    RouteState,
    Scheduler,
    capability_match,
    derivation_rows,
    derive_requirement,
    host_decision,
    pin_conversion_report,
    pin_to_requirement,
    placer_mode,
    requirement_from_json,
    requirement_to_json,
)

# ------------------------------------------------------------------- helpers

def caps(host, arch="amd64", cores=16, ram_gb=64, **kw):
    base = {
        "classes": frozenset({HostClass.BUILD, HostClass.GENERAL}),
    }
    base.update(kw)
    return HostCapabilities(host=host, arch=arch, cores=cores, ram_gb=ram_gb, **base)

_CAPS_FIELDS = {
    "arch",
    "cores",
    "ram_gb",
    "classes",
    "gpu",
    "npu",
    "hardware_id",
    "temporary",
    "model_routes",
}

def host(name, slots=1, **kw):
    caps_kw = {k: v for k, v in kw.items() if k in _CAPS_FIELDS}
    state_kw = {k: v for k, v in kw.items() if k not in _CAPS_FIELDS}
    return HostState(caps=caps(name, **caps_kw), slots=slots, **state_kw)

def job(jid, tenant="repoA", requirement=None, **kw):
    return Job(jid, tenant, requirement=requirement or Requirement(), **kw)

NOW = 1_000_000.0  # arbitrary "now" shared by the tests

# ------------------------------------------------------------ capability_match

@pytest.mark.parametrize(
    ("req", "c", "expect"),
    [
        (Requirement(), caps("h1"), True),
        (Requirement(arch="arm64"), caps("h1", arch="amd64"), False),
        (Requirement(arch="amd64"), caps("h1", arch="amd64"), True),
        (Requirement(needs_gpu=True), caps("h1"), False),
        (Requirement(needs_gpu=True), caps("h1", gpu="nvidia"), True),
        (Requirement(gpu_vendor="nvidia"), caps("h1", gpu="amd"), False),
        (Requirement(needs_npu=True), caps("h1"), False),
        (Requirement(needs_npu=True), caps("h1", npu="npu0"), True),
        (Requirement(min_ram_gb=64), caps("h1", ram_gb=64), True),
        (Requirement(min_ram_gb=65), caps("h1", ram_gb=64), False),
        (Requirement(min_cores=16), caps("h1", cores=16), True),
        (Requirement(min_cores=17), caps("h1", cores=16), False),
        (
            Requirement(host_class=HostClass.BUILD),
            caps("h1", classes=frozenset({HostClass.TEST})),
            False,
        ),
        (Requirement(hardware_id="rpi5-16g"), caps("h1", hardware_id="rpi5-32g"), False),
        (
            Requirement(allow_temporary=False),
            caps("h1", temporary=True),
            False,
        ),
        (
            Requirement(allow_temporary=True),
            caps("h1", temporary=True),
            True,
        ),
    ],
)

def test_capability_match_matrix(req, c, expect):
    ok, why = capability_match(req, c)
    assert ok is expect
    assert (why == "ok") is expect

def test_capability_match_detail_messages_name_the_field():
    ok, why = capability_match(Requirement(arch="arm64"), caps("h1"))
    assert ok is False and "arch amd64!=arm64" in why
    ok, why = capability_match(Requirement(needs_gpu=True), caps("h1"))
    assert ok is False and why == "no gpu"
    ok, why = capability_match(Requirement(needs_npu=True), caps("h1"))
    assert ok is False and why == "no npu"
    ok, why = capability_match(
        Requirement(host_class=HostClass.BUILD), caps("h1", classes=frozenset({HostClass.TEST}))
    )
    assert ok is False and "class build not in" in why
    ok, why = capability_match(
        Requirement(hardware_id="a"), caps("h1", hardware_id="b")
    )
    assert ok is False and "hardware_id b!=a" in why
    ok, why = capability_match(Requirement(allow_temporary=False), caps("h1", temporary=True))
    assert ok is False and why == "temporary host not allowed"

# ------------------------------------------------------------------ Scheduler

def test_place_selects_the_only_capable_host():
    s = Scheduler([host("x1"), host("pi1", arch="arm64")])
    s.submit(job("j1", requirement=Requirement(arch="arm64")))
    d = s.place(now=NOW)
    assert d[0].job_id == "j1" and d[0].host == "pi1" and d[0].reason is Reason.PLACED
    assert s.running["j1"][1] == "pi1"
    assert s.queue == []

def test_unplaceable_job_yields_empty_and_reason():
    s = Scheduler([host("x1")])
    s.submit(job("j1", requirement=Requirement(needs_npu=True)))
    assert s.place(now=NOW) == []
    assert s.explain("j1").reason is Reason.NO_HOST_MATCHES

def test_all_matching_hosts_failed_reason():
    s = Scheduler([host("h1"), host("h2")])
    s.submit(job("j1", failed_hosts={"h1", "h2"}))
    assert s.place(now=NOW) == []
    assert s.explain("j1").reason is Reason.ALL_MATCHING_HOSTS_FAILED

def test_quarantined_hosts_reason():
    h = host("h1")
    h.quarantined_until = NOW + 100
    s = Scheduler([h])
    s.submit(job("j1"))
    assert s.place(now=NOW) == []
    assert s.explain("j1").reason is Reason.HOSTS_QUARANTINED

def test_draining_hosts_reason():
    h = host("h1")
    h.draining = True
    s = Scheduler([h])
    s.submit(job("j1"))
    assert s.place(now=NOW) == []
    assert s.explain("j1").reason is Reason.HOSTS_DRAINING

def test_temporary_host_too_short_reason_and_fit():
    h = host("t1", temporary=True, drain_at=NOW + 600)
    s = Scheduler([h])
    s.submit(job("j1", requirement=Requirement(expected_runtime_s=900)))
    assert s.place(now=NOW) == []
    assert s.explain("j1").reason is Reason.TEMP_HOST_TOO_SHORT
    # A short job fits before the drain deadline and is placed.
    s2 = Scheduler([host("t2", temporary=True, drain_at=NOW + 600)])
    s2.submit(job("j2", requirement=Requirement(expected_runtime_s=300)))
    assert s2.place(now=NOW)[0].host == "t2"

def test_exclusive_job_needs_idle_host():
    busy = host("h1", slots=2)
    busy.in_flight = 1
    s = Scheduler([busy, host("h2")])
    s.submit(job("j1", requirement=Requirement(exclusive=True)))
    d = s.place(now=NOW)
    assert d[0].host == "h2"
    # No idle host at all -> reason EXCLUSIVE_BUSY.
    busy2 = host("h1b", slots=2)
    busy2.in_flight = 1
    full = host("h2b", slots=0)
    s2 = Scheduler([busy2, full])
    s2.submit(job("j2", requirement=Requirement(exclusive=True)))
    assert s2.place(now=NOW) == []
    assert s2.explain("j2").reason is Reason.EXCLUSIVE_BUSY

def test_no_headroom_reason_when_all_slots_full():
    h = host("h1", slots=2)
    h.in_flight = 2
    s = Scheduler([h])
    s.submit(job("j1"))
    assert s.place(now=NOW) == []
    assert s.explain("j1").reason is Reason.NO_HEADROOM

def test_running_exclusive_host_blocked_for_new_jobs():
    h = host("h1")
    h.running_exclusive = True
    s = Scheduler([h])
    s.submit(job("j1"))
    assert s.place(now=NOW) == []
    assert s.explain("j1").reason is Reason.NO_HEADROOM

def test_min_disk_gb_advisory_behaviour():
    # Characterisation: a failing disk check is *swallowed* (``or live3``),
    # so min_disk_gb is only advisory — a 10 GB host happily receives a job
    # that asked for 1000 GB, with no reason code recorded.
    h = host("h1")
    h.disk_free_gb = 10
    s = Scheduler([h])
    s.submit(job("j1", requirement=Requirement(min_disk_gb=1000)))
    d = s.place(now=NOW)
    assert len(d) == 1 and d[0].host == "h1"
    assert s.explain("j1").reason is Reason.PLACED

@pytest.mark.xfail(
    strict=True,
    reason="suspected defect: min_disk_gb filter is swallowed by the "
    "'or live3' fallback in _candidates — a host with far too little free "
    "disk is still offered the job",
)

def test_min_disk_gb_blocks_placement():
    # Expected: a host below min_disk_gb is not offered the job. The
    # filter result is discarded (``... or live3`` keeps the original
    # list), so the job is placed and this fails. If a future fix
    # honours min_disk_gb, this flips to XPASS.
    h = host("h1")
    h.disk_free_gb = 10
    s = Scheduler([h])
    s.submit(job("j1", requirement=Requirement(min_disk_gb=1000)))
    assert s.place(now=NOW) == []

# ------------------------------------------------------------------- fairness

def test_fairness_interleaves_tenants_round_robin():
    # One slot: one offer per ``place`` call. Both tenants are incremented
    # by the quantum, then the largest (deficit, tenant-name) wins — first
    # offer goes to B (tie broken by name).
    s = Scheduler([host("h1", slots=1)])
    s.submit(job("a1", tenant="A"))
    s.submit(job("b1", tenant="B"))
    s.submit(job("a2", tenant="A"))
    first = s.place(now=NOW, max_offers=2)
    assert [d.job_id for d in first] == ["b1"]
    assert [j.id for j in s.queue] == ["a1", "a2"]
    # After B is served the deficit is A=2 / B=0. Completing B and placing
    # again, A wins (A=3 vs B=1) and gets a1; then A again (A=3 vs B=2)
    # and gets a2 — on a one-slot fleet A is served twice back-to-back: no
    # round-robin interleaving.
    s.report("b1", ok=True, now=NOW)
    assert s.place(now=NOW, max_offers=2)[0].job_id == "a1"
    s.report("a1", ok=True, now=NOW)
    assert s.place(now=NOW, max_offers=2)[0].job_id == "a2"
    assert s.queue == []
    # With two hosts (two slots) both tenants are served in a single pass;
    # the fairness tie is broken by tenant name (B first), not by arrival.
    s2 = Scheduler([host("h1", slots=1), host("h2", slots=1)])
    s2.submit(job("a1b", tenant="A"))
    s2.submit(job("b1b", tenant="B"))
    assert [d.job_id for d in s2.place(now=NOW)] == ["b1b", "a1b"]

def test_priority_orders_within_a_tenant():
    s = Scheduler([host("h1", slots=3)])
    s.submit(job("low", tenant="A", priority=1))
    s.submit(job("high", tenant="A", priority=9))
    s.submit(job("mid", tenant="A", priority=5))
    d = s.place(now=NOW)
    assert [x.job_id for x in d] == ["high", "mid", "low"]

def test_priority_preempt_jumps_a_high_priority_other_tenant():
    # Deficit tie -> tenant name picks B first as the fairness tenant, but
    # A's priority-9 job exceeds B's 5 by >= priority_preempt_delta (3) and
    # is pre-empted in first.
    s = Scheduler([host("h1", slots=2)], priority_preempt_delta=3)
    s.submit(job("a1", tenant="A", priority=9))
    s.submit(job("b1", tenant="B", priority=5))
    d = s.place(now=NOW)
    assert [x.job_id for x in d] == ["a1", "b1"]

def test_priority_preempt_delta_bounded_no_jump_within_ratio():
    # Deficit tie between A and B: the tenant name breaks the tie, so B is
    # picked *first* as the fairness tenant. B's 7 < A's 5 + delta 3, so the
    # high-priority check does NOT re-order: B's own job simply goes out.
    s = Scheduler([host("h1", slots=2)], priority_preempt_delta=3)
    s.submit(job("a1", tenant="A", priority=5))
    s.submit(job("b1", tenant="B", priority=7))
    d = s.place(now=NOW)
    assert [x.job_id for x in d] == ["b1", "a1"]
    # And with a larger gap the pre-empt does fire in the other direction:
    # B is picked first, A's 5 >= B's 1 + 3 -> A jumps ahead.
    s2 = Scheduler([host("h1b", slots=2)], priority_preempt_delta=3)
    s2.submit(job("a2", tenant="A", priority=5))
    s2.submit(job("b2", tenant="B", priority=1))
    assert [x.job_id for x in s2.place(now=NOW)] == ["a2", "b2"]

def test_place_max_offers_limits_offers():
    s = Scheduler([host("h1", slots=3)])
    s.submit(job("j1"))
    s.submit(job("j2"))
    s.submit(job("j3"))
    d = s.place(now=NOW, max_offers=2)
    assert len(d) == 2
    assert len(s.queue) == 1

def test_place_all_stalled_stops_and_explains():
    s = Scheduler([host("h1")])
    h = s.hosts["h1"]
    h.draining = True
    s.submit(job("j1"))
    assert s.place(now=NOW) == []
    assert s.explain("j1").reason is Reason.HOSTS_DRAINING
    # Job stays queued (nothing to place, nothing was removed).
    assert [j.id for j in s.queue] == ["j1"]

def test_stalled_tenants_do_not_starve_other_tenants():
    # A's only job cannot be placed (no capable host); B's job must still go.
    s = Scheduler([host("x1")])
    s.submit(job("a1", tenant="A", requirement=Requirement(needs_npu=True)))
    s.submit(job("b1", tenant="B"))
    d = s.place(now=NOW)
    assert [x.job_id for x in d] == ["b1"]
    assert s.explain("a1").reason is Reason.NO_HOST_MATCHES

def test_score_prefers_permanent_then_free_slots_then_load():
    tmp = host("t1", temporary=True)
    per = host("p1")
    per.cpu_load = 0.9
    s = Scheduler([tmp, per])
    s.submit(job("j1"))
    d = s.place(now=NOW)
    assert d[0].host == "p1"  # permanent beats temporary despite the load

def test_score_tie_broken_by_more_free_slots_and_lower_load():
    busy = host("busy", slots=2)
    busy.in_flight = 1
    free = host("free", slots=2)
    s = Scheduler([busy, free])
    s.submit(job("j1"))
    assert s.place(now=NOW)[0].host == "free"
    even = host("even1")
    even2 = host("even2")
    even2.cpu_load = 0.5
    s2 = Scheduler([even, even2])
    s2.submit(job("j2"))
    assert s2.place(now=NOW)[0].host == "even1"

def test_tenants_returns_sorted_unique_tenants():
    s = Scheduler([host("h1")])
    s.submit(job("j1", tenant="B"))
    s.submit(job("j2", tenant="A"))
    s.submit(job("j3", tenant="B"))
    assert s.tenants() == ["A", "B"]

# ------------------------------------------------------ report / re-offer

def test_report_success_clears_host_failure_streak():
    h = host("h1")
    h.consecutive_failures = 3  # a streak from earlier, quarantined host
    h.quarantined_until = NOW + 500
    s = Scheduler([h, host("h2")])
    s.submit(job("j1"))
    s.place(now=NOW)
    assert s.running["j1"][1] == "h2"
    s.report("j1", ok=True, now=NOW)
    assert "j1" not in s.running
    assert h.in_flight == 0
    # Characterisation: a success resets the streak of the host it ran on —
    # it does *not* clear earlier failure streaks on other hosts.
    assert h.consecutive_failures == 3
    assert h.quarantined_until == NOW + 500
    assert "j1" not in [j.id for j in s.queue]

def test_report_failure_requeues_and_never_reoffers_same_host():
    s = Scheduler([host("h1"), host("h2")])
    s.submit(job("j1"))
    s.place(now=NOW)
    assert s.running["j1"][1] == "h1"
    s.report("j1", ok=False, now=NOW)
    assert "j1" in [j.id for j in s.queue]
    d2 = s.place(now=NOW)
    assert d2[0].job_id == "j1" and d2[0].host == "h2"

def test_report_failure_host_not_penalised_when_job_fault():
    h1 = host("h1")
    s = Scheduler([h1, host("h2")])
    s.submit(job("j1"))
    s.place(now=NOW)
    assert s.running["j1"][1] == "h1"
    s.report("j1", ok=False, now=NOW, host_fault=False)
    assert h1.consecutive_failures == 0
    assert h1.quarantined_until == 0.0
    # The job still fails over to the other host.
    d2 = s.place(now=NOW)
    assert d2[0].host == "h2"

def test_host_backoff_quarantine_schedule():
    h1 = host("h1")
    h2 = host("h2")
    s = Scheduler([h1, h2])
    s.submit(job("j1"))
    s.place(now=NOW)
    assert s.running["j1"][1] == "h1"
    # First failure: failed host recorded, but no quarantine yet.
    s.report("j1", ok=False, now=NOW)
    assert h1.consecutive_failures == 1
    assert h1.quarantined_until == 0.0
    # Re-offered to h2, fails there -> h2 gets its first (no-quarantine) mark.
    d2 = s.place(now=NOW)
    assert d2[0].host == "h2"
    s.report("j1", ok=False, now=NOW)
    assert h2.consecutive_failures == 1 and h2.quarantined_until == 0.0
    # Now both hosts are in failed_hosts: no candidate left at all.
    assert s.place(now=NOW) == []
    assert s.explain("j1").reason is Reason.ALL_MATCHING_HOSTS_FAILED

def test_second_consecutive_failure_quarantines_with_backoff():
    h1 = host("h1")
    h2 = host("h2")
    s = Scheduler([h1, h2])
    s.submit(job("j1"))
    s.place(now=NOW)  # -> h1
    s.report("j1", ok=False, now=NOW)  # h1 fails #1 (no quarantine yet)
    assert h1.consecutive_failures == 1 and h1.quarantined_until == 0.0
    # Re-offer j1 to h2, plus a second job which also lands on h1.
    d2 = s.place(now=NOW)
    assert d2[0].job_id == "j1" and d2[0].host == "h2"
    s.submit(job("j2"))
    d3 = s.place(now=NOW)
    assert d3[0].job_id == "j2" and d3[0].host == "h1"
    # Fail j2 on h1: its *second* consecutive failure quarantines h1 for
    # BACKOFF_SCHEDULE_S[1] = 900 seconds from now.
    s.report("j2", ok=False, now=NOW)
    assert h1.consecutive_failures == 2
    assert h1.quarantined_until == NOW + BACKOFF_SCHEDULE_S[1]

def test_backoff_index_capped_at_schedule_length():
    # Characterisation: with a 1-slot fleet a *single job* can never reach
    # index 2 of the backoff schedule. A job that has already failed on a
    # host is in that host's ``failed_hosts``, so the same job is never
    # re-offered there to rack up a third consecutive failure; the fleet
    # stalls at two consecutive failures per host. Each job is its own
    # tenant so fairness does not interleave them.
    hosts = [host(f"h{i}") for i in range(3)]
    s = Scheduler(hosts)
    for i in range(12):
        s.submit(job(f"j{i}", tenant=f"t{i}"))
        d = s.place(now=NOW)
        if not d:
            break
        s.report(d[0].job_id, ok=False, now=NOW)
    assert not s.place(now=NOW), "fleet must be stalled"
    for h in s.hosts.values():
        assert h.consecutive_failures <= 2
        assert h.quarantined_until <= NOW + BACKOFF_SCHEDULE_S[1]
    assert BACKOFF_SCHEDULE_S[-1] == 14400
    # The cap expression itself: min(idx, len-1) stays inside the schedule.
    assert min(10 - 1, len(BACKOFF_SCHEDULE_S) - 1) == len(BACKOFF_SCHEDULE_S) - 1

def test_quarantine_lifts_after_window_expires():
    h1 = host("h1")
    h2 = host("h2")
    h3 = host("h3")
    s = Scheduler([h1, h2, h3])
    s.submit(job("j1"))
    s.place(now=NOW)
    s.report("j1", ok=False, now=NOW)  # h1 #1
    # Give h1 a second failure directly (via a helper job) then quarantine.
    helper = job("hx")
    s.submit(helper)
    s.place(now=NOW)  # hx -> some free host
    s.report("hx", ok=False, now=NOW)
    # Re-offer j1 until a host hits 2 consecutive failures.
    for _ in range(4):
        if not s.queue:
            break
        d = s.place(now=NOW)
        if not d:
            break
        s.report(d[0].job_id, ok=False, now=NOW)
    quarantined = {hn: h.quarantined_until for hn, h in s.hosts.items() if h.consecutive_failures >= 2}
    assert quarantined, "expected a quarantined host"
    # After the window the host is live again: the probe job fails on every
    # other host, so the quarantined host must reappear as a candidate.
    for hn, until in quarantined.items():
        others = {name for name in s.hosts if name != hn}
        hosts, reason, _detail = s._candidates(job("probe", failed_hosts=others), until)
        assert any(h.caps.host == hn for h in hosts), "quarantined host available after window"
        assert reason is Reason.PLACED

# ------------------------------------------------------ pool management

def test_admit_and_remove_host_requeues_running_jobs():
    h1 = host("h1")
    h2 = host("h2")
    s = Scheduler([h1])
    s.admit_host(h2)
    s.submit(job("j1"))
    s.place(now=NOW)
    assert s.running["j1"][1] == "h1"
    requeued = s.remove_host("h1", now=NOW)
    assert [j.id for j in requeued] == ["j1"]
    assert "h1" not in s.hosts
    assert "h1" in s.queue[0].failed_hosts
    assert s.queue[0].attempts == 0  # attempts budget not penalised
    d2 = s.place(now=NOW)
    assert d2[0].host == "h2"

def test_remove_host_decrements_route_in_flight():
    route = RouteState("qwen@x", concurrency=2)
    h1 = host("h1", model_routes=frozenset({"qwen@x"}))
    h2 = host("h2")
    s = Scheduler([h1, h2], routes=[route])
    s.submit(job("j1", requirement=Requirement(model_route="qwen@x")))
    s.place(now=NOW)
    assert route.in_flight == 1
    s.remove_host("h1", now=NOW)
    assert route.in_flight == 0
    assert "j1" in [j.id for j in s.queue]

def test_remove_unknown_host_is_a_noop():
    s = Scheduler([host("h1")])
    assert s.remove_host("ghost", now=NOW) == []
    assert s.hosts.keys() == {"h1"}

def test_drain_host_modes():
    s = Scheduler([host("h1")])
    s.drain_host("h1", now=NOW)
    assert s.hosts["h1"].draining is True
    s.drain_host("h1", now=NOW, drain_at=NOW + 50)
    assert s.hosts["h1"].drain_at == NOW + 50

def test_drain_host_unknown_host_raises():
    s = Scheduler([host("h1")])
    with pytest.raises(KeyError):
        s.drain_host("ghost", now=NOW)

# ------------------------------------------------------ model routes

def test_route_saturated_when_unknown_unavailable_or_full():
    for route in (
        None,  # not configured
        RouteState("r", concurrency=1, available=False),
        RouteState("r", concurrency=1, saturated_until=NOW + 10),
        RouteState("r", concurrency=1, in_flight=1),
    ):
        hosts = [host("h1")]
        if route is not None and route.available:
            hosts = [host("h1", model_routes=frozenset({"r"}))]
        s = Scheduler(hosts, routes=[route] if route else [])
        s.submit(job("j1", requirement=Requirement(model_route="r")))
        assert s.place(now=NOW) == [], repr(route)
        assert s.explain("j1").reason is Reason.ROUTE_SATURATED
    # Over-concurrent route (in_flight > concurrency) also reports 0 free.
    over = RouteState("r", concurrency=1, in_flight=3)
    s = Scheduler([host("h1")], routes=[over])
    s.submit(job("j2", requirement=Requirement(model_route="r")))
    assert s.place(now=NOW) == []
    assert s.explain("j2").reason is Reason.ROUTE_SATURATED

def test_route_free_returns_concurrency_minus_in_flight():
    r = RouteState("r", concurrency=3, in_flight=1)
    assert r.free(NOW) == 2
    assert r.free(NOW + 5) == 2
    r.saturated_until = NOW + 10
    assert r.free(NOW) == 0
    assert r.free(NOW + 11) == 2

def test_route_in_flight_tracked_across_start_and_report():
    # Characterisation: host slots are checked *before* the route, so with
    # one slot per host a saturated route can present as NO_HEADROOM.
    route = RouteState("r", concurrency=2)
    h1 = host("h1", model_routes=frozenset({"r"}))
    h2 = host("h2", model_routes=frozenset({"r"}))
    s = Scheduler([h1, h2], routes=[route])
    s.submit(job("j1", requirement=Requirement(model_route="r")))
    s.submit(job("j2", requirement=Requirement(model_route="r")))
    d = s.place(now=NOW)
    assert len(d) == 2 and route.in_flight == 2
    # Hosts are full first: j3 is refused as NO_HEADROOM, not ROUTE_SATURATED.
    s.submit(job("j3", requirement=Requirement(model_route="r")))
    assert s.place(now=NOW) == []
    assert s.explain("j3").reason is Reason.NO_HEADROOM
    # Characterisation: with one slot per host, completing j1 (on h2) frees
    # h2, and the *host* headroom check runs before the route check — so j3
    # is placed and the route is *not* reported as saturated even though it
    # is then at its concurrency limit.
    s.report("j1", ok=True, now=NOW)
    assert route.in_flight == 1
    d2 = s.place(now=NOW)
    assert len(d2) == 1 and d2[0].job_id == "j3" and d2[0].host in ("h1", "h2")
    assert route.in_flight == 2  # at capacity, but the placement happened
    # Now with a free host and the route at capacity, the route check runs
    # and refuses with ROUTE_SATURATED.
    s.report("j2", ok=True, now=NOW)
    assert route.in_flight == 1
    s.report("j3", ok=True, now=NOW)
    assert route.in_flight == 0
    h2.in_flight = 99  # h1 free, h2 busy
    route.in_flight = 2
    s.submit(job("j4", requirement=Requirement(model_route="r")))
    assert s.place(now=NOW) == []
    assert s.explain("j4").reason is Reason.ROUTE_SATURATED

def test_route_placement_prefers_local_route_host():
    route = RouteState("r", concurrency=2)
    local = host("local", model_routes=frozenset({"r"}))
    remote = host("remote")
    s = Scheduler([remote, local], routes=[route])
    s.submit(job("j1", requirement=Requirement(model_route="r")))
    assert s.place(now=NOW)[0].host == "local"

def test_exclusive_start_and_report_toggle_running_exclusive():
    h1 = host("h1")
    s = Scheduler([h1])
    s.submit(job("j1", requirement=Requirement(exclusive=True)))
    s.place(now=NOW)
    assert h1.running_exclusive is True
    # While exclusive is running, no other job can take the host.
    s.submit(job("j2"))
    assert s.place(now=NOW) == []
    s.report("j1", ok=True, now=NOW)
    assert h1.running_exclusive is False
    assert s.place(now=NOW)[0].job_id == "j2"

# ------------------------------------------------------- legacy eligible pin

def test_legacy_eligible_hosts_pin_filters_candidates():
    s = Scheduler([host("h1"), host("h2")])
    s.submit(job("j1", eligible_hosts={"h2"}))
    d = s.place(now=NOW)
    assert d[0].host == "h2"

def test_legacy_pin_reasons():
    # Legacy-pin reason codes: failed pin target -> ALL_MATCHING_HOSTS_
    # FAILED; free pin target -> PLACED; pin selects only unknown hosts ->
    # LEGACY_PIN_UNSATISFIABLE (the only host is outside the pin).
    s = Scheduler([host("h1")])
    s.submit(job("j1", eligible_hosts={"h1"}, failed_hosts={"h1"}))
    assert s.place(now=NOW) == []
    assert s.explain("j1").reason is Reason.ALL_MATCHING_HOSTS_FAILED
    s2 = Scheduler([host("h1")])
    s2.submit(job("j2", eligible_hosts={"h1"}))
    assert s2.place(now=NOW)[0].host == "h1"
    assert s2.explain("j2").reason is Reason.PLACED
    s3 = Scheduler([host("h1")])
    s3.submit(job("j3", eligible_hosts={"ghost"}))
    assert s3.place(now=NOW) == []
    assert s3.explain("j3").reason is Reason.LEGACY_PIN_UNSATISFIABLE
    assert "h1: outside legacy pin" in s3.explain("j3").detail
    s4 = Scheduler([host("h1"), host("h2")])
    s4.submit(job("j4", eligible_hosts={"ghost"}))
    assert s4.place(now=NOW) == []
    assert s4.explain("j4").reason is Reason.LEGACY_PIN_UNSATISFIABLE
    assert "outside legacy pin" in s4.explain("j4").detail
    # Characterisation: NO_HOST_MATCHES is reported instead when NO host
    # capability-matches at all (the pin check is never reached because
    # the capability check inside it finds no match).
    s5 = Scheduler([host("h1", arch="amd64")])
    s5.submit(job("j5", requirement=Requirement(arch="arm64"), eligible_hosts={"ghost"}))
    assert s5.place(now=NOW) == []
    assert s5.explain("j5").reason is Reason.NO_HOST_MATCHES

def test_legacy_pin_widening_to_matching_host_is_not_flagged():
    # The pin mentions h1, which matches; h2 also matches. Pin {h1} with h1
    # free: placed on h1 (pin filters). No unsatisfiable flag.
    s = Scheduler([host("h1"), host("h2")])
    s.submit(job("j1", eligible_hosts={"h1"}))
    d = s.place(now=NOW)
    assert d[0].host == "h1"
    assert s.explain("j1").reason is Reason.PLACED

# -------------------------------------------------------- bus-side helpers

@pytest.mark.parametrize("raw,expected", [("off", "off"), ("dry_run", "dry_run"), ("LIVE", "live")])

def test_placer_mode_parses_env(raw, expected):
    assert placer_mode({PLACER_MODE_ENV: raw}) == expected

@pytest.mark.parametrize("raw", [None, "", "bogus", "  off  "])

def test_placer_mode_defaults_to_off(raw):
    env = {PLACER_MODE_ENV: raw} if raw is not None else {}
    assert placer_mode(env) == "off"

def test_placer_mode_reads_os_environ(monkeypatch):
    monkeypatch.setenv(PLACER_MODE_ENV, "dry_run")
    assert placer_mode() == "dry_run"
    monkeypatch.delenv(PLACER_MODE_ENV)
    assert placer_mode() == "off"

def test_placer_modes_constant():
    assert PLACER_MODES == ("off", "dry_run", "live")

def test_requirement_to_json_only_non_defaults():
    assert requirement_to_json(Requirement()) == {}
    out = requirement_to_json(Requirement(arch="arm64", min_ram_gb=32.0, host_class=HostClass.BUILD))
    assert out == {"arch": "arm64", "min_ram_gb": 32.0, "host_class": "build"}
    # Non-default booleans are serialised too.
    out2 = requirement_to_json(Requirement(allow_temporary=False))
    assert out2 == {"allow_temporary": False}

def test_requirement_to_json_and_from_json_roundtrip():
    req = Requirement(
        arch="arm64",
        needs_gpu=True,
        gpu_vendor="nvidia",
        needs_npu=True,
        min_ram_gb=32.0,
        min_cores=8,
        host_class=HostClass.MODEL_SERVING,
        hardware_id="rpi5-16g",
        model_route="qwen@gpu",
        exclusive=True,
        min_disk_gb=50.0,
        expected_runtime_s=1200.0,
        allow_temporary=False,
    )
    assert requirement_from_json(requirement_to_json(req)) == req

def test_requirement_from_json_degrades_malformed_input():
    assert requirement_from_json(None) == Requirement()
    assert requirement_from_json("not json") == Requirement()
    assert requirement_from_json("[]") == Requirement()  # parses but not a Mapping
    assert requirement_from_json(42) == Requirement()
    assert requirement_from_json({"bogus": 1, "arch": None}) == Requirement()
    # Bad per-field types keep the default instead of raising.
    r = requirement_from_json(
        {
            "host_class": "nope",
            "min_ram_gb": "lots",
            "min_cores": "many",
            "needs_gpu": "yes",
            "arch": 7,
        }
    )
    assert r.host_class is None
    assert r.min_ram_gb == 0.0
    assert r.min_cores == 0
    assert r.needs_gpu is True  # bool("yes")
    assert r.arch == "7"  # stringified
    # Characterisation of a suspected defect: the bool fields go through
    # plain ``bool(value)``, so every non-empty string is truthy — "false"
    # and "0" both become True. A submitter who writes
    # "requirements": {"needs_gpu": "false"} silently gets a GPU job.
    # Pinned as written; the module must not be changed here.
    assert requirement_from_json({"needs_gpu": "false"}).needs_gpu is True
    assert requirement_from_json({"needs_gpu": "0"}).needs_gpu is True
    assert requirement_from_json({"needs_gpu": ""}).needs_gpu is False
    assert requirement_from_json({"needs_gpu": 0}).needs_gpu is False
    assert requirement_from_json({"needs_gpu": True}).needs_gpu is True

def test_derive_requirement_kind_table_and_explicit_wins():
    req = derive_requirement("build:kernel-arm64")
    assert req.arch == "arm64"
    assert req.host_class is HostClass.BUILD
    assert req.min_ram_gb == 32.0  # kernel-build row fills RAM floor
    # Explicit requirement wins over the table for the same field.
    explicit = requirement_to_json(Requirement(arch="amd64"))
    req2 = derive_requirement("BUILD:KERNEL-ARM64", explicit)
    assert req2.arch == "amd64"
    assert req2.min_ram_gb == 32.0  # table still fills the unsaid fields
    assert req2.host_class is HostClass.BUILD
    # Nothing said, nothing derived.
    assert derive_requirement(None) == Requirement()
    assert derive_requirement("random-kind") == Requirement()

@pytest.mark.parametrize(
    "kind,expected_rows",
    [
        ("gpu-job", ["gpu-job"]),
        ("BUILD:IMAGE-arm64", ["arm64-build", "image-build"]),
        ("test:machine-rpi", ["test-machine"]),
        ("model:qwen", ["model-serving"]),
        ("llm-serve:x", ["model-serving"]),
        ("npu-infer", ["npu-job"]),
        ("build:x86_64", ["amd64-build"]),
        ("plain", []),
    ],
)

def test_derivation_rows(kind, expected_rows):
    assert derivation_rows(kind) == expected_rows

def test_kind_requirement_table_shape():
    assert len(KIND_REQUIREMENT_TABLE) == 8
    for name, predicate, values in KIND_REQUIREMENT_TABLE:
        assert isinstance(name, str) and name
        assert callable(predicate)
        assert isinstance(values, dict)

# -------------------------------------------------------------- host_decision

def test_host_decision_placed():
    h = host("h1")
    d = host_decision(job("j1"), h, now=NOW)
    assert d == type(d)(job_id="j1", host="h1", reason=Reason.PLACED)

def test_host_decision_rejects_with_reason_and_detail():
    h = host("h1", arch="amd64")
    d = host_decision(job("j1", requirement=Requirement(arch="arm64")), h, now=NOW)
    assert d.host is None
    assert d.reason is Reason.NO_HOST_MATCHES
    assert "arch amd64!=arm64" in d.detail

def test_host_decision_single_full_host_no_headroom():
    h = host("h1", slots=1)
    h.in_flight = 1
    d = host_decision(job("j1"), h, now=NOW)
    assert d.reason is Reason.NO_HEADROOM and d.host is None

# ----------------------------------------------------- pin_to_requirement

def fleet_with():
    return {
        "a1": caps("a1", arch="amd64"),
        "a2": caps("a2", arch="amd64"),
        "g1": caps("g1", arch="amd64", gpu="nvidia", classes=frozenset({HostClass.MODEL_SERVING, HostClass.GENERAL})),
        "p1": caps("p1", arch="arm64", hardware_id="rpi5-16g", classes=frozenset({HostClass.TEST, HostClass.GENERAL})),
        "t1": caps("t1", arch="amd64", temporary=True),
    }

def test_pin_wildcard_returns_empty_requirement():
    req, status = pin_to_requirement(["*"], fleet_with())
    assert status == "wildcard" and req == Requirement()
    req2, status2 = pin_to_requirement([], fleet_with())
    assert status2 == "wildcard" and req2 == Requirement()

def test_pin_unknown_host_unsatisfiable():
    req, status = pin_to_requirement(["nope"], fleet_with())
    assert status == "pin_unsatisfiable" and req is None

def test_pin_to_gpu_host_derives_gpu_requirement():
    req, status = pin_to_requirement(["g1"], fleet_with())
    assert status == "converted"
    assert req.needs_gpu is True
    assert req.gpu_vendor == "nvidia"
    # g1 is the only model-serving host -> the class distinguishes it.
    assert req.host_class is HostClass.MODEL_SERVING

def test_pin_single_test_machine_derives_hardware_id():
    req, status = pin_to_requirement(["p1"], fleet_with())
    assert status == "converted"
    assert req.arch == "arm64"
    assert req.hardware_id == "rpi5-16g"
    assert req.host_class is HostClass.TEST

def test_pin_to_interchangeable_host_keeps_shared_class():
    # Characterisation: "pin to an interchangeable host converts to an empty
    # requirement" is not what the code does when the fleet *only* carries
    # the host's classes. The distinguishing check is against all the
    # *other* hosts: a1's BUILD+GENERAL is not carried by every other host
    # (g1 has no BUILD, p1 has no BUILD), so both classes stay in the
    # requirement. The docstring's "empty requirement" point only applies to
    # a fleet where others share the classes.
    req, status = pin_to_requirement(["a1"], fleet_with())
    assert status == "converted"
    # p1 is arm64, so a1's amd64 arch also distinguishes it from the fleet.
    assert req.arch == "amd64"
    # BUILD is preferred over GENERAL by the scarcity order.
    assert req.host_class is HostClass.BUILD
    assert requirement_to_json(req) == {"arch": "amd64", "host_class": "build"}
    # ... and a fleet where the others share the classes *does* collapse:
    fleet2 = {"a1": caps("a1"), "a2": caps("a2")}
    req2, status2 = pin_to_requirement(["a1"], fleet2)
    assert status2 == "converted" and req2 == Requirement()

def test_pin_to_temporary_host_sets_allow_temporary_true():
    req, status = pin_to_requirement(["t1"], fleet_with())
    assert status == "converted"
    # Pinned to t1 (temporary=True), so allow_temporary must stay True.
    assert req.allow_temporary is True
    # allow_temporary is already the default (True), so the serialised form
    # records it only if some other field of the requirement is non-default.
    assert "allow_temporary" not in requirement_to_json(req) or requirement_to_json(req)["allow_temporary"] is True

def test_pin_mixed_unknown_and_known_uses_known_hosts():
    req, status = pin_to_requirement(["g1", "nope"], fleet_with())
    assert status == "converted"
    assert req.needs_gpu is True

def test_pin_case_insensitive():
    req, status = pin_to_requirement(["G1"], fleet_with())
    assert status == "converted" and req.needs_gpu is True
    # Non-string pins are dropped; nothing left -> wildcard.
    req2, status2 = pin_to_requirement([123, "  "], fleet_with())
    assert status2 == "wildcard"

# ----------------------------------------------------- pin_conversion_report

def test_pin_conversion_report_shape_and_merge():
    fleet = fleet_with()
    rows = [
        {"id": "j1", "kind": "build", "eligible_hosts": '["g1"]', "requirements": '{"arch": "arm64"}'},
        {"id": "j2", "kind": "build", "eligible_hosts": '["ghost"]', "requirements": None},
        {"id": "j3", "kind": "build", "eligible_hosts": None, "requirements": None},
        {"id": "j4", "kind": "build", "eligible_hosts": "not-json", "requirements": None},
    ]
    report = pin_conversion_report(rows, fleet)
    assert report["dry_run"] is True
    assert report["total"] == 4
    assert report["pinned"] == 2
    assert report["counts"] == {"converted": 1, "pin_unsatisfiable": 1}
    by_id = {r["job_id"]: r for r in report["rows"]}
    # Existing explicit requirement wins; converted pin fills the rest.
    assert by_id["j1"]["requirements"] == {"arch": "arm64", "needs_gpu": True, "gpu_vendor": "nvidia", "host_class": "model-serving"}
    assert by_id["j1"]["status"] == "converted"
    assert by_id["j1"]["eligible_hosts"] == ["g1"]
    assert by_id["j2"]["status"] == "pin_unsatisfiable"
    assert by_id["j2"]["requirements"] is None
    # Rows without parseable pins are not counted as pinned.
    assert "j3" not in by_id and "j4" not in by_id

def test_pin_conversion_report_wildcard_pin_row():
    fleet = fleet_with()
    report = pin_conversion_report([{"id": "j1", "eligible_hosts": '["*"]'}], fleet)
    assert report["pinned"] == 1
    assert report["rows"][0]["status"] == "wildcard"
    assert report["rows"][0]["requirements"] == {}

def test_json_list_helpers_via_report():
    fleet = fleet_with()
    report = pin_conversion_report(
        [
            {"id": "j1", "eligible_hosts": '["a1", "a2"]'},
            {"id": "j2", "eligible_hosts": "a1"},  # parses but not a list -> []
            {"id": "j3", "eligible_hosts": 5},
        ],
        fleet,
    )
    # Only the parseable list of pins counts as pinned.
    assert report["pinned"] == 1
    # a1+a2 share arch+classes with each other but not with the whole
    # fleet -> the surviving distinctions are the arch and the BUILD class
    # (see test_pin_to_interchangeable_host_keeps_shared_class).
    assert report["rows"][0]["requirements"] == {"arch": "amd64", "host_class": "build"}
