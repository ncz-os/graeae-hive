from hive.cp.placer import (
    HostCapabilities,
    HostClass,
    HostState,
    Job,
    Reason,
    Requirement,
    RouteState,
    Scheduler,
    capability_match,
)


def amd(host, slots=2, **kw):
    caps = HostCapabilities(
        host=host, arch="amd64", cores=16, ram_gb=64, classes=frozenset({HostClass.BUILD, HostClass.GENERAL}), **kw
    )
    return HostState(caps=caps, slots=slots)


def arm(host, slots=2, **kw):
    caps = HostCapabilities(
        host=host, arch="arm64", cores=8, ram_gb=16, classes=frozenset({HostClass.BUILD, HostClass.GENERAL}), **kw
    )
    return HostState(caps=caps, slots=slots)


def gpu(host, slots=2):
    caps = HostCapabilities(
        host=host,
        arch="amd64",
        cores=24,
        ram_gb=128,
        gpu="nvidia",
        classes=frozenset({HostClass.MODEL_SERVING, HostClass.GENERAL}),
        model_routes=frozenset({"qwen-local"}),
    )
    return HostState(caps=caps, slots=slots)


def test_capability_match_rejects_wrong_arch_and_missing_gpu():
    ok, why = capability_match(Requirement(arch="arm64"), amd("a").caps)
    assert not ok and "arch" in why
    ok, why = capability_match(Requirement(needs_gpu=True), amd("a").caps)
    assert not ok and "gpu" in why
    ok, _ = capability_match(Requirement(needs_gpu=True, min_ram_gb=100), gpu("g").caps)
    assert ok


def test_places_arm_image_build_only_on_arm_host():
    s = Scheduler([amd("x1"), arm("pi1")])
    s.submit(Job("j1", "repoA", requirement=Requirement(arch="arm64", host_class=HostClass.BUILD)))
    d = s.place(now=0)
    assert d[0].host == "pi1"


def test_unsatisfiable_requirement_has_a_reason_not_silence():
    s = Scheduler([amd("x1")])
    s.submit(Job("j1", "repoA", requirement=Requirement(needs_npu=True)))
    assert s.place(now=0) == []
    e = s.explain("j1")
    assert e.reason == Reason.NO_HOST_MATCHES
    assert "no npu" in e.detail


def test_reoffer_on_failure_goes_to_a_different_host():
    s = Scheduler([amd("x1", slots=1), amd("x2", slots=1)])
    s.submit(Job("j1", "repoA"))
    first = s.place(now=0)[0].host
    s.report("j1", ok=False, now=10)
    second = s.place(now=20)[0].host
    assert first != second
    assert s.running["j1"][1] == second


def test_job_that_failed_everywhere_is_explained_not_stuck_silently():
    s = Scheduler([amd("x1", slots=1)])
    s.submit(Job("j1", "repoA"))
    s.place(now=0)
    s.report("j1", ok=False, now=1)
    assert s.place(now=2) == []
    assert s.explain("j1").reason == Reason.ALL_MATCHING_HOSTS_FAILED


def test_host_backoff_after_repeated_failures_then_recovers():
    s = Scheduler([amd("bad", slots=1)])
    s.submit(Job("j0", "repoA"))
    s.submit(Job("j1", "repoA"))
    s.place(now=0)
    s.report("j0", ok=False, now=1)  # 1st host-fault failure
    s.place(now=2)
    s.report("j1", ok=False, now=3)  # 2nd -> quarantine
    assert s.hosts["bad"].consecutive_failures == 2
    assert s.hosts["bad"].quarantined_until > 3
    s.admit_host(amd("good", slots=1))
    s.submit(Job("fresh", "repoB"))
    d = s.place(now=4)
    assert all(x.host != "bad" for x in d) and d
    # the job that failed on 'bad' was re-offered to the newly admitted host
    assert s.explain("j0").host == "good"
    # after the quarantine window the host is offered work again
    s.hosts["good"].in_flight = s.hosts["good"].slots
    s.submit(Job("later", "repoB"))
    d = s.place(now=s.hosts["bad"].quarantined_until + 1)
    assert any(x.host == "bad" and x.job_id in ("fresh", "later") for x in d)


def test_fairness_round_robin_across_tenants():
    s = Scheduler([amd("x1", slots=1)])
    for i in range(6):
        s.submit(Job(f"a{i}", "busy-repo", priority=5, submitted_at=i))
    s.submit(Job("b0", "quiet-repo", priority=5, submitted_at=100))
    order = []
    for t in range(7):
        d = s.place(now=t)
        assert len(d) == 1
        order.append(d[0].job_id)
        s.report(d[0].job_id, ok=True, now=t)
    # the quiet repo's single job runs within the first two placements, not last
    assert order.index("b0") <= 1


def test_high_priority_can_preempt_fairness_pick():
    s = Scheduler([amd("x1", slots=1)], priority_preempt_delta=3)
    s.submit(Job("low", "repoA", priority=2))
    s.submit(Job("urgent", "repoB", priority=9))
    s._deficit["repoA"] = 100  # repoA is "owed" a lot of service
    d = s.place(now=0)
    assert d[0].job_id == "urgent"


def test_model_route_saturation_blocks_placement_and_is_explained():
    s = Scheduler([gpu("g1", slots=4)], routes=[RouteState("qwen-local", concurrency=1)])
    s.submit(Job("r1", "repoA", requirement=Requirement(model_route="qwen-local")))
    s.submit(Job("r2", "repoA", requirement=Requirement(model_route="qwen-local")))
    d = s.place(now=0)
    assert [x.job_id for x in d] == ["r1"]
    assert s.explain("r2").reason == Reason.ROUTE_SATURATED
    s.report("r1", ok=True, now=1)
    assert [x.job_id for x in s.place(now=2)] == ["r2"]


def test_route_rate_limited_until_window_passes():
    r = RouteState("deepseek", concurrency=4, saturated_until=1000)
    s = Scheduler([amd("x1")], routes=[r])
    s.submit(Job("j", "repoA", requirement=Requirement(model_route="deepseek")))
    assert s.place(now=500) == []
    assert s.place(now=1001) != []


def test_temporary_host_not_offered_job_longer_than_its_lifetime():
    tmp = amd("tmp1", temporary=True)
    tmp.drain_at = 1000
    s = Scheduler([tmp])
    s.submit(Job("long", "repoA", requirement=Requirement(expected_runtime_s=5000)))
    assert s.place(now=0) == []
    assert s.explain("long").reason == Reason.TEMP_HOST_TOO_SHORT
    s.submit(Job("short", "repoA", requirement=Requirement(expected_runtime_s=100)))
    assert [d.job_id for d in s.place(now=0)] == ["short"]


def test_permanent_host_preferred_over_temporary_when_both_fit():
    s = Scheduler([amd("tmp", temporary=True), amd("perm")])
    s.submit(Job("j", "repoA"))
    assert s.place(now=0)[0].host == "perm"


def test_removing_a_vanished_host_requeues_its_jobs_without_attempt_penalty():
    s = Scheduler([amd("tmp", slots=1, temporary=True), amd("perm", slots=1)])
    s.submit(Job("j1", "repoA"))
    s.submit(Job("j2", "repoA"))
    s.place(now=0)
    victim = [jid for jid, (_, h) in s.running.items() if h == "tmp"][0]
    requeued = s.remove_host("tmp", now=1)
    assert [j.id for j in requeued] == [victim]
    assert requeued[0].attempts == 0 and "tmp" in requeued[0].failed_hosts
    s.report([jid for jid in s.running][0], ok=True, now=2)
    assert s.place(now=3)[0].host == "perm"


def test_draining_host_receives_nothing():
    s = Scheduler([amd("x1")])
    s.drain_host("x1", now=0)
    s.submit(Job("j", "repoA"))
    assert s.place(now=0) == []
    assert s.explain("j").reason == Reason.HOSTS_DRAINING


def test_exclusive_job_waits_for_idle_host():
    s = Scheduler([amd("x1", slots=4)])
    s.submit(Job("bg", "repoA"))
    s.submit(Job("kbuild", "kernel", requirement=Requirement(exclusive=True, min_ram_gb=32)))
    d = s.place(now=0)
    assert [x.job_id for x in d] == ["bg"]
    assert s.explain("kbuild").reason == Reason.EXCLUSIVE_BUSY
    s.report("bg", ok=True, now=1)
    assert [x.job_id for x in s.place(now=2)] == ["kbuild"]
    # nothing else lands while the exclusive job runs
    s.submit(Job("bg2", "repoA"))
    assert s.place(now=3) == []


def test_legacy_eligible_hosts_pin_is_honoured_but_explained_when_unsatisfiable():
    s = Scheduler([amd("x1"), amd("x2")])
    s.submit(Job("pinned", "repoA", eligible_hosts={"gone-host"}))
    assert s.place(now=0) == []
    assert s.explain("pinned").reason == Reason.LEGACY_PIN_UNSATISFIABLE


def test_job_fault_failure_does_not_quarantine_host():
    s = Scheduler([amd("x1", slots=1)])
    for i in range(3):
        s.submit(Job(f"j{i}", "r"))
    for t in range(3):
        d = s.place(now=t)
        s.report(d[0].job_id, ok=False, now=t, host_fault=False)
    assert s.hosts["x1"].consecutive_failures == 0
    assert s.hosts["x1"].quarantined_until == 0


def test_hardware_id_pins_to_specific_test_machine():
    t1 = HostState(
        HostCapabilities("t1", "arm64", 4, 8, classes=frozenset({HostClass.TEST}), hardware_id="rpi5-a", temporary=True)
    )
    t2 = HostState(
        HostCapabilities("t2", "arm64", 4, 8, classes=frozenset({HostClass.TEST}), hardware_id="rpi5-b", temporary=True)
    )
    s = Scheduler([t1, t2])
    s.submit(Job("hw", "fleet", requirement=Requirement(hardware_id="rpi5-b", host_class=HostClass.TEST)))
    assert s.place(now=0)[0].host == "t2"
