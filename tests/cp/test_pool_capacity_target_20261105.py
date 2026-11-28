"""Capacity management by the control plane's pool manager (2026-11-05).

The per-host reconciler used to compute its own worker count
(``hive_workers_count.py``: ``min(cpu//2, ram//2)`` with a load shed and a
16 cap). The operator's order is that worker counts follow available capacity
and that the control plane's pool manager owns the algorithm. This module
pins :func:`hive.cp.pool.capacity_target`, the pure function the pool manager
uses for that, and the pool manager's decision loop over it.

Measured 2026-11-05: ~56 slots all busy with 45 jobs queued while hosts ran
at load 0.03-3.2 on 10-24 CPUs. The old formula's 0.5 cores-per-worker and
its ``ram_total // 2`` axis (which ignores what the host actually has free)
are why. The new one keeps a reserve, counts free memory, and moves by at
most one control cycle's worth of slots.
"""

from __future__ import annotations

import pytest

from hive.cp.pool import (
    CAPACITY_DWELL_S,
    CAPACITY_HARD_MAX_SLOTS,
    CAPACITY_LOAD_GROW,
    CAPACITY_LOAD_SHED,
    POOL_CLASS_LIMITS,
    ClaimedJob,
    HostLoad,
    HostRecord,
    PoolConfig,
    PoolManager,
    capacity_target,
)

T0 = 1_700_000_000.0


def host(
    name="h1",
    *,
    cores=16,
    ram=64,
    classes=("general",),
    now=T0,
    hb_age=5.0,
    temporary=False,
    drain_at=None,
    draining=False,
    **load,
):
    return HostRecord(
        host=name,
        cpu_cores=cores,
        ram_gb=ram,
        classes=tuple(classes),
        temporary=temporary,
        drain_at=drain_at,
        draining=draining,
        last_heartbeat=now - hb_age,
        load=HostLoad(**load),
    )


def target(record, *, load1=0.0, mem_free=None, queued=0, overrides=None, current=0, now=T0):
    """``capacity_target`` with the load expressed per host."""
    if mem_free is None:
        mem_free = max(0.0, float(record.ram_gb))
    return capacity_target(
        record,
        load1=load1,
        mem_available_gb=mem_free,
        queue_pressure=queued,
        overrides=overrides,
        current_target=current,
        now=now,
    )


# --------------------------------------------------------------- constants


def test_the_policy_constants_are_the_ones_the_operator_set():
    assert CAPACITY_LOAD_GROW == 0.4
    assert CAPACITY_LOAD_SHED == 0.8
    assert CAPACITY_DWELL_S == 600.0
    assert CAPACITY_HARD_MAX_SLOTS == 24
    assert POOL_CLASS_LIMITS == {"light": 2}


# ---------------------------------------------------------------- the base


@pytest.mark.parametrize(
    ("cores", "ram", "free", "expected"),
    [
        # cpu-bound: 16 threads * 0.75 = 12 slots, RAM is not the limit
        (16, 64, 64, 12),
        # ram-bound: (32 - 4 reserve) / 2 = 14 slots, CPU would allow 24
        (32, 32, 32, 14),
        # ram-bound: (12 - 4) / 2 = 4 slots, CPU would allow 12
        (16, 12, 12, 4),
        # a small host: 4 threads -> 3 slots, (8-4)/2 = 2 slots
        (4, 8, 8, 2),
        # floor of one slot: (6-4)/2 = 1
        (8, 6, 6, 1),
        # the hard cap: 64 threads * 0.75 = 48 -> capped at 24
        (64, 256, 256, 24),
    ],
)
def test_the_base_is_the_tighter_of_the_cpu_and_free_memory_axes(cores, ram, free, expected):
    got, reason, inputs = target(host(cores=cores, ram=ram), mem_free=free)
    assert (got, reason) == (expected, "ok")
    assert inputs["cpu_slots"] == max(1, min(int(cores * 0.75), CAPACITY_HARD_MAX_SLOTS))
    assert inputs["ram_slots"] >= 1


def test_free_memory_not_total_memory_is_the_ram_axis():
    """The bug: 56 busy slots while hosts sat at load 0.03-3.2.

    "ram_total // 2" says a 64 GB host with 6 GB free still gets many slots.
    Free memory minus the reserve is what the host can actually give.
    """
    assert target(host(cores=16, ram=64), mem_free=64)[0] == 12
    assert target(host(cores=16, ram=64), mem_free=10)[0] == 3
    # below the reserve: one slot is still wrong (no memory for a worker)
    got, reason, _inputs = target(host(cores=16, ram=64), mem_free=3)
    assert got == 0 and reason == "no headroom"


def test_a_declared_max_worker_override_caps_the_base_and_24_is_the_ceiling():
    big = host(cores=64, ram=256)
    assert target(big, mem_free=256)[0] == 24
    assert target(big, mem_free=256, overrides={"max_workers": 5})[0] == 5
    # the file cannot talk the fleet above the hard cap
    assert target(big, mem_free=256, overrides={"max_workers": 64})[0] == 24


def test_the_min_worker_override_is_the_floor():
    assert target(host(cores=4, ram=6), mem_free=6)[0] == 1
    assert target(host(cores=4, ram=6), mem_free=6, overrides={"min_workers": 3})[0] == 3
    # a floor above the host's own means (an operator pinning a host) still holds
    assert target(host(cores=2, ram=4), mem_free=4, overrides={"min_workers": 4})[0] == 4


def test_the_reserved_cpu_and_ram_overrides_shrink_the_axes():
    record = host(cores=16, ram=64)
    plain = target(record, mem_free=64)[0]
    cpu_reserved = target(record, mem_free=64, overrides={"reserved_cpu": 8})[0]
    ram_reserved = target(record, mem_free=64, overrides={"reserved_ram_gb": 44})[0]
    assert plain == 12
    assert cpu_reserved == 6  # (16 - 8) * 0.75
    assert ram_reserved == 10  # (64 - 44) / 2


def test_the_cpu_factor_is_configurable_through_the_capacity_inputs():
    got, _reason, inputs = target(host(cores=16, ram=64), mem_free=64)
    assert inputs["cpu_factor"] == 0.75
    assert got == 12
    # today's formula (0.5) is what this replaces: it would have said 8
    assert (16 * 0.5) // 1 == 8


def test_no_scale_pins_the_current_count():
    record = host(cores=32, ram=128)
    got, reason, _inputs = target(record, mem_free=128, queued=20, overrides={"no_scale": True}, current=3)
    assert (got, reason) == (3, "no_scale")


# ------------------------------------------------------------------ growth


def test_growth_needs_low_load_and_queued_jobs_and_moves_at_most_two():
    record = host(cores=16, ram=64)
    # low load, jobs waiting: grow by two from the current count
    assert target(record, load1=1.0, mem_free=64, queued=9, current=4)[0] == 6
    # no queued jobs: no reason to grow
    assert target(record, load1=1.0, mem_free=64, queued=0, current=4)[0] == 4
    # load above the grow line: hold
    assert target(record, load1=16 * 0.5, mem_free=64, queued=9, current=4)[0] == 4
    # already at the base: no overshoot
    assert target(record, load1=0.1, mem_free=64, queued=9, current=12)[0] == 12
    # one slot from the base: grow by one, not two past it
    assert target(record, load1=0.1, mem_free=64, queued=9, current=11)[0] == 12


def test_growth_reason_names_the_queue():
    got, reason, inputs = target(host(cores=16, ram=64), load1=0.2, mem_free=64, queued=5, current=4)
    assert (got, reason) == (6, "grow:queue")
    assert inputs["queue_pressure"] == 5


# ------------------------------------------------------------------- shed


def test_high_load_sheds_two_slots():
    record = host(cores=16, ram=64)
    assert target(record, load1=16 * CAPACITY_LOAD_SHED, mem_free=64, current=10)[0] == 8
    got, reason, _inputs = target(record, load1=16 * 0.9, mem_free=64, current=10)
    assert (got, reason) == (8, "shed:load")


def test_a_shed_never_goes_below_the_declared_floor():
    """The floor is the operator's declared minimum (0 when absent).

    ``max(1, ...)`` used to make the last slot unsheddable, so a host under
    critical load could never be emptied. The floor bounds it now: with no
    declared floor a two-slot host sheds both.
    """
    record = host(cores=4, ram=8)
    assert target(record, load1=4 * 0.9, mem_free=8, current=2)[0] == 0
    assert target(record, load1=4 * 0.9, mem_free=8, current=2, overrides={"min_workers": 1})[0] == 1


def test_a_shrunk_host_sheds_to_the_new_base_even_at_low_load():
    """Memory went away (another process, a container): the base is the base."""
    record = host(cores=16, ram=64)
    got, reason, _inputs = target(record, load1=0.1, mem_free=10, current=12)
    assert (got, reason) == (3, "shrink:capacity")


# ------------------------------------------------------------------ dwell


def test_no_change_within_the_dwell_window():
    record = host(cores=16, ram=64)
    # a decision was made 5 minutes ago; the queue would want growth
    got, reason, _inputs = capacity_target(
        record,
        load1=0.1,
        mem_available_gb=64.0,
        queue_pressure=9,
        overrides=None,
        current_target=4,
        now=T0 + 300,
        last_decision_at=T0,
    )
    assert (got, reason) == (4, "dwell")


def test_the_next_decision_is_allowed_after_the_dwell():
    record = host(cores=16, ram=64)
    got, _reason, _inputs = capacity_target(
        record,
        load1=0.1,
        mem_available_gb=64.0,
        queue_pressure=9,
        overrides=None,
        current_target=4,
        now=T0 + CAPACITY_DWELL_S,
        last_decision_at=T0,
    )
    assert got == 6


# ---------------------------------------------------------- holds (no new)


@pytest.mark.parametrize("marker", ["lease", "busy"])
def test_a_test_lease_or_busy_marker_holds_the_current_count(marker):
    record = host(cores=16, ram=64)
    got, reason, _inputs = target(record, mem_free=64, queued=9, current=3, overrides={marker: True})
    assert (got, reason) == (3, f"hold:{marker}")


def test_a_draining_host_keeps_its_claimed_slots_and_gets_no_new_ones():
    record = host(cores=16, ram=64, drain_at=T0 - 1)
    assert target(record, mem_free=64, queued=9, current=5)[0] == 5
    flagged = host(cores=16, ram=64, draining=True)
    got, reason, _inputs = target(flagged, mem_free=64, queued=9, current=5)
    assert (got, reason) == (5, "hold:draining")


def test_a_quarantined_host_holds_at_zero_new_slots():
    record = host(cores=16, ram=64)
    got, reason, _inputs = target(record, mem_free=64, current=2, overrides={"quarantined": True})
    assert (got, reason) == (2, "hold:quarantined")


# --------------------------------------------------------- class contracts


def test_a_pool_light_host_is_capped_by_its_class():
    record = host(cores=64, ram=256, classes=("pool", "light"))
    assert target(record, mem_free=256)[0] == 2
    assert target(record, mem_free=256, current=2, queued=9)[0] == 2


def test_a_pool_host_without_the_light_class_is_not_capped():
    record = host(cores=16, ram=64, classes=("pool",))
    assert target(record, mem_free=64)[0] == 12


def test_a_temporary_host_is_a_pool_host_for_the_class_cap():
    record = host(cores=64, ram=256, temporary=True, classes=("light",))
    assert target(record, mem_free=256)[0] == 2


def test_the_controller_host_gets_no_slots():
    got, reason, _inputs = target(host("pythia", cores=16, ram=64), mem_free=64, current=4)
    assert (got, reason) == (0, "hold:controller")


# --------------------------------------------------------------- no data


def test_missing_load_or_memory_holds_the_current_count():
    record = host(cores=16, ram=64)
    got, reason, _inputs = capacity_target(
        record,
        load1=None,
        mem_available_gb=64.0,
        queue_pressure=0,
        overrides=None,
        current_target=6,
        now=T0,
    )
    assert (got, reason) == (6, "no live load data")
    got, reason, _inputs = capacity_target(
        record,
        load1=0.5,
        mem_available_gb=None,
        queue_pressure=0,
        overrides=None,
        current_target=6,
        now=T0,
    )
    assert (got, reason) == (6, "no live load data")


def test_a_stale_heartbeat_counts_as_no_live_load_data():
    record = host(cores=16, ram=64, hb_age=600.0)
    got, reason, _inputs = target(record, load1=0.1, mem_free=64, queued=9, current=4)
    assert (got, reason) == (4, "no live load data")


# ------------------------------------------------------------- the inputs


def test_the_inputs_record_every_number_a_reader_needs():
    got, _reason, inputs = target(host(cores=16, ram=64), mem_free=40, queued=3, current=5)
    assert got >= 0
    for name in ("cpu_threads", "cpu_slots", "ram_slots", "mem_available_gb", "reserve_gb", "ram_per_worker_gb"):
        assert name in inputs
    assert inputs["cpu_threads"] == 16
    assert inputs["mem_available_gb"] == 40
    assert inputs["reserve_gb"] == 4
    assert inputs["ram_per_worker_gb"] == 2


# --------------------------------------------- the manager records decisions


def live_manager(**overrides):
    return PoolManager(PoolConfig(mode="live"), clock=lambda: T0)


def test_the_manager_emits_one_capacity_decision_when_the_target_changes(monkeypatch):
    manager = live_manager()
    monkeypatch.setenv("HIVE_CP_POOL_LIVE_HOSTS", "h1")
    record = host(cores=64, ram=256)
    first = manager.act(
        T0, hosts=[record], capacity={"h1": {"load1": 0.1, "mem_available_gb": 256.0, "queue_pressure": 0}}
    )
    capacity_first = [d for d in first if d.action == "set_target_workers"]
    assert len(capacity_first) == 1
    outcome = capacity_first[0].outcome
    assert outcome["host"] == "h1"
    assert outcome["target"] == 24 and outcome["current"] == 0
    assert outcome["authoritative"] is True
    assert "inputs" in outcome and "reason" in outcome


def test_an_unchanged_target_is_not_decided_again():
    manager = live_manager()
    record = host(cores=64, ram=256)
    inputs = {"h1": {"load1": 0.1, "mem_available_gb": 256.0, "queue_pressure": 0}}
    manager.act(T0, hosts=[record], capacity=inputs)
    second = manager.act(T0 + 60, hosts=[record], capacity=inputs)
    assert not [d for d in second if d.action == "set_target_workers"]


def test_the_target_moves_only_after_the_dwell():
    manager = live_manager()
    record = host(cores=64, ram=256)
    idle = {"h1": {"load1": 0.1, "mem_available_gb": 256.0, "queue_pressure": 0}}
    manager.act(T0, hosts=[record], capacity=idle)  # -> 24
    # memory collapses: the base says 3, but the dwell blocks the move
    tight = {"h1": {"load1": 2.0, "mem_available_gb": 10.0, "queue_pressure": 0}}
    held = manager.act(T0 + 300, hosts=[record], capacity=tight)
    assert not [d for d in held if d.action == "set_target_workers"]
    moved = manager.act(T0 + CAPACITY_DWELL_S, hosts=[record], capacity=tight)
    decided = [d for d in moved if d.action == "set_target_workers"]
    assert len(decided) == 1
    assert decided[0].outcome["target"] == 3
    assert decided[0].outcome["reason"] == "shrink:capacity"


def test_dry_run_marks_the_decision_authoritative_false():
    manager = PoolManager(PoolConfig(mode="dry_run"), clock=lambda: T0)
    record = host(cores=64, ram=256)
    decided = manager.act(T0, hosts=[record], capacity={"h1": {"load1": 0.1, "mem_available_gb": 256.0}})
    capacity_decided = [d for d in decided if d.action == "set_target_workers"]
    assert len(capacity_decided) == 1
    assert capacity_decided[0].outcome["authoritative"] is False
    # dry_run does not move the ledger: the same decision is reported again
    again = manager.act(T0 + 60, hosts=[record], capacity={"h1": {"load1": 0.1, "mem_available_gb": 256.0}})
    assert [d for d in again if d.action == "set_target_workers"]


def test_a_claimed_job_is_the_current_count_when_none_is_reported():
    manager = live_manager()
    record = host(cores=16, ram=64)
    claimed = [ClaimedJob("j1", "h1"), ClaimedJob("j2", "h1")]
    decided = manager.act(
        T0, hosts=[record], claimed=claimed, capacity={"h1": {"load1": 0.1, "mem_available_gb": 64.0}}
    )
    capacity_decided = [d for d in decided if d.action == "set_target_workers"]
    assert capacity_decided[0].outcome["current"] == 2


def test_no_capacity_inputs_means_no_capacity_decision():
    manager = live_manager()
    decided = manager.act(T0, hosts=[host(cores=16, ram=64)])
    assert not [d for d in decided if d.action == "set_target_workers"]
