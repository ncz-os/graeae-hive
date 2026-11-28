"""The pool manager's slot target gets an executor that writes what the fleet reads (DOCTOR-RETIREMENT.md row 25).

The doctor's ``refresh_model_load`` / ``doctor_elastic`` scaled its own review
and fix slots with the backlog (``scaled(base, per, ceiling)``) and read the
running jobs per model from the bus. In the control plane the per-host slot
target (``hive.cp.pool.slot_target``: hard zeros for a controller, a running
build, a lost heartbeat, a draining host or a full disk, then disk / RAM /
load shedding on the static ceiling) was decided every tick and applied by
nobody; the backlog-following growth lives in ``capacity_target``
(``queue_pressure``). This file pins the doctor's elastic rule and the pool's
slot rule on realistic host rows, then the port: ``set_slot_target`` carries a
host key, its handler writes ``pool_host_ledger.slot_target`` (the table
``GET /v1/cp/capacity`` serves), the decide reads the applied target back so
the same target twice is no decision, and the handler refuses an unchanged
one. Off by default: ``HIVE_CP_LIVE_ACTIONS_POOL_MANAGER=set_slot_target``.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.bus.routers import cp_capacity
from hive.cp import action_coverage, bus_client, live_pool, live_registry, pool, runner
from hive.cp.pool import HostLoad, HostRecord, PoolConfig, PoolManager
from hive.cp.store import cp_connection
from hive.workers import doctor_elastic

NOW = 1_794_436_800.0


def _env(tmp_path):
    return {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}


def _record(host="hydra", **over) -> HostRecord:
    base = {
        "host": host,
        "cpu_cores": 32,
        "ram_gb": 128.0,
        "classes": ("build", "general"),
        "gpus": 0,
        "last_heartbeat": NOW - 20,
        "load": HostLoad(load_1min=4.0, ram_used_pct=35.0, disk_pct=54.0, build_busy=""),
    }
    base.update(over)
    return HostRecord(**base)


# ---------------------------------------------------------------------------
# the doctor's elastic rule, imported, and the pool's slot rule (characterisation)
# ---------------------------------------------------------------------------


def test_the_doctor_elastic_limits_follow_the_backlog(monkeypatch):
    monkeypatch.setattr(doctor_elastic, "ENABLED", True)
    doctor_elastic.set_backlog(0)
    assert doctor_elastic.scaled(3, 3, 10) == 3  # a quiet board gets the base
    doctor_elastic.set_backlog(9)
    assert doctor_elastic.scaled(3, 3, 10) == 6  # one slot per three open rows
    doctor_elastic.set_backlog(90)
    assert doctor_elastic.scaled(3, 3, 10) == 10  # never above the ceiling
    assert doctor_elastic.scaled(4, 3, 4) == 4  # a ceiling at the base pins it
    doctor_elastic.set_backlog(0)


def test_the_capacity_target_is_where_the_backlog_grows_the_fleet():
    """The port of "slots follow the backlog": queued work grows the host, an idle queue does not."""
    record = _record()
    grow, reason, _inputs = pool.capacity_target(
        record, load1=2.0, mem_available_gb=80.0, queue_pressure=5, overrides={}, current_target=4, now=NOW
    )
    assert (grow, reason) == (6, "grow:queue")
    hold, reason, _inputs = pool.capacity_target(
        record, load1=2.0, mem_available_gb=80.0, queue_pressure=0, overrides={}, current_target=4, now=NOW
    )
    assert (hold, reason) == (4, "ok")


@pytest.mark.parametrize(
    ("over", "expected"),
    [
        ({}, (16, "ok")),
        ({"controller": True}, (0, "controller")),
        ({"load": HostLoad(load_1min=1.0, build_busy="bitbake")}, (0, "build_busy")),
        ({"last_heartbeat": 0.0}, (0, "no_heartbeat")),
        ({"last_heartbeat": NOW - 3600}, (0, "heartbeat_lost")),
        ({"draining": True}, (0, "draining")),
        ({"load": HostLoad(disk_pct=96.0)}, (0, "disk_full")),
        ({"load": HostLoad(disk_pct=88.0)}, (8, "disk_pressure")),
        ({"load": HostLoad(ram_used_pct=92.0)}, (8, "ram_pressure")),
        ({"load": HostLoad(load_1min=32.0 * 0.85)}, (15, "load_shed")),
        ({"load": HostLoad(load_1min=32.0 * 1.6)}, (14, "load_shed")),
    ],
)
def test_the_slot_rule_on_a_realistic_host(over, expected):
    assert pool.slot_target(_record(**over), PoolConfig(), NOW) == expected


# ---------------------------------------------------------------------------
# the decide: a host key, and the applied target read back
# ---------------------------------------------------------------------------


def _slot_decisions(manager: PoolManager, record: HostRecord):
    return [d for d in manager.act(now=NOW, hosts=[record], claimed=[], routes=[]) if d.action == "set_slot_target"]


def test_a_slot_decision_carries_the_host_key_and_the_target():
    manager = PoolManager(PoolConfig(mode="dry_run"))
    (decision,) = _slot_decisions(manager, _record())
    assert decision.job_id == "host:hydra"
    assert decision.outcome == {"slots_target": 16, "reason": "ok"}
    assert decision.to_row()["job_id"] == "host:hydra"


def test_the_applied_target_read_back_makes_the_same_target_no_decision():
    manager = PoolManager(PoolConfig(mode="live"))
    manager.restore_ledger([{"host": "hydra", "slot_target": 16, "slot_reason": "ok"}])
    assert _slot_decisions(manager, _record()) == []
    # a different applied target is decided again, naming the previous one
    changed = PoolManager(PoolConfig(mode="live"))
    changed.restore_ledger([{"host": "hydra", "slot_target": 8, "slot_reason": "disk_pressure"}])
    (decision,) = _slot_decisions(changed, _record())
    assert decision.inputs["previous"] == 8 and decision.outcome["slots_target"] == 16


def test_restore_ledger_ignores_a_row_without_a_slot_target():
    manager = PoolManager(PoolConfig(mode="live"))
    manager.restore_ledger([{"host": "hydra", "capacity_target": 6, "capacity_decided_at": NOW}])
    assert manager._ledger["hydra"].last_target is None  # noqa: SLF001 - the ledger is the fact under test
    assert manager._ledger["hydra"].capacity_target == 6  # noqa: SLF001


# ---------------------------------------------------------------------------
# the handler: the ledger the fleet reads, written once per change
# ---------------------------------------------------------------------------


def _entry(host="hydra", target=16, reason="ok", **inputs):
    return {
        "job_id": f"host:{host}",
        "rule": "slot_target",
        "action": "set_slot_target",
        "tier": "automatic",
        "inputs": {"host": host, "previous": None, **inputs},
        "outcome": {"slots_target": target, "reason": reason},
    }


async def _ledger(env):
    async with cp_connection(env) as conn:
        return await live_pool.read_slot_targets(conn), await runner.pool_ledger_rows(conn)


def test_set_slot_target_writes_the_ledger_once_and_refuses_the_same_target_again(tmp_path, monkeypatch):
    env = _env(tmp_path)
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            # a capacity row the reconciler already reads: the slot columns are added beside it
            await runner.save_pool_ledger(
                conn, [{"host": "hydra", "capacity_target": 6, "capacity_decided_at": NOW}], now=NOW
            )
            await conn.commit()
        first = await live_pool.set_slot_target(None, _entry(), {})
        slots, rows = await _ledger(env)
        try:
            await live_pool.set_slot_target(None, _entry(), {})
        except live_registry.Refused as refusal:
            second = str(refusal)
        else:
            second = "executed"
        third = await live_pool.set_slot_target(None, _entry(target=8, reason="disk_pressure"), {})
        after, _rows = await _ledger(env)
        return first, slots, rows, second, third, after

    first, slots, rows, second, third, after = asyncio.run(go())
    assert first["applied"] is True and first["slot_target"] == 16
    assert slots["hydra"]["slot_target"] == 16 and slots["hydra"]["slot_reason"] == "ok"
    # the runner's ledger read carries both the capacity facts and the applied slot target
    assert rows == [
        {
            "host": "hydra",
            "capacity_target": 6,
            "capacity_decided_at": NOW,
            "slot_target": 16,
            "slot_reason": "ok",
            "slot_decided_at": slots["hydra"]["slot_decided_at"],
        }
    ]
    assert second == "unchanged"
    assert third["slot_target"] == 8
    assert after["hydra"]["slot_target"] == 8 and after["hydra"]["slot_reason"] == "disk_pressure"


def test_the_capacity_write_keeps_the_applied_slot_target(tmp_path):
    env = _env(tmp_path)

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            await live_pool.write_slot_target(conn, "hydra", 16, "ok", now=NOW)
            await runner.save_pool_ledger(
                conn, [{"host": "hydra", "capacity_target": 7, "capacity_decided_at": NOW + 1}], now=NOW + 1
            )
            await conn.commit()
            return await runner.pool_ledger_rows(conn)

    (row,) = asyncio.run(go())
    assert (row["capacity_target"], row["slot_target"]) == (7, 16)


@pytest.mark.parametrize(
    ("entry", "row", "reason"),
    [
        (_entry(host=""), {}, "no_host"),
        ({**_entry(), "outcome": {"reason": "ok"}}, {}, "no_target"),
        ({**_entry(), "outcome": {"slots_target": -1, "reason": "ok"}}, {}, "no_target"),
        ({**_entry(), "outcome": {"slots_target": 16}}, {}, "no_reason"),
        (_entry(), {"repo": "etlantis"}, bus_client.LANE_B_REASON),
        (_entry(), {"lane_b_excluded": True}, bus_client.LANE_B_REASON),
    ],
)
def test_the_handler_refuses_what_it_cannot_prove(entry, row, reason):
    with pytest.raises(live_registry.Refused, match=reason):
        asyncio.run(live_pool.set_slot_target(None, entry, row))


# ---------------------------------------------------------------------------
# what the fleet reads
# ---------------------------------------------------------------------------


def test_the_capacity_endpoints_carry_the_applied_slot_target(tmp_path, monkeypatch):
    env = _env(tmp_path)
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            await runner.save_pool_ledger(
                conn, [{"host": "hydra", "capacity_target": 6, "capacity_decided_at": NOW}], now=NOW
            )
            await conn.commit()
        before = await cp_capacity.get_cp_capacity_host("hydra")
        async with cp_connection(env) as conn:
            await live_pool.write_slot_target(conn, "hydra", 0, "disk_full", now=NOW + 5)
        listing = await cp_capacity.list_cp_capacity()
        after = await cp_capacity.get_cp_capacity_host("hydra")
        return before, listing, after

    before, listing, after = asyncio.run(go())
    # before the executor wrote anything the reconciler's payload is byte-for-byte what it was
    assert "slot_target" not in before and before["target_workers"] == 6
    assert listing["rows"][0]["slot_target"] == 0 and listing["rows"][0]["slot_reason"] == "disk_full"
    # the reconciler's contract is unchanged; the slot target is beside it
    assert after["target_workers"] == 6 and after["slot_target"] == 0 and after["slot_reason"] == "disk_full"
    assert after["slot_updated_at"].endswith("Z")


# ---------------------------------------------------------------------------
# off by default; registered; classified
# ---------------------------------------------------------------------------


def test_the_handler_is_registered_but_not_allowed_by_default():
    assert live_registry.handler_for("pool_manager", "set_slot_target") is live_pool.set_slot_target
    assert bus_client.live_actions({}, loop="pool_manager") == frozenset()
    assert "set_slot_target" in bus_client.live_actions(
        {"HIVE_CP_LIVE_ACTIONS_POOL_MANAGER": "set_slot_target"}, loop="pool_manager"
    )
    assert action_coverage.classify("pool_manager", "set_slot_target") == "handler"
    assert ("pool_manager", "set_slot_target") not in action_coverage.APPLIED_IN_TICK
    assert not action_coverage.is_observation("pool_manager", "set_slot_target")


def test_the_pool_tick_decides_a_slot_target_only_when_it_differs_from_the_applied_one(tmp_path):
    env = _env(tmp_path)
    hosts = {
        "count": 1,
        "hosts": [
            {
                "host": "hydra",
                "urn": "urn:agent:system:hydra:watcher",
                "status": "online",
                "last_heartbeat": NOW - 5,
                "cpu_threads": 32,
                "ram_gb": 128,
                "arch": "amd64",
                "gpus": [],
                "load_1min": 4.0,
                "ram_used_pct": 35.0,
            }
        ],
    }

    async def tick(conn):
        bus = runner.BusReads(
            [], base_url="http://bus.invalid", hosts_fetcher=lambda _u: hosts, agents_fetcher=lambda _u: []
        )
        decisions, _failure = await runner.decide_pool_manager(conn, [], now=NOW, bus=bus)
        return [d for d in decisions if d["action"] == "set_slot_target"]

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            # the manager decides nothing while its loop is off; dry_run is the first rung
            await conn.execute(
                "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
                "VALUES ('pool_manager', 'dry_run', 10, 0, 0)"
            )
            await conn.commit()
            first = await tick(conn)
            target = first[0]["outcome"]["slots_target"]
            await live_pool.write_slot_target(conn, "hydra", target, first[0]["outcome"]["reason"], now=NOW)
            second = await tick(conn)
            return first, second

    first, second = asyncio.run(go())
    assert len(first) == 1 and first[0]["job_id"] == "host:hydra"
    assert second == []
