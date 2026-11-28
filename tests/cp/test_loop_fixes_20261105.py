"""Control-loop fixes (operator 2026-11-05: get the loops working, directly).

* INBOX 34: a loop whose decider leaves a write open (pool_manager live, no executor) used to make the
  NEXT step's BEGIN fail ("cannot start a transaction within a transaction") and kill the whole tick.
* verifier/deployer (decider-less ALIVE loops) heartbeat every tick, not once an hour.
* INBOX 38: the placer never offers a job that names a worker kind other than zeroclaw (codex, opencode).
"""

from __future__ import annotations

import sys
from pathlib import Path

from hive.cp import runner

sys.path.insert(0, str(Path(__file__).parent))
from test_runner import FakeBus, _query, _set_mode, bus_rows  # noqa: E402
from test_runner import db as _runner_db  # noqa: E402

NOW = 1_800_000_000.0


def _db(tmp_path):
    return _runner_db.__wrapped__(tmp_path)


def _tick(db_path, bus_url, now=NOW):
    return runner.tick(connection=runner.sqlite_connection(str(db_path)), bus_url=bus_url, now=now)


def test_a_decider_that_leaves_a_write_open_does_not_kill_the_tick(tmp_path, monkeypatch):
    db_path = _db(tmp_path)
    _set_mode(db_path, "pool_manager", "live")

    async def leaky(conn, rows, *, now, bus=None):
        await conn.execute("UPDATE loop_control SET actions_per_hour = actions_per_hour WHERE loop = 'pool_manager'")
        return [
            {
                "job_id": "pool-host-hydra",
                "rule": "capacity",
                "action": "set_target_workers",
                "tier": "automatic",
                "inputs": {"host": "hydra", "target": 2},
                "outcome": {"would_set": True},
            }
        ], None

    monkeypatch.setitem(runner.DECIDERS, "pool_manager", leaky)
    with FakeBus(bus_rows()) as bus:
        report = _tick(db_path, bus.url)
    assert "pool_manager" in report["loops"]
    assert "error" not in report["loops"]["pool_manager"], report["loops"]["pool_manager"]
    assert _query(db_path, "select count(*) from decisions where loop='pool_manager'")[0][0] >= 1
    # the other loops still ticked
    assert "disposition" in report["loops"]


def test_a_loop_that_raises_is_contained_and_the_rest_tick(tmp_path, monkeypatch):
    db_path = _db(tmp_path)
    _set_mode(db_path, "pool_manager", "dry_run")

    async def boom(conn, rows, *, now, bus=None):
        raise RuntimeError("decider bug")

    monkeypatch.setitem(runner.DECIDERS, "pool_manager", boom)
    with FakeBus(bus_rows()) as bus:
        report = _tick(db_path, bus.url)
    assert "decider bug" in report["loops"]["pool_manager"]["error"]
    assert "disposition" in report["loops"] and "error" not in report["loops"]["disposition"]


def test_decider_less_loops_heartbeat_every_tick(tmp_path):
    db_path = _db(tmp_path)
    for loop in ("deployer",):
        _set_mode(db_path, loop, "dry_run")
    with FakeBus(bus_rows()) as bus:
        _tick(db_path, bus.url, now=NOW)
        first = dict(
            _query(db_path, "select loop, heartbeat_at from loop_control where loop in ('verifier','deployer')")
        )
        _tick(db_path, bus.url, now=NOW + 120)
        second = dict(
            _query(db_path, "select loop, heartbeat_at from loop_control where loop in ('verifier','deployer')")
        )
    for loop in ("deployer",):
        assert second[loop] > first[loop], (loop, first, second)
    # still ONE not_implemented observation an hour, not one per tick
    assert _query(db_path, "select count(*) from decisions where loop='deployer' and rule='not_implemented'")[0][0] == 1


def test_kind_pinned_helper():
    assert runner._kind_pinned({"eligible_kinds": ["codex"]})
    assert runner._kind_pinned({"eligible_kinds": ["zeroclaw", "opencode"]})
    assert not runner._kind_pinned({"eligible_kinds": ["zeroclaw"]})
    assert not runner._kind_pinned({"eligible_kinds": []})
    assert not runner._kind_pinned({})
