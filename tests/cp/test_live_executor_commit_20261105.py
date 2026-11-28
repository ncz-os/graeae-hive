"""An executed live action is committed before the observations are recorded (2026-11-05).

Review of ``hv/cp-live-executor-r2-20261105``: ``execute`` wrote the live row
for a requeue the bus had already performed on the shared connection and left
it uncommitted until the end of the tick. The recorder for the remaining
observations rolls the connection back when it raises, which would wipe the
live row; the next tick then sees no cooldown and requeues the same job again.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from hive.cp import bus_client, runner

sys.path.insert(0, str(Path(__file__).parent))
from test_live_executor_r3_20261105 import ACTOR, NOW, FakeBusClient, _tick, _unproductive_row  # noqa: E402
from test_runner import FakeBus, _query, _set_mode, bus_rows  # noqa: E402
from test_runner import db as _runner_db  # noqa: E402


@pytest.fixture
def db(tmp_path):
    return _runner_db.__wrapped__(tmp_path)


def test_an_executed_row_survives_a_failing_observation_recorder(db, monkeypatch):
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=5)
    client = FakeBusClient()

    async def exploding(conn, loop, decisions, **kwargs):
        await conn.rollback()
        raise RuntimeError("the observation recorder failed")

    monkeypatch.setattr(runner, "record_decisions", exploding)
    with FakeBus(bus_rows() + [_unproductive_row("cm1")]) as bus:
        _tick(db, bus.url, client)
        _tick(db, bus.url, client, now=NOW + 60)  # inside the cooldown
    assert [call["job_id"] for call in client.calls] == ["cm1"], client.calls
    live = _query(db, "SELECT COUNT(*) FROM decisions WHERE job_id = 'cm1' AND mode = 'live'")[0][0]
    assert live == 1
