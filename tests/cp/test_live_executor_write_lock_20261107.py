"""HCP-17: a live bus call never runs while the tick holds the store write lock (2026-11-07).

``execute_live`` opens the loop tick with ``_begin_tick`` (``BEGIN IMMEDIATE``)
and, before this fix, kept that transaction open across the FIRST handler
call: the HTTP admin client has a 15 s timeout, so every live tick could hold
the SQLite write lock for up to 15 s per loop while it waited on the bus. Any
other writer of the same file (the bus's ``POST /v1/admin/cp/approve``,
``PUT /v1/cp/loops``) saw ``database is locked`` in that window.

Reproduced here with a real file: the fake client's ``requeue`` tries a write
from a second connection with no busy wait. Before the fix it raised
``sqlite3.OperationalError: database is locked``; after it, the write lands.
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path
from unittest import mock

import pytest

from hive.cp import bus_client, live_executor, sweep_kit

sys.path.insert(0, str(Path(__file__).parent))
from test_live_executor_r3_20261105 import ACTOR, NOW, _tick, _unproductive_row  # noqa: E402
from test_runner import FakeBus, _query, _set_mode, bus_rows  # noqa: E402
from test_runner import db as _runner_db  # noqa: E402


@pytest.fixture
def db(tmp_path):
    return _runner_db.__wrapped__(tmp_path)


class LockProbeClient:
    """Requeues, and while "on the wire" writes the store from another connection."""

    def __init__(self, path):
        self.path = path
        self.calls: list[str] = []
        self.probe_errors: list[str] = []

    def requeue(self, job_id, reason, *, failed_hosts=(), avoid_models=None, **kwargs):
        self.calls.append(job_id)
        other = sqlite3.connect(self.path, timeout=0)
        try:
            other.execute("CREATE TABLE IF NOT EXISTS lock_probe (n INTEGER)")
            other.execute("INSERT INTO lock_probe VALUES (1)")
            other.commit()
        except sqlite3.OperationalError as exc:
            self.probe_errors.append(str(exc))
        finally:
            other.close()
        return {"ok": [job_id]}


def test_no_live_call_runs_inside_the_write_lock(db, monkeypatch):
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=5)
    client = LockProbeClient(db)
    with FakeBus(bus_rows() + [_unproductive_row("wl1"), _unproductive_row("wl2")]) as bus:
        _tick(db, bus.url, client, now=NOW)
    assert client.calls, "the tick made no live call; the probe proved nothing"
    assert client.probe_errors == [], client.probe_errors
    assert _query(db, "SELECT COUNT(*) FROM lock_probe")[0][0] == len(client.calls)
    # the bookkeeping is intact: every executed call has its live row and the budget counted it
    live = _query(db, "SELECT COUNT(*) FROM decisions WHERE loop = 'disposition' AND mode = 'live'")[0][0]
    assert live == len(client.calls)
    used = _query(db, "SELECT actions_in_window FROM loop_control WHERE loop = 'disposition'")[0][0]
    assert used == len(client.calls)


def test_failed_lock_release_defers_both_dispatchers_and_retries_next_tick(db, tmp_path, monkeypatch):
    from test_sweep_kit_20261110 import _decision, _record, _RecordingExecutor

    original = live_executor.release_write_lock
    armed = True

    async def inject_failure(conn):
        if not armed:
            return await original(conn)
        assert conn.in_transaction
        with mock.patch.object(conn, "commit", side_effect=sqlite3.OperationalError("blocked commit")):
            return await original(conn)

    monkeypatch.setattr(live_executor, "release_write_lock", inject_failure)
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=5)
    client = LockProbeClient(db)
    executor = _RecordingExecutor()
    (tmp_path / "sweep").mkdir()
    with FakeBus(bus_rows() + [_unproductive_row("wl-failure")]) as bus:
        _tick(db, bus.url, client, now=NOW)
        assert client.calls == []
        assert _query(db, "SELECT actions_in_window FROM loop_control WHERE loop='disposition'")[0][0] == 0
        report, rows = _record(tmp_path / "sweep", [_decision(sweep_kit.Requeue(reason="retry"))], executor=executor)
        assert executor.calls == []
        assert report["refused"] == 1 and report["actions_in_window"] == 0
        assert "store_write_lock_release_failed" in rows[0][-1]
        armed = False
        _tick(db, bus.url, client, now=NOW + 1)
        assert client.calls == ["wl-failure"]
