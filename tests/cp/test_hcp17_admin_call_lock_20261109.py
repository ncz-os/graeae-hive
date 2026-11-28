"""HCP-17 verification: no admin (HTTP) call runs while the tick holds the store write lock.

The runner's live pass opens the loop with ``_begin_tick`` (``BEGIN IMMEDIATE``)
and commits only at the end, so before the HCP-17 guard the first admin call of
each live tick held the SQLite write lock for the whole request (the HTTP admin
client waits up to 15 s). This test drives :func:`runner.execute_live` -- the
entry point the backlog row names -- with a probe client that, while "on the
wire", tries a plain write from a SECOND connection with ``timeout=0`` (the
shape the bus's own writer uses). Before the guard that write raised
``database is locked``; with it, it lands.

A second test proves the probe detects the bug: with the guard stubbed to a
no-op, the same probe fails with ``database is locked``. This is the
reproduction the job was filed against ("could not verify", "live_executor.py
not re-checked"): verified here against the current base tip, 2026-11-09.
"""

from __future__ import annotations

import asyncio
import sqlite3
import sys
from pathlib import Path

import pytest

from hive.cp import bus_client, live_executor, runner

sys.path.insert(0, str(Path(__file__).parent))
from test_runner import _query, _set_mode  # noqa: E402
from test_runner import db as _runner_db  # noqa: E402

NOW = 1_800_000_000.0
ACTOR = "urn:agent:cp:cp-host:cp-session"


@pytest.fixture
def db(tmp_path):
    return _runner_db.__wrapped__(tmp_path)


def _unproductive_row(job_id: str, repo: str = "graeae-hive") -> dict:
    """A stuck row the disposition engine requeues (the live requeue entry)."""
    return {
        "id": job_id,
        "repo": repo,
        "base_branch": "main",
        "status": "needs-review",
        "head_branch": f"hv/{job_id}",
        "head_sha": "abc123",
        "claimed_model": "qwen38",
        "result": {"commits": [], "files_changed": [], "elapsed_s": 4488, "exit_code": 0},
    }


def _decisions():
    return [
        {
            "job_id": job_id,
            "rule": "route_unproductive",
            "action": "requeue_elsewhere",
            "tier": "automatic",
            "outcome": {},
        }
        for job_id in ("h17a", "h17b")
    ]


class WireProbeClient:
    """A bus client that probes the store's write lock while "on the wire"."""

    def __init__(self, path):
        self.path = path
        self.calls: list[str] = []
        self.probe_errors: list[str] = []

    def _probe(self) -> bool:
        other = sqlite3.connect(self.path, timeout=0)
        try:
            other.execute("CREATE TABLE IF NOT EXISTS hcp17_probe (n INTEGER)")
            other.execute("INSERT INTO hcp17_probe VALUES (1)")
            other.commit()
            return True
        except sqlite3.OperationalError as exc:
            self.probe_errors.append(str(exc))
            return False
        finally:
            other.close()

    def requeue(self, job_id, reason, *, failed_hosts=(), avoid_models=None, **kwargs):
        self.calls.append(str(job_id))
        self._probe()
        return {"ok": [str(job_id)]}


def test_execute_live_never_holds_the_write_lock_across_an_admin_call(db, monkeypatch):
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=5)
    client = WireProbeClient(db)
    rows = [_unproductive_row("h17a"), _unproductive_row("h17b")]

    async def _go():
        async with runner.sqlite_connection(str(db)) as conn:
            return await runner.execute_live(conn, "disposition", _decisions(), rows, client=client, now=NOW)

    out = asyncio.run(_go())
    assert client.calls == ["h17a", "h17b"], f"the live pass made no admin calls: {client.calls}"
    assert client.probe_errors == [], f"an admin call ran inside the write lock: {client.probe_errors}"
    # every on-the-wire probe landed: the second writer was never blocked
    assert _query(db, "SELECT COUNT(*) FROM hcp17_probe")[0][0] == len(client.calls)
    # and the bookkeeping the pass promised is in the store
    assert out["live_executed"] == len(client.calls)
    live = _query(db, "SELECT COUNT(*) FROM decisions WHERE loop = 'disposition' AND mode = 'live'")[0][0]
    assert live == len(client.calls)
    used = _query(db, "SELECT actions_in_window FROM loop_control WHERE loop = 'disposition'")[0][0]
    assert used == len(client.calls)


def test_without_the_release_the_probe_is_locked(db, monkeypatch):
    """Reproduction: with the HCP-17 guard disabled, the admin call holds the lock."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=5)
    client = WireProbeClient(db)
    rows = [_unproductive_row("h17a"), _unproductive_row("h17b")]

    async def _release_noop(conn):
        return None

    monkeypatch.setattr(live_executor, "release_write_lock", _release_noop)

    async def _go():
        async with runner.sqlite_connection(str(db)) as conn:
            return await runner.execute_live(conn, "disposition", _decisions(), rows, client=client, now=NOW)

    asyncio.run(_go())
    assert client.calls, "the pass made no admin call; the probe proved nothing"
    # with the release disabled, EVERY on-the-wire probe hits the write lock:
    # this is the defect HCP-17 filed, reproduced against the current tip
    assert client.probe_errors, "expected 'database is locked' with the release disabled"
    for error in client.probe_errors:
        assert "locked" in error
