"""GET /v1/cp/capacity: the target the reconciler applies (INBOX 22b).

The joined read: the dwell target from the ledger, the reason/current/mode from
the newest `set_target_workers` decision, and `authoritative` exactly as that
decision recorded it (the allow-list of item 22a).
"""

from __future__ import annotations

import json
import sqlite3

from hive.bus.routers import cp_capacity
from hive.cp import runner
from hive.cp.lifecycle import DDL


def _store(path: str, *, ledger=(), decisions=()) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.executescript(DDL)
        conn.execute(runner.POOL_LEDGER_DDL)
        for host, target, decided_at in ledger:
            conn.execute(
                "INSERT INTO pool_host_ledger (host, capacity_target, capacity_decided_at, updated_at) "
                "VALUES (?, ?, ?, ?)",
                (host, target, decided_at, decided_at),
            )
        for job_id, action, outcome, created_at in decisions:
            conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) "
                "VALUES (?, ?, 'pool_manager', 'capacity_target', ?, 'automatic', 'dry_run', '{}', ?, ?)",
                (f"d-{host_for(outcome)}-{created_at}", job_id, action, json.dumps(outcome), created_at),
            )
        conn.commit()
    finally:
        conn.close()


def host_for(outcome) -> str:
    return str((outcome or {}).get("host") or "")


def _call(monkeypatch):
    from contextlib import asynccontextmanager

    import aiosqlite

    path = _PATH[0]

    @asynccontextmanager
    async def _cp():
        conn = await aiosqlite.connect(path)
        try:
            yield conn
        finally:
            await conn.close()

    monkeypatch.setattr(cp_capacity, "cp_connection", _cp)


_PATH = [""]


def test_the_read_joins_the_ledger_and_the_newest_decision(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")
    _PATH[0] = path
    _store(
        path,
        ledger=[("hydra", 4, 100.0), ("cerberus", 2, 90.0)],
        decisions=[
            ("j1", "set_target_workers", {"host": "hydra", "target": 2, "current": 1, "reason": "grow:queue", "mode": "dry_run", "authoritative": False}, 80.0),
            ("j1", "set_target_workers", {"host": "hydra", "target": 4, "current": 2, "reason": "grow:queue", "mode": "live", "authoritative": True}, 100.0),
            ("j1", "wait", {"host": "hydra", "reason": "not-a-target"}, 110.0),
        ],
    )
    _call(monkeypatch)

    import asyncio

    body = asyncio.run(cp_capacity.list_cp_capacity())
    assert body["store_present"] is True and body["count"] == 2
    by_host = {row["host"]: row for row in body["rows"]}
    assert by_host["hydra"]["target"] == 4
    assert by_host["hydra"]["reason"] == "grow:queue"
    assert by_host["hydra"]["authoritative"] is True
    assert by_host["hydra"]["mode"] == "live"
    assert by_host["cerberus"]["authoritative"] is False, "no decision yet: nothing to apply"


def test_a_later_decision_does_not_repaint_an_older_target(tmp_path, monkeypatch):
    """The reason/authoritative come from the decision at the ledger's own stamp."""
    path = str(tmp_path / "cp.db")
    _PATH[0] = path
    _store(
        path,
        ledger=[("hydra", 2, 100.0)],
        decisions=[
            ("j1", "set_target_workers", {"host": "hydra", "target": 2, "reason": "shrink:capacity", "mode": "live", "authoritative": False}, 100.0),
            ("j1", "set_target_workers", {"host": "hydra", "target": 4, "reason": "grow:queue", "mode": "live", "authoritative": True}, 200.0),
        ],
    )
    _call(monkeypatch)

    import asyncio

    row = asyncio.run(cp_capacity.list_cp_capacity())["rows"][0]
    assert row["target"] == 2
    assert row["reason"] == "shrink:capacity", "the later decision's reason must not leak back"
    assert row["authoritative"] is False
    assert row["matched"] is True


def test_an_empty_store_answers_empty_not_an_error(tmp_path, monkeypatch):
    path = str(tmp_path / "empty.db")
    _PATH[0] = path
    _call(monkeypatch)

    import asyncio

    body = asyncio.run(cp_capacity.list_cp_capacity())
    assert body["store_present"] is False and body["rows"] == [] and body["count"] == 0
