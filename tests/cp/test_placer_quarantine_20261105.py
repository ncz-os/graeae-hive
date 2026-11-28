"""The placer's host rows never carried the ledger's quarantine (2026-11-05).

Orchestrator item 16(b): ``merged_host_rows()`` merges the capability FILE and
the watcher listing, but not the ``host_caps`` ledger, which is where the
quarantine lives (``consecutive_failures`` / ``quarantined_until``). So the
placer's world believed a host the pool manager had just quarantined was
healthy: ``to_host_state(row)`` saw ``quarantined_until = 0`` and
``_claimed_requeues`` could not emit ``requeue_elsewhere`` for a job
stranded on it.

``merge_host_caps`` already accepts the ledger; the placer path simply never
passed it. The row builder now takes it, ``BusReads`` carries it the same way it
already carries the lifecycle rows, and the two decide functions read it from the
control-plane store once per tick.
"""

from __future__ import annotations

import asyncio

from hive.cp import host_caps, runner

NOW = 1_800_000_000.0
HOST = "hydra"


def _payload() -> dict:
    return {
        "hosts": [
            {
                "host": HOST,
                "arch": "amd64",
                "cpu_threads": 32,
                "ram_gb": 128.0,
                "gpus": [],
                "has_npu": False,
                "last_heartbeat": NOW - 5,
                "load_1min": 1.0,
                "ram_used_pct": 10.0,
            }
        ]
    }


def _ledger_rows() -> dict:
    return {HOST: {"consecutive_failures": 3, "quarantined_until": NOW + 900.0}}


# ── the ledger reader ─────────────────────────────────────────────────────


def test_ledger_of_keeps_only_the_two_ledger_columns():
    rows = {
        "a": {"host": "a", "arch": "amd64", "consecutive_failures": 2, "quarantined_until": 55.0},
        "b": {"host": "b", "consecutive_failures": 0, "quarantined_until": None},
    }
    ledger = host_caps.ledger_of(rows)
    assert ledger == {
        "a": {"consecutive_failures": 2, "quarantined_until": 55.0},
        "b": {"consecutive_failures": 0, "quarantined_until": None},
    }


def test_ledger_of_ignores_a_row_with_no_host():
    assert host_caps.ledger_of({"": {"consecutive_failures": 1}}) == {}


# ── the merged row ────────────────────────────────────────────────────────


def test_the_merged_row_carries_the_quarantine_when_the_ledger_is_passed():
    rows = runner.merged_host_rows(_payload(), now=NOW, caps_file=None, ledger=_ledger_rows())
    row = next(r for r in rows if r["host"] == HOST)
    assert float(row["quarantined_until"]) == NOW + 900.0
    assert row["state"] == "quarantined"
    assert int(row["consecutive_failures"]) == 3


def test_without_a_ledger_the_row_is_unchanged():
    rows = runner.merged_host_rows(_payload(), now=NOW, caps_file=None)
    row = next(r for r in rows if r["host"] == HOST)
    assert float(row["quarantined_until"] or 0.0) == 0.0
    assert row["state"] != "quarantined"


def test_the_placer_sees_the_quarantine_through_host_state():
    rows = runner.merged_host_rows(_payload(), now=NOW, caps_file=None, ledger=_ledger_rows())
    row = next(r for r in rows if r["host"] == HOST)
    state = host_caps.to_host_state(row, now=NOW, in_flight=0)
    assert state.quarantined_until > NOW


def test_an_expired_quarantine_does_not_mark_the_host_quarantined():
    rows = runner.merged_host_rows(
        _payload(), now=NOW, caps_file=None, ledger={HOST: {"consecutive_failures": 1, "quarantined_until": NOW - 10}}
    )
    row = next(r for r in rows if r["host"] == HOST)
    assert row["state"] != "quarantined"


# ── the bus reader carries it, the way it carries the lifecycle rows ──────


def test_bus_reads_host_rows_honours_an_injected_ledger():
    reads = runner.BusReads()
    reads._hosts_payload = _payload()
    reads._caps_file = None
    reads.host_caps_ledger = _ledger_rows()
    rows = reads.host_rows(now=NOW)
    row = next(r for r in rows if r["host"] == HOST)
    assert row["state"] == "quarantined"


# ── and the store is where the tick reads it ──────────────────────────────


def test_the_ledger_is_read_from_the_control_plane_store(tmp_path):
    async def work(conn):
        await host_caps.ensure_schema(conn)
        await conn.execute(
            "INSERT INTO host_caps (host, consecutive_failures, quarantined_until) VALUES (?, ?, ?)",
            (HOST, 2, NOW + 60),
        )
        await conn.commit()
        return await runner.host_caps_ledger(conn)

    ledger = asyncio.run(_run(str(tmp_path / "cp.db"), work))
    assert ledger[HOST]["consecutive_failures"] == 2
    assert ledger[HOST]["quarantined_until"] == NOW + 60


async def _run(path: str, work):
    async with runner.sqlite_connection(path) as conn:
        return await work(conn)
