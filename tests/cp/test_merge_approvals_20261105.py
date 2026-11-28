"""Approvals lower a merge's tier for one hour (INBOX 25).

The merge decider is the only reader: an unexpired row in ``cp_approvals``
turns ``needs_approval`` into ``automatic`` and names the human on the
decision; nothing else changes.
"""

from __future__ import annotations

import asyncio
import sqlite3

from hive.cp import approvals, merge_lanes, runner
from hive.cp.lifecycle import DDL

NOW = 1_800_000_000.0


def _prepare(path: str, *, approve: bool) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.executescript(DDL)
        conn.execute("ALTER TABLE lifecycle ADD COLUMN inputs_json TEXT")
        merge_lanes.sync_lanes(conn, {"hive": merge_lanes.Lane("hive", "main", ("main",))}, mode="live")
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, inputs_json, updated_at) "
            "VALUES ('j1', 'merge_ready', ?, 'main', ?, ?)",
            (NOW, '{"final_verdict": "approve"}', NOW),
        )
        conn.commit()
    finally:
        conn.close()


def _decide(path: str):
    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            if _APPROVE:
                await approvals.record(conn, job_id="j1", approved_by="operator", now=NOW, ttl_s=3600.0)
                await conn.commit()
            rows = await runner.lifecycle_rows(conn)
            return await runner.decide_merge_lanes(conn, rows, now=NOW)

    return asyncio.run(work())


_APPROVE = False


def test_an_approval_is_recorded_and_read_back(tmp_path):
    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await approvals.record(conn, job_id="j1", approved_by="operator", now=NOW, ttl_s=3600.0)
            await conn.commit()
            return await approvals.active(conn, NOW + 10), await approvals.active(conn, NOW + 4000)

    live, late = asyncio.run(work())
    assert live["j1"]["approved_by"] == "operator"
    assert late == {}, "an expired approval is not an approval"


def test_the_decider_keeps_needs_approval_without_a_row(tmp_path):
    global _APPROVE
    _APPROVE = False
    path = str(tmp_path / "cp.db")
    _prepare(path, approve=False)
    decisions, _reason = _decide(path)
    assert decisions[0]["tier"] == "needs_approval"
    assert decisions[0]["inputs"]["approved_by"] is None
    assert decisions[0]["inputs"]["apply"] is False
    assert decisions[0]["inputs"]["review_approved"] is True


def test_an_unexpired_approval_lowers_the_tier(tmp_path):
    global _APPROVE
    _APPROVE = True
    path = str(tmp_path / "cp.db")
    _prepare(path, approve=False)
    decisions, _reason = _decide(path)
    assert decisions[0]["tier"] == "automatic"
    assert decisions[0]["inputs"]["approved_by"] == "operator"
    assert decisions[0]["inputs"]["review_approved"] is True
