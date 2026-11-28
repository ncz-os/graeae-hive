"""Decision volume (2026-11-11): a settled row's park is one record a day, a live row's wait keeps the hour.

Measured: the disposition loop recorded ~500 "new" decisions per tick for ~8,000
skipped rows. Every closed row re-recorded its unchanged ``terminal`` park once
an hour (the dedup window is the budget hour), the per-tick cap of 500 was hit
every tick, and the tail that did not fit rotated in as "new" on the next one.
"""

from __future__ import annotations

import asyncio

from hive.cp import runner

NOW = 1_794_500_000.0


async def _record(db: str, decisions: list[dict], *, now: float) -> dict:
    async with runner.sqlite_connection(db) as conn:
        await runner.ensure_schema(conn)
        await conn.commit()
        return await runner.record_decisions(
            conn, "disposition", decisions, now=now, budget=10000, used=0, window_start=now
        )


def _park(n: int) -> list[dict]:
    return [
        {
            "job_id": f"c{i}",
            "rule": "terminal",
            "action": "wait",
            "tier": "automatic",
            "inputs": {"state": "closed"},
            "outcome": {},
        }
        for i in range(n)
    ]


def _live_wait(n: int) -> list[dict]:
    return [
        {
            "job_id": f"a{i}",
            "rule": "within timeout",
            "action": "wait",
            "tier": "automatic",
            "inputs": {"state": "authoring"},
            "outcome": {},
        }
        for i in range(n)
    ]


def test_a_settled_park_is_recorded_once_a_day_and_a_live_wait_once_an_hour(tmp_path):
    db = str(tmp_path / "cp.db")
    first = asyncio.run(_record(db, _park(3) + _live_wait(2), now=NOW))
    assert first["recorded"] == 5
    after_an_hour = asyncio.run(_record(db, _park(3) + _live_wait(2), now=NOW + 3700))
    assert after_an_hour["recorded"] == 2, "the live waits are new after the hour; the settled parks are not"
    after_a_day = asyncio.run(_record(db, _park(3), now=NOW + runner.SETTLED_OBSERVATION_DEDUP_WINDOW_S + 1))
    assert after_a_day["recorded"] == 3


def test_what_counts_as_a_settled_observation():
    assert runner.is_settled_observation({"rule": "terminal", "action": "wait", "inputs": {}})
    assert runner.is_settled_observation({"rule": "x", "action": "wait", "inputs": {"state": "closed"}})
    assert runner.is_settled_observation({"rule": "orphan_failure:approved_unmerged:leave", "action": "wait"})
    assert not runner.is_settled_observation(
        {"rule": "within timeout", "action": "wait", "inputs": {"state": "authoring"}}
    )
    assert not runner.is_settled_observation(
        {"rule": "terminal", "action": "requeue_elsewhere", "inputs": {"state": "closed"}}
    )
    # a question is the decision logic's and keeps the hour
    assert not runner.is_settled_observation(
        {"rule": "orphan_failure:x:needs_human", "action": "ask_human", "inputs": {"state": "closed"}}
    )
    assert not runner.is_settled_observation({"rule": "x", "action": "decision_pending", "inputs": {"state": "closed"}})
