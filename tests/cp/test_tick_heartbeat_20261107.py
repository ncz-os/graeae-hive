"""A long control-plane tick must not read as stale (2026-11-07).

The disposition tick takes ~3 min against a 60 s interval and a 90 s dashboard
staleness line. The loop now beats at the start of the tick, between steps and
at the end, and the decision-logic pass has a wall-clock budget. These tests pin
the heartbeat-only write (it must not reset the hourly budget) and the budget.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import decision_logic, loops, runner


def _run(coro):
    return asyncio.run(coro)


def test_begin_tick_refreshes_the_heartbeat_without_resetting_the_budget(tmp_path):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await loops._begin_tick(conn, "disposition", 1000.0)
            await loops._heartbeat(conn, "disposition", 3, 1000.0, 1000.0)
            await conn.commit()
            await loops._begin_tick(conn, "disposition", 1200.0)
            cursor = await conn.execute(
                "SELECT heartbeat_at, actions_in_window, window_started_at FROM loop_control WHERE loop = 'disposition'"
            )
            return await cursor.fetchone()

    heartbeat_at, used, window_start = _run(scenario())
    assert heartbeat_at == 1200.0, "the start of a tick is a heartbeat"
    assert used == 3 and window_start == 1000.0, "a heartbeat is not a budget reset"


def test_touch_heartbeats_updates_every_named_loop_without_a_row_first(tmp_path):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await loops._touch_heartbeats(conn, ("disposition", "reviewer"), 1500.0)
            await conn.commit()
            cursor = await conn.execute(
                "SELECT loop, heartbeat_at, actions_in_window FROM loop_control ORDER BY loop"
            )
            return await cursor.fetchall()

    rows = _run(scenario())
    assert rows == [("disposition", 1500.0, 0), ("reviewer", 1500.0, 0)]


def test_the_decision_pass_has_a_configurable_tick_budget(monkeypatch):
    monkeypatch.setenv("HIVE_DECISION_TICK_BUDGET_S", "12.5")
    assert decision_logic.config().tick_budget_s == pytest.approx(12.5)


def test_a_slow_decision_pass_is_cut_at_the_budget(tmp_path, monkeypatch):
    async def slow_step(*args, **kwargs):
        await asyncio.sleep(0.2)
        return [], {}

    monkeypatch.setenv("HIVE_DECISION_LLM", "off")
    monkeypatch.setenv("HIVE_DECISION_TICK_BUDGET_S", "0.05")
    monkeypatch.setattr(decision_logic, "step", slow_step)

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            entry: dict = {}
            decisions = await runner.run_decision_logic(
                conn, "disposition", [], [], bus=None, now=1.0, entry=entry
            )
            return decisions, entry

    decisions, entry = _run(scenario())
    assert decisions == []
    assert entry["decision_logic_budget_s"] == pytest.approx(0.05)
