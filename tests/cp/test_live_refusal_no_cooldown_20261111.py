"""A handler's ``Refused`` starts no cooldown and no failure cooldown (2026-11-11).

The merge train's tick summary reads ``live_refusals: {"cooldown": N, ...}`` beside its handler refusals
(``already_merged``, ``suite_red``, ...).  ``HIVE_CP_LIVE_COOLDOWN_S`` (1800 s per row) must apply only to a
row whose action was EXECUTED (a merge, a refresh or a verification that went out); a row the handler refused
was never acted on, and the next tick must be free to decide it again.  Pinned here through the executor
itself, against a real control-plane store.
"""

from __future__ import annotations

import asyncio

from hive.cp import live_executor, live_registry, runner

NOW = 1_800_000_000.0
LOOP = "selftestrefusal"
ACTION = "requeue_elsewhere"


class _Client:
    def __init__(self):
        self.calls = []


def _entry(job_id):
    return {"job_id": job_id, "rule": "r", "action": ACTION, "tier": "automatic", "inputs": {}, "outcome": {}}


async def _execute(conn, client, entries, *, now):
    return await live_executor.execute(
        conn,
        entries,
        loop=LOOP,
        client=client,
        rows={},
        budget=10,
        used=0,
        window_start=0.0,
        now=now,
        cooldown_s=1800.0,
        record_decisions=runner.record_decisions,
        fail_cooldown_s_value=600.0,
    )


def test_a_refused_row_is_in_no_cooldown_and_is_decided_again_next_tick(tmp_path, monkeypatch):
    monkeypatch.setenv(f"HIVE_CP_LIVE_ACTIONS_{LOOP.upper()}", ACTION)
    client = _Client()
    refusals = {"j1": 2}

    async def handle(client_, entry, row):
        job = entry["job_id"]
        if refusals.get(job, 0) > 0:
            refusals[job] -= 1
            raise live_registry.Refused("already_merged")
        client_.calls.append(job)
        return {"ok": True}

    live_registry.register(LOOP, ACTION, handle)
    try:

        async def work():
            async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
                await runner.ensure_schema(conn)
                await conn.commit()
                first = await _execute(conn, client, [_entry("j1")], now=NOW)
                in_cooldown = await live_executor.cooldown_jobs(conn, now=NOW + 1, cooldown_s=1800.0, loop=LOOP)
                in_fail_cooldown = await live_executor.failed_jobs(conn, now=NOW + 1, cooldown_s=600.0, loop=LOOP)
                second = await _execute(conn, client, [_entry("j1")], now=NOW + 60)
                third = await _execute(conn, client, [_entry("j1")], now=NOW + 120)
                after = await live_executor.cooldown_jobs(conn, now=NOW + 121, cooldown_s=1800.0, loop=LOOP)
                fourth = await _execute(conn, client, [_entry("j1")], now=NOW + 180)
                return first, in_cooldown, in_fail_cooldown, second, third, after, fourth

        first, in_cooldown, in_fail_cooldown, second, third, after, fourth = asyncio.run(work())
    finally:
        live_registry.unregister(LOOP, ACTION)
    assert first["live_refusals"] == {"already_merged": 1} and first["live_executed"] == 0
    assert in_cooldown == set() and in_fail_cooldown == set(), "a refusal is not an attempt"
    assert second["live_refusals"] == {"already_merged": 1}, "the next tick asks the handler again"
    assert third["live_executed"] == 1 and client.calls == ["j1"]
    assert after == {"j1"}, "an EXECUTED action starts the cooldown"
    assert fourth["live_refusals"] == {"cooldown": 1} and fourth["live_executed"] == 0
