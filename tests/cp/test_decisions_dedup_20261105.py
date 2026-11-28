"""The decisions table must not grow every tick (INBOX item 29, HIGH).

Production measured ~20,000 decision rows an hour with the loops in dry_run,
and one row per run for a `(job, rule, action)` that never changed: the
dedup keyed on the LATEST run only, while ``MAX_DECISIONS_PER_TICK`` (500)
truncates a bigger batch -- so the first 500 were "recorded", the rest were
"new" next tick, and the two halves rotated forever.

These tests pin the fix: the key is not recorded again inside the dedup window
(the loop's own hour), duplicates inside one batch count once, old rows are
pruned, and the size alert is reported.
"""

from __future__ import annotations

import asyncio
import sqlite3

from hive.cp import runner

NOW = 1_800_000_000.0


def _rows(n: int, *, rule: str = "terminal") -> list[dict]:
    return [
        {"job_id": f"j{i}", "rule": rule, "action": "wait", "tier": "automatic", "inputs": {}, "outcome": {}}
        for i in range(n)
    ]


async def _record(db: str, decisions: list[dict], *, now: float, budget: int = 10000, used: int = 0) -> dict:
    async with runner.sqlite_connection(db) as conn:
        await runner.ensure_schema(conn)
        await conn.commit()
        return await runner.record_decisions(
            conn, "disposition", decisions, now=now, budget=budget, used=used, window_start=now
        )


def _count(db: str, where: str = "1=1", params: tuple = ()) -> int:
    conn = sqlite3.connect(db)
    try:
        return int(conn.execute(f"SELECT COUNT(*) FROM decisions WHERE {where}", params).fetchone()[0])
    finally:
        conn.close()


def test_a_batch_larger_than_the_cap_does_not_rotate(tmp_path):
    """The production symptom: 600 entries, cap 500.

    Tick 1 records 500 and tick 2 the 100 that never fitted -- once each. Tick
    3 and 4 must add NOTHING: the old rule compared against the latest run, so
    tick 3 recorded the first 500 again and the two halves rotated forever.
    """
    db = str(tmp_path / "cp.db")
    assert runner.MAX_DECISIONS_PER_TICK == 500
    decisions = _rows(600)
    first = asyncio.run(_record(db, decisions, now=NOW))
    second = asyncio.run(_record(db, decisions, now=NOW + 120))
    third = asyncio.run(_record(db, decisions, now=NOW + 240))
    fourth = asyncio.run(_record(db, decisions, now=NOW + 360))
    assert first["recorded"] == 500
    assert second["recorded"] == 100, "the tail never fitted before: it is new once"
    assert third["recorded"] == 0, "the rotation is the bug: the first 500 are not new"
    assert fourth["recorded"] == 0
    assert _count(db) == 600


def test_the_same_key_twice_in_one_batch_is_one_row(tmp_path):
    db = str(tmp_path / "cp.db")
    out = asyncio.run(_record(db, _rows(1) + _rows(1), now=NOW))
    assert out["recorded"] == 1
    assert _count(db) == 1


def test_a_key_is_not_recorded_again_inside_the_hour(tmp_path):
    # a LIVE row's wait: the hour window (a settled row's park keeps a day, see
    # test_failed_backlog_disposition_20261111)
    db = str(tmp_path / "cp.db")
    asyncio.run(_record(db, _rows(1, rule="within timeout"), now=NOW))
    later = asyncio.run(_record(db, _rows(1, rule="within timeout"), now=NOW + 600))
    assert later["recorded"] == 0, "ten minutes later is still the same observation"
    after_an_hour = asyncio.run(_record(db, _rows(1, rule="within timeout"), now=NOW + 3700))
    assert after_an_hour["recorded"] == 1, "the hour window closed: it is a new observation"
    assert _count(db) == 2


def test_old_decisions_are_pruned_and_fresh_ones_kept(tmp_path):
    db = str(tmp_path / "cp.db")
    asyncio.run(_record(db, _rows(1), now=NOW))
    conn = sqlite3.connect(db)
    try:
        conn.execute(
            "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) "
            "VALUES ('old', 'gone', 'disposition', 'terminal', 'wait', 'automatic', 'dry_run', '{}', '{}', ?)",
            (NOW - 8 * 86400,),
        )
        conn.commit()
    finally:
        conn.close()

    async def prune():
        async with runner.sqlite_connection(db) as inner:
            deleted = await runner.prune_decisions(inner, now=NOW)
            await inner.commit()
            return deleted

    assert asyncio.run(prune()) == 1
    assert _count(db, "id = 'old'") == 0
    assert _count(db) == 1


def test_the_store_size_alert_is_reported(tmp_path):
    db = str(tmp_path / "cp.db")
    asyncio.run(_record(db, _rows(1), now=NOW))

    async def check(threshold):
        async with runner.sqlite_connection(db) as conn:
            return await runner.check_store_size(conn, now=NOW, threshold=threshold)

    tiny = asyncio.run(check(1))
    assert tiny["alert"] is True and tiny["bytes"] > 0
    huge = asyncio.run(check(10**12))
    assert huge["alert"] is False
    assert huge["alert_bytes"] == 10**12


def test_the_dedup_window_matches_the_budget_hour():
    from hive.cp import loops

    assert runner.DECISION_DEDUP_WINDOW_S == loops.WINDOW_SECONDS
