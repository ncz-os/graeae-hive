"""The decisions retention DELETE reads ``created_at`` alone (2026-11-11).

Before this index only ``(job_id, created_at)`` and ``(loop, created_at)``
existed, so every prune batch (``hive.cp.runner.prune_decisions``) was a full
table scan (``SCAN decisions``) held under the write lock, once per batch, up
to 20 batches a tick, against a table capped at 1.5 M rows.
"""

from __future__ import annotations

import asyncio

from hive.cp import runner, store


async def _plan(conn) -> list[str]:
    cursor = await conn.execute(
        "EXPLAIN QUERY PLAN DELETE FROM decisions WHERE id IN (SELECT id FROM decisions WHERE created_at < ? LIMIT ?)",
        (1.0, 10),
    )
    return [str(row[3]) for row in await cursor.fetchall()]


def test_the_store_schema_indexes_decisions_created_at(tmp_path):
    async def scenario():
        conn = await store._open_cp_db(str(tmp_path / "cp.db"))
        try:
            return await _plan(conn)
        finally:
            await conn.close()

    plan = asyncio.run(scenario())
    assert not any(step.startswith("SCAN decisions") for step in plan), plan
    assert any("idx_decisions_created" in step for step in plan), plan


def test_the_runner_schema_indexes_decisions_created_at(tmp_path):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            return await _plan(conn)

    plan = asyncio.run(scenario())
    assert not any(step.startswith("SCAN decisions") for step in plan), plan
    assert any("idx_decisions_created" in step for step in plan), plan
