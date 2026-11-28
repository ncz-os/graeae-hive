"""The decision-key registry (INBOX 30, parts 2 and 3).

A decision key is the normalised `(loop, rule_class, action, tier)`. Two runs of
one rule that differ only in a host, a minute count or a job id are the SAME
key, and the set of keys ever seen survives the decisions log being pruned.
"""

from __future__ import annotations

import asyncio

from hive.cp import matrix, runner

NOW = 1_800_000_000.0


def test_a_digit_or_host_change_is_the_same_key():
    a = matrix.decision_key("placer", "placed:hydra", "offer", "automatic")
    b = matrix.decision_key("placer", "placed:cerberus", "offer", "automatic")
    assert a == b == "placer:placed:offer:automatic"


def test_a_minute_count_is_the_same_key():
    assert matrix.decision_key("reviewer", "hot_spot:17 min", "wait", "automatic") == matrix.decision_key(
        "reviewer", "hot_spot:18 min", "wait", "automatic"
    )


def test_a_job_id_or_sha_in_the_rule_is_stripped():
    first = matrix.decision_key("disposition", "auto review submitted 01a1a945-7580-bd34", "wait", "automatic")
    second = matrix.decision_key("disposition", "auto review submitted 01a1a949-1111-cafe", "wait", "automatic")
    assert first == second


def test_the_loop_action_and_tier_stay_distinct():
    base = matrix.decision_key("placer", "withhold", "withhold", "automatic")
    assert matrix.decision_key("placer", "withhold", "offer", "automatic") != base
    assert matrix.decision_key("placer", "withhold", "withhold", "needs_approval") != base


def test_a_key_seen_before_its_matrix_row_existed_stops_being_a_gap(tmp_path):
    """A rule added to ROWS later must clear the keys it already explains."""
    path = str(tmp_path / "cp.db")
    real = matrix.row_for

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            # the clock before the matrix knew this rule
            matrix.row_for = lambda _key: None
            try:
                await matrix.record_key(
                    conn, loop="disposition", rule="terminal", action="wait", tier="automatic", now=NOW
                )
                await conn.commit()
                before = [row for row in await matrix.rows(conn) if row["rule_class"] == "terminal"]
            finally:
                matrix.row_for = real
            # the matrix learns the rule on a later deploy
            await matrix.record_key(
                conn, loop="disposition", rule="terminal", action="wait", tier="automatic", now=NOW + 60
            )
            await conn.commit()
            after = [row for row in await matrix.rows(conn) if row["rule_class"] == "terminal"]
        return before, after

    before, after = asyncio.run(work())
    assert before and before[0]["unmapped"] is True
    assert after and after[0]["unmapped"] is False
    assert after[0]["matrix_row"] == "disposition:terminal:wait:automatic"


def test_a_hand_mapped_key_keeps_its_row(tmp_path):
    """``map_key`` names a row of its own; a later decision must not unmap it."""
    path = str(tmp_path / "cp.db")

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            key = matrix.decision_key("placer", "placed:hydra", "offer", "automatic")
            await matrix.record_key(conn, loop="placer", rule="placed:hydra", action="offer", tier="automatic", now=NOW)
            await matrix.map_key(conn, key, matrix_row="PLACER-1")
            await matrix.record_key(conn, loop="placer", rule="placed:ares", action="offer", tier="automatic", now=NOW + 1)
            await conn.commit()
            return [row for row in await matrix.rows(conn) if row["key"] == key]

    rows = asyncio.run(work())
    assert rows and rows[0]["matrix_row"] == "PLACER-1"
    assert rows[0]["unmapped"] is False


def test_a_new_key_is_recorded_unmapped(tmp_path):
    path = str(tmp_path / "cp.db")

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await matrix.record_key(conn, loop="placer", rule="brand_new_rule", action="offer", tier="automatic", now=NOW)
            await conn.commit()
            return await matrix.rows(conn)

    rows = asyncio.run(work())
    assert len(rows) == 1
    row = rows[0]
    assert row["unmapped"] is True and row["matrix_row"] is None
    assert row["count"] == 1


def test_the_counter_upserts_and_mapping_clears_the_gap(tmp_path):
    path = str(tmp_path / "cp.db")

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            for _ in range(3):
                await matrix.record_key(
                    conn, loop="placer", rule="placed:hydra", action="offer", tier="automatic", now=NOW
                )
            key = matrix.decision_key("placer", "placed:hydra", "offer", "automatic")
            moved = await matrix.map_key(conn, key, matrix_row="PLACER-1")
            return await matrix.rows(conn), moved

    rows, moved = asyncio.run(work())
    assert moved is True
    assert rows[0]["count"] == 3
    assert rows[0]["unmapped"] is False and rows[0]["matrix_row"] == "PLACER-1"


def test_the_registry_is_not_pruned_with_the_decisions(tmp_path):
    path = str(tmp_path / "cp.db")

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await matrix.record_key(conn, loop="placer", rule="placed:hydra", action="offer", tier="automatic", now=NOW)
            await conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) "
                "VALUES ('d1', 'j1', 'placer', 'placed:hydra', 'offer', 'automatic', 'dry_run', '{}', '{}', ?)",
                (NOW - 8 * 86400,),
            )
            await conn.commit()
            pruned = await runner.prune_decisions(conn, now=NOW)
            await conn.commit()
            async with await conn.execute("SELECT COUNT(*) FROM decisions") as cur:
                decisions = (await cur.fetchone())[0]
            return pruned, decisions, await matrix.rows(conn)

    pruned, decisions, rows = asyncio.run(work())
    assert pruned == 1 and decisions == 0
    assert len(rows) == 1 and rows[0]["key"] == "placer:placed:offer:automatic"


def test_the_coverage_summary_names_the_gaps(tmp_path):
    path = str(tmp_path / "cp.db")

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await matrix.record_key(conn, loop="a", rule="r", action="wait", tier="automatic", now=NOW)
            await matrix.record_key(conn, loop="b", rule="r2", action="wait", tier="automatic", now=NOW)
            key = matrix.decision_key("a", "r", "wait", "automatic")
            await matrix.map_key(conn, key, matrix_row="A-1")
            return await matrix.rows(conn)

    rows = asyncio.run(work())
    summary = matrix.summary(rows)
    assert summary["known"] == 2 and summary["unmapped"] == 1
    assert summary["keys"] == ["b:r:wait:automatic"]


def test_the_recorder_writes_every_key_it_records(tmp_path):
    path = str(tmp_path / "cp.db")
    decisions = [
        {"job_id": "j1", "rule": "placed:hydra", "action": "offer", "tier": "automatic", "inputs": {}, "outcome": {}},
        {"job_id": "j2", "rule": "placed:cerberus", "action": "offer", "tier": "automatic", "inputs": {}, "outcome": {}},
    ]

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await runner.record_decisions(conn, "placer", decisions, now=NOW, budget=10, used=0, window_start=NOW)
            return await matrix.rows(conn)

    rows = asyncio.run(work())
    assert len(rows) == 1, "two hosts, one rule class, one key"
    assert rows[0]["key"] == "placer:placed:offer:automatic"
    assert rows[0]["count"] == 2
