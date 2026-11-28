"""Characterisation: `hive.cp.loops._insert_decision` (FB926).

Real in-memory SQLite through the project's aiosqlite stand-in.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3

import pytest

from hive.cp import loops
from hive.cp.lifecycle import DDL as LIFECYCLE_DDL
from hive.persistence import _sqlite_async as shim

COLUMNS = "id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at"


def run(coro):
    return asyncio.run(coro)


async def open_db():
    db = await shim.connect(":memory:", check_same_thread=False)
    await db.executescript(LIFECYCLE_DDL)
    return db


async def insert(db, **overrides):
    fields = {
        "job_id": "job-1",
        "loop": "placer",
        "rule": "green_batch",
        "action": "merge",
        "tier": "automatic",
        "mode": "live",
        "inputs": {"tip": "abc"},
        "outcome": {"ok": True},
        "timestamp": 1000.0,
    }
    fields.update(overrides)
    return await loops._insert_decision(db, **fields)


async def decision_rows(db):
    cursor = await db.execute("SELECT " + COLUMNS + " FROM decisions")
    return await cursor.fetchall()


async def key_count(db):
    return await (await db.execute("SELECT count FROM decision_keys")).fetchall()


def test_one_call_inserts_one_row_with_the_documented_fields():
    async def go():
        db = await open_db()
        try:
            decision_id = await insert(db)
            await db.commit()
            return decision_id, await decision_rows(db)
        finally:
            await db.close()

    decision_id, rows = run(go())
    assert len(rows) == 1
    assert rows[0] == (
        decision_id,
        "job-1",
        "placer",
        "green_batch",
        "merge",
        "automatic",
        "live",
        '{"tip":"abc"}',
        '{"ok":true}',
        1000.0,
    )


def test_the_returned_id_is_a_fresh_uuid_per_call():
    async def go():
        db = await open_db()
        try:
            first = await insert(db)
            second = await insert(db)
            await db.commit()
            return first, second
        finally:
            await db.close()

    first, second = run(go())
    assert first != second
    assert len(first) == len(second) == 36
    assert first.count("-") == 4


def test_a_missing_job_id_is_stored_as_null():
    async def go():
        db = await open_db()
        try:
            await insert(db, job_id=None)
            await db.commit()
            return await decision_rows(db)
        finally:
            await db.close()

    rows = run(go())
    assert rows[0][1] is None


def test_absent_inputs_and_empty_outcome_are_stored_as_empty_objects():
    async def go():
        db = await open_db()
        try:
            await insert(db, inputs=None, outcome={})
            await db.commit()
            return await decision_rows(db)
        finally:
            await db.close()

    rows = run(go())
    assert rows[0][7] == "{}"
    assert rows[0][8] == "{}"


def test_the_timestamp_is_stored_verbatim():
    async def go():
        db = await open_db()
        try:
            await insert(db, timestamp=0.0)
            await insert(db, timestamp=1750000000.5)
            await db.commit()
            return [row[9] for row in await decision_rows(db)]
        finally:
            await db.close()

    assert run(go()) == [0.0, 1750000000.5]


def test_the_row_reads_back_identical():
    inputs = {"b": 2, "a": [1, {"c": None}], "files": ["x.py", "y.py"]}
    outcome = {"performed": True, "result": {"merged": 2}}

    async def go():
        db = await open_db()
        try:
            await insert(db, inputs=dict(inputs), outcome=dict(outcome))
            await db.commit()
            return await decision_rows(db)
        finally:
            await db.close()

    row = run(go())[0]
    assert json.loads(row[7]) == inputs
    assert json.loads(row[8]) == outcome


def test_the_caller_owns_the_transaction():
    async def go():
        db = await open_db()
        try:
            await insert(db)
            await db.rollback()
            return await decision_rows(db), await key_count(db)
        finally:
            await db.close()

    rows, keys = run(go())
    assert rows == []
    assert keys == []


def test_two_identical_calls_append_two_rows_and_count_the_key_twice():
    async def go():
        db = await open_db()
        try:
            first = await insert(db)
            second = await insert(db)
            await db.commit()
            return first, second, await decision_rows(db), await key_count(db)
        finally:
            await db.close()

    first, second, rows, keys = run(go())
    assert first != second
    assert len(rows) == 2
    assert {(row[2], row[3], row[9]) for row in rows} == {("placer", "green_batch", 1000.0)}
    assert keys == [(2,)]


def test_the_matrix_key_is_written_before_the_failing_insert():
    async def go():
        db = await open_db()
        try:
            await db.execute("DROP TABLE decisions")
            with pytest.raises(sqlite3.OperationalError):
                await insert(db)
            return await key_count(db)
        finally:
            await db.close()

    assert run(go()) == [(1,)]


def test_a_rollback_clears_the_key_the_failed_insert_left():
    async def go():
        db = await open_db()
        try:
            await db.execute("DROP TABLE decisions")
            with pytest.raises(sqlite3.OperationalError):
                await insert(db)
            await db.rollback()
            return await key_count(db)
        finally:
            await db.close()

    assert run(go()) == []


def test_a_non_serialisable_input_is_stringified_on_the_way_in():
    class Thing:
        def __str__(self):
            return "thing"

    async def go():
        db = await open_db()
        try:
            await insert(db, inputs={"obj": Thing()})
            await db.commit()
            return await decision_rows(db)
        finally:
            await db.close()

    row = run(go())[0]
    assert row[7] == '{"obj":"thing"}'
    assert json.loads(row[7]) == {"obj": "thing"}
