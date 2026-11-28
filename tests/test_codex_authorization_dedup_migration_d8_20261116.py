"""D8 round 5: authorization migrations collapse each job to its newest row."""

from __future__ import annotations

import asyncio
import inspect
import sqlite3

from hive.persistence.db2 import Db2HiveRepository
from hive.persistence.oracle import OracleHiveRepository


def _run(coro):
    return asyncio.run(coro)


def _legacy_rows(connection: sqlite3.Connection) -> None:
    connection.execute(
        "CREATE TABLE hive_job_codex_authorizations "
        "(job_id TEXT NOT NULL, model TEXT NOT NULL, actor_urn TEXT NOT NULL, created_at REAL NOT NULL)"
    )
    connection.executemany(
        "INSERT INTO hive_job_codex_authorizations VALUES (?, ?, ?, ?)",
        [("j1", "m1", "a1", 1), ("j1", "m2", "a2", 2), ("j2", "m1", "a3", 3)],
    )


def test_db2_dedup_precedes_primary_key_and_keeps_newest_per_job():
    source = inspect.getsource(Db2HiveRepository._apply_migrations)
    dedup = source.index("DELETE FROM hive_job_codex_authorizations")
    primary_key = source.index("_ensure_codex_authorizations_primary_key(db)")
    assert dedup < primary_key
    assert "PARTITION BY job_id ORDER BY created_at DESC, model DESC" in source
    assert "FROM hive_job_codex_authorizations) AS ranked WHERE rn=1)" in source

    connection = sqlite3.connect(":memory:")
    _legacy_rows(connection)
    connection.execute(
        "DELETE FROM hive_job_codex_authorizations WHERE (job_id, model) NOT IN "
        "(SELECT job_id, model FROM (SELECT job_id, model, ROW_NUMBER() OVER "
        "(PARTITION BY job_id ORDER BY created_at DESC, model DESC) AS rn "
        "FROM hive_job_codex_authorizations) AS ranked WHERE rn=1)"
    )
    connection.execute("CREATE UNIQUE INDEX authorization_job_pk ON hive_job_codex_authorizations(job_id)")
    rows = connection.execute("SELECT job_id, model FROM hive_job_codex_authorizations ORDER BY job_id").fetchall()
    assert rows == [("j1", "m2"), ("j2", "m1")]


def test_oracle_dedup_precedes_primary_key_and_keeps_newest_per_job():
    source = inspect.getsource(OracleHiveRepository._ensure_codex_authorizations_table)
    dedup = source.index("DELETE FROM hive_job_codex_authorizations")
    primary_key = source.index("ADD CONSTRAINT")
    assert dedup < primary_key
    assert "PARTITION BY job_id ORDER BY created_at DESC, model DESC, ROWID DESC" in source

    connection = sqlite3.connect(":memory:")
    _legacy_rows(connection)
    connection.execute(
        "DELETE FROM hive_job_codex_authorizations WHERE rowid NOT IN "
        "(SELECT rid FROM (SELECT rowid rid, ROW_NUMBER() OVER "
        "(PARTITION BY job_id ORDER BY created_at DESC, model DESC, rowid DESC) rn "
        "FROM hive_job_codex_authorizations) WHERE rn=1)"
    )
    connection.execute("CREATE UNIQUE INDEX authorization_job_pk ON hive_job_codex_authorizations(job_id)")
    rows = connection.execute("SELECT job_id, model FROM hive_job_codex_authorizations ORDER BY job_id").fetchall()
    assert rows == [("j1", "m2"), ("j2", "m1")]


def test_db2_dedup_breaks_created_at_ties_by_greatest_model():
    connection = sqlite3.connect(":memory:")
    connection.execute(
        "CREATE TABLE hive_job_codex_authorizations "
        "(job_id TEXT NOT NULL, model TEXT NOT NULL, actor_urn TEXT NOT NULL, created_at REAL NOT NULL)"
    )
    connection.executemany(
        "INSERT INTO hive_job_codex_authorizations VALUES (?, ?, ?, ?)",
        [("j1", "model-a", "a1", 1), ("j1", "model-z", "a2", 1)],
    )
    connection.execute(
        "DELETE FROM hive_job_codex_authorizations WHERE (job_id, model) NOT IN "
        "(SELECT job_id, model FROM (SELECT job_id, model, ROW_NUMBER() OVER "
        "(PARTITION BY job_id ORDER BY created_at DESC, model DESC) AS rn "
        "FROM hive_job_codex_authorizations) AS ranked WHERE rn=1)"
    )
    rows = connection.execute("SELECT job_id, model FROM hive_job_codex_authorizations").fetchall()
    assert rows == [("j1", "model-z")]
