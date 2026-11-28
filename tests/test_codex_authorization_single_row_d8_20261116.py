"""D8 round 3: one authorization row per job across schema generations."""

from __future__ import annotations

import asyncio
import inspect
import re
import sqlite3
from pathlib import Path

from hive.persistence.db2 import DB2_DDL
from hive.persistence.dialect import postgres_ddl
from hive.persistence.oracle import OracleHiveRepository
from hive.persistence.sqlite import DDL, SqliteHiveRepository


def _run(coro):
    return asyncio.run(coro)


def test_supported_ddl_uses_job_only_primary_key():
    ddl_sources = [DDL, postgres_ddl(DDL), DB2_DDL]
    for ddl in ddl_sources:
        match = re.search(r"CREATE TABLE(?: IF NOT EXISTS)? job_codex_authorizations \((.*?)\);", ddl, re.S)
        assert match
        table = match.group(1)
        assert "PRIMARY KEY (job_id)" in table
        assert "PRIMARY KEY (job_id, model)" not in table
    assert "PRIMARY KEY (job_id)" in inspect.getsource(OracleHiveRepository._ensure_codex_authorizations_table)


def test_sqlite_startup_collapses_legacy_duplicates_to_newest(tmp_path: Path):
    db_path = str(tmp_path / "legacy.db")
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "CREATE TABLE job_codex_authorizations (job_id TEXT NOT NULL, model TEXT NOT NULL, "
            "actor_urn TEXT NOT NULL, created_at REAL NOT NULL, PRIMARY KEY (job_id, model))"
        )
        conn.executemany(
            "INSERT INTO job_codex_authorizations VALUES (?, ?, ?, ?)",
            [("job-a", "gpt-6-luna", "actor-old", 1.0), ("job-a", "gpt-6-astra", "actor-new", 2.0)],
        )

    _run(SqliteHiveRepository(db_path).init())
    with sqlite3.connect(db_path) as conn:
        rows = conn.execute("SELECT job_id, model, actor_urn FROM job_codex_authorizations").fetchall()
        pk = [
            row[1]
            for row in sorted(conn.execute("PRAGMA table_info(job_codex_authorizations)"), key=lambda r: r[5])
            if row[5]
        ]
    assert rows == [("job-a", "gpt-6-astra", "actor-new")]
    assert pk == ["job_id"]
