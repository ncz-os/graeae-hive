"""D8 round 4 primary key repair coverage for Oracle and Db2."""

from __future__ import annotations

import asyncio

import pytest

from hive.persistence.db2 import Db2HiveRepository
from hive.persistence.oracle import OracleHiveRepository


def _run(coro):
    return asyncio.run(coro)


class _OracleCursor:
    description = ("result",)

    def __init__(self, raw):
        self.raw = raw
        self.rows = []

    async def execute(self, sql, *args):
        self.raw.sql.append(sql)
        if "user_tables" in sql:
            self.rows = [("HIVE_JOB_CODEX_AUTHORIZATIONS",)]
        elif "user_constraints" in sql:
            self.rows = self.raw.constraints
        else:
            self.rows = []

    async def fetchall(self):
        return self.rows

    async def close(self):
        pass


class _OracleRaw:
    def __init__(self, constraints=()):
        self.constraints = constraints
        self.sql = []

    def cursor(self):
        return _OracleCursor(self)


def test_oracle_adds_primary_key_when_existing_table_has_none():
    raw = _OracleRaw()
    _run(OracleHiveRepository("oracle://u:p@db.invalid/HIVE")._ensure_codex_authorizations_table(raw))
    assert any("ADD CONSTRAINT pk_hive_job_codex_auth PRIMARY KEY (job_id)" in sql for sql in raw.sql)
    assert not any("DROP CONSTRAINT" in sql for sql in raw.sql)


def test_oracle_rejects_unexpected_constraint_name():
    raw = _OracleRaw((('bad"; DROP TABLE users--', "MODEL"),))
    with pytest.raises(RuntimeError, match="invalid constraint name"):
        _run(OracleHiveRepository("oracle://u:p@db.invalid/HIVE")._ensure_codex_authorizations_table(raw))
    assert not any("DROP CONSTRAINT" in sql for sql in raw.sql)


class _Db2Cursor:
    def __init__(self, db, sql):
        self.db = db
        self.sql = sql

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        pass

    def __await__(self):
        async def _done():
            return self

        return _done().__await__()

    async def fetchall(self):
        return []


class _Db2Fake:
    def __init__(self):
        self.sql = []

    def execute(self, sql, *_args):
        self.sql.append(sql)
        return _Db2Cursor(self, sql)


def test_db2_adds_primary_key_when_table_has_none():
    db = _Db2Fake()
    _run(Db2HiveRepository("db2://u:p@db.invalid/HIVE")._ensure_codex_authorizations_primary_key(db))
    assert db.sql[-1] == "ALTER TABLE hive_job_codex_authorizations ADD PRIMARY KEY (job_id)"
