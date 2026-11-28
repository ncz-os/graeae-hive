"""Best-effort SQL is isolated, not printed (2026-11-11 audit M3).

A failing best-effort statement (the dependency-drop scan, the usage-ledger
row) was caught and ``print``ed; on Postgres the transaction it ran in was
already aborted, so every later statement on that connection failed too. The
repository offers ``savepoint(tx)``: a pass-through on sqlite (a failed
statement there does not poison its transaction) and SAVEPOINT / ROLLBACK TO
SAVEPOINT on Postgres. Failures are logged through ``logging``.
"""

from __future__ import annotations

import os
import re
import sqlite3
import tempfile
import unittest
from pathlib import Path

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus  # noqa: E402
from hive.persistence import postgres as pg_mod  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]


class _Boom(RuntimeError):
    pass


class SqliteSavepointIsAPassThrough(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "m3.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def test_the_exception_propagates_and_the_transaction_stays_usable(self):
        async with self.repo.connection() as tx:
            await tx.execute("INSERT INTO events (ts, kind, payload) VALUES (1, 'a', '{}')")
            with self.assertRaises(_Boom):
                async with self.repo.savepoint(tx):
                    await tx.execute("INSERT INTO events (ts, kind, payload) VALUES (2, 'b', '{}')")
                    raise _Boom()
            async with tx.execute("SELECT COUNT(*) FROM events") as cur:
                (count,) = await cur.fetchone()
            await tx.commit()
        # sqlite needs no savepoint: the statement that ran is simply kept
        assert count == 2

    async def test_a_failing_statement_does_not_poison_the_sqlite_transaction(self):
        async with self.repo.connection() as tx:
            with self.assertRaises(sqlite3.OperationalError):
                async with self.repo.savepoint(tx):
                    await tx.execute("INSERT INTO no_such_table VALUES (1)")
            async with tx.execute("SELECT 1") as cur:
                assert (await cur.fetchone())[0] == 1


class _Tx:
    def __init__(self):
        self.sql: list[str] = []

    async def execute(self, sql, params=None):
        self.sql.append(sql)


class PostgresSavepointSql(unittest.IsolatedAsyncioTestCase):
    async def test_a_failure_rolls_back_to_the_savepoint_and_propagates(self):
        repo = pg_mod.PostgresHiveRepository(":memory:")
        tx = _Tx()
        with self.assertRaises(_Boom):
            async with repo.savepoint(tx):
                await tx.execute("INSERT INTO t VALUES (1)")
                raise _Boom()
        assert len(tx.sql) == 3, tx.sql
        name = tx.sql[0].split()[-1]
        assert tx.sql[0] == f"SAVEPOINT {name}" and tx.sql[2] == f"ROLLBACK TO SAVEPOINT {name}", tx.sql

    async def test_success_releases_the_savepoint(self):
        repo = pg_mod.PostgresHiveRepository(":memory:")
        tx = _Tx()
        async with repo.savepoint(tx):
            await tx.execute("INSERT INTO t VALUES (1)")
        name = tx.sql[0].split()[-1]
        assert tx.sql == [f"SAVEPOINT {name}", "INSERT INTO t VALUES (1)", f"RELEASE SAVEPOINT {name}"]

    async def test_names_are_unique_per_block(self):
        repo = pg_mod.PostgresHiveRepository(":memory:")
        a, b = _Tx(), _Tx()
        async with repo.savepoint(a):
            pass
        async with repo.savepoint(b):
            pass
        assert a.sql[0] != b.sql[0]

    def test_postgres_locks_the_auto_retry_pre_read(self):
        """M4: the pre-read of ``job_retry_context`` takes a row lock on Postgres, as on Oracle/Db2."""
        assert pg_mod.PostgresHiveRepository._retry_lock_clause.strip() == "FOR UPDATE"


class BestEffortBlocksLogInsteadOfPrint(unittest.TestCase):
    def test_usage_ledger_failure_is_logged_under_a_savepoint(self):
        src = (ROOT / "hive" / "bus" / "routers" / "jobs.py").read_text()
        assert 'print(f"usage_ledger write skipped' not in src
        assert re.search(r"async with hive_repo\(\)\.savepoint\(tx\):\s+await hive_repo\(\)\.usage_ledger_insert\(", src)
        assert 'log.warning("usage_ledger write skipped for %s: %s"' in src

    def test_dependency_drop_scans_under_a_savepoint(self):
        src = (ROOT / "hive" / "persistence" / "sqlite.py").read_text()
        # NG2-HV-025 adds the api_usage_day ledger lookup as the third best-effort block.
        assert src.count("async with self.savepoint(db):") == 3
