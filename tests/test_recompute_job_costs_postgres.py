import asyncio
import sys
from types import SimpleNamespace

import pytest

from scripts import recompute_job_costs as costs


class FakeConnection:
    def __init__(self):
        self.calls = []
        self.rows = [("a", "Custom.X", "model", 1, 2, "{}", 9.0),
                     ("b", "customXmodel", "model", 1, 2, "{}", 7.0)]
        self.backup = {}
        self.active = False
        self.fail_update = False

    def transaction(self):
        conn = self

        class Transaction:
            async def __aenter__(self):
                assert not conn.active
                conn.active = True
                conn.calls.append(("BEGIN", ()))
                self.backup = dict(conn.backup)
                self.rows = list(conn.rows)

            async def __aexit__(self, exc_type, exc, tb):
                conn.calls.append(("ROLLBACK" if exc_type else "COMMIT", ()))
                if exc_type:
                    conn.backup = self.backup
                    conn.rows = self.rows
                conn.active = False

        return Transaction()

    async def fetch(self, sql, *params):
        self.calls.append((sql, params))
        return list(self.rows)

    async def execute(self, sql, *params):
        assert self.active
        self.calls.append((sql, params))
        if sql.startswith("INSERT"):
            self.backup.setdefault(params[0], params[1:])
        elif sql.startswith("UPDATE"):
            if self.fail_update:
                raise RuntimeError("update failed")
            self.rows = [(*row[:5], params[1], params[0]) if row[0] == params[2] else row
                         for row in self.rows]
        return "UPDATE 1"

    async def close(self):
        self.calls.append(("CLOSE", ()))


@pytest.mark.parametrize("sql,expected", [
    ("SELECT ?", "SELECT $1"),
    ("SELECT ?, ?", "SELECT $1, $2"),
    ("UPDATE jobs SET a = ?, b = ? WHERE id = ?", "UPDATE jobs SET a = $1, b = $2 WHERE id = $3"),
    ("SELECT '?' WHERE p LIKE 'custom.%' AND id = ?", "SELECT '?' WHERE p LIKE 'custom.%' AND id = $1"),
])
def test_translate(sql, expected):
    assert costs._PgAdapterConnection._translate(sql) == expected


def test_shared_recompute_uses_case_insensitive_filter_and_python_guard(monkeypatch):
    class Tx:
        def __init__(self):
            self.sql = None
        def execute(self, sql, params=()):
            self.sql = sql
            tx = self
            class Cursor:
                async def __aenter__(self):
                    return self
                async def __aexit__(self, *exc):
                    pass
                async def fetchall(self):
                    return [("bad", "customXmodel", "model", 1, 2, "{}", 7.0)]
            return Cursor()

    tx = Tx()
    asyncio.run(costs.recompute(tx, postgres=True))
    assert "LOWER(claimed_provider) LIKE 'custom.%'" in tx.sql
    assert "LOWER(claimed_provider) LIKE 'zoder.%'" in tx.sql
    assert "claimed_provider LIKE 'custom.%'" not in tx.sql


def test_pg_adapter_commit_clears_transaction_before_close():
    class Transaction:
        def __init__(self):
            self.commits = 0
            self.rollbacks = 0
        async def commit(self):
            self.commits += 1
        async def rollback(self):
            self.rollbacks += 1

    tx = Transaction()
    adapter = costs._PgAdapterConnection(SimpleNamespace())
    adapter._tx = tx
    adapter._started = True
    async def finish():
        await adapter.commit()
        assert adapter._tx is None
        assert not adapter._started
        await adapter.close()
    asyncio.run(finish())
    assert (tx.commits, tx.rollbacks) == (1, 0)


def test_dry_run_and_apply_rerun(monkeypatch, capsys):
    conn = FakeConnection()
    estimate = SimpleNamespace(usd=1.0, source="test", evidence=lambda: {"source": "test"})
    monkeypatch.setattr(costs, "estimate_job_cost", lambda *args: estimate)
    asyncio.run(costs.recompute_pg(conn))
    assert [sql.split()[0] for sql, _ in conn.calls] == ["BEGIN", "SELECT", "COMMIT"]
    query, params = conn.calls[1]
    assert "LOWER(claimed_provider) LIKE 'custom.%'" in query
    assert "LOWER(claimed_provider) LIKE 'zoder.%'" in query
    assert params == (costs.CUTOFF,)
    assert any("a: cost 9.0 -> 1.0" in line for line in capsys.readouterr().out.splitlines())

    conn.calls.clear()
    asyncio.run(costs.recompute_pg(conn, apply=True))
    assert [sql.split()[0] for sql, _ in conn.calls] == ["BEGIN", "CREATE", "SELECT", "INSERT", "UPDATE", "COMMIT"]
    assert "ON CONFLICT (id) DO NOTHING" in conn.calls[3][0]
    assert conn.backup == {"a": (9.0, "{}")}
    assert conn.rows[1][-1] == 7.0

    # Force a second rewrite to exercise the backup conflict and retain the oldest values.
    conn.rows[0] = (*conn.rows[0][:5], "{}", 2.0)
    conn.calls.clear()
    asyncio.run(costs.recompute_pg(conn, apply=True))
    assert conn.backup == {"a": (9.0, "{}")}
    assert conn.rows[1][-1] == 7.0


def test_apply_failure_rolls_back(monkeypatch):
    conn = FakeConnection()
    conn.fail_update = True
    monkeypatch.setattr(costs, "estimate_job_cost", lambda *args: SimpleNamespace(
        usd=1.0, source="test", evidence=lambda: {}))
    with pytest.raises(RuntimeError, match="update failed"):
        asyncio.run(costs.recompute_pg(conn, apply=True))
    assert conn.calls[-1][0] == "ROLLBACK"
    assert not conn.backup


def test_run_pg_dry_run_has_no_writes(monkeypatch):
    conn = FakeConnection()
    async def connect(dsn):
        assert dsn == "test-dsn"
        return conn
    monkeypatch.setitem(sys.modules, "asyncpg", SimpleNamespace(connect=connect))
    monkeypatch.setattr(costs, "estimate_job_cost", lambda *args: SimpleNamespace(
        usd=1.0, source="test", evidence=lambda: {}))
    asyncio.run(costs._run_pg(SimpleNamespace(dsn="test-dsn", apply=False)))
    assert [sql.split()[0] for sql, _ in conn.calls] == ["BEGIN", "SELECT", "COMMIT", "CLOSE"]
