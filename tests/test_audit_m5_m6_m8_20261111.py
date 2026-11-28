"""Audit 2026-11-11: M5 (per-day cost bucket on Postgres), M6 (the MiniMax pool
counts every MiniMax model), M8 (a failed control-plane read is not "no facts").
"""

from __future__ import annotations

import json
import logging
import os
import re
import tempfile
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus  # noqa: E402
from hive import scheduler as sched  # noqa: E402
from hive.bus.domain import review_dispatch  # noqa: E402
from hive.persistence import postgres as pg_mod  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
NOW = 1_700_000_000.0  # 2023-11-14T22:13:20Z


class _Db(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "t.db"))
        await self.repo.init(agent_bus.SCHEMA)


class M5PerDayBucket(_Db):
    def test_postgres_defines_the_date_compat_function(self):
        fns = [f for f in pg_mod.PG_COMPAT_FUNCTIONS if "FUNCTION date(v double precision, modifier text)" in f]
        assert len(fns) == 1, "one date(epoch, 'unixepoch') twin"
        assert "'YYYY-MM-DD')" in fns[0]
        assert "FUNCTION datetime(v double precision, modifier text)" in "".join(pg_mod.PG_COMPAT_FUNCTIONS)

    async def test_sqlite_groups_by_utc_day(self):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, ended_at, estimated_cost_usd) "
                "VALUES ('j1', 'urn:s', 'fix:test', 'done', ?, ?, 0.5)",
                (NOW - 10, NOW),
            )
            await tx.commit()
            rows = await self.repo.cost_stats_rows(tx, group_by="day", cutoff=0.0)
        assert [r["bucket"] for r in rows] == ["2023-11-14"], rows


class M6MinimaxPool(_Db):
    def test_every_minimax_model_is_the_pool(self):
        assert sched.is_minimax_route("minimax", "minimax-m3")
        assert sched.is_minimax_route("minimax", "MiniMax-M3.1-Flash-Preview")
        assert sched.is_minimax_route("openai", "minimax-m3.1-flash")  # the EIH-rewrite legacy label
        assert sched.is_minimax_route("minimax", None)
        assert not sched.is_minimax_route("deepseek", "deepseek-flash")
        assert not sched.is_minimax_route(None, "qwen38")

    def test_the_stale_eih_rewrite_targets_the_pool_model(self):
        src = (ROOT / "hive" / "bus" / "routers" / "agents.py").read_text()
        assert "minimax-m2.7" not in src
        assert re.search(r'if "gpt-5\.5" in model or "eih" in model:\s+model = sched\.MINIMAX_MODEL', src)

    async def _lease(self, job_id: str, model: str, provider: str = "minimax", preferred=None) -> None:
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_by, claimed_model, "
                "claimed_provider, claim_lease_expires_at, preferred_models) VALUES (?, 'urn:s', 'fix:test', "
                "'running', ?, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    NOW,
                    f"urn:agent:zeroclaw:h:{job_id}",
                    model,
                    provider,
                    NOW + 600,
                    json.dumps(preferred) if preferred else None,
                ),
            )
            await tx.commit()

    async def test_pool_occupancy_counts_m3_and_flash_and_pinned_rows(self):
        await self._lease("a", "minimax-m3")
        await self._lease("b", "MiniMax-M3.1-Flash-Preview", preferred=["MiniMax-M3.1-Flash-Preview"])
        await self._lease("c", "minimax-m3", provider="openai")
        await self._lease("d", "deepseek-flash", provider="deepseek")
        async with self.repo.connection() as tx:
            rows = await self.repo.pool_occupancy(
                tx,
                provider=sched.MINIMAX_PROVIDER,
                model=sched.MINIMAX_MODEL,
                now=NOW,
                model_prefix=sched.MINIMAX_MODEL_PREFIX,
            )
        assert sorted(r[1] for r in rows) == ["a", "b", "c"], rows

    async def test_an_expired_minimax_lease_is_not_counted(self):
        await self._lease("a", "minimax-m3")
        async with self.repo.connection() as tx:
            rows = await self.repo.pool_occupancy(
                tx, provider="minimax", model="minimax-m3", now=NOW + 700, model_prefix="minimax"
            )
        assert rows == []


class _Raising:
    def __init__(self, exc):
        self._exc = exc

    async def __aenter__(self):
        raise self._exc

    async def __aexit__(self, *a):
        return None


class _Conn:
    def __init__(self, row):
        self._row = row

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return None

    async def execute(self, sql, params):
        conn = self

        class _Cur:
            async def fetchone(self_inner):
                return conn._row

        return _Cur()


class M8JudgedHead(unittest.IsolatedAsyncioTestCase):
    async def test_no_row_is_the_empty_head(self):
        with mock.patch("hive.cp.store.cp_connection", lambda: _Conn(None)):
            assert await review_dispatch.judged_head_of_row("j") == ""

    async def test_facts_give_the_judged_head(self):
        facts = json.dumps({"delivered_head": "abc1234"})
        with mock.patch("hive.cp.store.cp_connection", lambda: _Conn((facts,))):
            head = await review_dispatch.judged_head_of_row("j")
        assert head == "abc1234", head

    async def test_a_store_without_the_table_has_no_facts(self):
        import sqlite3

        with mock.patch(
            "hive.cp.store.cp_connection", lambda: _Raising(sqlite3.OperationalError("no such table: lifecycle"))
        ):
            with self.assertLogs("hive.bus.review_dispatch", level=logging.WARNING):
                assert await review_dispatch.judged_head_of_row("j") == ""

    async def test_a_failed_read_is_logged_and_raised(self):
        with mock.patch("hive.cp.store.cp_connection", lambda: _Raising(OSError("cp.db locked"))):
            with self.assertLogs("hive.bus.review_dispatch", level=logging.ERROR) as logs:
                with self.assertRaises(OSError):
                    await review_dispatch.judged_head_of_row("j")
        assert any("control-plane read failed" in line for line in logs.output), logs.output
