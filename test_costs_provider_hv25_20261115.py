"""NG2-HV-025: /v1/stats/costs?group_by=provider must group by claimed_provider.

Failing-first regression: the provider bucket was a CASE over the legacy
``result.agent_alias`` (hive_deepseek_pro_1/groq/xai/nvidia -> 'codex',
hive_siliconflow% -> 'siliconflow', hive_groq% -> 'groq', hive_xai% -> 'xai')
that maps retired aliases onto today's fleet and misses every current
provider (muse/mimo/minimax-direct/arcee/eih/freebuff). Jobs seeded with
today's claimed_provider values must come back under those same labels —
the alias CASE currently overrides them for legacy aliases.
"""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import unittest
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")
os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import time as _time  # noqa: E402

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402

NOW = _time.time()

# (job id, claimed_model, claimed_provider, agent_alias, est cost)
# Legacy aliases that the old CASE overrode sit next to today's fleet labels;
# every row's bucket must equal its claimed_provider.
FLEET_JOBS = [
    ("hv25-xai", "xai/grok-4.1-fast", "xai", "hive_xai_1", 0.10),
    ("hv25-deepseek", "deepseek-direct/deepseek-flash", "deepseek-direct", "hive_deepseek_pro_1", 0.20),
    ("hv25-groq", "groq/gpt-oss-20b", "groq", "hive_groq_1", 0.30),
    ("hv25-siliconflow", "xai/grok-4.1-fast", "xai", "hive_siliconflow_9", 0.40),
    ("hv25-muse", "meta/muse-spark-1.3-contributor", "meta", None, 0.50),
    ("hv25-mimo", "xiaomi/mimo-v2.6-flash", "xiaomi", None, 0.60),
    ("hv25-minimax", "minimax/minimax-m3.1-flash", "minimax", "hive_minimax_7", 0.70),
    ("hv25-arcee", "arcee/zai-org/glm-5.3", "arcee", None, 0.80),
    ("hv25-nvidia", "nvidia/nemotron-35", "nvidia", "hive_nvidia_1", 0.90),
    ("hv25-unset", "arcee/zai-org/glm-5.3", None, None, 1.00),
    ("hv25-unset-model", None, None, None, 1.10),
]


def _run(coro):
    return asyncio.run(coro())


class ProviderGroupingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._td = tempfile.TemporaryDirectory()
        cls._env = mock.patch.dict(
            os.environ, {"AGENT_BUS_DB": os.path.join(cls._td.name, "hv25.db"), "HIVE_BACKEND": "sqlite"}
        )
        cls._env.start()
        for var in ("MNEMOS_URL", "MNEMOS_TOKEN", "HIVE_SHARED_SECRET", "HIVE_BUS_ADMIN_TOKEN"):
            os.environ.pop(var, None)
        cls._repo_patch = mock.patch.object(_deps, "_HIVE_REPO", None)
        cls._repo_patch.start()
        _run(lambda: hive_repo().init())

        async def _mk():
            repo = hive_repo()
            async with repo.connection() as db:
                for jid, model, prov, alias, cost in FLEET_JOBS:
                    res = json.dumps({"agent_alias": alias}) if alias else None
                    await db.execute(
                        "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, ended_at, "
                        "tokens_in, tokens_out, estimated_cost_usd, claimed_model, claimed_provider, result) "
                        "VALUES (?, 'urn:agent:test:hv25', 'loop', 'done', ?, ?, 10, 5, ?, ?, ?, ?)",
                        (jid, NOW - 1000, NOW - 100, cost, model, prov, res),
                    )
                await db.commit()

        _run(_mk)

    @classmethod
    def tearDownClass(cls):
        cls._repo_patch.stop()
        cls._env.stop()
        cls._td.cleanup()

    def test_provider_buckets_equal_claimed_provider(self):
        async def _do():
            transport = httpx.ASGITransport(app=agent_bus.app)
            async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
                r = await c.get("/v1/stats/costs", params={"since_hours": 100, "group_by": "provider"})
                return r.status_code, r.json()

        code, data = _run(_do)
        self.assertEqual(code, 200, data)
        got = {b["bucket"]: b for b in data["buckets"]}
        expected = {
            "xai": {"job_count": 2, "estimated_cost_usd": 0.5},  # hv25-xai + hv25-siliconflow
            "deepseek-direct": {"job_count": 1, "estimated_cost_usd": 0.2},
            "groq": {"job_count": 1, "estimated_cost_usd": 0.3},
            "meta": {"job_count": 1, "estimated_cost_usd": 0.5},
            "xiaomi": {"job_count": 1, "estimated_cost_usd": 0.6},
            "minimax": {"job_count": 1, "estimated_cost_usd": 0.7},
            "arcee": {"job_count": 2, "estimated_cost_usd": 1.8},  # hv25-arcee + hv25-unset (registry fallback)
            "nvidia": {"job_count": 1, "estimated_cost_usd": 0.9},
            "unknown": {"job_count": 1, "estimated_cost_usd": 1.1},  # hv25-unset-model only
        }
        self.assertEqual(set(got), set(expected))
        for bucket, exp in expected.items():
            self.assertEqual(got[bucket]["job_count"], exp["job_count"], bucket)
            self.assertEqual(got[bucket]["estimated_cost_usd"], exp["estimated_cost_usd"], bucket)
        self.assertNotIn("codex", got)
        self.assertNotIn("siliconflow", got)

    def test_registry_model_fallback_when_provider_unset(self):
        """A job with a registry-known claimed_model but no claimed_provider
        groups under the registry model key's provider half (arcee for
        arcee/zai-org/glm-5.3) instead of 'unknown'."""
        repo = hive_repo()

        async def _q():
            async with repo.connection() as tx:
                return await repo.cost_stats_rows(tx, group_by="provider", cutoff=NOW - 3600)

        rows = _run(_q)
        buckets = {r["bucket"]: r["job_count"] for r in rows}
        # hv25-unset carries model arcee/zai-org/glm-5.3 with NULL provider:
        # the registry fallback puts it in 'arcee' (job_count 2 there), leaving
        # only the model-less row in 'unknown'.
        self.assertEqual(buckets.get("arcee"), 2)
        self.assertEqual(buckets.get("unknown"), 1)

    def test_ledger_cost_column_present(self):
        """Buckets carry ledger_cost_usd from api_usage_day (NG2-HV-022);
        NULL/empty ledger surfaces as 0.0, never NULL."""
        repo = hive_repo()

        async def _q():
            async with repo.connection() as tx:
                return await repo.cost_stats_rows(tx, group_by="provider", cutoff=NOW - 3600)

        rows = _run(_q)
        self.assertTrue(rows)
        for row in rows:
            self.assertIn("ledger_cost_usd", row, row)
            self.assertIsNotNone(row["ledger_cost_usd"], row)
            self.assertGreaterEqual(row["ledger_cost_usd"], 0.0, row)

    def test_ledger_cost_sums_seeded_day_rollup(self):
        """Positive path: api_usage_day rows roll up per provider into the
        matching bucket and into totals['ledger_cost_usd']; a provider with
        no day rows reports 0.0."""
        repo = hive_repo()

        async def _seed():
            async with repo.connection() as tx:
                await tx.execute(
                    "CREATE TABLE IF NOT EXISTS api_usage_day (day TEXT, provider TEXT, model TEXT, "
                    "calls INT, tokens INT, cost_usd REAL, estimated_usd REAL)"
                )
                await tx.execute("DELETE FROM api_usage_day")
                today = _time.strftime("%Y-%m-%d", _time.gmtime(NOW))
                old = _time.strftime("%Y-%m-%d", _time.gmtime(NOW - 30 * 86400))
                await tx.execute(
                    "INSERT INTO api_usage_day (day, provider, model, calls, tokens, cost_usd, estimated_usd) "
                    "VALUES (?, 'meta', 'meta/m1', 3, 300, 1.25, 0.0), "
                    "(?, 'meta', 'meta/m2', 2, 200, 0.75, 0.0), "
                    "(?, 'xai', 'xai/grok-4.1-fast', 1, 100, 2.5, 0.0), "
                    "(?, 'meta', 'meta/m-old', 9, 900, 99.0, 0.0)",
                    (today, today, today, old),
                )
                await tx.commit()

        _run(_seed)
        self.addCleanup(lambda: _run(_drop))

        async def _drop():
            async with repo.connection() as tx:
                await tx.execute("DELETE FROM api_usage_day")
                await tx.commit()

        async def _q():
            async with repo.connection() as tx:
                return await repo.cost_stats_rows(tx, group_by="provider", cutoff=NOW - 3600)

        buckets = {r["bucket"]: r for r in _run(_q)}
        # 1.25 + 0.75 across two meta models; xai exact; groq has no day rows.
        # The 99.0 stale-day row (30 days old) is outside the query window and
        # must not leak into the bucket: scoped to the same window, not
        # lifetime spend.
        self.assertEqual(buckets["meta"]["ledger_cost_usd"], 2.0)
        self.assertEqual(buckets["xai"]["ledger_cost_usd"], 2.5)
        self.assertEqual(buckets["groq"]["ledger_cost_usd"], 0.0)

    def test_provider_query_uses_no_agent_alias_case(self):
        """The provider selector reads no retired agent_alias patterns."""
        from hive.persistence.sqlite import SqliteHiveRepository

        calls = []

        class _Cur:
            def __init__(self, sink, sql, params):
                sink.append((sql, params))

            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                return False

            async def fetchall(self):
                return []

            def __aiter__(self):
                async def gen():
                    if False:
                        yield None

                return gen()

        class _Tx:
            def execute(self, sql, params=()):
                return _Cur(calls, sql, params)

        async def _capture():
            await SqliteHiveRepository.cost_stats_rows(
                SqliteHiveRepository.__new__(SqliteHiveRepository), _Tx(), group_by="provider", cutoff=0.0
            )

        asyncio.run(_capture())
        self.assertTrue(calls)
        sql = calls[0][0].lower()
        self.assertNotIn("agent_alias", sql)
        self.assertNotIn("hive_siliconflow", sql)
        self.assertNotIn("codex", sql)
        # The ledger read is windowed to the same day range as the jobs query.
        self.assertTrue(any("api_usage_day" in s[0].lower() and "day >=" in s[0].lower() for s in calls[1:]),
                        calls)

    def test_fold_unit_null_duration_stays_null_and_leaks_no_model_key(self):
        """Fold without a DB: NULL SQL averages contribute no weight and stay
        NULL; unknown-provider rows with an org-prefixed model key (zai-org/…)
        stay 'unknown'; the internal claimed_model column is dropped."""
        from hive.persistence.sqlite import _fold_provider_model_fallback

        rows = [
            {"bucket": "unknown", "job_count": 2, "tokens_in": 20, "tokens_out": 10,
             "estimated_cost_usd": 1.0, "avg_duration_sec": None, "claimed_model": "arcee/zai-org/glm-5.3"},
            {"bucket": "arcee", "job_count": 1, "tokens_in": 10, "tokens_out": 5,
             "estimated_cost_usd": 0.8, "avg_duration_sec": 100.0, "claimed_model": "arcee/zai-org/glm-5.3"},
            {"bucket": "unknown", "job_count": 1, "tokens_in": 1, "tokens_out": 1,
             "estimated_cost_usd": 0.1, "avg_duration_sec": None, "claimed_model": "zai-org/glm-5.3"},
            {"bucket": "unknown", "job_count": 1, "tokens_in": 1, "tokens_out": 1,
             "estimated_cost_usd": 0.1, "avg_duration_sec": None, "claimed_model": "/x"},
            {"bucket": "unknown", "job_count": 1, "tokens_in": 1, "tokens_out": 1,
             "estimated_cost_usd": 0.1, "avg_duration_sec": None, "claimed_model": None},
        ]
        out = {r["bucket"]: r for r in _fold_provider_model_fallback(rows)}
        # 2 NULL-duration rows + 1×100s row fold into arcee: avg over the one
        # row that carried a duration; counts/sums cover all three rows.
        self.assertEqual(out["arcee"]["job_count"], 3)
        self.assertEqual(out["arcee"]["avg_duration_sec"], 100.0)
        # Org-prefixed, empty-head and model-less rows stay 'unknown' with a
        # NULL average (no 0.0 fabrication).
        self.assertEqual(out["unknown"]["job_count"], 3)
        self.assertIsNone(out["unknown"]["avg_duration_sec"])
        for r in out.values():
            self.assertNotIn("claimed_model", r)


if __name__ == "__main__":
    unittest.main()
