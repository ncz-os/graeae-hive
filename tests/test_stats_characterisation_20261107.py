"""Characterize stats handlers from the deploy/integrate-20261017 baseline."""

from __future__ import annotations

import asyncio
import unittest
from unittest import mock

from fastapi import HTTPException

from hive.bus.routers import stats


class _Connection:
    def __init__(self, tx):
        self.tx = tx

    async def __aenter__(self):
        return self.tx

    async def __aexit__(self, *exc):
        return False


class _Repo:
    def connection(self):
        return _Connection(self.tx)

    def __init__(self):
        self.tx = object()
        self.calls = []
        self.cache_result = {"hits": 3, "misses": 2, "savings_usd": 0.125, "top": []}
        self.cost_rows = None

    async def worker_stats_rows(self, tx, **kwargs):
        self.calls.append(("workers", tx, kwargs))
        return [{"worker_id": "w1", "score": 0.75}]

    async def cache_stats(self, tx, **kwargs):
        self.calls.append(("cache", tx, kwargs))
        return self.cache_result

    async def cost_stats_rows(self, tx, **kwargs):
        self.calls.append(("costs", tx, kwargs))
        if self.cost_rows is not None:
            return self.cost_rows
        return [
            {"group": "a", "job_count": 2, "tokens_in": 100, "tokens_out": 20, "estimated_cost_usd": 0.12346},
            {"group": "b", "job_count": 1, "tokens_in": None, "tokens_out": 5, "estimated_cost_usd": None},
        ]


class TestStatsRouter(unittest.TestCase):
    def setUp(self):
        self.repo = _Repo()
        self.patch = mock.patch.object(stats, "hive_repo", return_value=self.repo)
        self.patch.start()

    def tearDown(self):
        self.patch.stop()

    def run_async(self, coro):
        return asyncio.run(coro)

    def test_worker_stats_defaults_shape_and_filters(self):
        result = self.run_async(stats.worker_stats())
        self.assertEqual(result, {"count": 1, "workers": [{"worker_id": "w1", "score": 0.75}]})
        name, tx, args = self.repo.calls[-1]
        self.assertEqual((name, tx), ("workers", self.repo.tx))
        self.assertEqual(args, {"kind": None, "include_system": False, "top_n": 30})

    def test_worker_stats_kind_system_opt_in_and_limit_cap(self):
        result = self.run_async(stats.worker_stats(kind="python", top_n=900, include_system=True))
        self.assertEqual(result["count"], len(result["workers"]))
        self.assertEqual(self.repo.calls[-1][2], {"kind": "python", "include_system": True, "top_n": 500})

    def test_worker_stats_nonpositive_and_unparseable_limits_use_default(self):
        for top_n in (0, -2, "not-a-number"):
            with self.subTest(top_n=top_n):
                self.run_async(stats.worker_stats(top_n=top_n))
                self.assertEqual(self.repo.calls[-1][2]["top_n"], 30)

    def test_cache_stats_defaults_and_passthrough(self):
        result = self.run_async(stats.cache_stats())
        self.assertIs(result, self.repo.cache_result)
        self.assertEqual(self.repo.calls[-1], ("cache", self.repo.tx, {"top_n": 20}))

    def test_cache_stats_clamps_and_defaults_invalid_limits(self):
        self.run_async(stats.cache_stats(top_n=700))
        self.assertEqual(self.repo.calls[-1][2], {"top_n": 500})
        for top_n in (0, -2, "not-a-number"):
            with self.subTest(top_n=top_n):
                self.run_async(stats.cache_stats(top_n=top_n))
                self.assertEqual(self.repo.calls[-1][2], {"top_n": 20})

    def test_cost_stats_aggregates_nulls_rounds_and_passes_cutoff(self):
        with mock.patch.object(stats.time, "time", return_value=1_000_000.0):
            result = self.run_async(stats.cost_stats(since_hours=2, group_by="model"))
        self.assertEqual(
            result,
            {
                "since_hours": 2,
                "group_by": "model",
                "totals": {
                    "job_count": 3,
                    "tokens_in": 100,
                    "tokens_out": 25,
                    "estimated_cost_usd": 0.1235,
                    "ledger_cost_usd": 0,
                },
                "buckets": [
                    {"group": "a", "job_count": 2, "tokens_in": 100, "tokens_out": 20, "estimated_cost_usd": 0.12346},
                    {"group": "b", "job_count": 1, "tokens_in": None, "tokens_out": 5, "estimated_cost_usd": None},
                ],
            },
        )
        name, tx, args = self.repo.calls[-1]
        self.assertEqual((name, tx, args["group_by"]), ("costs", self.repo.tx, "model"))
        self.assertEqual(args["cutoff"], 1_000_000.0 - 2 * 3600)

    def test_cost_stats_defaults_to_seven_days_and_provider(self):
        with mock.patch.object(stats.time, "time", return_value=1_000_000.0):
            result = self.run_async(stats.cost_stats())
        self.assertEqual((result["since_hours"], result["group_by"]), (168, "provider"))
        self.assertEqual(self.repo.calls[-1][2], {"group_by": "provider", "cutoff": 1_000_000.0 - 168 * 3600})

    def test_cost_stats_negative_window_is_not_rejected(self):
        with mock.patch.object(stats.time, "time", return_value=1_000_000.0):
            result = self.run_async(stats.cost_stats(since_hours=-1))
        self.assertEqual(result["since_hours"], -1)
        self.assertEqual(self.repo.calls[-1][2]["cutoff"], 1_000_000.0 + 3600)

    def test_cost_stats_empty_rows_return_zero_totals(self):
        self.repo.cost_rows = []
        result = self.run_async(stats.cost_stats())
        self.assertEqual(
            result,
            {
                "since_hours": 168,
                "group_by": "provider",
                "totals": {
                    "job_count": 0,
                    "tokens_in": 0,
                    "tokens_out": 0,
                    "estimated_cost_usd": 0,
                    "ledger_cost_usd": 0,
                },
                "buckets": [],
            },
        )

    def test_cost_stats_null_job_count_currently_raises_type_error(self):
        # Known divergence: a future production fix should update this expectation.
        self.repo.cost_rows = [
            {
                "group": "empty-count",
                "job_count": None,
                "tokens_in": None,
                "tokens_out": None,
                "estimated_cost_usd": None,
            }
        ]
        with self.assertRaises(TypeError):
            self.run_async(stats.cost_stats())

    def test_cost_stats_accepts_all_supported_groups(self):
        for group_by in ("provider", "model", "runtime", "cost_tier", "claimed_by", "day", "kind"):
            with self.subTest(group_by=group_by):
                result = self.run_async(stats.cost_stats(group_by=group_by))
                self.assertEqual(result["group_by"], group_by)
                self.assertEqual(self.repo.calls[-1][2]["group_by"], group_by)

    def test_cost_stats_rejects_unknown_group_with_422(self):
        with self.assertRaises(HTTPException) as raised:
            self.run_async(stats.cost_stats(group_by="unknown"))
        self.assertEqual(raised.exception.status_code, 422)
        self.assertEqual(
            raised.exception.detail,
            "group_by must be one of: provider, model, runtime, cost_tier, claimed_by, day, kind",
        )
        self.assertEqual(self.repo.calls, [])
