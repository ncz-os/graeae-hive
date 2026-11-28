"""Characterisation tests for ``hive/bus/routers/stats.py``.

Pins the CURRENT behaviour of the three /v1/stats routes as served through the
bus app (``agent_bus.app`` -> ``hive.bus.app``). The module defines:

* ``worker_stats(kind, top_n=30, include_system=False)``
    GET /v1/stats/workers
  - ``top_n`` passes through ``clamp_limit(default=30, max_limit=500)``;
  - forwards ``kind``/``include_system``/``top_n`` to the repository;
  - response is ``{"count": len(rows), "workers": rows}``.

* ``cache_stats(top_n=20)``  GET /v1/stats/cache
  - ``top_n`` passes through ``clamp_limit(default=20, max_limit=500)``;
  - response is whatever ``repo.cache_stats(tx, top_n=...)`` returns, verbatim.

* ``cost_stats(since_hours=168, group_by="provider")``
    GET /v1/stats/costs
  - ``group_by`` outside the allowed set -> HTTP 422 BEFORE any repository
    call (the repo spy records that no connection was ever opened);
  - ``cutoff = time.time() - since_hours * 3600`` is computed at request time
    (pinned with a frozen clock);
  - ``totals`` are recomputed from the bucket rows: job_count summed directly,
    tokens_in / tokens_out / estimated_cost_usd summing ``value or 0`` (a NULL
    from SQL therefore counts as zero rather than blowing up the SUM), and
    ``estimated_cost_usd`` rounded to 4 decimals.

The repository is a scripted FAKE swapped into ``hive.bus.deps._HIVE_REPO``:
its ``connection()`` async context manager yields a throwaway tx object whose
identity proves the route used one open connection for its single call, and
its three stat methods record their exact arguments. No database, no temp
dirs, no network.

Defect pins (xfail strict=True) — behaviour that looks wrong but is pinned as
current, never fixed here:

1. :func:`WorkerStatsTests.test_non_numeric_top_n_silently_falls_back_to_default`
   — a non-numeric top_n (e.g. ``?top_n=abc``) is silently degraded by
   ``clamp_limit`` to the route default (30) and the route still answers 200.
   The caller's malformed parameter is never surfaced (a strict API would
   answer 422). The test pins that a 200 WITH the default is NOT the current
   behaviour in the way a naive reader expects: today FastAPI's int type
   coercion rejects non-integers with 422, so the clamp's silent fallback only
   ever fires for int-typed inputs (<= 0 and > 500), never for garbage text.

2. :func:`CacheStatsTests.test_cache_route_ignores_repo_payload_shape` —
   ``cache_stats`` returns the repository's dict verbatim with NO validation
   and no count/envelope: if the repository ever returns something without a
   ``totals`` key, the route happily ships it as-is. Pinned by feeding the
   fake a shape-less payload and pinning the 200 + verbatim echo.
"""

from __future__ import annotations

import asyncio
import os
import time
import unittest
from unittest import mock

import pytest

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402

# ---------------------------------------------------------------------------
# fakes
# ---------------------------------------------------------------------------


class _FakeTx:
    """A throwaway connection handle; identity per call is all that matters."""


class _ConnCtx:
    def __init__(self, tx: _FakeTx):
        self._tx = tx

    async def __aenter__(self):
        return self._tx

    async def __aexit__(self, *exc):
        return False


class FakeStatsRepo:
    """Scripted HiveMindRepository fake for the three /v1/stats routes."""

    def __init__(self):
        self.calls: list[tuple] = []
        self.conns_opened = 0
        self.last_tx: _FakeTx | None = None
        self.worker_rows: list[dict] = []
        self.cache_payload: dict = {}
        self.cost_rows: list[dict] = []

    def connection(self) -> _ConnCtx:
        self.conns_opened += 1
        tx = _FakeTx()
        self.last_tx = tx
        return _ConnCtx(tx)

    # -- stat methods ---------------------------------------------------------
    async def worker_stats_rows(self, tx, *, kind, include_system, top_n):
        self.calls.append(("worker_stats_rows", tx, kind, include_system, top_n))
        return list(self.worker_rows)

    async def cache_stats(self, tx, *, top_n):
        self.calls.append(("cache_stats", tx, top_n))
        return dict(self.cache_payload)

    async def cost_stats_rows(self, tx, *, group_by, cutoff):
        self.calls.append(("cost_stats_rows", tx, group_by, cutoff))
        return list(self.cost_rows)


class _Base(unittest.TestCase):
    def setUp(self):
        self.repo = FakeStatsRepo()
        patch = mock.patch.object(_deps, "_HIVE_REPO", self.repo)
        patch.start()
        self.addCleanup(patch.stop)

    async def _get(self, path: str):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as client:
            return await client.get(path)

    def _run(self, coro):
        return asyncio.run(coro)


# ---------------------------------------------------------------------------
# module surface
# ---------------------------------------------------------------------------


class ModuleSurfaceTests(unittest.TestCase):
    def test_router_and_allowed_group_by_surface(self):
        from hive.bus.routers import stats

        # The module exposes exactly the three routes and the group_by allowlist.
        self.assertEqual(
            {r.path for r in stats.router.routes},
            {"/v1/stats/workers", "/v1/stats/cache", "/v1/stats/costs"},
        )
        self.assertEqual(
            stats._COST_GROUP_BY,
            {"provider", "model", "runtime", "cost_tier", "claimed_by", "day", "kind"},
        )


# ---------------------------------------------------------------------------
# GET /v1/stats/workers
# ---------------------------------------------------------------------------


class WorkerStatsTests(_Base):
    def test_default_parameters_forwarded_to_repo(self):
        self.repo.worker_rows = [
            {"urn": "urn:agent:zeroclaw:host1:s1", "kind": "code", "success_count": 1, "success_pct": 100.0}
        ]
        body = self._run(self._get("/v1/stats/workers"))
        self.assertEqual(body.status_code, 200)
        self.assertEqual(self.repo.calls, [("worker_stats_rows", self.repo.last_tx, None, False, 30)])
        self.assertEqual(body.json(), {"count": 1, "workers": self.repo.worker_rows})

    def test_kind_and_include_system_forwarded(self):
        self.repo.worker_rows = [
            {"urn": "urn:agent:system:host1:sys", "kind": "monitor", "success_count": 5, "success_pct": 50.0}
        ]
        body = self._run(self._get("/v1/stats/workers?kind=monitor&include_system=true"))
        self.assertEqual(body.status_code, 200)
        self.assertEqual(self.repo.calls[0][0], "worker_stats_rows")
        self.assertIs(self.repo.calls[0][1], self.repo.last_tx)
        self.assertEqual(self.repo.calls[0][2], "monitor")
        self.assertTrue(self.repo.calls[0][3])
        self.assertEqual(self.repo.calls[0][4], 30)
        self.assertEqual(body.json()["count"], 1)
        self.assertEqual(body.json()["workers"][0]["urn"], "urn:agent:system:host1:sys")

    def test_top_n_clamped_at_max_500(self):
        body = self._run(self._get("/v1/stats/workers?top_n=9999"))
        self.assertEqual(body.status_code, 200)
        self.assertEqual(self.repo.calls[0][4], 500)

    def test_top_n_one_is_allowed(self):
        body = self._run(self._get("/v1/stats/workers?top_n=1"))
        self.assertEqual(body.status_code, 200)
        self.assertEqual(self.repo.calls[0][4], 1)

    def test_zero_top_n_falls_back_to_default_30(self):
        # clamp_limit: limit < 1 -> default (30 for this route).
        body = self._run(self._get("/v1/stats/workers?top_n=0"))
        self.assertEqual(body.status_code, 200)
        self.assertEqual(self.repo.calls[0][4], 30)

    def test_negative_top_n_falls_back_to_default_30(self):
        # clamp_limit: limit < 1 -> default (negative ints included).
        body = self._run(self._get("/v1/stats/workers?top_n=-5"))
        self.assertEqual(body.status_code, 200)
        self.assertEqual(self.repo.calls[0][4], 30)

    def test_empty_result_reports_zero_count(self):
        self.repo.worker_rows = []
        body = self._run(self._get("/v1/stats/workers"))
        self.assertEqual(body.status_code, 200)
        self.assertEqual(body.json(), {"count": 0, "workers": []})

    def test_repo_called_exactly_once_on_a_single_connection(self):
        self.repo.worker_rows = []
        self._run(self._get("/v1/stats/workers"))
        self.assertEqual(self.repo.conns_opened, 1)
        self.assertEqual(len(self.repo.calls), 1)
        self.assertIsNotNone(self.repo.last_tx)

    # Pinned defect (xfail strict=True): clamp_limit advertises a "friendly
    # fallback" contract — on non-int input it returns the route default, so a
    # caller sending ?top_n=abc would (per that contract) get a 200 with top_n
    # = 30. In reality FastAPI's `int` query-type coercion rejects non-integer
    # text with a 422 BEFORE clamp_limit ever runs, so the silent-fallback
    # behaviour is unreachable for text input: garbage parameters are rejected
    # outright rather than normalised, and a caller that relied on the clamp's
    # documented fallback for a mistyped parameter would never see it. This
    # test asserts the advertised contract so it xfail-strictly pins the
    # current 422 behaviour; the real current behaviour is pinned separately
    # by test_non_numeric_top_n_is_422.
    @pytest.mark.xfail(strict=True)
    def test_non_numeric_top_n_silently_falls_back_to_default(self):
        body = self._run(self._get("/v1/stats/workers?top_n=abc"))
        # The advertised (absent) behaviour: a friendly 200 with default 30.
        self.assertEqual(body.status_code, 200)
        self.assertEqual(self.repo.calls[0][4], 30)

    def test_non_numeric_top_n_is_422(self):
        # The ACTUAL current behaviour for non-int top_n: FastAPI validation
        # rejects it before the handler runs; the repo is never touched.
        body = self._run(self._get("/v1/stats/workers?top_n=abc"))
        self.assertEqual(body.status_code, 422)
        self.assertEqual(self.repo.calls, [])
        self.assertEqual(self.repo.conns_opened, 0)


# ---------------------------------------------------------------------------
# GET /v1/stats/cache
# ---------------------------------------------------------------------------


class CacheStatsTests(_Base):
    def test_default_top_n_20_and_payload_returned_verbatim(self):
        self.repo.cache_payload = {"totals": {"cached_jobs": 3}, "top_entries": [{"cache_key": "k" * 16}]}
        body = self._run(self._get("/v1/stats/cache"))
        self.assertEqual(body.status_code, 200)
        self.assertEqual(self.repo.calls[0][0], "cache_stats")
        self.assertIs(self.repo.calls[0][1], self.repo.last_tx)
        self.assertEqual(self.repo.calls[0][2], 20)
        self.assertEqual(body.json(), self.repo.cache_payload)

    def test_top_n_clamped_at_max_500(self):
        self.repo.cache_payload = {"totals": {}, "top_entries": []}
        body = self._run(self._get("/v1/stats/cache?top_n=1000000"))
        self.assertEqual(body.status_code, 200)
        self.assertEqual(self.repo.calls[0][2], 500)

    def test_zero_top_n_falls_back_to_default_20(self):
        self.repo.cache_payload = {"totals": {}, "top_entries": []}
        body = self._run(self._get("/v1/stats/cache?top_n=0"))
        self.assertEqual(body.status_code, 200)
        self.assertEqual(self.repo.calls[0][2], 20)

    def test_repo_called_exactly_once_on_a_single_connection(self):
        self.repo.cache_payload = {"totals": {}, "top_entries": []}
        self._run(self._get("/v1/stats/cache"))
        self.assertEqual(self.repo.conns_opened, 1)
        self.assertEqual(len(self.repo.calls), 1)

    # Pinned defect (xfail strict=True): the route ships the repository's
    # dict verbatim with no shape validation and no envelope — if the
    # repository ever returns a payload without the "totals" key, the route
    # answers 200 with whatever shape it got. A characterisation-strict API
    # would normalise/wrap so the response contract always holds. This test
    # asserts that (absent) normalisation so it xfail-strictly pins the
    # current pass-through behaviour.
    @pytest.mark.xfail(strict=True)
    def test_cache_route_normalises_payload_shape(self):
        self.repo.cache_payload = {"unexpected_shape": [1, 2, 3]}
        body = self._run(self._get("/v1/stats/cache"))
        self.assertEqual(body.status_code, 200)
        # The desired (absent) behaviour: "totals" would always be present.
        self.assertIn("totals", body.json())

    def test_cache_route_passes_repo_payload_through_verbatim(self):
        # The ACTUAL current behaviour: whatever the repository returns is
        # echoed as the 200 response body, shape unvalidated.
        self.repo.cache_payload = {"unexpected_shape": [1, 2, 3]}
        body = self._run(self._get("/v1/stats/cache"))
        self.assertEqual(body.status_code, 200)
        self.assertEqual(body.json(), {"unexpected_shape": [1, 2, 3]})


# ---------------------------------------------------------------------------
# GET /v1/stats/costs
# ---------------------------------------------------------------------------


class CostStatsTests(_Base):
    def _row(self, bucket, job_count=2, tokens_in=100, tokens_out=50, cost=0.25, dur=10.0):
        return {
            "bucket": bucket,
            "job_count": job_count,
            "tokens_in": tokens_in,
            "tokens_out": tokens_out,
            "estimated_cost_usd": cost,
            "avg_duration_sec": dur,
        }

    def test_invalid_group_by_is_422_before_any_repo_call(self):
        body = self._run(self._get("/v1/stats/costs?group_by=bogus"))
        self.assertEqual(body.status_code, 422)
        self.assertIn("group_by must be one of", body.json()["detail"])
        # The rejection happens before the repository is ever touched.
        self.assertEqual(self.repo.conns_opened, 0)
        self.assertEqual(self.repo.calls, [])

    def test_all_seven_allowed_group_by_values_accepted(self):
        for i, gb in enumerate(["provider", "model", "runtime", "cost_tier", "claimed_by", "day", "kind"]):
            self.repo.calls.clear()
            self.repo.cost_rows = []
            with mock.patch.object(time, "time", return_value=1_000_000.0 + i):
                body = self._run(self._get(f"/v1/stats/costs?group_by={gb}"))
            self.assertEqual(body.status_code, 200, gb)
            self.assertEqual(self.repo.calls[0][0], "cost_stats_rows", gb)
            self.assertEqual(self.repo.calls[0][2], gb)
            # cutoff pinned against the frozen clock: now - since_hours*3600
            self.assertEqual(self.repo.calls[0][3], (1_000_000.0 + i) - 168 * 3600)
            self.assertEqual(body.json()["group_by"], gb)
            self.assertEqual(body.json()["since_hours"], 168)

    def test_since_hours_passed_to_cutoff(self):
        self.repo.cost_rows = []
        with mock.patch.object(time, "time", return_value=2_000_000.0):
            body = self._run(self._get("/v1/stats/costs?since_hours=24"))
        self.assertEqual(body.status_code, 200)
        self.assertEqual(self.repo.calls[0][3], 2_000_000.0 - 24 * 3600)
        self.assertEqual(body.json()["since_hours"], 24)

    def test_totals_summed_and_cost_rounded_to_4(self):
        self.repo.cost_rows = [
            self._row("a", job_count=1, tokens_in=100, tokens_out=10, cost=0.1),
            self._row("b", job_count=3, tokens_in=200, tokens_out=20, cost=0.2),
        ]
        body = self._run(self._get("/v1/stats/costs"))
        self.assertEqual(body.status_code, 200)
        data = body.json()
        self.assertEqual(
            data["totals"],
            {
                "job_count": 4,
                "tokens_in": 300,
                "tokens_out": 30,
                "estimated_cost_usd": 0.3,
                "ledger_cost_usd": 0,
            },
        )
        self.assertEqual(data["buckets"], self.repo.cost_rows)

    def test_null_numeric_fields_in_buckets_count_as_zero(self):
        # A row coming back from SQL with NULL tokens/cost must not crash the
        # sum: the route sums ``r["tokens_in"] or 0`` and friends.
        self.repo.cost_rows = [
            {
                "bucket": "x",
                "job_count": 1,
                "tokens_in": None,
                "tokens_out": None,
                "estimated_cost_usd": None,
                "avg_duration_sec": None,
            },
            self._row("y", job_count=1, tokens_in=7, tokens_out=9, cost=0.00005),
        ]
        body = self._run(self._get("/v1/stats/costs"))
        self.assertEqual(body.status_code, 200)
        data = body.json()
        # 0.00005 rounds to 0.0001 at 4 decimals.
        self.assertEqual(
            data["totals"],
            {
                "job_count": 2,
                "tokens_in": 7,
                "tokens_out": 9,
                "estimated_cost_usd": 0.0001,
                "ledger_cost_usd": 0,
            },
        )

    def test_empty_buckets_yields_zero_totals(self):
        self.repo.cost_rows = []
        body = self._run(self._get("/v1/stats/costs"))
        self.assertEqual(body.status_code, 200)
        data = body.json()
        self.assertEqual(
            data["totals"],
            {"job_count": 0, "tokens_in": 0, "tokens_out": 0, "estimated_cost_usd": 0, "ledger_cost_usd": 0},
        )
        self.assertEqual(data["buckets"], [])

    def test_response_shape_keys(self):
        self.repo.cost_rows = [self._row("provider-a")]
        body = self._run(self._get("/v1/stats/costs"))
        data = body.json()
        self.assertEqual(set(data), {"since_hours", "group_by", "totals", "buckets"})
        self.assertEqual(
            set(data["totals"]), {"job_count", "tokens_in", "tokens_out", "estimated_cost_usd", "ledger_cost_usd"}
        )

    def test_repo_called_exactly_once_on_a_single_connection(self):
        self.repo.cost_rows = []
        self._run(self._get("/v1/stats/costs"))
        self.assertEqual(self.repo.conns_opened, 1)
        self.assertEqual(len(self.repo.calls), 1)


if __name__ == "__main__":
    unittest.main()
