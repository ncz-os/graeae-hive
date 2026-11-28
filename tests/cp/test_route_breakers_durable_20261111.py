"""Per-route failure counts and breakers are durable in cp.db (DOCTOR-RETIREMENT.md row 34, 2026-11-11).

The legacy ``route_breaker`` kept per-route failure counts in the doctor's
durable store. The reviewer loop's circuit (three failures in the last ten
outcomes, or any rate limit, opens a route for ten minutes) was computed from
each tick's bus listing alone, so a runner restart or one failed bus read
closed every open circuit at once. The counts and the open windows now live
in the ``route_breakers`` table beside ``routes``, and the route picker reads
them every tick.
"""

from __future__ import annotations

import asyncio
import logging
from unittest import mock

from hive.cp import routes as cp_routes
from hive.cp import runner
from hive.cp.store import cp_connection

ROSTER = [
    {
        "id": "r-oss",
        "model_id": "gpt-oss-20b",
        "family": "openai",
        "location": "local",
        "provider_id": "local",
        "concurrency": 12,
        "flags": {"priority": 0},
    },
    {
        "id": "r-muse",
        "model_id": "muse-spark-1.3",
        "family": "meta",
        "location": "hosted",
        "provider_id": "meta",
        "concurrency": 8,
        "flags": {"priority": 1},
    },
]
NOW = 10_000.0


class _Bus:
    jobs_ok = True

    def __init__(self, jobs):
        self.rows = jobs


def _failed(model, at, *, rate_limited=False):
    result = {"error": "HTTP 429 rate_limit"} if rate_limited else {"error": "worker crashed"}
    return {
        "kind": "review:build:zeroclaw",
        "status": "failed",
        "preferred_models": [model],
        "ended_at": at,
        "result": result,
    }


def _env(tmp_path):
    return {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}


def _tick(tmp_path, jobs, *, now, bus=True):
    async def go():
        async with cp_connection(_env(tmp_path)) as conn:
            await runner.ensure_schema(conn)
            with mock.patch.object(
                cp_routes,
                "routes_from_roster",
                lambda *a, **k: [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in ROSTER],
            ):
                await runner.decide_reviewer(conn, [], now=now, bus=_Bus(jobs) if bus else None)
        async with cp_connection(_env(tmp_path)) as fresh:
            return await cp_routes.breaker_rows(fresh)

    return asyncio.run(go())


# -- the pure counts -------------------------------------------------------------


def test_counts_use_the_same_sample_the_circuit_judges():
    outcomes = [cp_routes.ReviewOutcome("m", NOW - 30 * i, ok=(i % 2 == 0)) for i in range(15)]
    outcomes.append(cp_routes.ReviewOutcome("m", NOW - 3600, ok=False))  # outside the evidence window
    counts = cp_routes.route_failure_counts(outcomes, NOW)
    # all fifteen recent outcomes fall inside the 600 s evidence window; the newest ten (i = 0..9) are the
    # sample, and the odd ones (five) failed. The hour-old failure is outside the window.
    assert counts["m"]["outcomes"] == 10
    assert counts["m"]["failures"] == 5
    assert counts["m"]["last_at"] == NOW
    assert cp_routes.route_circuit(outcomes, NOW) == {"m": NOW + cp_routes.CIRCUIT_OPEN_SEC}


# -- the ledger --------------------------------------------------------------------


def test_an_opened_circuit_is_persisted_extended_and_counted_as_one_trip(tmp_path):
    async def go():
        async with cp_connection(_env(tmp_path)) as conn:
            counts = {"m": {"outcomes": 4, "failures": 3, "rate_limited": 0, "last_at": NOW}}
            await cp_routes.record_breakers(conn, counts, {"m": NOW + 600}, now=NOW)
            first = (await cp_routes.breaker_rows(conn))["m"]
            # still open: a later, shorter window never shortens it and is the same trip
            await cp_routes.record_breakers(conn, counts, {"m": NOW + 300}, now=NOW + 60)
            second = (await cp_routes.breaker_rows(conn))["m"]
            # lapsed, then opened again: a new trip with a new opened_at
            await cp_routes.record_breakers(conn, counts, {"m": NOW + 2000}, now=NOW + 1000)
            third = (await cp_routes.breaker_rows(conn))["m"]
            still = await cp_routes.open_breakers(conn, NOW + 1500)
            gone = await cp_routes.open_breakers(conn, NOW + 2001)
            return first, second, third, still, gone

    first, second, third, still, gone = asyncio.run(go())
    assert (first["failures"], first["outcomes"], first["trips"], first["open_until"]) == (3, 4, 1, NOW + 600)
    assert first["opened_at"] == NOW
    assert (second["trips"], second["open_until"], second["opened_at"]) == (1, NOW + 600, NOW)
    assert (third["trips"], third["open_until"], third["opened_at"]) == (2, NOW + 2000, NOW + 1000)
    assert still == {"m": NOW + 2000}
    assert gone == {}


def test_a_route_with_no_sample_this_tick_keeps_its_row(tmp_path):
    async def go():
        async with cp_connection(_env(tmp_path)) as conn:
            await cp_routes.record_breakers(
                conn,
                {"m": {"outcomes": 3, "failures": 3, "rate_limited": 0, "last_at": NOW}},
                {"m": NOW + 600},
                now=NOW,
            )
            await cp_routes.record_breakers(conn, {"other": {"outcomes": 1, "failures": 0}}, {}, now=NOW + 10)
            return await cp_routes.breaker_rows(conn)

    rows = asyncio.run(go())
    assert rows["m"]["failures"] == 3 and rows["m"]["open_until"] == NOW + 600
    assert rows["other"]["open_until"] is None and rows["other"]["trips"] == 0


def test_no_table_is_no_open_breaker():
    class NoTable:
        async def execute(self, *_a):
            raise RuntimeError("no such table: route_breakers")

    assert asyncio.run(cp_routes.open_breakers(NoTable(), NOW)) == {}


# -- the reviewer loop reads them ---------------------------------------------------


def test_the_reviewer_loop_records_the_counts_and_honours_the_breaker_after_the_sample_is_gone(tmp_path, caplog):
    caplog.set_level(logging.WARNING, logger=runner.LOGGER.name)
    rows = _tick(tmp_path, [_failed("gpt-oss-20b", NOW - 10 * i) for i in range(3)], now=NOW)
    assert rows["gpt-oss-20b"]["failures"] == 3
    assert rows["gpt-oss-20b"]["trips"] == 1
    assert rows["gpt-oss-20b"]["open_until"] == NOW + cp_routes.CIRCUIT_OPEN_SEC
    assert "route circuit open for gpt-oss-20b" in caplog.text

    # a later tick that cannot read the bus at all still keeps the route out of the pick
    caplog.clear()
    _tick(tmp_path, [], now=NOW + 60, bus=False)
    assert "route circuit open for gpt-oss-20b" in caplog.text

    # once the window has lapsed and nothing new failed, the route is back
    caplog.clear()
    _tick(tmp_path, [], now=NOW + cp_routes.CIRCUIT_OPEN_SEC + 1)
    assert "route circuit open" not in caplog.text


def test_a_healthy_route_is_counted_but_never_opened(tmp_path):
    ok = {
        "kind": "review:build:zeroclaw",
        "status": "done",
        "preferred_models": ["muse-spark-1.3"],
        "ended_at": NOW,
        "result": {"review_verdict": "approve"},
    }
    rows = _tick(tmp_path, [ok, dict(ok, ended_at=NOW - 5)], now=NOW)
    assert rows["muse-spark-1.3"]["outcomes"] == 2
    assert rows["muse-spark-1.3"]["failures"] == 0
    assert rows["muse-spark-1.3"]["open_until"] is None
