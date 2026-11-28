"""The durable route breaker half-opens like the doctor's (DOCTOR-RETIREMENT.md row 34, 2026-11-11).

Row 34 ported the per-route breaker into ``route_breakers`` beside ``routes``:
the reviewer loop writes each route's outcomes and open window every tick and
reads the open windows back at pick time. What it did not carry was the
doctor's half-open rule (``hive/workers/route_breaker.py`` ``Breakers.check``):
a lapsed breaker lets ONE probe through, and that probe's failure re-opens the
route at once instead of waiting for three failures in ten. This file pins the
doctor's rule by import, the live review-row shape the reviewer loop reads
(``GET /v1/jobs``: ``kind review:build:zeroclaw``, ``preferred_models``,
``claimed_model``, ``ended_at``, ``result.error``), the read-back at pick time
and the re-close after ``open_until``, then the port: a failure inside the
half-open window re-opens the route (one more trip), a success inside it does
not, and the 3-in-10 rule resumes once the window has passed.
"""

from __future__ import annotations

import asyncio
import dataclasses
from unittest import mock

from hive.cp import reviewer, runner
from hive.cp import routes as cp_routes
from hive.cp.store import cp_connection
from hive.workers import route_breaker

NOW = 10_000.0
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
        "model_id": "muse-spark-1.3-contributor",
        "family": "meta",
        "location": "hosted",
        "provider_id": "meta",
        "concurrency": 8,
        "flags": {"priority": 1},
    },
]


# ---------------------------------------------------------------------------
# the doctor's rule, imported (characterisation)
# ---------------------------------------------------------------------------


def test_the_doctor_breaker_half_opens_for_one_probe_and_re_opens_on_its_failure():
    clock = {"now": NOW}
    breakers = route_breaker.Breakers(clock=lambda: clock["now"])
    for _ in range(route_breaker.SHORT_TRIP_FAILURES):
        breakers.failure("r-oss", route_breaker.OVERLOADED)
    allowed, reason, until = breakers.check("r-oss")
    assert (allowed, until) == (False, NOW + route_breaker.SHORT_OPEN_SEC) and reason.startswith("overloaded until")
    # the window lapses: exactly one caller gets the probe, the next is told it is in flight
    clock["now"] = NOW + route_breaker.SHORT_OPEN_SEC + 1
    assert breakers.check("r-oss")[:2] == (True, "half-open probe")
    assert breakers.check("r-oss")[1] == "overloaded: half-open probe in flight"
    # the probe fails: ONE failure re-opens the breaker for a full window
    breakers.failure("r-oss", route_breaker.TIMEOUT)
    allowed, _reason, until = breakers.check("r-oss")
    assert (allowed, until) == (False, clock["now"] + route_breaker.SHORT_OPEN_SEC)
    # a success closes it
    clock["now"] = until + 1
    assert breakers.check("r-oss")[1] == "half-open probe"
    breakers.success("r-oss")
    assert breakers.check("r-oss") == (True, "", None)


def test_the_port_uses_the_doctor_probe_window():
    assert cp_routes.CIRCUIT_HALF_OPEN_SEC == route_breaker.HALF_OPEN_PROBE_SEC == 600.0


# ---------------------------------------------------------------------------
# the live shape the reviewer loop reads
# ---------------------------------------------------------------------------


def _row(status, *, model=None, claimed_model=None, ended_at=None, result=None):
    """A review child as ``GET /v1/jobs`` lists it (2026-11-11 sample, secrets stripped)."""
    return {
        "id": f"01a1cc{abs(hash((status, model, ended_at))) % 10**6:06d}",
        "kind": "review:build:zeroclaw",
        "status": status,
        "preferred_models": [model] if model else None,
        "claimed_model": claimed_model or model,
        "claimed_runtime": "zeroclaw",
        "ended_at": ended_at,
        "parent_job_id": "01a1cb00-0000-7000-8000-000000000000",
        "result": result if result is not None else {},
    }


def _failed(model, at, *, rate_limited=False):
    result = (
        {"error": "HTTP 429 rate_limit", "failure_reason": "reviewer_unavailable"}
        if rate_limited
        else {
            "attribution": {"scrubbed": 0},
            "base_sha": "f" * 40,
            "branch": "hv/x",
            "close_reason": "worker: the loop failed",
            "commits": [],
            "driver": "zoder",
            "elapsed_s": 41.2,
            "error": "worker crashed: exit 137",
            "exit_code": 137,
            "failure_reason": "reviewer_unavailable",
        }
    )
    return _row("failed", model=model, ended_at=at, result=result)


def _done(model, at):
    return _row(
        "done",
        model=model,
        ended_at=at,
        result={"review_verdict": "approve", "driver": "zoder", "commits": [], "elapsed_s": 300.0},
    )


def test_review_outcome_reads_the_live_rows():
    failed = cp_routes.review_outcome("gpt-oss-20b", _failed("gpt-oss-20b", NOW - 5), NOW)
    assert (failed.ok, failed.rate_limited, failed.at) == (False, False, NOW - 5)
    limited = cp_routes.review_outcome("gpt-oss-20b", _failed("gpt-oss-20b", NOW - 5, rate_limited=True), NOW)
    assert limited.rate_limited is True
    good = cp_routes.review_outcome("muse-spark-1.3-contributor", _done("muse-spark-1.3-contributor", NOW - 5), NOW)
    assert good.ok is True
    # a review still running has no outcome yet
    assert cp_routes.review_outcome("gpt-oss-20b", _row("claimed", model="gpt-oss-20b"), NOW) is None


# ---------------------------------------------------------------------------
# the loop: open at pick time, re-closed after open_until, half-open probe
# ---------------------------------------------------------------------------


class _Bus:
    jobs_ok = True

    def __init__(self, jobs):
        self.rows = jobs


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
            return await cp_routes.breaker_rows(fresh), await cp_routes.open_breakers(fresh, now)

    return asyncio.run(go())


def _pickable(opened, now):
    """The route the reviewer would pick with these windows applied the way the loop applies them."""
    routes = [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in ROSTER]
    routes = [
        dataclasses.replace(
            r, saturated_until=max(float(r.saturated_until or 0.0), opened.get(str(r.model).lower(), 0.0))
        )
        for r in routes
    ]
    picked = reviewer.pick_route(routes, authors=["anthropic"], now=now)
    return picked.model if picked else None


def test_an_open_window_is_read_back_at_pick_time_and_lapses_after_open_until(tmp_path):
    rows, opened = _tick(tmp_path, [_failed("gpt-oss-20b", NOW - 10 * i) for i in range(3)], now=NOW)
    assert rows["gpt-oss-20b"]["trips"] == 1 and opened == {"gpt-oss-20b": NOW + cp_routes.CIRCUIT_OPEN_SEC}
    assert _pickable(opened, NOW) == "muse-spark-1.3-contributor"
    # a tick with no bus still reads the window back
    _rows, opened = _tick(tmp_path, [], now=NOW + 60, bus=False)
    assert opened == {"gpt-oss-20b": NOW + cp_routes.CIRCUIT_OPEN_SEC}
    # once open_until passed the route is back in the pick (priority 0 wins)
    _rows, opened = _tick(tmp_path, [], now=NOW + cp_routes.CIRCUIT_OPEN_SEC + 1)
    assert opened == {}
    assert _pickable(opened, NOW + cp_routes.CIRCUIT_OPEN_SEC + 1) == "gpt-oss-20b"


def test_half_open_breakers_lists_only_the_recently_lapsed(tmp_path):
    async def go():
        async with cp_connection(_env(tmp_path)) as conn:
            counts = {
                "a": {"outcomes": 3, "failures": 3},
                "b": {"outcomes": 3, "failures": 3},
                "c": {"outcomes": 3, "failures": 3},
            }
            await cp_routes.record_breakers(conn, counts, {"a": NOW + 600, "b": NOW + 100, "c": NOW - 2000}, now=NOW)
            return await cp_routes.half_open_breakers(conn, NOW + 200)

    # a: still open; b: lapsed 100 s ago (half open); c: lapsed long ago (closed for good)
    assert asyncio.run(go()) == {"b": NOW + 100}


def test_one_failure_inside_the_half_open_window_re_opens_the_route(tmp_path):
    lapse = NOW + cp_routes.CIRCUIT_OPEN_SEC
    _tick(tmp_path, [_failed("gpt-oss-20b", NOW - 10 * i) for i in range(3)], now=NOW)
    # the probe (one review after the lapse) failed: re-opened, a second trip, a full window
    rows, opened = _tick(tmp_path, [_failed("gpt-oss-20b", lapse + 0.5)], now=lapse + 1)
    assert rows["gpt-oss-20b"]["trips"] == 2
    assert opened == {"gpt-oss-20b": lapse + 1 + cp_routes.CIRCUIT_OPEN_SEC}
    assert _pickable(opened, lapse + 1) == "muse-spark-1.3-contributor"


def test_a_success_inside_the_half_open_window_keeps_the_route_closed(tmp_path):
    lapse = NOW + cp_routes.CIRCUIT_OPEN_SEC
    _tick(tmp_path, [_failed("gpt-oss-20b", NOW - 10 * i) for i in range(3)], now=NOW)
    rows, opened = _tick(tmp_path, [_done("gpt-oss-20b", lapse + 0.5)], now=lapse + 1)
    assert rows["gpt-oss-20b"]["trips"] == 1 and opened == {}
    assert _pickable(opened, lapse + 1) == "gpt-oss-20b"


def test_the_failures_that_opened_the_window_never_count_as_the_probe(tmp_path):
    lapse = NOW + cp_routes.CIRCUIT_OPEN_SEC
    # the same three old failures are still in the listing (inside the evidence window would be
    # impossible 600 s later, so they are placed just before the lapse): none is AFTER the lapse
    _tick(tmp_path, [_failed("gpt-oss-20b", NOW - 10 * i) for i in range(3)], now=NOW)
    rows, opened = _tick(tmp_path, [_failed("gpt-oss-20b", lapse - 5)], now=lapse + 1)
    assert rows["gpt-oss-20b"]["trips"] == 1 and opened == {}


def test_past_the_half_open_window_the_three_in_ten_rule_resumes(tmp_path):
    lapse = NOW + cp_routes.CIRCUIT_OPEN_SEC
    later = lapse + cp_routes.CIRCUIT_HALF_OPEN_SEC + 1
    _tick(tmp_path, [_failed("gpt-oss-20b", NOW - 10 * i) for i in range(3)], now=NOW)
    rows, opened = _tick(tmp_path, [_failed("gpt-oss-20b", later - 1)], now=later)
    assert rows["gpt-oss-20b"]["trips"] == 1 and opened == {}
