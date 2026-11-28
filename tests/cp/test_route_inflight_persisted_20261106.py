"""The routes ledger shows the reviews actually in flight (operator 2026-11-06).

/v1/cp/routes reported in_flight 0 for every route (updated None) while ~37 review jobs were claimed or
queued: the reviewer loop measured the load from the bus every tick to pick a route, but never wrote it
back, so the board's reviewer slots always read empty.
"""

from __future__ import annotations

import asyncio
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


class _Bus:
    """The production BusSnapshot shape: the job listing lives in ``rows`` (2026-11-06: reading ``jobs`` found
    nothing in production, so the measured review load was never computed).

    ``jobs`` is kept as an alias of ``rows`` so the double also works for any
    caller still reading the older name, and ``test_bus_snapshot_keeps_the_rows_name``
    pins the production attribute so the two cannot drift apart silently.
    """

    jobs_ok = True

    def __init__(self, jobs):
        self.rows = jobs
        self.jobs = jobs


def test_bus_snapshot_keeps_the_rows_name():
    """The production snapshot carries the listing in ``rows``, and the runner reads it there.

    ``rows`` is the name production uses; a double that only had ``jobs`` made the
    measured review load read as empty. This pins the production attribute name so
    the test doubles and the runner cannot drift apart silently again.
    """
    snapshot = runner.BusReads([{"id": "j1", "kind": "review:build:zeroclaw", "status": "claimed"}])
    assert snapshot.rows and not hasattr(snapshot, "jobs")
    assert runner._bus_jobs(snapshot) == snapshot.rows
    # a double that only carries the older name still works: the helper falls back to it
    legacy = _Bus([])
    del legacy.rows
    assert runner._bus_jobs(legacy) == []


def _job(status, model, kind="review:build:zeroclaw"):
    return {"kind": kind, "status": status, "preferred_models": [model]}


def _run(tmp_path, jobs):
    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            with mock.patch.object(
                cp_routes,
                "routes_from_roster",
                lambda *a, **k: [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in ROSTER],
            ):
                await runner.decide_reviewer(conn, [], now=100.0, bus=_Bus(jobs))
        # read back on a NEW connection: production ticks that record no decision never commit, so the
        # write must be committed by the reviewer path itself (live 2026-11-06: routes table had 0 rows)
        async with cp_connection(env) as fresh:
            return {r["id"]: r for r in await cp_routes.ledger_rows(fresh)}

    return asyncio.run(go())


def test_measured_review_load_is_written_to_the_routes_ledger(tmp_path):
    rows = _run(
        tmp_path,
        [
            _job("claimed", "gpt-oss-20b"),
            _job("claimed", "gpt-oss-20b"),
            _job("queued", "gpt-oss-20b"),
            _job("claimed", "muse-spark-1.3"),
            _job("done", "muse-spark-1.3"),  # finished: not in flight
            _job("claimed", "gpt-oss-20b", kind="build:zeroclaw"),  # not a review
        ],
    )
    assert rows["r-oss"]["in_flight"] == 3
    assert rows["r-muse"]["in_flight"] == 1
    assert rows["r-oss"]["updated_at"] == 100.0


def test_load_falls_to_zero_when_reviews_finish(tmp_path):
    _run(tmp_path, [_job("claimed", "gpt-oss-20b")])
    rows = _run(tmp_path, [])
    assert rows["r-oss"]["in_flight"] == 0
