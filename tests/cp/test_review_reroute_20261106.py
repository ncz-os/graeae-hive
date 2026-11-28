"""A queued review pinned to a full route escalates to another reviewer (operator 2026-11-06):
"we cannot bottleneck reviews beginning at GPT-OSS; escalate to a different reviewer if GPT-OSS has all slots filled."
"""

import asyncio
import json
import os
import tempfile
import time
import unittest
from pathlib import Path

import pytest

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus
from hive.bus.routers import admin as admin_router
from hive.bus.schemas import ReviewRerouteRequest
from hive.cp import live_registry, live_reviewer, reviewer, runner
from hive.cp.routes import Route
from hive.persistence.sqlite import SqliteHiveRepository

NOW = 1_800_000_000.0


def _uuid7(ts):
    ms = f"{int(ts * 1000):012x}"
    return f"{ms[:8]}-{ms[8:12]}-7000-8000-000000000001"


class _Bus:
    jobs_ok = True

    def __init__(self, jobs):
        self.jobs = jobs


def _routes(oss_in_flight=8):
    return [
        Route(id="r-oss", model="gpt-oss-20b", family="openai", concurrency=8, in_flight=oss_in_flight),
        Route(id="r-mm", model="MiniMax-M3", family="minimax", concurrency=4),
        Route(id="r-muse", model="muse-spark-1.3-contributor", family="meta", concurrency=4),
    ]


def _child(age_s, **over):
    job = {
        "id": _uuid7(NOW - age_s),
        "kind": "review:build:zeroclaw",
        "status": "queued",
        "repo": "mnemos",
        "parent_job_id": "p1",
        "preferred_models": ["gpt-oss-20b"],
    }
    job.update(over)
    return job


@pytest.fixture(autouse=True)
def _reviewable(monkeypatch):
    monkeypatch.setattr(reviewer.review_queue, "_reviewable", lambda entry, repo=None, author_routes=None: True)


def _decide(jobs, routes):
    rows = [{"job_id": "p1", "claimed_model": "qwen38"}]
    return runner.reroute_stuck_reviews(_Bus(jobs), rows, routes, now=NOW)


def test_a_queued_review_on_a_full_route_moves_to_the_best_other_route():
    (d,) = _decide([_child(240)], _routes(oss_in_flight=8))
    assert d["action"] == "reroute_review" and d["tier"] == "automatic"
    assert d["inputs"]["route"] == "r-mm" and d["inputs"]["from_model"] == "gpt-oss-20b"


def test_a_young_child_or_a_route_with_room_is_left_alone():
    assert _decide([_child(30)], _routes(8)) == []
    assert _decide([_child(240)], _routes(oss_in_flight=2)) == []


def test_any_child_older_than_the_hard_limit_moves_even_if_its_route_has_room():
    (d,) = _decide([_child(1000)], _routes(oss_in_flight=2))
    assert d["inputs"]["route"] == "r-mm"


def test_claimed_children_and_other_kinds_are_never_rerouted():
    assert _decide([_child(500, status="claimed"), _child(500, kind="build:zeroclaw")], _routes(8)) == []


def test_the_authors_own_family_is_never_the_target():
    routes = _routes(8)
    rows = [{"job_id": "p1", "claimed_model": "MiniMax-M2"}]  # minimax author
    (d,) = runner.reroute_stuck_reviews(_Bus([_child(240)]), rows, routes, now=NOW)
    assert d["inputs"]["route"] == "r-muse"


def test_reroute_skips_attempted_routes_and_stops_when_exhausted():
    rows = [{"job_id": "p1", "claimed_model": "qwen38", "result": {
        "review_state": {"tried": [{"model_id": "MiniMax-M3"}]}
    }}]
    (decision,) = runner.reroute_stuck_reviews(_Bus([_child(240)]), rows, _routes(), now=NOW)
    assert decision["inputs"]["route"] == "r-muse"
    rows[0]["result"]["review_state"]["tried"].append({"model_id": "muse-spark-1.3-contributor"})
    assert runner.reroute_stuck_reviews(_Bus([_child(240)]), rows, _routes(), now=NOW) == []


class _Client:
    def __init__(self):
        self.calls = []

    def reroute_review(self, job_id, route, reason):
        self.calls.append((job_id, route))
        return {"ok": True}


def test_the_handler_calls_the_bus_and_refuses_lane_b():
    client = _Client()
    entry = {"job_id": "c1", "inputs": {"route": "r-mm", "repo": "mnemos"}, "outcome": {}}
    asyncio.run(live_reviewer.reroute_review(client, entry, {}))
    assert client.calls == [("c1", "r-mm")]
    with pytest.raises(live_registry.Refused):
        asyncio.run(
            live_reviewer.reroute_review(client, {"job_id": "c1", "inputs": {"route": "r-mm", "repo": "riskyeats"}}, {})
        )
    assert live_registry.has_handlers("reviewer") and "reroute_review" in live_registry.HANDLERS["reviewer"]


class RerouteEndpointTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "r.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _insert(self, job_id, kind, status, **cols):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, parent_job_id, "
                "preferred_models, eligible_hosts, placement_reason) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (
                    job_id,
                    "urn:s",
                    kind,
                    status,
                    time.time(),
                    cols.get("claimed_model"),
                    cols.get("parent"),
                    json.dumps(cols.get("pref")),
                    json.dumps(cols.get("hosts")),
                    cols.get("placement"),
                ),
            )
            await tx.commit()

    async def test_it_repins_a_queued_review_and_clears_the_placer_host_list(self):
        await self._insert("parent", "build:zeroclaw", "needs-review", claimed_model="qwen38")
        await self._insert(
            "child",
            "review:build:zeroclaw",
            "queued",
            parent="parent",
            pref=["gpt-oss-20b"],
            hosts=["argos"],
            placement="live:offer:argos",
        )
        from unittest import mock

        with mock.patch.object(admin_router, "hive_repo", return_value=self.repo):
            out = await admin_router.admin_reroute_review(
                ReviewRerouteRequest(job_id="child", reviewer_route="minimax-m3"), actor="urn:agent:opencode:op:1"
            )
        self.assertTrue(out["ok"])
        async with (
            self.repo.connection() as tx,
            tx.execute("SELECT preferred_models, eligible_hosts FROM jobs WHERE id='child'") as cur,
        ):
            pref, hosts = await cur.fetchone()
        self.assertEqual(json.loads(pref), [out["reviewer_model"]])
        self.assertEqual(json.loads(hosts), [])

    async def test_a_claimed_child_is_not_reroutable(self):
        from unittest import mock

        from fastapi import HTTPException

        await self._insert("parent", "build:zeroclaw", "needs-review", claimed_model="qwen38")
        await self._insert("child", "review:build:zeroclaw", "claimed", parent="parent", pref=["gpt-oss-20b"])
        with (
            mock.patch.object(admin_router, "hive_repo", return_value=self.repo),
            self.assertRaises(HTTPException) as ctx,
        ):
            await admin_router.admin_reroute_review(
                ReviewRerouteRequest(job_id="child", reviewer_route="minimax-m3"), actor="urn:agent:opencode:op:1"
            )
        self.assertEqual(ctx.exception.detail, "not_reroutable")


def test_a_child_just_moved_is_not_moved_again_until_it_waits_a_full_window():
    moved = _child(2000, last_update_at=NOW - 10)  # old by id, re-pinned 10 s ago
    assert _decide([moved], _routes(oss_in_flight=8)) == []
    waited = _child(2000, last_update_at=NOW - 400)
    assert _decide([waited], _routes(oss_in_flight=8)) != []


def test_a_child_pinned_by_launch_name_never_moves_onto_its_own_route():
    """2026-11-09: 483 of 1012 live reroutes moved a ``cerberus-reviewer`` pin back onto the CERBERUS route,
    whose model id differs from its launch name, so the pool filter on model id kept it as a target."""
    routes = [
        Route(
            id="cerberus-reviewer",
            model="muse-glimmer-30b",
            family="meta",
            concurrency=8,
            in_flight=8,
            launch="cerberus-reviewer",
        ),
        Route(id="r-mm", model="MiniMax-M3", family="minimax", concurrency=4),
    ]
    (d,) = _decide([_child(240, preferred_models=["cerberus-reviewer"])], routes)
    assert d["inputs"]["route"] == "r-mm"
    (d,) = _decide([_child(1000, preferred_models=["muse-glimmer-30b"])], routes)
    assert d["inputs"]["route"] == "r-mm"
