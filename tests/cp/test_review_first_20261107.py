"""Reviews before new work (operator 2026-11-07: "Reviews have to be prioritized before new work.").

Measured on the live bus: the runner read ``GET /v1/jobs?limit=500`` only, so a delivered row that left the
newest-500 window was never refreshed again: of 190 lifecycle rows awaiting review, 10 were in that window and
155 in no listing the runner made. Their review verdicts never landed, and they were re-submitted for review
(``review_exists``) every cooldown. Reviews and verifications also tied at priority 100, and the reviewer
decided rows in ``job_id`` order, which for the fleet's mixed uuid4/uuid7 ids is not age order.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

import pytest

from hive import job_priority
from hive.cp import live_verifier, runner
from hive.cp import routes as cp_routes
from hive.scheduler import order_candidates_for_worker, worker_profile_from_metadata

AWAITING = {"review_state": {"state": "awaiting_review"}, "head_sha": "c0ffee1"}


def _row(job_id, status="needs-review", **extra):
    row = {
        "id": job_id,
        "repo": "installer",
        "status": status,
        "kind": "build:zeroclaw",
        "head_branch": f"hv/{job_id}",
        "base_branch": "develop",
        "claimed_model": "deepseek-chat",
        "result": dict(AWAITING),
    }
    row.update(extra)
    return row


class _Get:
    """A bus GET double: ``path -> payload``; an Exception value raises, a missing single-job path is a 404."""

    def __init__(self, answers):
        self.answers = answers
        self.paths: list[str] = []

    def __call__(self, path):
        self.paths.append(path)
        answer = self.answers.get(path)
        if isinstance(answer, BaseException):
            raise answer
        if answer is None and path.startswith("/v1/jobs/"):
            return None
        if answer is None:
            return {"jobs": []}
        return answer


def _children_path(job_id):
    return f"/v1/jobs?parent_job_id={job_id}&limit={runner.REVIEW_BACKLOG_CHILDREN_LIMIT}"


QUERY_NR, QUERY_DONE = runner.REVIEW_BACKLOG_PATHS
QUERY_SNAPSHOT = runner.REVIEW_BACKLOG_SNAPSHOT_PATH


# ── 1. the snapshot also reads the review backlog ─────────────────────────


def test_merge_keeps_the_base_copy_and_adds_rows_outside_the_window():
    base = [{"id": "a", "status": "claimed"}, {"id": "b", "status": "done"}]
    extra = [{"id": "b", "status": "STALE"}, {"id": "c", "status": "needs-review"}]
    merged = runner.merge_job_listings(base, extra)
    assert [r["id"] for r in merged] == ["a", "b", "c"]
    assert merged[1]["status"] == "done"  # the base window's copy wins


def test_a_needs_review_row_outside_the_base_window_is_read_with_its_children():
    base = [_row("in-window")]
    outside = _row("old-row")
    child = {"id": "rv1", "kind": "review:build:zeroclaw", "status": "done", "parent_job_id": "old-row"}
    get = _Get({QUERY_NR: {"jobs": [base[0], outside]}, _children_path("old-row"): {"jobs": [child]}})
    rows, report = runner.read_review_backlog(get, base, [], refresh_cap=10)
    assert {r["id"] for r in rows} == {"old-row", "rv1"}
    assert report["added"] == 1 and report["errors"] == []
    # the in-window row is not fetched again, and its children come from the base listing as before
    assert _children_path("in-window") not in get.paths


def test_a_failed_backlog_query_never_hides_the_other_query_or_the_base():
    base = [_row("in-window")]
    get = _Get({QUERY_NR: OSError("bus down"), QUERY_DONE: {"jobs": [_row("done-old", status="done")]}})
    rows, report = runner.read_review_backlog(get, base, [], refresh_cap=10)
    assert [r["id"] for r in rows] == ["done-old"]
    assert len(report["errors"]) == 1 and "bus down" in report["errors"][0]


def test_a_row_whose_children_cannot_be_read_is_not_refreshed():
    """A parent refreshed without its review child would lose the verdict the store already holds."""
    get = _Get({QUERY_NR: {"jobs": [_row("old-row")]}, _children_path("old-row"): OSError("timeout")})
    rows, report = runner.read_review_backlog(get, [], [], refresh_cap=10)
    assert rows == []
    assert report["dropped"] == 1


def test_stale_awaiting_rows_are_refreshed_by_id_oldest_first_within_the_cap():
    """The stale rows are refreshed in the caller's order (least recently refreshed first) up to the cap."""
    get = _Get({QUERY_NR: {"jobs": []}, QUERY_DONE: {"jobs": []}, QUERY_SNAPSHOT: {"jobs": [_row("s1", status="done"), _row("s2", status="done")]}})
    rows, report = runner.read_review_backlog(get, [], ["s1", "gone", "s2", "s3"], refresh_cap=3)
    assert [r["id"] for r in rows] == ["s1", "s2"]
    assert report["refreshed"] == 2 and report["gone"] == ["gone"]
    # the batched snapshot is fetched once, and s3 (past the cap) is not in the result
    assert QUERY_SNAPSHOT in get.paths
    assert "s3" not in [r["id"] for r in rows]


def test_a_stale_row_already_in_a_listing_is_not_fetched_again():
    get = _Get({QUERY_NR: {"jobs": [_row("s1")]}})
    runner.read_review_backlog(get, [_row("w1")], ["s1", "w1"], refresh_cap=5)
    assert QUERY_SNAPSHOT not in get.paths


# ── the tick: the lifecycle sees the row outside the window ───────────────


def _tick(db_path, base, backlog, now=None):
    return runner.tick(
        connection=runner.sqlite_connection(str(db_path)),
        bus_url="http://bus.invalid",
        fetcher=base,
        backlog_fetcher=backlog,
        hosts_fetcher=lambda *a, **k: {"hosts": []},
        now=now or time.time(),
    )


def _state(db_path, job_id):
    conn = sqlite3.connect(db_path)
    try:
        got = conn.execute("SELECT state FROM lifecycle WHERE job_id = ?", (job_id,)).fetchall()
    finally:
        conn.close()
    return got[0][0] if got else None


def test_the_tick_backfills_an_awaiting_row_outside_the_base_window(tmp_path):
    db = tmp_path / "cp.db"
    get = _Get({QUERY_NR: {"jobs": [_row("old-row")]}})
    report = _tick(db, lambda: {"jobs": [_row("in-window")]}, get)
    assert _state(db, "in-window") == "awaiting_review"
    assert _state(db, "old-row") == "awaiting_review"
    assert report["review_backlog"]["added"] == 1


def test_a_failed_base_read_still_refreshes_the_backlog_but_lists_no_jobs(tmp_path):
    db = tmp_path / "cp.db"

    def broken():
        raise OSError("base listing timed out")

    get = _Get({QUERY_NR: {"jobs": [_row("old-row")]}})
    report = _tick(db, broken, get)
    assert report["jobs"]["ok"] is False
    assert _state(db, "old-row") == "awaiting_review"


def test_the_stale_awaiting_rows_are_read_from_the_store_and_refreshed(tmp_path):
    db = tmp_path / "cp.db"
    # tick 1: the row is in the window and lands in awaiting_review
    _tick(db, lambda: {"jobs": [_row("aging")]}, _Get({}), now=1000.0)
    approved = _row("aging", result={"head_sha": "c0ffee1", "review_state": {"state": "approved_mergeable"}})
    # tick 2: it left the window; only the batched snapshot refresh can see that it was approved
    get = _Get({QUERY_SNAPSHOT: {"jobs": [approved]}})
    report = _tick(db, lambda: {"jobs": []}, get, now=2000.0)
    assert QUERY_SNAPSHOT in get.paths
    assert report["review_backlog"]["refreshed"] == 1
    assert _state(db, "aging") == "merge_ready"


def test_an_injected_base_fetcher_without_a_backlog_fetcher_makes_no_extra_reads(tmp_path):
    db = tmp_path / "cp.db"
    report = runner.tick(
        connection=runner.sqlite_connection(str(db)),
        bus_url="http://bus.invalid",
        fetcher=lambda: {"jobs": [_row("in-window")]},
        now=1000.0,
    )
    assert report["review_backlog"] == {"skipped": "no_backlog_reader"}


# ── 4. the oldest awaiting row is decided first ───────────────────────────

ROSTER = [
    {
        "id": "r-muse",
        "model_id": "muse-spark-1.3",
        "family": "meta",
        "location": "hosted",
        "provider_id": "meta",
        "concurrency": 8,
        "flags": {"priority": 1},
    }
]


def _awaiting(job_id, entered_at):
    return {
        "job_id": job_id,
        "state": "awaiting_review",
        "entered_at": entered_at,
        "repo": "installer",
        "head_branch": f"hv/{job_id}",
        "head_sha": "c0ffee1",
        "claimed_model": "deepseek-chat",
    }


def test_the_reviewer_decides_the_oldest_awaiting_row_first(tmp_path):
    from hive.cp.store import cp_connection

    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}
    # job_id order (the store's) is NOT age order: uuid4 ids sort anywhere
    rows = [_awaiting("0aaa-newest", 300.0), _awaiting("ffff-oldest", 100.0), _awaiting("8888-middle", 200.0)]

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            with mock.patch.object(
                cp_routes,
                "routes_from_roster",
                lambda *a, **k: [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in ROSTER],
            ):
                return await runner.decide_reviewer(conn, rows, now=1000.0, bus=None)

    decisions, _reason = asyncio.run(go())
    assert [d["job_id"] for d in decisions] == ["ffff-oldest", "8888-middle", "0aaa-newest"]


# ── 2. reviews are dequeued before verifications and builds ───────────────


def test_the_priorities_put_reviews_strictly_first():
    assert job_priority.REVIEW_JOB_PRIORITY > job_priority.VERIFICATION_JOB_PRIORITY
    assert job_priority.VERIFICATION_JOB_PRIORITY > job_priority.MAX_NEW_WORK_PRIORITY
    assert job_priority.review_priority(0) == job_priority.REVIEW_JOB_PRIORITY
    assert job_priority.review_priority(250) == 250  # a floor, never lowered
    assert job_priority.review_priority("junk") == job_priority.REVIEW_JOB_PRIORITY


def test_a_verification_spec_stays_below_a_review():
    spec = live_verifier.verification_spec({"job_id": "j1", "head_branch": "hv/x"}, head="a" * 40, base="b", repo="r")
    assert spec["priority"] == job_priority.VERIFICATION_JOB_PRIORITY


def test_the_doctor_review_followup_uses_the_review_priority():
    from hive.workers import doctor

    assert doctor.REVIEW_FOLLOWUP_PRIORITY == job_priority.REVIEW_JOB_PRIORITY


def test_the_scheduler_hands_a_review_out_before_a_verification_and_a_build():
    worker = worker_profile_from_metadata(
        urn="urn:agent:zeroclaw:hydra:w1", host="hydra", capabilities=set(), current_load=None
    )
    candidates = [
        {"id": "build", "kind": "build:zeroclaw", "priority": job_priority.MAX_NEW_WORK_PRIORITY},
        {"id": "verify", "kind": "verify:build:zeroclaw", "priority": job_priority.VERIFICATION_JOB_PRIORITY},
        {"id": "review", "kind": "review:build:zeroclaw", "priority": job_priority.REVIEW_JOB_PRIORITY},
    ]
    ordered = order_candidates_for_worker(candidates=candidates, worker=worker, now=1000.0)
    assert [c["id"] for c in ordered] == ["review", "verify", "build"]


class QueueOrder(unittest.IsolatedAsyncioTestCase):
    """The real queue: ``queued_candidates`` orders by priority, then age, and a dispatched review is first."""

    async def asyncSetUp(self):
        import agent_bus
        from hive.persistence.sqlite import SqliteHiveRepository

        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.tmp.name) / "q.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def test_a_dispatched_review_is_dequeued_before_an_older_verification_and_build(self):
        from hive.bus.domain import review_intent
        from hive.bus.domain.review_dispatch import dispatch_needs_review

        now = time.time()
        async with self.repo.connection() as tx:
            await self.repo.submit_job(
                tx,
                id="build",
                submitter_urn="urn:s",
                kind="build:zeroclaw",
                status="queued",
                priority=job_priority.MAX_NEW_WORK_PRIORITY,
                repo="owner/repo",
                head_branch="hv/b",
                started_at=now - 300,
            )
            await self.repo.submit_job(
                tx,
                id="verify",
                submitter_urn="urn:s",
                kind="verify:build:zeroclaw",
                status="queued",
                priority=job_priority.VERIFICATION_JOB_PRIORITY,
                repo="owner/repo",
                head_branch="hv/v",
                started_at=now - 200,
            )
            await self.repo.submit_job(
                tx,
                id="source",
                submitter_urn="urn:s",
                kind="build:zeroclaw",
                status="needs-review",
                repo="owner/repo",
                head_branch="hv/src",
                base_branch="main",
                started_at=now - 100,
                result_json=json.dumps({"head_sha": "a" * 40}),
            )
            await tx.commit()
        async with self.repo.connection() as tx:
            # This bus-only fixture exercises queue priority after admission.
            child = await dispatch_needs_review(tx, self.repo, "source", now=now, base=review_intent.NO_GATE)
            await tx.commit()
        assert child
        async with self.repo.connection() as tx:
            got = await self.repo.queued_candidates(tx, agent_urn="urn:agent:zeroclaw:hydra:w1", now=now, limit=10)
        ids = [r[0] for r in got]
        assert ids[:3] == [child, "verify", "build"]
        assert got[0][5] == job_priority.REVIEW_JOB_PRIORITY


@pytest.mark.parametrize("parent_priority", [0, 99, 100, 109])
def test_review_dispatch_never_queues_a_review_at_or_below_a_verification(parent_priority):
    assert job_priority.review_priority(parent_priority) > job_priority.VERIFICATION_JOB_PRIORITY


class RerouteLiftsPriority(unittest.IsolatedAsyncioTestCase):
    """A review queued at the old 100 is lifted to the review floor when the reviewer loop moves it."""

    async def asyncSetUp(self):
        import agent_bus
        from hive.persistence.sqlite import SqliteHiveRepository

        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.tmp.name) / "r.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _reroute(self, priority):
        from hive.bus.routers import admin as admin_router
        from hive.bus.schemas import ReviewRerouteRequest

        async with self.repo.connection() as tx:
            for job_id, kind, status, parent, model, prio in (
                ("parent", "build:zeroclaw", "needs-review", None, "qwen38", 0),
                ("child", "review:build:zeroclaw", "queued", "parent", None, priority),
            ):
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, parent_job_id, "
                    "preferred_models, priority) VALUES (?,?,?,?,?,?,?,?,?)",
                    (job_id, "urn:s", kind, status, time.time(), model, parent, json.dumps(["gpt-oss-20b"]), prio),
                )
            await tx.commit()
        with mock.patch.object(admin_router, "hive_repo", return_value=self.repo):
            await admin_router.admin_reroute_review(
                ReviewRerouteRequest(job_id="child", reviewer_route="minimax-m3"), actor="urn:agent:opencode:op:1"
            )
        async with self.repo.connection() as tx, tx.execute("SELECT priority FROM jobs WHERE id='child'") as cur:
            return (await cur.fetchone())[0]

    async def test_an_old_review_is_lifted_to_the_review_floor(self):
        self.assertEqual(await self._reroute(100), job_priority.REVIEW_JOB_PRIORITY)

    async def test_a_higher_priority_is_kept(self):
        self.assertEqual(await self._reroute(250), 250)


# ── a row whose review is already running never takes another row's slot ──

ONE_SLOT = [{**ROSTER[0], "concurrency": 1}]


def _decide_one_slot(tmp_path, rows, *, live_before=()):
    from hive.cp.loops import _insert_decision
    from hive.cp.store import cp_connection

    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            for job_id in live_before:
                await _insert_decision(
                    conn,
                    job_id=job_id,
                    loop="reviewer",
                    rule="head_match",
                    action="submit_review",
                    tier="automatic",
                    mode="live",
                    inputs={},
                    outcome={"executed": True},
                    timestamp=1000.0 - 60,
                )
            await conn.commit()
            with mock.patch.object(
                cp_routes,
                "routes_from_roster",
                lambda *a, **k: [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in ONE_SLOT],
            ):
                return await runner.decide_reviewer(conn, rows, now=1000.0, bus=None)

    decisions, _reason = asyncio.run(go())
    return {d["job_id"]: (d["rule"], d["action"]) for d in decisions}


def test_a_row_with_a_live_review_child_waits_and_leaves_the_slot_to_the_next_row(tmp_path):
    running = {**_awaiting("a-running", 100.0), "review_child": "rv1", "review_child_status": "claimed"}
    got = _decide_one_slot(tmp_path, [running, _awaiting("b-fresh", 200.0)])
    assert got["a-running"] == ("review_in_flight", "wait")
    assert got["b-fresh"][1] == "submit_review"


def test_a_row_in_the_live_cooldown_waits_and_leaves_the_slot_to_the_next_row(tmp_path):
    got = _decide_one_slot(
        tmp_path, [_awaiting("a-cooling", 100.0), _awaiting("b-fresh", 200.0)], live_before=["a-cooling"]
    )
    assert got["a-cooling"] == ("review_cooldown", "wait")
    assert got["b-fresh"][1] == "submit_review"


def test_a_finished_review_child_does_not_hold_the_row(tmp_path):
    done = {**_awaiting("a-done", 100.0), "review_child": "rv1", "review_child_status": "failed"}
    got = _decide_one_slot(tmp_path, [done, _awaiting("b-fresh", 200.0)])
    assert got["a-done"][1] == "submit_review"
