"""Ghost lifecycle rows and work-item lane counts (2026-11-07).

Live 2026-11-06: lifecycle rows whose bus job was gone (``GET /v1/jobs/<id>`` 404) never left their
phase; the lane cards counted review children and bare rows as work; the oldest mismatched row read as a
lane stop while the lane merged hundreds of rows a day.
"""

from __future__ import annotations

import asyncio
import json

from hive.cp import ghost_rows, lifecycle_view, runner
from hive.cp.merge_lanes import Lane

NOW = 1_000_000.0


# --------------------------------------------------------------------- pure decisions
def test_only_404_is_gone():
    assert ghost_rows.probe_outcome(404) == ghost_rows.GONE
    assert ghost_rows.probe_outcome(200) == ghost_rows.PRESENT
    for status in (None, 500, 502, 503, 401, 403, 410, 429):
        assert ghost_rows.probe_outcome(status) == ghost_rows.UNREADABLE


def test_candidates_skip_listed_and_terminal_and_are_bounded():
    stored = [
        {"job_id": "listed", "state": "queued", "entered_at": 1.0},
        {"job_id": "merged", "state": "merged", "entered_at": 1.0},
        {"job_id": "closed", "state": "closed", "entered_at": 1.0},
        {"job_id": "probed", "state": "queued", "entered_at": 1.0},
        {"job_id": "old", "state": "awaiting_review", "entered_at": 2.0},
        {"job_id": "older", "state": "merge_ready", "entered_at": 1.0},
    ]
    jobs = [{"id": "listed"}]
    probed = {"probed": 50.0}
    assert ghost_rows.absent_candidates(stored, jobs, limit=10, probed=probed) == ["older", "old", "probed"]
    assert ghost_rows.absent_candidates(stored, jobs, limit=2, probed=probed) == ["older", "old"]


def test_a_parent_with_a_listed_review_child_is_read_first():
    stored = [
        {"job_id": "old", "state": "queued", "entered_at": 1.0},
        {"job_id": "parent", "state": "awaiting_review", "entered_at": 5.0},
    ]
    jobs = [{"id": "child", "kind": "review:build:zeroclaw", "parent_job_id": "parent"}]
    assert ghost_rows.absent_candidates(stored, jobs, limit=1, probed={}) == ["parent"]


def test_closure_keeps_facts_and_records_evidence():
    out = ghost_rows.closure_facts({"kind": "build:x"}, previous_state="queued", now=NOW, listed=1000)
    assert out["kind"] == "build:x"
    assert out["closure_reason"] == "job_gone_from_bus"
    assert out["closure_evidence"] == {
        "previous_state": "queued",
        "http_status": 404,
        "probed_at": NOW,
        "absent_from_listing_of": 1000,
    }


# --------------------------------------------------------------------- the store pass
def _store(tmp_path, rows):
    async def seed():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            for job_id, state in rows:
                await conn.execute(
                    "INSERT INTO lifecycle (job_id, state, entered_at, inputs_json, updated_at) VALUES (?,?,?,?,?)",
                    (job_id, state, 1.0, json.dumps({"kind": "build:zeroclaw"}), 1.0),
                )
            await conn.commit()

    asyncio.run(seed())


def _pass(tmp_path, jobs, statuses, probed=None, **kw):
    calls = []
    probed = {} if probed is None else probed

    def probe(job_id):
        calls.append(job_id)
        status = statuses.get(job_id)
        return status, ({"id": job_id, "status": "done"} if status == 200 else None)

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            report, fetched = await ghost_rows.reconcile_absent_rows(
                conn, jobs, now=NOW, probe=probe, probed=probed, **kw
            )
            await conn.commit()
            async with await conn.execute("SELECT job_id, state, inputs_json FROM lifecycle ORDER BY job_id") as cur:
                return report, fetched, {r[0]: (r[1], json.loads(r[2] or "{}")) for r in await cur.fetchall()}

    report, fetched, rows = asyncio.run(work())
    report["fetched"] = fetched
    return report, rows, calls


def test_a_404_row_closes_with_reason_and_a_present_row_stays(tmp_path):
    _store(tmp_path, [("gone", "queued"), ("alive", "awaiting_review"), ("seen", "authoring"), ("old", "merged")])
    report, rows, calls = _pass(tmp_path, [{"id": "seen"}], {"gone": 404, "alive": 200})
    assert sorted(calls) == ["alive", "gone"], "listed and terminal rows are never probed"
    assert rows["gone"][0] == "closed"
    assert rows["gone"][1]["closure_reason"] == "job_gone_from_bus"
    assert rows["gone"][1]["closure_evidence"]["previous_state"] == "queued"
    assert rows["gone"][1]["kind"] == "build:zeroclaw", "history is kept"
    assert rows["alive"][0] == "awaiting_review"
    assert report["fetched"] == [{"id": "alive", "status": "done"}], "a job the bus still has goes to the backfill"
    assert rows["seen"][0] == "authoring" and rows["old"][0] == "merged"
    assert report["closed"] == 1 and report["refreshed"] == 1


def test_the_pass_is_idempotent(tmp_path):
    _store(tmp_path, [("gone", "queued")])
    _pass(tmp_path, [{"id": "other"}], {"gone": 404})
    report, rows, calls = _pass(tmp_path, [{"id": "other"}], {"gone": 404})
    assert calls == [] and report["closed"] == 0
    assert rows["gone"][0] == "closed"


def test_a_bus_outage_closes_nothing(tmp_path):
    _store(tmp_path, [("a", "queued"), ("b", "queued"), ("c", "queued")])
    report, rows, calls = _pass(tmp_path, [{"id": "other"}], {"a": 503, "b": 404, "c": 404})
    assert len(calls) == 1, "the first unreadable answer ends the pass"
    report, rows, calls = _pass(tmp_path, [{"id": "other"}], {"a": 404, "b": 404, "c": 500}, probed={})
    assert len(calls) == 3 and report["closed"] == 0, "a later 5xx voids the 404s read before it"
    assert report["stopped"] == "probe_unreadable:500"
    assert all(state == "queued" for state, _ in rows.values())
    report, rows, calls = _pass(tmp_path, [{"id": "other"}], {})  # transport error: None
    assert report["closed"] == 0 and all(state == "queued" for state, _ in rows.values())


def test_an_empty_listing_is_not_a_snapshot(tmp_path):
    _store(tmp_path, [("a", "queued")])
    report, rows, calls = _pass(tmp_path, [], {"a": 404})
    assert calls == [] and rows["a"][0] == "queued" and report["stopped"] == "empty_listing"


def test_the_pass_is_bounded(tmp_path):
    _store(tmp_path, [(f"g{i}", "queued") for i in range(5)])
    report, _rows, calls = _pass(tmp_path, [{"id": "x"}], {f"g{i}": 404 for i in range(5)}, limit=2)
    assert len(calls) == 2 and report["closed"] == 2


def test_the_tick_closes_a_ghost_and_never_on_a_failed_listing(tmp_path):
    _store(tmp_path, [("ghost", "queued")])

    async def tick(fetcher):
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            return await runner.tick_async(
                connection=_Open(conn),
                bus_url="http://bus.invalid",
                fetcher=fetcher,
                now=NOW,
                job_probe=lambda _id: (404, None),
            )

    def boom():
        raise OSError("bus down")

    report = asyncio.run(tick(boom))
    assert "ghosts" not in report
    report = asyncio.run(tick(lambda: {"jobs": [{"id": "fresh", "status": "queued", "kind": "build:zeroclaw"}]}))
    assert report["ghosts"]["closed_ids"] == ["ghost"]


class _Open:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *exc):
        return False


def test_disposition_never_acts_on_a_ghost(tmp_path):
    rows = [
        {
            "job_id": "g",
            "state": "closed",
            "closure_reason": "job_gone_from_bus",
            "daemon_fault": True,
            "claimed_host": "h",
            "failure_text": "binary not found",
            "status": "failed",
            "kind": "build:zeroclaw",
        },
    ]

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            return await runner.decide_disposition(conn, rows, now=NOW)

    decisions, _reason = asyncio.run(work())
    assert decisions == []


# --------------------------------------------------------------------- lane counts
LANE = Lane(name="mnemos", target="master", targets=("master",), apply=True)


def _row(job_id, state, *, kind="build:zeroclaw", branch=None, entered=NOW - 100, target="master"):
    return {
        "job_id": job_id,
        "state": state,
        "repo": "mnemos",
        "kind": kind,
        "head_branch": branch,
        "entered_at": entered,
        "target_branch": target,
        "facts": {},
    }


def _lane(rows):
    view = lifecycle_view.lanes_view(rows, {"mnemos": LANE}, now=NOW, store_present=True)
    return next(entry for entry in view["lanes"] if entry["repo"] == "mnemos")


def test_review_children_and_bare_rows_are_not_work_items():
    lane = _lane(
        [
            _row("a", "awaiting_review", branch="hv/a"),
            _row("ra", "awaiting_review", kind="review:build:zeroclaw", branch="hv/a"),
            _row("va", "awaiting_review", kind="verify:build:zeroclaw", branch="hv/a"),
            _row("ta", "awaiting_review", kind="triage:x", branch="hv/a"),
            _row("bare", "awaiting_review", kind=None, branch=None),
            _row("kindless", "awaiting_review", kind=None, branch="hv/k"),
        ]
    )
    assert lane["counts"]["waiting_review"] == 2
    assert {c["job"] for c in lane["candidates"]} == {"a", "kindless"}


def test_one_count_per_branch_root_newest_wins():
    lane = _lane(
        [
            _row("old", "awaiting_review", branch="hv/x", entered=NOW - 500),
            _row("rework", "merge_ready", branch="hv/x-r1", entered=NOW - 50),
            _row("rework2", "awaiting_review", branch="hv/x-r1-r2", entered=NOW - 100),
        ]
    )
    assert lane["counts"]["waiting_review"] == 0 and lane["counts"]["ready"] == 1
    assert [c["job"] for c in lane["candidates"]] == ["rework"]


def test_merged_24h_counts_one_per_work_item_not_attempts():
    # operator 2026-11-07: 'merged 24 h 828' counted every finished row (reviews, verifies, siblings)
    lane = _lane(
        [
            _row("m1", "merged", branch="hv/m"),
            _row("m2", "merged", branch="hv/m-r1"),  # same branch root: one work item
            _row("m3", "merged", branch="hv/n"),
        ]
    )
    assert lane["counts"]["merged_24h"] == 2


def test_blocker_reports_affected_rows_and_a_flowing_lane():
    rows = [
        _row("mm1", "merge_ready", branch="hv/a", target="hv/base", entered=NOW - 9000),
        _row("mm2", "merge_ready", branch="hv/b", target="hv/base", entered=NOW - 100),
        _row("m", "merged", branch="hv/c", entered=NOW - 60),
    ]
    blocker = _lane(rows)["blocker"]
    assert blocker["class"] == "target_mismatch" and blocker["job"] == "mm1"
    assert blocker["affected"] == 2
    assert blocker["lane_flowing"] is True
    stalled = _lane(rows[:2])["blocker"]
    assert stalled["lane_flowing"] is False


def test_the_tick_refreshes_a_row_outside_the_listing_window(tmp_path):
    """A job older than the listing window still exists: its by-id read reaches the backfill."""
    _store(tmp_path, [("old", "queued")])
    body = {"id": "old", "status": "claimed", "kind": "build:zeroclaw", "repo": "demo", "result": {}}

    async def tick():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            report = await runner.tick_async(
                connection=_Open(conn),
                bus_url="http://bus.invalid",
                fetcher=lambda: {"jobs": [{"id": "fresh", "status": "queued", "kind": "build:zeroclaw"}]},
                now=NOW,
                job_probe=lambda job_id: (200, body) if job_id == "old" else (404, None),
            )
            async with await conn.execute("SELECT state FROM lifecycle WHERE job_id = 'old'") as cur:
                return report, (await cur.fetchone())[0]

    report, state = asyncio.run(tick())
    assert report["ghosts"]["refreshed"] == 1 and report["ghosts"]["closed"] == 0
    assert state == "authoring", "the row is refreshed from the by-id read (queued -> authoring), not closed"
