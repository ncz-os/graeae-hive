"""The lane's ``base_suite`` is the row of the lane TARGET tip, not the newest row of the repo (2026-11-13).

The newest ``base_suite_cache`` row of a repo is a candidate's merged-tree check (``regression:+11``), so the
mnemos lane read 'base red' although master's own tip row was green.
"""

from __future__ import annotations

import asyncio

from hive.cp import board_view, merge_lanes, runner

NOW = 1_800_000_000.0
TIP = "a" * 40
CANDIDATE = "c" * 40


async def _prepare(conn, *, tip_known=True, tip_row=True):
    await conn.execute(
        "INSERT INTO base_suite_cache (repo, tip_sha, failures_json, recorded_at) VALUES (?, ?, ?, ?)",
        ("mnemos", CANDIDATE, '["regression:+11"]', NOW - 10),  # the newest row: a candidate's merged tree
    )
    if tip_row:
        await conn.execute(
            "INSERT INTO base_suite_cache (repo, tip_sha, failures_json, recorded_at) VALUES (?, ?, ?, ?)",
            ("mnemos", TIP, "[]", NOW - 5000),
        )
    await conn.commit()
    return {"mnemos": TIP} if tip_known else {}


async def _facts(tmp_path, **kw):
    tip_known = kw.pop("tip_known", True)
    async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
        await runner.ensure_schema(conn)
        tips = await _prepare(conn, tip_known=tip_known, **kw)
        facts = await board_view.read_lane_facts(conn, now=NOW, target_tips=tips)
    lane = {"lane": "mnemos", "repo": "mnemos", "base_suite": None}
    return board_view.enrich_lanes({"lanes": [lane]}, facts)["lanes"][0]


def test_the_lane_shows_the_target_tip_row_not_the_newest_candidate_row(tmp_path):
    lane = asyncio.run(_facts(tmp_path))
    assert lane["base_suite"]["result"] == "green" and lane["base_suite"]["sha"] == TIP[:12]
    assert lane["base_suite"]["failures"] == 0


def test_an_unknown_target_tip_shows_null_with_a_reason(tmp_path):
    lane = asyncio.run(_facts(tmp_path, tip_known=False))
    assert lane["base_suite"] is None and lane["base_suite_reason"] == "target tip unknown"


def test_a_known_tip_without_a_row_shows_null_with_a_reason_never_the_candidate_row(tmp_path):
    lane = asyncio.run(_facts(tmp_path, tip_row=False))
    assert lane["base_suite"] is None and lane["base_suite_reason"] == board_view.REASON_NO_TIP_ROW


def test_the_tips_come_from_the_lifecycle_rows_target_sha():
    lanes = {"mnemos": merge_lanes.Lane("mnemos", "master", ("master",))}

    def row(job, target_branch, sha, updated):
        return {
            "job_id": job,
            "repo": "mnemos",
            "target_branch": target_branch,
            "updated_at": updated,
            "facts": {"target_sha": sha},
        }

    rows = [
        row("old", "master", "1" * 40, NOW - 900),
        row("new", "master", TIP, NOW - 30),
        row("other-base", "dev", "2" * 40, NOW - 5),  # not the lane's target branch
        row("stale", "master", "3" * 40, NOW - 2 * board_view.TARGET_TIP_MAX_AGE_S),
    ]
    assert board_view.lane_target_tips(rows, lanes, now=NOW) == {"mnemos": TIP}
    assert board_view.lane_target_tips(rows[2:], lanes, now=NOW) == {}
    assert board_view.lane_target_tips([], lanes, now=NOW) == {}
