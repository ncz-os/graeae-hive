"""A parent a fix round was folded back into is re-read, so its unmerged work re-enters review (2026-11-12).

Live 2026-11-12 14:29-14:46Z (deploy 36, ``reviewer: settle a fix-round child``): ``close_fix_round_child``
cancelled 34 delivered fix-round children as "superseded by the parent, which carries the review". For 10 of
the 19 parents the lifecycle state was ``merged`` although the branch was NOT in its lane target (the newest
done row of the branch had been the child, so the parent derived ``merged``); a ``done`` parent outside the
newest-500 window is refreshed only while it is ``awaiting_review``, so nothing re-read it and the branch's
work sat in ``merged`` with no owner (hv/bk-hcp-04: 41 commits ahead of the deploy line; its 7 failed fix
attempts were the only trace left).

The by-id refresh (:func:`hive.cp.runner.stale_awaiting_ids`) now carries those parents first: a live,
executed ``close_fix_round_child`` names the parent (``evidence.superseded_by``), and while that parent is
still ``merged`` it is read again; the backfill then derives its real state from the merge port.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import time

from hive.cp import runner


def _seed(conn, *, now):
    conn.execute(
        "CREATE TABLE IF NOT EXISTS decisions (id TEXT PRIMARY KEY, job_id TEXT, loop TEXT, rule TEXT, action TEXT, "
        "tier TEXT, mode TEXT, inputs_json TEXT, outcome_json TEXT, created_at REAL)"
    )

    def fold(n, child, parent, *, executed=True, mode="live", age=60.0, action="close_fix_round_child"):
        outcome = {"executed": executed, "evidence": {"reason": "superseded_on_branch", "superseded_by": parent}}
        conn.execute(
            "INSERT INTO decisions VALUES (?, ?, 'reviewer', 'review_base_is_head', ?, 'automatic', ?, ?, ?, ?)",
            (f"d{n}", child, action, mode, json.dumps({"parent_job_id": parent}), json.dumps(outcome), now - age),
        )

    def life(job_id, state, updated):
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, updated_at, inputs_json) VALUES (?, ?, ?, '{}')",
            (job_id, state, updated),
        )

    life("p-merged", "merged", 1.0)
    life("p-open", "review_changes_requested", 1.0)
    life("p-dry", "merged", 1.0)
    life("p-old", "merged", 1.0)
    life("a-awaiting", "awaiting_review", 5.0)
    fold(1, "c1", "p-merged")
    fold(2, "c2", "p-open")
    fold(3, "c3", "p-dry", executed=False, mode="dry_run")
    fold(4, "c4", "p-old", age=runner.FOLD_BACK_WINDOW_S + 60)
    fold(5, "c5", "p-merged", action="submit_review")


def _ids(tmp_path):
    now = time.time()
    path = str(tmp_path / "cp.db")

    async def build():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()

    asyncio.run(build())
    db = sqlite3.connect(path)
    _seed(db, now=now)
    db.commit()
    db.close()

    async def read():
        async with runner.sqlite_connection(path) as conn:
            return await runner.stale_awaiting_ids(conn)

    return asyncio.run(read())


def test_a_merged_parent_a_live_fold_back_named_is_refreshed_first(tmp_path):
    ids = _ids(tmp_path)
    assert ids[0] == "p-merged"
    assert "a-awaiting" in ids


def test_only_executed_live_fold_backs_inside_the_window_and_only_still_merged_parents(tmp_path):
    ids = _ids(tmp_path)
    assert "p-open" not in ids  # it left merged: nothing to repair
    assert "p-dry" not in ids  # a dry-run fold-back moved nothing on the bus
    assert "p-old" not in ids  # past the window
    assert ids.count("p-merged") == 1
