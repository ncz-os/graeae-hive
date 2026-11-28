"""``done`` only means the worker finished (2026-11-06): a pushed branch that is not an ancestor of
its lane target must enter the review/merge phases, not be called merged."""

from __future__ import annotations

import asyncio
import json

from hive.cp import live_mergetrain, runner
from hive.cp.lifecycle import derive_lifecycle_state


def test_done_without_the_fact_is_still_merged():
    assert derive_lifecycle_state("done", None) == "merged"


def test_done_unmerged_awaits_review_or_is_merge_ready():
    assert derive_lifecycle_state("done", None, delivered_unmerged=True) == "awaiting_review"
    assert derive_lifecycle_state("done", "approved_mergeable", delivered_unmerged=True) == "merge_ready"
    assert derive_lifecycle_state("done", "changes_requested", delivered_unmerged=True) == "review_changes_requested"


def test_the_flag_changes_no_other_status():
    for status in ("queued", "claimed", "failed", "cancelled"):
        assert derive_lifecycle_state(status, None, delivered_unmerged=True) == derive_lifecycle_state(status, None)


class _Port:
    def __init__(self, merged: set[str]):
        self.merged = merged
        self.calls = 0
        self.names: dict[str, str] = {}

    def current(self, repo, target):
        # distinct shas per ref: one sha cannot be both merged and unmerged (2026-11-12: the sha-pair
        # ancestry cache keys on shas only, so a name-judged fake must give each name its own sha)
        sha = {"main": "0" * 40}.get(target, (target[:8] + "tip").ljust(40, "t")[:40])
        self.names[sha] = target
        return sha

    def is_ancestor(self, repo, ancestor, descendant):
        self.calls += 1
        # F1 (2026-11-15): the runner asks about the immutable tip sha, not refs/heads/<name>; an unknown sha is a
        # regression and fails loudly instead of being answered 'not an ancestor'
        assert ancestor in self.names, f"ancestry asked about a sha current() never returned: {ancestor}"
        return self.names[ancestor] in self.merged


def _job(job_id, branch, kind="build:zeroclaw"):
    return {"id": job_id, "status": "done", "kind": kind, "repo": "demo", "head_branch": branch, "result": {}}


def test_backfill_marks_only_the_unmerged_done_branch(tmp_path):
    runner._UNMERGED_CACHE.clear()
    runner._ANCESTOR_CACHE.clear()
    port = _Port({"landed"})
    live_mergetrain.set_port(port)

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO merge_lanes (name, target, targets_json, apply) VALUES ('demo','main','[\"main\"]',1)"
            )
            await conn.commit()
            rows = [_job("a1", "landed"), _job("b1", "pending"), _job("r1", "pending", kind="review:build:zeroclaw")]
            await runner.backfill_lifecycle(conn, rows, now=100.0)
            await conn.commit()
            async with await conn.execute("SELECT job_id, state FROM lifecycle ORDER BY job_id") as cur:
                return dict(await cur.fetchall())

    try:
        states = asyncio.run(work())
    finally:
        live_mergetrain.set_port(None)
    assert states["a1"] == "merged"
    assert states["b1"] == "awaiting_review"
    assert states["r1"] == "merged", "a review child is never checked for ancestry"


def test_an_unknown_check_never_reads_as_merged():
    assert runner._unmerged_verdict(None, None, "build:zeroclaw") is False  # new row, nothing known: as before
    assert runner._unmerged_verdict(None, ("awaiting_review", 1.0), "build:zeroclaw") is True
    assert runner._unmerged_verdict(None, ("merge_ready", 1.0), "build:zeroclaw") is True
    assert runner._unmerged_verdict(None, ("merged", 1.0), "build:zeroclaw") is False
    assert runner._unmerged_verdict(False, ("awaiting_review", 1.0), "build:zeroclaw") is False
    assert runner._unmerged_verdict(True, None, "review:build:zeroclaw") is False


def test_only_the_newest_done_job_of_a_branch_is_delivered(tmp_path):
    runner._UNMERGED_CACHE.clear()
    runner._ANCESTOR_CACHE.clear()
    live_mergetrain.set_port(_Port(set()))  # nothing landed

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO merge_lanes (name, target, targets_json, apply) VALUES ('demo','main','[\"main\"]',1)"
            )
            await conn.commit()
            rows = [_job("01a1-a-old", "pending"), _job("01a1-b-new", "pending"), _job("01a1-other", "different")]
            await runner.backfill_lifecycle(conn, rows, now=100.0)
            await conn.commit()
            async with await conn.execute("SELECT job_id, state FROM lifecycle ORDER BY job_id") as cur:
                return dict(await cur.fetchall())

    try:
        states = asyncio.run(work())
    finally:
        live_mergetrain.set_port(None)
    assert states["01a1-b-new"] == "awaiting_review"
    assert states["01a1-a-old"] == "merged", "an older iteration of the same branch asked for a superseded head"
    assert states["01a1-other"] == "awaiting_review"


def test_a_delivered_row_records_its_head_sha_from_the_result(tmp_path):
    """Live 2026-11-06: 168 delivered rows had no head_sha fact (the worker puts it in result, not on the row),
    so the verifier said nothing_delivered and the reviewer not_reviewable for every one of them."""
    runner._UNMERGED_CACHE.clear()
    runner._ANCESTOR_CACHE.clear()
    live_mergetrain.set_port(_Port({"landed"}))
    row = _job("d1", "landed")
    row["result"] = {"head_sha": "c" * 40, "remote_sha": "c" * 40, "commits": ["c" * 40]}
    bare = _job("d2", "landed")  # a result with no head at all stays without one

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await runner.backfill_lifecycle(conn, [row, bare], now=100.0)
            await conn.commit()
            async with await conn.execute("SELECT job_id, inputs_json FROM lifecycle ORDER BY job_id") as cur:
                return {job: json.loads(blob or "{}") for job, blob in await cur.fetchall()}

    try:
        facts = asyncio.run(work())
    finally:
        live_mergetrain.set_port(None)
    assert facts["d1"]["head_sha"] == "c" * 40
    assert "head_sha" not in facts["d2"]


class _TipPort(_Port):
    def __init__(self, merged, moved=False):
        super().__init__(merged)
        self.moved = moved

    def current(self, repo, target):
        if self.moved and target == "pending":
            return "e" * 40
        return {"main": "m" * 40, "pending": "d" * 40}.get(target, "?" * 40)

    def heads(self, repo):
        # distinct shas per ref: one sha cannot be both merged and unmerged (2026-11-12: the sha-pair cache)
        pending = "e" * 40 if self.moved else "d" * 40
        return {"main": "m" * 40, "pending": pending, "landed": "m" * 40}

    def is_ancestor(self, repo, ancestor, descendant):
        # F1 (2026-11-15): asked by sha; the 'm' sha is the target tip that 'landed' sits on, d/e are 'pending'
        self.calls += 1
        names = {"m" * 40: "landed", "d" * 40: "pending", "e" * 40: "pending"}
        assert ancestor in names, f"ancestry asked about a sha heads() never returned: {ancestor}"
        return names[ancestor] in self.merged


def test_a_delivered_unmerged_row_is_judged_at_the_branch_tip_not_the_stale_result_head(tmp_path):
    """9 of 16 verifications failed head_mismatch: a later iteration pushed to the same branch after the result's head."""
    runner._UNMERGED_CACHE.clear()
    runner._ANCESTOR_CACHE.clear()
    live_mergetrain.set_port(_TipPort(set()))
    row = _job("e1", "pending")
    row["result"] = {"head_sha": "a" * 40, "remote_sha": "a" * 40}

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO merge_lanes (name, target, targets_json, apply) VALUES ('demo','main','[\"main\"]',1)"
            )
            await conn.commit()
            await runner.backfill_lifecycle(conn, [row], now=100.0)
            await conn.commit()
            async with await conn.execute("SELECT state, inputs_json FROM lifecycle WHERE job_id='e1'") as cur:
                state, blob = await cur.fetchone()
                return state, json.loads(blob)

    try:
        state, facts = asyncio.run(work())
    finally:
        live_mergetrain.set_port(None)
        assert state == "awaiting_review"
    assert facts["head_sha"] == "d" * 40, "the branch tip ARGONAS holds now, not the result's older head"


def test_a_merged_branch_carries_no_branch_tip_and_the_tip_expires_with_the_verdict():
    # distinct branch tips per verdict: a port answering from the branch NAME (``merged`` set) judges a sha
    # the sha-pair cache already answered, so the swap below would answer from the cache, not the new set.
    runner._UNMERGED_CACHE.clear()
    runner._ANCESTOR_CACHE.clear()
    runner._ANCESTOR_CACHE.clear()
    live_mergetrain.set_port(_TipPort({"landed"}))
    try:
        key = ("demo", "landed", "main")
        assert runner._delivered_unmerged_sync([key], 100.0)[key] == (False, "")
        key2 = ("demo", "pending", "main")
        assert runner._delivered_unmerged_sync([key2], 100.0)[key2] == (True, "d" * 40)
        # a hit inside the TTL returns the same pair; past it the branch is read again. The moved branch has
        # a new tip, and the new port answers from its own name set: ancestry of the new sha pair is unknown
        # until checked, so the verdict follows the fresh read.
        live_mergetrain.set_port(_TipPort({"pending"}, moved=True))
        assert runner._delivered_unmerged_sync([key2], 101.0)[key2] == (True, "d" * 40)
        assert runner._delivered_unmerged_sync([key2], 100.0 + runner.UNMERGED_TTL_S + 1)[key2] == (False, "")
    finally:
        live_mergetrain.set_port(None)
        runner._UNMERGED_CACHE.clear()
    runner._ANCESTOR_CACHE.clear()


def _approving_child(parent_id, head):
    return {
        "id": "01a1-child",
        "kind": "review:build:zeroclaw",
        "status": "done",
        "parent_job_id": parent_id,
        "description": "READ-ONLY review. Reviewed job id: " + parent_id,
        "result": {
            "reviewer": {"model": "cerberus-reviewer", "verdict": "approve"},
            "branch": "review/hv/feature-x",
            "head_sha": "a" * 40,
            "remote_sha": "a" * 40,
            "remote_verified": True,
            "base_sha": head,
            "files_changed": ["review-verdict-x.json"],
        },
    }


def test_a_finished_approving_review_child_beats_the_parents_stale_awaiting_review_marker(tmp_path):
    """Live 2026-11-06: 8 of 9 reviewed rows stayed awaiting_review because the parent's own result.review_state
    ('awaiting_review', written when the review was dispatched) was read first and the child was never consulted."""
    runner._UNMERGED_CACHE.clear()
    runner._ANCESTOR_CACHE.clear()
    live_mergetrain.set_port(_Port(set()))
    head = "c" * 40
    parent = _job("p1", "pending")
    parent["result"] = {
        "head_sha": head,
        "remote_sha": head,
        "review_state": {"state": "awaiting_review", "attempt": 1},
    }
    child = _approving_child("p1", head)

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO merge_lanes (name, target, targets_json, apply) VALUES ('demo','main','[\"main\"]',1)"
            )
            await conn.commit()
            await runner.backfill_lifecycle(conn, [parent, child], now=100.0)
            await conn.commit()
            async with await conn.execute("SELECT state FROM lifecycle WHERE job_id='p1'") as cur:
                return (await cur.fetchone())[0]

    try:
        state = asyncio.run(work())
    finally:
        live_mergetrain.set_port(None)
    assert state == "merge_ready"
