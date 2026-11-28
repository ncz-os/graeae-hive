"""The lifecycle reads the review child's verdict (INBOX 37).

Eight shapes from the live evidence: approve at the delivered head must become
`merge_ready`; request_changes/blocked must become `review_changes_requested`;
everything else (no child, a running child, an approval for an older head, a
purged child) stays `awaiting_review`.
"""

from __future__ import annotations

import asyncio
import json

from hive.cp import runner
from hive.cp.lifecycle import derive_lifecycle_state

HEAD = "a" * 40
OLDER = "b" * 40


def _parent(*, status="needs-review", head=HEAD, remote=None, job_id="p1"):
    result = {"head_sha": head, "commits": ["c1"]}
    if remote:
        result["remote_sha"] = remote
    return {"id": job_id, "kind": "fix:test", "status": status, "repo": "graeae-hive", "result": result}


def _child(*, verdict="approve", head=HEAD, status="done", legacy=False, parent="p1", job_id="c1", started_at=10.0):
    reviewed = {"verdict": verdict, "head_sha": head}
    result = (
        {"verdict": reviewed}
        if legacy
        else {"reviewer": {"verdict": verdict, "model": "nemotron-3-ultra"}, "head_sha": head, "remote_verified": False}
    )
    return {
        "id": job_id,
        "kind": "review:fix:test",
        "status": status,
        "parent_job_id": parent,
        "started_at": started_at,
        "result": result,
    }


def _marker(parent, child):
    return runner.child_review_marker(parent, child)


def _state(parent, child):
    return derive_lifecycle_state(
        str(parent["status"]), _marker(parent, child) or runner._review_state(parent)
    )


def test_an_approval_at_the_delivered_head_is_merge_ready():
    parent, child = _parent(), _child()
    assert _marker(parent, child) == "approved_mergeable"
    assert _state(parent, child) == "merge_ready"


def test_an_approval_at_the_verified_remote_head_is_merge_ready():
    parent, child = _parent(head="", remote=HEAD), _child(head=HEAD)
    assert _marker(parent, child) == "approved_mergeable"


def test_an_approval_for_an_older_head_stays_awaiting_review():
    parent, child = _parent(), _child(head=OLDER)
    assert _marker(parent, child) is None
    assert _state(parent, child) == "awaiting_review"


def test_request_changes_is_rework():
    parent, child = _parent(), _child(verdict="request_changes")
    assert _marker(parent, child) == "changes_requested"
    assert _state(parent, child) == "review_changes_requested"


def test_blocked_is_rework():
    parent, child = _parent(), _child(verdict="blocked")
    assert _state(parent, child) == "review_changes_requested"


def test_no_child_stays_awaiting_review():
    parent = _parent()
    assert _marker(parent, None) is None
    assert _state(parent, None) == "awaiting_review"


def test_a_running_child_earns_nothing_yet():
    parent, child = _parent(), _child(status="claimed")
    assert _marker(parent, child) is None


def test_the_legacy_child_shape_reads_the_same():
    parent, child = _parent(), _child(legacy=True)
    assert _marker(parent, child) == "approved_mergeable"


def test_the_child_index_prefers_the_recorded_child_and_the_newest_done():
    parent = _parent()
    parent["result"]["auto_review_job_id"] = "c2"
    old = _child(job_id="c1", started_at=5.0, head=OLDER)
    recorded = _child(job_id="c2", started_at=9.0)
    index = runner.review_children([parent, old, recorded])
    assert index["p1"]["id"] == "c2"


def test_a_purged_child_is_no_verdict_not_in_flight():
    parent = _parent()
    index = runner.review_children([parent])  # the child is simply absent
    assert "p1" not in index
    assert runner.child_review_marker(parent, None) is None


def test_the_backfill_records_the_state_and_the_facts(tmp_path):
    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await runner.backfill_lifecycle(conn, [_parent(), _child()], now=100.0)
            await conn.commit()
            async with await conn.execute(
                "SELECT state, owner, waiting_for, inputs_json FROM lifecycle WHERE job_id='p1'"
            ) as cur:
                return await cur.fetchone()

    state, owner, waiting_for, inputs = asyncio.run(work())
    facts = json.loads(inputs or "{}")
    assert state == "merge_ready"
    assert owner == "merge_train"
    assert waiting_for == "a merge lane"
    assert facts["review_verdict"] == "approve"
    assert facts["verdict_head"] == HEAD
    assert facts["delivered_head"] == HEAD
