"""INBOX 41: the lifecycle states the triage table already knows, derived from facts.

Live 2026-11-05: 49 of 53 triage rows read ``awaiting_review`` / owner
``reviewer`` -- a lane-B row, an empty delivery, an approval for an older head,
a review blocked by its sandbox and a branch that no longer merges into its
target all looked like "waiting for a review verdict". The reviewer loop then
"owned" rows it could only refuse.

These are the states the triage view already distinguishes, derived from the
same facts the backfill writes (``lane_b_excluded``, ``delivered_head`` /
``verdict_head`` / ``review_verdict``, ``is_empty_delivery``,
``base_merged_into_target``), each with one owner loop and one waiting_for, so
"who acts next" never depends on a label the dashboard re-derives.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from hive.cp import disposition, reviewer, runner
from hive.cp import routes as cp_routes
from hive.cp.lifecycle import LIFECYCLE_STATES

HEAD = "a" * 40
OLDER = "b" * 40

ROSTER = [
    {
        "id": "r-openai",
        "model_id": "gpt-oss-20b",
        "family": "openai",
        "location": "local",
        "provider_id": "local",
        "concurrency": 8,
        "flags": {"priority": 0},
    }
]


def _parent(**over) -> dict:
    row = {
        "id": "p1",
        "kind": "fix:test",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/x",
        "base_branch": "main",
        "claimed_model": "qwen38",
    }
    row.update(over)
    row.setdefault("result", {"head_sha": HEAD, "commits": ["c1"]})
    return row


def _child(*, verdict="approve", head=HEAD, parent="p1", job_id="c1") -> dict:
    return {
        "id": job_id,
        "kind": "review:fix:test",
        "status": "done",
        "parent_job_id": parent,
        "started_at": 5.0,
        "result": {"reviewer": {"verdict": verdict, "model": "gpt-oss-20b"}, "head_sha": head},
    }


def _row(rows: list[dict], tmp_path):
    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await runner.backfill_lifecycle(conn, rows, now=100.0)
            await conn.commit()
            async with await conn.execute(
                "SELECT state, owner, waiting_for, inputs_json FROM lifecycle WHERE job_id='p1'"
            ) as cur:
                state, owner, waiting_for, inputs = await cur.fetchone()
            return state, owner, waiting_for, json.loads(inputs or "{}")

    return asyncio.run(work())


# ---- the five states -------------------------------------------------------


def test_a_lane_b_row_is_a_hold_owned_by_the_lane_not_the_reviewer(tmp_path):
    state, owner, waiting_for, _facts = _row([_parent(repo="riskyeats"), _child()], tmp_path)
    assert state == "lane_b_hold"
    assert owner == "lane_b"
    assert "lane B" in waiting_for or "lane-B" in waiting_for


def test_an_empty_delivery_is_wip_work_not_a_wait_for_a_person(tmp_path):
    empty = {"head_sha": HEAD, "base_sha": HEAD, "commits": [], "files_changed": []}
    state, owner, waiting_for, _facts = _row([_parent(result=empty)], tmp_path)
    assert state == "empty_delivery_wip"
    assert owner == "disposition"
    assert waiting_for


def test_an_approval_for_an_older_head_is_stale_approval(tmp_path):
    state, owner, waiting_for, facts = _row([_parent(), _child(head=OLDER)], tmp_path)
    assert state == "stale_approval"
    assert owner == "reviewer"
    assert "re-review" in waiting_for
    assert facts["verdict_head"] == OLDER
    assert facts["delivered_head"] == HEAD


def test_a_blocked_review_is_infrastructure_not_a_verdict(tmp_path):
    state, owner, waiting_for, _facts = _row([_parent(), _child(verdict="blocked")], tmp_path)
    assert state == "blocked_infra"
    assert owner == "reviewer"
    assert waiting_for


def test_a_branch_that_no_longer_merges_into_its_target_is_stale_base(tmp_path):
    state, owner, waiting_for, _facts = _row([_parent(base_merged_into_target=False)], tmp_path)
    assert state == "stale_base"
    assert owner == "human"
    assert waiting_for


# ---- what must not move ----------------------------------------------------


def test_an_approval_at_the_delivered_head_is_still_merge_ready(tmp_path):
    state, owner, waiting_for, _facts = _row([_parent(), _child()], tmp_path)
    assert state == "merge_ready"
    assert owner == "merge_train"


def test_no_facts_keeps_the_old_answer(tmp_path):
    state, owner, waiting_for, _facts = _row([_parent()], tmp_path)
    assert state == "awaiting_review"
    assert owner == "reviewer"


def test_a_lane_b_hold_outranks_an_approval(tmp_path):
    """No automation may touch lane B, whatever its review says."""
    state, _owner, _waiting, _facts = _row([_parent(repo="riskyeats"), _child(head=OLDER)], tmp_path)
    assert state == "lane_b_hold"


# ---- the vocabulary --------------------------------------------------------


@pytest.mark.parametrize(
    "state", ["stale_approval", "blocked_infra", "stale_base", "empty_delivery_wip", "lane_b_hold"]
)
def test_every_new_state_has_an_owner_and_a_waiting_for(state):
    assert state in LIFECYCLE_STATES
    assert disposition.State(state) in disposition.OWNERSHIP
    owner, waiting_for = runner._owner_waits(state)
    assert owner, f"{state} has no owner"
    assert waiting_for, f"{state} has no waiting_for"


def test_every_state_has_an_owner():
    assert set(disposition.OWNERSHIP) == set(disposition.State)


def test_every_reviewer_owned_state_is_reviewable():
    """Owner and loop must agree: a reviewer-owned state the loop skips never ends."""
    owned = {
        state.value for state, (owner, _timeout) in disposition.OWNERSHIP.items() if owner is disposition.Loop.REVIEWER
    }
    assert owned <= runner.REVIEWABLE_STATES


# ---- the reviewer loop must still see the row ------------------------------


def test_the_reviewer_loop_does_not_hide_a_stale_approval_row(tmp_path, monkeypatch):
    """The new state must not hide the rows item 40 taught it to re-review.

    This branch deliberately does not depend on 40 (unmerged, its own branch):
    the decision here carries the state and a submit_review; the head facts in
    its inputs arrive when 40 lands, which is why only the action is pinned.
    """
    original = cp_routes.routes_from_roster
    monkeypatch.setattr(cp_routes, "routes_from_roster", lambda *a, **k: original(ROSTER, price_for=lambda m: None))

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            facts = {
                "status": "needs-review",
                "delivered_head": HEAD,
                "verdict_head": OLDER,
                "review_verdict": "approve",
                "review_model": "gpt-oss-20b",
                "claimed_model": "qwen38",
                "head_branch": "hv/x",
            }
            await conn.execute(
                "INSERT INTO lifecycle (job_id, state, owner, waiting_for, entered_at, target_branch, inputs_json, "
                "updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    "j1",
                    "stale_approval",
                    "reviewer",
                    "a re-review at the delivered head",
                    1.0,
                    "main",
                    json.dumps(facts),
                    1.0,
                ),
            )
            await conn.commit()
            rows = await runner.lifecycle_rows(conn)
            return await runner.decide_reviewer(conn, rows, now=2.0)

    decisions, reason = asyncio.run(work())
    assert reason is None
    assert len(decisions) == 1
    assert decisions[0]["action"] == reviewer.ACT_SUBMIT_REVIEW


def test_a_lost_push_is_a_rerun_not_a_person_even_if_the_doctor_named_the_operator():
    # 2026-11-11: graeae-hive/zeroclaw not_pushed rows showed under WAITING ON A PERSON (read as lane B) while a worker
    # was re-running them on the same branch.
    from hive.core import triage_view

    row = {
        "id": "x",
        "status": "needs-review",
        "repo": "zeroclaw",
        "result": {"doctor_next": {"reason": "not_pushed", "owner": "operator"}},
    }
    t = triage_view.classify(row, now=100.0)
    assert t["category"] == triage_view.FAILED
    assert t["needs_human"] is False
    assert t["category"] != triage_view.LANE_B
    lane_b = triage_view.classify({"id": "y", "status": "needs-review", "repo": "riskyeats"}, now=100.0)
    assert lane_b["category"] == triage_view.LANE_B
    labels = {c["key"]: (c["label"], c["icon"]) for c in triage_view.CATEGORIES}
    assert labels[triage_view.OWNER_WAIT][1] != labels[triage_view.LANE_B][1]
