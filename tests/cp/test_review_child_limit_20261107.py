"""S15: a row's live review children are bounded (2026-11-07, item 12).

The doctor cancelled review children past a per-row limit. The reviewer loop
now decides that itself: extras past the limit get a ``cancel_review_child``
decision, the executor cancels them, and lane B is never touched.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import live_registry, live_reviewer, reviewer, runner


def _child(cid, status="queued", kind="review:build:zeroclaw"):
    return {"id": cid, "parent_job_id": "p1", "status": status, "kind": kind, "repo": "graeae-hive"}


def test_children_past_the_limit_are_the_extras_oldest_first():
    children = [_child("c3"), _child("c1"), _child("c2")]
    assert [c["id"] for c in reviewer.extra_review_children(children, 2)] == ["c3"]


def test_dead_children_and_other_kinds_do_not_count():
    children = [_child("c1"), _child("c2", status="done"), _child("c3", kind="build:zeroclaw")]
    assert reviewer.extra_review_children(children, 1) == []


def test_a_short_head_prefix_does_not_equate_unrelated_commits():
    decision = reviewer.review_overreach_decision(_parent(), [_overreach_child(head_sha="a" * 7)])
    assert decision is not None


def test_a_twelve_char_head_prefix_is_the_same_commit():
    assert reviewer.review_overreach_decision(_parent(), [_overreach_child(head_sha="a" * 12)]) is None


def test_the_runner_emits_one_decision_per_extra_child():
    jobs = [_child(f"c{i}") for i in range(4)]
    decisions = runner.over_limit_review_child_decisions(type("Bus", (), {"jobs_ok": True, "rows": jobs})())
    assert len(decisions) == 2
    assert {d["action"] for d in decisions} == {reviewer.ACT_CANCEL_REVIEW_CHILD}
    assert {d["job_id"] for d in decisions} == {"c2", "c3"}


def test_the_handler_is_registered_and_refuses_lane_b():
    assert live_registry.handler_for("reviewer", reviewer.ACT_CANCEL_REVIEW_CHILD) is live_reviewer.cancel_review_child

    class Client:
        def __init__(self):
            self.calls = []

        def reclassify(self, job_ids, status, reason, fields=None):
            self.calls.append((job_ids, status, reason))
            return {"ok": True}

    client = Client()
    entry = {"job_id": "c3", "rule": reviewer.RULE_CHILD_OVER_LIMIT, "inputs": {"kind": "review:build:zeroclaw", "repo": "graeae-hive"}}
    assert asyncio.run(live_reviewer.cancel_review_child(client, entry, {"status": "queued"}))["ok"] is True
    assert client.calls == [(["c3"], "cancelled", reviewer.RULE_CHILD_OVER_LIMIT)]
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(
            live_reviewer.cancel_review_child(
                client,
                {**entry, "inputs": {**entry["inputs"], "repo": "riskyeats"}},
                {"lane_b_excluded": True},
            )
        )
    assert str(exc.value) == "lane_b_excluded"


def _overreach_child(cid="c1", **result):
    base = {"pushed": True, "head_sha": "b" * 40, "files_changed": ["src/x.py"], "commits": [{"sha": "b" * 40}]}
    base.update(result)
    return {"id": cid, "parent_job_id": "p1", "status": "done", "kind": "review:build:zeroclaw", "result": base}


def _parent(**extra):
    row = {"job_id": "p1", "head_branch": "hv/x", "head_sha": "a" * 40, "repo": "graeae-hive"}
    row.update(extra)
    return row


def test_a_code_push_onto_the_author_branch_is_one_question():
    decision = reviewer.review_overreach_decision(_parent(), [_overreach_child()])
    assert decision["rule"] == reviewer.RULE_REVIEW_OVERREACH
    assert decision["action"] == "ask_human"
    assert decision["outcome"]["question"].startswith("Review child c1 pushed")
    assert {o["id"] for o in decision["outcome"]["options"]} == {"ratify", "revert", "superseded"}


def test_a_verdict_only_push_and_a_review_ref_are_not_overreach():
    assert reviewer.review_overreach_decision(
        _parent(), [_overreach_child(files_changed=["REVIEW_VERDICT_x.json"])]
    ) is None
    assert reviewer.review_overreach_decision(
        _parent(), [_overreach_child(remote_ref="review/hv-x-p1")]
    ) is None
    assert reviewer.review_overreach_decision(_parent(), [_overreach_child(read_only=True)]) is None
    assert reviewer.review_overreach_decision(_parent(), [_overreach_child(head_sha="a" * 40)]) is None


def test_the_runner_emits_the_overreach_question():
    jobs = [_overreach_child()]
    decisions = runner.review_overreach_decisions([_parent()], jobs)
    assert len(decisions) == 1
    assert decisions[0]["job_id"] == "p1"
    assert decisions[0]["rule"] == reviewer.RULE_REVIEW_OVERREACH
