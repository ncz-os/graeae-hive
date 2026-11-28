"""Objections count and a re-ask has a visible bound (RV-HV-001, 2026-11-15).

Live 2026-11-15: 54 rows were refused ``review_exists`` in four hours, 20 of them with 12-31 finished reviews. The
lifecycle follows the ONE child that speaks for a row, so 11-14 ``request_changes`` children at one head left the row
``awaiting_review`` and the loop asked again until the bus's per-head cap (12) refused for ever, with no decision
saying why. Two pieces: every non-author model's newest exact-head request for changes blocks the head, and a plain
re-ask past half the per-head cap is recorded as ``review_cap_no_quorum`` instead of being refused by the bus.
"""

from __future__ import annotations

import asyncio
import json

from hive import review_queue
from hive.cp import reviewer
from hive.cp import routes as cp_routes
from hive.cp import runner
from hive.cp.store import cp_connection

HEAD = "a" * 40
OLDER = "b" * 40
AUTHOR = "qwen38"
AUTHOR_FAMILY = review_queue.family_of(AUTHOR)
PARENT = {"id": "j1", "kind": "build:zeroclaw", "status": "done", "result": {"head_sha": HEAD}}


def _child(model, word, *, head=HEAD, index=0, status="done"):
    result = {
        "reviewer": {"model": model, "models": [model], "verdict": word},
        "verdict": None,
        "head_sha": head,
        "remote_sha": head,
        "remote_verified": True,
    }
    return {
        "id": f"c{index}-{model}",
        "kind": "review:build:zeroclaw",
        "status": status,
        "parent_job_id": "j1",
        "description": f"review at HEAD {head}",
        "result": result,
    }


# --- reject_models_at_head ------------------------------------------------------------------------------


def test_every_models_exact_head_request_for_changes_is_listed():
    kids = [_child("deepseek-flash", "request_changes", index=0), _child("gemini-3.8-flash", "request_changes", index=1)]
    assert runner.reject_models_at_head(PARENT, kids, head=HEAD) == ["deepseek-flash", "gemini-3.8-flash"]


def test_the_authors_own_family_never_counts_as_a_review():
    kids = [_child(AUTHOR, "request_changes", index=0), _child("deepseek-flash", "request_changes", index=1)]
    got = runner.reject_models_at_head(PARENT, kids, head=HEAD, exclude_families=[AUTHOR_FAMILY])
    assert got == ["deepseek-flash"]


def test_a_request_for_changes_at_another_head_is_not_a_block():
    kids = [_child("deepseek-flash", "request_changes", head=OLDER, index=0)]
    assert runner.reject_models_at_head(PARENT, kids, head=HEAD) == []


def test_a_model_that_later_approved_the_head_withdrew_its_request():
    kids = [_child("deepseek-flash", "request_changes", index=0), _child("deepseek-flash", "approve", index=1)]
    assert runner.reject_models_at_head(PARENT, kids, head=HEAD) == []


def test_a_comment_neither_blocks_nor_withdraws():
    kids = [_child("deepseek-flash", "request_changes", index=0), _child("deepseek-flash", "comment", index=1)]
    assert runner.reject_models_at_head(PARENT, kids, head=HEAD) == ["deepseek-flash"]
    assert runner.reject_models_at_head(PARENT, [_child("deepseek-flash", "comment", index=0)], head=HEAD) == []


def test_a_child_that_ended_failed_or_cancelled_with_a_recorded_request_counts_like_an_approve_does():
    """The mirror of approve_models_at_head, which counts a cancelled child the parent consumed (``report_consumed``):
    the verdict is in the child's result whatever its status. Pinned so a change to one side shows on the other."""
    for status in ("cancelled", "failed"):
        kids = [_child("deepseek-flash", "request_changes", index=0, status=status)]
        assert runner.reject_models_at_head(PARENT, kids, head=HEAD) == ["deepseek-flash"], status
        assert runner.approve_models_at_head(PARENT, [_child("deepseek-flash", "approve", index=0, status=status)], head=HEAD) == [
            "deepseek-flash"
        ], status


def test_the_blocking_words_stay_inside_the_two_word_sets_they_mirror():
    assert runner._BLOCKING_CHANGES_WORDS <= runner.MERGE_REJECT_WORDS - {"blocked", "fail", "failed"}
    assert runner._BLOCKING_CHANGES_WORDS <= reviewer.CHANGES_WORDS
    assert not runner._BLOCKING_CHANGES_WORDS & {"blocked", "fail", "failed", "deny", "denied"}


def test_reject_and_rejected_block_like_a_request_for_changes():
    for word in ("reject", "rejected"):
        assert runner.reject_models_at_head(PARENT, [_child("deepseek-flash", word, index=0)], head=HEAD) == [
            "deepseek-flash"
        ], word


def test_an_approve_and_a_reject_from_different_families_resolve_to_the_block():
    kids = [_child("gemini-3.8-flash", "approve", index=0), _child("deepseek-flash", "request_changes", index=1)]
    assert runner.reject_models_at_head(PARENT, kids, head=HEAD) == ["deepseek-flash"]
    verdicts = [
        reviewer.Verdict(review_queue.family_of("gemini-3.8-flash"), "approve", HEAD, "gemini-3.8-flash"),
        reviewer.Verdict(review_queue.family_of("deepseek-flash"), "request_changes", HEAD, "deepseek-flash"),
    ]
    out = reviewer.quorum(verdicts, HEAD)
    assert out.changes_requested is True and out.met is False


# --- review_cap_no_quorum -------------------------------------------------------------------------------


def test_below_half_the_per_head_cap_nothing_is_recorded():
    kids = [_child("deepseek-flash", "comment", index=i) for i in range(5)]
    assert runner.review_cap_no_quorum(PARENT, kids, HEAD) is None


def test_at_half_the_cap_the_evidence_names_the_head_the_counts_and_the_cap():
    kids = [_child("deepseek-flash", "comment", index=i) for i in range(4)]
    kids += [_child("gemini-3.8-flash", "approve", index=4), _child("muse-spark-1.3-contributor", "comment", index=5)]
    out = runner.review_cap_no_quorum(PARENT, kids, HEAD)
    assert out is not None
    assert out["head"] == HEAD
    assert out["reviews_at_head"] == 6 and out["bound"] == 6 and out["bus_cap_per_head"] == 12
    assert out["verdicts"] == {"approve": 1, "comment": 5}


def test_cancelled_queue_churn_is_not_counted_toward_the_bound():
    kids = [_child("deepseek-flash", "comment", index=i, status="cancelled") for i in range(20)]
    assert runner.review_cap_no_quorum(PARENT, kids, HEAD) is None


# --- the loop ---------------------------------------------------------------------------------------------

ROSTER = [
    {
        "id": "r-deepseek",
        "model_id": "deepseek-flash",
        "family": "deepseek",
        "location": "api",
        "provider_id": "deepseek",
        "concurrency": 8,
        "flags": {"priority": 0},
    },
    {
        "id": "r-gemini",
        "model_id": "gemini-3.8-flash",
        "family": "google",
        "location": "api",
        "provider_id": "google",
        "concurrency": 8,
        "flags": {"priority": 1},
    },
]


class _Bus:
    jobs_ok = True

    def __init__(self, rows):
        self.rows = rows


def _decide(tmp_path, monkeypatch, kids):
    original = cp_routes.routes_from_roster
    monkeypatch.setattr(cp_routes, "routes_from_roster", lambda *a, **k: original(ROSTER, price_for=lambda m: None))
    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}
    parent = {
        "id": "j1",
        "kind": "build:zeroclaw",
        "status": "done",
        "repo": "graeae-hive",
        "head_branch": "hv/x",
        "claimed_model": AUTHOR,
        "result": {"head_sha": HEAD},
    }
    facts = {
        "status": "done",
        "delivered_head": HEAD,
        "claimed_model": AUTHOR,
        "head_branch": "hv/x",
        "repo": "graeae-hive",
    }

    async def run():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO lifecycle (job_id, state, owner, waiting_for, entered_at, target_branch, inputs_json, "
                "updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                ("j1", "awaiting_review", "reviewer", "a review verdict", 1.0, "main", json.dumps(facts), 1.0),
            )
            rows = await runner.lifecycle_rows(conn)
            return await runner.decide_reviewer(conn, rows, now=2.0, bus=_Bus([parent, *kids]))

    return asyncio.run(run())


def test_two_objections_at_the_head_decide_a_fix_round_not_another_review(tmp_path, monkeypatch):
    kids = [_child("deepseek-flash", "request_changes", index=0), _child("gemini-3.8-flash", "request_changes", index=1)]
    decisions, reason = _decide(tmp_path, monkeypatch, kids)
    assert reason is None
    assert len(decisions) == 1, decisions
    assert decisions[0]["action"] == reviewer.ACT_FIX_ROUND
    assert decisions[0]["inputs"]["next_round"] == 1


def test_a_plain_re_ask_past_half_the_cap_is_a_typed_decision(tmp_path, monkeypatch):
    kids = [_child("deepseek-flash", "comment", index=i) for i in range(6)]
    decisions, reason = _decide(tmp_path, monkeypatch, kids)
    assert reason is None
    assert len(decisions) == 1, decisions
    decision = decisions[0]
    assert decision["rule"] == runner.RULE_REVIEW_CAP_NO_QUORUM
    assert decision["action"] == "wait"
    assert decision["inputs"]["reviews_at_head"] == 6
    assert decision["inputs"]["verdicts"] == {"comment": 6}


def test_a_row_under_the_bound_is_still_asked_for_a_review(tmp_path, monkeypatch):
    kids = [_child("deepseek-flash", "comment", index=i) for i in range(2)]
    decisions, reason = _decide(tmp_path, monkeypatch, kids)
    assert reason is None
    assert len(decisions) == 1, decisions
    assert decisions[0]["action"] == reviewer.ACT_SUBMIT_REVIEW


def test_a_child_that_names_no_head_anywhere_counts_against_no_head():
    kids = []
    for i in range(12):
        child = _child("deepseek-flash", "comment", index=i)
        child["description"] = "review (resolve and report)"
        child["result"] = {"reviewer": {"model": "deepseek-flash", "verdict": "comment"}}
        kids.append(child)
    assert runner.review_cap_no_quorum(PARENT, kids, HEAD) is None


def test_a_floor_targeted_ask_is_not_stopped_by_the_bound(tmp_path, monkeypatch):
    """A decision that names a review floor asks for a reviewer that can close the row: it still goes past half the cap."""
    real = reviewer.ReviewerLoop.decide

    def with_floor(self, row, routes, *, now, engine_ok=True, jobs=()):
        decision = real(self, row, routes, now=now, engine_ok=engine_ok, jobs=jobs)
        decision.inputs["review_floor"] = 0.85
        return decision

    monkeypatch.setattr(reviewer.ReviewerLoop, "decide", with_floor)
    kids = [_child("deepseek-flash", "comment", index=i) for i in range(6)]
    decisions, reason = _decide(tmp_path, monkeypatch, kids)
    assert reason is None
    assert len(decisions) == 1, decisions
    assert decisions[0]["action"] == reviewer.ACT_SUBMIT_REVIEW
    assert decisions[0]["rule"] != runner.RULE_REVIEW_CAP_NO_QUORUM
