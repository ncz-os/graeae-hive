"""Advisory approves whose stored evidence names no reviewer model (2026-11-11 drain).

Live: 14 merge_ready rows sat ``advisory_approve_needs_strong_review`` at the merge gate while the bus
answered ``review_exists`` and the cp screen ``already_reviewed`` to every strong-review ask. The reconcile's
evidence (``approved_sha``, ``reviewed_head``, ``review_job_id``, ...) carries no model, so the bus's advisory
recomputation read every weak approve as the row's review; rows whose review child advanced the branch
returned "nothing stale" before the advisory arm ran at all. The two detectors must agree or a row deadlocks.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from hive import review_policy
from hive.bus.domain import review_dispatch
from hive.cp import runner

HEAD = "e" * 40
FIXTURE = (
    __import__("pathlib").Path(__file__).resolve().parent.parent.parent / "tests" / "fixtures" / "model-strength.json"
)


@pytest.fixture(autouse=True)
def _fleet_strength_snapshot(monkeypatch):
    monkeypatch.setenv(review_policy.STRENGTH_ENV, str(FIXTURE))
    review_policy._CACHE["key"] = None


def _live_result(*, advanced=False, complexity="heavy"):
    """The reconcile's live evidence shape: a head and the child id, no model."""
    return {
        "head_sha": HEAD,
        "complexity": complexity,
        "review_evidence": {
            "review_job_id": "rev1",
            "approved_sha": HEAD,
            "reviewed_head": HEAD,
            "delivered_head": HEAD,
            "head_matches": True,
            "artifact_valid": True,
            "child_advanced_branch": advanced,
            "reason": "approve",
        },
    }


def test_a_weak_reviewer_named_by_the_child_owes_a_strong_review():
    reason = review_dispatch.stale_review_reason(_live_result(), judged_head=HEAD, reviewer_model="tydeus-reviewer")
    assert reason and "advisory" in reason


def test_a_strong_reviewer_named_by_the_child_is_the_rows_review():
    assert (
        review_dispatch.stale_review_reason(_live_result(), judged_head=HEAD, reviewer_model="deepseek-flash") is None
    )


def test_no_known_reviewer_keeps_todays_behaviour():
    assert review_dispatch.stale_review_reason(_live_result(), judged_head=HEAD) is None


def test_a_weak_approve_whose_child_advanced_the_branch_is_still_advisory():
    reason = review_dispatch.stale_review_reason(
        _live_result(advanced=True), judged_head=HEAD, reviewer_model="tydeus-reviewer"
    )
    assert reason and "advisory" in reason


def test_a_strong_approve_whose_child_advanced_the_branch_stays_a_persons_call():
    assert (
        review_dispatch.stale_review_reason(
            _live_result(advanced=True), judged_head=HEAD, reviewer_model="deepseek-flash"
        )
        is None
    )
    assert review_dispatch.stale_review_reason(_live_result(advanced=True), judged_head=HEAD) is None


def test_the_evidence_model_still_wins_over_the_child_model():
    result = _live_result()
    result["review_evidence"]["verdict"] = {"verdict": "approve", "model": "deepseek-flash", "head_sha": HEAD}
    assert review_dispatch.stale_review_reason(result, judged_head=HEAD, reviewer_model="tydeus-reviewer") is None


class _Cursor:
    def __init__(self, row):
        self.row = row

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def fetchone(self):
        return self.row


class _Tx:
    def __init__(self, rows):
        self.rows = rows
        self.asked = []

    def execute(self, sql, params=()):
        self.asked.append(params)
        return _Cursor(self.rows.get(params[0]))


def _model(result, rows):
    return asyncio.run(review_dispatch.evidence_reviewer_model(_Tx(rows), result))


def test_the_child_structured_reviewer_model_wins_over_its_claimed_model():
    rows = {"rev1": ("qwen38", json.dumps({"reviewer": {"model": "tydeus-reviewer", "verdict": "approve"}}))}
    assert _model(_live_result(), rows) == "tydeus-reviewer"


def test_the_claimed_model_answers_without_a_structured_reviewer():
    assert _model(_live_result(), {"rev1": ("cerberus-reviewer", None)}) == "cerberus-reviewer"


def test_no_child_or_no_evidence_is_none():
    assert _model(_live_result(), {}) is None
    assert _model({"head_sha": HEAD}, {}) is None
    bad = _live_result()
    bad["review_evidence"]["review_job_id"] = ""
    assert _model(bad, {"rev1": ("x", None)}) is None


def test_the_cp_screen_reads_the_lifecycle_reviewer_when_the_evidence_names_none():
    row = {
        "job_id": "j1",
        "state": "merge_ready",
        "review_verdict": "approve",
        "verdict_head": HEAD,
        "review_model": "tydeus-reviewer",
        "complexity": "heavy",
        "claimed_model": "qwen38",
    }
    parent = {"id": "j1", "kind": "build:zeroclaw", "status": "done", "result": _live_result()}
    assert runner.not_reviewable_reason(parent, row, delivered_head=HEAD) == ""
    strong = dict(row, review_model="deepseek-flash")
    assert runner.not_reviewable_reason(parent, strong, delivered_head=HEAD) == "already_reviewed"
