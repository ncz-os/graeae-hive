"""A request for changes on an older head than the delivered one gets a re-review of the delivered head (2026-11-25).

Live 2026-11-25: rows in ``review_changes_requested`` whose verdict head was older than the delivered head (a fix
round had pushed a new head) went to the fix-round branch, which refuses a stale verdict, and were parked for the
operator as ``fix_budget_or_evidence_exhausted``. Their delivered head was never reviewed.
"""

from __future__ import annotations

from hive.cp import reviewer
from tests.cp import test_changes_requested_unowned_20261115 as base

OLDER = base.OLDER


def test_a_stale_request_for_changes_is_re_reviewed_at_the_delivered_head(tmp_path, monkeypatch):
    decisions, reason = base._decide(tmp_path, monkeypatch, extra={"verdict_head": OLDER})
    assert reason is None
    actions = [d["action"] for d in decisions]
    assert reviewer.ACT_FIX_ROUND not in actions, decisions
    assert "ask_human" not in actions, decisions
    assert all(d.get("inputs", {}).get("reason") != "fix_budget_or_evidence_exhausted" for d in decisions), decisions
    reviews = [d for d in decisions if d["action"] == "submit_review"]
    assert len(reviews) == 1, decisions
    assert reviews[0]["inputs"]["delivered_head"] == base.HEAD, "the re-review is of the delivered head"
    assert reviews[0]["inputs"]["reviewed_head"] == OLDER


def test_a_stale_request_for_changes_on_a_lane_b_row_is_left_alone(tmp_path, monkeypatch):
    decisions, reason = base._decide(tmp_path, monkeypatch, extra={"verdict_head": OLDER, "lane_b_excluded": True})
    assert reason is None
    assert [d for d in decisions if d["action"] in ("submit_review", reviewer.ACT_FIX_ROUND)] == [], decisions


def test_an_exact_head_request_for_changes_still_gets_a_fix_round(tmp_path, monkeypatch):
    decisions, reason = base._decide(tmp_path, monkeypatch)
    assert reason is None
    assert [d["action"] for d in decisions] == [reviewer.ACT_FIX_ROUND]
