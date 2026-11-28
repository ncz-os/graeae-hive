"""Review convergence (WORK-BREAKDOWN rank 10): same branch, cap 2, findings rule."""

from __future__ import annotations

import pytest

from hive.cp import reviewer

JOB = "01a1f00d"


def _finding(severity: str, title: str = "x") -> dict:
    return {"severity": severity, "title": title}


# ---- the cap matches the disposition prototype tests ----------------------


def test_at_the_cap_low_findings_merge_with_a_follow_up_item():
    out = reviewer.review_convergence(2, [_finding("low")], job_id=JOB, head_branch="hv/feature")
    assert out.action == reviewer.ACT_ACCEPT_LOW_FINDINGS
    assert list(out.follow_up) == [_finding("low")]
    assert out.question is None and out.human is None


def test_at_the_cap_a_medium_finding_merges_with_follow_up():
    out = reviewer.review_convergence(2, [_finding("medium"), _finding("low")], job_id=JOB, head_branch="b")
    assert out.action == reviewer.ACT_ACCEPT_LOW_FINDINGS
    assert out.worst_severity == "medium"
    assert len(out.follow_up) == 2


def test_at_the_cap_a_high_finding_becomes_a_named_human_question():
    out = reviewer.review_convergence(
        2, [_finding("high", "races on close"), _finding("low")], job_id=JOB, head_branch="b", repo_owner="kernel-team"
    )
    assert out.action == reviewer.ACT_ASK_HUMAN
    assert out.human == "kernel-team"
    assert JOB in out.question and "high" in out.question and "2 rounds" in out.question
    assert "merge anyway" in out.question


def test_below_the_cap_a_blocking_finding_gets_a_fix_round_on_the_same_branch():
    out = reviewer.review_convergence(1, [_finding("high")], job_id=JOB, head_branch="hv/feature")
    assert out.action == reviewer.ACT_FIX_ROUND
    assert out.next_round == 2
    assert out.branch == "hv/feature"
    assert not reviewer.is_sibling_branch(out.branch)


def test_fix_rounds_never_create_a_sibling_branch():
    for round_no in (0, 1):
        out = reviewer.review_convergence(round_no, [_finding("critical")], job_id=JOB, head_branch="hv/task-42")
        assert out.branch == "hv/task-42"
    assert reviewer.is_sibling_branch("hv/task-42-r1")
    assert reviewer.is_sibling_branch("hv/task-42-r12")
    assert not reviewer.is_sibling_branch("hv/task-42-rc1")
    assert reviewer.same_branch("hv/task-42") == "hv/task-42"
    with pytest.raises(ValueError):
        reviewer.same_branch("")


def test_non_blocking_findings_merge_before_the_cap_with_follow_up():
    out = reviewer.review_convergence(0, [_finding("medium")], job_id=JOB, head_branch="b")
    assert out.action == reviewer.ACT_ACCEPT_LOW_FINDINGS
    assert list(out.follow_up) == [_finding("medium")]


def test_no_findings_is_a_plain_merge():
    out = reviewer.review_convergence(0, [], job_id=JOB, head_branch="b")
    assert out.action == reviewer.ACT_MERGE_READY
    assert list(out.follow_up) == []


def test_a_request_changes_verdict_without_findings_still_costs_a_round():
    out = reviewer.review_convergence(0, [], verdict="request_changes", job_id=JOB, head_branch="b")
    assert out.action == reviewer.ACT_FIX_ROUND
    out = reviewer.review_convergence(2, [], verdict="request-changes", job_id=JOB, head_branch="b")
    assert out.action == reviewer.ACT_ACCEPT_LOW_FINDINGS, "nothing open at the cap merges with a follow-up"


def test_an_unknown_severity_is_treated_as_blocking():
    out = reviewer.review_convergence(2, [_finding("urgent-ish")], job_id=JOB, head_branch="b")
    assert out.action == reviewer.ACT_ASK_HUMAN
    assert out.worst_severity == "urgent-ish"


def test_findings_may_be_plain_strings():
    out = reviewer.review_convergence(2, ["low: typo"], job_id=JOB, head_branch="b")
    assert out.action == reviewer.ACT_ACCEPT_LOW_FINDINGS


# ---- the cap knob ----------------------------------------------------------


def test_cap_default_is_two_and_env_overrides_it():
    assert reviewer.max_rounds(env={}) == 2
    assert reviewer.max_rounds(env={reviewer.MAX_ROUNDS_ENV: "3"}) == 3
    assert reviewer.max_rounds(env={reviewer.MAX_ROUNDS_ENV: "zero"}) == 2
    assert reviewer.max_rounds(env={reviewer.MAX_ROUNDS_ENV: "0"}) == 2, "a cap below one never means unlimited"
    out = reviewer.review_convergence(2, [_finding("high")], job_id=JOB, head_branch="b", max_rounds=3)
    assert out.action == reviewer.ACT_FIX_ROUND and out.next_round == 3


def test_the_cap_is_read_from_the_process_environment_by_default(monkeypatch):
    monkeypatch.setenv(reviewer.MAX_ROUNDS_ENV, "1")
    out = reviewer.review_convergence(1, [_finding("high")], job_id=JOB, head_branch="b")
    assert out.action == reviewer.ACT_ASK_HUMAN
    monkeypatch.delenv(reviewer.MAX_ROUNDS_ENV)
    out = reviewer.review_convergence(1, [_finding("high")], job_id=JOB, head_branch="b")
    assert out.action == reviewer.ACT_FIX_ROUND


def test_convergence_is_pure_and_serialisable():
    out = reviewer.review_convergence(2, [_finding("low")], job_id=JOB, head_branch="b")
    again = reviewer.review_convergence(2, [_finding("low")], job_id=JOB, head_branch="b")
    assert out == again
    assert isinstance(out.as_dict(), dict)
