"""A review no model answered is not an objection (interaction of failover with RV-HV-001 and RV-HV-003, 2026-11-15).

The worker writes ``review_verdict: request_changes`` next to ``review_evidence.failure = reviewers_unavailable`` with
``ok_models`` 0 when every reviewer route failed. Counting that word as a block would start a fix round for a review
nobody gave. The failover branch makes ``cp_child_verdict`` return nothing for such a child; both of the Lane B heads
depend on that reading, so this test must hold on any tree that carries them.
"""

from hive.cp import runner

HEAD = "a" * 40
PARENT = {"id": "j1", "kind": "build:zeroclaw", "status": "done", "result": {"head_sha": HEAD}}


def _failed_review_child():
    evidence = {
        "head_sha": HEAD,
        "ok_models": 0,
        "failure": {"class": "transient", "code": "reviewers_unavailable", "detail": {"message": "all routes failed"}},
        "reviewers": [{"model": "deepseek-flash", "verdict": "request_changes", "head_sha": HEAD}],
    }
    result = {
        "head_sha": HEAD,
        "remote_sha": HEAD,
        "remote_verified": True,
        "review_verdict": "request_changes",
        "reviewer": {"model": "deepseek-flash", "models": ["deepseek-flash"], "verdict": "request_changes"},
        "review_evidence": evidence,
    }
    return {
        "id": "c1",
        "kind": "review:build:zeroclaw",
        "status": "done",
        "parent_job_id": "j1",
        "description": f"review at HEAD {HEAD}",
        "result": result,
    }


def test_a_review_nobody_answered_is_not_counted_as_an_objection():
    assert runner.reject_models_at_head(PARENT, [_failed_review_child()], head=HEAD) == []


def test_a_review_nobody_answered_gives_a_row_no_unowned_fix_round():
    facts = runner.child_review_facts(PARENT, _failed_review_child())
    row = {
        "job_id": "j1",
        "state": "review_changes_requested",
        "delivered_head": HEAD,
        "verdict_head": facts.get("verdict_head") or "",
        "review_verdict": facts.get("review_verdict") or "",
        "review_model": facts.get("review_model") or "",
        "head_branch": "hv/x",
    }
    assert runner.unowned_fix_rounds(row, []) is None
