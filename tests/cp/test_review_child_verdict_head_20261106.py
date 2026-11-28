"""A review job commits only its verdict artifact onto a ``review/<branch>`` branch (2026-11-06 live data).

The commit it leaves is NOT the head it reviewed; that is the commit the review branch was based on. Reading the
artifact commit as the reviewed head made every approve a verdict "for another head", so no row ever reached
merge_ready (181 awaiting_review, 86 approving review children)."""

from __future__ import annotations

import pytest

from hive import review_verdict

REVIEWED = "c" * 40
ARTIFACT = "a" * 40


def _child(**over):
    result = {
        "reviewer": {"model": "cerberus-reviewer", "models": ["cerberus-reviewer"], "verdict": "approve"},
        "branch": "review/hv/feature-6dd1e8fb",
        "head_sha": ARTIFACT,
        "remote_sha": ARTIFACT,
        "remote_verified": True,
        "base_sha": REVIEWED,
        "files_changed": ["review-verdict-6dd1e8fb-dafd-419a-b78f-1264ba03121b.json"],
    }
    result.update(over)
    return result


def test_the_shared_child_verdict_keeps_its_strict_head_semantics():
    """The bus's reconcile gate reads child_verdict: an artifact commit is NOT a reviewed head there (a push to the
    author branch, or with no recorded ref, must still ask a person - test_review_artifact_ref_20261105)."""
    assert review_verdict.child_verdict(_child()) == {"verdict": "approve", "head": ARTIFACT}


def test_the_control_plane_reads_the_reviewed_head_of_a_verdict_only_review_ref():
    assert review_verdict.reviewed_head_of_artifact_child(_child()) == REVIEWED
    assert (
        review_verdict.reviewed_head_of_artifact_child(_child(branch="", remote_ref="refs/heads/review/hv/x"))
        == REVIEWED
    )


def test_it_refuses_anything_but_a_review_ref_with_verdict_only_files():
    assert review_verdict.reviewed_head_of_artifact_child(_child(branch="hv/feature-6dd1e8fb")) is None, "author branch"
    assert review_verdict.reviewed_head_of_artifact_child(_child(branch="", remote_ref=None)) is None, "no ref recorded"
    assert review_verdict.reviewed_head_of_artifact_child(_child(files_changed=["src/app.py"])) is None
    assert review_verdict.reviewed_head_of_artifact_child(_child(files_changed=[])) is None
    assert review_verdict.reviewed_head_of_artifact_child(_child(base_sha=None)) is None


def test_upper_case_artifact_names_count():
    got = review_verdict.reviewed_head_of_artifact_child(
        _child(files_changed=["REVIEW_VERDICT_freebuff-FB89-20261101.json"])
    )
    assert got == REVIEWED


def test_the_reviewer_loop_facts_name_the_reviewed_head_not_the_artifact_commit():
    from hive.cp import runner

    child = {"id": "c1", "status": "done", "result": _child()}
    parent = {"id": "p1", "result": {"head_sha": REVIEWED, "remote_sha": REVIEWED}}
    assert runner.child_review_facts(parent, child)["verdict_head"] == REVIEWED


@pytest.mark.parametrize(("reviewed", "delivered"), [("", REVIEWED), (REVIEWED, ""), ("", "")])
def test_quorum_and_approval_marker_require_both_heads(reviewed, delivered):
    from hive.cp import runner

    parent = {"result": {"head_sha": delivered}}
    approve = {
        "status": "done",
        "result": {"verdict": {"model": "deepseek-flash", "verdict": "approve", "head": reviewed}},
    }
    changes = {
        "status": "done",
        "result": {"verdict": {"model": "deepseek-flash", "verdict": "request_changes", "head": reviewed}},
    }
    speaking = {
        "status": "done",
        "result": {"verdict": {"model": "qwen38", "verdict": "approve", "head": delivered}},
    }
    assert not runner.approve_models_at_head(parent, [approve], head=delivered)
    assert runner.child_review_marker(parent, approve) is None
    assert not runner.reject_models_at_head(parent, [changes], head=delivered)
    assert (
        runner.strong_changes_objector(
            parent, speaking, [changes], head=delivered, env={runner.STRONG_CHANGES_ENV: "on"}
        )
        is None
    )
