"""S6 (review overreach): read the ref the child really pushed, and decide by what it pushed.

Live 2026-11-07: fifteen needs-review rows sat WAITING ON A PERSON for up to
36 h as "S6 escalate: review child <id> pushed <sha> to the author's branch".
Of those, nine review children had pushed only their verdict json to their OWN
``refs/heads/review/...`` ref. The guard missed them because it read
``result.branch``, which the worker fills with the reviewer's LOCAL workspace
branch (``review-verdict-ws``, ``review-deliver-tmp``, ...); the ref the push
went to is ``result.remote_ref``. Of the rest, three were verdict-json-only
commits on the author's branch and one was a real test change.

The policy (``docs`` copy: loopprog doctor-prod/S6-POLICY.md):
* push to the child's own review ref -> not S6 at all;
* verdict-artifact-only push onto the author's branch -> S6 ``no_action``
  (resolved by the doctor, with the evidence), never a person;
* anything else -> S6 ``escalate`` ONCE, with the commit count, the files
  and the three options in the question, so a person decides in one click.
"""

from __future__ import annotations

from hive.workers import doctor_head_match as hm
from hive.workers import doctor_scenarios as sc

DELIVERED = "1a2b3c4d" * 5
PUSHED = "9e8d7c6b" * 5
AUTHOR_BRANCH = "hv/widget-20261107"
REVIEW_REF = f"refs/heads/review/{AUTHOR_BRANCH}-01a1b69f-4cb2-7ac6-8809-ddeb34dc52c4"
VERDICT = "REVIEW_VERDICT_hv-widget-20261107.json"


def _child_result(*, remote_ref=REVIEW_REF, branch="review-verdict-ws", files=None, commits=None):
    result = {
        "branch": branch,
        "remote_ref": remote_ref,
        "remote_sha": PUSHED,
        "head_sha": PUSHED,
        "base_sha": DELIVERED,
        "remote_verified": True,
        "pushed": True,
        "commits": [PUSHED] if commits is None else commits,
        "files_changed": [VERDICT] if files is None else files,
    }
    if remote_ref is None:
        result.pop("remote_ref")
    return result


def _row():
    return {
        "id": "01a1b5c9-713b-7ab6-9536-f24c0e93d234",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "mnemos",
        "head_branch": AUTHOR_BRANCH,
        "base_branch": "master",
        "result": {"head_sha": DELIVERED, "commits": [DELIVERED], "remote_verified": True},
    }


def _child(result, cid="01a1b69f-4cb2-7ac6-8809-ddeb34dc52c4"):
    return {
        "id": cid,
        "kind": "review:build:zeroclaw",
        "status": "done",
        "head_branch": AUTHOR_BRANCH,
        "result": result,
    }


# ── the ref the push went to ────────────────────────────────────────────────
def test_head_match_reads_remote_ref_over_the_local_workspace_branch():
    assert hm.pushed_to_own_review_ref(_child_result(), AUTHOR_BRANCH)


def test_head_match_remote_ref_on_the_author_branch_is_not_own_ref():
    result = _child_result(remote_ref=f"refs/heads/{AUTHOR_BRANCH}", branch=f"review/{AUTHOR_BRANCH}-x")
    assert not hm.pushed_to_own_review_ref(result, AUTHOR_BRANCH)


def test_head_match_still_reads_branch_when_no_remote_ref_is_recorded():
    assert hm.pushed_to_own_review_ref(
        _child_result(remote_ref=None, branch=f"review/{AUTHOR_BRANCH}-x"), AUTHOR_BRANCH
    )
    assert not hm.pushed_to_own_review_ref(_child_result(remote_ref=None), AUTHOR_BRANCH)


def test_artifact_push_covers_tip_with_the_live_result_shape():
    assert hm.artifact_push_covers_tip(
        _child_result(),
        author_branch=AUTHOR_BRANCH,
        delivered_head=DELIVERED,
        reviewed_head=PUSHED,
        pushed_head=PUSHED,
    )


def test_s6_does_not_fire_for_a_push_to_the_childs_own_review_ref():
    assert sc.detect_review_overreach(_row(), [_child(_child_result())], {}, {}) is None


def test_scenarios_mirror_agrees_with_head_match():
    for result in (
        _child_result(),
        _child_result(remote_ref=f"refs/heads/{AUTHOR_BRANCH}"),
        _child_result(remote_ref=None, branch=f"review/{AUTHOR_BRANCH}-x"),
        _child_result(remote_ref=None),
        _child_result(remote_ref="refs/heads/review/other-branch-x"),
    ):
        assert sc._pushed_to_own_review_ref(result, AUTHOR_BRANCH) == hm.pushed_to_own_review_ref(
            result, AUTHOR_BRANCH
        ), result


# ── verdict-only onto the author's branch: resolved, with the evidence ─────
def test_verdict_only_push_on_the_author_branch_resolves_without_a_person():
    result = _child_result(remote_ref=f"refs/heads/{AUTHOR_BRANCH}", branch=AUTHOR_BRANCH)
    decision = sc.detect_review_overreach(_row(), [_child(result)], {}, {})
    assert decision is not None and decision.scenario == "S6"
    assert decision.action == "no_action"
    assert not decision.owner
    assert decision.evidence["push_class"] == "verdict_only"
    assert decision.evidence["files"] == [VERDICT]
    assert decision.evidence["pushed_head"] == PUSHED and decision.evidence["author_head"] == DELIVERED


def test_verdict_files_in_the_review_dir_are_verdict_only():
    files = [VERDICT, ".hive/review/review-verdict-01a1b69f.json"]
    result = _child_result(remote_ref=f"refs/heads/{AUTHOR_BRANCH}", files=files)
    decision = sc.detect_review_overreach(_row(), [_child(result)], {}, {})
    assert decision.action == "no_action"


# ── a code push: one escalation, decidable in one click ─────────────────────
def _code_result():
    return _child_result(
        remote_ref=f"refs/heads/{AUTHOR_BRANCH}",
        branch=AUTHOR_BRANCH,
        files=["tests/test_chain.py", VERDICT],
        commits=[PUSHED, "77" * 20],
    )


def test_code_push_escalates_to_the_review_protocol_owner():
    decision = sc.detect_review_overreach(_row(), [_child(_code_result())], {}, {})
    assert decision.scenario == "S6" and decision.action == "escalate"
    assert decision.owner == sc.OWNER_REVIEW_PROTOCOL
    assert decision.evidence["push_class"] == "code"
    assert decision.evidence["non_artifact_files"] == ["tests/test_chain.py"]
    assert decision.evidence["commit_count"] == 2


def test_code_push_question_carries_the_diff_stat_and_three_options():
    decision = sc.detect_review_overreach(_row(), [_child(_code_result())], {}, {})
    question = decision.evidence["question"]
    assert "2 commit(s)" in question and "tests/test_chain.py" in question
    assert [o["id"] for o in decision.evidence["options"]] == ["ratify", "revert", "superseded"]
    assert f"{AUTHOR_BRANCH}-s6-revert" in question
    assert DELIVERED[:7] in question


def test_an_unrecorded_file_list_fails_closed_as_a_code_push():
    result = _child_result(remote_ref=f"refs/heads/{AUTHOR_BRANCH}", files=[])
    decision = sc.detect_review_overreach(_row(), [_child(result)], {}, {})
    assert decision.action == "escalate"


def test_a_code_push_wins_over_a_verdict_only_sibling():
    verdict_only = _child(_child_result(remote_ref=f"refs/heads/{AUTHOR_BRANCH}"), cid="a" * 8)
    code = _child(_code_result(), cid="b" * 8)
    decision = sc.detect_review_overreach(_row(), [verdict_only, code], {}, {})
    assert decision.action == "escalate" and decision.evidence["child_id"] == "b" * 8


def test_escalation_happens_once():
    row = _row()
    decision = sc.detect_review_overreach(row, [_child(_code_result())], {}, {})
    sc.note_attempt(row, decision, now=1000.0)
    again = sc._with_history(sc.detect_review_overreach(row, [_child(_code_result())], {}, {}), row, 2000.0)
    assert again.skip_reason == "already escalated; awaiting the named owner"
