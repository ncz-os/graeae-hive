"""INBOX candidate 2: may the doctor adopt a head the review job advanced to?

Live 2026-11-05/06: nine rows read "approved, but the review job advanced the
branch: reviewed head X differs from delivered head Y; a human or the owner must
confirm the branch tip before merging". The verdict is an APPROVE of the child's
own push; the row is one fast-forward and one confirmation away from merge_ready,
but nothing states which confirmation is missing, so every row waits for a
person to re-derive it.

This is the proposal (no automatic adoption yet): a pure decision that names
whether such a row is adoptable, and if not, exactly which condition fails. All
of these must hold:

1. the approval names the advanced tip (the verdict's head IS the reviewed head);
2. the author branch tip IS the reviewed head;
3. the reviewed head is a DESCENDANT of the delivered head (a fast-forward);
4. the review job itself pushed the reviewed head;
5. the delta is test-only, or only the paths its own findings named.

Anything unproven is ``ask_human`` naming the unproven fact -- never an adopt.
"""

from __future__ import annotations

from hive.workers import doctor_advance

DELIVERED = "a" * 40
REVIEWED = "b" * 40
OTHER = "c" * 40


def _facts(**over) -> doctor_advance.AdvanceFacts:
    base = dict(
        delivered=DELIVERED,
        reviewed=REVIEWED,
        approval_head=REVIEWED,
        branch_tip=REVIEWED,
        pushed_head=REVIEWED,
        descendant=True,
        changed_files=("tests/test_x.py",),
        finding_paths=(),
    )
    base.update(over)
    return doctor_advance.AdvanceFacts(**base)


def _decide(**over) -> tuple[str, str]:
    return doctor_advance.decide(_facts(**over))


# ---- adoptable --------------------------------------------------------------


def test_a_test_only_advance_is_adoptable():
    action, reason = _decide()
    assert action == doctor_advance.ADOPT
    assert "test" in reason and REVIEWED[:12] in reason


def test_an_advance_inside_its_own_findings_is_adoptable():
    action, _reason = _decide(
        changed_files=("hive/cp/runner.py",), finding_paths=("hive/cp/runner.py",)
    )
    assert action == doctor_advance.ADOPT


def test_a_doc_and_test_delta_is_adoptable():
    action, _reason = _decide(changed_files=("tests/test_x.py", "docs/x.md"))
    assert action == doctor_advance.ADOPT


# ---- blocked, each naming its fact -----------------------------------------


def test_code_the_findings_never_named_is_not_adoptable():
    action, reason = _decide(changed_files=("hive/cp/runner.py",), finding_paths=("hive/cp/loop.py",))
    assert action == doctor_advance.ASK_HUMAN
    assert "outside its findings" in reason and "hive/cp/runner.py" in reason


def test_a_head_that_is_not_a_descendant_is_not_adoptable():
    action, reason = _decide(descendant=False)
    assert action == doctor_advance.ASK_HUMAN
    assert "descendant" in reason or "fast-forward" in reason


def test_an_unproven_descendant_is_not_adoptable():
    action, reason = _decide(descendant=None)
    assert action == doctor_advance.ASK_HUMAN
    assert "prove" in reason


def test_an_approval_that_does_not_name_the_tip_is_not_adoptable():
    action, reason = _decide(approval_head=OTHER)
    assert action == doctor_advance.ASK_HUMAN
    assert "approval" in reason


def test_a_branch_that_is_not_at_the_reviewed_head_is_not_adoptable():
    action, reason = _decide(branch_tip=OTHER)
    assert action == doctor_advance.ASK_HUMAN
    assert "branch" in reason


def test_a_child_that_did_not_push_the_reviewed_head_is_not_adoptable():
    action, reason = _decide(pushed_head=OTHER)
    assert action == doctor_advance.ASK_HUMAN
    assert "push" in reason


def test_an_unproven_delta_is_not_adoptable():
    action, reason = _decide(changed_files=None)
    assert action == doctor_advance.ASK_HUMAN
    assert "delta" in reason


def test_an_approval_of_the_delivered_head_is_not_an_advance():
    action, reason = _decide(approval_head=DELIVERED, branch_tip=DELIVERED, pushed_head=DELIVERED)
    assert action == doctor_advance.ASK_HUMAN
    assert "delivered head" in reason


# ---- reading the row -------------------------------------------------------


def test_facts_come_from_the_bus_evidence():
    row = {
        "id": "j1",
        "result": {
            "head_sha": DELIVERED,
            "review_evidence": {
                "verdict": "approve",
                "delivered_head": DELIVERED,
                "reviewed_head": REVIEWED,
                "approved_unmerged_tip": REVIEWED,
                "child_advanced_branch": True,
            },
        },
    }
    facts = doctor_advance.facts_from_row(row)
    assert facts is not None
    assert facts.delivered == DELIVERED
    assert facts.reviewed == REVIEWED
    assert facts.approval_head == REVIEWED
    # facts the row cannot prove stay unproven, never guessed
    assert facts.descendant is None
    assert facts.changed_files is None
    assert facts.branch_tip == ""
    assert facts.pushed_head == ""


def test_a_row_that_did_not_advance_has_no_advance_facts():
    row = {
        "id": "j1",
        "result": {
            "head_sha": DELIVERED,
            "review_evidence": {"verdict": "approve", "delivered_head": DELIVERED, "reviewed_head": DELIVERED},
        },
    }
    assert doctor_advance.facts_from_row(row) is None


def test_a_row_without_evidence_has_none():
    assert doctor_advance.facts_from_row({"id": "j1", "result": {"head_sha": DELIVERED}}) is None


# ---- the doctor's own next-step -------------------------------------------


def test_doctor_next_names_the_missing_advance_fact():
    from hive.workers import doctor_closure

    row = {
        "id": "j1",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "mnemos",
        "head_branch": "hv/x",
        "result": {
            "head_sha": DELIVERED,
            "review_evidence": {
                "verdict": "approve",
                "delivered_head": DELIVERED,
                "reviewed_head": REVIEWED,
                "approved_unmerged_tip": REVIEWED,
                "child_advanced_branch": True,
            },
        },
    }
    nxt = doctor_closure.doctor_next_for(row)
    assert nxt is not None
    assert nxt["reason"] == "review_advanced_branch"
    assert nxt["owner"] == "operator"
    # the FIRST fact the row cannot prove is the one named
    assert "author branch is not at the reviewed head" in nxt["action"]
    # once the branch and the push are known, the unproven descendant is named
    partial = doctor_closure.doctor_next_for(
        row, {"advance_branch_tip": REVIEWED, "advance_pushed_head": REVIEWED}
    )
    assert "could not prove" in partial["action"] and "descend" in partial["action"]


def test_doctor_next_with_a_proven_advance_says_adoptable():
    from hive.workers import doctor_closure

    row = {
        "id": "j2",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "mnemos",
        "head_branch": "hv/x",
        "result": {
            "head_sha": DELIVERED,
            "review_evidence": {
                "verdict": "approve",
                "delivered_head": DELIVERED,
                "reviewed_head": REVIEWED,
                "approved_unmerged_tip": REVIEWED,
                "child_advanced_branch": True,
            },
        },
    }
    nxt = doctor_closure.doctor_next_for(
        row,
        {
            "advance_branch_tip": REVIEWED,
            "advance_pushed_head": REVIEWED,
            "advance_descendant": True,
            "advance_changed_files": ["tests/test_x.py"],
        },
    )
    assert nxt["reason"] == "review_advanced_branch"
    assert "advanced the branch" in nxt["action"] and "test" in nxt["action"]
