"""Candidate 2's adopt decision must fail CLOSED on its two head-comparison guards.

`hive.workers.doctor_advance.decide` adopts a head the review job advanced to only
when all five conditions hold; anything unproven is ``ask_human``. Two early
guards protect the comparison itself, and neither was exercised behaviourally
(the dedicated test_doctor_advance_20261106.py always uses two DIFFERENT non-empty
heads, and test_review_handover_no_error_20261107.py only asserts the empty-delta
guard's source is present):

* line 81-82: a row whose evidence names no delivered or no reviewed head cannot
  be compared at all -> ask_human "the evidence names no delivered and reviewed
  head to compare";
* line 83-84: a "reviewed" head that IS the delivered head (full or 7+ char
  abbreviation, review_verdict.same_sha) is not an advance -> ask_human "the
  approval already covers the delivered head".

If either guard ever flipped to ADOPT (or were dropped), a malformed evidence row
or a non-advance could be adopted on the strength of the review's own approve --
weakening the self-review gate the brief forbids touching. These tests pin both
guards behaviourally; a control proves a genuine test-only advance still adopts.
"""

from __future__ import annotations

from hive.workers import doctor_advance

DELIVERED = "a" * 40
REVIEWED = "b" * 40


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


# ---- guard 1: no head to compare -------------------------------------------


def test_an_empty_delivered_head_asks_human():
    action, reason = doctor_advance.decide(_facts(delivered=""))
    assert action == doctor_advance.ASK_HUMAN
    assert "names no delivered and reviewed head" in reason


def test_an_empty_reviewed_head_asks_human():
    action, reason = doctor_advance.decide(_facts(reviewed=""))
    assert action == doctor_advance.ASK_HUMAN
    assert "names no delivered and reviewed head" in reason


def test_both_heads_empty_asks_human():
    action, reason = doctor_advance.decide(_facts(delivered="", reviewed=""))
    assert action == doctor_advance.ASK_HUMAN
    assert "names no delivered and reviewed head" in reason


# ---- guard 2: the "advance" is the delivered head itself -------------------


def test_reviewed_equal_to_delivered_is_not_an_advance():
    action, reason = doctor_advance.decide(
        _facts(reviewed=DELIVERED, approval_head=DELIVERED, branch_tip=DELIVERED, pushed_head=DELIVERED)
    )
    assert action == doctor_advance.ASK_HUMAN
    assert "already covers the delivered head" in reason


def test_reviewed_abbreviated_equal_to_delivered_is_not_an_advance():
    # same_sha counts a 7+ char abbreviation: a reviewed tip that abbreviates the
    # delivered head is still the same commit, not an advance.
    action, reason = doctor_advance.decide(
        _facts(reviewed=DELIVERED[:12], approval_head=DELIVERED[:12], branch_tip=DELIVERED, pushed_head=DELIVERED)
    )
    assert action == doctor_advance.ASK_HUMAN
    assert "already covers the delivered head" in reason


# ---- control: the guards do not over-block a real advance ------------------


def test_a_genuine_test_only_advance_still_adopts():
    action, reason = doctor_advance.decide(_facts())
    assert action == doctor_advance.ADOPT
    assert "test" in reason and REVIEWED[:12] in reason
