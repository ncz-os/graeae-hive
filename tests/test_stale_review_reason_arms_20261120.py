"""The dispatch-level terminal arms of ``review_dispatch.stale_review_reason``.

``hive.review_verdict`` (the reader helpers) is pinned by
``tests/test_review_verdict_reader_20261108.py`` and the advisory / judged-head /
family arms of ``stale_review_reason`` are pinned by the ``tests/cp`` suites. But
the function's two *terminal* arms and its no-delivered-head guard were only ever
exercised through the helpers, never asserted at the dispatch boundary:

* evidence present, a delivered head known, yet ``reviewed_heads()`` empty ->
  exactly ``"review evidence does not name the delivered head"``. This is the arm
  that turns a head-less review record into a re-review request (live rows
  01a1f620-f752 and siblings read it); the worker writer fix
  ``hv/ltd-review-evidence-head-20261108`` records a head when the payload names
  one and *deliberately records none* when it cannot prove a commit, so this arm
  is the fail-closed half of that contract and must keep firing.
* a named but older head -> ``"evidence is for an older head (...)"``, NOT the
  unnamed-head reason (the two terminal arms must stay distinct).
* evidence present but no delivered head to compare -> ``None`` (nothing is
  provably stale): the ``if not delivered: return None`` guard.

These pins are mutation-proven: returning ``None`` from the unnamed arm, disabling
the no-delivered guard, or collapsing the older-head branch each breaks a test.
"""

from __future__ import annotations

from hive.bus.domain import review_dispatch as rd

DELIVERED = "4cf66c10a1b2c3d4e5f60718293a4b5c6d7e8f90"
OLDER = "1111111122222222333333334444444455555555"
JUDGED = "9999999988888888777777776666666655555555"

UNNAMED = "review evidence does not name the delivered head"


def _headless_evidence() -> dict:
    # A review record that carries reviewer + verdict but names no commit: the
    # writer's fail-closed shape when the payload cannot prove a head.
    return {
        "head_sha": DELIVERED,
        "review_evidence": {
            "verdict": "approve",
            "reviewers": [{"model": "cerberus-reviewer", "verdict": "approve"}],
        },
    }


def test_unnamed_evidence_asks_for_a_named_re_review():
    assert rd.stale_review_reason(_headless_evidence()) == UNNAMED


def test_the_unnamed_arm_judges_at_the_judged_head():
    # judged_head drives the delivered head the arm compares against; a head-less
    # record is unnamed at any judged head.
    assert rd.stale_review_reason(_headless_evidence(), judged_head=JUDGED) == UNNAMED


def test_an_older_named_head_reads_older_head_not_unnamed():
    result = {
        "head_sha": DELIVERED,
        "review_evidence": {"reviewed_head": OLDER, "verdict": "approve"},
    }
    reason = rd.stale_review_reason(result)
    assert reason is not None
    assert "older head" in reason
    assert UNNAMED not in reason


def test_no_delivered_head_is_not_provably_stale():
    # Evidence names a head, but the row carries no delivered head and no judged
    # head is supplied: there is nothing to compare, so nothing is provably stale.
    result = {"review_evidence": {"reviewed_head": OLDER, "verdict": "approve"}}
    assert rd.stale_review_reason(result) is None


def test_a_non_dict_result_is_not_stale():
    assert rd.stale_review_reason("not a result") is None
    assert rd.stale_review_reason(None) is None


def test_no_evidence_is_not_stale():
    assert rd.stale_review_reason({"head_sha": DELIVERED}) is None
