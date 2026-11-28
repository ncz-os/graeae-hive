"""Whether an approval covers the delivered commit — the reader side of the contract.

`hive.review_verdict` is what both the bus (`review_dispatch.stale_review_reason`) and the
doctor use to decide whether a review's evidence names the head a row delivered. Until
2026-11-07 only the writer side existed in tests: the worker's `review_evidence` recorded
reviewer, family and verdict but **no head**, so `reviewed_heads()` had nothing to compare
and 37 rows read "re-review: review evidence does not name the delivered head" while three
finished deliveries fell to `disposition: unknown`. The worker now records
`review_evidence.reviewed_head` (`hv/ltd-review-evidence-head-20261108`); these tests pin
the reader that consumes it, and the shorthands it accepts.
"""

from __future__ import annotations

from hive import review_verdict as rv

HEAD = "4cf66c10a1b2c3d4e5f60718293a4b5c6d7e8f90"


def test_the_evidence_head_is_read_first():
    result = {"review_evidence": {"reviewed_head": HEAD}}
    assert rv.reviewed_heads(result) == [HEAD]


def test_every_documented_key_is_read():
    result = {
        "review_evidence": {
            "reviewed_head": HEAD,
            "head_sha": "  0123456789abcdef0123456789abcdef01234567  ",
            "head": "abcdef0123456789abcdef0123456789abcdef01",
            "verdict": {"head": "1111111"},
        },
        "reviewer": {"head": "2222222", "reviewed_head": "3333333"},
    }
    heads = rv.reviewed_heads(result)
    assert HEAD in heads
    assert "0123456789abcdef0123456789abcdef01234567" in heads   # stripped
    assert "1111111" in heads and "2222222" in heads and "3333333" in heads


def test_a_non_dict_result_carries_no_heads():
    assert rv.reviewed_heads(None) == []
    assert rv.reviewed_heads("not a result") == []


def test_an_abbreviated_head_still_matches():
    result = {"head_sha": HEAD, "review_evidence": {"reviewed_head": HEAD[:7]}}
    assert rv.evidence_covers_head({}, result) is True


def test_a_different_head_does_not_cover():
    other = "0123456789abcdef0123456789abcdef01234567"
    result = {"head_sha": HEAD, "review_evidence": {"reviewed_head": other}}
    assert rv.evidence_covers_head({}, result) is False


def test_no_evidence_head_does_not_cover_a_delivered_one():
    """The live shape: an approving review with no head beside a delivered head."""
    result = {"head_sha": HEAD, "review_evidence": {"reviewers": [{"model": "m", "verdict": "approve"}]}}
    assert rv.reviewed_heads(result) == []
    assert rv.evidence_covers_head({}, result) is False


def test_a_six_character_prefix_is_not_a_match():
    result = {"head_sha": HEAD, "review_evidence": {"reviewed_head": HEAD[:6]}}
    assert rv.evidence_covers_head({}, result) is False


def test_head_matches_still_covers_a_row_with_no_delivered_head():
    result = {"review_evidence": {"head_matches": True}}
    assert rv.evidence_covers_head({}, result) is True
