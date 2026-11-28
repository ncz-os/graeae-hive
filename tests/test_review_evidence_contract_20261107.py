"""Characterisation: `hive.review_queue.has_structured_verdict` (FB926).

The review child refuses a payload unless it carries at least one
`reviewers[].model` entry; when a head is asserted and the payload names a
DIFFERENT one, the review is of the wrong commit and is also refused.
"""

from __future__ import annotations

from hive.review_queue import has_structured_verdict

HEAD = "4853d3ae7e090cac03dfbfd90d5b4f896380afff"


def test_a_named_reviewer_and_matching_head_pass():
    good = {
        "verdict": "approve",
        "reason": "verified",
        "head_sha": HEAD,
        "reviewers": [{"model": "deepseek", "verdict": "approve"}],
    }
    assert has_structured_verdict(good, head_sha=HEAD) is True


def test_a_missing_reviewer_model_is_refused():
    # The child records no_named_reviewer for a reviewer entry without a model.
    no_model = {
        "verdict": "approve",
        "reason": "verified",
        "head_sha": HEAD,
        "reviewers": [{"verdict": "approve"}],
    }
    assert has_structured_verdict(no_model, head_sha=HEAD) is False


def test_naming_a_different_head_is_refused():
    # A review of the wrong commit is not a verdict for this head.
    wrong_head = {
        "verdict": "approve",
        "reason": "verified",
        "head_sha": "deadbeef" * 5,
        "reviewers": [{"model": "deepseek", "verdict": "approve"}],
    }
    assert has_structured_verdict(wrong_head, head_sha=HEAD) is False
