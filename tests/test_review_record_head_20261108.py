"""The review record names the head, in both places a consumer may look.

Cycle 296 found the delivery record had no head: `hive_reviews[stage=delivery]` carried
stage/model/verdict/source, and `result["reviewer"]` the same four fields. Cycle 297 fixed
the **writer** of `review_evidence.reviewed_head` on the worker line, and
`hive.review_verdict.reviewed_heads()` reads that field first — but the canonical record
`review_record.apply()` derives still dropped it, so:

* a consumer that reads only `result["reviewer"].head` (the second place
  `reviewed_heads()` looks) saw nothing;
* the dashboard's delivery entry showed an approval with no head beside it.

These tests pin both: the head is copied when the evidence names a commit, and nothing is
invented when it does not.
"""

from __future__ import annotations

from hive import review_record as rr

HEAD = "4cf66c10a1b2c3d4e5f60718293a4b5c6d7e8f90"


def _evidence(head=None):
    evidence = {
        "reviewers": [{"model": "cerberus-reviewer", "verdict": "approve"}],
        "first": {"model": "cerberus-reviewer", "verdict": "approve"},
    }
    if head is not None:
        evidence["reviewed_head"] = head
    return evidence


def _apply(head=None, **extra):
    result = {"review_evidence": _evidence(head)}
    result.update(extra)
    rr.apply(result, hive_reviews=True)
    return result


def test_the_canonical_reviewer_names_the_head():
    result = _apply(HEAD)
    assert result["reviewer"]["head"] == HEAD


def test_the_delivery_entry_names_the_head():
    result = _apply(HEAD)
    entries = [e for e in result["hive_reviews"] if e.get("stage") == "delivery"]
    assert entries and entries[0]["head_sha"] == HEAD


def test_no_head_is_recorded_when_the_evidence_names_none():
    result = _apply()
    assert "head" not in result["reviewer"]
    entries = [e for e in result["hive_reviews"] if e.get("stage") == "delivery"]
    assert entries and "head_sha" not in entries[0]


def test_a_non_commit_value_is_not_recorded():
    for bad in ("", "  ", "not-a-sha", "zzzzzzzz", 42):
        result = _apply(bad)
        assert "head" not in result["reviewer"], bad
        entries = [e for e in result["hive_reviews"] if e.get("stage") == "delivery"]
        assert entries and "head_sha" not in entries[0], bad


def test_the_existing_fields_are_unchanged():
    result = _apply(HEAD)
    reviewer = result["reviewer"]
    assert reviewer["model"] == "cerberus-reviewer"
    assert reviewer["models"] == ["cerberus-reviewer"]
    assert reviewer["verdict"] == "approve"
    assert reviewer["source"] == rr.SOURCE_VERDICT


def test_the_reader_finds_the_head_in_both_places():
    """The contract cycle 297 relied on: reviewed_heads() sees what apply() wrote."""
    from hive import review_verdict as rv

    result = _apply(HEAD, head_sha=HEAD)
    assert rv.reviewed_heads(result) == [HEAD]
    assert rv.evidence_covers_head({}, result) is True
