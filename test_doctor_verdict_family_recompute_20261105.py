"""The doctor recomputes reviewer families; it never trusts a stored reason.

Brief item 1 (doctor-watch): rows were held with "reviewer_family_unknown"
because the family table did not know a model at the time, and a stored
`doctor_reason` would keep them held for ever. On the current tree the doctor
derives the family at READ time -- `is_strong_reviewer` and `doctor_closure`
both call `review_queue.family_of`, which reads the current table -- so the
same row counts once the table learns the model. These tests pin that: the
decision follows the CURRENT table, not any earlier verdict.
"""

from __future__ import annotations

from hive import review_queue
from hive.workers import doctor_closure
from hive.workers import doctor_remediation as dr

UNKNOWN = "some-new-model-9000"


def test_an_unknown_reviewer_family_is_not_strong(monkeypatch):
    monkeypatch.setattr(review_queue, "family_of", lambda name: "")
    assert dr.is_strong_reviewer(UNKNOWN) is False


def test_the_same_reviewer_is_strong_once_the_table_knows_it(monkeypatch):
    """The table learning the model changes the answer: nothing was memoised."""
    monkeypatch.setattr(review_queue, "family_of", lambda name: "deepseek" if name == UNKNOWN else "")
    assert dr.is_strong_reviewer(UNKNOWN) is True


def test_the_closure_reads_the_family_through_the_live_table(monkeypatch):
    monkeypatch.setattr(review_queue, "family_of", lambda name: "")
    assert doctor_closure._family(UNKNOWN) == ""
    monkeypatch.setattr(review_queue, "family_of", lambda name: "meta" if name == UNKNOWN else "")
    assert doctor_closure._family(UNKNOWN) == "meta"


def test_an_author_with_an_unknown_family_is_recomputed_not_remembered():
    """`read_review` derives the author's family on every call (source pin)."""
    import inspect

    source = inspect.getsource(dr.read_review)
    assert "review_queue.family_of(author)" in source, "the author family must be read live"
    assert "unverified_reason" not in source, "a stored verdict reason must not decide"
