"""Every review brief carries the strict review standard (operator 2026-11-09: no rubber-stamp approvals)."""

import inspect

from hive.bus.domain import review_dispatch
from hive.core import doctor_core
from hive.review_rubric import REVIEW_STANDARD
from hive.workers import doctor


def test_the_standard_demands_evidence_for_an_approve():
    assert "evidence" in REVIEW_STANDARD
    assert "never approve what you did not inspect" in REVIEW_STANDARD


def test_every_review_brief_builder_appends_the_standard():
    assert inspect.getsource(review_dispatch).count("REVIEW_STANDARD") >= 2  # import + use
    # review-brief builders after the 7c-i move: submit_review_followup and
    # review_queue_submit both live in hive.core.doctor_core (the doctor side
    # is a call-time wrapper) -- each must append the standard, pinned per
    # module so a builder that forgets it trips the count
    assert inspect.getsource(doctor).count("+ REVIEW_STANDARD") == 0
    assert inspect.getsource(doctor_core).count("+ REVIEW_STANDARD") == 2
