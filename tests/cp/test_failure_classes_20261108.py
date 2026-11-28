"""Closed failures get a class and a bounded remedy (operator 2026-11-08 17:15Z)."""

from __future__ import annotations

import pytest

from hive.cp import failure_classes as fc


def _job(kind="review:build:zeroclaw", status="cancelled", **result):
    return {"id": "j1", "kind": kind, "status": status, "parent_job_id": "p1", "result": result}


@pytest.mark.parametrize(
    ("job", "cls"),
    [
        (_job(error="unhandled: FileExistsError(17, 'File exists')"), fc.FILE_EXISTS),
        (_job(**{"error": "reviewer_family_matches_author: deepseek-flash is deepseek"}), fc.FAMILY_MATCHES_AUTHOR),
        (_job(error="no real provider is configured for reviewer model 'stepfun-3.5'"), fc.UNROUTABLE_REVIEWER),
        (_job(**{"failure_reason": "provider_rate_limited"}), fc.REVIEWER_COOLDOWN),
        (_job(error="session cancel not confirmed after 2 attempts"), fc.SESSION_CANCEL_UNCONFIRMED),
        (_job(kind="build:zeroclaw", error="no commits on top of base abcdef"), fc.NO_COMMITS_AUTHOR),
        (_job(kind="build:zeroclaw", description="READ-ONLY review. Do not modify."), fc.READONLY_REVIEW_AS_BUILD),
        (_job(**{"failure_reason": "ai_attribution_trailer"}), fc.ATTRIBUTION_TRAILER),
        (_job(), fc.NO_REASON),
        (_job(**{"failure_reason": "weird"}), fc.OTHER),
    ],
)
def test_each_failure_class(job, cls):
    assert fc.classify(job) == cls


def test_a_review_failure_resubmits_only_while_the_parent_is_unresolved():
    failure = fc.failure_of(_job(error="no real provider is configured"))
    assert fc.remedy(failure, parent_unresolved=True).action == "resubmit_review"
    assert fc.remedy(failure, parent_unresolved=False).action == "leave"


def test_the_budget_and_lane_b_are_hard_guards():
    failure = fc.failure_of(_job(error="unhandled: FileExistsError(17)"))
    assert fc.remedy(failure, attempts=fc.MAX_ATTEMPTS).action == "needs_human"
    lane_b = fc.failure_of({**failure.__dict__, "lane_b_excluded": True, "result": {"error": "FileExistsError(17)"}})
    assert fc.remedy(lane_b, parent_unresolved=True).action == "leave"
