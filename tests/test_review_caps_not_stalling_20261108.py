"""Review caps must not strand rows (operator 2026-11-08).

Live: 15 of 40 rows awaiting review were refused ``review_exists`` because three CANCELLED review children
(queue churn on an overloaded route) hit MAX_DEAD_REVIEW_RETRIES = 3, so no review was ever attempted.
"""

from hive.bus.domain import review_dispatch as rd


def _child(status, head="abcdef1"):
    return {"kind": "review:build:zeroclaw", "status": status, "description": f"review at HEAD {head}"}


def test_cancelled_reviews_never_count_as_dead_for_the_cap():
    kids = [_child("cancelled")] * 5 + [_child("failed")]
    assert len(rd.dead_reviews_for_head(kids, "abcdef1")) == 1


def test_failed_reviews_still_count():
    kids = [_child("failed"), _child("dead-letter"), _child("needs-review")]
    assert len(rd.dead_reviews_for_head(kids, "abcdef1")) == 3


def test_caps_are_generous_and_tunable(monkeypatch):
    assert rd.MAX_DEAD_REVIEW_RETRIES >= 12
    assert rd.MAX_REVIEWS_PER_ROW >= 24
    monkeypatch.setenv("HIVE_REVIEW_MAX_DEAD_RETRIES", "5")
    assert rd._env_int("HIVE_REVIEW_MAX_DEAD_RETRIES", 12) == 5
    monkeypatch.setenv("HIVE_REVIEW_MAX_DEAD_RETRIES", "junk")
    assert rd._env_int("HIVE_REVIEW_MAX_DEAD_RETRIES", 12) == 12


def test_review_head_budget_is_off_by_default_so_no_human_is_needed():
    from hive.cp import review_timers as rt

    cfg = rt.Config()
    assert cfg.head_attempts == 0 and cfg.refused_max_s == 0
    assert rt.config_from_env({}).head_attempts == 0 if hasattr(rt, "config_from_env") else True
