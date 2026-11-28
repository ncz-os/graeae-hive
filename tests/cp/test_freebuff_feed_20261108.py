"""Freebuff reviews fill the queue only when authoring is exhausted (operator 2026-11-08 18:10Z)."""

from __future__ import annotations

from hive.cp import freebuff_feed as feed


def _row(i: int, **over):
    row = {
        "id": f"j{i}",
        "state": "awaiting_review",
        "repo": "graeae-hive",
        "head_branch": f"hv/b{i}",
        "base_branch": "deploy/integrate-20261017",
        "claimed_model": "qwen38",
        "updated_at": float(i),
    }
    row.update(over)
    return row


def test_empty_freebuff_queue_is_filled_up_to_its_open_slots():
    out = feed.plan([_row(i) for i in (3, 1, 2)], queue_depth=0, open_slots=3)
    assert [f.parent_job_id for f in out.feeds] == ["j1", "j2", "j3"]
    assert out.counts()["freebuff_reviews_fed"] == 3
    assert out.counts()["awaiting_review_after"] == 0
    assert out.counts()["freebuff_idle_with_review_backlog"] is True


def test_oldest_orders_entered_at_and_job_id():
    rows = [{"job_id": "b", "entered_at": 1}, {"job_id": "c", "entered_at": 2},
            {"job_id": "a", "entered_at": 1}]
    assert [row["job_id"] for row in sorted(rows, key=feed._oldest)] == ["a", "b", "c"]


def test_authoring_first_pauses_new_reviews():
    out = feed.plan([_row(1)], queue_depth=0, open_slots=4, authoring_pending=2)
    assert out.feeds == ()
    assert out.reason == "authoring_first"


def test_owner_lane_self_authored_busy_and_base_head_rows_are_never_fed():
    rows = [
        _row(1, repo="riskyeats"),
        _row(2, repo="/srv/etlantis.git"),
        _row(3, claimed_model="freebuff"),
        _row(4),
        _row(5, base_branch="hv/b5"),
        _row(6, state="waiting"),
    ]
    out = feed.plan(rows, queue_depth=0, open_slots=10, busy_parents={"j4"})
    assert out.feeds == ()
    assert out.counts()["freebuff_idle_with_review_backlog"] is True


def test_it_tops_up_the_difference_and_never_more_than_the_queue_needs():
    out = feed.plan([_row(i) for i in range(1, 8)], queue_depth=2, open_slots=5)
    assert [f.parent_job_id for f in out.feeds] == ["j1", "j2", "j3"]
    assert out.counts()["freebuff_reviews_fed"] == 3


def test_a_generator_of_busy_parents_is_not_consumed_by_the_first_row():
    rows = [_row(1), _row(2)]
    out = feed.plan(rows, queue_depth=0, open_slots=2, busy_parents=(j for j in ("j1",)))
    assert [f.parent_job_id for f in out.feeds] == ["j2"]
