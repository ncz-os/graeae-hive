"""Cancelled review children are queue churn: they never count toward the row caps (live 2026-11-15, row 01a1cc71)."""

from hive.bus.domain import review_dispatch as rd

HEAD = "a" * 40


def _kid(i, status="done"):
    return {
        "id": f"k{i}",
        "kind": "review:build:zeroclaw",
        "status": status,
        "description": f"READ-ONLY review at HEAD {HEAD} against base main",
        "result": {},
    }


def test_cancelled_children_do_not_fill_the_row_cap(monkeypatch):
    monkeypatch.setattr(rd, "MAX_REVIEWS_PER_ROW", 96)
    kids = [_kid(i, status="cancelled") for i in range(89)] + [_kid(100 + i) for i in range(6)]
    assert len(kids) == 95
    assert rd.review_cap_reached(kids + [_kid(200)], HEAD) == ""  # 96 children, 7 real: still room


def test_real_reviews_still_reach_the_row_cap(monkeypatch):
    monkeypatch.setattr(rd, "MAX_REVIEWS_PER_ROW", 8)
    monkeypatch.setattr(rd, "MAX_REVIEWS_PER_HEAD", 99)
    kids = [_kid(i, status="cancelled") for i in range(50)] + [_kid(100 + i) for i in range(8)]
    assert rd.review_cap_reached(kids, HEAD) == "row"
    assert rd.review_cap_reached(kids[:-1], HEAD) == ""
