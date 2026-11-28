"""Age is a fabric-allocator priority input (operator 2026-11-08 20:25Z).

"Age is a priority input for the fabric allocator: rows older than 24 h outrank
new work in review, verify and merge."

The allocator's demand side is pure: given the waiting rows of one operation
class, :func:`hive.cp.fabric_alloc.order_demand` ranks them so a row older than
24 h is served before any newer row (oldest first among the old), and the rest
stay FIFO. Only the named classes (review, verify, merge) rank by age; the
operator named exactly those three.

An unknown age must not jump the queue. That covers not just a missing
``created_at`` but every value ``float`` accepts that is not a time: an
unparseable string, NaN, infinities, a bool, a negative number and a
far-future timestamp all demote the row to the new bucket, where it keeps its
arrival order among the other new rows.
"""

from __future__ import annotations

from hive.cp import fabric_alloc

NOW = 1_794_100_000.0
H = 3600.0


def _row(row_id, age_s, capability="review"):
    return {"id": row_id, "capability": capability, "created_at": NOW - age_s}


def test_a_day_old_row_outranks_new_work():
    rows = [_row("new", 1 * H), _row("old", 25 * H)]
    for capability in ("review", "verify", "merge"):
        out = fabric_alloc.order_demand(rows, now=NOW, capability=capability)
        assert [r["id"] for r in out] == ["old", "new"], capability


def test_old_rows_serve_oldest_first():
    rows = [_row("older", 48 * H), _row("old", 25 * H), _row("new", 2 * H)]
    out = fabric_alloc.order_demand(rows, now=NOW, capability="review")
    assert [r["id"] for r in out] == ["older", "old", "new"]


def test_the_newer_rows_stay_fifo_after_the_old_ones():
    # n2 arrived before n1 (2 h vs 1 h ago): FIFO keeps that order after the old row
    rows = [_row("n2", 2 * H), _row("old", 30 * H), _row("n1", 1 * H)]
    out = fabric_alloc.order_demand(rows, now=NOW, capability="verify")
    assert [r["id"] for r in out] == ["old", "n2", "n1"]


def test_exactly_a_day_old_is_not_old():
    rows = [_row("boundary", 24 * H), _row("older", 24 * H + 1)]
    out = fabric_alloc.order_demand(rows, now=NOW, capability="merge")
    assert [r["id"] for r in out] == ["older", "boundary"]


def test_other_capabilities_keep_arrival_order():
    rows = [_row("n1", 1 * H, capability="author"), _row("old", 30 * H, capability="author")]
    out = fabric_alloc.order_demand(rows, now=NOW, capability="author")
    assert [r["id"] for r in out] == ["n1", "old"]


def test_an_unknown_age_counts_as_new():
    rows = [{"id": "undated"}, _row("old", 30 * H)]
    out = fabric_alloc.order_demand(rows, now=NOW, capability="review")
    assert [r["id"] for r in out] == ["old", "undated"]


def test_an_unparseable_age_counts_as_new():
    rows = [{"id": "bogus", "created_at": "not-a-time"}, _row("old", 30 * H)]
    out = fabric_alloc.order_demand(rows, now=NOW, capability="review")
    assert [r["id"] for r in out] == ["old", "bogus"]


def test_parseable_garbage_also_counts_as_new():
    # float() accepts these without raising, but they are not times:
    # NaN/inf are not finite, a bool is True, and -1 lands in 1970 (decades old).
    # Negative scientific-strings ("-1e12", "-1000000000") are string negatives:
    # they are not float instances, so the parse-stage sign check rejects them
    # explicitly rather than relying on the downstream comparison.
    for garbage in ("nan", "inf", "-inf", True, -1, 10**400, "-1e12", "-1000000000"):
        rows = [
            {"id": "bogus", "created_at": garbage},
            _row("old", 30 * H),
        ]
        out = fabric_alloc.order_demand(rows, now=NOW, capability="verify")
        assert [r["id"] for r in out] == ["old", "bogus"], repr(garbage)


def test_negative_scientific_string_counts_as_unknown():
    # A negative scientific-string is not an int or float, so only the explicit
    # string-sign guard (not the < 0.0 comparison) catches it at parse time.
    for garbage in ("-1e12", "-5e-3", "  -999  "):
        rows = [
            {"id": "bogus", "created_at": garbage},
            _row("old", 30 * H),
        ]
        out = fabric_alloc.order_demand(rows, now=NOW, capability="merge")
        assert [r["id"] for r in out] == ["old", "bogus"], repr(garbage)


def test_a_far_future_timestamp_counts_as_new():
    # 48 h ahead of now is garbage, not a valid row age.
    rows = [{"id": "future", "created_at": NOW + 48 * H}, _row("old", 30 * H)]
    out = fabric_alloc.order_demand(rows, now=NOW, capability="merge")
    assert [r["id"] for r in out] == ["old", "future"]


def test_unknown_ages_keep_arrival_order_among_the_new():
    # Three unknown rows (missing, unparseable, NaN) interleave with one valid
    # new row. They must all sit in the new bucket behind the old row and keep
    # pure arrival order -- no key-driven reorder among the new rows.
    rows = [
        {"id": "u1"},
        {"id": "new", "created_at": NOW - 1 * H},
        {"id": "u2", "created_at": "not-a-time"},
        _row("old", 30 * H),
        {"id": "u3", "created_at": "nan"},
    ]
    out = fabric_alloc.order_demand(rows, now=NOW, capability="review")
    assert [r["id"] for r in out] == ["old", "u1", "new", "u2", "u3"]
