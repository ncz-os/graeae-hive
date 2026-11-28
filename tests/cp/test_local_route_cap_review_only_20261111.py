"""Verify jobs never count against a local reviewer engine's cap (2026-11-11).

``HIVE_LOCAL_ROUTE_CAPS=cerberus-reviewer=8`` counted review AND verify jobs pinned to the route. Verify jobs are
pinned there only to keep them off the coder pool and run the test suite, not the reviewer model, so long verifies
filled the cap while the engine idled at 0/8 and every review went to a hosted API.
"""

from __future__ import annotations

from hive.cp import gpu_slots

CAPS = {"cerberus-reviewer": 8}


def test_a_review_pinned_to_the_route_is_capped():
    assert gpu_slots.capped_local_route(["cerberus-reviewer"], "review:build:zeroclaw", CAPS) == "cerberus-reviewer"


def test_a_verify_pinned_to_the_route_is_not_capped():
    assert gpu_slots.capped_local_route(["cerberus-reviewer"], "verify:build:zeroclaw", CAPS) is None


def test_the_count_sql_counts_reviews_only():
    sql = gpu_slots.local_route_count_sql().lower()
    assert "like 'review%'" in sql
    assert "verify" not in sql
