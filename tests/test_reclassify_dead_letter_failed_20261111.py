"""The dead-letter re-tag reaches the bus (2026-11-11).

``live_registry.mark_dead_letter_needs_review`` reclassifies a dead-letter row to ``failed`` (never re-run, never
purged). The bus allowed only needs-review/cancelled/queued/done as targets, so every live call answered 422. The
bus now takes ``failed`` from a dead-letter row only; any other row asked to become ``failed`` is a conflict.
"""

from __future__ import annotations

from hive.bus.routers import admin
from hive.cp import live_registry


def test_failed_is_an_allowed_reclassify_target():
    assert "failed" in admin.RECLASSIFY_ALLOWED_TARGETS


def test_only_a_dead_letter_row_may_become_failed():
    assert {"dead-letter"} == admin.RECLASSIFY_FAILED_FROM


def test_the_dlq_re_tag_status_is_an_allowed_target():
    assert live_registry.DLQ_NEEDS_REVIEW_STATUS in admin.RECLASSIFY_ALLOWED_TARGETS
