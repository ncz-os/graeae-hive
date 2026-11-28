"""Queue priorities of the jobs the fleet makes for itself (operator 2026-11-07).

"Reviews have to be prioritized before new work." ``POST /v1/jobs/next`` hands
a worker the eligible queued job with the highest ``priority`` first, then the
oldest (``queued_candidates``: ``ORDER BY priority DESC, started_at ASC``; the
scheduler's role-aware sort keeps priority as its first key). So the order of
work is set here, and only here:

* a **review** child (``review:*``) is :data:`REVIEW_JOB_PRIORITY`, strictly
  above everything else the fleet queues;
* a **verification** child (``verify:*``) is :data:`VERIFICATION_JOB_PRIORITY`,
  below a review and above every build;
* new work (builds, fixes) is submitted at ``0`` by default and by hand up to
  :data:`MAX_NEW_WORK_PRIORITY` in practice.

The review priority is a floor, never a ceiling: a review of a row submitted
with a higher priority keeps the row's (:func:`review_priority`). A
verification is always :data:`VERIFICATION_JOB_PRIORITY`. No path lowers a
job's existing priority.
"""

from __future__ import annotations

from typing import Any

#: A review child. Above verifications (which tied at 100 before 2026-11-07) and above every build.
REVIEW_JOB_PRIORITY = 110

#: A verification child (the read-only suite run on a delivered head).
VERIFICATION_JOB_PRIORITY = 100

#: The highest priority new work is submitted at today (measured 2026-11-07); reviews and verifications sit above it.
MAX_NEW_WORK_PRIORITY = 95


def _as_int(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def review_priority(parent_priority: Any = 0) -> int:
    """The priority of a review child of a row queued at ``parent_priority``: never below the review floor."""
    return max(REVIEW_JOB_PRIORITY, _as_int(parent_priority))
