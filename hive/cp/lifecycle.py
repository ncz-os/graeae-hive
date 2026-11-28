"""Lifecycle schema and a report-only legacy jobs backfill.

The backfill deliberately has no write mode: a reviewed report is required
before a separate migration can apply lifecycle rows.
"""

from __future__ import annotations

import json
import sqlite3
from collections import Counter
from collections.abc import Iterable, Mapping
from typing import Any

from hive.review_verdict import same_sha

STATUS_STATES = (
    "queued",
    "offered",
    "claimed",
    "running",
    "done",
    "failed",
    "failed_completion",
    "cancelled",
    "dead-letter",
    "needs-review",
)
REVIEW_STATES = (
    None,
    "awaiting_review",
    "approved",
    "approved_mergeable",
    "changes_requested",
    "truncated",
    "stale",
)
LIFECYCLE_STATES = (
    "queued",
    "placing",
    "authoring",
    "verifying",
    "awaiting_review",
    "stale_approval",
    "blocked_infra",
    "stale_base",
    "empty_delivery_wip",
    "lane_b_hold",
    "review_changes_requested",
    "checking",
    "in_review",
    "merge_ready",
    "merged",
    "closed",
    "needs_human",
)

#: The two states that mean "a child job is running for this delivered row"
#: (2026-11-06). They are deliberately NOT in :data:`CLOSED_STATUSES`: an
#: in-flight row is the opposite of a closed one, and the dashboard's
#: "checking" / "reviewing" counts are these.
IN_FLIGHT_STATES = ("checking", "in_review")

DDL = """
CREATE TABLE IF NOT EXISTS lifecycle (
  job_id TEXT PRIMARY KEY,
  state TEXT NOT NULL,
  owner TEXT,
  waiting_for TEXT,
  entered_at REAL,
  deadline_at REAL,
  escalate_at REAL,
  human TEXT,
  question_id TEXT,
  target_branch TEXT,
  review_rounds INTEGER,
  triage_class TEXT,
  updated_at REAL
);
CREATE INDEX IF NOT EXISTS idx_lifecycle_state_deadline ON lifecycle(state, deadline_at);
CREATE TABLE IF NOT EXISTS decisions (
  id TEXT PRIMARY KEY,
  job_id TEXT,
  loop TEXT,
  rule TEXT,
  action TEXT,
  tier TEXT,
  mode TEXT,
  inputs_json TEXT,
  outcome_json TEXT,
  created_at REAL
);
CREATE INDEX IF NOT EXISTS idx_decisions_job_created ON decisions(job_id, created_at);
CREATE INDEX IF NOT EXISTS idx_decisions_created ON decisions(created_at);
CREATE TABLE IF NOT EXISTS loop_control (
  loop TEXT PRIMARY KEY,
  mode TEXT NOT NULL CHECK(mode IN ('off', 'dry_run', 'live')),
  actions_per_hour INTEGER NOT NULL DEFAULT 0 CHECK(actions_per_hour >= 0),
  actions_in_window INTEGER NOT NULL DEFAULT 0 CHECK(actions_in_window >= 0),
  window_started_at REAL,
  heartbeat_at REAL,
  updated_at REAL NOT NULL,
  changed_by TEXT,
  changed_at REAL
);
CREATE INDEX IF NOT EXISTS idx_loop_control_heartbeat ON loop_control(heartbeat_at);
"""

#: The state-transition log (2026-11-11, merge-ready drain): one row per lifecycle
#: state change, written by SQLite triggers so EVERY writer is covered (the runner's
#: upserts, ghost_rows, upstream -- a hook in one writer would miss the others).
#: The log is what "merge_ready in/out per hour" is measured from: the store keeps
#: only each row's CURRENT state, so snapshots alone cannot answer it (the 2026-11-08
#: retraction of the per-hour merged-vs-inflow comparison). Additive and tiny: a row
#: transitions a handful of times ever.
TRANSITIONS_DDL = """
CREATE TABLE IF NOT EXISTS lifecycle_transitions (
  job_id TEXT NOT NULL,
  from_state TEXT,
  to_state TEXT NOT NULL,
  at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_lifecycle_transitions_at ON lifecycle_transitions(at);
"""

#: Each entry is ONE SQL statement whose trigger body keeps its own semicolon:
#: never feed these through a naive ``;`` split (it would cut the body in half).
#: ``at`` is the write's wall clock: the second-resolution stamp is what the
#: per-hour buckets read.
TRANSITION_TRIGGERS = (
    """CREATE TRIGGER IF NOT EXISTS lifecycle_transition_insert AFTER INSERT ON lifecycle
BEGIN
  INSERT INTO lifecycle_transitions (job_id, from_state, to_state, at)
  VALUES (NEW.job_id, NULL, NEW.state, CAST(strftime('%s','now') AS REAL));
END""",
    """CREATE TRIGGER IF NOT EXISTS lifecycle_transition_update AFTER UPDATE OF state ON lifecycle
WHEN NEW.state IS NOT OLD.state
BEGIN
  INSERT INTO lifecycle_transitions (job_id, from_state, to_state, at)
  VALUES (NEW.job_id, OLD.state, NEW.state, CAST(strftime('%s','now') AS REAL));
END""",
)


def create_schema(connection: sqlite3.Connection) -> None:
    """Create additive control-plane tables on a SQLite connection."""
    connection.executescript(DDL)
    connection.executescript(TRANSITIONS_DDL)
    for trigger in TRANSITION_TRIGGERS:
        connection.execute(trigger)


#: statuses whose lifecycle state is ``closed``.
CLOSED_STATUSES = frozenset({"failed", "failed_completion", "cancelled", "dead-letter"})


def derive_lifecycle_state(
    status: str,
    review_state: str | None,
    *,
    worker_daemon_fault: bool = False,
    delivered_unmerged: bool = False,
    facts: Mapping[str, Any] | None = None,
    verification_in_flight: bool = False,
    review_in_flight: bool = False,
) -> str:
    """Map a legacy job status and review marker to one lifecycle state.

    ``delivered_unmerged`` says a ``done`` job pushed a branch that is not yet an
    ancestor of its lane target (2026-11-06): ``done`` only means the worker
    finished, so such a row enters the review/merge phases instead of being
    called merged. It never changes any other status.

    ``worker_daemon_fault`` says the failed run never reached the author (the
    zoder cancel was never acknowledged, or nothing was produced and nothing
    spent; see ``hive.cp.disposition.daemon_fault_evidence``). Such a row is
    *authoring*: it is waiting for its re-offer on another host, so its
    disposition is REQUEUE_ELSEWHERE and not "old row, nothing to keep", which
    is what a closed row would get (2026-11-04). The status itself -- and every
    other status's mapping -- is unchanged.

    ``verification_in_flight`` / ``review_in_flight`` say a claimed or queued
    ``verify:`` / ``review:`` child of this delivered row exists (2026-11-06).
    The bus row itself is ``done`` in both cases -- the *worker* finished, the
    child has not -- so without these the panel showed "0 checking" beside
    seven claimed builds (operator screenshot, PYTHIA 14:59 ET). A row with a
    running build is ``checking``; with a running review it is ``in_review``.
    A build gates a review, so ``checking`` wins when both are open, and a
    finished verdict (approved / changes requested) beats either flag: the
    review already spoke. Both flags only ever change a row that would
    otherwise read ``awaiting_review``; nothing is taken from ``merge_ready``.
    """
    if status not in STATUS_STATES:
        raise ValueError(f"unknown job status: {status!r}")
    if review_state not in REVIEW_STATES:
        raise ValueError(f"unknown review state: {review_state!r}")

    if status == "queued":
        return "queued"
    if status == "offered":
        return "placing"
    if status in {"claimed", "running"}:
        return "authoring"
    if status in CLOSED_STATUSES:
        if worker_daemon_fault and status in {"failed", "failed_completion"}:
            return "authoring"
        return "closed"
    if status == "done" and not delivered_unmerged:
        return "merged"
    if status in {"needs-review", "done"}:
        # A ``done`` row enters here only when its branch is unmerged (the
        # delivered_unmerged gate above), and it is a review wait like the rest.
        # INBOX 41: the facts the backfill already writes decide which KIND of
        # review wait this is. Without them the answer is unchanged, so every
        # existing caller (and the report-only backfill) keeps its behaviour.
        f = facts if isinstance(facts, Mapping) else {}
        if f.get("lane_b_excluded"):
            # no automation may touch the owner's lane, whatever its review says
            return "lane_b_hold"
        if f.get("empty_delivery"):
            return "empty_delivery_wip"
        verdict = str(f.get("review_verdict") or "").strip().lower()
        delivered = str(f.get("delivered_head") or "").strip()
        reviewed = str(f.get("verdict_head") or "").strip()
        if review_state == "approved_mergeable":
            return "merge_ready"
        if verdict == "blocked":
            # a review that could not answer (sandbox ENOSPC, no merge base) is
            # the environment's failure, not a verdict on the branch
            return "blocked_infra"
        if verdict in {"approve", "approved"} and delivered and reviewed and not same_sha(reviewed, delivered):
            return "stale_approval"
        if review_state in {"changes_requested", "stale"}:
            return "review_changes_requested"
        if review_state == "truncated":
            return "needs_human"
        if f.get("base_merged_into_target") is False or f.get("rebase_clean") is False:
            return "stale_base"
        # Only a row with nothing to report in flight stays "awaiting_review".
        if verification_in_flight:
            return "checking"
        if review_in_flight:
            return "in_review"
        return "awaiting_review"
    return "verifying"


def _review_marker(row: Mapping[str, Any]) -> str | None:
    result = row.get("result")
    if isinstance(result, str):
        try:
            result = json.loads(result)
        except (TypeError, json.JSONDecodeError):
            result = None
    if not isinstance(result, Mapping):
        return None
    review = result.get("review_state")
    if not isinstance(review, Mapping):
        return None
    state = review.get("state")
    return state if isinstance(state, str) else None


def backfill_report(rows: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """Return counts by derived state and source pair; never writes rows."""
    counts: Counter[str] = Counter()
    pairs: Counter[tuple[str, str | None]] = Counter()
    total = 0
    for row in rows:
        status = row.get("status")
        review_state = _review_marker(row)
        if not isinstance(status, str):
            raise ValueError("job row is missing a string status")
        state = derive_lifecycle_state(status, review_state)
        counts[state] += 1
        pairs[(status, review_state)] += 1
        total += 1
    return {
        "dry_run": True,
        "total": total,
        "counts_by_state": {state: counts[state] for state in LIFECYCLE_STATES if counts[state]},
        "counts_by_status_review_state": [
            {"status": status, "review_state": review_state, "count": pairs[(status, review_state)]}
            for status in STATUS_STATES
            for review_state in REVIEW_STATES
        ],
    }


def database_backfill_report(connection: sqlite3.Connection) -> dict[str, Any]:
    """Report the current SQLite jobs table without changing it."""
    cursor = connection.execute("SELECT status, result FROM jobs")
    names = tuple(column[0] for column in cursor.description or ())
    return backfill_report(dict(zip(names, row, strict=True)) for row in cursor)
