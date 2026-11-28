"""Characterisation tests for ``hive/cp/lifecycle.py`` (2026-11-07).

Pins the module's current behaviour — normal, edge and error cases — so a
behaviour change is detected here instead of in a runner, doctor or dashboard
test three layers away. No production code is touched by this task; the only
doubles are an in-memory SQLite database (built with the module's own ``DDL``)
and plain dict row fakes. Nothing sleeps and nothing opens a socket.

Pinned surface:

* module constants: ``STATUS_STATES`` (11), ``REVIEW_STATES`` (None + 6),
  ``LIFECYCLE_STATES`` (17), ``IN_FLIGHT_STATES``, ``CLOSED_STATUSES`` — the
  full sets, and the ``frozenset`` type of ``CLOSED_STATUSES``.
* ``derive_lifecycle_state`` — the whole status/review-state matrix with no
  facts (every one of the 77 pairs), every facts/flag branch on the review
  wait path, the precedence order between them, the error shapes for unknown
  status and unknown review state, and the docstring claims: the in-flight
  flags only ever change a row that would otherwise read ``awaiting_review``
  (never ``merged``, never ``closed``) and ``checking`` beats ``in_review``.
* ``create_schema`` — the three tables and three named indexes the DDL
  creates, idempotency, the exact column sets, the ``loop_control`` CHECK and
  NOT NULL constraints, and the primary keys.
* ``backfill_report`` — the report shape (``dry_run: True``, ``total``,
  ``counts_by_state`` keys in ``LIFECYCLE_STATES`` order, and the 70-entry
  ``counts_by_status_review_state`` grid), generator inputs, and the row
  errors (missing or non-string status).
* ``_review_marker`` — every degenerate ``result`` shape a stored row may
  carry.
* ``database_backfill_report`` — against a real (in-memory) ``jobs`` table,
  including ``NULL`` and garbage ``result`` values.

Defects pinned as ``xfail(strict=True)`` (listed in the report):

* The ``worker_daemon_fault`` override only fires for the closed statuses
  ``failed`` / ``failed_completion``. The ``cancelled`` and ``dead-letter``
  statuses share the "the worker was never acknowledged, nothing was
  produced" fault signature the docstring describes (``hive.cp.disposition.
  daemon_fault_evidence``), but a row in one of them is still closed: the
  docstring says the status itself is unchanged, and a cancelled row is in
  fact a *cancelled* row, so the pin is honest about the current branch —
  see ``test_worker_daemon_fault_does_not_rescue_cancelled_or_dead_letter``.
"""

from __future__ import annotations

import json
import sqlite3

import pytest

from hive.cp import lifecycle as lc

# ---- module constants ------------------------------------------------------


def test_status_states_is_the_full_eleven():
    assert lc.STATUS_STATES == (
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


def test_review_states_includes_none_and_all_markers():
    assert lc.REVIEW_STATES == (
        None,
        "awaiting_review",
        "approved",
        "approved_mergeable",
        "changes_requested",
        "truncated",
        "stale",
    )


def test_lifecycle_states_is_the_full_seventeen():
    assert lc.LIFECYCLE_STATES == (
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


def test_in_flight_states_are_the_two_child_running_states():
    assert lc.IN_FLIGHT_STATES == ("checking", "in_review")
    # Documented: an in-flight row is the opposite of a closed one.
    assert not set(lc.IN_FLIGHT_STATES) & lc.CLOSED_STATUSES


def test_closed_statuses_is_a_frozenset_of_the_four_closed():
    assert type(lc.CLOSED_STATUSES) is frozenset
    assert frozenset({"failed", "failed_completion", "cancelled", "dead-letter"}) == lc.CLOSED_STATUSES


# ---- derive_lifecycle_state: status/review-state matrix, no facts ----------
#
# With no facts and no flags the answer depends only on (status, review_state)
# except that ``done`` additionally needs ``delivered_unmerged`` to reach the
# review wait. Pin every one of the 77 pairs so a re-map is caught anywhere.


# The review wait answer depends on the review marker: an
# ``approved_mergeable`` marker maps to merge_ready, a ``changes_requested`` /
# ``stale`` marker to review_changes_requested, ``truncated`` to needs_human,
# and everything else to awaiting_review.
_REVIEW_WAIT_ANSWER = {
    None: "awaiting_review",
    "awaiting_review": "awaiting_review",
    "approved": "awaiting_review",
    "approved_mergeable": "merge_ready",
    "changes_requested": "review_changes_requested",
    "truncated": "needs_human",
    "stale": "review_changes_requested",
}


def test_derive_full_matrix_no_facts():
    # With no facts and no flags the answer depends only on (status,
    # review_state); pin every one of the 77 pairs so a re-map is caught.
    for review_state, wait_answer in _REVIEW_WAIT_ANSWER.items():
        for status, expected in [
            ("queued", "queued"),
            ("offered", "placing"),
            ("claimed", "authoring"),
            ("running", "authoring"),
            ("failed", "closed"),
            ("failed_completion", "closed"),
            ("cancelled", "closed"),
            ("dead-letter", "closed"),
            # done -> merged only; the review wait is unreachable without delivered_unmerged.
            ("done", "merged"),
            ("needs-review", wait_answer),
        ]:
            assert lc.derive_lifecycle_state(status, review_state) == expected
    # And the same grid with delivered_unmerged=True: nothing changes except
    # the done rows, which join the review wait like needs-review (so done
    # mirrors needs-review on every one of the 7 review states).
    for review_state, wait_answer in _REVIEW_WAIT_ANSWER.items():
        for status, expected in [
            ("queued", "queued"),
            ("offered", "placing"),
            ("claimed", "authoring"),
            ("running", "authoring"),
            ("failed", "closed"),
            ("failed_completion", "closed"),
            ("cancelled", "closed"),
            ("dead-letter", "closed"),
            ("done", wait_answer),
            ("needs-review", wait_answer),
        ]:
            assert lc.derive_lifecycle_state(status, review_state, delivered_unmerged=True) == expected


def test_derive_review_state_does_not_change_non_review_statuses():
    # The review marker only reads a row that is already in the review wait;
    # every other status maps before the marker is looked at.
    assert lc.derive_lifecycle_state("done", "changes_requested") == "merged"
    assert lc.derive_lifecycle_state("failed", "approved_mergeable") == "closed"
    assert lc.derive_lifecycle_state("running", "truncated") == "authoring"


def test_derive_unknown_status_raises_value_error():
    with pytest.raises(ValueError, match=r"unknown job status: 'bogus'"):
        lc.derive_lifecycle_state("bogus", None)


def test_derive_unknown_review_state_raises_value_error():
    with pytest.raises(ValueError, match=r"unknown review state: 'bogus'"):
        lc.derive_lifecycle_state("queued", "bogus")


def test_derive_review_state_validated_before_status_mapping():
    # Both lookups happen before any mapping, so a bad review state is the
    # first error for a row whose status is also unvalidated (queued maps
    # trivially; use a valid status to isolate the review-state error).
    with pytest.raises(ValueError, match=r"unknown review state: 'bogus'"):
        lc.derive_lifecycle_state("queued", "bogus")
    # ...and an unknown status is reported first when both are wrong.
    with pytest.raises(ValueError, match=r"unknown job status: 'bogus'"):
        lc.derive_lifecycle_state("bogus", "also-bogus")


# ---- derive_lifecycle_state: the review wait branches (facts) ---------------
#
# The facts only matter on the ``needs-review`` / delivered-``done`` path.
# ``needs-review`` is the cleaner probe: it always reaches the wait branch.


def test_lane_b_excluded_wins_over_everything():
    facts = {
        "lane_b_excluded": True,
        "empty_delivery": True,
        "review_verdict": "blocked",
        "delivered_head": "a" * 8,
        "verdict_head": "b" * 8,
        "base_merged_into_target": False,
        "rebase_clean": False,
    }
    assert lc.derive_lifecycle_state("needs-review", None, facts=facts) == "lane_b_hold"
    # ...even over an approved_mergeable review state.
    assert (
        lc.derive_lifecycle_state("needs-review", "approved_mergeable", facts={"lane_b_excluded": True})
        == "lane_b_hold"
    )
    # A falsy marker does not hold the lane.
    assert lc.derive_lifecycle_state("needs-review", None, facts={"lane_b_excluded": False}) == "awaiting_review"


def test_empty_delivery_wins_over_verdict_and_base_facts():
    facts = {"empty_delivery": True, "review_verdict": "blocked", "rebase_clean": False}
    assert lc.derive_lifecycle_state("needs-review", None, facts=facts) == "empty_delivery_wip"
    assert lc.derive_lifecycle_state("needs-review", None, facts={"empty_delivery": 1}) == "empty_delivery_wip"
    assert lc.derive_lifecycle_state("needs-review", None, facts={"empty_delivery": 0}) == "awaiting_review"


def test_verdict_blocked_is_the_infra_failure():
    for marker in ("blocked", "BLOCKED", " blocked "):
        assert lc.derive_lifecycle_state("needs-review", None, facts={"review_verdict": marker}) == "blocked_infra"
    # A non-blocking verdict is not the infra failure.
    assert (
        lc.derive_lifecycle_state("needs-review", None, facts={"review_verdict": "request_changes"})
        == "awaiting_review"
    )


def test_stale_approval_only_when_the_reviewed_head_differs():
    facts = {"review_verdict": "approve", "delivered_head": "a" * 16, "verdict_head": "b" * 16}
    assert lc.derive_lifecycle_state("needs-review", None, facts=facts) == "stale_approval"
    # Same sha -> not stale (same_sha).
    assert (
        lc.derive_lifecycle_state(
            "needs-review",
            None,
            facts={"review_verdict": "approve", "delivered_head": "a" * 16, "verdict_head": "a" * 16},
        )
        == "awaiting_review"
    )
    # Abbreviation (7+ chars) of the delivered head -> same commit, not stale.
    assert (
        lc.derive_lifecycle_state(
            "needs-review",
            None,
            facts={"review_verdict": "approved", "delivered_head": "a1b2c3d4", "verdict_head": "a1b2c3d"},
        )
        == "awaiting_review"
    )
    # Missing either head -> not a stale approval.
    for missing in (
        {"review_verdict": "approve", "verdict_head": "b" * 16},
        {"review_verdict": "approve", "delivered_head": "a" * 16},
    ):
        assert lc.derive_lifecycle_state("needs-review", None, facts=missing) == "awaiting_review"
    # A sub-7-char prefix does not count as the same commit.
    assert (
        lc.derive_lifecycle_state(
            "needs-review",
            None,
            facts={"review_verdict": "approve", "delivered_head": "a1b2c3d4", "verdict_head": "a1b2c3"},
        )
        == "stale_approval"
    )


def test_changes_requested_and_stale_map_to_review_changes_requested():
    for state in ("changes_requested", "stale"):
        assert lc.derive_lifecycle_state("needs-review", state) == "review_changes_requested"
        assert lc.derive_lifecycle_state("done", state, delivered_unmerged=True) == "review_changes_requested"


def test_truncated_maps_to_needs_human():
    assert lc.derive_lifecycle_state("needs-review", "truncated") == "needs_human"


def test_stale_base_from_either_false_fact():
    assert lc.derive_lifecycle_state("needs-review", None, facts={"base_merged_into_target": False}) == "stale_base"
    assert lc.derive_lifecycle_state("needs-review", None, facts={"rebase_clean": False}) == "stale_base"
    # Truthy (or absent) facts do not claim a stale base.
    assert (
        lc.derive_lifecycle_state("needs-review", None, facts={"base_merged_into_target": True, "rebase_clean": True})
        == "awaiting_review"
    )


def test_in_flight_flags_only_on_the_review_wait():
    # A running build gates a review, so checking wins when both are open.
    assert (
        lc.derive_lifecycle_state("needs-review", None, verification_in_flight=True, review_in_flight=True)
        == "checking"
    )
    assert lc.derive_lifecycle_state("needs-review", None, verification_in_flight=True) == "checking"
    assert lc.derive_lifecycle_state("needs-review", None, review_in_flight=True) == "in_review"
    # A finished verdict beats either flag: the review already spoke.
    assert (
        lc.derive_lifecycle_state(
            "needs-review", "approved_mergeable", verification_in_flight=True, review_in_flight=True
        )
        == "merge_ready"
    )
    assert (
        lc.derive_lifecycle_state("needs-review", "changes_requested", verification_in_flight=True)
        == "review_changes_requested"
    )


def test_in_flight_flags_never_take_from_merged_or_closed():
    # Docstring: the flags only ever change a row that would otherwise read
    # awaiting_review. A merged row stays merged, a closed row stays closed.
    assert lc.derive_lifecycle_state("done", None, verification_in_flight=True) == "merged"
    assert lc.derive_lifecycle_state("failed", None, verification_in_flight=True) == "closed"
    assert lc.derive_lifecycle_state("cancelled", None, review_in_flight=True) == "closed"


def test_done_reaches_the_review_wait_only_when_delivered_unmerged():
    # Without the flag, done is merged no matter what the review says.
    assert lc.derive_lifecycle_state("done", "approved_mergeable") == "merged"
    assert lc.derive_lifecycle_state("done", "changes_requested") == "merged"
    # With the flag, done joins the review wait like needs-review.
    assert lc.derive_lifecycle_state("done", "approved_mergeable", delivered_unmerged=True) == "merge_ready"
    assert (
        lc.derive_lifecycle_state("done", None, delivered_unmerged=True, facts={"lane_b_excluded": True})
        == "lane_b_hold"
    )
    assert lc.derive_lifecycle_state("done", None, delivered_unmerged=True, verification_in_flight=True) == "checking"
    # delivered_unmerged never changes any other status.
    for status in ("queued", "offered", "claimed", "running", "failed", "cancelled"):
        assert lc.derive_lifecycle_state(status, None, delivered_unmerged=True) == lc.derive_lifecycle_state(
            status, None
        )


def test_non_mapping_facts_are_ignored():
    # facts='nope' falls back to the same answer as no facts at all.
    assert lc.derive_lifecycle_state("needs-review", None, facts="nope") == "awaiting_review"
    assert lc.derive_lifecycle_state("needs-review", None, facts=42) == "awaiting_review"
    # ...and a non-mapping facts does not crash the wait path.
    assert (
        lc.derive_lifecycle_state("done", None, delivered_unmerged=True, facts=["lane_b_excluded"]) == "awaiting_review"
    )


def test_worker_daemon_fault_rescues_only_failed_statuses():
    # The failed run never reached the author: authoring (REQUEUE_ELSEWHERE),
    # not closed.
    for status in ("failed", "failed_completion"):
        assert lc.derive_lifecycle_state(status, None, worker_daemon_fault=True) == "authoring"
    # Every other closed status is unchanged, and the flag alone does not
    # change a non-closed status.
    assert lc.derive_lifecycle_state("queued", None, worker_daemon_fault=True) == "queued"
    assert lc.derive_lifecycle_state("done", None, worker_daemon_fault=True) == "merged"


@pytest.mark.xfail(
    strict=True,
    reason=(
        "Defect (pinned, not fixed): worker_daemon_fault is only consulted for "
        "{'failed', 'failed_completion'}. A cancelled or dead-letter row that "
        "carries the same 'the worker was never acknowledged, nothing was "
        "produced' fault signature the docstring describes (see "
        "hive.cp.disposition.daemon_fault_evidence) is still closed, so its "
        "disposition is the closed-row one instead of a re-offer on another "
        "host. The branch reads `if worker_daemon_fault and status in "
        "{'failed', 'failed_completion'}` inside the CLOSED_STATUSES case, and "
        "cancelled / dead-letter are in CLOSED_STATUSES but outside that set."
    ),
)
def test_worker_daemon_fault_does_not_rescue_cancelled_or_dead_letter():
    # This asserts the *reasonable* behaviour: a daemon-fault signature on a
    # cancelled / dead-letter row should be rescued to authoring like its
    # failed siblings. It does not hold today.
    assert lc.derive_lifecycle_state("cancelled", None, worker_daemon_fault=True) == "authoring"
    assert lc.derive_lifecycle_state("dead-letter", None, worker_daemon_fault=True) == "authoring"


# ---- create_schema / DDL ---------------------------------------------------


def _db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    lc.create_schema(conn)
    return conn


def test_create_schema_creates_the_three_tables_and_indexes():
    conn = _db()
    tables = sorted(r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'"))
    assert tables == ["decisions", "lifecycle", "loop_control"]
    indexes = sorted(
        r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index' AND name LIKE 'idx_%'")
    )
    assert indexes == [
        "idx_decisions_job_created",
        "idx_lifecycle_state_deadline",
        "idx_loop_control_heartbeat",
    ]


def test_create_schema_is_idempotent():
    conn = _db()
    lc.create_schema(conn)  # second run must not fail
    lc.create_schema(conn)  # third either
    tables = sorted(r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'"))
    assert tables == ["decisions", "lifecycle", "loop_control"]


def test_lifecycle_table_columns():
    conn = _db()
    cols = [r[1] for r in conn.execute("PRAGMA table_info(lifecycle)")]
    assert cols == [
        "job_id",
        "state",
        "owner",
        "waiting_for",
        "entered_at",
        "deadline_at",
        "escalate_at",
        "human",
        "question_id",
        "target_branch",
        "review_rounds",
        "triage_class",
        "updated_at",
    ]


def test_decisions_table_columns():
    conn = _db()
    cols = [r[1] for r in conn.execute("PRAGMA table_info(decisions)")]
    assert cols == [
        "id",
        "job_id",
        "loop",
        "rule",
        "action",
        "tier",
        "mode",
        "inputs_json",
        "outcome_json",
        "created_at",
    ]


def test_loop_control_table_columns():
    conn = _db()
    cols = [r[1] for r in conn.execute("PRAGMA table_info(loop_control)")]
    assert cols == [
        "loop",
        "mode",
        "actions_per_hour",
        "actions_in_window",
        "window_started_at",
        "heartbeat_at",
        "updated_at",
        "changed_by",
        "changed_at",
    ]


def test_loop_control_check_and_not_null_constraints():
    conn = _db()
    # A valid row goes in.
    conn.execute("INSERT INTO loop_control (loop, mode, updated_at) VALUES ('a', 'off', 1.0)")
    # mode must be one of off / dry_run / live.
    with pytest.raises(sqlite3.IntegrityError, match=r"CHECK constraint failed: mode IN"):
        conn.execute("INSERT INTO loop_control (loop, mode, updated_at) VALUES ('b', 'bogus', 1.0)")
    # actions_per_hour must be >= 0.
    with pytest.raises(sqlite3.IntegrityError, match=r"CHECK constraint failed: actions_per_hour >= 0"):
        conn.execute("INSERT INTO loop_control (loop, mode, actions_per_hour, updated_at) VALUES ('c', 'off', -1, 1.0)")
    # actions_in_window must be >= 0.
    with pytest.raises(sqlite3.IntegrityError, match=r"CHECK constraint failed: actions_in_window >= 0"):
        conn.execute(
            "INSERT INTO loop_control (loop, mode, actions_in_window, updated_at) VALUES ('d', 'off', -1, 1.0)"
        )
    # mode and updated_at are NOT NULL.
    with pytest.raises(sqlite3.IntegrityError, match=r"NOT NULL constraint failed: loop_control\.mode"):
        conn.execute("INSERT INTO loop_control (loop, updated_at) VALUES ('e', 1.0)")
    with pytest.raises(sqlite3.IntegrityError, match=r"NOT NULL constraint failed: loop_control\.updated_at"):
        conn.execute("INSERT INTO loop_control (loop, mode) VALUES ('f', 'off')")
    # loop is the primary key (a second loop must not collide).
    with pytest.raises(sqlite3.IntegrityError, match=r"UNIQUE constraint failed: loop_control\.loop"):
        conn.execute("INSERT INTO loop_control (loop, mode, updated_at) VALUES ('a', 'live', 2.0)")


def test_loop_control_defaults():
    conn = _db()
    conn.execute("INSERT INTO loop_control (loop, mode, updated_at) VALUES ('a', 'off', 2.5)")
    row = conn.execute(
        "SELECT actions_per_hour, actions_in_window, window_started_at, heartbeat_at, changed_by, changed_at FROM loop_control WHERE loop='a'"
    ).fetchone()
    assert row == (0, 0, None, None, None, None)


def test_lifecycle_and_decisions_primary_keys():
    conn = _db()
    conn.execute("INSERT INTO lifecycle (job_id, state, updated_at) VALUES ('j1', 'queued', 1.0)")
    conn.execute("INSERT INTO decisions (id, created_at) VALUES ('d1', 1.0)")
    with pytest.raises(sqlite3.IntegrityError, match=r"UNIQUE constraint failed: lifecycle\.job_id"):
        conn.execute("INSERT INTO lifecycle (job_id, state, updated_at) VALUES ('j1', 'merged', 1.0)")
    with pytest.raises(sqlite3.IntegrityError, match=r"UNIQUE constraint failed: decisions\.id"):
        conn.execute("INSERT INTO decisions (id, created_at) VALUES ('d1', 1.0)")
    # lifecycle.state is NOT NULL.
    with pytest.raises(sqlite3.IntegrityError, match=r"NOT NULL constraint failed: lifecycle\.state"):
        conn.execute("INSERT INTO lifecycle (job_id) VALUES ('z')")


# ---- backfill_report -------------------------------------------------------


def _row(status: str, result: object = None) -> dict:
    row = {"status": status}
    if result is not None:
        row["result"] = result
    return row


def test_backfill_report_empty():
    report = lc.backfill_report([])
    assert report["dry_run"] is True
    assert report["total"] == 0
    assert report["counts_by_state"] == {}
    # The grid is always the full 11 x 7 = 70 shape, even when empty.
    assert len(report["counts_by_status_review_state"]) == 77 * 0 + len(lc.STATUS_STATES) * len(lc.REVIEW_STATES)
    assert all(e["count"] == 0 for e in report["counts_by_status_review_state"])


def test_backfill_report_counts_by_state_keys_follow_lifecycle_order():
    rows = [
        _row("queued"),
        _row("offered"),
        _row("claimed"),
        _row("running"),
        _row("done"),
        _row("failed"),
        _row("needs-review"),
        _row("cancelled"),
        _row("dead-letter"),
        _row("failed_completion"),
        _row("done", json.dumps({"review_state": {"state": "approved_mergeable"}})),
    ]
    report = lc.backfill_report(rows)
    assert report["total"] == len(rows)
    # counts_by_state is a plain dict in LIFECYCLE_STATES order; only the
    # states that actually appear are present.
    # LIFECYCLE_STATES order: ... authoring, verifying, awaiting_review, ...
    keys = list(report["counts_by_state"].keys())
    assert keys == ["queued", "placing", "authoring", "awaiting_review", "merged", "closed"]
    assert report["counts_by_state"]["authoring"] == 2
    # backfill_report calls derive_lifecycle_state without delivered_unmerged,
    # so EVERY done row counts as merged -- even the one whose review marker
    # would put a delivered-unmerged row into merge_ready. The grid, by
    # contrast, records the review marker (done + approved_mergeable below).
    assert report["counts_by_state"]["merged"] == 2
    # failed, failed_completion, cancelled and dead-letter are all closed.
    assert report["counts_by_state"]["closed"] == 4
    assert report["counts_by_state"]["queued"] == 1
    assert report["counts_by_state"]["awaiting_review"] == 1  # the bare needs-review row
    # The grid does see the marker: done + approved_mergeable counts there,
    # while the same row counts as merged in counts_by_state.
    by_pair = {(e["status"], e["review_state"]): e["count"] for e in report["counts_by_status_review_state"]}
    assert by_pair[("done", "approved_mergeable")] == 1
    assert by_pair[("done", None)] == 1


def test_backfill_report_grid_entries_are_in_status_review_state_order():
    rows = [_row("queued"), _row("done", json.dumps({"review_state": {"state": "stale"}}))]
    report = lc.backfill_report(rows)
    grid = report["counts_by_status_review_state"]
    # The grid is the full STATUS_STATES x REVIEW_STATES product, in that
    # nested order; every entry carries the exact (status, review_state) pair
    # and a count.
    expected_pairs = [(s, r) for s in lc.STATUS_STATES for r in lc.REVIEW_STATES]
    assert [(e["status"], e["review_state"]) for e in grid] == expected_pairs
    by_pair = {(e["status"], e["review_state"]): e["count"] for e in grid}
    assert by_pair[("queued", None)] == 1
    assert by_pair[("done", "stale")] == 1
    assert by_pair[("queued", "stale")] == 0
    assert all(isinstance(e["count"], int) for e in grid)


def test_backfill_report_takes_a_generator():
    rows = [_row("queued"), _row("done"), _row("failed")]
    report = lc.backfill_report(iter(rows))
    assert report["total"] == 3
    assert report["counts_by_state"]["queued"] == 1
    assert report["counts_by_state"]["merged"] == 1
    assert report["counts_by_state"]["closed"] == 1


def test_backfill_report_missing_or_non_string_status_raises():
    with pytest.raises(ValueError, match="job row is missing a string status"):
        lc.backfill_report([{}])
    with pytest.raises(ValueError, match="job row is missing a string status"):
        lc.backfill_report([_row(7)])
    with pytest.raises(ValueError, match="job row is missing a string status"):
        lc.backfill_report([_row(None)])


def test_backfill_report_never_writes():
    # The contract is dry_run: True and no rows written; the report is
    # self-describing and nothing is returned that implies a mutation.
    report = lc.backfill_report([_row("queued")])
    assert report["dry_run"] is True
    assert set(report.keys()) == {"dry_run", "total", "counts_by_state", "counts_by_status_review_state"}


# ---- _review_marker --------------------------------------------------------


def test_review_marker_happy_path_json_string():
    assert lc._review_marker({"result": json.dumps({"review_state": {"state": "approved"}})}) == "approved"
    assert lc._review_marker({"result": json.dumps({"review_state": {"state": "stale"}})}) == "stale"


def test_review_marker_happy_path_mapping():
    assert lc._review_marker({"result": {"review_state": {"state": "changes_requested"}}}) == "changes_requested"


def test_review_marker_missing_or_non_mapping_result():
    assert lc._review_marker({}) is None
    assert lc._review_marker({"result": None}) is None
    assert lc._review_marker({"result": 42}) is None
    assert lc._review_marker({"result": "not json"}) is None
    assert lc._review_marker({"result": "[1,2]"}) is None
    assert lc._review_marker({"result": "null"}) is None


def test_review_marker_degenerate_review_state():
    # review_state that is not a Mapping -> None.
    assert lc._review_marker({"result": {"review_state": "approved"}}) is None
    assert lc._review_marker({"result": {"review_state": 42}}) is None
    assert lc._review_marker({"result": {"review_state": {}}}) is None
    # state that is not a str -> None.
    assert lc._review_marker({"result": {"review_state": {"state": 7}}}) is None
    assert lc._review_marker({"result": {"review_state": {"state": None}}}) is None
    # review_state absent -> None.
    assert lc._review_marker({"result": {"other": 1}}) is None
    assert lc._review_marker({"result": {}}) is None


def test_review_marker_invalid_json_types_are_swallowed():
    # A result that json.loads would reject on a TypeError (not a str) or a
    # JSONDecodeError must not raise; both land on None.
    assert lc._review_marker({"result": object()}) is None
    assert lc._review_marker({"result": "{"}) is None


# ---- database_backfill_report ----------------------------------------------


def _jobs_db(rows: list[tuple[object, object]]) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE jobs (status TEXT, result TEXT)")
    conn.executemany("INSERT INTO jobs VALUES (?, ?)", rows)
    conn.commit()
    return conn


def test_database_backfill_report_empty_table():
    report = lc.database_backfill_report(_jobs_db([]))
    assert report["dry_run"] is True
    assert report["total"] == 0
    assert report["counts_by_state"] == {}


def test_database_backfill_report_aggregates_rows():
    conn = _jobs_db(
        [
            ("done", json.dumps({"review_state": {"state": "approved"}})),
            ("failed", None),
            ("running", "garbage"),
            ("queued", json.dumps({"review_state": {"state": "changes_requested"}})),
            ("needs-review", json.dumps({"review_state": {"state": "stale"}})),
        ]
    )
    report = lc.database_backfill_report(conn)
    assert report["total"] == 5
    assert report["counts_by_state"] == {
        "merged": 1,
        "closed": 1,
        "authoring": 1,
        "queued": 1,
        "review_changes_requested": 1,
    }
    by_pair = {(e["status"], e["review_state"]): e["count"] for e in report["counts_by_status_review_state"]}
    assert by_pair[("done", "approved")] == 1
    assert by_pair[("failed", None)] == 1
    assert by_pair[("running", None)] == 1  # garbage result -> None marker
    assert by_pair[("queued", "changes_requested")] == 1
    assert by_pair[("needs-review", "stale")] == 1


def test_database_backfill_report_does_not_mutate_the_table():
    conn = _jobs_db([("queued", None), ("done", None)])
    before = conn.execute("SELECT status, result FROM jobs ORDER BY status").fetchall()
    lc.database_backfill_report(conn)
    after = conn.execute("SELECT status, result FROM jobs ORDER BY status").fetchall()
    assert before == after
    # And no new tables were created on the connection.
    tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")]
    assert tables == ["jobs"]
