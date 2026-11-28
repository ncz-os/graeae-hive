"""Pin the fail-closed arms of ``hive.review_verdict.gate_unscreened`` (ORDER D1 item 70, 2026-11-20).
``gate_unscreened`` decides whether a review child must be kept OUT of every quorum because it never
carried a bus-written engine-gate check. It is the read-side half of the engine gate: the bus strips
``review_envelope_check`` from every worker PATCH and rewrites it only when it screens a child done
under ``HIVE_ENGINE_GATE=enforce``, so a check on a done child is the bus's own. An unscreened child
(running, cancelled, failed, needs-review, or a done child whose check the worker forged / lost) must
not count toward a quorum once the cutover has passed -- otherwise one unsigned review could fill a
seat. ``gate_drops_child`` composes this with ``gate_refusal``; the dispatch-level reader tests cover
the composition, but ``gate_unscreened``'s own decision tree had no direct unit coverage.

These tests pin each arm against the real function (no mocks): the non-Mapping guard, the gate-off and
no-cutover fail-OPEN reads, the before-cutover grandfather clause, the done+bus-written-check count,
the done-without-check drop, the non-done drop, status case-folding, the worker-shaped (non-bus) check
drop, the lane-B exemption, and the no-clock child read as after the cutover. Mutation-proven: inverting
the done+check arm, removing the before-cutover guard, making the status compare case-sensitive, and
removing the lane-B exemption each fail the matching test below.
"""

from __future__ import annotations

import pytest

from hive import review_verdict as rv

# A reader that enforces, honours recorded checks (default), enforces the unsigned classes (classes
# unset -> all), with a cutover at epoch 1000. Children used below move at 2000 (after) or 500 (before).
ENFORCE = {"HIVE_ENGINE_GATE": "enforce", "HIVE_ENGINE_GATE_ENFORCED_SINCE": "1000"}
GATE_OFF = {"HIVE_ENGINE_GATE": "off", "HIVE_ENGINE_GATE_ENFORCED_SINCE": "1000"}
NO_CUTOVER = {"HIVE_ENGINE_GATE": "enforce"}

# The shape ``bus_gate.screen`` writes: mode enforce, boolean enforced/valid, a class.
BUS_CHECK = {"mode": "enforce", "enforced": True, "valid": True, "class": "ok"}
# A worker-shaped check: not mode enforce, so ``_bus_written_check`` rejects it.
WORKER_CHECK = {"mode": "dry_run", "enforced": True, "valid": True, "class": "ok"}


def _child(status="done", moved=2000, check=None, repo="graeae-hive"):
    result = {} if check is None else {rv.GATE_CHECK_FIELD: check}
    return {"status": status, "ended_at": moved, "result": result, "repo": repo}


def test_enforce_fixture_actually_applies():
    # Guard the guard: the fixture must reach the fail-closed read, else every drop assertion is vacuous.
    assert rv.gate_failclosed_applies(ENFORCE) is True
    assert rv.gate_enforced_since(ENFORCE) == 1000.0


def test_non_mapping_child_is_never_unscreened():
    assert rv.gate_unscreened("not-a-row", env=ENFORCE) is False
    assert rv.gate_unscreened(None, env=ENFORCE) is False
    assert rv.gate_unscreened(42, env=ENFORCE) is False


def test_gate_off_keeps_child_counting():
    # With the reader's gate off the fail-closed read is OFF: even a done child with no check counts.
    assert rv.gate_unscreened(_child(), env=GATE_OFF) is False


def test_no_cutover_keeps_child_counting():
    # Enforcing but no HIVE_ENGINE_GATE_ENFORCED_SINCE: fail-closed read OFF (warns once), child counts.
    assert rv.gate_unscreened(_child(), env=NO_CUTOVER) is False


def test_child_before_cutover_keeps_counting():
    # Grandfather clause: a child that last moved before the cutover is never dropped for being unscreened.
    assert rv.gate_unscreened(_child(moved=500), env=ENFORCE) is False


def test_done_child_with_bus_written_check_counts():
    # The bus screened this done child: it carries a bus-written check, so it counts toward the quorum.
    assert rv.gate_unscreened(_child(check=BUS_CHECK), env=ENFORCE) is False


def test_done_child_without_bus_check_is_dropped():
    # Core fail-closed case: a done child with no bus-written check was never reconciled -> dropped.
    assert rv.gate_unscreened(_child(), env=ENFORCE) is True


def test_running_child_after_cutover_is_dropped():
    # Any non-done status at/after the cutover is dropped whatever it claims.
    assert rv.gate_unscreened(_child(status="running"), env=ENFORCE) is True
    assert rv.gate_unscreened(_child(status="cancelled"), env=ENFORCE) is True


def test_done_status_is_case_folded():
    # The status is lower-cased/stripped first: "DONE" with a bus check still counts...
    assert rv.gate_unscreened(_child(status="DONE", check=BUS_CHECK), env=ENFORCE) is False
    # ...and a padded " Done " with no check is still dropped (not mistaken for a non-done status).
    assert rv.gate_unscreened(_child(status=" Done "), env=ENFORCE) is True


def test_worker_shaped_check_is_not_bus_written():
    # A check the worker put there (mode != enforce) is not the bus's: the done child is dropped.
    assert rv.gate_unscreened(_child(check=WORKER_CHECK), env=ENFORCE) is True


def test_lane_b_row_is_never_gated():
    # Lane-B repos (riskyeats/etlantis/calliope) are exempt: an unscreened lane-B child still counts.
    assert rv.gate_unscreened(_child(repo="riskyeats"), env=ENFORCE) is False
    assert rv.gate_unscreened(_child(repo="ncz-os/etlantis.git"), env=ENFORCE) is False


def test_no_clock_child_is_read_as_after_cutover():
    # A child with no usable clock is inf -> after the cutover -> dropped if unscreened (nothing proves it predates).
    assert rv.gate_unscreened({"status": "done", "result": {}, "repo": "graeae-hive"}, env=ENFORCE) is True


@pytest.mark.parametrize("status", ["failed_completion", "needs-review", "weird"])
def test_odd_non_done_statuses_are_dropped(status):
    assert rv.gate_unscreened(_child(status=status), env=ENFORCE) is True


NON_DONE_STATUSES = [
    "running",
    "cancelled",
    "failed_completion",
    "needs-review",
    "failed",
    "queued",
    "",
    None,
    "done-ish",
    "undone",
]
DONE_SPELLINGS = ["done", "DONE ", "Done", " done", "\tDone\n"]


@pytest.mark.parametrize("status", NON_DONE_STATUSES)
def test_non_done_child_with_bus_written_check_is_still_dropped(status):
    # The check alone does not screen a child: only a DONE child carrying a bus-written check counts. Any other
    # status (even with the bus's own check on it) at/after the cutover is dropped.
    assert rv.gate_unscreened(_child(status=status, check=BUS_CHECK), env=ENFORCE) is True


@pytest.mark.parametrize("status", DONE_SPELLINGS)
def test_done_child_with_bus_written_check_counts_in_any_case_or_padding(status):
    # The status is stripped and lower-cased first, so every spelling of done with the bus's check counts...
    assert rv.gate_unscreened(_child(status=status, check=BUS_CHECK), env=ENFORCE) is False
    # ...and without the check each of them is dropped (done does not screen itself).
    assert rv.gate_unscreened(_child(status=status), env=ENFORCE) is True
