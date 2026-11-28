"""INBOX item 46 (2026-11-20): a TERMINAL review child is not an in-flight review.

Live row 01a1f620-f752 (Lane B slots-ledger, base main) stayed needs-review for
hours with doctor_next ``review_in_flight`` and doctor_reason "re-review: ...;
auto review submitted 01a1f635-89aa..." while the named child 01a1f635-89aa was
CANCELLED on the bus. Its review_intent was review_unavailable_exhausted, so the
CP intent gate never re-dispatched it; the doctor's own guard was the only path
that saw the row, and it kept skipping it as in-flight.

Root cause: ``_in_flight_review_job_id``'s recorded-marker branch trusted
``result.auto_review_job_id`` whenever ``_review_child_exists(recorded)`` was
true -- and that predicate is ``code != 404`` (the 2026-11-05 purged-child fix,
test_review_stale_child_20261105.py). A cancelled/failed/dead-letter/done child
EXISTS (200), so the guard reported it as the row's "live review child id"
forever. The children-listing source already filters REVIEW_CHILD_TERMINAL;
the recorded branch never checked status.

Contract these tests pin:

* a recorded child whose bus status is terminal (done, failed, cancelled,
  dead-letter, needs-review) is NOT in flight: the guard falls through to the
  children-listing source (a live sibling is adopted) and normal re-triage;
* a live recorded child (queued/offered/claimed/running) is still in flight;
* an unreadable bus (non-200 non-404, or a 200 without a readable status) stays
  conservatively in flight -- the 2026-11-05 doctrine, unchanged;
* a 404 is still absence; ``_review_child_exists`` keeps its exact contract;
* the consumed_auto_review_job_id skip is unchanged.
"""

from unittest import mock

import pytest

from hive.workers import doctor

TERMINAL = ["done", "failed", "cancelled", "dead-letter", "needs-review"]
LIVE = ["queued", "offered", "claimed", "running"]


def _bus(code, body):
    return lambda *a, **k: (code, body)


@pytest.mark.parametrize("status", TERMINAL)
def test_a_terminal_recorded_child_is_not_in_flight(status):
    job = {"id": "p1"}
    with mock.patch.object(doctor, "_http", _bus(200, {"status": status})):
        with mock.patch.object(doctor, "_needs_review_child_review_jobs", lambda _job: []):
            assert (
                doctor._in_flight_review_job_id(job, {"auto_review_job_id": "ended-child"})
                == ""
            ), f"a {status} child is finished, never the row's live review"


@pytest.mark.parametrize("status", LIVE)
def test_a_live_recorded_child_is_still_in_flight(status):
    job = {"id": "p1"}
    with mock.patch.object(doctor, "_http", _bus(200, {"status": status})):
        assert (
            doctor._in_flight_review_job_id(job, {"auto_review_job_id": "live-child"})
            == "live-child"
        )


@pytest.mark.parametrize("answer", [(500, None), (503, None), (0, None), (200, None)])
def test_an_unreadable_bus_is_still_conservatively_in_flight(answer):
    job = {"id": "p1"}
    with mock.patch.object(doctor, "_http", _bus(*answer)):
        assert (
            doctor._in_flight_review_job_id(job, {"auto_review_job_id": "maybe"})
            == "maybe"
        ), "an unreadable bus is not permission to submit a second review"


def test_a_404_child_is_still_absence():
    job = {"id": "p1"}
    with mock.patch.object(doctor, "_http", _bus(404, None)):
        with mock.patch.object(doctor, "_needs_review_child_review_jobs", lambda _job: []):
            assert doctor._in_flight_review_job_id(job, {"auto_review_job_id": "gone"}) == ""


def test_a_terminal_marker_falls_through_to_a_live_sibling():
    job = {"id": "p1"}
    sibling = {"id": "sibling", "kind": "review:build:test", "status": "claimed"}
    with mock.patch.object(doctor, "_http", _bus(200, {"status": "cancelled"})):
        with mock.patch.object(
            doctor, "_needs_review_child_review_jobs", lambda _job: [sibling]
        ):
            assert (
                doctor._in_flight_review_job_id(job, {"auto_review_job_id": "ended-child"})
                == "sibling"
            )


def test_a_terminal_marker_with_no_live_child_leaves_the_row_for_retriage():
    job = {"id": "p1"}
    ended = {"id": "ended-child", "kind": "review:build:test", "status": "cancelled"}
    with mock.patch.object(doctor, "_http", _bus(200, {"status": "cancelled"})):
        with mock.patch.object(
            doctor, "_needs_review_child_review_jobs", lambda _job: [ended]
        ):
            assert doctor._in_flight_review_job_id(job, {"auto_review_job_id": "ended-child"}) == ""


@pytest.mark.parametrize(
    "answer,expected",
    [((404, None), False), ((200, {"status": "cancelled"}), True), ((500, None), True), ((0, None), True)],
)
def test_review_child_exists_contract_unchanged(answer, expected):
    with mock.patch.object(doctor, "_http", _bus(*answer)):
        assert doctor._review_child_exists("child") is expected


def test_a_consumed_marker_is_still_skipped():
    job = {"id": "p1"}
    result = {
        "auto_review_job_id": "consumed",
        "review_state": {"consumed_auto_review_job_id": "consumed"},
    }
    with mock.patch.object(doctor, "_http", _bus(200, {"status": "claimed"})):
        with mock.patch.object(doctor, "_needs_review_child_review_jobs", lambda _job: []):
            assert doctor._in_flight_review_job_id(job, result) == ""
