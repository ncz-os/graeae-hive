"""A rejected lease renewal kills the running job only when the bus confirms the claim is gone (2026-11-24).

Live 2026-11-24 (tydeus): a bus restart gave one failed renewal and then one 409 whose confirming read did not
settle. The worker set the claim-lost event at once, the verify child was SIGTERM/SIGKILLed and the job ended
"exit -1, no summary". 13 of 14 verify failures that day were that.

Rules proven here: a rejection is final at once when the confirming read shows the job terminal, held by another
agent, or released; otherwise the job keeps running; inconclusive reads are tolerated for REJECT_LIMIT ticks, a read
that still lists this worker for HELD_LIMIT ticks; the count resets only on a successful renewal.
"""

import threading
from unittest import mock

from test_worker_claim_loop_20261029 import hive_worker as worker


def _run_loop(read_answers, ticks, patch_answers=None):
    """Drive ``heartbeat_loop`` for ``ticks`` ticks. Renewal PATCHes answer ``patch_answers(beat)`` (default: 409),
    the confirming GET answers ``read_answers(beat)``. Returns (event_set, blocked_id)."""
    event = threading.Event()
    state = {"beats": 0}

    def http(method, path, body=None, **kwargs):
        if path == "/v1/agents/heartbeat":
            state["beats"] += 1
            if state["beats"] >= ticks:
                worker._running = False
            return 200, {}
        if method == "GET":
            return read_answers(state["beats"])
        if patch_answers is not None:
            return patch_answers(state["beats"])
        return 409, {"detail": "claim changed concurrently; retry"}

    with (
        mock.patch.multiple(
            worker,
            _running=True,
            _urn="urn:worker",
            _current_job_id="job",
            _claim_renewal_blocked_id=None,
            _execution=("job", event),
            HEARTBEAT_INTERVAL=0,
            CLAIM_RENEW_REJECT_LIMIT=3,
            CLAIM_RENEW_HELD_LIMIT=10,
        ),
        mock.patch.dict(worker._claim_renewal_rejections, clear=True),
        mock.patch.object(worker, "heartbeat_metadata", return_value={}),
        mock.patch.object(worker, "_http", side_effect=http),
    ):
        worker.heartbeat_loop()
        return event.is_set(), worker._claim_renewal_blocked_id


HOLDER_IS_ME = (200, {"status": "running", "claimed_by": "urn:worker"})


def test_a_rejection_while_the_bus_still_lists_us_does_not_kill_the_job():
    lost, blocked = _run_loop(lambda beat: HOLDER_IS_ME, ticks=6)
    assert not lost and blocked is None


def test_a_holder_that_stays_us_but_never_renews_is_bounded():
    # a self-consistent stale read must not keep a job running past its lease forever
    lost, blocked = _run_loop(lambda beat: HOLDER_IS_ME, ticks=10)
    assert lost and blocked == "job"


def test_an_unreadable_confirmation_is_tolerated_for_two_ticks():
    lost, blocked = _run_loop(lambda beat: (0, None), ticks=2)
    assert not lost and blocked is None


def test_three_consecutive_inconclusive_rejections_are_a_lost_claim():
    lost, blocked = _run_loop(lambda beat: (503, None), ticks=3)
    assert lost and blocked == "job"


def test_another_holder_is_a_lost_claim_at_once():
    lost, blocked = _run_loop(lambda beat: (200, {"status": "claimed", "claimed_by": "urn:someone-else"}), ticks=1)
    assert lost and blocked == "job"


def test_a_cancelled_job_is_a_lost_claim_at_once():
    lost, blocked = _run_loop(lambda beat: (200, {"status": "cancelled", "claimed_by": "urn:worker"}), ticks=1)
    assert lost and blocked == "job"


def test_a_released_job_is_a_lost_claim_at_once():
    lost, blocked = _run_loop(lambda beat: (200, {"status": "queued", "claimed_by": None}), ticks=1)
    assert lost and blocked == "job"


def test_only_a_successful_renewal_resets_the_count():
    def patch(beat):
        return (200, {}) if beat == 3 else (409, {"detail": "claim changed concurrently; retry"})

    # beats 1-2 rejected (count 2), beat 3 renewed (reset), beats 4-5 rejected again (count 2): never reaches 3
    lost, blocked = _run_loop(lambda beat: (0, None), ticks=5, patch_answers=patch)
    assert not lost and blocked is None


def test_a_listed_holder_read_does_not_reset_the_count():
    def read(beat):
        return HOLDER_IS_ME if beat == 2 else (0, None)

    # beat 1 count 1, beat 2 (holder listed) count 2, beat 3 unreadable count 3 >= REJECT_LIMIT: lost
    lost, blocked = _run_loop(read, ticks=3)
    assert lost and blocked == "job"


def test_limits_are_parsed_tolerantly_and_capped(monkeypatch):
    # a bad value must not stop the worker from starting; a huge one must not disable the safety valve
    monkeypatch.setenv("X_RENEW_LIMIT", "banana")
    assert worker._renew_limit("X_RENEW_LIMIT", 3, 20) == 3
    monkeypatch.setenv("X_RENEW_LIMIT", "999")
    assert worker._renew_limit("X_RENEW_LIMIT", 3, 20) == 20
    monkeypatch.setenv("X_RENEW_LIMIT", "0")
    assert worker._renew_limit("X_RENEW_LIMIT", 3, 20) == 1
    monkeypatch.delenv("X_RENEW_LIMIT")
    assert worker._renew_limit("X_RENEW_LIMIT", 3, 20) == 3
