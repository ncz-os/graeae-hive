"""A failed row's question is never parked as a transient reviewer outage (2026-11-12).

Live 2026-11-12 15:15Z: 49 disposition decisions in 30 minutes were ``transient_retry:reviewer_unavailable``
waits, 43 of them on FAILED rows: ``orphan_failure:provider_failed:needs_human`` (13),
``supervisor_no_doctor_next`` (20), ``orphan_failure:review_too_large:needs_human`` (5) and others. The worker
writes ``final_verdict = reviewer_unavailable`` on every failed build ("the loop stopped before a verdict"),
the lifecycle keeps it as a fact, and :func:`hive.cp.remedy_tick.defer_transient_asks` read that fact as a
reviewer that would answer later. The failed-row stage had already classified the row from the bus record
(provider fault, diff too large, ...), so the question was parked for ever: nothing retries a ``wait``, the
decision logic never escalated it, and its deadline default never closed the row.

* a terminal row's (failed / cancelled / dead-letter) ``final_verdict`` is not a transient class;
* an ``orphan_failure:<class>:...`` question is deferred only when ``<class>`` itself is transient;
* a delivered row awaiting review keeps the deferral (a reviewer outage there does clear on its own).
"""

from __future__ import annotations

import pytest

from hive.cp import class_remedy as cr
from hive.cp import remedy_tick

NOW = 1_800_000_000.0


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for name in (cr.TRANSIENT_ENV, cr.BACKOFF_ENV, cr.MODE_ENV):
        monkeypatch.delenv(name, raising=False)


def _ask(job_id, rule):
    return {
        "job_id": job_id,
        "rule": rule,
        "action": "ask_human",
        "tier": "needs_approval",
        "outcome": {"human": "operator", "question": "q"},
    }


def _failed_row(job_id):
    # the lifecycle facts of a failed fix-round attempt (live 01a1cc7a): the worker's generic label
    return {
        "job_id": job_id,
        "state": "closed",
        "status": "failed",
        "triage_class": None,
        "final_verdict": "reviewer_unavailable",
        "entered_at": NOW - 1000,
    }


def test_an_orphan_question_about_a_failed_row_is_not_parked_as_a_reviewer_outage():
    rows = [_failed_row("f1")]
    asks = [_ask("f1", "orphan_failure:provider_failed:needs_human")]
    out, deferred = remedy_tick.defer_transient_asks(asks, rows, now=NOW)
    assert deferred == 0
    assert out == asks


def test_a_supervisor_question_about_a_failed_row_is_not_parked_either():
    rows = [_failed_row("f2")]
    asks = [_ask("f2", "supervisor_no_doctor_next")]
    out, deferred = remedy_tick.defer_transient_asks(asks, rows, now=NOW)
    assert deferred == 0
    assert out[0]["action"] == "ask_human"


def test_a_terminal_row_whose_recorded_failure_reason_is_transient_still_waits():
    row = {**_failed_row("f3"), "final_verdict": None, "failure_reason": "review_busy"}
    out, deferred = remedy_tick.defer_transient_asks([_ask("f3", "unknown")], [row], now=NOW)
    assert deferred == 1
    assert out[0]["rule"] == "transient_retry:review_busy"


def test_an_orphan_question_whose_own_class_is_transient_still_waits():
    rows = [_failed_row("f4")]
    out, deferred = remedy_tick.defer_transient_asks(
        [_ask("f4", "orphan_failure:reviewer_unavailable:needs_human")], rows, now=NOW
    )
    assert deferred == 1
    assert out[0]["action"] == "wait"


def test_a_delivered_row_awaiting_review_keeps_the_deferral():
    row = {
        "job_id": "d1",
        "state": "awaiting_review",
        "status": "needs-review",
        "triage_class": "unknown",
        "final_verdict": "reviewer_unavailable",
        "entered_at": NOW - 1000,
    }
    out, deferred = remedy_tick.defer_transient_asks([_ask("d1", "supervisor_no_doctor_next")], [row], now=NOW)
    assert deferred == 1
    assert out[0]["rule"] == "transient_retry:reviewer_unavailable"
