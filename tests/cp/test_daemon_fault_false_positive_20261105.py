"""A worker/daemon fault is the row's OWN wedge, proven, and only on a dead run.

Live, 2026-11-05 (orchestrator item 6): the disposition loop's ``requeue_elsewhere``
decision ("worker/daemon fault (not an author failure); re-offer elsewhere") was
wrong on 4 of 5 distinct rows. Real texts from the bus (verbatim, trimmed):

* ``01a1a950-2372`` fb65  -- ``no commits on top of base 33ea1dd92538,
  finalizer=too_many_files, worktree still has uncommitted tracked changes; exit
  code 50: [zoder] session ... cancel not confirmed after 2 attempt(s) (daemon did
  not acknowledge session/cancel ...)``
* ``01a1a8eb-5645`` FB138 -- ``finalizer=committed_pushed, worktree still has
  uncommitted tracked changes; exit code 50: ... cancel not confirmed ...``
* ``01a1a882-9863`` riskyeats -- ``finalizer=committed_local_stopped, worktree
  still has uncommitted tracked changes, push rejected: remote branch not found or
  not updated; exit code 143: ... cancel not confirmed ...``
* ``01a1a882-9ace`` riskyeats -- ``finalizer=committed_local_stopped, push
  rejected: ...; exit code 143: ... cancel not confirmed ...``
* ``01a1a974-29a1`` -- a QUEUED row with no result text at all.

``zoder`` prints the ``cancel not confirmed ... daemon did not acknowledge`` line
as routine best-effort CLEANUP on almost every session it abandons, so the line
alone is not the shared-daemon wedge: three of those rows carry a ``finalizer=``
verdict, which means the run reached the author and delivered. Every one of them
was classified ``worker_daemon_fault`` and requeued.

The rule now (operator 2026-11-05):

* the class comes from the row's OWN failure text -- the per-host count may only
  raise confidence (``quarantine_candidate``), never create it;
* a row that is queued, placing or claimed has no failed run to classify, so it
  is never requeued as a daemon fault (a queued row carries no fault fact at all);
* a text that names the author's own outcome (a finalizer verdict, a delivery
  statement, a review verdict, a rejected push) is not a daemon fault;
* and the wedge must be *proven free*: ``total_cost`` 0. A run whose spend is
  unknown or non-zero proves nothing.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from hive.cp import runner
from hive.cp.disposition import daemon_fault_evidence

sys.path.insert(0, str(Path(__file__).parent))
from test_runner import FakeBus, _query, _set_mode, bus_rows  # noqa: E402
from test_runner import db as _runner_db  # noqa: E402
from test_runner_superseded_faults_20261104 import NOW  # noqa: E402


@pytest.fixture
def db(tmp_path):
    return _runner_db.__wrapped__(tmp_path)


# ── the live texts, verbatim ────────────────────────────────────────────────

FB65 = (
    "no commits on top of base 33ea1dd92538, finalizer=too_many_files, worktree still has uncommitted "
    "tracked changes; exit code 50: [zoder] session c1f8c4f0-fe15-4b02-8eeb-51801508aecf cancel not "
    "confirmed after 2 attempt(s) (daemon did not acknowledge session/cancel within 4.99999984s); the "
    "daemon never acknowledged it, but it is still running and this session could not establish that it "
    "was the only user of it, so it was left running"
)
FB138 = (
    "finalizer=committed_pushed, worktree still has uncommitted tracked changes; exit code 50: [zoder] "
    "session 24723c47-1601-4e60-b0e3-b39ef075f3e9 cancel not confirmed after 2 attempt(s) (daemon did "
    "not acknowledge session/cancel within 4.99999996s); the daemon never acknowledged it, but it is "
    "still running and this session could not establish that it was the only user of it"
)
RISKYEATS_A = (
    "finalizer=committed_local_stopped, worktree still has uncommitted tracked changes, push rejected: "
    "remote branch not found or not updated; exit code 143: [zoder] session "
    "b3d81809-de44-4f77-aaef-6e3e0d81d218 cancel not confirmed after 2 attempt(s) (daemon did not "
    "acknowledge session/cancel within 499.99998ms); the daemon never acknowledged it"
)
RISKYEATS_B = (
    "finalizer=committed_local_stopped, push rejected: remote branch not found or not updated; exit "
    "code 143: [zoder] session 2e12d76e-2cbe-4aee-8ba3-5644f405bee9 cancel not confirmed after 2 "
    "attempt(s) (daemon did not acknowledge session/cancel within 499.99996ms); the daemon never "
    "acknowledged it"
)
#: the real wedge: a session the daemon never released, no finalizer, nothing spent.
TRUE_WEDGE = (
    "exit code 20: [zoder] session 5d0aa1e2-c8b9-4f6a-9d38-6f0d0f0d1e11 cancel not confirmed after 2 "
    "attempt(s) (daemon did not acknowledge session/cancel within 4.99999996s); the daemon never "
    "acknowledged it, but it is still running"
)
FALSE_POSITIVES = {
    "01a1a950-2372": FB65,
    "01a1a8eb-5645": FB138,
    "01a1a882-9863": RISKYEATS_A,
    "01a1a882-9ace": RISKYEATS_B,
}


# ── the engine: the text is read, and the wedge must be proven ─────────────


@pytest.mark.parametrize("job_id", sorted(FALSE_POSITIVES))
def test_the_live_false_positive_texts_are_not_daemon_faults(job_id):
    """A text whose finalizer names a delivery is the author's run, not the daemon's."""
    assert daemon_fault_evidence(FALSE_POSITIVES[job_id], total_cost=None) is None
    # the spend is irrelevant: the author's own outcome already disproves the wedge
    assert daemon_fault_evidence(FALSE_POSITIVES[job_id], total_cost=0) is None


def test_the_shared_daemon_wedge_with_zero_cost_is_a_daemon_fault():
    evidence = daemon_fault_evidence(TRUE_WEDGE, total_cost=0)
    assert evidence is not None
    assert evidence["kind"] == "cancel_not_acknowledged"
    assert evidence["total_cost"] == 0


def test_a_cancel_shape_without_a_proven_spend_is_not_a_daemon_fault():
    """Operator 2026-11-05: the wedge is requeued only when nothing was spent."""
    assert daemon_fault_evidence(TRUE_WEDGE, total_cost=None) is None


def test_a_cancel_shape_with_a_spend_is_not_a_daemon_fault():
    assert daemon_fault_evidence(TRUE_WEDGE, total_cost=0.42) is None


def test_a_review_verdict_text_is_never_a_daemon_fault():
    text = "review did not approve; " + TRUE_WEDGE
    assert daemon_fault_evidence(text, total_cost=0) is None


def test_an_empty_text_is_not_a_daemon_fault():
    for text in ("", None, "   "):
        assert daemon_fault_evidence(text, total_cost=0) is None


def test_no_review_chunks_and_session_limit_also_need_a_proven_zero_spend():
    assert daemon_fault_evidence("no review chunks were generated", total_cost=None) is None
    assert daemon_fault_evidence("no review chunks were generated", total_cost=0)["kind"] == "no_review_chunks"
    assert daemon_fault_evidence("session_limit: daemon sessions full", total_cost=None) is None
    assert daemon_fault_evidence("session_limit: daemon sessions full", total_cost=0)["kind"] == "session_limit"


# ── the runner: the class is never created by inference or on a live row ───


def _bus_row(job_id: str, status: str, text: str, *, cost=None, host="h1", repo="worker") -> dict:
    """A bus row in the shape the live false positives had (text in ``result.error``)."""
    result: dict = {}
    if text:
        result["error"] = text
    if cost is not None:
        result["total_cost"] = cost
    return {
        "id": job_id,
        "repo": repo,
        "base_branch": "deploy/integrate-20261017",
        "status": status,
        "head_branch": f"hv/{job_id}-20261105",
        "head_sha": "abc123",
        "claimed_host": host,
        "result": result,
    }


def _decisions(db) -> dict[str, dict]:
    import json

    out = {}
    for job_id, rule, action, inputs, outcome in _query(
        db,
        "SELECT job_id, rule, action, inputs_json, outcome_json FROM decisions WHERE loop = 'disposition'",
    ):
        out[job_id] = {
            "rule": rule,
            "action": action,
            "inputs": json.loads(inputs or "{}"),
            "outcome": json.loads(outcome or "{}"),
        }
    return out


def test_a_queued_row_with_no_result_text_is_never_requeued(db):
    _set_mode(db, "disposition", "dry_run")
    queued = _bus_row("01a1a974-29a1", "queued", "")
    with FakeBus(bus_rows() + [queued]) as bus:
        runner.tick(connection=runner.sqlite_connection(str(db)), bus_url=bus.url, now=NOW)
    decision = _decisions(db).get("01a1a974-29a1", {})
    assert decision.get("action") != "requeue_elsewhere", decision
    assert decision.get("inputs", {}).get("triage_class") != "worker_daemon_fault", decision


def test_a_queued_row_is_never_a_daemon_fault_even_with_the_wedge_text(db):
    """Rule (b): a row that has not died has no failed run to classify."""
    _set_mode(db, "disposition", "dry_run")
    queued = _bus_row("df-q2", "queued", TRUE_WEDGE, cost=0)
    with FakeBus(bus_rows() + [queued]) as bus:
        runner.tick(connection=runner.sqlite_connection(str(db)), bus_url=bus.url, now=NOW)
    decision = _decisions(db).get("df-q2", {})
    assert decision.get("action") != "requeue_elsewhere", decision
    assert decision.get("inputs", {}).get("triage_class") != "worker_daemon_fault", decision


def test_a_claimed_row_is_never_a_daemon_fault(db):
    """Rule (b): claimed/running is in flight, not a failed run."""
    _set_mode(db, "disposition", "dry_run")
    claimed = _bus_row("df-c1", "claimed", TRUE_WEDGE, cost=0)
    with FakeBus(bus_rows() + [claimed]) as bus:
        runner.tick(connection=runner.sqlite_connection(str(db)), bus_url=bus.url, now=NOW)
    decision = _decisions(db).get("df-c1", {})
    assert decision.get("action") != "requeue_elsewhere", decision
    assert decision.get("inputs", {}).get("triage_class") != "worker_daemon_fault", decision


def test_the_live_false_positives_are_never_requeued(db):
    """Rule (c): a row with its own delivery evidence is not a daemon fault."""
    _set_mode(db, "disposition", "dry_run")
    rows = [_bus_row(job_id, "needs-review", text) for job_id, text in sorted(FALSE_POSITIVES.items())]
    with FakeBus(bus_rows() + rows) as bus:
        runner.tick(connection=runner.sqlite_connection(str(db)), bus_url=bus.url, now=NOW)
    recorded = _decisions(db)
    for job_id in FALSE_POSITIVES:
        decision = recorded.get(job_id, {})
        assert decision.get("action") != "requeue_elsewhere", (job_id, decision)
        assert decision.get("inputs", {}).get("triage_class") != "worker_daemon_fault", (job_id, decision)


def test_a_proven_wedge_on_a_stuck_row_still_requeues_elsewhere(db):
    """The rule still does its job on a row that is stuck (item 15)."""
    _set_mode(db, "disposition", "dry_run")
    dead = _bus_row("df-w1", "needs-review", TRUE_WEDGE, cost=0, host="h9")
    with FakeBus(bus_rows() + [dead]) as bus:
        runner.tick(connection=runner.sqlite_connection(str(db)), bus_url=bus.url, now=NOW)
    decision = _decisions(db)["df-w1"]
    assert decision["action"] == "requeue_elsewhere"
    assert decision["inputs"]["triage_class"] == "worker_daemon_fault"
    assert decision["outcome"]["evidence"]["failed_hosts"] == ["h9"]


def test_host_inference_alone_never_creates_the_class(db):
    """Rule (a): two faults on a host must not make a third healthy row a fault."""
    _set_mode(db, "disposition", "dry_run")
    rows = [
        # item 15: a requeue acts only on a row that is actually stuck
        _bus_row("df-w2", "needs-review", TRUE_WEDGE, cost=0, host="h5"),
        _bus_row("df-w3", "needs-review", TRUE_WEDGE, cost=0, host="h5"),
        _bus_row("df-w4", "needs-review", FB65, host="h5"),
    ]
    with FakeBus(bus_rows() + rows) as bus:
        runner.tick(connection=runner.sqlite_connection(str(db)), bus_url=bus.url, now=NOW)
    recorded = _decisions(db)
    assert recorded["df-w2"]["action"] == "requeue_elsewhere"
    # the same host, a row with its own delivery evidence: not a fault. It is
    # not the disposition loop's row at all, so it may record no decision --
    # what matters is that nothing requeues it.
    delivery = recorded.get("df-w4", {})
    assert delivery.get("inputs", {}).get("triage_class") != "worker_daemon_fault", delivery
    assert delivery.get("action") != "requeue_elsewhere", delivery


def test_the_class_is_only_honoured_on_a_dead_run_status():
    """``triage_class``'s status gate, pinned directly.

    The producer only ever writes ``daemon_fault`` onto a row whose bus status
    is a dead run (``runner.DAEMON_FAULT_STATUSES``), so the consumer must not
    invent the class for a row the bus says is still in flight: a queued,
    placing or claimed row that carries an older attempt's fact is left alone
    (operator rule: a queued or claimed row is never requeued).

    A row that records NO status keeps the fact: the lifecycle store's own rows
    have no ``status`` column (see ``runner.lifecycle_rows``), so an absent
    value means "this reader never had one", not "the run is alive".
    """
    for alive in ("queued", "placing", "claimed"):
        assert runner.triage_class({"daemon_fault": True, "status": alive}) is None, alive
        assert runner.triage_class({"daemon_fault": True, "status": f"  {alive}  "}) is None, alive

    for dead in sorted(runner.DAEMON_FAULT_STATUSES):
        assert runner.triage_class({"daemon_fault": True, "status": dead}) == "worker_daemon_fault", dead

    # no status at all (the lifecycle row's own shape): the fact stands
    assert runner.triage_class({"daemon_fault": True}) == "worker_daemon_fault"
    assert runner.triage_class({"daemon_fault": True, "status": None}) == "worker_daemon_fault"
    assert runner.triage_class({"daemon_fault": True, "status": "  "}) == "worker_daemon_fault"

    # and no fault fact: never the class, whatever the status
    assert runner.triage_class({"status": "failed"}) is None
