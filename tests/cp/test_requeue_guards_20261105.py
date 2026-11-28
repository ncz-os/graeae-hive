"""A requeue rule must act only on a row that is stuck and not the owner's (2026-11-05).

Orchestrator item 15 (HIGH, blocks the live canary), read off the deployed
``3335ec1`` decisions: ``route_unproductive`` fired (a) on a **lane-B** row
(``01a1a87c-8e6c``, repo riskyeats), (b) on rows that are not stuck
(``01a1a974-0f2a`` status queued, ``01a1a973-d185`` status failed), while the
intended target is a ``needs-review``/exit-50 row (``01a1a33-032e``). Four
``worker_daemon_fault`` decisions sat on rows already ``cancelled`` (one
etlantis, lane B).

The two rules the operator's ask applies to are the two that return
``requeue_elsewhere``: ``route_unproductive`` and ``worker_daemon_fault``. Every
one of them now:

1. returns NO action for a lane-B repo (``riskyeats``, ``etlantis``,
   ``calliope``) -- in the ENGINE, not only through the live-mode floor, so a
   dry run cannot advertise an action on the owner's work either;
2. acts only on a row that is actually stuck: bus status ``claimed`` or
   ``needs-review``. ``queued``, ``failed``, ``cancelled`` and a missing status
   answer NO action.

"No action" is a ``wait`` owned by the disposition loop with a reason naming the
gate, so the decision is still visible and nothing moves.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from hive.cp import runner
from hive.cp.disposition import Action, Loop, RowFacts, State, Triage, decide

sys.path.insert(0, str(Path(__file__).parent))
from test_runner import FakeBus, _query, _set_mode, bus_rows  # noqa: E402
from test_runner import db as _runner_db  # noqa: E402

NOW = 1_800_000_000.0
LANE_B = ("riskyeats", "etlantis", "calliope")

UNPRODUCTIVE = dict(author_changed_nothing=True, author_elapsed_s=4488.0, claimed_model="qwen38")
NOISE_TAIL = (
    "[zoder] session 1 cancel not confirmed after 2 attempt(s) "
    "(daemon did not acknowledge session/cancel within 4.9s)\n"
    "zoder: error: loop ended unresolved after 1 iteration(s)\n"
)
CLEANUP = dict(
    delivered_remote_verified=True,
    final_verdict="comment",
    output_tail=NOISE_TAIL,
)


def _facts(**over) -> RowFacts:
    base = dict(job_id="j1", state=State.CLOSED, triage=Triage.UNKNOWN, age_min=40)
    base.update(over)
    return RowFacts(**base)


# ── 1. lane B is never acted on, whatever the facts say ────────────────────


@pytest.mark.parametrize("repo", LANE_B)
def test_an_unproductive_lane_b_row_is_not_requeued(repo):
    d = decide(_facts(bus_status="needs-review", repo=repo, **UNPRODUCTIVE))
    assert d.action is Action.WAIT
    assert "lane_b" in d.reason, d.reason


@pytest.mark.parametrize("repo", LANE_B)
def test_a_daemon_fault_on_a_lane_b_row_is_not_requeued(repo):
    d = decide(
        _facts(
            state=State.AUTHORING,
            triage=Triage.WORKER_DAEMON_FAULT,
            bus_status="needs-review",
            repo=repo,
            claimed_host="h1",
            daemon_fault_evidence={"kind": "cancel_not_acknowledged", "total_cost": 0},
        )
    )
    assert d.action is Action.WAIT
    assert "lane_b" in d.reason


@pytest.mark.parametrize("repo", LANE_B)
def test_a_delivered_lane_b_row_is_not_sent_to_review_by_the_engine(repo):
    """Even the review-flow action stays out of the owner's lane here."""
    d = decide(_facts(bus_status="needs-review", repo=repo, **CLEANUP))
    assert d.action is Action.WAIT
    assert "lane_b" in d.reason


def test_a_lane_b_repo_is_matched_case_insensitively_and_with_a_path():
    for repo in ("RiskyEats", "riskyeats", "team/etlantis", "Calliope"):
        d = decide(_facts(bus_status="needs-review", repo=repo, **UNPRODUCTIVE))
        assert d.action is Action.WAIT, repo
        assert "lane_b" in d.reason, repo


# ── 2. only a STUCK row is requeued ────────────────────────────────────────


@pytest.mark.parametrize("status", ["queued", "failed", "cancelled", "closed", "", None])
def test_an_unproductive_row_that_is_not_stuck_is_not_requeued(status):
    d = decide(_facts(bus_status=status, repo="graeae-hive", **UNPRODUCTIVE))
    assert d.action is not Action.REQUEUE_ELSEWHERE, status


@pytest.mark.parametrize("status", ["queued", "failed", "cancelled", "closed", "", None])
def test_a_daemon_fault_row_that_is_not_stuck_is_not_requeued(status):
    d = decide(
        _facts(
            state=State.AUTHORING,
            triage=Triage.WORKER_DAEMON_FAULT,
            bus_status=status,
            repo="graeae-hive",
            claimed_host="h1",
            daemon_fault_evidence={"kind": "cancel_not_acknowledged", "total_cost": 0},
        )
    )
    assert d.action is not Action.REQUEUE_ELSEWHERE, status


@pytest.mark.parametrize("status", ["claimed", "needs-review"])
def test_a_stuck_unproductive_row_is_still_requeued(status):
    state = State.AUTHORING if status == "claimed" else State.AWAITING_REVIEW
    d = decide(_facts(state=state, bus_status=status, repo="graeae-hive", **UNPRODUCTIVE))
    assert d.action is Action.REQUEUE_ELSEWHERE
    assert d.evidence["avoid_models"] == ["qwen38"]


@pytest.mark.parametrize("status", ["claimed", "needs-review"])
def test_a_stuck_daemon_fault_row_is_still_requeued(status):
    d = decide(
        _facts(
            state=State.AUTHORING,
            triage=Triage.WORKER_DAEMON_FAULT,
            bus_status=status,
            repo="graeae-hive",
            claimed_host="h1",
            daemon_fault_evidence={"kind": "cancel_not_acknowledged", "total_cost": 0},
        )
    )
    assert d.action is Action.REQUEUE_ELSEWHERE
    assert d.evidence["failed_hosts"] == ["h1"]


def test_the_wait_names_why_it_did_not_act():
    # A row the review flow still owns (non-terminal state) whose bus status says
    # failed: the engine must not requeue it and must say which gate stopped it.
    d = decide(
        _facts(state=State.AWAITING_REVIEW, bus_status="failed", repo="graeae-hive", **UNPRODUCTIVE)
    )
    assert d.action is Action.WAIT
    assert "not_stuck" in d.reason, d.reason
    assert d.owner is Loop.DISPOSITION


# ── 3. the runner supplies the repo, and the tick records the wait ─────────


def test_facts_for_carries_the_lifecycle_rows_repo():
    facts = runner.facts_for(
        {"job_id": "r1", "state": "closed", "entered_at": NOW - 60, "repo": "riskyeats", "status": "failed"},
        now=NOW,
    )
    assert facts.repo == "riskyeats"


@pytest.fixture
def db(tmp_path):
    return _runner_db.__wrapped__(tmp_path)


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


def _row(job_id: str, repo: str, *, status: str = "needs-review") -> dict:
    return {
        "id": job_id,
        "repo": repo,
        "base_branch": "main",
        "status": status,
        "head_branch": f"hv/{job_id}",
        "head_sha": "abc123",
        "claimed_model": "qwen38",
        "result": {
            "commits": [],
            "files_changed": [],
            "elapsed_s": 4488,
            "exit_code": 0,
        },
    }


def test_a_tick_requeues_the_worker_row_and_only_waits_on_the_owner_lane(db):
    _set_mode(db, "disposition", "dry_run")
    rows = [_row("rg-lane-b", "riskyeats"), _row("rg-worker", "graeae-hive")]
    with FakeBus(bus_rows() + rows) as bus:
        runner.tick(connection=runner.sqlite_connection(str(db)), bus_url=bus.url, now=NOW)
    recorded = _decisions(db)
    assert recorded["rg-lane-b"]["action"] == "wait", recorded["rg-lane-b"]
    assert "lane_b" in recorded["rg-lane-b"]["rule"], recorded["rg-lane-b"]
    assert recorded["rg-worker"]["action"] == "requeue_elsewhere", recorded["rg-worker"]
