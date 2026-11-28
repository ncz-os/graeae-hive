"""The engine's lane-B gate must not depend on a repo the row may not carry.

Item 15 (cycle 8) put the owner's lane in the engine, but keyed it on the
lifecycle row's ``repo``. That row's ``repo`` comes from a hint recorded when the
row was first seen, or from the lane whose target is the branch -- it is empty
for a row seen before the hint existed (the one live ``requeue_elsewhere``
decision, ``01a1aa33-032e``, carries no repo in its inputs at all). A lane-B row
in that state would slip past the gate.

The runner ALREADY computes the reliable fact at backfill time from the bus row
itself -- repo, then head branch, then project, then the description prefix
(``exclusion_reason``) -- and stores it as ``lane_b_excluded``. This wires that
fact into ``RowFacts`` and widens the default exclusion set to the three
repositories item 15 names, so the engine and the live floor agree even when the
repo is undetermined.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from hive.cp import bus_client, runner
from hive.cp.disposition import Action, RowFacts, State, Triage, decide

sys.path.insert(0, str(Path(__file__).parent))
from test_runner import FakeBus, _query, _set_mode, bus_rows  # noqa: E402
from test_runner import db as _runner_db  # noqa: E402

NOW = 1_800_000_000.0
UNPRODUCTIVE = dict(author_changed_nothing=True, author_elapsed_s=4488.0, claimed_model="qwen38")
LANE_B = ("riskyeats", "etlantis", "calliope")


def _facts(**over) -> RowFacts:
    base = dict(job_id="j1", state=State.AWAITING_REVIEW, triage=Triage.UNKNOWN, age_min=40)
    base.update(over)
    return RowFacts(**base)


# ── the fact source: all three repositories, by default ────────────────────


@pytest.mark.parametrize("repo", LANE_B)
def test_the_three_owner_repositories_are_excluded_by_default(repo):
    assert bus_client.exclusion_reason({"repo": repo}) == bus_client.LANE_B_REASON


def test_a_description_prefix_still_names_the_repository_when_the_repo_is_unknown():
    row = {
        "repo": "",
        "head_branch": "hv/x",
        "description": "RULES: ...\n\nREPO: calliope ssh://argenas/calliope.git\n",
    }
    assert bus_client.exclusion_reason(row) == bus_client.LANE_B_REASON


# ── the engine honours the fact, not just the column ──────────────────────


@pytest.mark.parametrize("repo", (None, "", "unresolved"))
def test_a_lane_b_fact_refuses_the_requeue_even_without_a_repo(repo):
    d = decide(_facts(repo=repo, lane_b_excluded=True, bus_status="needs-review", **UNPRODUCTIVE))
    assert d.action is Action.WAIT
    assert d.reason.startswith("lane_b_owner:"), d.reason


@pytest.mark.parametrize("repo", (None, ""))
def test_with_no_repo_the_reason_names_the_documented_sentinel(repo):
    from hive.cp.disposition import LANE_B_UNKNOWN

    d = decide(_facts(repo=repo, lane_b_excluded=True, bus_status="needs-review", **UNPRODUCTIVE))
    assert d.reason == f"lane_b_owner: {LANE_B_UNKNOWN} is the owner's lane; no automatic action", d.reason


def test_a_lane_b_fact_refuses_a_daemon_fault_requeue():
    d = decide(
        _facts(
            state=State.AUTHORING,
            triage=Triage.WORKER_DAEMON_FAULT,
            repo=None,
            lane_b_excluded=True,
            bus_status="needs-review",
            claimed_host="h1",
            daemon_fault_evidence={"kind": "cancel_not_acknowledged", "total_cost": 0},
        )
    )
    assert d.action is Action.WAIT
    assert "lane_b" in d.reason


def test_a_row_that_is_not_the_owner_lane_still_requeues():
    d = decide(_facts(repo="mnemos", lane_b_excluded=False, bus_status="needs-review", **UNPRODUCTIVE))
    assert d.action is Action.REQUEUE_ELSEWHERE


def test_the_repo_column_alone_still_refuses():
    d = decide(_facts(repo="etlantis", lane_b_excluded=None, bus_status="needs-review", **UNPRODUCTIVE))
    assert d.action is Action.WAIT
    assert "lane_b" in d.reason


# ── the runner supplies the fact ──────────────────────────────────────────


def test_facts_for_carries_the_lane_b_fact():
    facts = runner.facts_for(
        {
            "job_id": "r1",
            "state": "awaiting_review",
            "entered_at": NOW - 60,
            "status": "needs-review",
            "repo": "",
            "lane_b_excluded": True,
        },
        now=NOW,
    )
    assert facts.lane_b_excluded is True


@pytest.fixture
def db(tmp_path):
    return _runner_db.__wrapped__(tmp_path)


def _decisions(db) -> dict[str, dict]:
    import json

    out = {}
    for job_id, rule, action, _inputs, outcome in _query(
        db,
        "SELECT job_id, rule, action, inputs_json, outcome_json FROM decisions WHERE loop = 'disposition'",
    ):
        out[job_id] = {"rule": rule, "action": action, "outcome": json.loads(outcome or "{}")}
    return out


def test_a_tick_refuses_a_row_whose_repo_is_unknown_but_whose_description_names_it(db):
    _set_mode(db, "disposition", "dry_run")
    row = {
        "id": "lb-unknown",
        # no repo column at all: the lifecycle hint and the lane lookup both
        # answer "" -- only the description says which repository this is.
        "base_branch": "main",
        "status": "needs-review",
        "head_branch": "hv/ty-calliope-thing-20261105",
        "description": "RULES: ...\n\nREPO: calliope ssh://argenas/calliope.git\nBASE: main\n",
        "claimed_model": "qwen38",
        "result": {"commits": [], "files_changed": [], "elapsed_s": 4488, "exit_code": 0},
    }
    with FakeBus(bus_rows() + [row]) as bus:
        runner.tick(connection=runner.sqlite_connection(str(db)), bus_url=bus.url, now=NOW)
    recorded = _decisions(db).get("lb-unknown", {})
    assert recorded.get("action") == "wait", recorded
    assert "lane_b" in recorded.get("rule", ""), recorded
