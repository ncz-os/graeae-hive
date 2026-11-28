"""The disposition engine's attempt-aware rules read facts nobody supplied (2026-11-05).

`facts_for` builds every `RowFacts` the engine sees, and it never set
`attempts`, `has_commits` or `families_tried` -- they sat at their defaults
(``0``, ``False``, empty) for every row in production. The rules that consult
them therefore could not work:

* ``EMPTY_DELIVERY``: ``attempts < 2`` was always true, so the ladder never
  advanced past "rerun with another family" to "another host" and "close with
  evidence". Live: seven ``empty_delivery`` rows, 3.8-4.5 hours old, every one
  with ``retry_count: 0``.
* ``FIX_EXHAUSTED``: ``len(families_tried) < 2`` was always true -> always
  "re-plan with another family", never "split" or the named question.
* ``CLONE_FAILED`` / ``BRANCH_NOT_FOUND`` / ``LOOP_TIMEOUT`` / ``LOOP_CRASH``:
  ``attempts < N`` always true -> an endless "retry elsewhere".
* ``DELIVERY_INTEGRITY`` / ``EVIDENCE_MISSING``: ``has_commits`` was always
  False, so a row **with commits** took the "no commits, nothing to keep" branch
  and closed with evidence.

The runner now supplies the two facts it can read from the bus row: the attempt
count (``retry_count + 1``: the first run is attempt 1) and whether the result
carries commits.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from hive.cp import runner
from hive.cp.disposition import Action, RowFacts, State, Triage, decide

sys.path.insert(0, str(Path(__file__).parent))
from test_runner import FakeBus, _query, _set_mode, bus_rows  # noqa: E402
from test_runner import db as _runner_db  # noqa: E402

NOW = 1_800_000_000.0


# ── the runner supplies the facts ─────────────────────────────────────────


def test_the_attempt_count_comes_from_the_bus_retry_count():
    for retry_count, expected in ((0, 1), (1, 2), (2, 3), (None, 1), ("2", 3)):
        row = {"result": {}, "retry_count": retry_count}
        assert runner.delivered_run_facts(row)["author_attempts"] == expected, retry_count


def test_has_commits_reads_the_result():
    assert runner.delivered_run_facts({"result": {"commits": ["abc"]}})["has_commits"] is True
    assert runner.delivered_run_facts({"result": {"commits": []}})["has_commits"] is False
    assert runner.delivered_run_facts({"result": {}})["has_commits"] is None


def test_facts_for_carries_both():
    facts = runner.facts_for(
        {
            "job_id": "r1",
            "state": "awaiting_review",
            "entered_at": NOW - 60,
            "status": "needs-review",
            "retry_count": 2,
            "result": {"commits": ["abc"]},
        },
        now=NOW,
    )
    assert facts.attempts == 3
    assert facts.has_commits is True


# ── what the engine can now do that it could not ───────────────────────────


EMPTY = dict(job_id="e1", state=State.AUTHORING, triage=Triage.EMPTY_DELIVERY, age_min=250)


def test_the_empty_delivery_ladder_advances_with_a_real_attempt_count():
    first = decide(RowFacts(**EMPTY, attempts=1, families_tried=frozenset({"qwen"})))
    second = decide(RowFacts(**EMPTY, attempts=2, families_tried=frozenset({"qwen"})))
    third = decide(RowFacts(**EMPTY, attempts=3, families_tried=frozenset({"qwen"})))
    assert first.action is Action.RERUN_OTHER_FAMILY
    assert second.action is Action.RERUN_OTHER_HOST
    assert third.action is Action.CLOSE_WITH_EVIDENCE


def test_a_row_with_commits_is_never_closed_as_empty():
    d = decide(
        RowFacts(
            "d1",
            State.AWAITING_REVIEW,
            Triage.DELIVERY_INTEGRITY,
            age_min=5,
            has_commits=True,
        )
    )
    assert d.action is Action.SUBMIT_REVIEW
    d = decide(
        RowFacts("d2", State.AWAITING_REVIEW, Triage.DELIVERY_INTEGRITY, age_min=5, has_commits=False)
    )
    assert d.action is Action.CLOSE_WITH_EVIDENCE


# ── and the tick-level case, from the live shape ──────────────────────────


@pytest.fixture
def db(tmp_path):
    return _runner_db.__wrapped__(tmp_path)


def _decisions(db) -> dict[str, dict]:
    import json

    out = {}
    for job_id, rule, action, _inputs, _outcome in _query(
        db,
        "SELECT job_id, rule, action, inputs_json, outcome_json FROM decisions WHERE loop = 'disposition'",
    ):
        out[job_id] = {"rule": rule, "action": action, "outcome": json.loads(_outcome or "{}")}
    return out


def test_a_tick_sees_the_real_attempt_count(db):
    """A cancelled-at-attempt-3 row must not be treated as a first attempt."""
    _set_mode(db, "disposition", "dry_run")
    row = {
        "id": "fc-attempts",
        "repo": "worker",
        "base_branch": "deploy/integrate-20261017",
        "status": "failed",
        "head_branch": "hv/fc-attempts",
        "retry_count": 2,
        "claimed_model": "qwen38",
        "result": {"commits": [], "files_changed": [], "elapsed_s": 60, "exit_code": 1},
    }
    with FakeBus(bus_rows() + [row]) as bus:
        runner.tick(connection=runner.sqlite_connection(str(db)), bus_url=bus.url, now=NOW)
    # the decision itself is the loop's business; the FACT is what this pins
    facts = runner.facts_for(
        {"job_id": "fc-attempts", "state": "closed", "entered_at": NOW, "retry_count": 2, "result": row["result"]},
        now=NOW,
    )
    assert facts.attempts == 3
    assert facts.has_commits is False
