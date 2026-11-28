"""S4 arbitration stays an owner question, asked once (rows 8 and 30, 2026-11-11).

The doctor's S4 (``doctor_scenarios.detect_false_findings``) sent a
request_changes verdict to a second-family model for arbitration -- the one
scenario in the catalog that needed a model. The loops never run a model
automatically: the reviewer loop's convergence cap turns the same situation
into ONE ``ask_human`` to the repo owner, recorded as a decision the bus serves
on ``/v1/cp/questions`` (the latest decision per loop and job), never a log
line and never an executable action. The first block pins the doctor's
decision; the rest pins the loop's.
"""

from __future__ import annotations

import asyncio

from hive.cp import live_registry, reviewer, runner
from hive.workers import doctor_scenarios as ds

NOW = 1_794_600_000.0
HEAD = "1" * 40


def _row():
    return {"id": "p1", "head_branch": "hv/x", "result": {"head_sha": HEAD, "commits": [HEAD]}}


def _child(**result):
    base = {
        "verdict": {"reviewers": [{"model": "muse-spark-1.3-contributor", "verdict": "request_changes"}]},
        "findings": ["high: the retry loop never terminates", "low: typo"],
        "head_sha": HEAD,
    }
    base.update(result)
    return {"id": "c1", "kind": "review:build:zeroclaw", "parent_job_id": "p1", "status": "done", "result": base}


# ---------------------------------------------------------------------------
# The doctor (characterisation)
# ---------------------------------------------------------------------------


def test_the_doctor_arbitrated_a_request_changes_verdict_with_a_model():
    decision = ds.detect_false_findings(_row(), [_child()], {}, {})
    assert decision is not None
    assert decision.scenario == "S4" and decision.action == "arbitrate" and decision.needs_model is True
    assert decision.evidence["child_id"] == "c1"
    assert "ARBITRATION (read-only)" in decision.brief


def test_the_doctor_arbitrated_once_and_never_a_refused_or_approving_child():
    assert ds.detect_false_findings(_row(), [_child(arbitration="verified")], {}, {}) is None
    approve = _child(verdict={"reviewers": [{"model": "m", "verdict": "approve"}]})
    assert ds.detect_false_findings(_row(), [approve], {}, {}) is None
    refused = _child()
    refused["status"] = "failed"
    assert ds.detect_false_findings(_row(), [refused], {}, {}) is None


# ---------------------------------------------------------------------------
# The loop
# ---------------------------------------------------------------------------

FINDINGS = [{"severity": "high", "text": "the retry loop never terminates"}]


def test_at_the_review_cap_a_blocking_finding_is_one_owner_question():
    out = reviewer.review_convergence(
        3, FINDINGS, verdict="request_changes", max_rounds=3, job_id="p1", head_branch="hv/x", repo_owner="operator"
    )
    assert out.action == reviewer.ACT_ASK_HUMAN
    assert out.human == "operator"
    assert (
        out.question == "p1: 3 rounds, high finding still open after the review cap (3); merge anyway, split, or close?"
    )


def test_below_the_cap_the_fix_round_stays_on_the_same_branch_and_no_model_arbitrates():
    out = reviewer.review_convergence(1, FINDINGS, verdict="request_changes", max_rounds=3, head_branch="hv/x")
    assert out.action == reviewer.ACT_FIX_ROUND and out.branch == "hv/x"


def test_the_question_is_never_an_executable_action():
    assert live_registry.handler_for("reviewer", reviewer.ACT_ASK_HUMAN) is None
    assert live_registry.handler_for("disposition", reviewer.ACT_ASK_HUMAN) is None
    assert "arbitrate" not in {a for verbs in live_registry.HANDLERS.values() for a in verbs}


def _ask(job_id="p1"):
    return {
        "job_id": job_id,
        "rule": reviewer.RULE_CONVERGENCE,
        "action": reviewer.ACT_ASK_HUMAN,
        "tier": "approval",
        "inputs": {"rounds": 3, "worst": "high"},
        "outcome": {
            "question": "p1: 3 rounds, high finding still open after the review cap (3); merge anyway, split, or close?"
        },
    }


def test_the_same_question_is_recorded_once_across_ticks(tmp_path):
    """The recorder dedups (job, rule, action) against the latest run: a repeated ask is one question."""
    db = str(tmp_path / "cp.db")

    async def record(now):
        async with runner.sqlite_connection(db) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            return await runner.record_decisions(
                conn, "reviewer", [_ask()], now=now, budget=100, used=0, window_start=now
            )

    asyncio.run(record(NOW))
    asyncio.run(record(NOW + 180))
    asyncio.run(record(NOW + 360))
    import sqlite3

    conn = sqlite3.connect(db)
    try:
        asked = conn.execute(
            "SELECT COUNT(*) FROM decisions WHERE job_id = 'p1' AND rule = ? AND action = ?",
            (reviewer.RULE_CONVERGENCE, reviewer.ACT_ASK_HUMAN),
        ).fetchone()[0]
    finally:
        conn.close()
    assert asked == 1
