"""The runner records the freebuff lineage question whichever loop owns the state."""

import asyncio

from hive.cp.disposition import FREEBUFF_LINEAGE_RULE
from hive.cp.runner import decide_disposition, sqlite_connection

_TRAILER_TEXT = "attribution violation: ai_attribution_trailer on 2 commits; the worker could not strip it"


def _row(job_id, state, head_branch, failure_text=_TRAILER_TEXT):
    return {
        "job_id": job_id,
        "state": state,
        "entered_at": 1000.0,
        "triage_class": None,
        "review_rounds": 0,
        "head_branch": head_branch,
        "failure_text": failure_text,
        "submitter": "",
    }


def _decide(rows):
    async def go():
        async with sqlite_connection(":memory:") as conn:
            return await decide_disposition(conn, rows, now=1060.0)

    return asyncio.run(go())


def test_freebuff_lineage_question_is_recorded_for_reviewer_owned_rows():
    decisions, reason = _decide(
        [
            _row("fb1", "awaiting_review", "freebuff/topic-x"),
            _row("fb2", "closed", "freebuff/topic-y"),
            _row("hv1", "awaiting_review", "hv/topic-x"),
        ]
    )
    assert reason is None
    by_job = {d["job_id"]: d for d in decisions}
    assert by_job["fb1"]["rule"] == FREEBUFF_LINEAGE_RULE and by_job["fb1"]["action"] == "ask_human"
    assert by_job["fb1"]["outcome"]["human"] == "extraction"
    assert by_job["fb2"]["rule"] == FREEBUFF_LINEAGE_RULE
    # the non-freebuff attribution row stays the reviewer loop's business
    assert "hv1" not in by_job
