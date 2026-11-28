"""One disposition tick runs all three per-tick blocks (2026-11-08, ORDERS 03:40Z).

The dead-letter, unpushed-redo and clobbered-branch rules each have their own
per-tick cap. Merging them into one loop must not let one block consume the
tick: a tick with one row of each kind emits one decision from each.
"""

from __future__ import annotations

import asyncio

from hive.cp import disposition, runner


def _dead_letter():
    return {
        "job_id": "dl-1",
        "state": "closed",
        "status": "dead-letter",
        "repo": "graeae-hive",
        "head_branch": "hv/dl",
        "max_retries": 2,
        "retry_count": 0,
        "failure_text": "connection reset by peer",
    }


def _unpushed():
    return {
        "job_id": "ur-1",
        "state": "closed",
        "status": "failed",
        "repo": "graeae-hive",
        "head_branch": "hv/ur",
        "base_branch": "main",
        "head_sha": "a" * 40,
        "pushed": False,
        "has_commits": True,
        "kind": "build:zeroclaw",
    }


def _clobbered():
    return {
        "job_id": "cb-1",
        "state": "closed",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/cb",
        "has_commits": True,
        "branch_head": "b" * 40,
        "target_sha": "b" * 40,
        "head_sha": "c" * 40,
    }


def test_one_tick_emits_dead_letter_unpushed_and_clobbered(tmp_path):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            return await runner.decide_disposition(
                conn, [_dead_letter(), _unpushed(), _clobbered()], now=1_794_000_000.0
            )

    decisions, _reason = asyncio.run(scenario())
    rules = {d["rule"] for d in decisions}
    assert disposition.RULE_DEAD_LETTER in rules, decisions
    assert disposition.RULE_UNPUSHED_HEAD in rules, decisions
    assert disposition.RULE_CLOBBERED_BRANCH in rules, decisions
    # each row is decided once
    assert len(decisions) == 3, decisions
