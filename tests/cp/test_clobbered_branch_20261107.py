"""S18: a branch reset to the target while the delivered head still exists (2026-11-07).

The doctor recovered the lost commits by re-pointing the branch. The control
plane now reads the branch and target tips from the same merge-port check and
asks one named question; a missing fact never fires.
"""

from __future__ import annotations

import asyncio

from hive.cp import disposition, live_mergetrain, runner

HEAD = "b" * 40
TARGET = "a" * 40


def _row(**extra):
    row = {
        "job_id": "j1",
        "state": "closed",
        "status": "failed",
        "repo": "graeae-hive",
        "head_branch": "hv/x",
        "has_commits": True,
        "branch_head": TARGET,
        "target_sha": TARGET,
        "head_sha": HEAD,
    }
    row.update(extra)
    return row


def test_a_clobbered_branch_is_one_question():
    decision = disposition.clobbered_branch_decision(_row())
    assert decision["rule"] == disposition.RULE_CLOBBERED_BRANCH
    assert decision["action"] == "ask_human"
    assert "restore" in decision["question"].lower() or "equals the target" in decision["question"]


def test_missing_or_different_facts_never_fire():
    assert disposition.clobbered_branch_decision(_row(branch_head="c" * 40)) is None
    assert disposition.clobbered_branch_decision(_row(target_sha=TARGET + "0")) is None
    assert disposition.clobbered_branch_decision(_row(head_sha=TARGET)) is None
    assert disposition.clobbered_branch_decision(_row(has_commits=False)) is None
    assert disposition.clobbered_branch_decision(_row(repo="calliope")) is None


def test_the_tick_emits_the_question(tmp_path):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            decisions, _reason = await runner.decide_disposition(conn, [_row()], now=1_794_000_000.0)
            return decisions

    decisions = asyncio.run(scenario())
    assert decisions and decisions[0]["rule"] == disposition.RULE_CLOBBERED_BRANCH
    assert decisions[0]["action"] == "ask_human"


class Port:
    def current(self, repo, branch):
        return TARGET

    def is_ancestor(self, repo, ancestor, descendant):
        return True


def test_the_branch_tip_is_recorded_even_when_it_equals_the_target(monkeypatch):
    runner._BRANCH_TIPS.clear()
    runner._UNMERGED_CACHE.clear()
    monkeypatch.setenv("HIVE_CP_SUPERSEDED_FROM_PORT", "1")
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: Port())
    out = runner._delivered_unmerged_sync([("graeae-hive", "hv/x", "main")], 1000.0)
    assert out[("graeae-hive", "hv/x", "main")][0] is False
    assert runner._BRANCH_TIPS[("graeae-hive", "hv/x")][1] == TARGET
