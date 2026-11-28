"""The watchdog must not discard questions belonging to another loop."""

import asyncio

import pytest

from hive.cp import runner


@pytest.mark.parametrize("state", ["awaiting_review", "verifying"])
def test_timed_out_owner_gets_a_question(state):
    row = {"job_id": "stuck", "state": state, "entered_at": 1, "repo": "graeae-hive", "triage_class": "unknown"}
    decisions, _ = asyncio.run(runner.decide_disposition(None, [row], now=1_000_000))
    assert decisions
    assert decisions[0]["action"] == "ask_human"
    assert decisions[0]["outcome"]["question"]


def test_young_review_remains_owned_by_reviewer():
    row = {"job_id": "young", "state": "awaiting_review", "entered_at": 100, "repo": "graeae-hive"}
    decisions, _ = asyncio.run(runner.decide_disposition(None, [row], now=101))
    assert decisions == []
