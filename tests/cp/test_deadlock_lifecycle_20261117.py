"""Bounded policy handoffs, with external owners kept explicit.

These are policy/clock tests, not a claim that a human, unavailable worker,
or disabled live executor can be forced to complete within a deadline.
"""

import asyncio
from dataclasses import dataclass

import pytest

from hive.cp import disposition as d
from hive.cp import lifecycle, review_timers, runner


@dataclass
class Clock:
    now: float = 1_800_000_000.0

    def advance(self, seconds):
        self.now += seconds


@pytest.mark.parametrize("state", [s for s in d.State if s not in (d.State.CLOSED, d.State.DEPLOYED)])
def test_every_nonterminal_state_has_bounded_exit_handoff(state):
    clock = Clock()
    entered = clock.now
    owner, timeout = d.OWNERSHIP[state]
    assert owner in d.Loop
    assert set(lifecycle.LIFECYCLE_STATES) <= {s.value for s in d.OWNERSHIP}
    for _tick in range(3):
        facts = d.RowFacts("job", state, d.Triage.UNKNOWN, age_min=(clock.now - entered) / 60)
        decision = d.decide(facts)
        assert decision.owner in d.Loop
        if decision.action != d.Action.WAIT:
            if decision.action == d.Action.ASK_HUMAN:
                assert decision.human and decision.question
            assert decision.waiting_for and decision.escalate_at_min >= 0
            break
        clock.advance((timeout + 1) * 60)
    else:
        pytest.fail(f"{state} has no bounded policy exit")


def test_protected_lane_exit_remains_external_even_after_timeout():
    clock = Clock()
    for _tick in range(3):
        decision = d.decide(
            d.RowFacts(
                "job",
                d.State.LANE_B_HOLD,
                d.Triage.UNKNOWN,
                repo="riskyeats",
                age_min=clock.now / 60,
            )
        )
        assert decision.action == d.Action.WAIT
        assert decision.reason.startswith("lane_b_owner:")
        clock.advance(86400)


def test_refresh_does_not_restart_lifecycle_deadline(tmp_path):
    async def check():
        clock = Clock()
        entered = clock.now
        async with runner.sqlite_connection(str(tmp_path / "clock.db")) as conn:
            await runner.ensure_schema(conn)
            for _tick in range(3):
                await runner.backfill_lifecycle(conn, [{"id": "job", "status": "queued"}], now=clock.now)
                cursor = await conn.execute("SELECT entered_at, escalate_at, owner FROM lifecycle WHERE job_id = 'job'")
                stamp, deadline, owner = await cursor.fetchone()
                assert stamp == entered
                assert deadline == entered + d.OWNERSHIP[d.State.QUEUED][1] * 60
                assert owner == "placer"
                clock.advance(3600)

    asyncio.run(check())


def test_review_holder_releases_at_ttl_with_fake_clock():
    clock = Clock()
    entered = clock.now
    child = {"id": "child", "kind": "review:repo", "status": "claimed", "claimed_at": entered}
    cfg = review_timers.Config(ttl_s=60, awaiting_max_s=60)
    observed = []
    for _tick in range(3):
        timers = review_timers.parent_timers(
            {"id": "parent"},
            [child],
            now=clock.now,
            cfg=cfg,
            entered_at=entered,
        )
        observed.append((timers.live_child, timers.stale))
        clock.advance(61)
    assert observed == [("child", False), ("", True), ("", True)]
