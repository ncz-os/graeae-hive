"""Dead-letter rows have a disposition rule and live executors (2026-11-07, item 11).

The doctor removed or resubmitted dead-letter rows. The control plane now decides
the same cases, and the third one the doctor handled too: a transient
infrastructure failure is resubmitted WHILE the submitter's retry budget
allows another attempt, and re-tagged ``dlq_needs_review`` once that budget is
spent (it is never re-run on the submitter's behalf); a permanently
unschedulable decline is removed; anything unrecognised is re-tagged. Lane B is
never touched, and the purge endpoint's operator grant is the removal gate.

Rewritten 2026-11-08 (doctor retirement port): the previous version asserted
``None`` for an exhausted budget, which is how the bug this file exists to
catch stayed green.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import disposition, live_registry, runner


def _row(**extra):
    row = {
        "job_id": "j1",
        "state": "closed",
        "status": "dead-letter",
        "repo": "graeae-hive",
        "max_retries": 2,
        "retry_count": 0,
        "failure_text": "connection reset by peer",
    }
    row.update(extra)
    return row


def test_a_transient_failure_is_resubmitted_while_budget_allows():
    decision = disposition.dead_letter_decision(_row())
    assert decision.action == disposition.ACT_RESUBMIT_DEAD_LETTER
    assert decision.rule == disposition.RULE_DEAD_LETTER
    assert decision.inputs["reason"] == "transient-infra-failure"
    assert decision.evidence["transient"] == "connection reset"
    assert decision.evidence["retry_budget"] == {"max_retries": 2, "retry_count": 0}


def test_a_transient_failure_with_a_spent_budget_needs_review_not_a_resubmit():
    for extra in ({"max_retries": 0}, {"max_retries": 2, "retry_count": 2}, {"max_retries": 3, "retry_count": 5}):
        decision = disposition.dead_letter_decision(_row(**extra))
        assert decision.action == disposition.ACT_DLQ_NEEDS_REVIEW, extra
        assert decision.inputs["reason"].startswith("retry-budget-exhausted"), extra


def test_an_unreadable_budget_is_resubmitted_and_never_lists_a_none_budget():
    # _retry_budget answers None when the fields are missing OR unreadable, and
    # ``_retry_budget_left`` treats that as "not a refusal" -- so the evidence
    # must carry a null budget, never ``list(None)`` (a TypeError in the old code).
    for extra in ({"max_retries": None, "retry_count": None}, {"max_retries": "lots"}, {"max_retries": "2", "retry_count": ""}):
        decision = disposition.dead_letter_decision(_row(**extra))
        assert decision.action == disposition.ACT_RESUBMIT_DEAD_LETTER, extra
        assert decision.evidence["retry_budget"] is None, extra


def test_an_unschedulable_decline_is_removed():
    decision = disposition.dead_letter_decision(
        _row(failure_text="no_workspace_for_kind: no workspace for this kind")
    )
    assert decision.action == disposition.ACT_REMOVE_DEAD_LETTER
    assert decision.inputs["reason"].startswith("unschedulable:")


def test_no_retry_budget_is_never_resubmitted():
    assert disposition.dead_letter_decision(_row(max_retries=0)).action == disposition.ACT_DLQ_NEEDS_REVIEW
    assert disposition.dead_letter_decision(_row(max_retries=-1)).action == disposition.ACT_DLQ_NEEDS_REVIEW
    assert (
        disposition.dead_letter_decision(_row(max_retries=2, retry_count=2)).action
        == disposition.ACT_DLQ_NEEDS_REVIEW
    )


def test_unclassified_failure_needs_review_rather_than_guessing():
    decision = disposition.dead_letter_decision(_row(failure_text="review verdict rejected"))
    assert decision.action == disposition.ACT_DLQ_NEEDS_REVIEW
    assert decision.inputs["reason"] == "unclassified"


def test_lane_b_is_never_touched():
    assert disposition.dead_letter_decision(_row(repo="riskyeats")) is None
    assert disposition.dead_letter_decision(_row(lane_b_excluded=True)) is None


def test_the_disposition_tick_emits_the_rule(tmp_path):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            decisions, _reason = await runner.decide_disposition(conn, [_row()], now=1_794_000_000.0)
            return decisions

    decisions = asyncio.run(scenario())
    assert decisions and decisions[0]["action"] == disposition.ACT_RESUBMIT_DEAD_LETTER
    assert decisions[0]["rule"] == disposition.RULE_DEAD_LETTER


class Client:
    def __init__(self):
        self.calls = []

    def requeue(self, job_id, reason, failed_hosts=()):
        self.calls.append(("requeue", job_id, reason))
        return {"ok": True}

    def purge_dead_letter(self, job_id, reason):
        self.calls.append(("purge", job_id, reason))
        return {"ok": True}


def test_the_handlers_call_the_bus_and_refuse_lane_b():
    client = Client()
    entry = {"job_id": "j1", "rule": disposition.RULE_DEAD_LETTER, "inputs": {}, "outcome": {}}
    assert live_registry.resubmit_dead_letter(client, entry, _row())["ok"] is True
    assert live_registry.remove_dead_letter(client, entry, _row())["ok"] is True
    assert client.calls == [("requeue", "j1", disposition.RULE_DEAD_LETTER), ("purge", "j1", disposition.RULE_DEAD_LETTER)]
    with pytest.raises(live_registry.Refused) as exc:
        live_registry.resubmit_dead_letter(client, entry, _row(repo="calliope"))
    assert str(exc.value) == "lane_b_excluded"
    with pytest.raises(live_registry.Refused) as exc:
        live_registry.remove_dead_letter(client, entry, _row(status="done"))
    assert str(exc.value) == "not_dead_letter"


def test_the_handlers_are_registered():
    for action in (
        disposition.ACT_RESUBMIT_DEAD_LETTER,
        disposition.ACT_REMOVE_DEAD_LETTER,
        disposition.ACT_DLQ_NEEDS_REVIEW,
    ):
        assert live_registry.handler_for("disposition", action) is not None


class ReclassifyClient(Client):
    def __init__(self):
        super().__init__()
        self.reclassed = []

    def reclassify(self, job_ids, status, reason):
        self.reclassed.append((list(job_ids), status, reason))
        return {"ok": True}


def test_the_review_handler_retags_and_never_reruns_or_purges():
    client = ReclassifyClient()
    entry = {"job_id": "j1", "rule": disposition.RULE_DEAD_LETTER, "inputs": {}, "outcome": {}}
    assert live_registry.mark_dead_letter_needs_review(client, entry, _row(max_retries=0))["ok"] is True
    assert client.reclassed == [(["j1"], "failed", disposition.RULE_DEAD_LETTER)]
    assert client.calls == []  # no requeue, no purge: a human decides
    with pytest.raises(live_registry.Refused) as exc:
        live_registry.mark_dead_letter_needs_review(client, entry, _row(repo="https://git/riskyeats.git"))
    assert str(exc.value) == "lane_b_excluded"


def test_the_review_path_is_what_the_tick_emits_for_a_spent_budget(tmp_path):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            decisions, _reason = await runner.decide_disposition(
                conn, [_row(max_retries=0)], now=1_794_000_000.0
            )
            return decisions

    decisions = asyncio.run(scenario())
    assert decisions and decisions[0]["action"] == disposition.ACT_DLQ_NEEDS_REVIEW
    assert decisions[0]["evidence"]["retry_budget"] == {"max_retries": 0, "retry_count": 0}
    assert decisions[0]["inputs"]["evidence"] == decisions[0]["evidence"]
