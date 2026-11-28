"""Protection-violation remediation is a control-plane loop action (doctor port, item 12).

The retired doctor's ``handle_protection_violation`` purged a failed attempt
that had touched another session's checkout and re-dispatched the work to
another host, never to the offending one, capped per original job. The port must
keep every safety property:

* the predicate is the doctor's, EXACT: a ``failure_reason`` that is the token,
  or the doctor's own marker sentence -- a row that merely mentions
  ``protection_violation`` in unrelated text is not a violation;
* only a finished, empty attempt is remediated: a live row, a row with commits,
  the owner's lane and a row with no real violation all answer ``None``;
* with no provable offending host the handler purges but never re-dispatches;
* the loop's allow-list still gates the action even though the handler exists.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import bus_client, disposition, live_executor, live_registry, runner


def _row(**extra):
    row = {
        "job_id": "j1",
        "status": "failed",
        "repo": "graeae-hive",
        "claimed_by": "urn:agent:codex:ncz-biham-1109:sess-7",
        "error": "driver modified another session's checkout: /home/ncz/hive-workspaces/other-job",
        "has_commits": False,
    }
    row.update(extra)
    return row


def test_the_marker_sentence_is_a_violation_and_names_its_evidence():
    decision = disposition.protection_violation_decision(_row())
    assert decision.action == disposition.ACT_REMEDIATE_PROTECTION
    assert decision.rule == disposition.RULE_PROTECTION_VIOLATION
    assert decision.evidence["offending_host"] == "ncz-biham-1109"
    assert decision.evidence["offending_path"] == "/home/ncz/hive-workspaces/other-job"
    assert decision.evidence["max_retries"] >= 1


def test_an_exact_failure_reason_is_a_violation():
    assert disposition.is_protection_violation(_row(error="", failure_reason="protection_violation"))
    assert disposition.is_protection_violation(
        _row(error="", result={"failure_reason": " Protection_Violation "})
    )


def test_merely_mentioning_the_token_is_not_a_violation():
    # The old predicate matched the bare substring anywhere: this row failed for
    # an unrelated reason and must never be purged or re-dispatched.
    row = _row(
        error="error: failed to validate protection_violation_policy for repo graeae-hive",
        status="failed",
    )
    assert disposition.is_protection_violation(row) is False
    assert disposition.protection_violation_decision(row) is None


def test_a_live_row_is_never_remediated():
    for status in ("queued", "claimed", "running", "done", "cancelled"):
        assert disposition.protection_violation_decision(_row(status=status)) is None


def test_a_delivered_attempt_is_never_purged():
    assert disposition.protection_violation_decision(_row(has_commits=True)) is None
    assert disposition.protection_violation_decision(_row(has_commits=False, result={"commits": ["abc"]})) is None
    assert disposition.protection_violation_decision(_row(has_commits=None, result={"head_sha": "abc"})) is not None


def test_lane_b_is_never_remediated_however_the_repo_is_written():
    for repo in ("riskyeats", "owner/riskyeats", "riskyeats.git", "git@host:owner/etlantis.git", "ssh://h/calliope"):
        assert disposition.protection_violation_decision(_row(repo=repo)) is None, repo
    # the repo field is empty on many rows: the lane's branch still names it
    assert disposition.protection_violation_decision(_row(repo="", head_branch="riskyeats/hv-2026")) is None
    assert disposition.protection_violation_decision(_row(lane_b_excluded=True)) is None


def test_an_unparseable_claim_still_remediates_with_no_host():
    decision = disposition.protection_violation_decision(_row(claimed_by="someone", claimed_agent=None))
    assert decision.action == disposition.ACT_REMEDIATE_PROTECTION
    assert decision.evidence["offending_host"] is None


class Client:
    def __init__(self):
        self.calls = []

    def purge_dead_letter(self, job_id, reason):
        self.calls.append(("purge", job_id))
        return {"ok": True}

    def requeue(self, job_id, reason, failed_hosts=(), avoid_models=()):
        self.calls.append(("requeue", job_id, tuple(failed_hosts)))
        return {"ok": True}


def _entry(decision, job_id="j1"):
    return {
        "job_id": job_id,
        "rule": decision.rule,
        "action": decision.action,
        "tier": "automatic",
        "inputs": {"evidence": decision.evidence},
        "evidence": decision.evidence,
        "outcome": {},
    }


def test_the_handler_purges_then_redispatches_away_from_the_offending_host():
    client = Client()
    decision = disposition.protection_violation_decision(_row())
    result = live_registry.remediate_protection_violation(client, _entry(decision), _row())
    assert client.calls == [("purge", "j1"), ("requeue", "j1", ("ncz-biham-1109",))]
    assert result["redispatch"] is True and result["failed_hosts"] == ["ncz-biham-1109"]


def test_the_handler_refuses_to_redispatch_without_a_provable_host():
    client = Client()
    decision = disposition.protection_violation_decision(_row(claimed_by="someone"))
    result = live_registry.remediate_protection_violation(client, _entry(decision), _row(claimed_by="someone"))
    assert client.calls == [("purge", "j1")]
    assert result["redispatch"] is False and result["redispatch_refused"] == "no_offending_host"


def test_the_handler_refuses_what_the_decision_could_not_prove():
    client = Client()
    decision = disposition.protection_violation_decision(_row())
    entry = _entry(decision)
    for row, why in (
        (_row(status="running"), "not_a_finished_attempt"),
        (_row(has_commits=True), "has_commits"),
        (_row(repo="riskyeats"), "lane_b_excluded"),
    ):
        with pytest.raises(live_registry.Refused) as exc:
            live_registry.remediate_protection_violation(client, entry, row)
        assert str(exc.value) == why
    assert client.calls == []


def test_the_tick_emits_the_rule_with_the_original_job_id():
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            decisions, _reason = await runner.decide_disposition(conn, [_row()], now=1_794_000_000.0)
            return decisions

    tmp_path_dir = __import__("pathlib").Path(__import__("tempfile").mkdtemp())
    tmp_path = tmp_path_dir
    decisions = asyncio.run(scenario())
    assert decisions and decisions[0]["action"] == disposition.ACT_REMEDIATE_PROTECTION
    assert decisions[0]["evidence"]["original_job_id"] == "j1"
    assert decisions[0]["evidence"]["offending_path"] == "/home/ncz/hive-workspaces/other-job"


def test_the_registered_handler_is_still_gated_by_the_allow_list(monkeypatch):
    # The doctor port's rule: a registered-but-not-allowed handler does not act.
    entry = {"job_id": "j1", "rule": disposition.RULE_PROTECTION_VIOLATION, "action":
             disposition.ACT_REMEDIATE_PROTECTION, "tier": "automatic", "outcome": {}}
    base = dict(calls=set(), executed=set(), budget=10, used=0, row=_row())
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_DISPOSITION", "resubmit_dead_letter")
    assert live_executor.blocking_reason(entry, **base) == f"action_not_allowed:{disposition.ACT_REMEDIATE_PROTECTION}"
    monkeypatch.setenv(
        "HIVE_CP_LIVE_ACTIONS_DISPOSITION", f"resubmit_dead_letter,{disposition.ACT_REMEDIATE_PROTECTION}"
    )
    assert live_executor.blocking_reason(entry, **base) == ""
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_DISPOSITION", raising=False)
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", f"{disposition.ACT_REMEDIATE_PROTECTION}")
    assert live_executor.blocking_reason(entry, **base) == ""


def test_the_re_dispatch_cap_stops_a_violation_chain():
    # Review finding (high): HIVE_CP_PROTECTION_MAX_RETRIES travelled in the
    # decision evidence but nothing consumed it. The cap counts the bus's
    # re-dispatches of the same job id (retry_count, which every requeue bumps):
    # at the cap the empty row is still purged but NEVER re-dispatched, so a
    # protection violation cannot chain.
    decision = disposition.protection_violation_decision(_row())
    under = _entry(decision)
    under["evidence"] = {**under["evidence"], "max_retries": 2}
    client = Client()
    result = live_registry.remediate_protection_violation(client, under, _row(retry_count=1))
    assert result["redispatch"] is True, "below the cap the work is still re-dispatched"
    client = Client()
    result = live_registry.remediate_protection_violation(client, under, _row(retry_count=2))
    assert client.calls == [("purge", "j1")], "at the cap: purge only, never a second re-dispatch"
    assert result["redispatch"] is False and result["redispatch_refused"] == "redispatch_cap"
    # the default cap is 1: the FIRST violation re-dispatches, the next is capped
    one = _entry(decision)
    one["evidence"] = {**one["evidence"], "max_retries": 1}
    client = Client()
    live_registry.remediate_protection_violation(client, one, _row(retry_count=0))
    assert [c[0] for c in client.calls] == ["purge", "requeue"]
    client = Client()
    result = live_registry.remediate_protection_violation(client, one, _row(retry_count=1))
    assert result["redispatch_refused"] == "redispatch_cap" and [c[0] for c in client.calls] == ["purge"]


def test_a_requeue_failure_after_the_purge_is_never_silent():
    # Review finding (medium): purge-then-requeue lost the row when the requeue
    # raised -- the failure went unrecorded. The order stays (the purge is the
    # operator-grant gate and must clear the row before a fresh attempt exists)
    # but the loss is loud: the handler re-raises naming the job, the purge that
    # already happened and the hand resubmit, so the executor's failure record
    # carries everything a person needs to recover the work.
    class FlakyClient(Client):
        def requeue(self, job_id, reason, failed_hosts=(), avoid_models=()):
            self.calls.append(("requeue", job_id, tuple(failed_hosts)))
            raise RuntimeError("bus is down")

    client = FlakyClient()
    decision = disposition.protection_violation_decision(_row())
    with pytest.raises(RuntimeError) as exc:
        live_registry.remediate_protection_violation(client, _entry(decision), _row())
    assert client.calls == [("purge", "j1"), ("requeue", "j1", ("ncz-biham-1109",))]
    message = str(exc.value)
    assert "j1" in message and "purge" in message.lower() and "resubmit" in message.lower()


def test_lane_b_row_understands_every_way_a_repo_is_written():
    # The handler's own guard uses the ONE lane-B rule (disposition._lane_b_row),
    # so a full URL or an SSH remote excludes the row exactly like a bare name.
    for repo in ("owner/riskyeats", "owner/riskyeats.git", "ssh://git@h/owner/riskyeats.git", "git@h:riskyeats.git"):
        assert disposition._lane_b_row({"repo": repo}) is True, repo
    assert disposition._lane_b_row({"repo": "graeae-hive"}) is False
    assert bus_client.exclusion_reason({"repo": "riskyeats"}) == bus_client.LANE_B_REASON
