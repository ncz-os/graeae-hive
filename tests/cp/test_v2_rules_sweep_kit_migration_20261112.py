"""22:26Z item (4), sweep 6 of "one at a time": the v2-rule disposition family
moves onto the sweep kit (``hv/ltd-cp-v2rules-sweep-kit-20261112``).

The kit's one Decision schema and typed Effects replace the runner's hand-rolled
entry dict -- WHAT to do, never the doing (``sweep_kit.Requeue`` for the
deterministic release back on the bus, ``Park`` for the escalation the
operator's contract turns into the wait, ``Escalate`` for the unknown-action
fail-safe). Pinned here:

1. the row decisions ARE kit decisions carrying the typed effects;
2. the per-row effects -- ``(job_id, rule, action)`` -- are UNCHANGED, proven
   against the classify twin and through the decision-log replay harness
   (``decision_log.same_effects``);
3. the input identity the live handlers and the recorder dedupe on is
   byte-stable (the ``repo``/``status``/``reason``/``evidence`` reads intact,
   and the top-level ``evidence`` the requeue stamp and the protection guard
   read);
4. the typed outcome keeps the evidence the decision earned (the entry's old
   ``{"v2_rule", "v2_action"}`` payload preserved verbatim in
   ``Park.evidence``);
5. the classify twin (``v2_rule_decision``) and the action/tier vocabulary are
   untouched -- the translation is made once and pinned by test.
"""

from __future__ import annotations

import asyncio

from hive.cp import decision_log, disposition, runner, sweep_kit, v2_rules

NOW = 1_762_000_000.0


def _row(**extra):
    row = {
        "job_id": "j1",
        "state": "closed",
        "status": "failed",
        "repo": "graeae-hive",
        "kind": "build:zeroclaw",
        "failure_reason": "502 bad gateway from provider",
    }
    row.update(extra)
    return row


def _escalate_row(**extra):
    """R1's own shape: the escalation the contract turns into the wait."""
    return _row(
        job_id="j2",
        failure_reason="branch_not_found",
        result={"error": "fatal: Remote branch 'topic' not found"},
        **extra,
    )


def _unknown_rules():
    """R2's match with a v2 action the map does not know: the fail-safe."""
    return [{**rule, "action": "frobnicate"} for rule in v2_rules.load_rules() if str(rule.get("id")) == "R2"]


def _decide(row, **kw):
    return v2_rules.decision_for(row, **kw)


def _entries(rows, **kw):
    out = []
    for row in rows:
        decision = v2_rules.decision_for(row, resubmit_stamps=lambda base_kind, signature: 0, **kw)
        if decision is not None:
            out.append(decision.as_entry())
    return out


# ------------------------------------------------------- the typed decisions


def test_the_row_decisions_are_kit_decisions_carrying_typed_effects():
    release = _decide(_row())
    park = _decide(_escalate_row())
    question = _decide(_row(job_id="j3"), rules=_unknown_rules())
    assert isinstance(release, sweep_kit.Decision)
    assert isinstance(release.effect, sweep_kit.Requeue)  # back on the bus
    assert release.effect.kind == "requeue"
    assert isinstance(park, sweep_kit.Decision)
    assert isinstance(park.effect, sweep_kit.Park)  # the contract's wait
    assert park.effect.kind == "park"
    assert isinstance(question, sweep_kit.Decision)
    assert isinstance(question.effect, sweep_kit.Escalate)  # fail-safe
    assert question.effect.kind == "escalate"
    # lane B is never ours -- the classify guard answers for the adapter too
    assert _decide(_row(repo="riskyeats")) is None
    assert _decide(_row(job_id="j4", lane_b_excluded=True)) is None


def test_the_execution_names_are_unchanged():
    """The effect identity -- the equivalence contract -- is byte-stable."""
    twin = v2_rules.v2_rule_decision(_row())
    release = _decide(_row())
    park = _decide(_escalate_row())
    question = _decide(_row(job_id="j3"), rules=_unknown_rules())
    assert (release.job_id, release.rule, release.action) == ("j1", twin["rule"], twin["action"])
    assert (park.job_id, park.rule, park.action) == ("j2", "R1", disposition.Action.WAIT.value)
    assert (question.job_id, question.rule, question.action) == ("j3", "R2", disposition.Action.ASK_HUMAN.value)
    assert sorted(decision_log.effects([d.as_entry() for d in (release, park, question)])) == [
        ("j1", "R2", "requeue_elsewhere"),
        ("j2", "R1", "wait"),
        ("j3", "R2", "ask_human"),
    ]


def test_the_entry_keeps_the_inputs_and_evidence_the_handlers_read():
    """Byte-stable: the runner's own entry shape, minus the outcome payload."""
    twin = v2_rules.v2_rule_decision(_row())
    entry = _decide(_row()).as_entry()
    assert entry["job_id"] == "j1"
    assert entry["rule"] == twin["rule"]
    assert entry["action"] == twin["action"]
    assert entry["tier"] == v2_rules.tier_for(twin["action"]) == "automatic"
    assert entry["inputs"] == {
        "repo": "graeae-hive",
        "status": "failed",
        "reason": twin["reason"],
        "evidence": twin["evidence"],
    }
    # the top-level evidence the requeue stamp and the protection guard read
    assert entry["evidence"] == twin["evidence"]
    assert entry["evidence"]["v2_action"] == "release_to_queue"
    assert entry["evidence"]["signature"]


def test_the_typed_outcome_keeps_the_evidence_the_decision_earned():
    release_twin = v2_rules.v2_rule_decision(_row())
    park_twin = v2_rules.v2_rule_decision(_escalate_row())
    entries = {
        d.job_id: d.as_entry()
        for d in (_decide(_row()), _decide(_escalate_row()), _decide(_row(job_id="j3"), rules=_unknown_rules()))
    }
    # the release's WHAT is the bus requeue; its reason rides the effect
    assert entries["j1"]["outcome"] == {"effect": "requeue", "reason": release_twin["reason"]}
    # the typed effect IS the entry's old outcome payload, preserved verbatim
    assert entries["j2"]["outcome"] == {
        "effect": "park",
        "reason": park_twin["reason"],
        "evidence": {"v2_rule": park_twin["rule"], "v2_action": park_twin["evidence"]["v2_action"]},
    }
    # an unknown v2 action is fail-safe: a question, so a human sees it
    assert entries["j3"]["outcome"] == {
        "effect": "escalate",
        "question": release_twin["reason"],
    }


# --------------------------------------------------- the equivalence proofs


def test_a_replay_of_a_logged_tick_reproduces_the_effects(tmp_path):
    """The acceptance test of the 22:26Z order: same rows -> same effects."""

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            rows = [_row(), _escalate_row(), _row(job_id="j4", repo="riskyeats")]
            entries = _entries(rows)
            tick_id = await decision_log.record_tick(conn, v2_rules.LOOP, rows, entries, now=NOW)
            tick = await decision_log.load_tick(conn, tick_id)
            replayed = await decision_log.replay(lambda rs, now: _entries(rs), tick)
            return decision_log.same_effects(tick["entries"], replayed)

    ok, detail = asyncio.run(scenario())
    assert ok, detail


# ------------------------------------------------------- the no-drift anchors


def test_the_classify_twin_is_unchanged():
    """The pinned twin: the kit adapter wraps this decide and never rewrites it."""
    decision = v2_rules.v2_rule_decision(_row())
    assert decision["rule"] == "R2"
    assert decision["action"] == disposition.Action.REQUEUE_ELSEWHERE.value
    evidence = decision["evidence"]
    assert evidence["v2_action"] == "release_to_queue"
    assert evidence["retry_scope"] == "other_host"
    assert evidence["signature"]
    assert decision["reason"]
    escalated = v2_rules.v2_rule_decision(_escalate_row())
    assert escalated["rule"] == "R1"
    assert escalated["action"] == disposition.Action.WAIT.value
    assert escalated["evidence"]["v2_action"] == "escalate"


def test_the_action_and_tier_vocabulary_is_the_translation_made_once():
    assert {
        "release_to_queue": disposition.Action.REQUEUE_ELSEWHERE.value,
        "escalate": disposition.Action.WAIT.value,
    } == v2_rules.ACTION_MAP
    # the typed effects' own tiers ARE the entry tiers the recorder stores
    assert sweep_kit.Requeue().tier == v2_rules.tier_for(disposition.Action.REQUEUE_ELSEWHERE.value) == "automatic"
    assert sweep_kit.Park().tier == v2_rules.tier_for(disposition.Action.WAIT.value) == "automatic"
    assert sweep_kit.Escalate().tier == v2_rules.tier_for(disposition.Action.ASK_HUMAN.value) == "needs_approval"
