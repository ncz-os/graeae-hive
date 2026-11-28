"""``doctor_v2`` R1–R10 as disposition rules (retirement row 29, port 7).

The doctor's deterministic failure table (``docs/doctor_v2_rules.toml``, the
``DOCTOR_V2_MODE=shadow`` rules) only ever ran inside the doctor's own triage
cascade. MIGRATION.md deletes the TOML only when "R1–R10 become disposition
rules with the same ids" -- so this pins the rules AS disposition rules: same
ids (R1..R10), same first-match order, same retry-cap upgrade, mapped onto the
disposition actions that execute or record them (``release_to_queue`` ->
``requeue_elsewhere``, ``escalate`` -> the park: on the engine's parked
failures the doctor's escalation and the wait are one outcome, and the pinned
contract is "a failed row waits for the human retry" -- ``ask_human`` on a
dead row would be auto-``job_closed`` by the decision logic and stop waiting;
the v2 action, scope and note travel in the evidence). The model stage is not
involved at all -- these are the deterministic rules, and a pin below says so.

The runner stage is the disposition tick's own rule walk (the dead-letter /
protection / unpushed-head stages' sibling), bounded by a per-tick cap like
every other stage. The tick's rows are ``lifecycle_rows`` reconstructions --
no ``result``, the failure text flattened into ``output_tail`` -- and the
lifecycle shape is pinned below too.
"""

from __future__ import annotations

import asyncio
import inspect

from hive.core import doctor_core
from hive.cp import disposition, live_registry, matrix, runner, v2_rules
from hive.workers import doctor_v2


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


def _tick_row(**extra):
    """A ``lifecycle_rows`` reconstruction: no ``result``, copied facts only."""
    row = {
        "job_id": "t1",
        "state": "closed",
        "status": "failed",
        "repo": "graeae-hive",
        "kind": "build:zeroclaw",
    }
    row.update(extra)
    return row


# ---------------------------------------------------------------------------
# The table itself: same ids, same file, no model anywhere.
# ---------------------------------------------------------------------------


def test_the_rule_table_is_the_doctors_own_same_ids():
    rules = v2_rules.load_rules()
    assert [r["id"] for r in rules] == [f"R{n}" for n in range(1, 11)]
    # the doctor loads the SAME file: one source of rule definitions
    doctor_rules = doctor_v2.load_rules(v2_rules.RULES_PATH)
    assert [(r["id"], r["action"]) for r in rules] == [(r["id"], r["action"]) for r in doctor_rules]


def test_the_rule_never_calls_a_model():
    params = inspect.signature(v2_rules.v2_rule_decision).parameters
    assert "call" not in params and "model" not in params


# ---------------------------------------------------------------------------
# The deterministic decisions.
# ---------------------------------------------------------------------------


def test_a_provider_transport_failure_requeues_elsewhere():
    decision = v2_rules.v2_rule_decision(_row())
    assert decision["rule"] == "R2"
    assert decision["action"] == disposition.Action.REQUEUE_ELSEWHERE.value
    evidence = decision["evidence"]
    assert evidence["v2_action"] == "release_to_queue"
    assert evidence["retry_scope"] == "other_host"
    # the permitted retries = min(R2's max_retries=3, the signature retry cap)
    assert evidence["max_retries"] == min(3, doctor_v2.max_same_signature_resubmits())
    assert evidence["signature"]
    assert v2_rules.tier_for(decision["action"]) == "automatic"


def test_a_missing_branch_is_escalated_to_the_submitter():
    decision = v2_rules.v2_rule_decision(
        _row(failure_reason="branch_not_found", result={"error": "fatal: Remote branch 'topic' not found"})
    )
    assert decision["rule"] == "R1"
    # the escalation parks (the operator's contract: a failed row waits for the
    # human retry); the doctor's own verb rides the evidence
    assert decision["action"] == disposition.Action.WAIT.value
    assert decision["evidence"]["v2_action"] == "escalate"
    assert "bad brief" in decision["reason"]
    assert decision["evidence"]["evidence_quote"]
    assert v2_rules.tier_for(decision["action"]) == "automatic"


def test_insufficient_evidence_never_retries():
    decision = v2_rules.v2_rule_decision(_row(failure_reason="", result={}))
    assert decision["rule"] == "R5"
    assert decision["action"] == disposition.Action.WAIT.value
    assert "insufficient evidence" in decision["reason"]


def test_the_budget_rule_names_the_host():
    decision = v2_rules.v2_rule_decision(
        _row(
            failure_reason="budget_exceeded",
            claimed_host="hydra",
            result={"error": "Budget exceeded: $5.00 of $5.00 Day limit"},
        )
    )
    assert decision["rule"] == "R9"
    assert decision["action"] == disposition.Action.WAIT.value
    assert "host=hydra" in decision["reason"]


def test_the_bs_audit_rule_catches_confabulated_completion():
    decision = v2_rules.v2_rule_decision(
        _row(failure_reason="", kind="code", result={"summary": "As an AI, I don't have the ability", "commits": []})
    )
    assert decision["rule"] == "R10"
    assert decision["action"] == disposition.Action.WAIT.value
    assert decision["evidence"]["evidence_quote"].startswith("bs_audit:")


def test_first_match_wins_in_file_order():
    # matches R4 (failure_reason) and R8 (evidence): the FIRST matching rule in
    # file order decides, exactly as decide_rules has always done
    decision = v2_rules.v2_rule_decision(
        _row(failure_reason="unhandled_exception", result={"error": "Traceback ... OOM-killed"})
    )
    assert decision["rule"] == "R4"
    assert decision["action"] == disposition.Action.REQUEUE_ELSEWHERE.value
    assert decision["evidence"]["retry_scope"] == "same_host"


def test_the_signature_retry_cap_upgrades_a_release_to_an_escalation():
    first = v2_rules.v2_rule_decision(_row())
    signature = first["evidence"]["signature"]
    prior = tuple({"signature": signature, "action": "release_to_queue"} for _ in range(2))
    decision = v2_rules.v2_rule_decision(_row(), prior_actions=prior)
    assert decision["rule"] == "R2"  # the matched rule's id stays
    assert decision["action"] == disposition.Action.WAIT.value
    assert "same signature reached configured retry cap" in decision["reason"]
    assert decision["evidence"]["v2_action"] == "escalate"


def test_the_v2_action_vocabulary_maps_only_to_the_two_disposition_actions():
    assert set(v2_rules.ACTION_MAP) == {"release_to_queue", "escalate"}
    assert set(v2_rules.ACTION_MAP.values()) == {
        disposition.Action.REQUEUE_ELSEWHERE.value,
        disposition.Action.WAIT.value,
    }


# ---------------------------------------------------------------------------
# The guards: lane B, owner lanes, and only failure rows.
# ---------------------------------------------------------------------------


def test_lane_b_and_owner_rows_are_never_touched(monkeypatch):
    assert v2_rules.v2_rule_decision(_row(repo="riskyeats")) is None
    assert v2_rules.v2_rule_decision(_row(lane_b_excluded=True)) is None
    monkeypatch.setenv("DLQ_PROTECT_KIND_PREFIXES", "build:")
    assert v2_rules.v2_rule_decision(_row()) is None


def test_only_failure_rows_are_classified():
    assert v2_rules.v2_rule_decision(_row(status="done")) is None
    assert v2_rules.v2_rule_decision(_row(status="needs-review")) is None
    assert v2_rules.v2_rule_decision(_row(status="dead-letter")) is None
    assert v2_rules.v2_rule_decision(_row(status="failed_completion")) is not None


def test_the_prior_actions_group_by_base_kind_like_the_doctors_failed_list():
    rows = [
        _row(job_id="a", result={"signature": "sig-1"}),
        _row(job_id="b", kind="build:zeroclaw [fix]", result={"signature": "sig-1"}),
        _row(job_id="c", kind="review:zeroclaw", result={"signature": "sig-1"}),
    ]
    prior = v2_rules.prior_actions_from(rows, rows[1])
    # the [tag] suffix is stripped so both build rows count (the doctor's failed
    # list counted every row of the kind, the target included); another kind never
    assert [p["signature"] for p in prior] == ["sig-1", "sig-1"]


def test_the_guard_counts_prior_resubmits_of_the_same_signature():
    first = v2_rules.v2_rule_decision(_row())
    signature = first["evidence"]["signature"]
    rows = [_row(job_id=f"y{n}", result={"signature": signature}) for n in range(2)]
    rows.append(_row(job_id="x", result={"signature": signature}))
    prior = v2_rules.prior_actions_from(rows, rows[-1])
    assert len(prior) == 3
    decision = v2_rules.v2_rule_decision(rows[-1], prior_actions=prior)
    assert decision["action"] == disposition.Action.WAIT.value
    assert "retry cap" in decision["reason"]


# ---------------------------------------------------------------------------
# The durable retry guard: the doctor's own per-signature resubmit counter.
# ---------------------------------------------------------------------------


def test_the_durable_resubmit_stamps_upgrade_a_release():
    # the doctor stamps one entry per EXECUTED release; two stamps = the cap
    first = v2_rules.v2_rule_decision(_row())
    assert first["action"] == disposition.Action.REQUEUE_ELSEWHERE.value
    decision = v2_rules.v2_rule_decision(_row(), resubmit_stamps=lambda base, sig: 2)
    assert decision["rule"] == "R2"  # the matched rule's id stays
    assert decision["action"] == disposition.Action.WAIT.value
    assert "same signature reached configured retry cap" in decision["reason"]


def test_one_durable_stamp_still_releases():
    decision = v2_rules.v2_rule_decision(_row(), resubmit_stamps=lambda base, sig: 1)
    assert decision["action"] == disposition.Action.REQUEUE_ELSEWHERE.value


def test_the_release_stamp_is_the_doctors_own_counter(monkeypatch):
    calls = []
    monkeypatch.setattr(doctor_core, "record_signature_resubmit", lambda base, sig: calls.append((base, sig)))
    entry = {
        "job_id": "j1",
        "evidence": {"v2_action": "release_to_queue", "signature": "sig-1", "kind": "build:zeroclaw [fix]"},
    }
    assert v2_rules.record_release_stamp(entry) is True
    assert calls == [("build:zeroclaw", "sig-1")]  # the [tag] suffix is stripped
    # any other entry never stamps: no v2 action, no signature, no evidence
    assert v2_rules.record_release_stamp({"job_id": "j2", "evidence": {"signature": "sig-2"}}) is False
    assert v2_rules.record_release_stamp({"job_id": "j3"}) is False
    assert v2_rules.record_release_stamp({"job_id": "j4", "evidence": {"v2_action": "release_to_queue"}}) is False
    assert calls == [("build:zeroclaw", "sig-1")]


def test_the_loop_requeue_handler_stamps_after_a_live_release(monkeypatch):
    # the loop's release point (live_registry.requeue_elsewhere) feeds the same
    # durable counter the doctor's own release feeds -- one guard, both paths
    calls = []
    monkeypatch.setattr(doctor_core, "record_signature_resubmit", lambda base, sig: calls.append((base, sig)))

    class FakeClient:
        def requeue(self, job_id, reason, **kwargs):
            return {"requeued": 1}

    entry = {
        "job_id": "j1",
        "rule": "R2",
        "action": "requeue_elsewhere",
        "evidence": {"v2_action": "release_to_queue", "signature": "sig-1", "kind": "build:zeroclaw"},
    }
    response = asyncio.run(live_registry.requeue_elsewhere(FakeClient(), entry, _row()))
    assert response == {"requeued": 1}
    assert calls == [("build:zeroclaw", "sig-1")]


def test_the_guard_reads_the_doctors_own_counter_by_default(monkeypatch):
    # the default reader IS doctor_core.signature_resubmits: one source, one TTL
    monkeypatch.setattr(doctor_core, "signature_resubmits", lambda base, sig: [1.0, 2.0])
    decision = v2_rules.v2_rule_decision(_row())
    assert decision["action"] == disposition.Action.WAIT.value
    assert "retry cap" in decision["reason"]


# ---------------------------------------------------------------------------
# The tick's row shape: lifecycle reconstructions, facts not results.
# ---------------------------------------------------------------------------


def test_the_tick_shape_classifies_from_the_copied_facts():
    # no ``result``: the failure reason is the copied fact, the failure text the
    # flattened ``output_tail`` -- R2 sees the reason, R8 the text, R5 the void
    assert v2_rules.v2_rule_decision(_tick_row(failure_reason="502 bad gateway"))["rule"] == "R2"
    assert v2_rules.v2_rule_decision(_tick_row(output_tail="worker OOM-killed"))["rule"] == "R8"
    decision = v2_rules.v2_rule_decision(_tick_row())
    assert decision["rule"] == "R5"
    assert decision["action"] == disposition.Action.WAIT.value


def test_the_tick_shape_keeps_the_bs_audit_facts():
    # the lifecycle's ``has_commits`` fact answers bs_audit's commits question
    clean = _tick_row(kind="code", output_tail="all green", has_commits=True)
    assert v2_rules.v2_rule_decision(clean) is None
    assert "bs_audit" not in doctor_v2.collect_evidence(v2_rules._evidence_job(clean)).evidence_text
    confab = _tick_row(kind="code", output_tail="As an AI, I don't have the ability", has_commits=False)
    assert v2_rules.v2_rule_decision(confab)["rule"] == "R10"


def test_the_stamped_signature_survives_the_lifecycle_copy(tmp_path):
    bus_row = {
        "id": "js1",
        "repo": "graeae-hive",
        "status": "failed",
        "kind": "build:zeroclaw",
        "head_branch": "hv/js1",
        "failure_reason": "502 bad gateway from provider",
        "result": {"error": "502 upstream", "signature": "sig-stamped"},
    }

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await runner.backfill_lifecycle(conn, [dict(bus_row)], now=1_794_000_000.0)
            return await runner.lifecycle_rows(conn)

    rows = asyncio.run(scenario())
    assert rows[0].get("signature") == "sig-stamped"
    prior = v2_rules.prior_actions_from(rows, rows[0])
    assert [p["signature"] for p in prior] == ["sig-stamped"]


def test_the_lifecycle_round_trip_keeps_the_failure_facts(tmp_path):
    # bus row -> backfill_lifecycle -> lifecycle_rows -> the rules: the copy
    # list must keep ``failure_reason`` and flatten the text into ``output_tail``
    bus_row = {
        "id": "jt1",
        "repo": "graeae-hive",
        "status": "failed",
        "kind": "build:zeroclaw",
        "head_branch": "hv/jt1",
        "failure_reason": "502 bad gateway from provider",
        "result": {"error": "502 upstream"},
    }

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await runner.backfill_lifecycle(conn, [dict(bus_row)], now=1_794_000_000.0)
            return await runner.lifecycle_rows(conn)

    rows = asyncio.run(scenario())
    tick_row = rows[0]
    assert tick_row.get("result") is None  # the lifecycle shape
    decision = v2_rules.v2_rule_decision(tick_row)
    assert decision and decision["rule"] == "R2"
    assert decision["action"] == disposition.Action.REQUEUE_ELSEWHERE.value


# ---------------------------------------------------------------------------
# The disposition tick: the stage is one of the walk's rule stages.
# ---------------------------------------------------------------------------


def test_the_disposition_tick_emits_the_rule(tmp_path):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            decisions, _reason = await runner.decide_disposition(conn, [_row()], now=1_794_000_000.0)
            return decisions

    decisions = asyncio.run(scenario())
    v2 = [d for d in decisions if d.get("rule") == "R2"]
    assert v2, f"no R2 entry in {[d.get('rule') for d in decisions]}"
    assert v2[0]["action"] == disposition.Action.REQUEUE_ELSEWHERE.value
    assert v2[0]["tier"] == "automatic"
    assert v2[0]["inputs"]["evidence"]["v2_action"] == "release_to_queue"


def test_the_disposition_tick_parks_an_escalation_with_its_classification(tmp_path):
    row = _row(failure_reason="branch_not_found", result={"error": "fatal: Remote branch 'topic' not found"})

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            decisions, _reason = await runner.decide_disposition(conn, [row], now=1_794_000_000.0)
            return decisions

    decisions = asyncio.run(scenario())
    v2 = [d for d in decisions if d.get("rule") == "R1"]
    assert v2 and v2[0]["action"] == disposition.Action.WAIT.value
    assert v2[0]["tier"] == "automatic"
    # the classification rides the typed outcome's evidence now (the 22:26Z
    # migration's contract: inputs and identity byte-stable, only the outcome
    # payload restyles as the typed effect)
    assert v2[0]["outcome"]["effect"] == "park"
    assert v2[0]["outcome"]["evidence"] == {"v2_rule": "R1", "v2_action": "escalate"}


def test_the_tick_cap_bounds_the_stage(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_V2_RULES_PER_TICK", "2")
    rows = [_row(job_id=f"j{n}") for n in range(5)]

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            decisions, _reason = await runner.decide_disposition(conn, rows, now=1_794_000_000.0)
            return decisions

    decisions = asyncio.run(scenario())
    assert len([d for d in decisions if str(d.get("rule") or "") in {r for r, _ in v2_rules.EMITTABLE}]) == 2


# ---------------------------------------------------------------------------
# The matrix: every key this rule family can emit is mapped.
# ---------------------------------------------------------------------------


def test_the_matrix_rows_name_every_emission():
    for rule, action in v2_rules.EMITTABLE:
        key = matrix.decision_key(disposition.Loop.DISPOSITION.value, rule, action, v2_rules.tier_for(action))
        assert matrix.BY_KEY.get(key) is not None, f"{key} has no matrix row"
        assert matrix.BY_KEY[key]["rule_class"] == matrix.rule_class(rule)


# ── review round 1 (deepseek-flash, 2026-11-10): the evidence view and the cap ──


def test_the_evidence_view_keeps_the_output_beside_the_recorded_commits():
    """A confabulated summary in the tail must not vanish behind recorded commits.

    bs_audit reads the result's output (``_evidence_job`` docstring); the
    has_commits branch used to REPLACE the result with bare commits and drop it.
    """
    job = v2_rules._evidence_job({"has_commits": True, "output_tail": "as an AI I cannot create files"})
    assert job["result"]["commits"] == ["<recorded>"]
    assert job["result"]["output"] == "as an AI I cannot create files"


def test_the_v2_cap_default_is_one_constant():
    """The env default and the parse-failure fallback share one constant (no drift)."""
    assert runner.V2_RULES_PER_TICK_DEFAULT == 3


# ── the 2026-11-10 cap pin: one observation per action, whichever rule ──────


def test_a_recorded_row_is_never_re_inserted_under_another_rule(tmp_path):
    """The park and the classification of one action are one observation.

    The 2026-11-10 cap pin (``test_live_executor_r3_20261105``: recorded rows
    are never re-inserted) covers the cross-rule case this family introduces:
    the engine's default park (``terminal``/``wait``) and the table's
    classification (``R5``/``wait`` here) answer the same action, so once one
    of them stands for a job the other is not a new observation. Without this
    a recorded row alternates between the two keys every tick and eats the
    per-tick cap that belongs to rows nobody has answered yet. An ACTION
    change stays new (the aging semantics the dedupe window exists for).
    """
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            first = await runner.record_decisions(
                conn,
                "disposition",
                [{"job_id": "j0", "rule": "R5", "action": "wait", "tier": "automatic"}],
                now=1_794_000_000.0,
                budget=10,
                used=0,
            )
            second = await runner.record_decisions(
                conn,
                "disposition",
                [
                    {"job_id": "j0", "rule": "terminal", "action": "wait", "tier": "automatic"},
                    {"job_id": "j0", "rule": "R5", "action": "wait", "tier": "automatic"},
                    {"job_id": "j1", "rule": "terminal", "action": "wait", "tier": "automatic"},
                ],
                now=1_794_000_060.0,
                budget=10,
                used=0,
            )
            third = await runner.record_decisions(
                conn,
                "disposition",
                [{"job_id": "j0", "rule": "R5", "action": "requeue_elsewhere", "tier": "automatic"}],
                now=1_794_000_120.0,
                budget=10,
                used=0,
            )
            fourth = await runner.record_decisions(
                conn,
                "disposition",
                [{"job_id": "j0", "rule": "R4", "action": "requeue_elsewhere", "tier": "automatic"}],
                now=1_794_000_180.0,
                budget=10,
                used=0,
            )
            return first, second, third, fourth

    first, second, third, fourth = asyncio.run(scenario())
    assert first["new_decisions"] == 1, first
    # j0's park and its re-classification answer the ``wait`` already standing
    # for j0: dropped. j1 is a row nobody has answered: recorded.
    assert second["new_decisions"] == 1, second
    assert third["new_decisions"] == 1, third  # an action change is new
    assert fourth["new_decisions"] == 1, fourth  # a changed decision is new


# ---------------------------------------------------------------------------
# Robustness (review 2026-11-10): the loop survives its own inputs.
# ---------------------------------------------------------------------------


def test_a_missing_rule_file_does_not_kill_the_import(monkeypatch):
    import importlib

    def _boom(path):
        raise OSError("no rule file")

    monkeypatch.setattr(doctor_v2, "load_rules", _boom)
    try:
        assert importlib.reload(v2_rules).EMITTABLE == ()
    finally:
        monkeypatch.undo()
        importlib.reload(v2_rules)  # the real table again for the tests that follow
    assert v2_rules.EMITTABLE


def test_a_stamp_failure_after_a_successful_requeue_is_not_a_requeue_failure(monkeypatch):
    class _Client:
        def requeue(self, job_id, reason, **kwargs):
            return {"ok": True, "job_id": job_id}

    def _boom(entry):
        raise RuntimeError("stamp store down")

    monkeypatch.setattr(v2_rules, "record_release_stamp", _boom)
    entry = {
        "job_id": "j1",
        "reason": "v2 release",
        "evidence": {"v2_action": "release_to_queue", "signature": "sig", "kind": "build:zeroclaw"},
    }
    response = asyncio.run(live_registry.requeue_elsewhere(_Client(), entry, _row()))
    assert response == {"ok": True, "job_id": "j1"}  # the release stands


def test_a_broken_v2_table_does_not_abort_the_tick(tmp_path, monkeypatch):
    def _boom(row, prior_actions=None):
        raise RuntimeError("rule table gone")

    monkeypatch.setattr(v2_rules, "v2_rule_decision", _boom)
    row = _row(failure_reason="branch_not_found", result={"error": "fatal: Remote branch 'topic' not found"})

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            decisions, _reason = await runner.decide_disposition(conn, [row], now=1_794_000_000.0)
            return decisions

    decisions = asyncio.run(scenario())
    parks = [d for d in decisions if d.get("job_id") == "j1"]
    assert parks, decisions  # the tick still decides the row
    assert parks[0]["rule"] == "terminal"
    assert parks[0]["action"] == disposition.Action.WAIT.value
