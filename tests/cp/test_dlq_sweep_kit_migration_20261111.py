"""22:26Z item (4): the dead-letter sweep moves onto the sweep kit
(``hv/ltd-cp-dlq-sweep-kit-20261111``).

The kit's one Decision schema and typed Effects replace the sweep's own
entry builders -- WHAT to do, never the doing (``sweep_kit.Resubmit`` for
``resubmit_dead_letter``, ``Close`` for the settle, ``WriteFields`` for the
retag, ``Requeue`` for the protection re-dispatch, ``Park`` for every
explanation). Pinned here:

1. the decisions ARE kit decisions carrying the typed effects;
2. the per-row effects -- ``(job_id, rule, action)`` -- are UNCHANGED, proven
   through the decision-log replay harness (``decision_log.same_effects``);
3. the input identity the live handlers and the recorder dedupe on is
   byte-stable;
4. the accounting summary entry is unchanged beside the decisions.
"""

from __future__ import annotations

import asyncio

from hive.cp import decision_log, dlq_sweep, runner, sweep_kit

NOW = 1_762_000_000.0


def _dl(jid, kind="build:x", **result):
    return {
        "id": jid,
        "kind": kind,
        "status": "dead-letter",
        "project": None,
        "result": {"dead_letter": True, **result},
    }


def _queue():
    # the dlq sweep loop's own fixtures (test_decision_log's, verbatim): a
    # transient failure with attempts left, an unschedulable decline, and an
    # unclassified oddity
    j1 = _dl("j1", error="connection refused by daemon.sock")
    j1.update(max_retries=2, retry_count=0)
    return [j1, _dl("j2", last_decline_reason="no_repo_mapping"), _dl("j3", error="something odd")]


class _FakeConn:
    """The dlq decide's already-decided probe: nothing has been decided yet."""

    async def execute(self, sql, params=()):
        class _Cursor:
            def fetchall(self):
                return []

        return _Cursor()


async def _entries(rows=None):
    entries, _reason = await dlq_sweep.decide(_FakeConn(), list(rows if rows is not None else _queue()), now=NOW)
    return entries


# ------------------------------------------------------- the typed decisions


def test_the_row_decisions_are_kit_decisions_carrying_typed_effects():
    decisions, counts = dlq_sweep.decisions_for(_queue(), set())
    assert decisions and all(isinstance(d, sweep_kit.Decision) for d in decisions)
    by_id = {d.job_id: d for d in decisions}
    assert by_id["j1"].effect.kind == "resubmit"  # Resubmit: back on the bus
    assert by_id["j2"].effect.kind == "close"  # Close: the settle removes it
    assert by_id["j3"].effect.kind == "write_fields"  # WriteFields: the retag
    assert counts["by_decision"] == {"resubmit": 1, "remove": 1, "needs-review": 1}


def test_the_execution_names_are_unchanged():
    """The effect identity -- the equivalence contract -- is byte-stable."""
    decisions, _counts = dlq_sweep.decisions_for(_queue(), set())
    assert sorted((d.job_id, d.rule, d.action) for d in decisions) == [
        ("j1", dlq_sweep.RULE_DEAD_LETTER, dlq_sweep.ACT_RESUBMIT_DEAD_LETTER),
        ("j2", dlq_sweep.RULE_DEAD_LETTER, dlq_sweep.ACT_REMOVE_DEAD_LETTER),
        ("j3", dlq_sweep.RULE_DEAD_LETTER, dlq_sweep.ACT_DLQ_NEEDS_REVIEW),
    ]


def test_the_explanations_park_with_their_reasons():
    rows = [
        {"kind": "build:x", "status": "dead-letter", "result": {"dead_letter": True}},  # no id
        {"id": "lb1", "kind": "build:x", "status": "dead-letter", "repo": "riskyeats", "result": {"dead_letter": True}},
        {
            "id": "p1",
            "kind": "build:x",
            "status": "dead-letter",
            "result": {"dead_letter": True, "failure_reason": "protection_violation on host-9"},
        },
    ]
    decisions, counts = dlq_sweep.decisions_for(rows, set())
    by_id = {d.job_id: d for d in decisions}
    assert by_id[""].rule == dlq_sweep.RULE_MALFORMED  # the id-less row parks
    assert by_id[""].effect.kind == "park"
    assert "no id" in by_id[""].effect.reason
    assert by_id["lb1"].rule == dlq_sweep.RULE_LANE_B
    assert by_id["lb1"].effect.kind == "park"
    assert by_id["lb1"].inputs == {"reason": "lane-B row: the lane-B session owns it"}
    assert by_id["p1"].rule == dlq_sweep.RULE_PROTECTION_VIOLATION
    assert by_id["p1"].effect.kind == "requeue"  # Requeue: re-dispatch elsewhere
    assert counts["malformed"] == 1
    assert counts["acted"] == 1  # the protection remediation is an action


def test_the_actions_keep_the_inputs_the_handlers_and_dedupe_read():
    entries = asyncio.run(_entries())
    j1 = next(e for e in entries if e.get("job_id") == "j1")
    assert j1["tier"] == "automatic"
    assert j1["inputs"] == {
        "repo": None,
        "status": "dead-letter",
        "reason": "transient-infra-failure",
        "evidence": {"original_job_id": "j1", "kind": "build:x"},
    }


# --------------------------------------------------- the equivalence proofs


def test_a_replay_of_a_logged_tick_reproduces_the_effects(tmp_path):
    """The acceptance test of the 22:26Z order: same rows -> same effects."""

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            rows = _queue()
            entries = await _entries(rows)
            tick_id = await decision_log.record_tick(conn, dlq_sweep.LOOP, rows, entries, now=NOW)
            tick = await decision_log.load_tick(conn, tick_id)
            replayed = await decision_log.replay(lambda rs, now: dlq_sweep.decide(_FakeConn(), rs, now=now), tick)
            return decision_log.same_effects(tick["entries"], replayed)

    ok, detail = asyncio.run(scenario())
    assert ok, detail


def test_the_characterisation_pin_still_holds():
    assert decision_log.effects(asyncio.run(_entries())) == [
        ("j1", dlq_sweep.RULE_DEAD_LETTER, dlq_sweep.ACT_RESUBMIT_DEAD_LETTER),
        ("j2", dlq_sweep.RULE_DEAD_LETTER, dlq_sweep.ACT_REMOVE_DEAD_LETTER),
        ("j3", dlq_sweep.RULE_DEAD_LETTER, dlq_sweep.ACT_DLQ_NEEDS_REVIEW),
    ]


def test_the_summary_entry_keeps_the_accounting_beside_the_decisions():
    entries = asyncio.run(_entries())
    summary = entries[-1]
    assert summary["job_id"] is None
    assert summary["rule"] == dlq_sweep.RULE_SUMMARY
    assert summary["action"] == dlq_sweep.ACTION_EXPLAINED
    assert summary["outcome"]["scanned"] == 3
    assert summary["outcome"]["by_decision"] == {"resubmit": 1, "remove": 1, "needs-review": 1}
    assert summary["outcome"]["unexplained"] == []
