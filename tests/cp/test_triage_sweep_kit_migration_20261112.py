"""22:26Z item (4), sweep 4 of "one at a time": the triage sweep moves
onto the sweep kit (``hv/ltd-cp-triage-sweep-kit-20261112``).

The kit's one Decision schema and typed Effects replace the sweep's own entry
builders -- WHAT to do, never the doing (``sweep_kit.Close`` for the settle
request, ``Park`` for every explanation). Pinned here:

1. the row decisions ARE kit decisions carrying the typed effects;
2. the per-row effects -- ``(job_id, rule, action)`` -- are UNCHANGED, proven
   through the decision-log replay harness (``decision_log.same_effects``);
3. the input identity the live handler and the recorder dedupe on is
   byte-stable (the handler's ``plan``/``allow_execute`` reads intact);
4. the accounting summary entry is unchanged beside the decisions.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.core import doctor_core
from hive.cp import decision_log, runner, sweep_kit, triage
from hive.workers import doctor

NOW = 1_762_000_000.0


class _FakeState:
    loaded_ok = True
    persist_ok = True


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    """No ambient kill switch may leak into a test."""
    monkeypatch.delenv(triage.MODE_ENV, raising=False)


@pytest.fixture(autouse=True)
def _doctor_env(monkeypatch):
    """The durable store and the two pre-plan reads, fixed (no doctor state)."""
    monkeypatch.setattr(doctor, "STATE", _FakeState())
    monkeypatch.setattr(doctor, "loop_attempts", lambda job_id, window=None, at=None: [])
    monkeypatch.setattr(doctor, "dlq_protected", lambda job: False)
    # pins follow their home (piece 7c-ii-b): _preplan resolves its
    # lazy seams from doctor_core, not the doctor main module.
    monkeypatch.setattr(doctor_core, "STATE", _FakeState())
    monkeypatch.setattr(doctor_core, "loop_attempts", lambda job_id, window=None, at=None: [])
    monkeypatch.setattr(doctor_core, "dlq_protected", lambda job: False)


def _row(jid="w1", **extra):
    row = {
        "id": jid,
        "kind": "triage:build:widget",
        "status": "queued",
        "description": "3 fails on build:widget",
        "repo": "graeae-hive",
        "project": "graeae-hive",
        "result": {},
    }
    row.update(extra)
    return row


def _lane_b_row(jid="w4"):
    return _row(jid, repo="calliope", project="calliope")


def _plan(**over):
    plan = {
        "base_kind": "build:widget",
        "failure_count": 3,
        "loop_attempts": 0,
        "would_escalate": False,
        "protected": False,
    }
    plan.update(over)
    return plan


class _FakePreplan:
    """The read-only pre-plan, fixed per row: the decide then is pure."""

    def __init__(self, answers=None, raise_for=()):
        self.answers = dict(answers or {})
        self.raise_for = set(raise_for)
        self.calls = []

    def __call__(self, row):
        jid = str(row.get("id") or "")
        self.calls.append(jid)
        if jid in self.raise_for:
            raise ValueError("pre-plan boom")
        return dict(self.answers.get(jid, _plan()))


def _facts(*, answers=None, raise_for=(), cap=3):
    """The decide's injected seam, fixed: the per-row answer is then pure."""
    return triage.Facts(preplan=_FakePreplan(answers, raise_for), now=NOW, cap=cap)


def _decisions(rows, *, answers=None, raise_for=(), **kw):
    decisions, _summary = triage.decisions_for(list(rows), _facts(answers=answers, raise_for=raise_for, **kw))
    return decisions


def _entries(rows):
    entries, _reason = asyncio.run(triage.decide(None, list(rows), now=NOW))
    return entries


# ------------------------------------------------------- the typed decisions


def test_the_row_decisions_are_kit_decisions_carrying_typed_effects():
    no_id = {"kind": "triage:build:widget", "status": "queued", "result": {}}
    rows = [_row("w1"), no_id, _lane_b_row("w4"), _row("w6")]
    decisions = _decisions(rows, raise_for={"w6"})
    assert decisions and all(isinstance(d, sweep_kit.Decision) for d in decisions)
    by_key = {(d.job_id, d.rule): d for d in decisions}
    settle = by_key[("w1", triage.RULE_TRIAGE)]
    assert settle.effect.kind == "close"  # Close: the settle request
    assert settle.action == triage.ACT_PROCESS_TRIAGE
    assert by_key[("", triage.RULE_MALFORMED)].effect.kind == "park"
    assert by_key[("w4", triage.RULE_LANE_B)].effect.kind == "park"
    assert by_key[("w6", triage.RULE_ERROR)].effect.kind == "park"


def test_the_execution_names_are_unchanged():
    """The effect identity -- the equivalence contract -- is byte-stable."""
    rows = [_row("w1"), _lane_b_row("w4"), _row("w6")]
    decisions = _decisions(rows, raise_for={"w6"})
    assert sorted((d.job_id, d.rule, d.action) for d in decisions) == [
        ("w1", triage.RULE_TRIAGE, triage.ACT_PROCESS_TRIAGE),
        ("w4", triage.RULE_LANE_B, triage.ACTION_EXPLAINED),
        ("w6", triage.RULE_ERROR, triage.ACTION_EXPLAINED),
    ]


def test_the_actions_keep_the_inputs_the_handlers_and_dedupe_read():
    entries = _entries([_row("w1")])
    w1 = next(e for e in entries if e.get("job_id") == "w1")
    assert w1["tier"] == "automatic"
    assert w1["inputs"] == {
        "plan": {
            "base_kind": "build:widget",
            "failure_count": 3,
            "loop_attempts": 0,
            "would_escalate": False,
            "protected": False,
        },
        "allow_execute": True,
    }


def test_the_settle_keeps_the_evidence_the_pre_plan_earned():
    entries = _entries([_row("w1")])
    w1 = next(e for e in entries if e.get("job_id") == "w1")
    # the typed effect IS the entry's old outcome payload, preserved as evidence
    assert w1["outcome"] == {
        "effect": "close",
        "evidence": {
            "base_kind": "build:widget",
            "failure_count": 3,
            "loop_attempts": 0,
            "would_escalate": False,
        },
    }
    # a parked observation's audit extras ride the evidence (item 5's shape)
    decisions = _decisions([_row("w6")], raise_for={"w6"})
    w6 = decisions[0].as_entry()
    assert w6["outcome"] == {
        "effect": "park",
        "reason": "pre-plan raised ValueError",
        "evidence": {"error": "pre-plan boom"},
    }


# --------------------------------------------------- the equivalence proofs


def test_a_replay_of_a_logged_tick_reproduces_the_effects(tmp_path):
    """The acceptance test of the 22:26Z order: same rows -> same effects."""

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            rows = [_row("w1"), _lane_b_row("w4"), _row("w6")]
            entries, _reason = await triage.decide(None, rows, now=NOW)
            tick_id = await decision_log.record_tick(conn, triage.LOOP, rows, entries, now=NOW)
            tick = await decision_log.load_tick(conn, tick_id)
            replayed = await decision_log.replay(
                lambda rs, now: triage.decide(None, rs, now=now),
                tick,
            )
            return decision_log.same_effects(tick["entries"], replayed)

    ok, detail = asyncio.run(scenario())
    assert ok, detail


def test_the_characterisation_pin_still_holds():
    entries = _entries([_row("w1"), _lane_b_row("w4")])
    assert decision_log.effects(entries) == [
        ("w1", triage.RULE_TRIAGE, triage.ACT_PROCESS_TRIAGE),
        ("w4", triage.RULE_LANE_B, triage.ACTION_EXPLAINED),
    ]


def test_the_summary_entry_keeps_the_accounting_beside_the_decisions():
    entries = _entries([_row("w1"), _lane_b_row("w4"), {"kind": "triage:x", "status": "queued"}])
    summary = entries[-1]
    assert summary["job_id"] is None
    assert summary["rule"] == triage.RULE_SUMMARY
    assert summary["action"] == triage.ACTION_EXPLAINED
    assert summary["outcome"]["scanned"] == 3
    assert summary["outcome"]["acted"] == 1
    assert summary["outcome"]["explained"] == 2
    assert summary["outcome"]["unexplained"] == []
