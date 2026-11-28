"""22:26Z item (4), sweep 5 of "one at a time": the author-gap sweep moves
onto the sweep kit (``hv/ltd-cp-author-gap-sweep-kit-20261112``).

The kit's one Decision schema and typed Effects replace the sweep's own entry
builders -- WHAT to do, never the doing (``sweep_kit.Close`` for the row
settles -- the adopted fix head, the superseded marker, the settled verify
row, carrying the entry's old outcome payload as the evidence that justifies
them -- ``Resubmit`` for the doctor's fix dispatch, the row's work back on
the bus, ``Park`` for every explanation). Pinned here:

1. the row decisions ARE kit decisions carrying the typed effects;
2. the per-row effects -- ``(job_id, rule, action)`` -- are UNCHANGED, proven
   through the decision-log replay harness (``decision_log.same_effects``);
3. the input identity the live handler and the recorder dedupe on is
   byte-stable (the handler's ``reason``/``owner``/``detail``/``plan``/
   ``allow_submit`` reads intact);
4. the settle keeps the evidence the decision earned (the old outcome
   preserved in ``Close.evidence``, the dispatch's reason in
   ``Resubmit.reason``);
5. the accounting summary entry is unchanged beside the decisions.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import author_gap, decision_log, runner, sweep_kit
from hive.workers import doctor, doctor_author_gap

NOW = 1_762_000_000.0


class _FakeState:
    loaded_ok = True
    persist_ok = True


class _FakeRunner:
    """The doctor factory's runner, reduced to the valve the decide reads."""

    def valve(self):
        return {"open": 0, "today": 0}


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    """No ambient kill switch may leak into a test."""
    monkeypatch.delenv(author_gap.MODE_ENV, raising=False)


@pytest.fixture(autouse=True)
def _doctor_env(monkeypatch):
    """The durable store and the doctor's factory, fixed (no bus, no doctor)."""
    monkeypatch.setattr(doctor, "STATE", _FakeState())
    monkeypatch.setattr(author_gap, "wire", lambda **kw: _FakeRunner())


@pytest.fixture(autouse=True)
def _seam(monkeypatch):
    """The runner seam's dry-run, fixed: the decide answers the same twice."""
    monkeypatch.setattr(author_gap, "_decide_row", _FakeDecideRow())


def _row(jid="w1", **extra):
    row = {
        "id": jid,
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "graeae-hive",
        "project": "graeae-hive",
        "result": {},
    }
    row.update(extra)
    return row


def _lane_b_row(jid="w4"):
    return _row(jid, repo="calliope", project="calliope")


def _decision(action=author_gap.ACT_ADOPT, **over):
    decision = {
        "action": action,
        "reason": "adopting",
        "owner": "author_gap",
        "detail": "the fix landed",
        "adopt": {"child": "c1", "to": "b" * 40},
        "spec": {"head_branch": "hv/fix-target"},
    }
    decision.update(over)
    return decision


def _dispatch_decision(**over):
    """A dispatch plan: the fix job's own identity in the spec, no adoption."""
    decision = {
        "action": author_gap.ACT_DISPATCH,
        "reason": "dispatching",
        "owner": "operator",
        "detail": "dispatch it",
        "spec": {"parent_job_id": "01p-1", "head_branch": "hv/fix-target", "kind": "fix"},
    }
    decision.update(over)
    return decision


class _FakeDecideRow:
    """The runner seam's dry-run, fixed per row: the decide then is pure."""

    def __init__(self, answers=None, raise_for=()):
        self.answers = dict(answers or {})
        self.raise_for = set(raise_for)

    def __call__(self, runner, row, *, now):
        jid = str(row.get("id") or "")
        if jid in self.raise_for:
            raise ValueError("plan boom")
        decision, word = self.answers.get(jid, (_decision(), ""))
        return dict(decision), word


def _facts(*, answers=None, raise_for=(), open_room=3, day_room=3):
    """The decide's injected seam, fixed: the per-row answer is then pure."""
    fake = _FakeDecideRow(answers, raise_for)
    return author_gap.Facts(
        decide_row=lambda row: fake(None, row, now=NOW),
        now=NOW,
        open_room=open_room,
        day_room=day_room,
    )


def _decisions(rows, *, answers=None, raise_for=(), **kw):
    decisions, _summary = author_gap.decisions_for(list(rows), _facts(answers=answers, raise_for=raise_for, **kw))
    return decisions


def _entries(rows):
    entries, _reason = asyncio.run(author_gap.decide(None, list(rows), now=NOW))
    return entries


# ------------------------------------------------------- the typed decisions


def test_the_row_decisions_are_kit_decisions_carrying_typed_effects():
    no_id = {"kind": "build:widget", "status": "needs-review", "result": {}}
    rows = [_row("w1"), _row("w2"), no_id, _lane_b_row("w4"), _row("w6")]
    decisions = _decisions(
        rows,
        answers={"w2": (_dispatch_decision(), "")},
        raise_for={"w6"},
    )
    assert decisions and all(isinstance(d, sweep_kit.Decision) for d in decisions)
    by_key = {(d.job_id, d.rule): d for d in decisions}
    settle = by_key[("w1", author_gap.RULE_AUTHOR_GAP)]
    assert settle.effect.kind == "close"  # Close: the row settles at the fix head
    assert settle.action == author_gap.ACT_ADOPT
    dispatch = by_key[("w2", author_gap.RULE_AUTHOR_GAP)]
    assert dispatch.effect.kind == "resubmit"  # Resubmit: the fix work back on the bus
    assert dispatch.action == author_gap.ACT_DISPATCH
    assert by_key[("", author_gap.RULE_MALFORMED)].effect.kind == "park"
    assert by_key[("w4", author_gap.RULE_LANE_B)].effect.kind == "park"
    assert by_key[("w6", author_gap.RULE_ERROR)].effect.kind == "park"


def test_the_execution_names_are_unchanged():
    """The effect identity -- the equivalence contract -- is byte-stable."""
    rows = [_row("w1"), _row("w2"), _row("w3"), _lane_b_row("w4"), _row("w5"), _row("w6")]
    decisions = _decisions(
        rows,
        answers={
            "w2": (_dispatch_decision(), ""),
            "w3": (_decision(action=author_gap.ACT_SUPERSEDE), ""),
            "w5": (_decision(action=author_gap.ACT_SETTLE_VERIFY), ""),
        },
        raise_for={"w6"},
    )
    assert sorted((d.job_id, d.rule, d.action) for d in decisions) == [
        ("w1", author_gap.RULE_AUTHOR_GAP, author_gap.ACT_ADOPT),
        ("w2", author_gap.RULE_AUTHOR_GAP, author_gap.ACT_DISPATCH),
        ("w3", author_gap.RULE_AUTHOR_GAP, author_gap.ACT_SUPERSEDE),
        ("w4", author_gap.RULE_LANE_B, author_gap.ACTION_EXPLAINED),
        ("w5", author_gap.RULE_AUTHOR_GAP, author_gap.ACT_SETTLE_VERIFY),
        ("w6", author_gap.RULE_ERROR, author_gap.ACTION_EXPLAINED),
    ]


def test_the_actions_keep_the_inputs_the_handlers_and_dedupe_read(monkeypatch):
    monkeypatch.setattr(doctor_author_gap, "max_open", lambda: 1)
    monkeypatch.setattr(doctor_author_gap, "DAILY_MAX", 1)
    monkeypatch.setattr(
        author_gap,
        "_decide_row",
        _FakeDecideRow(
            {
                "w1": (_decision(), ""),
                "w2": (_dispatch_decision(), ""),
                "w3": (_dispatch_decision(), ""),
            }
        ),
    )
    entries = _entries([_row("w1"), _row("w2"), _row("w3")])
    by_id = {e["job_id"]: e for e in entries}
    assert by_id["w1"]["tier"] == "automatic"
    assert by_id["w1"]["inputs"] == {
        "reason": "adopting",
        "owner": "author_gap",
        "detail": "the fix landed",
        "plan": {"adopt": {"child": "c1", "to": "b" * 40}, "spec": {"head_branch": "hv/fix-target"}},
        "allow_submit": False,  # only a dispatch plan carries submit authority
    }
    assert by_id["w2"]["inputs"] == {
        "reason": "dispatching",
        "owner": "operator",
        "detail": "dispatch it",
        "plan": {"spec": {"parent_job_id": "01p-1", "head_branch": "hv/fix-target", "kind": "fix"}},
        "allow_submit": True,
    }
    # the second dispatch under one remaining slot is capped fail closed
    assert by_id["w3"]["inputs"] == {**by_id["w2"]["inputs"], "allow_submit": False}


def test_the_settle_keeps_the_evidence_the_decision_earned():
    rows = [_row("w1"), _row("w2"), _row("w6")]
    decisions = _decisions(rows, answers={"w2": (_dispatch_decision(), "")}, raise_for={"w6"})
    entries = {d.job_id: d.as_entry() for d in decisions}
    # the typed effect IS the entry's old outcome payload, preserved as evidence
    assert entries["w1"]["outcome"] == {
        "effect": "close",
        "evidence": {
            "reason": "adopting",
            "action": author_gap.ACT_ADOPT,
            "owner": "author_gap",
            "detail": "the fix landed",
        },
    }
    # the dispatch's WHAT is the bus-write class; its reason rides the effect
    assert entries["w2"]["outcome"] == {"effect": "resubmit", "reason": "dispatching"}
    # a parked observation's audit extras ride the evidence (item 5's shape)
    assert entries["w6"]["outcome"] == {
        "effect": "park",
        "reason": "plan raised ValueError",
        "evidence": {"error": "plan boom"},
    }


# --------------------------------------------------- the equivalence proofs


def test_a_replay_of_a_logged_tick_reproduces_the_effects(tmp_path):
    """The acceptance test of the 22:26Z order: same rows -> same effects."""

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            rows = [_row("w1"), _row("w2"), _lane_b_row("w4"), _row("w6")]
            entries, _reason = await author_gap.decide(None, rows, now=NOW)
            tick_id = await decision_log.record_tick(conn, author_gap.LOOP, rows, entries, now=NOW)
            tick = await decision_log.load_tick(conn, tick_id)
            replayed = await decision_log.replay(
                lambda rs, now: author_gap.decide(None, rs, now=now),
                tick,
            )
            return decision_log.same_effects(tick["entries"], replayed)

    ok, detail = asyncio.run(scenario())
    assert ok, detail


def test_the_characterisation_pin_still_holds():
    entries = _entries([_row("w1"), _lane_b_row("w4")])
    assert decision_log.effects(entries) == [
        ("w1", author_gap.RULE_AUTHOR_GAP, author_gap.ACT_ADOPT),
        ("w4", author_gap.RULE_LANE_B, author_gap.ACTION_EXPLAINED),
    ]


def test_the_summary_entry_keeps_the_accounting_beside_the_decisions():
    entries = _entries([_row("w1"), _lane_b_row("w4"), {"kind": "build:widget", "status": "needs-review"}])
    summary = entries[-1]
    assert summary["job_id"] is None
    assert summary["rule"] == author_gap.RULE_SUMMARY
    assert summary["action"] == author_gap.ACTION_EXPLAINED
    assert summary["outcome"]["scanned"] == 3
    assert summary["outcome"]["acted"] == 1
    assert summary["outcome"]["explained"] == 2
    assert summary["outcome"]["unexplained"] == []
