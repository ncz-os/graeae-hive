"""22:26Z item (4), sweep 3 of "one at a time": the continuation sweep moves
onto the sweep kit (``hv/ltd-cp-continuation-sweep-kit-20261111``).

The kit's one Decision schema and typed Effects replace the sweep's own entry
builders -- WHAT to do, never the doing (``sweep_kit.Close`` for the fix-round
settle, ``Park`` for every explanation). Pinned here:

1. the row decisions ARE kit decisions carrying the typed effects;
2. the per-row effects -- ``(job_id, rule, action)`` -- are UNCHANGED, proven
   through the decision-log replay harness (``decision_log.same_effects``);
3. the input identity the live handler and the recorder dedupe on is
   byte-stable (the handler's ``allow_submit``/``allow_verify`` reads intact);
4. the accounting summary entry is unchanged beside the decisions.
"""

from __future__ import annotations

import asyncio
import types

import pytest
from hive.cp import continuation_sweep, decision_log, runner, sweep_kit
from hive.workers import doctor
from hive.workers import doctor_remediation as dr

NOW = 1_762_000_000.0


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    """No ambient kill switch may leak into a test."""
    monkeypatch.delenv(continuation_sweep.MODE_ENV, raising=False)


def _row(jid="w1", **extra):
    row = {
        "id": jid,
        "kind": "build:widget",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/feature-x",
        "result": {},
    }
    row.update(extra)
    return row


def _lane_b_row(jid="w4"):
    """A row the shared core's lane-B test passes; the live gate refuses it."""
    return _row(
        jid,
        repo="",
        description="REPO: riskyeats ssh://192.168.207.101/mnt/datapool/git/riskyeats.git",
    )


def _outcome(status=dr.DRY_WOULD_APPLY, cause="submit", detail=""):
    return types.SimpleNamespace(status=status, cause=cause, detail=detail)


class _FakeSettle:
    """The shared core's dry-run, fixed per row: the decide then is pure."""

    def __init__(self, answers=None):
        self.answers = dict(answers or {})
        self.calls = []

    def __call__(self, row, **kwargs):
        self.calls.append((dict(row), kwargs))
        return self.answers.get(str(row.get("id") or ""), (_outcome(), {"head_branch": "x"}))


class _FakeSkip:
    """The skip cache's last answer for a row that did not move."""

    def __init__(self, answers=None):
        self.answers = dict(answers or {})

    def lookup(self, _kind, row, extra="", now=None):
        return self.answers.get(str(row.get("id") or ""))


def _facts(*, answers=None, cached=None, cap=3, verify_cap=3):
    """The decide's injected seams, fixed: the per-row answer is then pure."""
    cached = cached or {}
    return continuation_sweep.Facts(
        settle=_FakeSettle(answers),
        cached=lambda row: cached.get(str(row.get("id") or "")),
        head_probe=None,
        now=NOW,
        cap=cap,
        verify_cap=verify_cap,
    )


def _decisions(rows, *, answers=None, cached=None, **kw):
    decisions, _summary = continuation_sweep.decisions_for(
        list(rows), _facts(answers=answers, cached=cached, **kw)
    )
    return decisions


def _entries(monkeypatch, rows, *, answers=None, cached=None):
    fake = _FakeSettle(answers)
    monkeypatch.setattr(dr, "continue_one", fake)
    if cached is not None:
        monkeypatch.setattr(doctor, "EVAL_SKIP", _FakeSkip(cached))
    entries, _reason = asyncio.run(continuation_sweep.decide(None, list(rows), now=NOW))
    return entries


# ------------------------------------------------------- the typed decisions


def test_the_row_decisions_are_kit_decisions_carrying_typed_effects():
    no_id = {
        "kind": "build:widget",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/feature-x",
        "result": {},
    }
    rows = [_row("w1"), _row("w2"), no_id, _lane_b_row("w4"), _row("w5")]
    decisions = _decisions(
        rows,
        answers={"w2": (_outcome(status=continuation_sweep.NO_CHANGE), None)},
        cached={"w5": _outcome(status="applied", cause="submit")},
    )
    assert decisions and all(isinstance(d, sweep_kit.Decision) for d in decisions)
    by_key = {(d.job_id, d.rule): d for d in decisions}
    settle = by_key[("w1", continuation_sweep.RULE_CONTINUE)]
    assert settle.effect.kind == "close"  # Close: the fix-round settle
    assert settle.action == continuation_sweep.ACT_APPLY_CONTINUATION
    assert by_key[("w2", continuation_sweep.RULE_WAIT)].effect.kind == "park"
    assert by_key[("", continuation_sweep.RULE_MALFORMED)].effect.kind == "park"
    assert by_key[("w4", continuation_sweep.RULE_LANE_B)].effect.kind == "park"
    assert by_key[("w5", continuation_sweep.RULE_ALREADY_DECIDED)].effect.kind == "park"


def test_the_execution_names_are_unchanged():
    """The effect identity -- the equivalence contract -- is byte-stable."""
    rows = [_row("w1"), _row("w2"), _lane_b_row("w4"), _row("w5")]
    decisions = _decisions(
        rows,
        answers={"w2": (_outcome(status=continuation_sweep.NO_CHANGE), None)},
        cached={"w5": _outcome(status="applied")},
    )
    assert sorted((d.job_id, d.rule, d.action) for d in decisions) == [
        ("w1", continuation_sweep.RULE_CONTINUE, continuation_sweep.ACT_APPLY_CONTINUATION),
        ("w2", continuation_sweep.RULE_WAIT, continuation_sweep.ACTION_EXPLAINED),
        ("w4", continuation_sweep.RULE_LANE_B, continuation_sweep.ACTION_EXPLAINED),
        ("w5", continuation_sweep.RULE_ALREADY_DECIDED, continuation_sweep.ACTION_EXPLAINED),
    ]


def test_the_actions_keep_the_inputs_the_handlers_and_dedupe_read(monkeypatch):
    entries = _entries(monkeypatch, [_row("w1")])
    w1 = next(e for e in entries if e.get("job_id") == "w1")
    assert w1["tier"] == "automatic"
    assert w1["inputs"] == {
        "cause": "submit",
        "status": dr.DRY_WOULD_APPLY,
        "plan": {"head_branch": "x"},
        "allow_submit": True,
        "allow_verify": True,
    }


def test_the_settle_keeps_the_evidence_the_dry_run_earned(monkeypatch):
    entries = _entries(
        monkeypatch,
        [_row("w1"), _row("w5")],
        answers={"w1": (_outcome(detail="planned"), {"head_branch": "x"})},
        cached={"w5": _outcome(status="applied", cause="submit")},
    )
    w1 = next(e for e in entries if e.get("job_id") == "w1")
    # the typed effect IS the entry's old outcome payload, preserved as evidence
    assert w1["outcome"] == {
        "effect": "close",
        "evidence": {"cause": "submit", "status": dr.DRY_WOULD_APPLY, "detail": "planned"},
    }
    w5 = next(e for e in entries if e.get("job_id") == "w5")
    assert w5["outcome"] == {
        "effect": "park",
        "reason": "unchanged row keeps its last answer",
        "evidence": {"status": "applied"},
    }


# --------------------------------------------------- the equivalence proofs


def test_a_replay_of_a_logged_tick_reproduces_the_effects(tmp_path, monkeypatch):
    """The acceptance test of the 22:26Z order: same rows -> same effects."""

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            rows = [_row("w1"), _row("w2"), _lane_b_row("w4")]
            monkeypatch.setattr(
                dr,
                "continue_one",
                _FakeSettle({"w2": (_outcome(status=continuation_sweep.NO_CHANGE), None)}),
            )
            entries, _reason = await continuation_sweep.decide(None, rows, now=NOW)
            tick_id = await decision_log.record_tick(
                conn, continuation_sweep.LOOP, rows, entries, now=NOW
            )
            tick = await decision_log.load_tick(conn, tick_id)
            replayed = await decision_log.replay(
                lambda rs, now: continuation_sweep.decide(None, rs, now=now),
                tick,
            )
            return decision_log.same_effects(tick["entries"], replayed)

    ok, detail = asyncio.run(scenario())
    assert ok, detail


def test_the_characterisation_pin_still_holds(monkeypatch):
    entries = _entries(
        monkeypatch,
        [_row("w1"), _row("w2"), _lane_b_row("w4")],
        answers={"w2": (_outcome(status=continuation_sweep.NO_CHANGE), None)},
    )
    assert decision_log.effects(entries) == [
        ("w1", continuation_sweep.RULE_CONTINUE, continuation_sweep.ACT_APPLY_CONTINUATION),
        ("w2", continuation_sweep.RULE_WAIT, continuation_sweep.ACTION_EXPLAINED),
        ("w4", continuation_sweep.RULE_LANE_B, continuation_sweep.ACTION_EXPLAINED),
    ]


def test_the_summary_entry_keeps_the_accounting_beside_the_decisions(monkeypatch):
    entries = _entries(
        monkeypatch,
        [_row("w1"), _row("w2"), _lane_b_row("w4")],
        answers={"w2": (_outcome(status=continuation_sweep.NO_CHANGE), None)},
    )
    summary = entries[-1]
    assert summary["job_id"] is None
    assert summary["rule"] == continuation_sweep.RULE_SUMMARY
    assert summary["action"] == continuation_sweep.ACTION_EXPLAINED
    assert summary["outcome"]["scanned"] == 3
    assert summary["outcome"]["acted"] == 1
    assert summary["outcome"]["explained"] == 2
    assert summary["outcome"]["unexplained"] == []
