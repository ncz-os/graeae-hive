"""The continuation settle runs as a control-plane loop (06:07Z program port 4).

Row 15 of DOCTOR-RETIREMENT.md: ``run_continuation_sweep`` wired
``doctor_remediation.continuation_sweep`` -- the fix-round GRIND that settles
completed rounds (integrity of the fix, the objective gates, GREEN recorded
``approved_mergeable``, stuck rounds escalated, verify jobs requested) -- and
with zc-doctor gone nothing ran it: fix rounds started (the reviewer's
``fix_round_same_branch`` executor is live) and then sat. This pins:

* the wiring contract the doctor held (the collaborators the grind runs on,
  the refusal when the durable store is not durable, the parameter passthrough);
* the port: the wiring lives in ``hive/cp/continuation_sweep.py``, the doctor
  function is a thin wrapper, the loop decides one ``apply_continuation`` entry
  per candidate row (with the dry-run plan in the entry) plus the summary
  entry, and the handler runs that row's settle live behind the executor's
  gates (lane B, the kill switch, cooldown, budget);
* the matrix names every key the sweep loops emit (the closure and dlq loops
  had been recording unmapped keys since their ports).
"""

from __future__ import annotations

import asyncio
import types

import pytest

from hive.core import doctor_core
from hive.cp import continuation_sweep, matrix
from hive.workers import doctor
from hive.workers import doctor_remediation as dr

NOW = 1_762_000_000.0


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


def _outcome(status="planned", cause="submit", detail="", attempts=1):
    return types.SimpleNamespace(
        status=status, cause=cause, detail=detail, attempts=attempts, as_log=lambda: f"{status}:{cause}"
    )


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    monkeypatch.delenv(continuation_sweep.MODE_ENV, raising=False)


# ---------------------------------------------------------------------------
# The wiring contract (characterisation: what the doctor held, unchanged).
# ---------------------------------------------------------------------------


def _capture_sweep(monkeypatch, answer=None):
    seen = {}
    answer = answer if answer is not None else {"scanned": 1, "applied": 1}

    def _fake(rows, **kwargs):
        seen["rows"] = rows
        seen["kwargs"] = kwargs
        return answer

    monkeypatch.setattr(dr, "continuation_sweep", _fake)
    return seen


def test_the_wiring_puts_the_doctors_writers_and_readers_on_the_grind(monkeypatch):
    seen = _capture_sweep(monkeypatch)
    doctor.run_continuation_sweep([_row()], roster=[{"name": "a"}], now=NOW)
    kw = seen["kwargs"]
    assert kw["state"] is doctor.STATE
    assert kw["submit"] is doctor.submit_job_spec
    assert kw["escalate"] is doctor._remediate_escalate
    assert kw["add_followup"] is doctor.submit_job_spec
    assert kw["request_verify"] is doctor.submit_job_spec
    assert kw["mark_mergeable"] is doctor.record_green_mergeable
    assert kw["integrity"] is doctor.integrity_on_mirror
    assert kw["head_is_verdict_only"] is doctor._continuation_verdict_only
    assert kw["skip"] is doctor.EVAL_SKIP
    assert callable(kw["children"]) and callable(kw["job_lookup"])
    assert callable(kw["gates"]) or kw["gates"] is not None
    assert kw["roster"] == [{"name": "a"}]
    assert kw["now"] == NOW


def test_the_pass_through_keeps_rows_roster_dry_run_and_now(monkeypatch):
    seen = _capture_sweep(monkeypatch)
    out = doctor.run_continuation_sweep([_row("a"), _row("b")], roster=None, dry_run=True, now=NOW)
    assert out == {"scanned": 1, "applied": 1}
    assert [r["id"] for r in seen["rows"]] == ["a", "b"]
    assert seen["kwargs"]["dry_run"] is True
    assert seen["kwargs"]["roster"] is None


def test_a_non_durable_store_refuses_before_any_read(monkeypatch):
    # the pass CREATES jobs; every guard on it is a durable record
    monkeypatch.setattr(doctor, "STATE", types.SimpleNamespace(loaded_ok=False, persist_ok=True))
    with pytest.raises(RuntimeError, match="continuation refused"):
        doctor.run_continuation_sweep([_row()], roster=[], now=NOW)


# ---------------------------------------------------------------------------
# The port: the wiring lives in the control plane; the doctor wraps it.
# ---------------------------------------------------------------------------


def test_the_control_plane_run_wires_the_same_collaborators(monkeypatch):
    seen = _capture_sweep(monkeypatch)
    continuation_sweep.run([_row()], roster=[], now=NOW)
    kw = seen["kwargs"]
    assert kw["submit"] is doctor_core.submit_job_spec
    assert kw["mark_mergeable"] is doctor_core.record_green_mergeable
    assert kw["state"] is doctor_core.STATE
    assert kw["escalate"] is doctor_core.remediate_escalate
    assert kw["job_lookup"] is doctor_core.chain_job
    assert kw["head_is_verdict_only"] is doctor_core.continuation_verdict_only
    assert kw["integrity"] is doctor_core.integrity_on_mirror
    assert kw["skip"] is doctor_core.EVAL_SKIP
    assert kw["skip_extra"] is doctor_core.children_revision
    assert kw["now"] == NOW


def test_the_doctor_function_is_a_thin_wrapper(monkeypatch):
    seen = {}

    def _fake(rows, **kwargs):
        seen["rows"] = rows
        seen["kwargs"] = kwargs
        return {"wrapped": True}

    monkeypatch.setattr(continuation_sweep, "run", _fake)
    out = doctor.run_continuation_sweep([_row()], roster=[{"x": 1}], dry_run=True, now=NOW)
    assert out == {"wrapped": True}
    assert {k: seen["kwargs"][k] for k in ("roster", "dry_run", "now")} == {
        "roster": [{"x": 1}],
        "dry_run": True,
        "now": NOW,
    }
    assert seen["kwargs"]["seams"]["state"] is doctor.STATE


def test_the_control_plane_run_refuses_a_non_durable_store(monkeypatch):
    monkeypatch.setattr(doctor, "STATE", types.SimpleNamespace(loaded_ok=True, persist_ok=False))
    monkeypatch.setattr(doctor_core, "STATE", types.SimpleNamespace(loaded_ok=True, persist_ok=False))
    with pytest.raises(RuntimeError, match="continuation refused"):
        continuation_sweep.run([_row()], now=NOW)


# ---------------------------------------------------------------------------
# The loop: decide + one live handler per row.
# ---------------------------------------------------------------------------


class _FakeSweep:
    """A ``continue_one`` stand-in recording its calls."""

    def __init__(self, outcome=None, spec=None):
        self.calls = []
        self._outcome = outcome or _outcome()
        self._spec = spec

    def __call__(self, row, **kwargs):
        self.calls.append((dict(row), kwargs))
        return self._outcome, self._spec


def _decide(monkeypatch, rows, fake, *, conn=None):
    monkeypatch.setattr(dr, "continue_one", fake)
    return asyncio.run(continuation_sweep.decide(conn, rows, now=NOW))


def test_the_kill_switch_silences_the_whole_loop(monkeypatch):
    monkeypatch.setenv(continuation_sweep.MODE_ENV, "off")
    fake = _FakeSweep()
    entries, reason = _decide(monkeypatch, [_row()], fake)
    assert entries == []
    assert "off" in (reason or "")
    assert fake.calls == []


def test_the_decide_records_one_apply_entry_per_candidate_row(monkeypatch):
    fake = _FakeSweep(_outcome(status=dr.DRY_WOULD_APPLY, cause="submit"), spec={"head_branch": "x"})
    entries, reason = _decide(monkeypatch, [_row("w1"), _row("w2")], fake)
    assert reason is None
    applies = [e for e in entries if e["action"] == continuation_sweep.ACT_APPLY_CONTINUATION]
    assert [e["job_id"] for e in applies] == ["w1", "w2"]
    assert applies[0]["rule"] == continuation_sweep.RULE_CONTINUE
    assert applies[0]["tier"] == "automatic"
    # the plan rides the entry: a dry_run review shows what live would do
    assert applies[0]["inputs"]["cause"] == "submit"
    assert applies[0]["inputs"]["status"] == dr.DRY_WOULD_APPLY
    assert applies[0]["inputs"]["plan"] == {"head_branch": "x"}
    # and the caps the plan was made under ride it too
    assert applies[0]["inputs"]["allow_submit"] is True
    assert applies[0]["inputs"]["allow_verify"] is True
    # the decide never writes: the per-row run is dry
    assert all(kw["dry_run"] is True for _rowd, kw in fake.calls)


def test_the_decide_caps_the_plan_and_the_caps_ride_the_entry(monkeypatch):
    # one submit per sweep: the second row's plan is capped and says so
    monkeypatch.setattr(dr, "CONTINUATION_MAX_PER_SWEEP", 1)
    fake = _FakeSweep(_outcome(status=dr.DRY_WOULD_APPLY, cause="submit"), spec={"head_branch": "x"})
    entries, _reason = _decide(monkeypatch, [_row("w1"), _row("w2")], fake)
    applies = [e for e in entries if e["action"] == continuation_sweep.ACT_APPLY_CONTINUATION]
    assert [e["inputs"]["allow_submit"] for e in applies] == [True, False]
    # the plan the dry run computed used the same caps
    assert fake.calls[0][1]["allow_submit"] is True
    assert fake.calls[1][1]["allow_submit"] is False


def test_the_tick_window_wins_a_duplicate_id(monkeypatch):
    # the lifecycle row the tick already holds is enriched; the listing is raw
    window = _row("w1", result={"fresh": 1})
    stale = _row("w1", result={"stale": 1})

    def _get(path):
        return {"jobs": [stale]}

    fake = _FakeSweep()
    monkeypatch.setattr(dr, "continue_one", fake)
    entries, _reason = asyncio.run(continuation_sweep.decide(None, [window], now=NOW, get=_get))
    assert entries  # decided from the window row
    assert fake.calls[0][0]["result"] == {"fresh": 1}


def test_the_summary_entry_proves_nothing_is_unexplained(monkeypatch):
    fake = _FakeSweep()
    entries, _reason = _decide(monkeypatch, [_row("w1")], fake)
    summary = [e for e in entries if e["action"] == continuation_sweep.ACTION_EXPLAINED]
    assert len(summary) == 1
    assert summary[0]["rule"] == continuation_sweep.RULE_SUMMARY
    assert summary[0]["outcome"]["unexplained"] == []


def test_a_row_the_sweep_already_settled_is_explained_never_reapplied(monkeypatch):
    cached = _outcome(status="applied", cause="submit")
    monkeypatch.setattr(doctor.EVAL_SKIP, "lookup", lambda *a, **k: cached)
    fake = _FakeSweep()
    entries, _reason = _decide(monkeypatch, [_row("w1")], fake)
    assert fake.calls == []  # never re-run
    explained = [e for e in entries if e["rule"] == continuation_sweep.RULE_ALREADY_DECIDED]
    assert len(explained) == 1
    assert explained[0]["job_id"] == "w1"


def test_the_decide_explains_a_lane_b_row_never_applies_it(monkeypatch):
    # the shared core's own lane-B test (project/branch/repo/chain) passes this
    # row, but the live gate reads one more signal (the delivery preamble):
    # the decide must explain it instead of queueing an entry that could only
    # be refused by the handler
    fake = _FakeSweep()
    row = _row(
        "w1",
        repo="",
        description="REPO: riskyeats ssh://192.168.207.101/mnt/datapool/git/riskyeats.git",
    )
    entries, _reason = _decide(monkeypatch, [row], fake)
    assert fake.calls == []
    lane_b = [e for e in entries if e["rule"] == continuation_sweep.RULE_LANE_B]
    assert len(lane_b) == 1
    assert lane_b[0]["job_id"] == "w1"
    assert lane_b[0]["action"] == continuation_sweep.ACTION_EXPLAINED


def test_the_handler_runs_the_rows_settle_live(monkeypatch):
    fake = _FakeSweep(_outcome(status="applied", cause="mark"), spec=None)
    monkeypatch.setattr(dr, "continue_one", fake)
    out = continuation_sweep.apply_continuation(
        None, {"job_id": "w1", "inputs": {"allow_submit": True, "allow_verify": True}}, _row("w1")
    )
    assert out["status"] == "applied"
    assert len(fake.calls) == 1
    assert fake.calls[0][1]["dry_run"] is False  # live, behind the executor's gates
    # the caps the plan was made under are replayed verbatim
    assert fake.calls[0][1]["allow_submit"] is True
    assert fake.calls[0][1]["allow_verify"] is True


def test_the_handler_replays_the_entry_caps_and_never_submits_uncapped(monkeypatch):
    fake = _FakeSweep()
    monkeypatch.setattr(dr, "continue_one", fake)
    continuation_sweep.apply_continuation(
        None, {"job_id": "w1", "inputs": {"allow_submit": False, "allow_verify": True}}, _row("w1")
    )
    assert fake.calls[0][1]["allow_submit"] is False
    assert fake.calls[0][1]["allow_verify"] is True
    # an entry with no caps at all submits nothing (fail closed)
    fake2 = _FakeSweep()
    monkeypatch.setattr(dr, "continue_one", fake2)
    continuation_sweep.apply_continuation(None, {"job_id": "w2"}, _row("w2"))
    assert fake2.calls[0][1]["allow_submit"] is False
    assert fake2.calls[0][1]["allow_verify"] is False


def test_the_handler_refuses_a_non_durable_store(monkeypatch):
    # this handler CREATES jobs; every guard on it is a durable record
    monkeypatch.setattr(doctor, "STATE", types.SimpleNamespace(loaded_ok=False, persist_ok=True))
    monkeypatch.setattr(doctor_core, "STATE", types.SimpleNamespace(loaded_ok=False, persist_ok=True))
    fake = _FakeSweep()
    monkeypatch.setattr(dr, "continue_one", fake)
    with pytest.raises(continuation_sweep.live_registry.Refused):
        continuation_sweep.apply_continuation(None, {"job_id": "w1"}, _row("w1"))
    assert fake.calls == []


def test_the_decide_refuses_a_non_durable_store(monkeypatch):
    monkeypatch.setattr(doctor, "STATE", types.SimpleNamespace(loaded_ok=True, persist_ok=False))
    monkeypatch.setattr(doctor_core, "STATE", types.SimpleNamespace(loaded_ok=True, persist_ok=False))
    fake = _FakeSweep()
    entries, reason = _decide(monkeypatch, [_row("w1")], fake)
    assert entries == []
    assert "durable" in (reason or "")
    assert fake.calls == []


def test_the_handler_never_touches_a_lane_b_row(monkeypatch):
    fake = _FakeSweep()
    monkeypatch.setattr(dr, "continue_one", fake)
    with pytest.raises(continuation_sweep.live_registry.Refused):
        continuation_sweep.apply_continuation(None, {"job_id": "w1"}, _row("w1", repo="riskyeats"))
    assert fake.calls == []


def test_the_handler_honours_the_kill_switch(monkeypatch):
    monkeypatch.setenv(continuation_sweep.MODE_ENV, "off")
    fake = _FakeSweep()
    monkeypatch.setattr(dr, "continue_one", fake)
    with pytest.raises(continuation_sweep.live_registry.Refused):
        continuation_sweep.apply_continuation(None, {"job_id": "w1"}, _row("w1"))
    assert fake.calls == []


def test_the_loop_is_registered_with_the_runner():
    from hive.cp import live_registry

    assert live_registry.handler_for(continuation_sweep.LOOP, continuation_sweep.ACT_APPLY_CONTINUATION) is not None


# ---------------------------------------------------------------------------
# The matrix names every key the sweep loops can record.
# ---------------------------------------------------------------------------


def test_the_matrix_names_the_sweep_loops_decision_keys():
    keys = [
        ("closure_sweep", "closure", "record_closure_state", "automatic"),
        ("closure_sweep", "closure", "submit_strong_review", "automatic"),
        ("closure_sweep", "closure_sweep:summary", "decided", "automatic"),
        ("dlq_sweep", "dead_letter_remediation", "resubmit_dead_letter", "automatic"),
        ("dlq_sweep", "dead_letter_remediation", "remove_dead_letter", "automatic"),
        ("dlq_sweep", "dead_letter_remediation", "dlq_needs_review", "automatic"),
        ("dlq_sweep", "protection_violation", "remediate_protection_violation", "automatic"),
        ("dlq_sweep", "dlq_sweep:summary", "decided", "automatic"),
        ("continuation_sweep", "continuation", "apply_continuation", "automatic"),
        ("continuation_sweep", "continuation_sweep:summary", "decided", "automatic"),
    ]
    for loop, rule, action, tier in keys:
        key = matrix.decision_key(loop, rule, action, tier)
        assert matrix.row_for(key) is not None, f"{key} has no matrix row"


def test_the_matrix_rows_name_what_the_loops_actually_emit():
    # the rows must match the loops' own constants (not assumed strings), and
    # the row's rule_class must be what the normaliser makes of the rule text
    # -- a "closure_sweep:summary" rule emits the 4-segment key
    # "closure_sweep:closure_sweep:decided:automatic" because rule_class takes
    # the rule's FIRST segment. (The closure rows are cross-checked the same
    # way on the closure branch; its module is not on this base.)
    from hive.cp import dlq_sweep

    emissions = [
        (dlq_sweep.LOOP, dlq_sweep.RULE_DEAD_LETTER, dlq_sweep.ACT_RESUBMIT_DEAD_LETTER),
        (dlq_sweep.LOOP, dlq_sweep.RULE_DEAD_LETTER, dlq_sweep.ACT_REMOVE_DEAD_LETTER),
        (dlq_sweep.LOOP, dlq_sweep.RULE_DEAD_LETTER, dlq_sweep.ACT_DLQ_NEEDS_REVIEW),
        (dlq_sweep.LOOP, dlq_sweep.RULE_PROTECTION_VIOLATION, dlq_sweep.ACT_REMEDIATE_PROTECTION),
        (dlq_sweep.LOOP, dlq_sweep.RULE_SUMMARY, dlq_sweep.ACTION_EXPLAINED),
        (continuation_sweep.LOOP, continuation_sweep.RULE_CONTINUE, continuation_sweep.ACT_APPLY_CONTINUATION),
        (continuation_sweep.LOOP, continuation_sweep.RULE_SUMMARY, continuation_sweep.ACTION_EXPLAINED),
    ]
    for loop, rule, action in emissions:
        key = matrix.decision_key(loop, rule, action, "automatic")
        row = matrix.row_for(key)
        assert row is not None, f"{key} has no matrix row"
        assert row["rule_class"] == matrix.rule_class(rule), f"{key} rule_class mismatch"


# ── review round 1 (deepseek-flash, 2026-11-10) ───────────────────────────────


def test_the_cap_counts_every_entry_that_records_a_grant(monkeypatch):
    """A grant is a SLOT: entries recording allow_submit=True must never exceed the cap.

    Review 2026-11-10 (high): outcomes outside APPLIED/DRY_WOULD_APPLY/FAILED
    did not consume the counter while their entries still recorded
    allow_submit=True, and live could settle more than the sweep cap.
    """
    monkeypatch.setattr(dr, "CONTINUATION_MAX_PER_SWEEP", 1)
    fake = _FakeSweep(_outcome(status="planned", cause="submit"), spec={"head_branch": "x"})
    entries, _reason = _decide(monkeypatch, [_row("w1"), _row("w2"), _row("w3")], fake)
    applies = [e for e in entries if e["action"] == continuation_sweep.ACT_APPLY_CONTINUATION]
    assert len(applies) == 3
    assert [e["inputs"]["allow_submit"] for e in applies] == [True, False, False]


def test_the_skip_cache_only_remembers_the_cacheable_answer():
    """The decide calls remember() unconditionally, but the cache keeps only no_change.

    The medium finding asked for proof: doctor_idle.EvalSkip.remember returns
    False (and drops any stale entry) for a non-cacheable status.
    """
    from hive.workers.doctor_idle import EvalSkip

    skip = EvalSkip(enabled=True)
    assert skip.remember("continuation", {"id": "w1"}, types.SimpleNamespace(status="planned"), extra="", now=NOW) is False
    assert skip.lookup("continuation", {"id": "w1"}, extra="", now=NOW) is None
    assert skip.remember("continuation", {"id": "w2"}, types.SimpleNamespace(status="no_change"), extra="", now=NOW) is True
    assert skip.lookup("continuation", {"id": "w2"}, extra="", now=NOW) is not None


def test_the_mixed_timestamp_shapes_sort_without_raising(monkeypatch):
    """The listing mixes ISO strings and epochs: the sweep must not die on the comparison."""
    fake = _FakeSweep()
    rows = [_row("w1", ended_at=100.0), _row("w2", ended_at="2026-11-10T00:00:00Z")]
    entries, _reason = _decide(monkeypatch, rows, fake)
    assert entries
