"""hive/cp/sweep_kit.py: the row-settling sweeps' shared vocabulary (step 3).

The kit is composable helpers, not a base class (LOOP-ARCHITECTURE-20261110
step 3): one Decision schema for the rows a pure ``decide`` answers, typed
Effects (WHAT), an Executor protocol (HOW), the candidate scan with per-tick
capping and paging, the per-loop action budget with backpressure, the lane-B
refusal and the persistence tail with its dry_run/live split.

The acceptance test for every later sweep migration is the decision log's
replay: the same candidate rows must reproduce the same per-row effects,
pinned at the bottom of this file.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json

import pytest

from hive.cp import decision_log, live_registry, runner, sweep_kit
from hive.cp.bus_client import LANE_B_REASON

NOW = 1_794_000_000.0
LOOP = "dlq_sweep"


def _row(jid="j1", **more):
    row = {"id": jid, "job_id": jid, "kind": "build:x", "status": "dead-letter", "result": {}}
    row.update(more)
    return row


def _decision(effect, *, row=None, inputs=None, rule="r1", loop=LOOP):
    return sweep_kit.Decision(
        loop=loop,
        rule=rule,
        action=effect.action,
        row=row if row is not None else _row(),
        inputs=dict(inputs or {}),
        effect=effect,
    )


class _RecordingExecutor:
    """A test Executor: records what it was asked to carry out."""

    def __init__(self, outcome=None, fail_for=None, refuse_for=None):
        self.calls = []
        self.outcome = dict(outcome or {})
        self.fail_for = fail_for
        self.refuse_for = refuse_for

    async def execute(self, decision):
        self.calls.append(decision)
        if self.refuse_for is not None and decision.job_id == self.refuse_for:
            raise live_registry.Refused("owner asked to hold")
        if self.fail_for is not None and decision.job_id == self.fail_for:
            raise RuntimeError("bus said 502")
        return {"executed": True, **self.outcome}


class _SpikingExecutor:
    """dry_run must never reach the Executor -- this one proves it."""

    async def execute(self, decision):
        raise AssertionError(f"dry_run called the executor for {decision.action}")


async def _fetch(conn, sql, params=()):
    rows = (await conn.execute(sql, params)).fetchall()
    if hasattr(rows, "__await__"):
        rows = await rows
    return list(rows or ())


def _record(tmp_path, decisions, *, mode="live", dry_run=False, executor=None, per_hour=100):
    """One record() call against a fresh store: the report and the decision rows."""

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
                "VALUES (?, ?, ?, 0, ?)",
                (LOOP, mode, per_hour, NOW),
            )
            report = await sweep_kit.record(conn, decisions, now=NOW, executor=executor, dry_run=dry_run)
            rows = await _fetch(
                conn,
                "SELECT job_id, rule, action, mode, outcome_json FROM decisions ORDER BY rowid",
            )
            return report, rows

    return asyncio.run(scenario())


def test_the_effects_are_data_and_carry_their_execution_names():
    cases = [
        (sweep_kit.SubmitReview(route="muse-1", head="a", base="b"), "submit_review", "automatic"),
        (sweep_kit.Requeue(reason="host down", failed_hosts=("h1",)), "requeue_elsewhere", "automatic"),
        (sweep_kit.Park(reason="needs owner"), "wait", "automatic"),
        (sweep_kit.Close(evidence={"tests": "green"}), "close_with_evidence", "automatic"),
        (
            sweep_kit.WriteFields(updates={"status": "done"}, expected={"status": "running"}),
            "write_fields",
            "automatic",
        ),
        (sweep_kit.Resubmit(reason="transient"), "resubmit", "automatic"),
        (sweep_kit.Escalate(question="who owns this?"), "ask_human", "needs_approval"),
    ]
    for effect, action, tier in cases:
        assert dataclasses.is_dataclass(effect)
        assert effect.action == action
        assert effect.tier == tier
        assert effect.kind  # the WHAT is named
    # the payload travels into the outcome the recorder stores
    assert sweep_kit.Close(evidence={"tests": "green"}).as_outcome() == {
        "effect": "close",
        "evidence": {"tests": "green"},
    }
    assert sweep_kit.Park(reason="x").as_outcome() == {"effect": "park", "reason": "x"}


def test_one_decision_schema_records_the_entry_every_loop_knows(tmp_path):
    decision = _decision(
        sweep_kit.Resubmit(reason="transient", action="resubmit_dead_letter"),
        row=_row("j1"),
        inputs={"evidence": {"original_job_id": "j1", "kind": "build:x"}},
    )
    entry = decision.as_entry()
    assert entry["job_id"] == "j1"
    assert entry["rule"] == "r1"
    assert entry["action"] == "resubmit_dead_letter"
    assert entry["tier"] == "automatic"
    assert entry["inputs"]["evidence"]["original_job_id"] == "j1"
    assert entry["outcome"] == {"effect": "resubmit", "reason": "transient"}
    # one execution name per decision
    with pytest.raises(ValueError):
        sweep_kit.Decision(
            loop=LOOP,
            rule="r1",
            action="resubmit_dead_letter",
            row=_row(),
            inputs={},
            effect=sweep_kit.Park(reason="x"),
        )

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            tick_id = await decision_log.record_tick(conn, LOOP, [decision.row], [entry], now=NOW)
            return await decision_log.load_tick(conn, tick_id)

    tick = asyncio.run(scenario())
    ok, reason = decision_log.same_effects(tick["entries"], [entry])
    assert ok, reason


def test_candidates_cap_and_page_the_scan():
    rows = [_row(f"j{n}") for n in range(1, 8)]
    assert [r["id"] for r in sweep_kit.candidates(rows, lambda r: r["id"] != "j1")] == [f"j{n}" for n in range(2, 8)]
    assert [r["id"] for r in sweep_kit.candidates(rows, cap=3)] == ["j1", "j2", "j3"]
    assert [r["id"] for r in sweep_kit.candidates(rows, cap=3, page=1)] == ["j4", "j5", "j6"]
    assert [r["id"] for r in sweep_kit.candidates(rows, cap=3, page=2)] == ["j7"]
    assert sweep_kit.candidates(rows, cap=0) == []  # a zero cap acts on nothing
    assert sweep_kit.candidates(None) == []


def test_the_budget_stops_actions_and_resumes_next_tick():
    actions = [_decision(sweep_kit.Requeue(reason=f"r{n}"), row=_row(f"j{n}")) for n in (1, 2, 3)]
    note = _decision(sweep_kit.Park(reason="free"), row=_row("j4"))
    admitted, pressure = sweep_kit.Budget(loop=LOOP, per_hour=2).admit(actions + [note])
    # observations pass free; the third action waits for the next window
    assert [d.job_id for d in admitted] == ["j1", "j2", "j4"]
    assert pressure is True
    # and the next window resumes where this one stopped
    assert sweep_kit.Budget(loop=LOOP, per_hour=2, used=2).admit([actions[2]])[0] == []
    admitted, pressure = sweep_kit.Budget(loop=LOOP, per_hour=2, used=1).admit([actions[2]])
    assert [d.job_id for d in admitted] == ["j3"]
    assert pressure is False


def test_lane_b_rows_are_refused_before_any_call(tmp_path):
    assert sweep_kit.guard_lane_b(_row("j1", repo="riskyeats")) == LANE_B_REASON
    assert sweep_kit.guard_lane_b(_row("j1", head_branch="riskyeats/hv-fix")) == LANE_B_REASON
    assert sweep_kit.guard_lane_b(_row("j1", repo="graeae-hive")) == ""
    assert sweep_kit.guard_lane_b(_row("j1"), {"mode_override": LANE_B_REASON}) == LANE_B_REASON

    refused = _decision(sweep_kit.Requeue(reason="nope"), row=_row("j1", repo="riskyeats"))
    ok = _decision(sweep_kit.Requeue(reason="fine"), row=_row("j2", repo="graeae-hive"))
    executor = _RecordingExecutor()
    report, rows = _record(tmp_path, [refused, ok], executor=executor)
    # the refusal happened before any call -- the executor saw only j2
    assert [d.job_id for d in executor.calls] == ["j2"]
    assert report["executed"] == 1
    assert report["refused"] == 1
    modes = {r[0]: r[3] for r in rows}
    assert modes["j1"] == LANE_B_REASON  # recorded as an observation, not an action
    assert modes["j2"] == "live"


def test_dry_run_records_the_effects_and_never_executes(tmp_path):
    decision = _decision(sweep_kit.Requeue(reason="later"), row=_row("j1"))
    report, rows = _record(tmp_path, [decision], dry_run=True, executor=_SpikingExecutor())
    assert report["executed"] == 0
    assert report["recorded"] == 1
    assert [(r[2], r[3]) for r in rows] == [("requeue_elsewhere", "dry_run")]


def test_live_executes_through_the_executor_and_records_the_outcome(tmp_path):
    decision = _decision(sweep_kit.Requeue(reason="host down"), row=_row("j1"))
    executor = _RecordingExecutor(outcome={"host": "h2"})
    report, rows = _record(tmp_path, [decision], executor=executor)
    assert report["executed"] == 1
    assert report["refused"] == 0
    assert executor.calls == [decision]
    job_id, _rule, action, mode, outcome_json = rows[0]
    assert (job_id, action, mode) == ("j1", "requeue_elsewhere", "live")
    outcome = json.loads(outcome_json)
    assert outcome["executed"] is True
    assert outcome["dry_run"] is False
    assert outcome["host"] == "h2"
    assert outcome["effect"] == "requeue"  # the typed payload travels with it


def test_an_observation_is_recorded_but_never_executed(tmp_path):
    note = _decision(sweep_kit.Park(reason="hold"), row=_row("j1"))
    executor = _RecordingExecutor()
    report, rows = _record(tmp_path, [note], executor=executor)
    assert executor.calls == []  # wait is an observation: nothing to execute
    assert report["executed"] == 0
    assert report["failed"] == 0
    assert report["recorded"] == 1
    assert [(r[0], r[2], r[3]) for r in rows] == [("j1", "wait", "dry_run")]


def test_a_handler_refusal_spends_nothing(tmp_path):
    decision = _decision(sweep_kit.Requeue(reason="go"), row=_row("j1"))
    executor = _RecordingExecutor(refuse_for="j1")
    report, rows = _record(tmp_path, [decision], executor=executor)
    # the handler refused its own entry: the action never went out
    assert report["refused"] == 1
    assert report["executed"] == 0
    assert report["failed"] == 0
    assert report["actions_in_window"] == 0  # no unit spent, no crowding out
    outcome = json.loads(rows[0][4])
    assert outcome["live_refused"] == "owner asked to hold"


def test_live_attempts_stay_inside_the_budget(tmp_path):
    decisions = [_decision(sweep_kit.Requeue(reason=f"r{n}"), row=_row(f"j{n}")) for n in (1, 2, 3)]
    executor = _RecordingExecutor()
    report, rows = _record(tmp_path, decisions, executor=executor, per_hour=1)
    # one unit this hour: one attempt, the rest wait for the next window
    assert [d.job_id for d in executor.calls] == ["j1"]
    assert report["executed"] == 1
    assert report["actions_in_window"] == 1
    assert report["budget_exhausted"] is True


def test_the_per_tick_cap_bounds_live_attempts_too(tmp_path, monkeypatch):
    monkeypatch.setattr(runner, "MAX_DECISIONS_PER_TICK", 2)
    decisions = [_decision(sweep_kit.Requeue(reason=f"r{n}"), row=_row(f"j{n}")) for n in (1, 2, 3, 4)]
    executor = _RecordingExecutor()
    report, rows = _record(tmp_path, decisions, executor=executor)
    assert [d.job_id for d in executor.calls] == ["j1", "j2"]
    assert report["capped"] is True
    assert report["budget_exhausted"] is True  # the single "a drop happened" flag


def test_each_attempt_is_durable_before_the_next_runs(tmp_path):
    """The bus has acted -> its record is committed before the next effect runs."""
    seen = []

    class _ProbingExecutor:
        def __init__(self, path):
            self.path = path
            self.calls = []

        async def execute(self, decision):
            self.calls.append(decision.job_id)
            if len(self.calls) == 2:
                # a crash from here on must not lose j1's record
                async with runner.sqlite_connection(self.path) as probe:
                    rows = await _fetch(probe, "SELECT job_id FROM decisions WHERE mode = 'live'")
                seen.append([r[0] for r in rows])
            return {"executed": True}

    async def scenario():
        path = str(tmp_path / "cp.db")
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
                "VALUES (?, 'live', 100, 0, ?)",
                (LOOP, NOW),
            )
            executor = _ProbingExecutor(path)
            await sweep_kit.record(
                conn,
                [
                    _decision(sweep_kit.Requeue(reason="a"), row=_row("j1")),
                    _decision(sweep_kit.Requeue(reason="b"), row=_row("j2")),
                ],
                now=NOW,
                executor=executor,
                dry_run=False,
            )
            return executor

    executor = asyncio.run(scenario())
    assert executor.calls == ["j1", "j2"]
    assert seen == [["j1"]]  # j1's record was already durable when j2 ran


def test_a_failed_effect_is_contained_and_recorded(tmp_path):
    bad = _decision(sweep_kit.Requeue(reason="second"), row=_row("j2"))
    good = _decision(sweep_kit.Requeue(reason="first"), row=_row("j1"))
    executor = _RecordingExecutor(fail_for="j2")
    report, rows = _record(tmp_path, [bad, good], executor=executor)
    assert report["executed"] == 1
    assert report["failed"] == 1
    assert [d.job_id for d in executor.calls] == ["j2", "j1"]  # the failure did not stop the batch
    modes = {r[0]: r[3] for r in rows}
    outcomes = {r[0]: json.loads(r[4]) for r in rows}
    # an executed call records mode=live; a failed call leaves an executed:false
    # observation (the house rule: it must never silence the next tick's attempt)
    assert modes["j1"] == "live"
    assert modes["j2"] == "dry_run"
    assert outcomes["j2"]["executed"] is False
    assert outcomes["j2"]["dry_run"] is True
    assert "RuntimeError" in outcomes["j2"]["error"]
    assert outcomes["j1"]["executed"] is True


def test_a_failed_call_is_retried_next_tick(tmp_path):
    decision = _decision(sweep_kit.Requeue(reason="retry me"), row=_row("j1"))

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
                "VALUES (?, 'live', 100, 0, ?)",
                (LOOP, NOW),
            )
            await sweep_kit.record(
                conn, [decision], now=NOW, executor=_RecordingExecutor(fail_for="j1"), dry_run=False
            )
            second = _RecordingExecutor()
            report = await sweep_kit.record(conn, [decision], now=NOW, executor=second, dry_run=False)
            return second, report

    second, report = asyncio.run(scenario())
    assert [d.job_id for d in second.calls] == ["j1"]  # the failed attempt never silences the retry
    assert report["executed"] == 1


def test_a_stood_decision_is_never_re_executed(tmp_path):
    decision = _decision(sweep_kit.Requeue(reason="again"), row=_row("j1"))

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
                "VALUES (?, 'live', 100, 0, ?)",
                (LOOP, NOW),
            )
            first = _RecordingExecutor()
            await sweep_kit.record(conn, [decision], now=NOW, executor=first, dry_run=False)
            second = _RecordingExecutor()
            report = await sweep_kit.record(conn, [decision], now=NOW, executor=second, dry_run=False)
            return first, second, report

    first, second, report = asyncio.run(scenario())
    assert len(first.calls) == 1
    assert second.calls == []  # the window already has the answer
    assert report["executed"] == 0


def test_one_record_call_is_one_loops_decisions(tmp_path):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await sweep_kit.record(
                conn,
                [
                    _decision(sweep_kit.Park(reason="a"), loop="dlq_sweep"),
                    _decision(sweep_kit.Park(reason="b"), loop="closure_sweep"),
                ],
                now=NOW,
            )

    with pytest.raises(ValueError):
        asyncio.run(scenario())


def test_a_decide_returning_decisions_replays_through_the_harness(tmp_path):
    """The acceptance test for every later migration: same rows -> same effects."""

    rows = [_row("j1"), _row("j2", repo="riskyeats"), _row("j3")]

    def decide(candidate_rows, now):  # a kit-shaped decide: pure, decisions out
        out = []
        for row in candidate_rows:
            if row.get("repo") == "riskyeats":
                out.append(_decision(sweep_kit.Park(reason="lane B"), row=row, rule="lane_b"))
            elif row["id"] == "j1":
                out.append(_decision(sweep_kit.Resubmit(reason="transient"), row=row, rule="classify"))
            else:
                out.append(_decision(sweep_kit.Escalate(question="who?"), row=row, rule="classify"))
        return out

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            entries = [d.as_entry() for d in decide(list(rows), NOW)]
            tick_id = await decision_log.record_tick(conn, LOOP, rows, entries, now=NOW)
            tick = await decision_log.load_tick(conn, tick_id)
            replayed = await decision_log.replay(
                lambda candidate_rows, now: [d.as_entry() for d in decide(candidate_rows, now)],
                tick,
            )
            return decision_log.same_effects(tick["entries"], replayed)

    ok, reason = asyncio.run(scenario())
    assert ok, reason


def test_the_bus_executor_routes_each_effect_to_its_handler():
    seen = []

    def handler(client, entry, row):
        seen.append((client, entry, row))
        return {"executed": True, "host": "h1"}

    async def async_handler(client, entry, row):
        seen.append((client, entry, row))
        return {"executed": True, "async": True}

    async def scenario():
        executor = sweep_kit.BusExecutor(
            client="BUS",
            handlers={(LOOP, "requeue_elsewhere"): handler, (LOOP, "wait"): async_handler},
        )
        sync_out = await executor.execute(_decision(sweep_kit.Requeue(reason="down"), row=_row("j1")))
        async_out = await executor.execute(_decision(sweep_kit.Park(reason="hold"), row=_row("j2")))
        return sync_out, async_out

    sync_out, async_out = asyncio.run(scenario())
    assert sync_out == {"executed": True, "host": "h1"}
    assert async_out == {"executed": True, "async": True}
    client, entry, row = seen[0]
    assert client == "BUS"
    assert row["id"] == "j1"
    assert entry["action"] == "requeue_elsewhere"

    async def missing():
        await sweep_kit.BusExecutor(client=None, handlers={}).execute(_decision(sweep_kit.Park(reason="x")))

    with pytest.raises(LookupError):
        asyncio.run(missing())
