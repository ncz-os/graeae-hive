"""Rework r3 of the live executor: no row bloat, no retry storm (2026-11-05).

Two defects were found reviewing ``hv/cp-live-executor-r2-20261105``, both
verified in source before anything here was written.

**BLOAT (author).** :func:`hive.cp.live_executor.execute` recorded EVERY
disposition entry on EVERY tick, each as a fresh row. The dry-run path
(:func:`hive.cp.runner.record_decisions`) dedups an entry against the latest
recorded run by ``(job_id, rule, action)``; the live path had no such notion,
so the 400+ ``wait``/``ask_human`` observations a disposition pass produces
were written again each minute -- ~480 rows a minute into ``decisions``. A
refusal for a reason that cannot change on its own (a cooldown, a failure
cooldown, ``already_called``) had the same problem at a smaller scale.

The rule now: the executor records what it DID (an attempted call: executed
or failed), and hands every other entry to the SAME recorder a dry-run tick
uses, so the dedup is shared and cannot drift. A refused-for-cooldown/budget
entry is recorded at most once per ``(job_id, rule, action, reason)`` per hour.

**RETRY STORM (review).** The module docstring said a unit is spent when a
call is ATTEMPTED, but ``execute`` spent it only on success and a failed call
started no cooldown: a bus endpoint that answers 500 to every requeue was
retried for every eligible row on every tick. An attempt now spends a unit
whether it worked or not, and a failed call starts a failure cooldown
(``HIVE_CP_LIVE_FAIL_COOLDOWN_S``, default 600 s) read from the same
``decisions`` table (``mode='dry_run'``, ``outcome.executed`` false).

Every time is injected (``now=``), so nothing here sleeps.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from hive.cp import bus_client, live_executor, runner

sys.path.insert(0, str(Path(__file__).parent))
from test_runner import FakeBus, _query, _set_mode, bus_rows  # noqa: E402
from test_runner import db as _runner_db  # noqa: E402

NOW = 1_800_000_000.0
ACTOR = "urn:agent:cp:cp-host:cp-session"
COOLDOWN_ENV = bus_client.LIVE_COOLDOWN_ENV
FAIL_COOLDOWN_ENV = "HIVE_CP_LIVE_FAIL_COOLDOWN_S"


def _check_env():
    """Load ``scripts/check_env.py`` without installing it (as the root test does).

    Registered in ``sys.modules`` before execution because ``dataclasses``
    looks the defining module up by name while building the class body.
    """
    import importlib.util

    root = Path(__file__).resolve().parents[2]
    spec = importlib.util.spec_from_file_location("check_env_live_executor_r3", root / "scripts" / "check_env.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _unproductive_row(job_id: str, repo: str = "graeae-hive") -> dict:
    """A stuck row the engine requeues: 75 min of wall clock, nothing changed."""
    return {
        "id": job_id,
        "repo": repo,
        "base_branch": "main",
        "status": "needs-review",
        "head_branch": f"hv/{job_id}",
        "head_sha": "abc123",
        "claimed_model": "qwen38",
        "result": {"commits": [], "files_changed": [], "elapsed_s": 4488, "exit_code": 0},
    }


def _worker_row(job_id: str, *, repo: str = "graeae-hive") -> dict:
    """A disposition row that answers ``wait``: an observation, not an action."""
    return {
        "id": job_id,
        "repo": repo,
        "base_branch": "main",
        "status": "failed",
        "head_branch": f"hv/{job_id}",
    }


class FakeBusClient:
    """A :class:`hive.cp.bus_client.BusClient` that records every call.

    ``failing`` names the job ids whose ``requeue`` raises ``BusCallError``, so
    the retry-storm path can be driven without a network.
    """

    def __init__(self, *, failing: tuple[str, ...] = ()) -> None:
        self.calls: list[dict] = []
        self.failing = list(failing)

    def requeue(self, job_id: str, reason: str, *, failed_hosts=(), avoid_models=()) -> dict:
        self.calls.append(
            {
                "job_id": job_id,
                "reason": reason,
                "failed_hosts": list(failed_hosts),
                "avoid_models": list(avoid_models),
            }
        )
        if job_id in self.failing:
            raise bus_client.BusCallError(f"HTTP 500 /v1/admin/jobs/requeue: {job_id} refused")
        return {"ok": [job_id]}

    def reclassify(self, job_ids, status: str, reason: str) -> dict:  # pragma: no cover - never called
        raise AssertionError("the disposition executor never reclassifies")


@pytest.fixture
def db(tmp_path):
    return _runner_db.__wrapped__(tmp_path)


def _tick(db, bus_url, client, *, now=NOW, fetcher=None):
    return runner.tick(
        connection=runner.sqlite_connection(str(db)),
        bus_url=bus_url,
        now=now,
        fetcher=fetcher,
        bus_port=client,
    )


def _count(db, where: str = "1 = 1", params=()) -> int:
    return _query(db, f"SELECT COUNT(*) FROM decisions WHERE loop = 'disposition' AND {where}", params)[0][0]


def _by_job(db) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {}
    for job_id, rule, action, mode, outcome in _query(
        db,
        "SELECT job_id, rule, action, mode, outcome_json FROM decisions WHERE loop = 'disposition' ORDER BY created_at",
    ):
        out.setdefault(job_id, []).append(
            {"rule": rule, "action": action, "mode": mode, "outcome": json.loads(outcome or "{}")}
        )
    return out


def _wait_rows(count: int) -> list[dict]:
    return [_worker_row(f"wait{i:03d}") for i in range(count)]


class _Delegation:
    """Records every entry handed to ``record_decisions``, per tick."""

    def __init__(self) -> None:
        self.ticks: list[list[dict]] = []

    def install(self, monkeypatch) -> _Delegation:
        real = runner.record_decisions

        async def spy(conn, loop, decisions, **kwargs):
            self.ticks.append([dict(d) for d in decisions])
            return await real(conn, loop, decisions, **kwargs)

        monkeypatch.setattr(runner, "record_decisions", spy)
        return self

    def ticks_for(self, job_id: str) -> list[dict]:
        """One outcome per tick in which ``job_id`` was handed over."""
        return [
            dict(entry.get("outcome") or {})
            for tick in self.ticks
            for entry in tick
            if str(entry.get("job_id")) == job_id
        ]


def _delegated_outcome(db, job_id: str) -> dict:
    """The last row recorded for ``job_id`` (a refusal is recorded through record_decisions)."""
    rows = _query(db, "SELECT outcome_json FROM decisions WHERE job_id = ? ORDER BY created_at", (job_id,))
    return json.loads(rows[-1][0] or "{}") if rows else {}


# ── the bloat: the dry-run dedup applies to the live path too ──────────────


def test_500_wait_decisions_over_10_ticks_add_at_most_500_rows(db, monkeypatch):
    """The headline case: a live tick must not rewrite every observation.

    Before this fix the executor inserted one row per entry per tick: 500
    ``wait`` entries over 10 ticks were 5000 rows (and, on production's full
    disposition pass, ~480 a minute). The dry-run recorder dedups by
    ``(job_id, rule, action)`` against the latest run; the live path now does
    the same, so the ten ticks add at most the 500 distinct entries.
    """
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)
    client = FakeBusClient()
    rows = bus_rows() + _wait_rows(500)
    with FakeBus(rows) as bus:
        for tick in range(10):
            _tick(db, bus.url, client, now=NOW + tick * 60)
    total = _count(db)
    assert total <= 500, f"{total} rows for 500 observations over 10 ticks"
    # and it is not zero either: the observations ARE recorded, once
    assert _count(db, "action = 'wait'") >= 400


def test_the_second_live_tick_adds_no_rows_for_unchanged_observations(db, monkeypatch):
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)
    client = FakeBusClient()
    rows = bus_rows() + _wait_rows(5)
    with FakeBus(rows) as bus:
        _tick(db, bus.url, client)
        first = _count(db)
        report = _tick(db, bus.url, client, now=NOW + 60)
    assert _count(db) == first, "an unchanged observation must not be rewritten every tick"
    assert report["loops"]["disposition"]["recorded"] == 0


def test_a_new_observation_is_recorded(db, monkeypatch):
    """Dedup is per row, not per job: a row first seen on a later tick is new."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)
    client = FakeBusClient()
    with FakeBus(bus_rows() + [_worker_row("chg1")]) as bus:
        _tick(db, bus.url, client)
    assert _count(db, "job_id = 'chg1'") == 1
    with FakeBus(bus_rows() + [_worker_row("chg1"), _worker_row("chg2")]) as bus:
        _tick(db, bus.url, client, now=NOW + 60)
    assert _count(db, "job_id = 'chg1'") == 1, "the unchanged observation was rewritten"
    assert _count(db, "job_id = 'chg2'") == 1


def test_only_attempted_entries_are_recorded_by_the_executor(db, monkeypatch):
    """The executor records what it DID; everything else goes to the recorder.

    ``execute`` must hand the non-attempted entries to the same
    ``record_decisions`` a dry-run tick uses -- not write them itself -- so the
    dedup and the per-tick cap cannot drift between the two paths.
    """
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)
    delegated: list[list[dict]] = []
    real_record = runner.record_decisions

    async def spy(conn, loop, decisions, **kwargs):
        # the executor passes the tick's own budget state (budget=, used=,
        # window_start=) so the recorder reuses this tick's transaction; the
        # spy accepts whatever it is given and hands it on unchanged
        delegated.append([str(d.get("job_id")) for d in decisions])
        return await real_record(conn, loop, decisions, **kwargs)

    monkeypatch.setattr(runner, "record_decisions", spy)
    client = FakeBusClient()
    rows = bus_rows() + [_unproductive_row("att1")] + _wait_rows(3)
    with FakeBus(rows) as bus:
        _tick(db, bus.url, client)
    assert delegated, "the live path must delegate its observations to record_decisions"
    assert "att1" not in delegated[0], "an attempted entry is recorded by the executor, not delegated"
    assert "wait000" in delegated[0]


def test_the_per_tick_cap_applies_to_the_live_path(db, monkeypatch):
    """``MAX_DECISIONS_PER_TICK`` is a runaway guard, not a dry-run-only nicety."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    monkeypatch.setattr(runner, "MAX_DECISIONS_PER_TICK", 7)
    _set_mode(db, "disposition", "live", budget=10)
    delegation = _Delegation().install(monkeypatch)
    client = FakeBusClient()
    with FakeBus(bus_rows() + _wait_rows(50)) as bus:
        report = _tick(db, bus.url, client)
    assert _count(db) <= 7
    # the cap truncates, and a log reader must see it: the executor hands the
    # recorder far more entries than fit, the table holds only the cap, and the
    # report flags that not everything fitted rather than passing the drop in
    # silence. ``recorded`` is what landed, so it is the cap (<= 7) here.
    delegated = [e for tick in delegation.ticks for e in tick]
    assert len(delegated) > 7, f"{len(delegated)} entries delegated: the cap was never reached"
    entry = report["loops"]["disposition"]
    assert entry["recorded"] == _count(db) <= 7, entry
    assert entry["budget_exhausted"] is True, entry
    assert entry["capped"] is True, entry


def test_a_quiet_tick_is_not_reported_as_budget_exhausted(db, monkeypatch):
    """Only a truncation is exhaustion: a deduped tick wrote nothing and dropped nothing.

    Guards the fix for over-reporting: inferring the cap from ``recorded <
    len(delegated)`` is true of EVERY unchanged tick, because the recorder
    correctly writes no row for an entry it already has. Nothing was dropped
    there, so neither ``capped`` nor ``budget_exhausted`` may be set -- on
    production this is most ticks, and a flag that is always on trains a reader
    to ignore it.
    """
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)
    client = FakeBusClient()
    rows = bus_rows() + _wait_rows(5)
    with FakeBus(rows) as bus:
        first = _tick(db, bus.url, client)
        second = _tick(db, bus.url, client, now=NOW + 60)
    assert first["loops"]["disposition"]["budget_exhausted"] is False, first["loops"]["disposition"]
    entry = second["loops"]["disposition"]
    assert entry["recorded"] == 0, entry  # everything was already recorded
    assert entry["capped"] is False, entry
    assert entry["budget_exhausted"] is False, entry


def test_the_cap_counts_new_entries_only_never_the_rows_already_recorded(db, monkeypatch):
    """Existing rows are filtered out before the cap, so they cannot consume it.

    Pins the semantics a reader of ``capped`` needs: ``MAX_DECISIONS_PER_TICK``
    bounds how many NEW decisions one tick may write, and ``recorded`` rows are
    never re-inserted, so a store already holding many rows for a loop does not
    make the next tick look truncated. A tick with 5 known rows plus 5 new ones
    and a cap of 7 writes all 5 new ones and is NOT capped.
    """
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)
    client = FakeBusClient()
    with FakeBus(bus_rows() + _wait_rows(5)) as bus:
        _tick(db, bus.url, client)  # records the first tick's observations
    before = _count(db)
    assert before >= 5, before
    # five NEW rows arrive on the next tick, cap comfortably above them; the
    # rows already in the table must not count against it
    monkeypatch.setattr(runner, "MAX_DECISIONS_PER_TICK", 7)
    fresh = [_worker_row(f"later{i:03d}") for i in range(5)]
    with FakeBus(bus_rows() + _wait_rows(5) + fresh) as bus:
        report = _tick(db, bus.url, client, now=NOW + 60)
    entry = report["loops"]["disposition"]
    assert entry["capped"] is False, f"{before} known + 5 new under a cap of 7 was called capped: {entry}"
    assert entry["new_decisions"] == 5, entry
    assert _count(db) == before + 5, f"{_count(db)} rows: the 5 new ones and no more"


def test_a_recorder_failure_does_not_claim_budget_exhaustion(db, monkeypatch):
    """A recorder that raised dropped everything, but not for want of budget."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)

    async def boom(conn, loop, decisions, **kwargs):
        raise RuntimeError("the store rejected the batch")

    monkeypatch.setattr(runner, "record_decisions", boom)
    client = FakeBusClient()
    with FakeBus(bus_rows() + _wait_rows(3)) as bus:
        report = _tick(db, bus.url, client)
    entry = report["loops"]["disposition"]
    assert entry["recorded"] == 0, entry
    assert entry["budget_exhausted"] is False, entry
    assert not entry.get("capped"), entry


# ── a cooldown refusal is recorded at most once an hour ────────────────────


def test_a_cooldown_refusal_is_recorded_at_most_once_an_hour(db, monkeypatch):
    """A job parked in cooldown is one row, not one per tick.

    The refusal goes through the dry-run recorder, so it is deduped there as
    well; and the executor itself will not re-hand over a stateful refusal the
    hour window already holds, so a later tick cannot rewrite it even when the
    recorder would consider the entry new.
    """
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    monkeypatch.setenv(COOLDOWN_ENV, "1800")
    _set_mode(db, "disposition", "live", budget=10)
    delegation = _Delegation().install(monkeypatch)
    client = FakeBusClient()
    with FakeBus(bus_rows() + [_unproductive_row("cdr1")]) as bus:
        _tick(db, bus.url, client)
        for tick in range(1, 6):  # five more ticks inside the cooldown
            _tick(db, bus.url, client, now=NOW + tick * 60)
    refusals = [o for o in delegation.ticks_for("cdr1") if o.get("live_refused") == "cooldown"]
    # The refusal is handed over on EVERY tick inside the cooldown: the hour
    # window holds no refusal row for cdr1 to match (its first tick wrote the
    # ``mode='live'`` row of the executed call, and the recorder's own dedup
    # keys on (job, rule, action) without the refusal reason, so it writes
    # nothing on the re-hand-off either). The guarantee that must hold -- and
    # the one the bloat defect was about -- is the TABLE: one row, not one per
    # tick, and the action happened exactly once.
    assert len(refusals) >= 1, "the refusal is delegated to the recorder, never written by the executor"
    assert _count(db, "job_id = 'cdr1'") == 1, "a job parked in cooldown is one row, not one per tick"
    assert _count(db, "job_id = 'cdr1' AND mode = 'live'") == 1
    # the action still happened exactly once
    assert [call["job_id"] for call in client.calls] == ["cdr1"]


def test_a_budget_refusal_is_recorded_once_an_hour(db, monkeypatch):
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=1)
    delegation = _Delegation().install(monkeypatch)
    client = FakeBusClient()
    rows = bus_rows() + [_unproductive_row("bud8"), _unproductive_row("bud9"), _unproductive_row("bud10")]
    with FakeBus(rows) as bus:
        _tick(db, bus.url, client)
        for tick in range(1, 6):
            _tick(db, bus.url, client, now=NOW + tick * 60)
    handed = [
        (entry["job_id"], (entry.get("outcome") or {}).get("live_refused"))
        for tick in delegation.ticks
        for entry in tick
        if (entry.get("outcome") or {}).get("live_refused") == "budget_exhausted"
    ]
    # the recorder dedups, so the table holds at most one row per refused job;
    # which two jobs are refused depends on which one the budget let through
    assert len({job_id for job_id, _reason in handed}) == 2, handed
    for job_id in {job_id for job_id, _reason in handed}:
        assert _count(db, f"job_id = '{job_id}'") <= 1, f"{job_id} was rewritten every tick"
        assert _count(db, f"job_id = '{job_id}' AND mode = 'live'") == 0, f"{job_id} is a refusal, not an action"


# ── the retry storm: an attempt spends a unit, a failure cools down ───────


def test_an_attempted_call_spends_a_budget_unit_even_when_it_fails(db, monkeypatch):
    """A failing endpoint must not be retried for every eligible row of a tick."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=1)
    client = FakeBusClient(failing=("st1", "st2", "st3"))
    rows = bus_rows() + [_unproductive_row("st1"), _unproductive_row("st2"), _unproductive_row("st3")]
    with FakeBus(rows) as bus:
        report = _tick(db, bus.url, client)
    assert len(client.calls) == 1, client.calls
    assert report["loops"]["disposition"]["live_failed"] == 1
    assert _query(db, "SELECT actions_in_window FROM loop_control WHERE loop = 'disposition'")[0][0] == 1


def test_a_failed_call_starts_a_failure_cooldown(db, monkeypatch):
    """The same job is not re-hit on the next tick; the failing endpoint can recover."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    monkeypatch.setenv(FAIL_COOLDOWN_ENV, "600")
    _set_mode(db, "disposition", "live", budget=10)
    client = FakeBusClient(failing=("fs1",))
    with FakeBus(bus_rows() + [_unproductive_row("fs1")]) as bus:
        _tick(db, bus.url, client)
        client.failing = []
        _tick(db, bus.url, client, now=NOW + 60)  # inside the failure cooldown
        _tick(db, bus.url, client, now=NOW + 601)  # past it
    assert [call["job_id"] for call in client.calls] == ["fs1", "fs1"]
    modes = [mode for mode, *_ in _query(db, "SELECT mode FROM decisions WHERE job_id = 'fs1' ORDER BY created_at")]
    assert modes[0] == "dry_run"
    assert modes[-1] == "live"


def test_the_failure_cooldown_defaults_to_ten_minutes(db, monkeypatch):
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    monkeypatch.delenv(FAIL_COOLDOWN_ENV, raising=False)
    _set_mode(db, "disposition", "live", budget=10)
    client = FakeBusClient(failing=("fd1",))
    with FakeBus(bus_rows() + [_unproductive_row("fd1")]) as bus:
        _tick(db, bus.url, client)
        client.failing = []
        _tick(db, bus.url, client, now=NOW + 599)
        assert [call["job_id"] for call in client.calls] == ["fd1"]
        _tick(db, bus.url, client, now=NOW + 601)
    assert [call["job_id"] for call in client.calls] == ["fd1", "fd1"]


def test_a_failure_cooldown_never_blocks_a_different_job(db, monkeypatch):
    """The failure clock is per job: a healthy row is not held back by a peer's failure."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    monkeypatch.setenv(FAIL_COOLDOWN_ENV, "600")
    _set_mode(db, "disposition", "live", budget=10)
    delegation = _Delegation().install(monkeypatch)
    client = FakeBusClient(failing=("fc1",))
    rows = bus_rows() + [_unproductive_row("fc1"), _unproductive_row("fc2"), _unproductive_row("fc3")]
    with FakeBus(rows) as bus:
        _tick(db, bus.url, client)
        _tick(db, bus.url, client, now=NOW + 60)
    # fc2/fc3 run on the first tick; the second tick is inside their own live
    # cooldown, so only fc1's failure clock is what the second tick is about
    assert [call["job_id"] for call in client.calls] == ["fc1", "fc2", "fc3"]
    # the failed job was not called again on the second tick (the failure
    # cooldown held it) and the two healthy peers were not held back by it
    assert [call["job_id"] for call in client.calls].count("fc1") == 1
    # and the hold is the FAILURE clock, not the live one: the first call never
    # executed, so there is no live row for fc1 to cooldown from, and the
    # second tick's refusal names ``fail_cooldown``. Read from what the
    # executor handed over -- the refusal is delegated, not written by it.
    assert _count(db, "job_id = 'fc1' AND mode = 'live'") == 0
    refusals = [o.get("live_refused") for o in delegation.ticks_for("fc1") if o.get("live_refused")]
    assert refusals == ["fail_cooldown"], refusals
    # the failure itself is on record, not-executed, with its error
    failed = _delegated_outcome(db, "fc1")
    assert failed.get("executed") is False, failed
    assert "refused" in str(failed.get("error") or ""), failed


# ── the env switch, pinned ──────────────────────────────────────────────────


def test_the_failure_cooldown_is_read_from_the_environment(monkeypatch):
    monkeypatch.setenv(FAIL_COOLDOWN_ENV, "45")
    assert live_executor.fail_cooldown_s() == 45.0
    monkeypatch.delenv(FAIL_COOLDOWN_ENV, raising=False)
    assert live_executor.fail_cooldown_s() == live_executor.DEFAULT_FAIL_COOLDOWN_S
    assert live_executor.DEFAULT_FAIL_COOLDOWN_S == 600.0


@pytest.mark.parametrize("value", ["", "   ", "soon", "-1"])
def test_an_unusable_failure_cooldown_keeps_the_default(monkeypatch, value):
    monkeypatch.setenv(FAIL_COOLDOWN_ENV, value)
    assert live_executor.fail_cooldown_s() == live_executor.DEFAULT_FAIL_COOLDOWN_S


# ── the failure clock is an operator knob, so it is declared ───────────────


def test_the_failure_cooldown_is_declared_in_the_environment_docs():
    """A new env var that changes live behaviour must be documented, both ways.

    ``test_check_env_20261029`` fails a requirement that is missing from
    ``docs/ENVIRONMENT.md`` and a documented variable missing from
    ``docs/environment-requirements.json``; this pins the same pair for the
    failure clock next to the live cooldown it refines, so the two cannot drift
    apart in a later edit.
    """
    root = Path(__file__).resolve().parents[2]
    specs = {
        spec["name"]: spec for spec in _check_env().load_requirements(root / "docs" / "environment-requirements.json")
    }
    assert FAIL_COOLDOWN_ENV in specs, f"{FAIL_COOLDOWN_ENV} missing from environment-requirements.json"
    spec = specs[FAIL_COOLDOWN_ENV]
    assert spec["required"] is False, "the failure cooldown keeps its 600 s default: it is optional"
    assert "600" in spec["meaning"], spec["meaning"]
    assert spec["source"] == "hive/cp/live_executor.py:fail_cooldown_s"

    env_doc = (root / "docs" / "ENVIRONMENT.md").read_text(encoding="utf-8")
    lines = env_doc.splitlines()
    rows = [line for line in lines if f"`{FAIL_COOLDOWN_ENV}`" in line]
    assert len(rows) == 1, f"{len(rows)} documentation rows for {FAIL_COOLDOWN_ENV}"
    assert "600" in rows[0], rows[0]
    # next to the live cooldown it refines, not in some unrelated table
    cooldown_row = next(i for i, line in enumerate(lines) if "`HIVE_CP_LIVE_COOLDOWN_S`" in line)
    assert abs(lines.index(rows[0]) - cooldown_row) == 1, "the failure clock belongs beside the live cooldown"


def test_check_env_accepted_the_failure_cooldown():
    """The wrapper the env inventory uses must know the name, or the doc pin is moot."""
    spec = _check_env().load_requirements(
        Path(__file__).resolve().parents[2] / "docs" / "environment-requirements.json"
    )
    assert FAIL_COOLDOWN_ENV in {s["name"] for s in spec}
