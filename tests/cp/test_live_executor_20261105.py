"""The disposition loop's live executor (2026-11-05).

``hive/cp/bus_client.py`` shipped every switch the live loop needs
(``actor_urn()``, ``live_actions()``, ``live_cooldown_s()``,
``exclusion_reason()`` and ``HttpBusClient``), but ``runner.tick_async`` never
called them: for a loop whose mode is ``live`` the tick logged
``live not enabled`` and recorded ``dry_run`` decisions. Production proved it
(2026-11-05): ``loop_control disposition=live`` changed nothing.

``hive/cp/live_executor.py`` is the executor for the DISPOSITION loop only.
After ``decide_disposition`` returns its entries, a tick whose
``loop_control.mode`` is ``live`` AND whose ``bus_client.actor_urn()`` is
non-empty executes the safe ones:

* the entry's ``tier`` is ``automatic``;
* its ``action`` is in ``bus_client.live_actions()`` (``requeue_elsewhere`` by
  default);
* it carries no ``mode_override`` / ``lane_b_excluded`` flag;
* ``bus_client.exclusion_reason(row) == ""`` (lane B is never acted on);
* the job is not inside ``live_cooldown_s`` of a decision THIS executor already
  executed live;
* the loop's ``actions_per_hour`` budget still has a unit for it.

Then ``requeue`` is the only action available, and it is called through the
injected bus client. The decision row records ``mode='live'`` with
``{executed: true, response: ...}``; a failure records ``mode='dry_run'`` with
``{executed: false, error: ...}`` and the tick carries on with the next row.

A missing actor URN, or a mode other than ``live``, is exactly the dry run
(no bus client at all). Every other loop stays ``dry_run`` whatever its mode
says. No loop mode or default is changed by this module.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from hive.cp import bus_client, live_executor, live_registry, runner

sys.path.insert(0, str(Path(__file__).parent))
from test_runner import FakeBus, _query, _set_mode, bus_rows  # noqa: E402
from test_runner import db as _runner_db  # noqa: E402

NOW = 1_800_000_000.0
ACTOR = "urn:agent:cp:cp-host:cp-session"
COOLDOWN_ENV = bus_client.LIVE_COOLDOWN_ENV
#: the failure clock r3 added: a job whose call FAILED waits this long (default 600).
FAIL_COOLDOWN_ENV = "HIVE_CP_LIVE_FAIL_COOLDOWN_S"


def _unproductive_row(job_id: str, repo: str = "graeae-hive", *, status: str = "needs-review") -> dict:
    """A stuck row the engine requeues: 75 min of wall clock, nothing changed."""
    return {
        "id": job_id,
        "repo": repo,
        "base_branch": "main",
        "status": status,
        "head_branch": f"hv/{job_id}",
        "head_sha": "abc123",
        "claimed_model": "qwen38",
        "result": {"commits": [], "files_changed": [], "elapsed_s": 4488, "exit_code": 0},
    }


def _worker_row(job_id: str, *, repo: str = "graeae-hive") -> dict:
    """A disposition row that answers ``wait``: an observation, not an action.

    A failed row is derived as ``closed``, which the disposition loop owns, and
    with no actionable class it waits for a human (``wait`` or a question).
    """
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
    the error path can be asserted without a network.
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


def _decisions(db) -> dict[str, dict]:
    out = {}
    for job_id, rule, action, tier, mode, inputs, outcome in _query(
        db,
        "SELECT job_id, rule, action, tier, mode, inputs_json, outcome_json FROM decisions WHERE loop = 'disposition'",
    ):
        out[job_id] = {
            "rule": rule,
            "action": action,
            "tier": tier,
            "mode": mode,
            "inputs": json.loads(inputs or "{}"),
            "outcome": json.loads(outcome or "{}"),
        }
    return out


def _tick(db, bus_url, client, *, now=NOW, fetcher=None):
    return runner.tick(
        connection=runner.sqlite_connection(str(db)),
        bus_url=bus_url,
        now=now,
        fetcher=fetcher,
        bus_port=client,
    )


def test_a_wait_observation_is_not_a_refusal(db, monkeypatch):
    """Live 2026-11-07: `live_refused: 1470` on a disposition tick, all `wait`.

    The disposition decider emits one entry per lifecycle row; a row that answers
    `wait` is an OBSERVATION -- no gate stopped an action, because `wait` was
    never one. Counting them as refusals buried the two real ones (the merge
    train's `secret_gate_not_clean` / `suite_unknown`) in 1470.
    """
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)
    with FakeBus(bus_rows() + [_worker_row("wskip1")]) as bus:
        report = _tick(db, bus.url, FakeBusClient())
    entry = report["loops"]["disposition"]
    assert entry["live_refused"] == 0, entry
    assert entry["live_skipped"] == 3, entry  # the fixture's three wait rows


def test_only_a_no_op_action_the_allow_list_lacks_is_an_observation():
    """The classification is narrow: `wait` + the allow-list gate, nothing else.

    A tier, a cooldown, a budget or a handler refusal is a REAL refusal -- an
    action was stopped -- and must keep counting as one.
    """
    assert live_executor.is_observation({"action": "wait"}, "action_not_allowed:wait")
    assert live_executor.is_observation({"action": ""}, "action_not_executable:")
    assert not live_executor.is_observation({"action": "requeue_elsewhere"}, "tier:needs_approval")
    assert not live_executor.is_observation({"action": "requeue_elsewhere"}, "cooldown")
    assert not live_executor.is_observation({"action": "requeue_elsewhere"}, "budget_exhausted")
    assert not live_executor.is_observation({"action": "wait"}, "budget_exhausted")


# ── the scheduler, pure ─────────────────────────────────────────────────────


class _Row(dict):
    """A mapping that also answers attribute access (``exclusion_reason`` reads both)."""

    def __getattr__(self, name):
        try:
            return self[name]
        except KeyError as exc:  # pragma: no cover - defensive
            raise AttributeError(name) from exc


def _plan(**over):
    entry = {
        "job_id": "j1",
        "rule": "route_unproductive: nothing changed",
        "action": "requeue_elsewhere",
        "tier": "automatic",
        "inputs": {},
        "outcome": {},
    }
    entry.update(over)
    return entry


# ── a tick in `live` mode with an actor URN executes the allowed action ─────


def test_a_live_tick_executes_the_allowed_action(db, monkeypatch):
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)
    client = FakeBusClient()
    with FakeBus(bus_rows() + [_unproductive_row("lv1")]) as bus:
        report = _tick(db, bus.url, client)
    assert [call["job_id"] for call in client.calls] == ["lv1"]
    call = client.calls[0]
    # the reason is the decision's rule text, and the claiming host is named
    assert call["reason"] == "route_unproductive: the author changed nothing in 74 min; re-offer on another route"
    assert call["failed_hosts"] == []
    recorded = _decisions(db)["lv1"]
    assert recorded["action"] == "requeue_elsewhere"
    assert recorded["mode"] == "live"
    assert recorded["outcome"]["executed"] is True
    assert recorded["outcome"]["response"] == {"ok": ["lv1"]}
    assert report["loops"]["disposition"]["live_executed"] == 1
    assert report["loops"]["disposition"]["live_not_enabled"] is False


def test_the_tick_reaches_the_executor_through_execute_live(db, monkeypatch):
    """Pin the WIRING, not just the logic: tick_async -> execute_live -> live_executor.execute.

    A review claimed the executor was never invoked from ``tick_async`` and that
    the ``rows`` mapping was never passed. Assert the call chain and its
    arguments directly, so a future refactor that drops the call, or passes no
    rows, fails here instead of silently reverting to dry_run.
    """
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)
    seen: list[dict] = []
    real_execute = live_executor.execute

    async def spy(conn, entries, **kwargs):
        seen.append({"entries": list(entries), "kwargs": kwargs})
        return await real_execute(conn, entries, **kwargs)

    monkeypatch.setattr(live_executor, "execute", spy)
    client = FakeBusClient()
    with FakeBus(bus_rows() + [_unproductive_row("wr1")]) as bus:
        report = _tick(db, bus.url, client)

    assert len(seen) == 1, "the disposition loop must call the executor exactly once per tick"
    call = seen[0]
    # the rows mapping the lane-B check needs is built from the lifecycle rows
    assert call["kwargs"]["rows"], "execute() must receive a non-empty job_id -> row mapping"
    assert "wr1" in call["kwargs"]["rows"]
    assert call["kwargs"]["rows"]["wr1"].get("job_id") == "wr1"
    assert call["kwargs"]["client"] is client
    assert call["kwargs"]["budget"] == 10
    # and the executor's summary is merged into the tick report
    assert report["loops"]["disposition"]["live_executed"] == 1
    assert report["loops"]["disposition"]["actions_in_window"] == 1
    assert [c["job_id"] for c in client.calls] == ["wr1"]


def test_the_failed_host_a_live_requeue_names_is_the_claiming_host(db, monkeypatch):
    """A worker/daemon fault is re-offered, and never to the host that faulted."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)
    row = {
        "id": "dh1",
        "repo": "graeae-hive",
        "base_branch": "main",
        "status": "needs-review",
        "head_branch": "hv/dh1",
        "claimed_by": "urn:agent:worker:build-a:sess-1",
        # the run's spend is recorded INSIDE the result text (runner.total_cost
        # reads ``"total_cost_usd": N`` there); a proven zero is what makes the
        # wedge a worker fault and not an author failure.
        "result": {
            "error": "session 1 cancel not confirmed after 2 attempt(s) "
            "(daemon did not acknowledge session/cancel within 4.9s)\n"
            '{"total_cost_usd": 0}',
        },
    }
    client = FakeBusClient()
    with FakeBus(bus_rows() + [row]) as bus:
        _tick(db, bus.url, client)
    assert [call["job_id"] for call in client.calls] == ["dh1"]
    assert client.calls[0]["failed_hosts"] == ["build-a"]


# ── the refusals: each one is a dry-run record and no call ─────────────────


def _assert_not_executed(db, job_id: str) -> None:
    recorded = _decisions(db)[job_id]
    assert recorded["mode"] == "dry_run", recorded
    assert not recorded["outcome"].get("executed"), recorded


@pytest.mark.parametrize("repo", ["riskyeats", "etlantis", "calliope"])
def test_a_lane_b_repo_is_never_executed_live(db, monkeypatch, repo):
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)
    client = FakeBusClient()
    with FakeBus(bus_rows() + [_unproductive_row("lb1", repo=repo)]) as bus:
        _tick(db, bus.url, client)
    assert client.calls == []
    _assert_not_executed(db, "lb1")
    # the engine refuses the owner's lane before the executor sees it
    # (``lane_b_owner``); riskyeats additionally carries the live-mode flag.
    recorded = _decisions(db)["lb1"]
    if repo == "riskyeats":
        assert recorded["outcome"]["lane_b_excluded"] is True
    else:
        assert recorded["rule"].startswith("lane_b_owner:"), recorded["rule"]
    assert not recorded["outcome"].get("executed")


def test_a_lane_b_row_with_no_repo_column_is_read_from_its_description(db, monkeypatch):
    """The row's repo is undetermined; its delivery preamble still names the lane."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)
    row = _unproductive_row("lb2")
    row.pop("repo")
    row["description"] = (
        "RULES: work only in your job workspace.\nREPO: riskyeats ssh://example.invalid/riskyeats.git\n"
    )
    client = FakeBusClient()
    with FakeBus(bus_rows() + [row]) as bus:
        _tick(db, bus.url, client)
    assert client.calls == []
    _assert_not_executed(db, "lb2")


def test_a_non_allow_listed_action_is_not_executed(db, monkeypatch):
    """Only ``live_actions()`` (default ``requeue_elsewhere``) may run live."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    monkeypatch.setenv(bus_client.LIVE_ACTIONS_ENV, "reclassify")
    _set_mode(db, "disposition", "live", budget=10)
    client = FakeBusClient()
    with FakeBus(bus_rows() + [_unproductive_row("na1")]) as bus:
        _tick(db, bus.url, client)
    assert client.calls == []
    _assert_not_executed(db, "na1")
    assert _decisions(db)["na1"]["action"] == "requeue_elsewhere"


@pytest.mark.parametrize("tier", ["needs_approval", "never_automatic", "", None])
def test_a_non_automatic_tier_is_never_allowed(tier):
    """A decision the engine tiered below ``automatic`` is recorded, never executed."""
    reason = live_executor.blocking_reason(
        _plan(tier=tier), calls=set(), executed=set(), budget=10, used=0, row={"repo": "graeae-hive"}
    )
    assert reason.startswith("tier:"), reason


def test_an_automatic_tier_is_allowed():
    assert (
        live_executor.blocking_reason(
            _plan(), calls=set(), executed=set(), budget=10, used=0, row={"repo": "graeae-hive"}
        )
        == ""
    )


def test_a_row_in_cooldown_is_not_executed_again(db, monkeypatch):
    """The second tick over the same row respects ``live_cooldown_s``."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    monkeypatch.setenv(COOLDOWN_ENV, "1800")
    _set_mode(db, "disposition", "live", budget=10)
    client = FakeBusClient()
    rows = bus_rows() + [_unproductive_row("cd1")]
    with FakeBus(rows) as bus:
        _tick(db, bus.url, client)
        _tick(db, bus.url, client, now=NOW + 60)  # inside the cooldown
    assert [call["job_id"] for call in client.calls] == ["cd1"]
    live = _query(db, "SELECT COUNT(*) FROM decisions WHERE job_id = 'cd1' AND mode = 'live'")[0][0]
    assert live == 1


def test_the_cooldown_expires(db, monkeypatch):
    """Past ``live_cooldown_s`` the row may be acted on again, and is."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    monkeypatch.setenv(COOLDOWN_ENV, "60")
    _set_mode(db, "disposition", "live", budget=10)
    client = FakeBusClient()
    rows = bus_rows() + [_unproductive_row("cd2")]
    with FakeBus(rows) as bus:
        _tick(db, bus.url, client)
        _tick(db, bus.url, client, now=NOW + 61 * 60)
    assert [call["job_id"] for call in client.calls] == ["cd2", "cd2"]


def test_a_dry_run_decision_does_not_start_the_cooldown(db, monkeypatch):
    """Cooldown counts EXECUTED actions, not recorded observations."""
    monkeypatch.setenv(COOLDOWN_ENV, "1800")
    _set_mode(db, "disposition", "dry_run", budget=10)
    rows = bus_rows() + [_unproductive_row("dc1")]
    with FakeBus(rows) as bus:
        _tick(db, bus.url, None)  # a dry_run tick records the decision
        _set_mode(db, "disposition", "live", budget=10)
        monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
        client = FakeBusClient()
        _tick(db, bus.url, client, now=NOW + 60)
    assert [call["job_id"] for call in client.calls] == ["dc1"]


def test_the_hourly_budget_bounds_and_counters_executed_actions(db, monkeypatch):
    """``actions_per_hour`` pays for executed actions; the rest wait for the window."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=2)
    client = FakeBusClient()
    rows = bus_rows() + [_unproductive_row(f"bd{i}") for i in range(4)]
    with FakeBus(rows) as bus:
        report = _tick(db, bus.url, client)
    assert len(client.calls) == 2
    assert report["loops"]["disposition"]["actions_in_window"] == 2
    executed = _query(db, "SELECT COUNT(*) FROM decisions WHERE mode = 'live'")[0][0]
    assert executed == 2


def test_a_dry_run_observation_does_not_spend_the_budget(db, monkeypatch):
    """A ``wait`` is recorded, not paid for: it never crowds out the next action.

    Rework r3 kept this rule and sharpened it: the unit is spent by an
    ATTEMPTED call, and a ``wait`` observation is not one. The second
    (refused-for-budget) action is handed to the dry-run recorder with
    ``live_refused = budget_exhausted`` at most once in the hour window, so on
    this first tick it is recorded too.
    """
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=1)
    client = FakeBusClient()
    rows = bus_rows() + [_unproductive_row("bd8"), _unproductive_row("bd9"), _worker_row("wt1")]
    with FakeBus(rows) as bus:
        report = _tick(db, bus.url, client)
    # one unit: exactly one call goes out, the second action waits for the window
    assert len(client.calls) == 1
    recorded = _decisions(db)
    assert recorded["wt1"]["action"] == "wait"
    assert recorded["wt1"]["mode"] == "dry_run"
    # a ``wait`` is an observation: it never pays, whatever the window holds
    assert recorded["wt1"]["outcome"].get("live_refused") != "budget_exhausted"
    # The second action of the tick is refused for the exhausted window, and
    # the dry-run recorder -- which this executor shares -- does not record an
    # ACTION it cannot pay for... except a refusal, whose reason is that the
    # window is empty. Either way the observation above is what did not pay;
    # the refusal is handed over (and counted) exactly once.
    other = {"bd8": "bd9", "bd9": "bd8"}[client.calls[0]["job_id"]]
    # ...handed to it as a budget refusal, and the recorder does not write an
    # action it cannot pay for, so it is absent here rather than recorded as one
    assert other not in recorded or recorded[other]["outcome"].get("live_refused") == "budget_exhausted"
    assert report["loops"]["disposition"]["live_refusals"].get("budget_exhausted") == 1
    assert _query(db, "SELECT actions_in_window FROM loop_control WHERE loop = 'disposition'")[0][0] == 1
    # nothing was spent for the observation or for the refusal: the one unit is the call
    assert report["loops"]["disposition"]["actions_in_window"] == 1


def test_a_budget_refusal_is_handed_to_the_dry_run_recorder(db, monkeypatch):
    """The r3 rule, pinned where it is observable: the refusal is DELEGATED.

    The dry-run recorder does not write an action it cannot pay for, so a
    refused action may leave no row; what r3 guarantees is that the executor
    does not write it itself but hands it to the same recorder, marked
    ``live_refused = budget_exhausted``, and that no bus call is made for it.
    """
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=1)
    handed: list[dict] = []
    real = runner.record_decisions

    async def spy(conn, loop, decisions, **kwargs):
        handed.extend(dict(d) for d in decisions)
        return await real(conn, loop, decisions, **kwargs)

    monkeypatch.setattr(runner, "record_decisions", spy)
    client = FakeBusClient()
    rows = bus_rows() + [_unproductive_row("bq1"), _unproductive_row("bq2")]
    with FakeBus(rows) as bus:
        _tick(db, bus.url, client)
    assert len(client.calls) == 1
    called = client.calls[0]["job_id"]
    refused = {
        str(d.get("job_id")): (d.get("outcome") or {}).get("live_refused")
        for d in handed
        if (d.get("outcome") or {}).get("live_refused") == "budget_exhausted"
    }
    assert list(refused) == [{"bq1": "bq2", "bq2": "bq1"}[called]], refused
    assert called not in refused, "the attempted entry is recorded by the executor, never delegated"


# ── the error path: record, then carry on ──────────────────────────────────


def test_a_failed_call_is_recorded_not_executed_and_the_tick_continues(db, monkeypatch):
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)
    client = FakeBusClient(failing=("er1",))
    rows = bus_rows() + [_unproductive_row("er1"), _unproductive_row("er2")]
    with FakeBus(rows) as bus:
        report = _tick(db, bus.url, client)
    assert [call["job_id"] for call in client.calls] == ["er1", "er2"]
    recorded = _decisions(db)
    assert recorded["er1"]["mode"] == "dry_run"
    assert recorded["er1"]["outcome"]["executed"] is False
    assert "refused" in recorded["er1"]["outcome"]["error"]
    assert recorded["er2"]["mode"] == "live"
    assert recorded["er2"]["outcome"]["executed"] is True
    assert report["loops"]["disposition"]["live_executed"] == 1
    assert report["loops"]["disposition"]["live_failed"] == 1


def test_a_failed_call_spends_the_hours_budget(db, monkeypatch):
    """SUPERSEDED r1 rule, restated for r3: an ATTEMPTED call pays, worked or not.

    The r1 test asserted that a failed call spent nothing, so the second entry
    still ran in the same tick. That is exactly the retry storm the r3 rework
    removed: the request went out, the bus may have acted on it, and a failing
    endpoint must not be handed every eligible row of a tick. With a budget of
    one the failing first entry spends the only unit, the second entry is
    REFUSED for ``budget_exhausted`` (not paid for) and nothing is retried.
    """
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=1)
    client = FakeBusClient(failing=("bf1",))
    rows = bus_rows() + [_unproductive_row("bf1"), _unproductive_row("bf2")]
    with FakeBus(rows) as bus:
        report = _tick(db, bus.url, client)
    # the attempt went out once and the hour is spent: bf2 is never called
    assert [call["job_id"] for call in client.calls] == ["bf1"]
    recorded = _decisions(db)
    assert recorded["bf1"]["mode"] == "dry_run"
    assert recorded["bf1"]["outcome"]["executed"] is False
    assert "refused" in recorded["bf1"]["outcome"]["error"]
    # bf2 is never executed: it is refused for the empty window, and the
    # refusal (a fresh row, so recorded) carries that reason
    assert "bf2" not in recorded or recorded["bf2"]["outcome"].get("live_refused") == "budget_exhausted"
    assert "bf2" not in recorded or not recorded["bf2"]["outcome"].get("executed")
    # either way the refusal is counted once, and it cost nothing
    assert report["loops"]["disposition"]["live_refused"] >= 1
    assert report["loops"]["disposition"]["live_executed"] == 0
    assert report["loops"]["disposition"]["live_failed"] == 1
    # the failed ATTEMPT is the unit: neither the failure nor the refusal refunds it
    assert report["loops"]["disposition"]["actions_in_window"] == 1
    assert report["loops"]["disposition"]["live_refusals"].get("budget_exhausted") == 1
    assert _query(db, "SELECT actions_in_window FROM loop_control WHERE loop = 'disposition'")[0][0] == 1


def test_an_unexpected_exception_is_caught_and_recorded(db, monkeypatch):
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)

    class Exploding(FakeBusClient):
        def requeue(self, job_id, reason, *, failed_hosts=(), avoid_models=()):
            super().requeue(job_id, reason, failed_hosts=failed_hosts, avoid_models=avoid_models)
            raise RuntimeError("the socket vanished")

    client = Exploding()
    with FakeBus(bus_rows() + [_unproductive_row("ex1")]) as bus:
        report = _tick(db, bus.url, client)
    recorded = _decisions(db)["ex1"]
    assert recorded["mode"] == "dry_run"
    assert recorded["outcome"]["executed"] is False
    assert "the socket vanished" in recorded["outcome"]["error"]
    assert report["loops"]["disposition"]["live_failed"] == 1


def test_a_failure_while_recording_does_not_stop_the_tick(db, monkeypatch):
    """The guarantee is "one failure never stops the tick", not just "one bad call".

    A raising client is caught around the call. But a failure while RECORDING
    the result (a dead connection, a row the store rejects) happens after that
    try/except, so it would escape execute() and abort the tick -- losing every
    later row, including ones that would have executed fine. Raise from the
    recorder for the first row only and assert the second row still runs.
    """
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)
    real_insert = live_executor._insert_decision
    seen: list[str] = []

    async def flaky(conn, **kwargs):
        seen.append(str(kwargs.get("job_id")))
        if len(seen) == 1:
            raise RuntimeError("the store rejected the row")
        return await real_insert(conn, **kwargs)

    monkeypatch.setattr(live_executor, "_insert_decision", flaky)
    client = FakeBusClient()
    # sorted() so the first entry processed is the one whose recording raises
    entries = sorted([_unproductive_row("r1"), _unproductive_row("r2")], key=lambda r: r["id"])
    with FakeBus(bus_rows() + entries) as bus:
        report = _tick(db, bus.url, client)

    # the raise happened once, for the first row, and did not abort the tick
    assert seen.count("r1") >= 1 and "r2" in seen, seen
    # the row after the failing one still ran live, against the bus
    assert "r2" in [c["job_id"] for c in client.calls]
    assert report["loops"]["disposition"]["live_executed"] >= 1
    assert report["loops"]["disposition"]["live_failed"] >= 1


def test_a_crash_inside_the_executor_does_not_abort_the_tick(db, monkeypatch):
    """A failure the executor itself cannot contain must not kill the tick.

    live_executor.execute guards each entry, but its own scaffolding can still
    raise: the cooldown query failing on a dead connection, _heartbeat failing
    at the end, or a bug in the loop body. That escapes execute() and would
    propagate out of tick_async, so the whole control-plane loop halts -- and
    every other loop loses its tick too. Contain it at the boundary and report
    it on that loop's entry.
    """
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "live", budget=10)

    async def boom(*a, **kw):
        raise RuntimeError("the executor scaffolding blew up")

    monkeypatch.setattr(live_executor, "execute", boom)
    client = FakeBusClient()
    with FakeBus(bus_rows() + [_unproductive_row("cr1")]) as bus:
        report = _tick(db, bus.url, client)

    assert client.calls == []
    entry = report["loops"]["disposition"]
    assert entry["live_executed"] == 0
    assert entry.get("live_error"), entry


def test_a_failed_call_starts_the_failure_cooldown(db, monkeypatch):
    """SUPERSEDED r1 rule, restated for r3: a failed call is not re-hit next tick.

    The r1 test asserted the opposite (nothing ran, so the row was retried one
    minute later). The r3 rework puts a failure clock on the job
    (``HIVE_CP_LIVE_FAIL_COOLDOWN_S``, default 600 s) so a refusing endpoint
    gets minutes to recover: the second tick, one minute later, is inside the
    cooldown and makes no call at all. The same row is attempted again once
    the clock has run out -- the cooldown delays the retry, it never bans it.
    """
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    monkeypatch.setenv(FAIL_COOLDOWN_ENV, "600")
    _set_mode(db, "disposition", "live", budget=10)
    client = FakeBusClient(failing=("fz1",))
    rows = bus_rows() + [_unproductive_row("fz1")]
    with FakeBus(rows) as bus:
        _tick(db, bus.url, client)
        client.failing = []
        _tick(db, bus.url, client, now=NOW + 60)  # inside the failure cooldown: no call
        assert [call["job_id"] for call in client.calls] == ["fz1"]
        _tick(db, bus.url, client, now=NOW + 601)  # past it: attempted again
    assert [call["job_id"] for call in client.calls] == ["fz1", "fz1"]
    modes = [row[0] for row in _query(db, "SELECT mode FROM decisions WHERE job_id = 'fz1' ORDER BY created_at")]
    assert modes[0] == "dry_run"
    assert modes[-1] == "live"
    # the failed ATTEMPT is on record as not executed, with its error
    failed = _query(
        db,
        "SELECT outcome_json FROM decisions WHERE job_id = 'fz1' AND mode = 'dry_run' ORDER BY created_at",
    )[0][0]
    failure = json.loads(failed or "{}")
    assert failure.get("executed") is False, failure
    assert "refused" in failure.get("error", ""), failure


# ── no actor URN / not live = exactly the dry run, no HTTP at all ──────────


def test_no_actor_urn_makes_no_bus_calls(db, monkeypatch):
    monkeypatch.delenv(bus_client.ACTOR_URN_ENV, raising=False)
    _set_mode(db, "disposition", "live", budget=10)
    client = FakeBusClient()
    with FakeBus(bus_rows() + [_unproductive_row("nu1")]) as bus:
        report = _tick(db, bus.url, client)
        assert bus.writes == []
    assert client.calls == []
    assert _decisions(db)["nu1"]["mode"] == "dry_run"
    assert report["loops"]["disposition"]["live_not_enabled"] is True


def test_a_blank_actor_urn_makes_no_bus_calls(db, monkeypatch):
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, "   ")
    _set_mode(db, "disposition", "live", budget=10)
    client = FakeBusClient()
    with FakeBus(bus_rows() + [_unproductive_row("nu2")]) as bus:
        _tick(db, bus.url, client)
    assert client.calls == []


def test_dry_run_mode_makes_no_bus_calls(db, monkeypatch):
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, "disposition", "dry_run", budget=10)
    client = FakeBusClient()
    with FakeBus(bus_rows() + [_unproductive_row("dr1")]) as bus:
        _tick(db, bus.url, client)
    assert client.calls == []
    assert _decisions(db)["dr1"]["mode"] == "dry_run"


@pytest.mark.parametrize("loop", ["deployer"])
def test_a_loop_without_a_handler_stays_dry_run_whatever_its_mode(db, monkeypatch, loop):
    """A loop the registry has no handler for keeps today's behaviour."""
    monkeypatch.delitem(live_registry.HANDLERS, loop)
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    _set_mode(db, loop, "live", budget=10)
    client = FakeBusClient()
    with FakeBus(bus_rows()) as bus:
        report = _tick(db, bus.url, client)
        assert bus.writes == []
    assert client.calls == []
    modes = {row[0] for row in _query(db, f"SELECT DISTINCT mode FROM decisions WHERE loop = '{loop}'")}
    assert modes <= {"dry_run"}
    assert report["loops"][loop]["live_not_enabled"] is True


@pytest.mark.parametrize("loop", ["reviewer", "placer", "merge_train"])
def test_a_loop_with_a_handler_is_gated_by_its_own_allow_list(db, monkeypatch, loop):
    """A loop with a handler (INBOX 21/23): live builds a client, its allow-list still gates the action."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    monkeypatch.delenv(f"HIVE_CP_LIVE_ACTIONS_{loop.upper()}", raising=False)
    _set_mode(db, loop, "live", budget=10)
    client = FakeBusClient()
    with FakeBus(bus_rows()) as bus:
        report = _tick(db, bus.url, client)
        assert bus.writes == []
    assert client.calls == []
    entry = report["loops"][loop]
    assert entry.get("live_not_enabled") is not True
    assert entry.get("live_executed", 0) == 0
    modes = {row[0] for row in _query(db, f"SELECT DISTINCT mode FROM decisions WHERE loop = '{loop}'")}
    assert modes <= {"dry_run"}


def test_the_http_client_is_only_built_when_a_tick_needs_it(monkeypatch):
    """The tick passes no client: the runner builds one only for a live disposition tick."""
    monkeypatch.delenv(bus_client.ACTOR_URN_ENV, raising=False)
    assert runner._live_bus_client("disposition", "live", None) is None
    assert runner._live_bus_client("disposition", "dry_run", None) is None
    assert runner._live_bus_client("deployer", "live", None) is None
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    client = runner._live_bus_client("disposition", "live", "http://bus.example.invalid:5005")
    assert isinstance(client, bus_client.HttpBusClient)
    assert client.actor_urn == ACTOR
    # a loop whose handler is registered gets a client too; one without stays None
    assert isinstance(runner._live_bus_client("reviewer", "live", "http://bus.example.invalid:5005"), bus_client.HttpBusClient)
    assert isinstance(runner._live_bus_client("placer", "live", "http://bus.example.invalid:5005"), bus_client.HttpBusClient)
    assert isinstance(runner._live_bus_client("merge_train", "live", "http://bus.example.invalid:5005"), bus_client.HttpBusClient)
    assert isinstance(runner._live_bus_client("deployer", "live", "http://bus.example.invalid:5005"), bus_client.HttpBusClient)
