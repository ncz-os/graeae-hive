"""The deployer loop in a real tick (plan question 15, 2026-11-12).

Two defects kept the restart path dormant: the tick handed the deployer its LIFECYCLE rows, which carry no
``result``, so a bus row's ``result.restart`` request never became a ``restart_service`` decision; and the tick
dropped every entry of a decider that returned a skip reason, so whenever the deploy facts were incomplete (or
the tip had nothing new, or the ancestor check failed) the restarts the decider had made were thrown away.

These tests run the real :func:`hive.cp.runner.tick_async` through the tick-twice kit. The privileged actions
run against fakes only: the restart port is the kit's (an effect on the fixture world), and the ``deploy``
action runs the real :func:`hive.cp.deployer.run_deployer` executor over a fake checkout, so a tick deploys,
and a repeated tick never deploys or restarts a second time. Nothing here can reach a host: the defaults
(no allow-list, no port, no approval, ``HIVE_CP_DEPLOY_ENABLED`` unset) refuse both actions, and one test pins
that.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
import tick_twice_kit as kit

from hive.cp import (
    approvals,
    bus_client,
    deployer,
    live_deployer,
    live_executor,
    live_registry,
    runner,
    verify_deploy,
)
from hive.cp.deployer import HttpResult, RunResult

PREVIOUS = "1" * 40
TARGET = "2" * 40
LATER = 2 * 3600.0
RESTART_KEY = "restart:host-a:svc-x"


@pytest.fixture
def harness(monkeypatch, tmp_path):
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, kit.ACTOR)
    for name in (
        bus_client.LIVE_COOLDOWN_ENV,
        live_executor.FAIL_COOLDOWN_ENV,
        "HIVE_CP_LIVE_EXCLUDE_REPOS",
        live_deployer.RESTART_UNITS_ENV,
        live_deployer.RESTART_PORT_ENV,
        "HIVE_CP_DEPLOY_ENABLED",
        bus_client.loop_actions_env("deployer"),
    ):
        monkeypatch.delenv(name, raising=False)
    live_deployer.set_port(None)
    yield monkeypatch, tmp_path
    live_deployer.set_port(None)


class RestartPort:
    def __init__(self, http: kit.HttpBus):
        self.http = http

    def restart(self, host, service):
        self.http.world._call("restart", host=host, service=service)
        self.http.world._effect("restart", f"{host}:{service}", "restarted")
        return {"ok": True, "active": "active"}


def _restart_row(job_id: str = "r-1") -> dict[str, Any]:
    return {
        "id": job_id,
        "kind": "build:zeroclaw",
        "status": "failed",
        "repo": "graeae-hive",
        "head_branch": f"hv/{job_id}",
        "base_branch": "main",
        "submitter": "operator",
        "result": {"error": "daemon down", "restart": {"target_host": "host-a", "service": "svc-x"}},
    }


def _approve(store, key: str, approved_by: str = "operator:test", *, now: float = kit.NOW) -> None:
    async def go():
        async with runner.sqlite_connection(str(store)) as conn:
            await approvals.record(conn, job_id=key, approved_by=approved_by, now=now)
            await conn.commit()

    asyncio.run(go())


def _store(tmp_path, name="cp.db"):
    store = kit.new_store(tmp_path / name)
    kit.set_only_live(store, "deployer")
    return store


def _enable_restart(monkeypatch, http):
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "host-a:svc-x")
    kit.allow_every_action(monkeypatch, "deployer", [live_deployer.ACT_RESTART_SERVICE, "deploy"])
    live_deployer.set_port(RestartPort(http))


def _deployer_entry(report):
    return report["loops"].get("deployer") or {}


def _restarts(world):
    """The restarts on the world (the lane-B notices before and after each are effects too)."""
    return [e for e in world.effects if e[0] == "restart"]


@pytest.mark.parametrize(
    "facts",
    [
        {},  # incomplete: no tip, no deployed head
        {"integrate_tip": TARGET},  # incomplete: no deployed head
        {"integrate_tip": TARGET, "deployed_head": PREVIOUS, "tip_has_new_commits": False},  # nothing new
    ],
    ids=["no-facts", "no-deployed-head", "tip-not-ahead"],
)
def test_a_restart_survives_a_deploy_skip(harness, facts):
    """The decider's restarts go through when the deploy half of the loop has a skip reason."""
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        _enable_restart(monkeypatch, http)
        world = kit.World([_restart_row()])
        store = _store(tmp_path)
        _approve(store, RESTART_KEY)
        report = kit.run_tick(store, world, http, now=kit.NOW, deploy_facts=lambda: dict(facts))
        entry = _deployer_entry(report)
        assert (RESTART_KEY, live_deployer.ACT_RESTART_SERVICE) in kit.live_executed(store, "deployer"), entry
        assert _restarts(world) == [("restart", "host-a:svc-x", "restarted")]
        # lane B heard it before and after (the handler's notices on the coordination topic)
        assert [e[0] for e in world.effects] == ["publish_message", "restart", "publish_message"]
        # the skip reason is still reported, for the deploy half only
        assert entry.get("partial_reason"), entry
        assert "skipped" not in entry


def test_a_lifecycle_row_alone_asks_for_nothing(harness):
    """No bus row carries a restart request: nothing is decided, whatever the lifecycle rows say."""
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        _enable_restart(monkeypatch, http)
        row = _restart_row()
        row.pop("result")
        world = kit.World([row])
        store = _store(tmp_path)
        _approve(store, RESTART_KEY)
        kit.run_tick(store, world, http, now=kit.NOW, deploy_facts=dict)
        assert world.effects == []
        assert not [r for r in kit.dump(store, "deployer") if r[2] == live_deployer.ACT_RESTART_SERVICE]


def test_the_restart_is_off_by_default(harness):
    """Loop live, an actor, an operator approval, a request on the bus -- and the code defaults: nothing runs.

    No ``HIVE_CP_LIVE_ACTIONS_DEPLOYER``, no ``HIVE_CP_RESTART_ALLOWED_UNITS``, no restart port: the decision
    is recorded, refused, and the world is untouched.
    """
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        world = kit.World([_restart_row()])
        store = _store(tmp_path)
        _approve(store, RESTART_KEY)
        kit.run_tick(store, world, http, now=kit.NOW, deploy_facts=dict)
        assert world.effects == [] and world.calls == []
        rows = [r for r in kit.dump(store, "deployer") if r[2] == live_deployer.ACT_RESTART_SERVICE]
        assert rows, kit.dump(store, "deployer")
        assert kit.live_executed(store, "deployer") == []
    assert bus_client.live_actions({}, loop="deployer") == frozenset()
    assert live_deployer.allowed_units({}) == frozenset()
    assert live_deployer.configured_port({}) is None
    with pytest.raises(live_registry.Refused, match="deploy_disabled"):
        live_deployer.get_runtime()


def test_a_restart_runs_once_over_three_ticks(harness):
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        _enable_restart(monkeypatch, http)
        world = kit.World([_restart_row()])
        store = _store(tmp_path)
        _approve(store, RESTART_KEY)
        facts = {"integrate_tip": PREVIOUS, "deployed_head": PREVIOUS}
        before = world.copy()
        kit.run_tick(store, world, http, now=kit.NOW, deploy_facts=lambda: dict(facts))
        assert len(_restarts(world)) == 1
        effects_1 = list(world.effects)
        same = before.copy()
        kit.run_tick(store, same, http, now=kit.NOW, deploy_facts=lambda: dict(facts))
        assert same.calls == [] and same.effects == []
        kit.run_tick(store, world, http, now=kit.NOW + LATER, deploy_facts=lambda: dict(facts))
        assert world.effects == effects_1  # the approval is spent: the ledger refuses a second
        empty = _store(tmp_path, "empty.db")
        after = world.copy()
        kit.run_tick(empty, after, http, now=kit.NOW, deploy_facts=lambda: dict(facts))
        assert after.effects == []  # an empty store holds no approval: needs_approval, nothing runs


# ---------------------------------------------------------------------------
# The deploy action, exercised with a fake executor
# ---------------------------------------------------------------------------


class FakeCheckout:
    """A :class:`hive.cp.deployer.Runner` over a fake live checkout: git moves HEAD, systemctl is an effect."""

    def __init__(self, http: kit.HttpBus, head: str = PREVIOUS):
        self.http = http
        self.head = head
        self.fetched = ""
        self.calls: list[tuple] = []
        self.clock = 0.0

    def run(self, argv, *, cwd=None, timeout=None):
        argv = tuple(argv)
        self.calls.append(argv)
        if argv[:3] == ("git", "rev-parse", "HEAD"):
            return RunResult(0, self.head + "\n", "")
        if argv[:3] == ("git", "rev-parse", "--verify"):
            return RunResult(0, self.fetched + "\n", "")
        if argv[:2] == ("git", "fetch"):
            self.fetched = argv[-1].split(":", 1)[0]
            return RunResult(0, "", "")
        if argv[:2] == ("git", "merge") and "--abort" not in argv:
            self.head = self.fetched
            self.http.world._effect("deploy", self.head, "merged")
            return RunResult(0, "", "")
        if argv[:2] == ("systemctl", "restart"):
            self.http.world._effect("systemctl_restart", argv[2], "restarted")
            return RunResult(0, "", "")
        return RunResult(0, "", "")

    def http_get(self, url, *, timeout=5.0):
        return HttpResult(200, "{}")

    def http_post(self, url, body, *, timeout=5.0):
        return HttpResult(200, "{}")

    def now(self):
        return self.clock

    def sleep(self, seconds):
        self.clock += seconds

    def write_text(self, path, text, *, append=False):
        return None


CONFIG = deployer.DeployConfig(
    checkout="/srv/hive/checkout",
    bus_url="http://bus.example.invalid:5005",
    source="/srv/hive/incoming/target.bundle",
    backup_dir="/srv/hive/backups",
    venv_python="/srv/hive/venv/bin/python",
    bus_service="hive-bus-under-test.service",
    health_timeout_s=1.0,
    health_interval_s=1.0,
)


def _enable_deploy(monkeypatch, checkout: FakeCheckout):
    kit.allow_every_action(monkeypatch, "deployer", ["deploy"])
    monkeypatch.setattr(live_deployer, "get_runtime", lambda: live_deployer.Runtime(CONFIG, checkout))
    # the frozen windows are a clock fact, not under test here (tests/cp/test_deployer.py covers them)
    monkeypatch.setattr(verify_deploy, "deploy_window_open", lambda _now: True)
    monkeypatch.setattr(deployer, "avoid_window_reason", lambda *_a, **_k: None)


def test_a_tick_deploys_once_with_a_fake_executor(harness):
    """The ``deploy`` action end to end: decided, approved, executed by the real deployer over a fake checkout.

    Tick 2 reads the moved checkout (tip == deployed): nothing. A tick fed the STALE facts (as if the facts
    file had not been rewritten) finds the approval spent. Even a second approval for the same heads, past the
    cooldown, deploys nothing: the handler's own CAS refuses because the checkout's HEAD is no longer the
    approved previous head. An empty store holds no approval.
    """
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        checkout = FakeCheckout(http)
        _enable_deploy(monkeypatch, checkout)
        world = kit.World([])
        store = _store(tmp_path)
        key = live_deployer.approval_key(TARGET, PREVIOUS)
        _approve(store, key, approved_by="operator")
        live_facts = lambda: {"integrate_tip": TARGET, "deployed_head": checkout.head}  # noqa: E731
        stale_facts = lambda: {"integrate_tip": TARGET, "deployed_head": PREVIOUS}  # noqa: E731

        report = kit.run_tick(store, world, http, now=kit.NOW, deploy_facts=live_facts)
        assert kit.live_executed(store, "deployer") == [(key, "deploy")], _deployer_entry(report)
        assert checkout.head == TARGET
        assert [e for e in world.effects if e[0] == "deploy"] == [("deploy", TARGET, "merged")]
        assert ("systemctl_restart", CONFIG.bus_service, "restarted") in world.effects
        effects_1 = list(world.effects)

        kit.run_tick(store, world, http, now=kit.NOW, deploy_facts=live_facts)
        assert world.effects == effects_1
        kit.run_tick(store, world, http, now=kit.NOW, deploy_facts=stale_facts)
        assert world.effects == effects_1  # the approval was spent by the deploy

        # an operator approves the same heads again: past the cooldown the handler runs, and its CAS refuses
        _approve(store, key, approved_by="operator", now=kit.NOW + LATER)
        calls_before = len(checkout.calls)
        report = kit.run_tick(store, world, http, now=kit.NOW + LATER, deploy_facts=stale_facts)
        assert world.effects == effects_1
        assert checkout.calls[calls_before:] == [("git", "rev-parse", "HEAD")], checkout.calls[calls_before:]
        assert _deployer_entry(report).get("live_refusals", {}).get("deployed_head_changed") == 1, report
        assert kit.live_executed(store, "deployer") == [(key, "deploy")]

        empty = _store(tmp_path, "empty.db")
        checkout.head = PREVIOUS  # even against an un-deployed checkout, no approval means no deploy
        kit.run_tick(empty, world, http, now=kit.NOW, deploy_facts=live_facts)
        assert world.effects == effects_1
        assert kit.live_executed(empty, "deployer") == []
