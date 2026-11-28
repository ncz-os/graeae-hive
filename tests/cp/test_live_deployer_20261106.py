"""Production deploy wiring is inert by default and approval-bound to both heads."""

import asyncio

import pytest

from hive.cp import live_registry
from tests.cp.test_deployer import CLEAR_TIME, CONFIG, PREVIOUS, TARGET, FakeRunner


def test_deploy_registered_but_disabled(monkeypatch):
    monkeypatch.delenv("HIVE_CP_DEPLOY_ENABLED", raising=False)
    handler = live_registry.handler_for("deployer", "deploy")
    assert handler is not None
    with pytest.raises(live_registry.Refused, match="deploy_disabled"):
        asyncio.run(handler(None, {}, {}))


def test_simulated_health_failure_rolls_back(monkeypatch):
    from hive.cp import live_deployer

    fake = FakeRunner()
    fake.answer("git", "rev-parse", "HEAD", stdout=PREVIOUS)
    fake.http("/v1/hosts", *([503] * 7), 200)
    runtime = live_deployer.Runtime(CONFIG, fake)
    monkeypatch.setattr(live_deployer, "get_runtime", lambda: runtime)
    monkeypatch.setattr(live_deployer, "now", lambda: CLEAR_TIME.timestamp())

    async def approved(key, stamp):
        return {"approved_by": "operator", "expires_at": stamp + 60}

    monkeypatch.setattr(live_deployer, "approval", approved)
    entry = {
        "job_id": live_deployer.approval_key(TARGET, PREVIOUS),
        "inputs": {"integrate_tip": TARGET, "deployed_head": PREVIOUS},
    }
    with pytest.raises(RuntimeError, match="rolled_back"):
        asyncio.run(live_deployer.deploy(None, entry, {}))
    commands = [c[1] for c in fake.calls if c[0] == "run"]
    assert ("git", "reset", "--hard", PREVIOUS) in commands


def test_expired_approval_never_calls_runtime(monkeypatch):
    from hive.cp import live_deployer

    fake = FakeRunner()
    monkeypatch.setattr(live_deployer, "get_runtime", lambda: live_deployer.Runtime(CONFIG, fake))
    monkeypatch.setattr(live_deployer, "now", lambda: CLEAR_TIME.timestamp())

    async def expired(key, stamp):
        return None

    monkeypatch.setattr(live_deployer, "approval", expired)
    entry = {
        "job_id": live_deployer.approval_key(TARGET, PREVIOUS),
        "inputs": {"integrate_tip": TARGET, "deployed_head": PREVIOUS},
    }
    with pytest.raises(live_registry.Refused, match="approval_required"):
        asyncio.run(live_deployer.deploy(None, entry, {}))
    assert fake.calls == []


@pytest.mark.parametrize("hour,minute", [(7, 45), (8, 15), (18, 15), (18, 45)])
def test_live_handler_rechecks_frozen_windows(monkeypatch, hour, minute):
    from hive.cp import live_deployer

    fake = FakeRunner()
    monkeypatch.setattr(live_deployer, "get_runtime", lambda: live_deployer.Runtime(CONFIG, fake))
    stamp = CLEAR_TIME.replace(hour=hour, minute=minute).timestamp()
    monkeypatch.setattr(live_deployer, "now", lambda: stamp)

    async def approved(key, stamp):
        return {"approved_by": "operator", "expires_at": stamp + 60}

    monkeypatch.setattr(live_deployer, "approval", approved)
    entry = {
        "job_id": live_deployer.approval_key(TARGET, PREVIOUS),
        "inputs": {"integrate_tip": TARGET, "deployed_head": PREVIOUS},
    }
    with pytest.raises(live_registry.Refused, match="deploy_window"):
        asyncio.run(live_deployer.deploy(None, entry, {}))
    assert fake.calls == []


def test_deployed_head_drift_refuses_before_mutations(monkeypatch):
    from hive.cp import live_deployer

    fake = FakeRunner()  # HEAD differs from the approved previous HEAD
    monkeypatch.setattr(live_deployer, "get_runtime", lambda: live_deployer.Runtime(CONFIG, fake))
    monkeypatch.setattr(live_deployer, "now", lambda: CLEAR_TIME.timestamp())

    async def approved(key, stamp):
        return {"approved_by": "operator", "expires_at": stamp + 60}

    monkeypatch.setattr(live_deployer, "approval", approved)
    entry = {
        "job_id": live_deployer.approval_key(TARGET, PREVIOUS),
        "inputs": {"integrate_tip": TARGET, "deployed_head": PREVIOUS},
    }
    with pytest.raises(live_registry.Refused, match="deployed_head_changed"):
        asyncio.run(live_deployer.deploy(None, entry, {}))
    assert all(c[0] == "run" and c[1][:2] == ("git", "rev-parse") for c in fake.calls)
