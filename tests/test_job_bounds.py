"""Regression coverage for wall-time limits and timed host drains."""

import asyncio
import json
import subprocess
from functools import wraps
from unittest.mock import Mock

import pytest

from hive.bus import app as bus_app
from hive.bus.routers import agents
from hive.bus.schemas import HostMaintenance
from hive.core.job_bounds import BOUNDS_PROTOCOL
from hive.persistence.sqlite import SqliteHiveRepository
from test_worker_claim_loop_20261029 import _load_worker

NOW = 1_700_000_000.0
URN = "urn:agent:zeroclaw:worker-a:1"


def run_async(test):
    @wraps(test)
    def run(*args, **kwargs):
        return asyncio.run(test(*args, **kwargs))

    return run


@pytest.fixture
def worker():
    return _load_worker()


async def seed_claim(tmp_path, monkeypatch, *, age=130, evidence=None, protocol=True, renewed=True, heartbeat_age=0):
    monkeypatch.setenv("HIVE_JOB_WALL_REBASE_MERGE_SECONDS", "60")
    repo = SqliteHiveRepository(str(tmp_path / "bounds.db"))
    await repo.init()
    claimed = NOW - age
    metadata = {BOUNDS_PROTOCOL: protocol}
    if evidence is not None:
        metadata["job_progress"] = {"id": "j1", "claimed_at": claimed, "age_seconds": evidence}
    async with repo.connection() as db:
        await db.execute(
            "INSERT INTO agents (urn, kind, host, session_id, started_at, last_heartbeat, status, metadata) "
            "VALUES (?, 'zeroclaw', 'Worker-A', 's1', ?, ?, 'online', ?)",
            (URN, claimed, NOW - heartbeat_age, json.dumps(metadata)),
        )
        await db.execute(
            "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_by, claimed_at, "
            "last_update_at, claim_lease_expires_at) "
            "VALUES ('j1', 'test', 'rebase:conflict', 'running', ?, ?, ?, ?, ?)",
            (claimed, URN, claimed, NOW - 5 if renewed else claimed, NOW + 100),
        )
        await db.commit()
    return repo


async def step(repo, monkeypatch, now=NOW):
    monkeypatch.setattr(bus_app.time, "time", lambda: now)
    async with repo.connection() as db:
        await bus_app._step_orphans(db, repo)
    async with repo.connection() as db:
        async with db.execute("SELECT status, result FROM jobs WHERE id='j1'") as cur:
            status, result = await cur.fetchone()
    return status, json.loads(result) if result else None


@pytest.mark.parametrize("signals", [{}, {"evidence": 0, "renewed": False}, {"evidence": 0, "heartbeat_age": 121}])
@run_async
async def test_watchdog_releases_over_ceiling_without_all_progress_signals(tmp_path, monkeypatch, signals):
    repo = await seed_claim(tmp_path, monkeypatch, **signals)
    assert await step(repo, monkeypatch) == ("queued", {"worker_error": "job_wall_time_ceiling"})


@run_async
async def test_watchdog_extends_for_progress_and_releases_after_it_stops(tmp_path, monkeypatch):
    repo = await seed_claim(tmp_path, monkeypatch, evidence=5)
    assert await step(repo, monkeypatch) == ("running", None)
    async with repo.connection() as db:
        await db.execute(
            "UPDATE jobs SET last_update_at=?, claim_lease_expires_at=? WHERE id='j1'", (NOW + 115, NOW + 200)
        )
        await db.commit()
    assert await step(repo, monkeypatch, NOW + 116) == ("queued", {"worker_error": "job_wall_time_ceiling"})


@pytest.mark.parametrize("claim", [{"age": 50}, {"protocol": False}])
@run_async
async def test_watchdog_preserves_healthy_and_legacy_claims(tmp_path, monkeypatch, claim):
    repo = await seed_claim(tmp_path, monkeypatch, **claim)
    assert await step(repo, monkeypatch) == ("running", None)


@run_async
async def test_timed_drain_blocks_claims_and_releases_at_deadline(tmp_path, monkeypatch):
    repo = await seed_claim(tmp_path, monkeypatch, age=150, evidence=0)
    monkeypatch.setenv("HIVE_JOB_WALL_REBASE_MERGE_SECONDS", "600")
    monkeypatch.setattr(agents, "connect_db", repo.connection)
    monkeypatch.setattr(agents, "is_admin_tier", lambda token: token == "admin")
    monkeypatch.setattr(agents.time, "time", lambda: NOW - 120)
    response = await agents.request_host_maintenance(
        "Worker-A", HostMaintenance(drain=True, deadline_minutes=1), actor="installer", authorization="admin"
    )
    assert response["drain_deadline"] == NOW - 60
    assert await agents._maintenance_directives(URN) == {"drain_deadline": NOW - 60}
    assert (await agents.host_maintenance_status("worker-a", actor="urn:agent:claude-code:test:1", authorization="admin"))["active_jobs"] == ["j1"]
    assert await step(repo, monkeypatch, NOW - 1) == ("running", None)
    assert await step(repo, monkeypatch) == ("queued", {"worker_error": "host_maintenance_deadline"})

    async def claim():
        async with repo.connection() as db:
            return await repo.claim_job(
                db, job_id="j1", agent_urn=URN, now=NOW, lease_expires_at=NOW + 100,
                runtime="zeroclaw", model="test", provider="test", cost_tier="B",
            )

    assert await claim() == 0
    assert (await agents.host_maintenance_status("worker-a", actor="urn:agent:claude-code:test:1", authorization="admin"))["active_jobs"] == []
    await agents.request_host_maintenance(
        "worker-a", HostMaintenance(resume=True), actor="installer", authorization="admin"
    )
    assert await agents._maintenance_directives(URN) == {}
    assert await claim() == 1


@pytest.mark.parametrize(
    ("maintenance", "expected_status", "result_key", "reason"),
    [(False, "failed", "failure_reason", "job_wall_time_ceiling"),
     (True, "queued", "worker_error", "host_maintenance_deadline")],
)
def test_worker_stops_and_settles_at_deadline(worker, monkeypatch, maintenance, expected_status, result_key, reason):
    monkeypatch.setenv("HIVE_JOB_WALL_VERIFY_SECONDS", "60")
    clock = [0]
    monkeypatch.setattr(worker.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(worker, "_maintenance_deadline", 1 if maintenance else None)
    monkeypatch.setattr(worker, "job_workspace", lambda _job_id: None)
    posted = []
    monkeypatch.setattr(worker, "patch_job", lambda job_id, status, result: posted.append((status, result)))

    def run(_job):
        clock[0] = 1 if maintenance else 60
        worker._check_claim()
        pytest.fail("deadline allowed execution to continue")

    monkeypatch.setattr(worker, "_run_job_inner", run)
    worker.run_job({"id": "j1", "kind": "verify:build", "claimed_at": NOW})
    assert len(posted) == 1
    status, result = posted[0]
    assert (status, result[result_key]) == (expected_status, reason)


def test_worker_heartbeat_applies_and_clears_drain(worker, monkeypatch, tmp_path):
    monkeypatch.setattr(worker, "_urn", URN)
    monkeypatch.setattr(worker, "heartbeat_metadata", lambda: {})
    monkeypatch.setattr(worker.time, "sleep", lambda _: None)
    monkeypatch.setattr(worker.time, "monotonic", lambda: 42)
    monkeypatch.setattr(worker, "DRAIN_FILE", str(tmp_path / "drain"))

    def heartbeat(directives):
        def respond(*_args, **_kwargs):
            worker._running = False
            return 200, {"ack": True, "ts": NOW, **directives}

        monkeypatch.setattr(worker, "_running", True)
        monkeypatch.setattr(worker, "_http", respond)
        worker.heartbeat_loop()

    heartbeat({"directives": {"drain_deadline": NOW + 60}})
    assert worker._maintenance_deadline == 102
    assert worker.draining()
    heartbeat({})
    assert not worker.draining()


def test_worker_counts_new_child_output_and_stops_at_ceiling(worker, monkeypatch):
    monkeypatch.setenv("HIVE_JOB_WALL_VERIFY_SECONDS", "2")
    clock = [0]
    monkeypatch.setattr(worker.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(worker, "job_workspace", lambda _job_id: None)
    stop = Mock()
    monkeypatch.setattr(worker, "_stop_job_process", stop)
    monkeypatch.setattr(worker, "patch_job", Mock())
    proc = Mock(returncode=None)

    def communicate(**_kwargs):
        clock[0] += 1
        if clock[0] == 2:
            assert worker._job_budget.heartbeat_evidence()["age_seconds"] == 1
        raise subprocess.TimeoutExpired("test-child", 1, output=b"new output")

    proc.communicate.side_effect = communicate
    monkeypatch.setattr(worker, "_run_job_inner", lambda _job: worker._communicate_job(proc))
    worker.run_job({"id": "j1", "kind": "verify:build", "claimed_at": NOW})
    stop.assert_called_once_with(proc)


def test_maintenance_interrupts_worker_rate_limit_wait(worker, monkeypatch):
    clock = [0]
    monkeypatch.setattr(worker.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(worker, "_maintenance_deadline", 2)
    monkeypatch.setattr(worker, "_cooldown_sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))
    monkeypatch.setattr(worker, "job_workspace", lambda _job_id: None)
    release = Mock()
    monkeypatch.setattr(worker, "release_job", release)
    monkeypatch.setattr(
        worker, "_run_job_inner", lambda _job: worker.await_cooldown({"expires_at": NOW + 30}, now=NOW)
    )
    worker.run_job({"id": "j1", "kind": "build", "claimed_at": NOW})
    assert clock[0] == 2
    release.assert_called_once_with("j1", "host_maintenance_deadline")
