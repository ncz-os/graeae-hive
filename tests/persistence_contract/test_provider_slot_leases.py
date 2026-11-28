"""Concurrent admission shares one lease budget across bus consumers."""

import asyncio
import time

import httpx
import pytest

import agent_bus
from hive.bus import deps
from hive.bus import provider_slots


@pytest.mark.parametrize("backend", ["sqlite", "postgres", "oracle", "db2"], indirect=True)
def test_concurrent_provider_slot_acquires(backend, monkeypatch):
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    monkeypatch.setenv("HIVE_SLOTS_MINIMAX", "2")
    monkeypatch.delenv("HIVE_SHARED_SECRET", raising=False)

    async def run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/agents/register",
                json={"kind": "opencode", "host": backend.uid(), "status": "online"},
            )
            assert response.status_code == 200, response.text
            headers = {"X-Hive-Actor": response.json()["urn"]}

            async def take(holder):
                return await client.post(
                    "/v1/slots/acquire",
                    headers=headers,
                    json=dict(provider="minimax", holder=holder, holder_kind="tool", host="test", ttl_s=30),
                )

            leases = []
            try:
                holders = [backend.uid() for _ in range(8)]
                responses = await asyncio.gather(*(take(holder) for holder in holders))
                leases = [response.json()["lease_id"] for response in responses if response.status_code == 200]
                assert [r.status_code for r in responses].count(200) == 2
                for response in responses:
                    if response.status_code != 200:
                        assert response.status_code == 409, response.text
                        assert set(response.json()) == {"provider", "cap", "held", "retry_after_s"}
                        assert response.json()["held"] == 2
                winner = next(i for i, response in enumerate(responses) if response.status_code == 200)
                repeat = await take(holders[winner])
                assert repeat.json()["lease_id"] == responses[winner].json()["lease_id"]
                assert repeat.json()["expires_at"] >= responses[winner].json()["expires_at"]
                summary = (await client.get("/v1/slots/minimax")).json()
                assert (summary["cap"], summary["held"], summary["free"]) == (2, 2, 0)
            finally:
                for lease in leases:
                    assert (await client.post(f"/v1/slots/{lease}/release", headers=headers)).status_code == 200

    backend.run(run())


@pytest.mark.parametrize("backend", ["sqlite", "postgres", "mysql", "oracle", "db2"], indirect=True)
@pytest.mark.parametrize("lease_state", ["live", "released", "missing"])
def test_live_holders_uses_active_lease_or_claim_provenance(backend, lease_state):
    async def run():
        repo = backend.repo
        actor = "urn:hive:zeroclaw:test:" + backend.uid()
        job = backend.uid()
        now = time.time()
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_at, claimed_by, "
                "claim_lease_expires_at, claimed_model, claimed_provider) VALUES (?,?,?,'running',?,?,?,?,?,?)",
                (job, actor, "test:route", now, now, actor, now + 900,
                 "xiaomi/mimo-v2.6-flash", "mimo-plan"),
            )
            if lease_state != "missing":
                await provider_slots.record_job_claim(tx, "minimax", job, actor, now, now + 900)
                if lease_state == "released":
                    await tx.execute(
                        "UPDATE provider_slot_leases SET released_at=? WHERE holder=? AND actor IS NULL",
                        (now, job),
                    )
            holders = await provider_slots.live_holders(tx, now)
            expected = "minimax" if lease_state == "live" else "mimo-plan"
            assert [row["holder"] for row in holders[expected] if row["holder"] == job] == [job]
            other = "mimo-plan" if expected == "minimax" else "minimax"
            assert all(row["holder"] != job for row in holders[other])

    backend.run(run())


@pytest.mark.parametrize("backend", ["sqlite", "postgres", "mysql", "oracle", "db2"], indirect=True)
@pytest.mark.parametrize("terminal", ["done", "failed", "cancelled"])
def test_job_route_reconciliation(backend, monkeypatch, terminal):
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    monkeypatch.setenv("HIVE_SLOTS_MIMO_PLAN", "1")

    async def run():
        repo = backend.repo
        actor = "urn:hive:zeroclaw:test:" + backend.uid()
        jobs = [backend.uid() for _ in range(2)]
        now = time.time()
        async with repo.connection() as tx:
            for job in jobs:
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_at, claimed_by, "
                    "claim_lease_expires_at, claimed_model, claimed_provider) VALUES (?,?,?,'claimed',?,?,?,?,?,?)",
                    (job, actor, 'test:route', now, now, actor, now + 900,
                     'xiaomi/mimo-v2.6-flash' if job == jobs[0] else 'qwen38',
                     'mimo-plan' if job == jobs[0] else 'custom.coder'),
                )
            await provider_slots.record_job_claim(tx, 'mimo-plan', jobs[0], actor, now, now + 900)
            await tx.commit()
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test") as client:
            async def patch(job, **fields):
                response = await client.patch(f"/v1/jobs/{job}", json={"status": "running", "claimed_by": actor, **fields})
                assert response.status_code == 200, response.text

            async def held():
                return (await client.get('/v1/slots/mimo-plan')).json()['held']

            await patch(jobs[1], claimed_model='xiaomi/mimo-v2.6-flash', claimed_provider='mimo-plan')
            assert await held() == 2
            async with repo.connection() as tx:
                async with tx.execute("SELECT id, acquired_at FROM provider_slot_leases WHERE holder=? AND released_at IS NULL", (jobs[1],)) as cur:
                    before = await cur.fetchone()
            await patch(jobs[1], claimed_model='xiaomi/mimo-v2.6-flash', claimed_provider='mimo-plan')
            async with repo.connection() as tx:
                async with tx.execute("SELECT id, acquired_at, expires_at FROM provider_slot_leases WHERE holder=? AND released_at IS NULL", (jobs[1],)) as cur:
                    after = await cur.fetchone()
            assert tuple(after[:2]) == tuple(before)
            assert after[2] > now
            await patch(jobs[0], claimed_model='qwen38', claimed_provider='custom.coder')
            assert await held() == 1
            summaries = (await client.get('/v1/slots')).json()
            assert all(row['holder'] != jobs[0] for row in summaries['providers']['mimo-plan']['holders'])
            await patch(jobs[1], claimed_model='qwen38', claimed_provider='custom.coder')
            assert await held() == 0
            await patch(jobs[0], claimed_model='xiaomi/mimo-v2.6-flash', claimed_provider='mimo-plan')
            assert await held() == 1
            response = await client.patch(f"/v1/jobs/{jobs[0]}", json={
                "status": terminal, "claimed_by": actor, "reason": "test completion",
            })
            assert response.status_code == 200, response.text
            assert await held() == 0

    backend.run(run())


@pytest.mark.parametrize("backend", ["sqlite", "postgres", "mysql", "oracle", "db2"], indirect=True)
def test_route_move_locks_before_update_and_preserves_lease_timestamp(backend, monkeypatch):
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    repo = backend.repo
    calls = []
    original_lock = repo.lock_provider_slots
    original_patch = repo.patch_job_status
    original_reconcile = provider_slots.reconcile_job_route

    async def lock(tx):
        calls.append("lock")
        return await original_lock(tx)

    async def patch_status(*args, **kwargs):
        calls.append("update")
        return await original_patch(*args, **kwargs)

    async def reconcile(*args, **kwargs):
        calls.append("reconcile")
        return await original_reconcile(*args, **kwargs)

    monkeypatch.setattr(repo, "lock_provider_slots", lock)
    monkeypatch.setattr(repo, "patch_job_status", patch_status)
    monkeypatch.setattr(provider_slots, "reconcile_job_route", reconcile)

    async def run():
        actor = "urn:hive:zeroclaw:test:" + backend.uid()
        job = backend.uid()
        now = time.time()
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_at, claimed_by, "
                "claim_lease_expires_at, claimed_model, claimed_provider) VALUES (?,?,?,'running',?,NULL,?,?,?,?)",
                (job, actor, "test:route", now, actor, now + 900,
                 "qwen38", "custom.coder"),
            )
            await tx.commit()
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test") as client:
            async def move(model, provider):
                response = await client.patch(f"/v1/jobs/{job}", json={
                    "status": "running", "claimed_by": actor,
                    "claimed_model": model, "claimed_provider": provider,
                })
                assert response.status_code == 200, response.text

            await move("xiaomi/mimo-v2.6-flash", "mimo-plan")
            assert calls.index("lock") < calls.index("update") < calls.index("reconcile")
            async with repo.connection() as tx:
                async with tx.execute(
                    "SELECT id, acquired_at, released_at FROM provider_slot_leases WHERE holder=? AND provider=?",
                    (job, "mimo-plan"),
                ) as cur:
                    before = await cur.fetchone()
            assert before[1] is not None
            assert before[1] == pytest.approx(now)
            calls.clear()
            await move("xiaomi/mimo-v2.6-flash", "mimo-plan")
            assert "reconcile" not in calls
            async with repo.connection() as tx:
                async with tx.execute(
                    "SELECT id, acquired_at, released_at FROM provider_slot_leases WHERE holder=? AND provider=?",
                    (job, "mimo-plan"),
                ) as cur:
                    assert tuple(await cur.fetchone()) == tuple(before)
            calls.clear()
            await move("minimax/model", "minimax")
            assert calls.index("lock") < calls.index("update") < calls.index("reconcile")
            async with repo.connection() as tx:
                async with tx.execute(
                    "SELECT provider, released_at, acquired_at FROM provider_slot_leases WHERE holder=? AND actor IS NULL",
                    (job,),
                ) as cur:
                    leases = await cur.fetchall()
            assert len(leases) == 2
            assert [(row[0], row[1] is None) for row in leases if row[0] == "mimo-plan"] == [("mimo-plan", False)]
            assert [(row[0], row[1] is None) for row in leases if row[0] == "minimax"] == [("minimax", True)]
            assert sum(row[1] is None for row in leases) == 1
            assert all(row[2] is not None for row in leases)

    backend.run(run())


@pytest.mark.parametrize("backend", ["sqlite"], indirect=True)
def test_route_reconciliation_uses_route_committed_after_pre_read(backend, monkeypatch):
    repo = backend.repo
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    monkeypatch.setenv("HIVE_SLOTS_MINIMAX", "2")
    monkeypatch.setenv("HIVE_SLOTS_MIMO_PLAN", "2")

    async def run():
        actor = "urn:hive:zeroclaw:test:" + backend.uid()
        job = backend.uid()
        now = time.time()
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_at, claimed_by, "
                "claim_lease_expires_at, claimed_model, claimed_provider) VALUES (?,?,?,'running',?,?,?,?,?,?)",
                (job, actor, "test:route", now, now, actor, now + 900, "minimax/model", "minimax"),
            )
            await provider_slots.record_job_claim(tx, "minimax", job, actor, now, now + 900)
            await tx.commit()
            read_context = repo.job_update_context
            before_a = await read_context(tx, job)

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test") as client:
            async def move(model, provider):
                response = await client.patch(f"/v1/jobs/{job}", json={
                    "status": "running", "claimed_by": actor,
                    "claimed_model": model, "claimed_provider": provider,
                })
                assert response.status_code == 200, response.text

            await move("xiaomi/mimo-v2.6-flash", "mimo-plan")
            summaries = (await client.get("/v1/slots")).json()["providers"]
            assert (summaries["minimax"]["held"], summaries["mimo-plan"]["held"]) == (0, 1)

            async def stale_pre_read(tx, job_id):
                assert job_id == job
                # Give B the snapshot it would have read before A committed.
                monkeypatch.setattr(repo, "job_update_context", read_context)
                return before_a

            monkeypatch.setattr(repo, "job_update_context", stale_pre_read)
            await move("minimax/model", "minimax")

            async with repo.connection() as tx:
                assert (await read_context(tx, job))[2:4] == ("minimax", "minimax/model")
                async with tx.execute(
                    "SELECT provider FROM provider_slot_leases WHERE holder=? AND released_at IS NULL",
                    (job,),
                ) as cur:
                    assert [row[0] for row in await cur.fetchall()] == ["minimax"]
            summaries = (await client.get("/v1/slots")).json()["providers"]
            assert (summaries["minimax"]["held"], summaries["mimo-plan"]["held"]) == (1, 0)

    backend.run(run())
