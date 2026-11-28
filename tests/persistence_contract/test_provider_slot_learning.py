"""Provider concurrency learning persists and obeys AIMD on every backend."""

import time

import httpx
import pytest

import agent_bus
from hive.bus import deps, provider_slots


@pytest.mark.parametrize("backend", ["sqlite", "postgres", "mysql", "oracle", "db2"], indirect=True)
def test_provider_slot_learning_halves_recovers_caps_and_deduplicates(backend, monkeypatch):
    monkeypatch.setenv("HIVE_PROVIDER_SLOT_CLEAN_COMPLETIONS", "2")

    async def scenario():
        repo = backend.repo
        async with repo.connection() as tx:
            original_job = backend.uid()
            first = await provider_slots.report_outcome(
                repo, tx, provider="muse-code", job_id=original_job, outcome="negative", reset_at=time.time() + 600
            )
            assert first["learned_cap"] == 1
            duplicate = await provider_slots.report_outcome(
                repo, tx, provider="muse-code", job_id=original_job, outcome="negative"
            )
            assert duplicate["duplicate"]
            floor = await provider_slots.report_outcome(
                repo, tx, provider="muse-code", job_id=backend.uid(), outcome="negative"
            )
            assert floor["learned_cap"] == 1
            # A fresh id after the explicit cooling deadline is ignored by the clean streak.
            await provider_slots.report_outcome(
                repo, tx, provider="muse-code", job_id=backend.uid(), outcome="clean"
            )
            async with tx.execute("SELECT clean_streak FROM provider_slot_learning WHERE provider='muse-code'") as cur:
                assert (await cur.fetchone())[0] == 0
            await tx.execute(
                "UPDATE provider_slot_learning SET cooling_until=? WHERE provider='muse-code'", (time.time() - 1,)
            )
            for _ in range(2):
                await provider_slots.report_outcome(
                    repo, tx, provider="muse-code", job_id=backend.uid(), outcome="clean"
                )
            async with tx.execute("SELECT learned_cap FROM provider_slot_learning WHERE provider='muse-code'") as cur:
                assert (await cur.fetchone())[0] == 2
            for _ in range(2):
                await provider_slots.report_outcome(
                    repo, tx, provider="muse-code", job_id=backend.uid(), outcome="clean"
                )
            async with tx.execute("SELECT learned_cap FROM provider_slot_learning WHERE provider='muse-code'") as cur:
                assert (await cur.fetchone())[0] == 2
            await provider_slots.report_outcome(
                repo, tx, provider="grok", job_id=backend.uid(), outcome="negative", reset_at=time.time() - 1
            )
            # A past reset_at no longer ends cooling, so recovery starts only after the deadline.
            await tx.execute(
                "UPDATE provider_slot_learning SET cooling_until=? WHERE provider='grok'", (time.time() - 1,)
            )
            for _ in range(8):
                await provider_slots.report_outcome(
                    repo, tx, provider="grok", job_id=backend.uid(), outcome="clean"
                )
            async with tx.execute("SELECT learned_cap FROM provider_slot_learning WHERE provider='grok'") as cur:
                assert (await cur.fetchone())[0] == 3
            await tx.commit()

    backend.run(scenario())


@pytest.mark.parametrize("backend", ["sqlite"], indirect=True)
def test_provider_learned_cap_survives_repository_restart(backend):
    async def scenario():
        async with backend.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO provider_slot_learning (provider, learned_cap, clean_streak, cooling_until) "
                "VALUES ('grok', 1, 0, 0)"
            )
            await tx.commit()
        await backend.repo.init()
        async with backend.repo.connection() as tx:
            cap, = await (await tx.execute(
                "SELECT learned_cap FROM provider_slot_learning WHERE provider='grok'"
            )).fetchone()
            assert cap == 1

    backend.run(scenario())


def _freeze_slot_clock(monkeypatch, now):
    monkeypatch.setattr(provider_slots, "time", type("Clock", (), {"time": staticmethod(lambda: now)}))


@pytest.mark.parametrize("backend", ["sqlite"], indirect=True)
def test_negative_outcome_keeps_the_longer_cooldown(backend, monkeypatch):
    """max(stored cooling_until, now + default, requested reset_at); a later negative never shortens it."""
    now = 1_800_000_000.0
    monkeypatch.setenv("HIVE_PROVIDER_SLOT_COOLDOWN_SECONDS", "300")
    _freeze_slot_clock(monkeypatch, now)

    async def scenario():
        repo = backend.repo
        async with repo.connection() as tx:
            long_until = now + 2000
            first = await provider_slots.report_outcome(
                repo, tx, provider="muse-code", job_id=backend.uid(), outcome="negative", reset_at=long_until
            )
            assert first["cooling_until"] == long_until
            defaulted = await provider_slots.report_outcome(
                repo, tx, provider="muse-code", job_id=backend.uid(), outcome="negative"
            )
            assert defaulted["cooling_until"] == long_until
            past = await provider_slots.report_outcome(
                repo, tx, provider="muse-code", job_id=backend.uid(), outcome="negative", reset_at=now - 50
            )
            assert past["cooling_until"] == long_until
            extended = await provider_slots.report_outcome(
                repo, tx, provider="muse-code", job_id=backend.uid(), outcome="negative", reset_at=now + 4000
            )
            assert extended["cooling_until"] == now + 4000
            async with tx.execute(
                "SELECT cooling_until FROM provider_slot_learning WHERE provider='muse-code'"
            ) as cur:
                assert (await cur.fetchone())[0] == now + 4000
            # Nothing longer is stored, so a short reset_at still floors at the default window.
            short = await provider_slots.report_outcome(
                repo, tx, provider="grok", job_id=backend.uid(), outcome="negative", reset_at=now + 10
            )
            assert short["cooling_until"] == now + 300
            await tx.commit()

    backend.run(scenario())


@pytest.mark.parametrize("backend", ["sqlite"], indirect=True)
def test_non_numeric_cooldown_seconds_falls_back_to_the_default(backend, monkeypatch):
    now = 1_800_000_000.0
    _freeze_slot_clock(monkeypatch, now)

    async def scenario():
        repo = backend.repo
        async with repo.connection() as tx:
            for provider, raw, seconds in (
                ("muse-code", "not-a-number", 300),
                ("grok", "", 300),
                ("minimax", "120", 120),
            ):
                monkeypatch.setenv("HIVE_PROVIDER_SLOT_COOLDOWN_SECONDS", raw)
                result = await provider_slots.report_outcome(
                    repo, tx, provider=provider, job_id=backend.uid(), outcome="negative"
                )
                assert result["cooling_until"] == now + seconds
            await tx.commit()

    backend.run(scenario())


@pytest.mark.parametrize("backend", ["sqlite", "postgres", "mysql", "oracle", "db2"], indirect=True)
def test_outcome_endpoint_requires_actor_and_reports_effective_cap(backend, monkeypatch):
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test") as client:
            denied = await client.post("/v1/slots/outcomes", json={"provider": "grok", "job_id": "j", "outcome": "clean"})
            assert denied.status_code == 401
            register = await client.post("/v1/agents/register", json={"kind": "opencode", "host": backend.uid(), "status": "online"})
            headers = {"X-Hive-Actor": register.json()["urn"]}
            response = await client.post("/v1/slots/outcomes", headers=headers,
                json={"provider": "grok", "job_id": backend.uid(), "outcome": "clean"})
            assert response.status_code == 200
            summary = (await client.get("/v1/slots/grok")).json()
            assert summary["learned_cap"] == summary["ceiling"] == 3

    backend.run(scenario())
