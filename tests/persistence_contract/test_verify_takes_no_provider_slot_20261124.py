"""A verify job never calls the worker model, so with elastic slots on it takes no provider slot (2026-11-24).

Incident: tydeus-coder was 26/26 held, 14 of the holders were verify jobs, and every general worker lost every
verify claim as a claim race while CPU sat idle."""

import time

import pytest

from hive.bus import deps, provider_slots


def _insert(repo, actor, now, kinds):
    async def go():
        ids = []
        async with repo.connection() as tx:
            for kind in kinds:
                job = actor.rsplit(":", 1)[-1] + "-" + kind.replace(":", "")
                ids.append(job)
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, status, started_at) VALUES (?,?,?,\"queued\",?)",
                    (job, actor, kind, now),
                )
            await tx.commit()
        return ids

    return go()


async def _claim(repo, actor, job, now):
    async with repo.connection() as tx:
        rows = await repo.claim_job(
            tx, job_id=job, agent_urn=actor, now=now, lease_expires_at=now + 900,
            runtime="zeroclaw", model="qwen38", provider="custom.coder", cost_tier="local",
        )
        await tx.commit()
        return rows


async def _held(repo):
    async with repo.connection() as tx:
        return len((await provider_slots.live_holders(tx, time.time()))["tydeus-coder"])


@pytest.mark.parametrize("backend", ["sqlite", "postgres", "mysql", "oracle", "db2"], indirect=True)
@pytest.mark.parametrize("flag,verify_claims", [("1", True), (None, False)])
def test_verify_claim_at_a_full_coder_pool(backend, monkeypatch, flag, verify_claims):
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    monkeypatch.setenv("HIVE_SLOTS_TYDEUS_CODER", "1")
    if flag is None:
        monkeypatch.delenv("HIVE_ELASTIC_SLOTS", raising=False)
    else:
        monkeypatch.setenv("HIVE_ELASTIC_SLOTS", flag)

    async def run():
        repo = backend.repo
        actor = "urn:hive:zeroclaw:test:" + backend.uid()
        now = time.time()
        build, other_build, verify = await _insert(repo, actor, now, ["build:zeroclaw", "build:other", "verify:build:zeroclaw"])
        assert await _claim(repo, actor, build, now) == 1
        assert await _held(repo) == 1  # the pool (cap 1) is now full
        # another model job is refused at the full pool, as before
        assert await _claim(repo, actor, other_build, now) == 0
        # a verify job claims only with elastic slots on, and never takes a slot
        assert await _claim(repo, actor, verify, now) == (1 if verify_claims else 0)
        assert await _held(repo) == 1

    backend.run(run())
