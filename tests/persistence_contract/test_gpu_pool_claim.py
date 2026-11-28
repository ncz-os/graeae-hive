"""The live pool shares one transaction lock across both claim endpoints."""

import asyncio

import httpx
import pytest

import agent_bus
from hive.bus import deps
from hive.bus.routers import jobs as jobs_router
from hive.cp import gpu_slots


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
def test_concurrent_claims_share_one_gpu_budget(backend, monkeypatch):
    env = {
        "HIVE_GPU_POOL_MODE": "live",
        "HIVE_GPU_POOL_ENGINES": "arete",
        "HIVE_GPU_POOL_ARETE_SLOTS": "4",
        "HIVE_GPU_REVIEW_RESERVE_ARETE": "1",
        "HIVE_GPU_POOL_ARETE_AUTHOR_FLOOR": "2",
        "HIVE_GPU_POOL_ARETE_CLAIM_MODELS": "qwen38,tydeus-coder",
        "HIVE_GPU_POOL_ARETE_REVIEW_ROUTES": "tydeus-qwen38",
        "HIVE_GPU_POOL_BACKLOG_OVERRIDE": "0",
        "HIVE_LOCAL_ROUTE_CAPS": "tydeus-qwen38=1",
        "HIVE_PG_POOL_MAX": "12",
    }
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    monkeypatch.setattr(jobs_router, "CLAIM_SCAN_WINDOW", 2)
    monkeypatch.delenv(gpu_slots.ENGINE_METRICS_ENV, raising=False)
    monkeypatch.delenv(gpu_slots.METRICS_ENV, raising=False)
    monkeypatch.setattr(gpu_slots, "_ENGINE_CACHE", {"at": 0.0, "load": None})

    async def scenario():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test"
        ) as client:

            async def register(host, provider, runtime="zeroclaw"):
                response = await client.post(
                    "/v1/agents/register",
                    json={
                        "kind": runtime,
                        "runtime": runtime,
                        "host": host,
                        "status": "online",
                        "capabilities": ["code"],
                        "provider": provider,
                        "cost_tier": "B",
                    },
                )
                assert response.status_code == 200, response.text
                return response.json()["urn"]

            async def submit(kind, n, **fields):
                response = await client.post(
                    "/v1/jobs",
                    json={
                        "kind": kind,
                        "description": f"{kind} {n}",
                        "submitter_urn": submitter,
                        **fields,
                    },
                )
                assert response.status_code in (200, 201), response.text
                return response.json()["id"]

            submitter = await register("gpu-pool-submit", "local", runtime="opencode")
            workers = [await register(f"gpu-pool-worker-{n}", "custom.coder") for n in range(8)]
            await submit("verify:loop", 0)
            response = await client.post("/v1/jobs/next", params={"agent_urn": workers[0]})
            assert response.status_code == 200, response.text
            assert response.json()["kind"] == "verify:loop"
            for n in range(8):
                await submit("build:loop", n)
                await submit("review:loop", n, preferred_models=["tydeus-qwen38"])

            async def targeted(job, worker):
                return await client.post(f"/v1/jobs/{job}/claim", params={"by": worker})

            # Reviews can claim only their share even with unbounded queued demand.
            # Use both endpoints so a job-level CAS by itself cannot serialize the pool.
            reviews = [await submit("review:loop", f"target-{n}", preferred_models=["tydeus-qwen38"]) for n in range(4)]
            results = await asyncio.gather(
                *(targeted(job, worker) for job, worker in zip(reviews, workers[:4], strict=True)),
                *(client.post("/v1/jobs/next", params={"agent_urn": worker}) for worker in workers[4:]),
            )
            assert all(r.status_code in (200, 204, 409) for r in results), [(r.status_code, r.text) for r in results]
            assert sum(r.status_code == 200 for r in results) == 4
            response = await client.get("/v1/cp/gpu-pool")
            assert response.status_code == 200, response.text
            (engine,) = response.json()["engines"]
            assert {
                name: engine[name] for name in ("slots", "reserve", "held_authors", "held_reviews", "queued", "over")
            } == {"slots": 4, "reserve": 1, "held_authors": 2, "held_reviews": 2, "queued": 16, "over": False}

    backend.run(scenario())
