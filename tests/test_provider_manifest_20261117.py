import copy
import json
import os
from pathlib import Path

import pytest

from hive.core.provider_manifest import Manifest, complexity_bands, grant_reason, load_manifest
from tools.seed_provider_manifest import render


def test_repo_manifest():
    from hive.core.provider_manifest import load_manifest

    m = load_manifest()
    assert m.version == 1
    assert len(m.hash) == 64
    assert m.allowed("cerberus", "mimo-v2.6-flash")
    assert not m.allowed("hydra", "mimo-v2.6-flash")
    assert m.policy("critical")["min_reviewers"] == 2


def test_fixture():
    from hive.core.provider_manifest import load_manifest

    assert load_manifest(Path("tests/fixtures/provider-manifest-min.toml")).policy("light")["author_band"] == "S3"


def data():
    return copy.deepcopy(load_manifest(Path("tests/fixtures/provider-manifest-min.toml")).data)


@pytest.mark.parametrize(
    "mutation",
    [
        lambda d: d["provider"]["mimo-plan"].update(extra=1),
        lambda d: d["model"]["mimo-v2.6-flash"].update(extra=1),
        lambda d: d["model"]["mimo-v2.6-flash"].pop("band"),
        lambda d: d["model"]["mimo-v2.6-flash"].update(lanes=["review"], review_eligible=True),
        lambda d: d["grant"]["cerberus"]["providers"].append("unknown"),
        lambda d: d["grant"].update(hydra=copy.deepcopy(d["grant"]["cerberus"])),
        lambda d: d["model"]["mimo-v2.6-flash"].update(launch="gpt-6-astra"),
        lambda d: d["model"]["mimo-v2.6-flash"].update(override={"value": "S1"}),
        lambda d: d["model"]["mimo-v2.6-flash"].update(score=float("inf")),
    ],
)
def test_invalid_manifest(mutation):
    d = data()
    mutation(d)
    with pytest.raises(ValueError):
        Manifest(d, b"fixture")


@pytest.mark.parametrize(
    "key", ["sk-fake-secret-12345", "Bearer fake", "a" * 64, "ab" * 32, "abc=", "https://key", "two words"]
)
def test_key_refs_reject_material(key):
    d = data()
    d["provider"]["mimo-plan"]["key_ref"] = key
    with pytest.raises(ValueError):
        Manifest(d, b"fixture")


def test_hash_covers_all_bytes(tmp_path):
    path = tmp_path / "manifest.toml"
    path.write_text(render(data()))
    first = load_manifest(path)
    assert first.hash == load_manifest(path).hash
    path.write_text(path.read_text() + "\n# refresh\n")
    assert first.hash != load_manifest(path).hash


def test_host_grants_and_aliases():
    m = load_manifest()
    assert m.allowed("tydeus", "tydeus-coder")
    assert not m.allowed("hydra", "tydeus-coder")
    assert not m.allowed("tydeus", "cerberus-reviewer")
    for alias in ["alibaba-plan-qwen4-max", "alibaba-plan/qwen4-max", "mimo_flash"]:
        assert m.allowed("cerberus", alias)
        assert not m.allowed("hydra", alias)
    assert m.provider("xiaomi-mimo-pro") == "mimo-plan"
    assert m.provider("alibaba-plan-qwen4-max") == "alibaba-plan"


@pytest.mark.parametrize(
    "tier,expected",
    [("light", ("S3", "S3")), ("standard", ("S2", "S2")), ("heavy", ("S2", "S2")), ("critical", ("S1", "S1"))],
)
def test_complexity(tier, expected):
    assert complexity_bands(tier) == expected
    policy = load_manifest().policy(tier)
    assert policy["distinct_reviewer_family"]
    assert policy["min_reviewers"] == (2 if tier == "critical" else 1)


def selector(monkeypatch, *, host="cerberus", holder="cerberus", providers=None, jobs=(), expires_at=200):
    from hive.core import budget_gate, minimax_budget, route_select

    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
    monkeypatch.setenv(
        "HIVE_PROVIDER_MANIFEST", os.getenv("HIVE_PROVIDER_MANIFEST", "hive/core/provider-manifest.toml")
    )
    monkeypatch.setenv("MIMO_DAILY_CREDIT_BUDGET", "10")
    monkeypatch.setattr(
        minimax_budget,
        "read_log_verdict",
        lambda **kw: {"weekly": 0, "interval": 1, "authoring": False, "review_slots": 0},
    )
    monkeypatch.setattr(budget_gate, "blocks", lambda *a: False)
    state = {
        "expires_at": expires_at,
        "plan_lease": {"holder": holder, "expires_at": 200, "capacity": 3},
        "providers": {"mimo-plan": {"daily_remaining": 10}, **(providers or {})},
    }
    return route_select.runtime_selector(lane="coding", now=100, host=host, state=state, jobs=jobs)


def test_plan_lease_grants_and_cap(monkeypatch):
    s = selector(monkeypatch)
    s.select("S4", "coding", now=100)
    all_rows = s.select("S4", "coding", now=100) + s.skipped
    assert any(
        r["provider"] == "alibaba-plan" and r.get("reason") in (None, "lower_band_has_headroom") for r in all_rows
    )
    for host, holder in [("hydra", "hydra"), ("cerberus", "hydra")]:
        s = selector(monkeypatch, host=host, holder=holder)
        assert not any(r["provider"] in ("alibaba-plan", "mimo-plan") for r in s.select("S4", "coding", now=100))
    jobs = [{"status": "running", "claimed_model": "qwen4-max", "claimed_provider": "alibaba-plan"}] * 3
    s = selector(monkeypatch, jobs=jobs)
    assert not any(r["provider"] in ("alibaba-plan", "mimo-plan") for r in s.select("S4", "coding", now=100))
    assert any(r["reason"] == "plan_lane_at_cap" for r in s.skipped)


def test_mimo_lanes_and_overlay(monkeypatch):
    s = selector(monkeypatch, providers={"xiaomi-mimo": {"capacity": 2, "daily_remaining": 10}})
    mimo = next(r for r in s.routes if r.model == "mimo-v2.6-flash")
    assert mimo.lanes == ("coding", "bulk") and mimo.plan and mimo.capacity == 2
    assert next(r for r in s.routes if r.model == "mimo-v2.6-pro").lanes == ()
    assert not any("mimo" in r["model"] for r in s.select("S4", "review", "alibaba", now=100))
    stale = selector(monkeypatch, providers={"alibaba-plan": {"capacity": 99}}, expires_at=99)
    assert all(r.capacity == 3 for r in stale.routes if r.provider == "alibaba-plan")


def test_claim_guard(monkeypatch, tmp_path):
    monkeypatch.setenv("HIVE_PLAN_LANE_LEGACY_HOSTS", "1")
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST_GUARD", "on")
    monkeypatch.setenv("HIVE_PLAN_LANE_HOST", "cerberus")
    assert grant_reason("hydra", ["alibaba-plan/qwen4-max"], holder="cerberus") == "grant_missing"
    assert grant_reason("cerberus", ["alibaba-plan/qwen4-max"]) == ""
    assert grant_reason("hydra", ["tydeus-coder"]) == "grant_missing"
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST", str(tmp_path / "absent"))
    assert grant_reason("hydra", ["tydeus-coder"]) == ""
    assert grant_reason("hydra", ["alibaba-plan/qwen4-max"], holder="cerberus") == "grant_missing"


def test_family_and_registry_drift():
    from hive import review_queue
    from hive.core.model_registry import load_registry

    m = load_manifest()
    seeds = json.loads(Path("hive/core/model-bands.json").read_text())
    assert {
        p["name"] for p in __import__("tomllib").loads(Path("hive/core/model-registry.toml").read_text())["provider"]
    } <= m.providers.keys()
    for r in load_registry().models:
        if r.key in seeds["registry_exclusions"]:
            continue
        _, row = m.resolve(r.key)
        assert row, r.key
    for r in json.loads(Path("hive/core/reviewer-roster.json").read_text())["routes"]:
        _, model = m.resolve(r["model_id"], r["provider_id"])
        assert model and model["family"] == r["family"] == review_queue.family_of(r["model_id"])


def test_manifest_wins_over_strength_fixture(monkeypatch):
    monkeypatch.setenv("HIVE_MODEL_STRENGTH", "tests/fixtures/model-strength-20261117.json")
    s = selector(monkeypatch)
    assert s.bands.band("mimo-v2.6-flash") == load_manifest().models["mimo-v2.6-flash"]["band"]
    row = next(r for r in s.routes if r.model == "qwen38")
    model = load_manifest().models["qwen38"]
    assert row.cost == model["price_in"] + model["price_out"]


@pytest.mark.parametrize("path", ["/v1/manifest", "/v1/manifest/host/cerberus", "/v1/route/availability"])
def test_secrets_never_served(monkeypatch, tmp_path, path):
    import asyncio

    import httpx
    from fastapi import FastAPI

    from hive.bus.routers.cp_routes import router

    d = data()
    fake = "sk-fake-provider-secret-12345"
    d["provider"]["mimo-plan"]["endpoint"] = "https://example.invalid/" + fake
    f = tmp_path / "bad.toml"
    f.write_text(render(d))
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST", str(f))
    app = FastAPI()
    app.include_router(router)

    async def run():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get(path)
            assert response.status_code == 503
            assert fake not in response.text

    asyncio.run(run())


def test_fetch_contract_etag(monkeypatch):
    import asyncio

    import httpx
    from fastapi import FastAPI

    from hive.bus import deps, plan_lane
    from hive.bus.routers.cp_routes import router

    async def status(repo, **kwargs):
        return {"host": "cerberus", "available": True}

    monkeypatch.setattr(plan_lane, "status", status)
    monkeypatch.setattr(deps, "hive_repo", lambda: None)
    app = FastAPI()
    app.include_router(router)

    async def run():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            for path in ["/v1/manifest", "/v1/manifest/host/cerberus"]:
                response = await client.get(path)
                assert response.status_code == 200
                assert {"hash", "version", "provider", "model", "grant", "complexity"} <= response.json().keys()
                repeat = await client.get(path, headers={"If-None-Match": response.headers["etag"]})
                assert repeat.status_code == 304 and not repeat.content
            host = (await client.get("/v1/manifest/host/cerberus")).json()
            assert host["plan_lease_holder"]

    asyncio.run(run())


def test_database_claim_and_availability(monkeypatch, tmp_path):
    import asyncio
    import time

    import httpx
    from fastapi import FastAPI

    from hive.bus import deps
    from hive.bus.routers.cp_routes import router
    from hive.persistence.sqlite import SqliteHiveRepository

    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST_GUARD", "on")
    monkeypatch.delenv("HIVE_PLAN_LANE_LEGACY_HOSTS", raising=False)
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST", "tests/fixtures/provider-manifest-min.toml")
    app = FastAPI()
    app.include_router(router)

    async def run():
        repo = SqliteHiveRepository(str(tmp_path / "bus.db"))
        await repo.init()
        monkeypatch.setattr(deps, "hive_repo", lambda: repo)
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id,submitter_urn,kind,status,started_at,preferred_models) VALUES ('manifest-job','submitter','test:manifest','queued',?,?)",
                (time.time(), json.dumps(["xiaomi/mimo-v2.6-flash"])),
            )
            await tx.commit()

        async def claim(host):
            async with repo.connection() as tx:
                rc = await repo.claim_job(
                    tx,
                    job_id="manifest-job",
                    agent_urn=f"urn:hive:zeroclaw:{host}:test",
                    now=time.time(),
                    lease_expires_at=time.time() + 900,
                    runtime="zeroclaw",
                    model="generic",
                    provider="worker",
                    cost_tier="B",
                )
                await tx.commit()
                return rc

        assert await claim("worker-extra") == 1
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/v1/route/availability?host=worker-extra")
            assert response.status_code == 200
            row = response.json()["providers"]["mimo-plan"]
            assert row["in_flight"] == 1 and row["capacity"] == 4
            assert row["reason"] not in {"grant_missing", "plan_lease_unavailable", "plan_lease_other_host"}
            assert "manifest" in row["sources"]
            repeat = await client.get(
                "/v1/route/availability?host=worker-extra", headers={"If-None-Match": response.headers["etag"]}
            )
            assert repeat.status_code == 304

    asyncio.run(run())


def test_unknown_provider_and_missing_score_fallback(monkeypatch, tmp_path):
    from hive.core import route_select
    from hive.cp.routes import Route

    monkeypatch.setenv("HIVE_MODEL_STRENGTH", "tests/fixtures/model-strength-20261117.json")
    d = data()
    model = d["model"]["mimo-v2.6-flash"]
    model.pop("score", None)
    model["source"] = "legacy_pending_refresh"
    model["band"] = "S4"
    path = tmp_path / "manifest.toml"
    path.write_text(render(d))
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST", str(path))
    s = selector(monkeypatch)
    assert "model-strength.json_fallback" in s.sources["mimo-plan"]
    s = route_select.runtime_selector(
        lane="coding",
        now=100,
        state={},
        routes=[Route("unknown", "unknown", "other", provider="unknown", concurrency=1)],
    )
    assert not s.select("S4", "coding", now=100)
    assert s.skipped[0]["reason"] == "unmapped_provider"


@pytest.mark.parametrize("tier,band", [("light", "S3"), ("standard", "S2"), ("heavy", "S2"), ("critical", "S1")])
def test_worker_uses_complexity_instead_of_first_rung(monkeypatch, tmp_path, tier, band):
    from urllib.parse import parse_qs, urlparse

    from test_worker_provider_cooldown_20261115 import _setup

    worker = _setup(monkeypatch, tmp_path)
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST", "hive/core/provider-manifest.toml")
    monkeypatch.setattr(worker, "launch_model", lambda alias: "qwen38")
    calls = []

    def request(method, path, **kwargs):
        calls.append(parse_qs(urlparse(path).query))
        return 200, {"candidates": []}

    monkeypatch.setattr(worker, "_http", request)
    worker._band_route_agent({"id": "complex-job", "complexity_tier": tier})
    assert calls[0]["band"] == [band]
