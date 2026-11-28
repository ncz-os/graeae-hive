import ast
import asyncio
import copy
import json
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI

from hive.core import provider_manifest as pm


@pytest.fixture
def seed_root(tmp_path):
    for relative, data in {
        "corpus/model_corpus.json": {"models": [], "generated": "2026-11-17"},
        "pricing/catalog.json": {"models": {}},
        "bench/overlay.json": {},
    }.items():
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data))
    return tmp_path


@pytest.mark.parametrize("switch", [None, "off"])
def test_guard_default_does_not_read_manifest(monkeypatch, switch):
    monkeypatch.delenv("HIVE_PROVIDER_MANIFEST_GUARD", raising=False)
    if switch:
        monkeypatch.setenv("HIVE_PROVIDER_MANIFEST_GUARD", switch)
    monkeypatch.setattr(pm, "load_manifest", lambda: pytest.fail("manifest consulted"))
    assert pm.grant_reason("achilles", ["qwen38"]) == ""
    from hive.bus import plan_lane

    assert plan_lane.preferred_model(["unknown"]) is None
    assert not plan_lane.is_plan("qwen38")


@pytest.mark.parametrize("route,selected", [("off", True), ("on", False)])
def test_selector_requires_both_switches(monkeypatch, route, selected):
    from hive.core.route_select import runtime_selector

    monkeypatch.setenv("HIVE_ROUTE_SELECT", route)
    monkeypatch.delenv("HIVE_PROVIDER_MANIFEST", raising=False)
    if selected:
        monkeypatch.setenv("HIVE_PROVIDER_MANIFEST", str(pm.DEFAULT_PATH))
    monkeypatch.setattr(pm, "load_manifest", lambda: pytest.fail("manifest consulted"))
    runtime_selector(lane="coding", routes=[], state={})


@pytest.mark.parametrize("holder", ["proteus", "hydra"])
def test_absent_manifest_live_holder(monkeypatch, tmp_path, holder):
    monkeypatch.setenv("HIVE_PLAN_LANE_LEGACY_HOSTS", "1")
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST_GUARD", "on")
    monkeypatch.setenv("HIVE_PLAN_LANE_HOST", "cerberus")
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST", str(tmp_path / "absent"))
    assert pm.grant_reason(holder, ["alibaba-plan/qwen4-max"], holder=holder) == ""
    assert pm.grant_reason("cerberus", ["alibaba-plan/qwen4-max"], holder=holder) == "grant_missing"

    from hive.persistence.sqlite import SqliteHiveRepository

    async def claim():
        repo = SqliteHiveRepository(str(tmp_path / "lease.db"))
        await repo.init()
        async with repo.connection() as tx:
            await repo.plan_lane_save(tx, {"host": holder, "unhealthy_since": None})
            await tx.execute(
                "INSERT INTO jobs (id,submitter_urn,kind,status,started_at,preferred_models) "
                "VALUES ('failover','submitter','test','queued',100,?)",
                (json.dumps(["alibaba-plan/qwen4-max"]),),
            )
            assert await pm.claim_grant_reason(repo, tx, holder, ["alibaba-plan/qwen4-max"]) == ""
            assert await pm.claim_grant_reason(repo, tx, "cerberus", ["alibaba-plan/qwen4-max"]) == "grant_missing"
            assert (
                await repo.claim_job(
                    tx,
                    job_id="failover",
                    agent_urn=f"urn:hive:zeroclaw:{holder}:test",
                    now=100,
                    lease_expires_at=1000,
                    runtime="zeroclaw",
                    model="qwen4-max",
                    provider="alibaba-plan",
                    cost_tier="B",
                )
                == 1
            )
            await tx.commit()

    asyncio.run(claim())


def test_absent_manifest_disabled_lane(monkeypatch, tmp_path):
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST_GUARD", "on")
    monkeypatch.setenv("HIVE_PLAN_LANE_HOST", "cerberus")
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST", str(tmp_path / "absent"))
    monkeypatch.setenv("HIVE_PLAN_LANE_HOST", "")
    assert pm.grant_reason("hydra", ["alibaba-plan/qwen4-max"]) == ""


@pytest.mark.parametrize("error", [OSError("unreadable"), ValueError("invalid")])
def test_invalid_manifest_admission_and_health(monkeypatch, caplog, error):
    monkeypatch.setenv("HIVE_PLAN_LANE_LEGACY_HOSTS", "1")
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST_GUARD", "on")

    def broken():
        raise error

    monkeypatch.setattr(pm, "load_manifest", broken)
    assert pm.grant_reason("argos", ["qwen38"]) == ""
    assert pm.grant_reason("proteus", ["alibaba-plan/qwen4-max"]) == "grant_missing"
    assert "manifest" in caplog.text.lower()
    from hive.bus.routers.cp_routes import router

    app = FastAPI()
    app.include_router(router)

    async def check():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/v1/manifest")
            assert response.status_code == 503
            assert response.json()["health"]["status"] == "unavailable"

    asyncio.run(check())


def test_registry_prices_and_drift(seed_root):
    from tools.seed_provider_manifest import generate

    seeded = generate(seed_root)
    assert seeded["model"]["muse-spark-1.3-contributor"]["price_in"] == 0.10
    assert seeded["model"]["muse-spark-1.3-contributor"]["price_out"] == 0.20
    m = pm.load_manifest()
    for ident, row in m.models.items():
        if "muse-spark-1.3-contributor" in ident:
            assert (row["price_in"], row["price_out"]) == (0.10, 0.20)
    d = copy.deepcopy(m.data)
    d["model"]["muse-spark-1.3-contributor"]["price_in"] = 99
    with pytest.raises(ValueError, match="price"):
        pm.validate_seed_inventory(pm.Manifest(d, b"drift"))


def test_provider_only_host_normalization(monkeypatch):
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST_GUARD", "on")
    assert pm.grant_reason("CERBERUS.example", [], provider="mimo-plan") == ""


def test_seed_endpoints(seed_root):
    from tools.seed_provider_manifest import generate

    d = generate(seed_root)
    for provider in ("codex", "codex-worker"):
        assert d["provider"][provider]["endpoint"] == ""
        assert pm.load_manifest().providers[provider]["endpoint"] == ""


def test_mimo_selector_cannot_review():
    d = copy.deepcopy(pm.load_manifest(Path("tests/fixtures/provider-manifest-min.toml")).data)
    row = d["model"].pop("mimo-v2.6-flash")
    row.update(family="other", lanes=["review"], review_eligible=True)
    d["model"]["neutral-model"] = row
    d["grant"]["cerberus"]["models"] = ["neutral-model"]
    with pytest.raises(ValueError, match="MiMo"):
        pm.Manifest(d, b"fixture")


def test_worker_load_outside_candidate_loop(monkeypatch, tmp_path):
    tree = ast.parse(Path("deploy/hive_worker.py").read_text())
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_band_route_agent")
    for loop in (n for n in ast.walk(fn) if isinstance(n, ast.For)):
        assert not any(
            isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "load_manifest"
            for n in ast.walk(loop)
        )

    from urllib.parse import parse_qs, urlparse

    from test_worker_provider_cooldown_20261115 import _setup

    worker = _setup(monkeypatch, tmp_path)
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST", str(pm.DEFAULT_PATH))
    monkeypatch.setattr(worker, "launch_model", lambda alias: "qwen38")
    calls = []

    def request(method, path, **kwargs):
        calls.append(parse_qs(urlparse(path).query))
        return 200, {"candidates": []}

    monkeypatch.setattr(worker, "_http", request)
    assert worker._band_route_agent({"id": "standard"}) == ""
    assert calls[0]["band"] == ["S2"]
    calls.clear()
    assert worker._band_route_agent({"id": "unknown", "complexity_tier": "unknown"}) == ""
    assert calls == []


@pytest.mark.parametrize(
    "table,key,value",
    [
        ("grant", "cerberus", '["x"]'),
        ("provider", "mimo-plan", "5"),
        ("model", "mimo-v2.6-flash", '"invalid"'),
        ("complexity", "light", "5"),
    ],
)
def test_malformed_manifest_file_admission_and_health(monkeypatch, tmp_path, table, key, value):
    monkeypatch.setenv("HIVE_PLAN_LANE_LEGACY_HOSTS", "1")
    import re

    raw = Path("tests/fixtures/provider-manifest-min.toml").read_text()
    raw = re.sub(
        rf'\[{table}\."{re.escape(key)}"\]\n.*?(?=\n\[|\Z)',
        f'[{table}]\n"{key}" = {value}\n',
        raw,
        flags=re.DOTALL,
    )
    path = tmp_path / "malformed.toml"
    path.write_text(raw)
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST", str(path))
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST_GUARD", "on")
    with pytest.raises(ValueError, match=rf"{table}.*must be a table"):
        pm.load_manifest()
    assert pm.grant_reason("argos", ["qwen38"]) == ""
    assert pm.grant_reason("proteus", ["alibaba-plan/qwen4-max"]) == "grant_missing"

    from hive.bus.routers.cp_routes import router

    app = FastAPI()
    app.include_router(router)

    async def check():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/v1/manifest")
            assert response.status_code == 503
            assert response.json() == {"detail": "manifest unavailable", "health": {"status": "unavailable"}}

    asyncio.run(check())


@pytest.mark.parametrize(
    "table,key,field",
    [("model", "mimo-v2.6-flash", field) for field in ("lanes", "serves", "corpus_leaf")]
    + [("grant", "cerberus", field) for field in ("providers", "models")],
)
def test_manifest_list_fields_require_lists(table, key, field):
    data = copy.deepcopy(pm.load_manifest(Path("tests/fixtures/provider-manifest-min.toml")).data)
    data[table][key][field] = "code"
    with pytest.raises(ValueError):
        pm.Manifest(data, b"invalid list")


@pytest.mark.parametrize("manifest_state", ["absent", "present", "invalid"])
@pytest.mark.parametrize("preferences", [["qwen38"], '["qwen38"]', []])
def test_ordinary_claim_does_not_read_lease(monkeypatch, tmp_path, manifest_state, preferences):
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST_GUARD", "on")
    monkeypatch.setenv("HIVE_PLAN_LANE_HOST", "cerberus")
    path = tmp_path / "manifest.toml"
    if manifest_state == "present":
        path.write_bytes(Path("tests/fixtures/provider-manifest-min.toml").read_bytes())
    elif manifest_state == "invalid":
        path.write_text("invalid")
    monkeypatch.setenv("HIVE_PROVIDER_MANIFEST", str(path))

    class Repo:
        async def plan_lane_read(self, tx):
            raise RuntimeError("lease storage unavailable")

    assert asyncio.run(pm.claim_grant_reason(Repo(), None, "argos", preferences)) == ""
