import time
import unittest

import test_routes_endpoint as endpoints

from hive.core import route_select
from hive.cp import reviewer
from hive.cp.routes import Route


class BandEndpointTests(unittest.TestCase):
    setUp = endpoints.RoutesEndpointTests.setUp
    _get = endpoints.RoutesEndpointTests._get

    def test_band_endpoint_is_read_only_and_explains_skips(self):
        code, body = self._get("/v1/route/select?band=S2&lane=coding&job_id=job")
        assert code == 200
        assert body["need_band"] == "S2"
        assert body["skipped"]
        assert all("reason" in item for item in body["skipped"])
        import sqlite3

        with sqlite3.connect(self.db_path) as conn:
            assert not conn.execute("SELECT name FROM sqlite_master WHERE name='routes'").fetchall()

    def test_invalid_band_is_422(self):
        assert self._get("/v1/route/select?band=S0")[0] == 422

    def test_endpoint_counts_claimed_provider_load(self):
        import json
        import os
        import sqlite3
        from pathlib import Path
        from unittest.mock import patch

        stamp = time.time()
        state = Path(self._td.name) / "route-state.json"
        state.write_text(
            json.dumps(
                {
                    "expires_at": stamp + 60,
                    "providers": {"alibaba-plan": {"enabled": True, "served": ["qwen4-max"], "capacity": 3}},
                    "plan_lease": {"holder": "worker", "expires_at": stamp + 60, "capacity": 4},
                }
            )
        )
        with sqlite3.connect(self.db_path) as conn:
            for i in range(3):
                conn.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, claimed_provider) "
                    "VALUES (?, 'test', 'fix:test', 'running', ?, 'qwen4-max', 'alibaba-plan')",
                    (str(i), stamp),
                )
        with patch.dict(os.environ, {"HIVE_ROUTE_STATE_FILE": str(state)}):
            code, body = self._get("/v1/route/select?band=S4&lane=coding&host=worker")
        assert code == 200
        rejected = next(r for r in body["skipped"] if r["id"] == "alibaba-plan-qwen4-max")
        assert rejected["reason"] == "provider_at_cap"
        assert rejected["in_flight"] == 3
        assert rejected["load_ratio"] == 1


def test_reviewer_bands_preserve_floor_family_and_caps(monkeypatch):
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
    monkeypatch.setattr(
        route_select, "read_state", lambda: {"expires_at": time.time() + 60, "providers": {"meta": {"rpm": 0}}}
    )
    monkeypatch.setenv("HIVE_MODEL_STRENGTH", "tests/fixtures/model-strength-20261117.json")
    monkeypatch.setattr(reviewer, "_cp_policy", lambda: True)
    routes = [
        Route("qwen", "qwen38", "alibaba", provider="local", concurrency=4),
        Route("muse", "muse-spark-1.3-contributor", "meta", provider="meta", concurrency=4, in_flight=2),
        Route("gemini", "gemini-3.6-flash", "google", provider="gemini", concurrency=4),
        Route("deepseek", "deepseek-flash", "deepseek", provider="deepseek", concurrency=4),
    ]
    reasons = {}
    result = reviewer.candidate_routes(
        routes, authors=["qwen38"], now=time.time(), min_strength=0.74, reasons=reasons, job_id="test"
    )
    assert [r.id for r in result] == ["gemini", "muse"]
    assert reasons["qwen"] == reviewer.ROUTE_AUTHOR_FAMILY
    assert reasons["deepseek"] == "lower_band_has_headroom"
    strong = reviewer.candidate_routes(routes, authors=["qwen38"], now=time.time(), min_strength=0.85)
    assert [r.id for r in strong] == ["deepseek"]


def test_runtime_registry_plan_cap_and_stale_telemetry(monkeypatch):
    monkeypatch.setenv("HIVE_MODEL_STRENGTH", "tests/fixtures/model-strength-20261117.json")
    now = time.time()
    state = {
        "expires_at": now + 100,
        "providers": {"alibaba-plan": {"enabled": True, "served": ["qwen4-max"], "capacity": 100}},
        "plan_lease": {"holder": "worker", "expires_at": now + 100, "capacity": 4},
    }
    selected = route_select.runtime_selector(lane="coding", now=now, state=state, host="worker")
    candidates = selected.select("S4", "coding", "", (), now)
    assert len(candidates) == 1
    assert candidates[0]["capacity"] == 3
    state["expires_at"] = now - 1
    selected = route_select.runtime_selector(lane="coding", now=now, state=state, host="worker")
    assert not selected.select("S4", "coding", "", (), now)


def test_provider_load_includes_authoring_on_other_models(monkeypatch):
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
    monkeypatch.setattr(
        route_select, "read_state", lambda: {"expires_at": time.time() + 60, "providers": {"meta": {"rpm": 0}}}
    )
    monkeypatch.setenv("HIVE_MODEL_STRENGTH", "tests/fixtures/model-strength-20261117.json")
    routes = [Route("muse", "muse-spark-1.3-contributor", "meta", provider="meta", concurrency=2)]
    jobs = [{"kind": "fix:test", "status": "running", "claimed_provider": "meta", "claimed_model": "muse-wonder"}] * 2
    reasons = {}
    assert not reviewer.candidate_routes(
        routes, authors=["qwen38"], now=time.time(), min_strength=0.74, jobs=jobs, reasons=reasons
    )
    assert reasons["muse"] == "provider_at_cap"


def test_fleet_registry_coding_roles_are_candidates(monkeypatch):
    from hive.core import fleet_zoder

    monkeypatch.setenv("HIVE_MODEL_STRENGTH", "tests/fixtures/model-strength-20261117.json")
    fleet = fleet_zoder.FleetConfig(
        path="fixture",
        providers=[{"id": "test-provider", "serves": ["qwen38"], "enabled": True, "concurrency_cap": 4}],
        roles=[
            {
                "id": "test-role",
                "provider": "test-provider",
                "model_id": "qwen38",
                "family": "alibaba",
                "roles": ["code"],
                "review_eligible": False,
                "concurrency": 4,
            }
        ],
    )
    monkeypatch.setattr(fleet_zoder, "load_fleet_config", lambda **kwargs: fleet)
    s = route_select.runtime_selector(lane="coding", state={})
    assert [r["id"] for r in s.select("S2", "coding")] == ["test-role"]
    fleet.providers[0]["enabled"] = False
    s = route_select.runtime_selector(
        lane="coding",
        state={"expires_at": time.time() + 60, "providers": {"test-provider": {"enabled": True, "capacity": 100}}},
    )
    assert not s.select("S2", "coding")

    fleet.providers[0].update(enabled=True, serves=[])
    s = route_select.runtime_selector(
        lane="coding",
        state={
            "expires_at": time.time() + 60,
            "providers": {"test-provider": {"enabled": True, "served": ["qwen38"], "capacity": 4}},
        },
    )
    assert not s.select("S2", "coding")
    assert next(r for r in s.skipped if r["id"] == "test-role")["reason"] == "model_not_served"
