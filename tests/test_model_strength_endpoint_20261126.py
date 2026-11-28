"""GET /v1/model-strength serves the one strength snapshot the workers rank their ladder by (2026-11-26)."""

import hashlib
import json

from fastapi import FastAPI
from fastapi.testclient import TestClient

from hive.bus.routers import cp_routes


def _client():
    app = FastAPI()
    app.include_router(cp_routes.router)
    return TestClient(app)


def test_serves_the_snapshot_with_its_sha(tmp_path, monkeypatch):
    snap = {
        "aliases": {"alibaba_max": "qwen4-max"},
        "cost": {"qwen4-max": {"class": 2}},
        "models": {"qwen4-max": {"score": 0.833}},
    }
    f = tmp_path / "model-strength.json"
    f.write_bytes(json.dumps(snap).encode())
    monkeypatch.setenv("HIVE_MODEL_STRENGTH", str(f))
    r = _client().get("/v1/model-strength")
    assert r.status_code == 200
    assert r.json() == snap
    assert r.headers["X-Hive-Strength-Sha256"] == hashlib.sha256(f.read_bytes()).hexdigest()


def test_missing_or_invalid_snapshot_is_404(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_MODEL_STRENGTH", str(tmp_path / "absent.json"))
    assert _client().get("/v1/model-strength").status_code == 404
    bad = tmp_path / "bad.json"
    bad.write_text("{not json")
    monkeypatch.setenv("HIVE_MODEL_STRENGTH", str(bad))
    assert _client().get("/v1/model-strength").status_code == 404
    empty = tmp_path / "empty.json"
    empty.write_text(json.dumps({"models": {}}))
    monkeypatch.setenv("HIVE_MODEL_STRENGTH", str(empty))
    assert _client().get("/v1/model-strength").status_code == 404


def test_default_path_is_the_bus_snapshot(monkeypatch):
    monkeypatch.delenv("HIVE_MODEL_STRENGTH", raising=False)
    assert cp_routes.model_strength_path() == "/etc/hive/model-strength.json"
