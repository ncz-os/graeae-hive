"""GET /v1/version: api id, package version, build digest, cp schema ids (2026-11-13).

``GET /v1/version`` (unauthenticated, no secrets) answers::

    {"api": "v1", "package": hive.__version__, "build": <digest-or-image-id-or-null>,
     "schema": {"expected": <tip-or-null>, "applied": <pg-max-or-null>}}

``build`` is ``HIVE_BUILD_DIGEST`` when set, else the image id read from the
provenance file named by ``HIVE_BUILD_PROVENANCE``, else null. A provenance
file that fails to parse yields null, never a 500.
"""

from __future__ import annotations

import json
import tomllib
from pathlib import Path

from fastapi import FastAPI
from fastapi.testclient import TestClient

import hive

ROOT = Path(__file__).resolve().parents[1]

PROVENANCE = {
    "commit": "abc123",
    "tag": "t",
    "images": {
        "hive-bus": {"ref": "localhost/hive-bus:t", "id": "sha256:busimage1"},
        "hive-engine": {"ref": "localhost/hive-engine:t", "id": "sha256:engineimage2"},
    },
}


def _client(monkeypatch, tmp_path, *, digest=None, provenance=None):
    from hive.bus.routers import system

    if digest is None:
        monkeypatch.delenv("HIVE_BUILD_DIGEST", raising=False)
    else:
        monkeypatch.setenv("HIVE_BUILD_DIGEST", digest)
    if provenance is None:
        monkeypatch.delenv("HIVE_BUILD_PROVENANCE", raising=False)
    else:
        path = tmp_path / "provenance.json"
        path.write_text(provenance if isinstance(provenance, str) else json.dumps(provenance))
        monkeypatch.setenv("HIVE_BUILD_PROVENANCE", str(path))
    monkeypatch.setenv("HIVE_BACKEND", "sqlite")
    monkeypatch.delenv("HIVE_CP_STORE", raising=False)
    api = FastAPI()
    api.include_router(system.router)
    return TestClient(api)


def _get(client):
    response = client.get("/v1/version")
    assert response.status_code == 200, response.text
    return response.json()


def test_version_route_exists_and_shape(monkeypatch, tmp_path):
    body = _get(_client(monkeypatch, tmp_path))
    assert body["api"] == "v1"
    assert set(body) == {"api", "package", "build", "schema", "capabilities"}
    assert set(body["schema"]) == {"expected", "applied"}


def test_package_equals_pyproject_version(monkeypatch, tmp_path):
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    body = _get(_client(monkeypatch, tmp_path))
    assert body["package"] == hive.__version__ == project["version"]


def test_env_digest_wins_over_provenance(monkeypatch, tmp_path):
    body = _get(_client(monkeypatch, tmp_path, digest="sha256:env1", provenance=PROVENANCE))
    assert body["build"] == "sha256:env1"


def test_provenance_path_read(monkeypatch, tmp_path):
    body = _get(_client(monkeypatch, tmp_path, provenance=PROVENANCE))
    assert body["build"] == "sha256:busimage1"


def test_missing_both_yields_null(monkeypatch, tmp_path):
    body = _get(_client(monkeypatch, tmp_path))
    assert body["build"] is None


def test_unparseable_provenance_yields_null_not_500(monkeypatch, tmp_path):
    body = _get(_client(monkeypatch, tmp_path, provenance="{not json"))
    assert body["build"] is None


def test_non_dict_json_provenance_yields_null_not_500(monkeypatch, tmp_path):
    body = _get(_client(monkeypatch, tmp_path, provenance="[1, 2, 3]"))
    assert body["build"] is None


def test_missing_provenance_file_yields_null_not_500(monkeypatch, tmp_path):
    monkeypatch.delenv("HIVE_BUILD_DIGEST", raising=False)
    monkeypatch.setenv("HIVE_BUILD_PROVENANCE", str(tmp_path / "absent.json"))
    monkeypatch.setenv("HIVE_BACKEND", "sqlite")
    from fastapi import FastAPI

    from hive.bus.routers import system

    body = TestClient(FastAPI()).get("/v1/version")
    assert body.status_code == 404  # sanity: route lives on the system router
    api = FastAPI()
    api.include_router(system.router)
    assert TestClient(api).get("/v1/version").json()["build"] is None


def test_sqlite_store_applied_is_null(monkeypatch, tmp_path):
    body = _get(_client(monkeypatch, tmp_path, digest="sha256:env1"))
    assert body["schema"]["applied"] is None


def test_version_route_is_unauthenticated(monkeypatch, tmp_path):
    from hive.bus.routers import system

    routes = [r for r in system.router.routes if "/v1/version" in getattr(r, "path", "")]
    assert routes, "no /v1/version route on the system router"
    assert all(not getattr(r, "dependencies", None) for r in routes)
