"""Verifications can be pinned to a cheap API route so they never wait for a local GPU slot (operator 2026-11-08)."""

import asyncio

from hive.cp import live_verifier as lv


class _Client:
    actor_urn = "urn:agent:test:x"

    def __init__(self):
        self.spec = None

    def submit_job(self, spec):
        self.spec = dict(spec)
        return {"id": "j1"}


def _entry():
    return {"job_id": "p1", "inputs": {"repo": "r", "head_sha": "abc123", "base_branch": "main", "build_hosts": ["h1"]}}


def _run(monkeypatch, env):
    for k, v in env.items():
        monkeypatch.setenv(k, v) if v is not None else monkeypatch.delenv(k, raising=False)
    client = _Client()
    asyncio.run(lv.submit_verification(client, _entry(), {"id": "p1"}))
    return client.spec


def test_unset_leaves_verifications_unpinned(monkeypatch):
    assert not _run(monkeypatch, {"HIVE_VERIFY_PREFERRED_MODELS": None}).get("preferred_models")


def test_the_env_pins_verifications_to_the_listed_routes(monkeypatch):
    spec = _run(monkeypatch, {"HIVE_VERIFY_PREFERRED_MODELS": "route-a, route-b"})
    assert spec["preferred_models"] == ["route-a", "route-b"]
