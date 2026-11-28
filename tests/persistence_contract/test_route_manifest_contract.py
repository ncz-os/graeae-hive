"""The signed manifest and reporting contract through each repository backend."""

import asyncio
import hashlib
import hmac
from contextlib import asynccontextmanager

import httpx
import pytest

from hive.bus import deps
from hive.bus.app import app
from hive.bus.routers.route_manifest import refresh_publication
from hive.core import model_registry, provider_slots, route_manifest
from hive.persistence.sqlite import SqliteHiveRepository

BASE = "/v1/route-manifest"
MASTER = "test-vector-master-not-a-secret"


def test_manifest_publication_and_reporting(backend, monkeypatch, tmp_path):
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    monkeypatch.delenv("HIVE_SHARED_SECRET", raising=False)
    host = "worker-" + backend.uid()[:12]
    monkeypatch.setattr(route_manifest.fleet_inventory, "hosts", lambda: {host: {}})
    registry = tmp_path / model_registry.DEFAULT_REGISTRY.name
    original = model_registry.DEFAULT_REGISTRY.read_bytes()
    registry.write_bytes(original)
    monkeypatch.setattr(model_registry, "DEFAULT_REGISTRY", registry)

    async def run():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            monkeypatch.delenv("HIVE_MANIFEST_MASTER_KEY", raising=False)
            assert (await client.get(BASE)).status_code == 503
            monkeypatch.setenv("HIVE_MANIFEST_MASTER_KEY", MASTER)
            await refresh_publication(backend.repo)
            unknown = await client.get(BASE, params={"host": "UNKNOWN.example.test"})
            assert unknown.status_code == 200
            assert unknown.json()["host"] == "unknown"
            assert unknown.json()["sections"] == route_manifest.snapshot().body("default")["sections"]
            unknown_key = route_manifest.derive_key(MASTER.encode(), "unknown")
            assert hmac.digest(unknown_key, unknown.content, "sha256").hex() == unknown.headers["X-Manifest-Signature"]
            bad_host = await client.get(BASE, params={"host": "bad_host"})
            assert bad_host.status_code == 200 and bad_host.json()["host"] == "default"
            default = await client.get(BASE)
            assert default.status_code == 200 and default.json()["host"] == "default"
            default_key = route_manifest.derive_key(MASTER.encode(), "default")
            assert hmac.digest(default_key, default.content, "sha256").hex() == default.headers["X-Manifest-Signature"]
            path = f"{BASE}?host={host.upper()}.example.test"
            first = await client.get(path)
            assert first.status_code == 200, first.text
            document = first.json()
            assert document["host"] == host
            key = route_manifest.derive_key(MASTER.encode(), host)
            assert first.content == route_manifest.canonical_json(document)
            assert hmac.digest(key, first.content, "sha256").hex() == first.headers["X-Manifest-Signature"]
            seq = document.pop("manifest_seq")
            assert seq >= 1
            version = document.pop("manifest_version")
            assert version == hashlib.sha256(route_manifest.canonical_json(document)).hexdigest()
            etag = first.headers["etag"]
            assert etag == f'"{version}"'
            unchanged = await client.get(path, headers={"If-None-Match": f'"other", W/{etag}'})
            assert unchanged.status_code == 304 and unchanged.content == b""
            assert unchanged.headers["X-Manifest-Signature"] == first.headers["X-Manifest-Signature"]
            new_host = (await client.get(BASE + "/status")).json()["hosts"][host]
            assert new_host["applied_version"] is None and new_host["age_s"] is None

            reg = await client.post("/v1/agents/register", json={"kind": "opencode", "host": host, "status": "online"})
            assert reg.status_code == 200, reg.text
            actor = {"X-Hive-Actor": reg.json()["urn"]}
            payload = {"host": host, "manifest_version": version, "status": "applied", "reason": None}
            assert (await client.post(BASE + "/applied", json=payload)).status_code == 401
            assert (
                await client.post(BASE + "/applied", json={**payload, "host": "cerberus"}, headers=actor)
            ).status_code == 403

            async def report(body):
                return await client.post(
                    BASE + "/applied",
                    headers={**actor, "X-Manifest-Signature": report_signature(host, body)},
                    json=body,
                )

            assert (await report(payload)).status_code == 200
            applied = (await client.get(BASE + "/status")).json()["hosts"][host]
            assert applied["current"] and applied["applied_version"] == version and applied["age_s"] >= 0

            registry.write_bytes(original.replace(b'ZODER_TIMEOUT_S = "480"', b'ZODER_TIMEOUT_S = "481"'))
            assert (await client.get(path)).status_code == 503
            await asyncio.gather(*(refresh_publication(backend.repo) for _ in range(3)))
            replies = await asyncio.gather(*(client.get(path) for _ in range(3)))
            changed = replies[0].json()
            assert all(reply.content == replies[0].content for reply in replies)
            assert changed["manifest_seq"] == seq + 1 and changed["manifest_version"] != version
            rejected = await report(
                {
                    **payload,
                    "status": "rejected",
                    "reason": "local verification failed",
                    "manifest_version": changed["manifest_version"],
                }
            )
            assert rejected.status_code == 200, rejected.text
            host_status = (await client.get(BASE + "/status")).json()["hosts"][host]
            assert not host_status["current"] and host_status["applied_version"] == version
            assert host_status["last_status"] == "rejected"
            assert host_status["last_rejection_reason"] == "local verification failed"

            stale = await report({**payload, "status": "stale", "reason": "older version"})
            assert stale.status_code == 200
            host_status = (await client.get(BASE + "/status")).json()["hosts"][host]
            assert host_status["last_status"] == "stale" and host_status["last_reason"] == "older version"
            assert host_status["last_rejection_reason"] == "local verification failed"

            route_manifest._snapshot.cache_clear()
            if backend.name == "sqlite":
                restarted = SqliteHiveRepository(backend.repo.db_path)
                await restarted.init()
                monkeypatch.setattr(deps, "_HIVE_REPO", restarted)
            assert (await client.get(path)).content == replies[0].content
            after_restart = (await client.get(BASE + "/status")).json()["hosts"][host]
            assert after_restart.pop("age_s") >= host_status.pop("age_s")
            assert after_restart == host_status
            registry.write_bytes(original)
            await refresh_publication(backend.repo)
            restored = await client.get(path)
            assert restored.json()["manifest_version"] == version
            assert restored.json()["manifest_seq"] == seq + 2
            restored_304 = await client.get(path, headers={"If-None-Match": etag})
            assert restored_304.status_code == 304
            assert restored_304.headers["X-Manifest-Sequence"] == str(seq + 2)
            rebuilt = {
                **document,
                "manifest_version": version,
                "manifest_seq": int(restored_304.headers["X-Manifest-Sequence"]),
            }
            assert (
                hmac.digest(key, route_manifest.canonical_json(rebuilt), "sha256").hex()
                == (restored_304.headers["X-Manifest-Signature"])
            )

    backend.run(run())


def test_anonymous_reads_do_not_write(backend, monkeypatch, tmp_path):
    if backend.name != "sqlite":
        pytest.skip("Uses the SQLite SQL trace")
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    monkeypatch.setenv("HIVE_MANIFEST_MASTER_KEY", MASTER)
    statements = []
    connection = backend.repo.connection

    @asynccontextmanager
    async def traced_connection():
        async with connection() as tx:
            await tx.set_trace_callback(statements.append)
            yield tx

    async def run():
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client,
        ):
            monkeypatch.setattr(backend.repo, "connection", traced_connection)
            first = await client.get(BASE)
            assert first.status_code == 200
            for _ in range(5):
                assert (await client.get(BASE)).status_code == 200
                assert (await client.get(BASE, headers={"If-None-Match": first.headers["etag"]})).status_code == 304
                assert (await client.get(BASE + "/status")).status_code == 200
            registry = tmp_path / "registry.toml"
            registry.write_bytes(model_registry.DEFAULT_REGISTRY.read_bytes() + b"\n")
            monkeypatch.setattr(model_registry, "DEFAULT_REGISTRY", registry)
            assert (await client.get(BASE)).status_code == 503
            assert (await client.get(BASE + "/status")).status_code == 503
            before = len(statements)
            registry.write_text("[invalid")
            assert (await client.get(BASE)).status_code == 503
            assert (await client.get(BASE + "/status")).status_code == 503
            monkeypatch.delenv("HIVE_MANIFEST_MASTER_KEY")
            assert (await client.get(BASE)).status_code == 503
            assert len(statements) == before
        assert all(sql.lstrip().upper().startswith("SELECT ") for sql in statements), statements

    backend.run(run())


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("bad_host", 403),
        ("unsigned", 403),
        ("tampered", 403),
        ("secret", 422),
        ("long_utf8", 422),
        ("registry", 503),
        ("slots", 503),
    ],
)
def test_applied_rejections(backend, monkeypatch, tmp_path, case, expected):
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    monkeypatch.delenv("HIVE_SHARED_SECRET", raising=False)
    monkeypatch.setenv("HIVE_MANIFEST_MASTER_KEY", MASTER)
    host = "worker-" + backend.uid()[:12]
    monkeypatch.setattr(route_manifest.fleet_inventory, "hosts", lambda: {host: {}})

    async def run():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            registered = "bad_host" if case == "bad_host" else host
            reg = await client.post(
                "/v1/agents/register", json={"kind": "opencode", "host": registered, "status": "online"}
            )
            assert reg.status_code == 200, reg.text
            headers = {"X-Hive-Actor": reg.json()["urn"]}
            payload = {"host": host, "manifest_version": "a" * 64, "status": "rejected"}
            if case == "secret":
                payload["reason"] = "sk-" + "x" * 24
            if case == "long_utf8":
                payload["reason"] = "é" * 600
            if case in {"registry", "slots"}:
                invalid = tmp_path / "invalid.toml"
                invalid.write_text("[invalid")
                if case == "registry":
                    monkeypatch.setattr(model_registry, "DEFAULT_REGISTRY", invalid)
                else:
                    monkeypatch.setattr(provider_slots, "SLOT_CONFIG", invalid)
            if case != "unsigned":
                headers["X-Manifest-Signature"] = report_signature(host, payload)
            if case == "tampered":
                payload["reason"] = "changed after signing"
            response = await client.post(BASE + "/applied", headers=headers, json=payload)
            assert response.status_code == expected, response.text

    backend.run(run())


def report_signature(host, payload):
    key = route_manifest.derive_key(MASTER.encode(), host)
    return hmac.digest(key, route_manifest.canonical_json(payload), "sha256").hex()


def test_a_host_known_only_through_its_registered_agent_can_report(backend, monkeypatch):
    """2026-11-24: the fleet worker hosts are in neither the inventory nor the registry; their reports were refused."""
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    monkeypatch.delenv("HIVE_SHARED_SECRET", raising=False)
    monkeypatch.setenv("HIVE_MANIFEST_MASTER_KEY", MASTER)
    host = "fleet-" + backend.uid()[:12]
    monkeypatch.setattr(route_manifest.fleet_inventory, "hosts", lambda: {})

    async def run():
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client,
        ):
            await refresh_publication(backend.repo)
            version = (await client.get(BASE, params={"host": host})).json()["manifest_version"]
            payload = {"host": host, "manifest_version": version, "status": "applied", "reason": "ok"}
            other = await client.post(
                "/v1/agents/register", json={"kind": "opencode", "host": "elsewhere", "status": "online"}
            )
            refused = await client.post(
                BASE + "/applied",
                json=payload,
                headers={"X-Hive-Actor": other.json()["urn"], "X-Manifest-Signature": report_signature(host, payload)},
            )
            assert refused.status_code == 404, refused.text  # an actor on another host does not make it known
            reg = await client.post("/v1/agents/register", json={"kind": "opencode", "host": host, "status": "online"})
            ok = await client.post(
                BASE + "/applied",
                json=payload,
                headers={"X-Hive-Actor": reg.json()["urn"], "X-Manifest-Signature": report_signature(host, payload)},
            )
            assert ok.status_code == 200, ok.text
            status = (await client.get(BASE + "/status")).json()["hosts"]
            assert status[host]["current"] and status[host]["last_status"] == "applied"

    backend.run(run())
