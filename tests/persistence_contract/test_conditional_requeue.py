"""Control-plane requeue receipts survive a lost response and preserve the observed job generation."""

import asyncio
import json
import urllib.error

import httpx
import pytest

import agent_bus
from hive.bus import deps
from hive.cp import bus_client, live_registry


async def wire_request(status="failed", retry_count=0):
    captured = []
    client = bus_client.HttpBusClient("http://test", "urn:hive:orchestrator:test")

    def capture(path, body):
        captured.append((path, body))
        return {"ok": ["j"]}

    client._post = capture
    entry = {"job_id": "j", "rule": "fault", "inputs": {}}
    await live_registry.requeue_elsewhere(client, entry, {"id": "j", "status": status, "retry_count": retry_count})
    path, body = captured[0]
    assert path == "/v1/admin/jobs/requeue/v2"
    return path, body


class LoseCommittedResponse(httpx.ASGITransport):
    """The bus has replied; the caller never sees the reply or writes its CP decision."""

    async def handle_async_request(self, request):
        response = await super().handle_async_request(request)
        await response.aread()
        self.committed = response.json()
        await response.aclose()
        raise httpx.ReadError("connection lost after bus commit", request=request)


@pytest.mark.parametrize("flag", ["0", "1"])
def test_an_older_bus_never_receives_an_unguarded_fallback(monkeypatch, flag):
    from hive.cp.operation_context import bind

    monkeypatch.setenv("HIVE_CP_OPERATIONS_APPLY", flag)
    attempts = []

    def old_bus(request, timeout):
        attempts.append(request.full_url)
        raise urllib.error.HTTPError(request.full_url, 404, "unknown endpoint", {}, None)

    client = bus_client.HttpBusClient("http://test", "test-actor", opener=old_bus)
    entry = {"job_id": "j", "rule": "fault"}
    row = {"id": "j", "status": "failed", "retry_count": 0}
    with bind(None, client, "disposition", entry, row):
        for incomplete in ({"retry_count": 0}, {"status": "failed"}):
            with pytest.raises(live_registry.Refused, match="missing_requeue_generation"):
                asyncio.run(live_registry.requeue_elsewhere(client, entry, incomplete))
        assert attempts == []
        with pytest.raises(bus_client.BusCallError) as exc:
            asyncio.run(live_registry.requeue_elsewhere(client, entry, row))
    assert exc.value.status == 404
    assert attempts == (["http://test/v1/version"] if flag == "1" else []) + ["http://test/v1/admin/jobs/requeue/v2"]


@pytest.mark.parametrize("refreshed_count", [1, 2])
def test_enveloped_requeue_preserves_the_observed_generation(monkeypatch, refreshed_count):
    import io

    from hive.cp.operation_context import bind

    monkeypatch.setenv("HIVE_CP_OPERATIONS_APPLY", "1")
    row = {"id": "j", "status": "failed", "retry_count": 1}
    entry = {"job_id": "j", "rule": "fault"}
    requests = []

    def opener(request, timeout):
        if request.full_url.endswith("/v1/version"):
            return io.BytesIO(b'{"capabilities":{"cp_operations_apply":true}}')
        requests.append(request)
        return io.BytesIO(b'{"ok":["j"]}')

    listed = {**row, "retry_count": refreshed_count}
    client = bus_client.HttpBusClient("http://test", "actor", opener=opener, bus_job_rows=[listed])
    with bind(None, client, "disposition", entry, row):
        if refreshed_count != row["retry_count"]:
            with pytest.raises(bus_client.BusCallError, match="requeue_observation_mismatch"):
                asyncio.run(live_registry.requeue_elsewhere(client, entry, row))
            assert not requests
            return
        assert asyncio.run(live_registry.requeue_elsewhere(client, entry, row))["ok"] == ["j"]
    assert len(requests) == 1 and requests[0].full_url == "http://test/v1/cp/operations/apply"
    envelope = json.loads(requests[0].data)
    assert envelope["path"] == "/v1/admin/jobs/requeue"
    assert envelope["observed"] == [{"job_id": "j", "status": "failed", "retry_count": 1}]


def test_additive_receipt_schema_on_all_dialects(monkeypatch):
    from hive.persistence import db2, dialect, oracle, sqlite
    from scripts.gen_schema_doc import parse_tables

    # No external database connections. Exercise real translated/bootstrap DDL
    # and Oracle's migration twice, once as a new schema and again after restart.
    table = "job_requeue_receipts"
    statements = []
    oracle_tables = set()

    async def execute(raw, sql, params=()):
        statements.append(sql)
        if sql.startswith("SELECT"):
            return [(table.upper(),)] if table in oracle_tables else []
        oracle_tables.add(table)
        return []

    monkeypatch.setattr(oracle, "_raw_execute", execute)
    repository = oracle.OracleHiveRepository("offline")
    asyncio.run(repository._ensure_requeue_receipts(None))
    asyncio.run(repository._ensure_requeue_receipts(None))
    creates = [sql for sql in statements if sql.startswith("CREATE")]
    assert len(creates) == 1
    for ddl in (
        sqlite.DDL,
        dialect.postgres_ddl(sqlite.DDL),
        dialect.mysql_ddl(sqlite.DDL),
        db2.DB2_DDL,
        creates[0] + ";",
    ):
        assert set(parse_tables(ddl)[table]) == {"operation_id", "request_hash", "response_json"}
    assert "operation_id VARCHAR2(64) PRIMARY KEY" in creates[0]
    assert "response_json CLOB NOT NULL" in creates[0]


async def seed(repo):
    async with repo.connection() as tx:
        await tx.execute(
            "INSERT INTO jobs (id,submitter_urn,kind,status,started_at,result) VALUES (?,?,?,?,?,?)",
            ("j", "test", "build", "failed", 1, '{"evidence":"original"}'),
        )
        await tx.commit()


async def state(repo):
    async with repo.connection() as tx:
        async with tx.execute("SELECT status,retry_count,result FROM jobs WHERE id='j'") as cursor:
            row = tuple(await cursor.fetchone())
        counts = []
        for table in ("job_result_history", "events", "job_requeue_receipts"):
            async with tx.execute(f"SELECT COUNT(*) FROM {table}") as cursor:
                counts.append((await cursor.fetchone())[0])
        return row, counts


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
def test_lost_reply_and_competing_retries_return_the_original_receipt(backend, monkeypatch):
    repo = backend.repo
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    monkeypatch.setitem(agent_bus.app.dependency_overrides, deps.require_orchestrator_actor, lambda: "test-actor")

    async def scenario():
        await seed(repo)
        path, body = await wire_request()
        assert (path, body) == await wire_request()  # the replacement CP process has only the same observation
        dropped = LoseCommittedResponse(app=agent_bus.app)
        async with (
            httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test") as bus,
            httpx.AsyncClient(transport=dropped, base_url="http://test") as disconnected,
        ):
            # One delivery is invisible to its caller after commit. The simultaneous duplicate
            # and a post-restart redelivery must both receive that original durable response.
            attempted, duplicate = await asyncio.gather(
                disconnected.post(path, json=body), bus.post(path, json=body), return_exceptions=True
            )
            assert isinstance(attempted, httpx.ReadError)
            assert duplicate.status_code == 200, duplicate.text
            receipt = duplicate.json()
            assert dropped.committed == receipt
            assert receipt["ok"] == ["j"] and receipt["operation_id"] == body["operation_id"]
            replay = await bus.post(path, json=body)
            assert replay.status_code == 200 and replay.json() == receipt
            changed = await bus.post(path, json={**body, "reason": "different intent"})
            assert changed.status_code == 409
            for status, retry_count in [("failed", 1), ("queued", 0), ("queued", 2)]:
                stale_path, stale_body = await wire_request(status, retry_count)
                stale = await bus.post(stale_path, json=stale_body)
                assert stale.status_code == 409 and stale.json()["detail"] == "stale_requeue_generation"
            row, counts = await state(repo)
            assert row[:2] == ("queued", 1)
            assert counts == [1, 1, 1]
            next_path, next_body = await wire_request("queued", 1)
            next_reply = await bus.post(next_path, json=next_body)
            assert next_reply.status_code == 200 and next_reply.json()["ok"] == ["j"]
            assert next_reply.json()["operation_id"] != receipt["operation_id"]
            replay = await bus.post(path, json=body)
            assert replay.json() == receipt
        row, counts = await state(repo)
        assert row[:2] == ("queued", 2)
        assert counts == [1, 2, 2]

    asyncio.run(scenario())


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
def test_a_generation_guard_does_not_authorize_releasing_a_live_claim(backend, monkeypatch):
    repo = backend.repo
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    monkeypatch.setitem(agent_bus.app.dependency_overrides, deps.require_orchestrator_actor, lambda: "test-actor")

    async def scenario():
        await seed(repo)
        async with repo.connection() as tx:
            await tx.execute("UPDATE jobs SET status='running',claimed_by='worker-1' WHERE id='j'")
            await tx.commit()
        path, body = await wire_request("running", 0)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test") as bus:
            refusal = await bus.post(path, json=body)
            assert refusal.status_code == 200 and refusal.json()["skipped_in_flight"] == ["j"]
            row, counts = await state(repo)
            assert row[:2] == ("running", 0) and counts == [0, 0, 0]
            forced = await bus.post(path, json={**body, "force": True})
            assert forced.status_code == 200 and forced.json()["ok"] == ["j"]

    asyncio.run(scenario())


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
@pytest.mark.parametrize("failure_point", ["archive_and_requeue_job", "emit_event"])
def test_failure_rolls_back_requeue_archive_and_receipt(backend, monkeypatch, failure_point):
    repo = backend.repo
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    monkeypatch.setitem(agent_bus.app.dependency_overrides, deps.require_orchestrator_actor, lambda: "test-actor")

    async def scenario():
        await seed(repo)
        path, body = await wire_request()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app, raise_app_exceptions=False), base_url="http://test"
        ) as bus:
            original = getattr(repo, failure_point)

            async def fail(*args, **kwargs):
                if failure_point == "archive_and_requeue_job":
                    assert await original(*args, **kwargs) == 1
                raise RuntimeError(f"synthetic fault at {failure_point}")

            with monkeypatch.context() as patch:
                patch.setattr(repo, failure_point, fail)
                response = await bus.post(path, json=body)
                assert response.status_code == 500
            row, counts = await state(repo)
            assert row[:2] == ("failed", 0) and json.loads(row[2]) == {"evidence": "original"}
            assert counts == [0, 0, 0]
            response = await bus.post(path, json=body)
            assert response.status_code == 200, response.text

    asyncio.run(scenario())
