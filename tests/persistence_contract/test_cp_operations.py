"""Exercise real handlers, HTTP routing and independent database transactions."""

import asyncio
import io
import json
import time

import httpx
import pytest

import agent_bus
from hive.bus import deps, operation_receipts
from hive.cp.bus_client import HttpBusClient
from hive.cp.operation_context import bind

ACTOR = "urn:agent:claude-code:ops:synthetic"


@pytest.fixture(autouse=True)
def enable_protocol(monkeypatch):
    monkeypatch.setenv("HIVE_CP_OPERATIONS_APPLY", "1")


def wire(call, *, entry=None, row=None):
    requests = []

    def opener(request, timeout):
        if request.full_url.endswith("/v1/version"):
            return io.BytesIO(b'{"capabilities":{"cp_operations_apply":true}}')
        requests.append((request.full_url.removeprefix("http://test"), json.loads(request.data)))
        return io.BytesIO(b"{}")

    c = HttpBusClient("http://test", ACTOR, opener=opener)
    with bind(
        None,
        c,
        "disposition",
        entry or {"job_id": "parent", "action": "apply"},
        row or {"id": "parent", "status": "failed", "retry_count": 0},
    ):
        call(c)
    return requests[0]


async def seed(repo):
    now = time.time()
    async with repo.connection() as db:
        for urn, kind, runtime in (
            (ACTOR, "claude-code", "claude-code"),
            ("urn:agent:zeroclaw:worker:test", "zeroclaw", "zeroclaw"),
        ):
            await db.execute(
                "INSERT INTO agents (urn,kind,host,session_id,runtime,started_at,last_heartbeat,status,cost_tier) VALUES (?,?,?,?,?,?,?,?,?)",
                (urn, kind, "synthetic", "fixture", runtime, now, now, "online", "A"),
            )
        await db.execute(
            "INSERT INTO jobs (id,kind,submitter_urn,status,started_at,result) VALUES (?,?,?,?,?,?)",
            ("parent", "fixture", ACTOR, "failed", now, "{}"),
        )
        await db.commit()


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
@pytest.mark.parametrize("kind", ["message", "submit", "reclassify", "purge"])
def test_crash_and_concurrent_retry(backend, kind, monkeypatch):
    repo = backend.repo
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    monkeypatch.setitem(agent_bus.app.dependency_overrides, deps.require_orchestrator_actor, lambda: ACTOR)
    calls = {
        "message": lambda c: c.publish_message("topic", {"fixture": True}),
        "submit": lambda c: c.submit_job(
            {"submitter_urn": ACTOR, "kind": "build:fixture", "parent_job_id": "parent", "description": "synthetic"}
        ),
        "reclassify": lambda c: c.reclassify(["parent"], "cancelled", "fixture"),
        "purge": lambda c: c.purge_jobs(["parent"], "fixture"),
    }

    async def scenario():
        await seed(repo)
        path, body = wire(calls[kind])
        async with httpx.AsyncClient(
            base_url="http://test", transport=httpx.ASGITransport(app=agent_bus.app, raise_app_exceptions=False)
        ) as cli:
            with monkeypatch.context() as m:

                async def fail(op, answer):
                    raise RuntimeError("crash before bus receipt")

                m.setattr(operation_receipts.Operation, "finish", fail)
                failed = await cli.post(path, json=body)
                assert failed.status_code == 500, failed.text
            async with repo.connection() as tx:
                for table, expected in (("events", 0), ("job_requeue_receipts", 0), ("messages", 0), ("jobs", 1)):
                    async with tx.execute(f"SELECT COUNT(*) FROM {table}") as cur:
                        assert (await cur.fetchone())[0] == expected
            first, second = await asyncio.gather(cli.post(path, json=body), cli.post(path, json=body))
            assert first.status_code == second.status_code == 200, (first.text, second.text)
            assert first.json() == second.json()
            # The first HTTP response may never arrive at the original CP. A new
            # client repeats the exact decision after the lifecycle row has moved.
            replay = await cli.post(path, json=wire(calls[kind])[1])
            assert replay.status_code == 200 and replay.json() == first.json()
            if kind == "submit":
                assert first.json()["id"]
            mutated = {**body, "body": {**body["body"], "reason": "other"}}
            assert (await cli.post(path, json=mutated)).status_code == 409
            async with repo.connection() as tx:
                for table, expected in (
                    ("events", 1),
                    ("job_requeue_receipts", 1),
                    ("messages", int(kind == "message")),
                    ("jobs", {"submit": 2, "purge": 0}.get(kind, 1)),
                ):
                    async with tx.execute(f"SELECT COUNT(*) FROM {table}") as cur:
                        assert (await cur.fetchone())[0] == expected

    asyncio.run(scenario())


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
@pytest.mark.parametrize("lost", ["before_send", "after_commit"])
def test_shipped_sender_keeps_original_and_recovers_dropped_answer(backend, monkeypatch, tmp_path, lost):
    import aiosqlite

    from hive.cp import effect_journal, operation_context
    from hive.cp.bus_client import BusCallError

    repo = backend.repo
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    monkeypatch.setitem(agent_bus.app.dependency_overrides, deps.require_orchestrator_actor, lambda: ACTOR)
    path = tmp_path / "cp.sqlite"
    requests = []

    async def request(req):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test") as cli:
            response = await cli.post(req.full_url, json=json.loads(req.data))
            assert response.status_code == 200, response.text
            return response.content

    def opener(req, timeout):
        if req.full_url.endswith("/v1/version"):
            return io.BytesIO(b'{"capabilities":{"cp_operations_apply":true}}')
        requests.append(req.full_url)
        if len(requests) == 1 and lost == "before_send":
            raise OSError("lost before request arrived")
        answer = asyncio.run(request(req))
        if len(requests) == 1:
            raise OSError("lost reply after bus commit")
        return io.BytesIO(answer)

    entry = {"job_id": "parent", "action": "test"}
    client = HttpBusClient("http://test", ACTOR, opener=opener)
    row = {"id": "parent", "status": "failed", "retry_count": 0}

    async def scenario():
        await seed(repo)
        async with aiosqlite.connect(path) as cp:
            async with operation_context.dispatch(cp, client, "loop", entry, row):
                with pytest.raises(BusCallError):
                    await asyncio.to_thread(client.reclassify, ["parent"], "cancelled", "crash fixture")
        async with aiosqlite.connect(path) as restarted:
            # The row already disappeared from the planner's failed list. Recovery
            # reads the remote receipt without re-sending the mutation.
            result = await effect_journal.reconcile_bus(restarted, client)
            assert result == {"queried": 1, "recovered": int(lost == "after_commit")}
            async with operation_context.dispatch(restarted, client, "loop", entry, {**row, "status": "cancelled"}):
                with pytest.raises(BusCallError, match="operation_request_conflict"):
                    await asyncio.to_thread(client.reclassify, ["parent"], "done", "changed action")
                replay = await asyncio.to_thread(client.reclassify, ["parent"], "cancelled", "next tick audit text")
            assert replay["ok"] == ["parent"]
        expected = ["/v1/cp/operations/apply", "/v1/cp/operations/receipts"]
        if lost == "before_send":
            expected.append("/v1/cp/operations/apply")
        assert [p.removeprefix("http://test") for p in requests] == expected
        async with repo.connection() as tx:
            async with tx.execute("SELECT COUNT(*) FROM events") as cur:
                assert (await cur.fetchone())[0] == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
def test_patch_checks_the_entire_observed_result_inside_its_transaction(backend, monkeypatch):
    repo = backend.repo
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    monkeypatch.setitem(agent_bus.app.dependency_overrides, deps.require_orchestrator_actor, lambda: ACTOR)
    entry = {"job_id": "parent", "action": "doctor_patch"}
    row = {"id": "parent", "status": "failed", "retry_count": 0, "result": {}}

    async def scenario():
        await seed(repo)
        path, payload = wire(
            lambda c: c._post("PATCH /v1/jobs/parent", {"status": "failed", "result": {"mine": True}}),
            entry=entry,
            row=row,
        )
        async with repo.connection() as tx:
            await tx.execute("UPDATE jobs SET result=? WHERE id=?", ('{"peer":true}', "parent"))
            await tx.commit()
        async with httpx.AsyncClient(base_url="http://test", transport=httpx.ASGITransport(app=agent_bus.app)) as cli:
            resp = await cli.post(path, json=payload)
            assert resp.status_code == 409 and resp.json()["detail"] == "stale_operation_subject"
            bad = await cli.post(path, json={**payload, "observed": []})
            assert bad.status_code == 422
            maintenance = {**payload, "path": "/v1/admin/hosts/test/maintenance", "body": {"reap": True}}
            assert (await cli.post(path, json=maintenance)).status_code == 403
            assert (await cli.post("/v1/cp/operations/receipts", json={"operations": [maintenance]})).status_code == 403
        async with repo.connection() as tx:
            async with tx.execute("SELECT result FROM jobs WHERE id='parent'") as cur:
                assert json.loads((await cur.fetchone())[0]) == {"peer": True}
            async with tx.execute("SELECT COUNT(*) FROM job_requeue_receipts") as cur:
                assert (await cur.fetchone())[0] == 0

    asyncio.run(scenario())
