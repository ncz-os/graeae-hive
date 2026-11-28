"""A claimed job or a completed attempt is recoverable from the same commit as its lifecycle events."""

import asyncio
import json
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

import agent_bus
from hive.bus import deps, event_relay


def test_postgres_cursor_returns_inserted_id_without_driver_lastrowid():
    from hive.persistence.postgres import PostgresHiveRepository, _PgConnection

    raw = Mock()
    raw.transaction.return_value = AsyncMock()
    raw.fetch = AsyncMock(return_value=[(31,)])
    tx = _PgConnection(raw)
    repo = PostgresHiveRepository("postgresql://unused")
    arguments = dict(ts=1.0, kind="job.claimed", payload_json="{}", agent_urn=None)
    assert asyncio.run(repo.emit_event(tx, **arguments)) == 31
    sql, *values = raw.fetch.await_args.args
    assert "RETURNING id" in sql and "$4" in sql
    assert values == [1.0, "job.claimed", "{}", None]


def test_oracle_event_uses_numeric_id_from_its_own_physical_row():
    from hive.persistence.oracle import OracleConnection, OracleHiveRepository

    inserted = AsyncMock(lastrowid="AAAABQAACAAAE8AAAA")
    lookup = AsyncMock()
    lookup.fetchone.return_value = (32,)
    raw = Mock()
    raw.cursor.side_effect = [inserted, lookup]
    repo = OracleHiveRepository("oracle://unused")
    assert asyncio.run(repo.emit_event(OracleConnection(raw), ts=1, kind="x", payload_json="{}", agent_urn=None)) == 32
    sql, values = lookup.execute.await_args.args
    assert "CHARTOROWID(:1)" in sql.upper()
    assert tuple(values) == (inserted.lastrowid,)


def test_db2_event_uses_inserted_transition_table():
    from hive.persistence.db2 import Db2HiveRepository, _Db2Connection

    raw = Mock()
    cursor = raw.cursor.return_value
    cursor.fetchone.return_value = (33,)
    repo = Db2HiveRepository("unused")
    assert asyncio.run(repo.emit_event(_Db2Connection(raw), ts=1, kind="x", payload_json="{}", agent_urn=None)) == 33
    sql, values = cursor.execute.call_args.args
    assert "FROM FINAL TABLE (INSERT INTO HIVE_EVENTS" in sql.upper()
    assert values == (1, "x", "{}", None)


def test_mysql_event_uses_driver_insert_id():
    from hive.persistence.mysql import MySqlHiveRepository, _MyConnection

    raw = AsyncMock()
    raw.cursor.return_value.lastrowid = 34
    repo = MySqlHiveRepository("mysql://unused")
    assert asyncio.run(repo.emit_event(_MyConnection(raw), ts=1, kind="x", payload_json="{}", agent_urn=None)) == 34


@pytest.mark.parametrize("backend", ["sqlite", "postgres", "mysql", "oracle", "db2"], indirect=True)
def test_publisher_uses_the_inserted_events_durable_id(backend, monkeypatch):
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    subscriber = asyncio.Queue()
    monkeypatch.setitem(deps.EVENT_QUEUE, "insert-id", subscriber)

    async def run():
        async with backend.repo.connection() as tx:
            await deps.emit_event(tx, "job.test-resume-id", {"id": "fixture"})
        async with backend.repo.connection() as tx:
            events = await backend.repo.tail_events(tx, since_id=0)
        actual = next(row["id"] for row in events if row["kind"] == "job.test-resume-id")
        assert subscriber.get_nowait()["id"] == actual

    asyncio.run(run())


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
@pytest.mark.parametrize("operation", ["next", "claim", "retry"])
def test_event_failure_rolls_back_job_transition(backend, operation, monkeypatch):
    repo = backend.repo
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    monkeypatch.setenv("HIVE_GPU_POOL_MODE", "off")
    monkeypatch.setenv("HIVE_CP_MODE_PLACER", "off")

    async def run():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app, raise_app_exceptions=False), base_url="http://test"
        ) as client:

            async def register(kind):
                response = await client.post(
                    "/v1/agents/register",
                    json={"kind": kind, "runtime": kind, "host": f"event-test-{kind}", "capabilities": ["code"]},
                )
                assert response.status_code == 200, response.text
                return response.json()["urn"]

            submitter = await register("opencode")
            worker = await register("zeroclaw")
            response = await client.post(
                "/v1/jobs",
                json={
                    "submitter_urn": submitter,
                    "kind": "loop",
                    "description": "event test",
                    "eligible_kinds": ["zeroclaw"],
                    "max_retries": 2,
                },
            )
            assert response.status_code in (200, 201), response.text
            job = response.json()["id"]
            target = f"/v1/jobs/{job}/claim"
            if operation == "retry":
                response = await client.post(target, params={"by": worker})
                assert response.status_code == 200, response.text
            event = "job.failed" if operation == "retry" else "job.claimed"
            async with repo.connection() as tx:
                if backend.name == "postgres":
                    await tx.execute(
                        "CREATE FUNCTION reject_event() RETURNS trigger LANGUAGE plpgsql AS "
                        "$$ BEGIN RAISE EXCEPTION 'event insertion failed'; END; $$"
                    )
                    await tx.execute(
                        f"CREATE TRIGGER fail_event BEFORE INSERT ON events FOR EACH ROW WHEN (NEW.kind='{event}') "
                        "EXECUTE FUNCTION reject_event()"
                    )
                else:
                    await tx.execute(
                        f"CREATE TRIGGER fail_event BEFORE INSERT ON events WHEN NEW.kind='{event}' "
                        "BEGIN SELECT RAISE(ABORT, 'event insertion failed'); END"
                    )
                await tx.commit()
                async with tx.execute("SELECT COALESCE(MAX(id),0) FROM events") as cursor:
                    since = (await cursor.fetchone())[0]
            notifications = asyncio.Queue()
            monkeypatch.setitem(deps.EVENT_QUEUE, "transaction-probe", notifications)

            async def act():
                if operation == "next":
                    return await client.post("/v1/jobs/next", params={"agent_urn": worker})
                if operation == "claim":
                    return await client.post(target, params={"by": worker})
                return await client.patch(
                    f"/v1/jobs/{job}",
                    json={
                        "status": "failed",
                        "claimed_by": worker,
                        "result": {"failure_reason": "timeout"},
                    },
                )

            async def snapshot():
                async with repo.connection() as tx:
                    async with tx.execute("SELECT status, retry_count FROM jobs WHERE id=?", (job,)) as cursor:
                        state = tuple(await cursor.fetchone())
                    async with tx.execute(
                        "SELECT id,kind,payload FROM events WHERE id>? ORDER BY id", (since,)
                    ) as cursor:
                        events = [tuple(row) for row in await cursor.fetchall()]
                return state, events

            response = await act()
            assert response.status_code == 500, response.text
            before = ("claimed", 0) if operation == "retry" else ("queued", 0)
            assert await snapshot() == (before, [])
            assert notifications.empty()

            async with repo.connection() as tx:
                await tx.execute(
                    "DROP TRIGGER fail_event ON events" if backend.name == "postgres" else "DROP TRIGGER fail_event"
                )
                await tx.commit()
            response = await act()
            assert response.status_code == 200, response.text
            state, events = await snapshot()
            assert state == (("queued", 1) if operation == "retry" else ("claimed", 0))
            assert [row[1] for row in events] == (
                ["job.retry", "job.failed"] if operation == "retry" else ["job.claimed"]
            )
            assert all(json.loads(row[2])["id"] == job for row in events)
            assert [notifications.get_nowait()["id"] for _ in events] == [row[0] for row in events]
            assert notifications.empty()

    asyncio.run(run())


@pytest.mark.parametrize("backend", ["sqlite"], indirect=True)
def test_relay_between_commit_and_inline_notification_delivers_once(backend, monkeypatch):
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    monkeypatch.setattr(event_relay, "_delivered_max", 1)
    event_relay.reset()

    async def run():
        await event_relay.prime()
        subscriber = asyncio.Queue()
        monkeypatch.setitem(deps.EVENT_QUEUE, "relay-race", subscriber)
        async with backend.repo.connection() as tx:
            commit = tx.commit

            async def commit_and_poll():
                await commit()
                # The relay can deliver and prune our id before the inline publisher resumes.
                await tx.execute("INSERT INTO events (ts,kind,payload) VALUES (1,'foreign','{}')")
                await commit()
                assert await event_relay.relay_once() == 2

            monkeypatch.setattr(tx, "commit", commit_and_poll)
            await deps.emit_event(tx, "job.claimed", {"id": "job"})
        assert subscriber.get_nowait()["kind"] == "job.claimed"
        assert subscriber.get_nowait()["kind"] == "foreign"
        assert subscriber.empty()

    try:
        asyncio.run(run())
    finally:
        event_relay.reset()


@pytest.mark.parametrize("backend", ["sqlite"], indirect=True)
def test_relay_owns_notification_when_an_adapter_omits_the_row_id(backend, monkeypatch):
    repo = backend.repo
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    insert = repo.emit_event

    async def insert_without_id(*args, **kwargs):
        await insert(*args, **kwargs)

    monkeypatch.setattr(repo, "emit_event", insert_without_id)
    event_relay.reset()

    async def run():
        await event_relay.prime()
        subscriber = asyncio.Queue()
        monkeypatch.setitem(deps.EVENT_QUEUE, "relay-only", subscriber)
        async with repo.connection() as tx:
            await deps.emit_event(tx, "job.claimed", {"id": "test"})
        assert subscriber.empty()
        assert await event_relay.relay_once() == 1
        assert subscriber.get_nowait()["id"] > 0
        assert subscriber.empty()

    try:
        asyncio.run(run())
    finally:
        event_relay.reset()
