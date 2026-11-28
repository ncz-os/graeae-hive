"""Durable v2 cursor and bus routes on a synthetic PostgreSQL schema only."""

import asyncio
import json
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from fastapi import FastAPI

from hive.bus import deps
from hive.bus.domain import event_publication as stream
from hive.bus.routers import events_v2

MIGRATION = (Path(__file__).resolve().parents[2] / "migrations/2026-11-27-postgres-event-stream-v2.sql").read_text()


async def migrate(repo, *, capture=True):
    # Execute the exact administrator-supplied optional PostgreSQL migration.
    async with repo.connection() as tx:
        if capture:
            await tx._conn.execute("SET hive.pg_event_stream_v2 = '1'")
        else:
            await tx._conn.execute("RESET hive.pg_event_stream_v2")
        await tx._conn.execute(MIGRATION)


async def raw(tx, name):
    await tx.execute("INSERT INTO events (ts,kind,payload) VALUES (?,?,?)", (1.0, name, json.dumps({"name": name})))


class Connected:
    headers = {}

    async def is_disconnected(self):
        return False


def test_default_off_does_not_open_database(monkeypatch):
    monkeypatch.delenv("HIVE_PG_EVENT_STREAM_V2", raising=False)

    class Disabled:
        def connection(self):
            pytest.fail("opened disabled event store")

    monkeypatch.setattr(deps, "hive_repo", Disabled)
    app = FastAPI()
    app.include_router(events_v2.router)

    async def run():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://fixture") as client:
            for path in ("/v2/events", "/v2/events/log"):
                assert (await client.get(path)).status_code == 404

    asyncio.run(run())


@pytest.mark.parametrize("installed", [False, True])
def test_reaper_checks_for_existing_capture_during_api_rollback(monkeypatch, installed):
    from hive.bus.app import _step_events

    monkeypatch.delenv("HIVE_PG_EVENT_STREAM_V2", raising=False)
    repo = MagicMock(spec=stream.PostgresHiveRepository)
    db = MagicMock()
    db.commit = AsyncMock()
    db.execute.return_value.__aenter__.return_value.fetchone = AsyncMock(return_value=(installed,))
    publish = AsyncMock()
    monkeypatch.setattr(stream, "publish_batch", publish)
    asyncio.run(_step_events(db, repo))
    db.execute.assert_called_once_with("SELECT to_regclass('hive_event_stream_v2') IS NOT NULL")
    if installed:
        publish.assert_awaited_once_with(db, cutoff=repo.purge_events_before.await_args.kwargs["cutoff"])
    else:
        publish.assert_not_awaited()


@pytest.mark.parametrize("backend", ["postgres"], indirect=True)
def test_default_migration_is_inert_and_activated_journal_is_maintained_on_rollback(backend, monkeypatch):
    from hive.bus.app import _step_events

    repo = backend.repo
    monkeypatch.delenv("HIVE_PG_EVENT_STREAM_V2", raising=False)

    async def run():
        await migrate(repo, capture=False)
        await migrate(repo, capture=False)
        async with repo.connection() as tx:
            await raw(tx, "expired-before-opt-in")
            await tx.execute("DELETE FROM events")
            await raw(tx, "retained-at-opt-in")
            await tx.commit()
            async with tx.execute("SELECT count(*) FROM hive_event_journal_v2") as cur:
                assert (await cur.fetchone())[0] == 0
            async with tx.execute("SELECT count(*) FROM pg_trigger WHERE tgrelid='events'::regclass "
                                  "AND tgname IN ('hive_capture_event_v2','hive_capture_retained_event_v2')") as cur:
                assert (await cur.fetchone())[0] == 0

        await migrate(repo)
        page = await stream.page(repo, None, 5)
        assert [event["kind"] for event in page["events"]] == ["retained-at-opt-in"]
        await migrate(repo)
        await migrate(repo, capture=False)
        async with repo.connection() as tx:
            await tx.execute("UPDATE hive_event_journal_v2 SET published_at=1")
            await raw(tx, "committed-during-api-rollback")
            await _step_events(tx, repo)
        page = await stream.page(repo, page["cursor"], 5)
        assert [event["kind"] for event in page["events"]] == ["committed-during-api-rollback"]
        assert page["earliest_cursor"].endswith(".1")

    asyncio.run(run())


@pytest.mark.parametrize("backend", ["postgres"], indirect=True)
def test_reverse_commit_ordinary_inline_rollback_and_resume(backend, monkeypatch):
    repo = backend.repo
    monkeypatch.setenv("HIVE_PG_EVENT_STREAM_V2", "1")
    monkeypatch.setattr(deps, "hive_repo", lambda: repo)
    app = FastAPI()
    app.include_router(events_v2.router)

    async def run():
        await migrate(repo)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://fixture") as client:
            before = (await client.get("/v2/events/log")).json()
            after = before["cursor"]
            assert not before["events"]
            assert (await client.get("/v2/events/log", params={"after": "2"})).status_code == 400
            response = await events_v2.events_v2(Connected(), after=after)
            iterator = response.body_iterator
            try:
                async with repo.connection() as slow, repo.connection() as fast:
                    await raw(slow, "slow")
                    # Ordinary emit_event performs inline v1 fanout after commit.
                    await deps.emit_event(fast, "fast", {"name": "fast"})
                    first = await asyncio.wait_for(anext(iterator), 3)
                    item = json.loads(first["data"])
                    assert item["kind"] == "fast" and item["event_id"] == 2 and first["id"].endswith(".1")
                    await slow.commit()
                    # Simulate a publisher crash after assigning a number, before commit.
                    async with repo.connection() as publisher:
                        await stream.publish_batch(publisher)
                        await publisher.rollback()
                    # A source writer remains independent of an outstanding publisher lock.
                    async with repo.connection() as publisher:
                        await publisher.execute(
                            "SELECT singleton FROM hive_event_stream_v2 WHERE singleton=1 FOR UPDATE"
                        )
                        async with repo.connection() as other:
                            await asyncio.wait_for(raw(other, "independent"), 2)
                            await other.commit()
                        await publisher.rollback()
                    second = await asyncio.wait_for(anext(iterator), 3)
                    assert json.loads(second["data"])["event_id"] == 1 and second["id"].endswith(".2")
                    # Last-Event-ID uses the same cursor as an explicit JSON log read.
                    resumed = Connected()
                    resumed.headers = {"last-event-id": first["id"]}
                    resume_stream = (await events_v2.events_v2(resumed)).body_iterator
                    try:
                        assert await asyncio.wait_for(anext(resume_stream), 2) == second
                    finally:
                        await resume_stream.aclose()
                    page = (await client.get("/v2/events/log", params={"after": first["id"], "limit": 1})).json()
                    assert [r["event_id"] for r in page["events"]] == [1]
                    assert page["cursor"] == second["id"] and page["more"]
                    last = (await client.get("/v2/events/log", params={"after": page["cursor"]})).json()
                    assert [r["kind"] for r in last["events"]] == ["independent"] and not last["more"]
            finally:
                await iterator.aclose()
        assert not deps.EVENT_QUEUE

    asyncio.run(run())


@pytest.mark.parametrize("backend", ["postgres"], indirect=True)
def test_backfill_retention_rollbacks_and_two_publishers(backend, monkeypatch):
    repo = backend.repo
    monkeypatch.setenv("HIVE_PG_EVENT_STREAM_V2", "1")
    monkeypatch.setattr(deps, "hive_repo", lambda: repo)

    async def run():
        async with repo.connection() as tx:
            await raw(tx, "retained")
            await tx.commit()
        await migrate(repo)
        async with repo.connection() as tx:
            await raw(tx, "rolled-back")
            await tx.rollback()
            for n in range(stream.BATCH + 6):
                await raw(tx, f"batch-{n}")
            await tx.commit()
            # Journal payload survives legacy retention before publication.
            await tx.execute("DELETE FROM events")
            await tx.commit()

        async def promote():
            async with repo.connection() as tx:
                await stream.publish_batch(tx)
                await tx.commit()

        await asyncio.gather(promote(), promote())
        cursor = None
        all_rows = []
        while True:
            page = await stream.page(repo, cursor, 53)
            all_rows.extend(page["events"])
            cursor = page["cursor"]
            if not page["more"]:
                break
        assert len(all_rows) == stream.BATCH + 7
        assert all_rows[0]["kind"] == "retained"
        assert len({r["event_id"] for r in all_rows}) == len(all_rows)
        assert [int(r["cursor"].split(".")[-1]) for r in all_rows] == list(range(1, len(all_rows) + 1))
        await migrate(repo)
        assert not (await stream.page(repo, cursor, 1))["events"]
        async with repo.connection() as tx:
            await tx.execute("UPDATE hive_event_journal_v2 SET published_at=1 WHERE seq<=4")
            await tx.commit()
        async with repo.connection() as tx:
            await stream.publish_batch(tx, cutoff=2)
            await tx.commit()
        with pytest.raises(stream.StreamError) as expired:
            await stream.page(repo, all_rows[0]["cursor"], 1)
        assert expired.value.status == 410 and expired.value.earliest.endswith(".4")
        assert (await stream.page(repo, None, 1))["events"] == all_rows[4:5]
        with pytest.raises(stream.StreamError) as generation:
            await stream.page(repo, "v2.00000000-0000-4000-8000-000000000000.0", 1)
        assert generation.value.status == 409
        with pytest.raises(stream.StreamError) as future:
            await stream.page(repo, cursor.rsplit(".", 1)[0] + ".900000", 1)
        assert future.value.status == 409

    asyncio.run(run())


@pytest.mark.parametrize("backend", ["postgres"], indirect=True)
def test_bounded_backfill_preserves_rows_deleted_before_scan(backend):
    repo = backend.repo

    async def run():
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO events (ts,kind,payload) SELECT 1,'history','{}' FROM generate_series(1,?)",
                (stream.BATCH + 10,),
            )
            await tx.commit()
        await migrate(repo)
        with pytest.raises(stream.StreamError, match="backfill is in progress") as waiting:
            await stream.page(repo, None, 2)
        assert waiting.value.status == 503
        async with repo.connection() as tx:
            async with tx.execute("SELECT backfill_after,ready FROM hive_event_stream_v2") as cur:
                assert await cur.fetchone() == (stream.BATCH, False)
            # A legacy raw writer can set another search_path. The capture
            # trigger still targets the source table's schema.
            async with tx.execute("SELECT current_schema()") as cur:
                (schema,) = await cur.fetchone()
            assert schema.startswith("contract_") and schema.isidentifier()
            await tx.execute("SET LOCAL search_path TO pg_catalog")
            await tx.execute(f"INSERT INTO \"{schema}\".events (ts,kind,payload) VALUES (1,'new','{{}}')")
            await tx.execute(f'DELETE FROM "{schema}".events WHERE id>{stream.BATCH}')
            await tx.commit()
        events = []
        cursor = None
        while True:
            page = await stream.page(repo, cursor, 1000)
            events.extend(page["events"])
            cursor = page["cursor"]
            if not page["more"]:
                break
        assert len(events) == stream.BATCH + 11
        assert [e["kind"] for e in events].count("new") == 1

    asyncio.run(run())


@pytest.mark.parametrize("backend", ["postgres"], indirect=True)
def test_http_eventsource_reconnect_uses_publication_cursor(backend, monkeypatch):
    import socket

    import uvicorn

    from hive.bus.app import app

    repo = backend.repo
    monkeypatch.setenv("HIVE_PG_EVENT_STREAM_V2", "1")
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)

    async def run():
        await migrate(repo)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            sock.listen()
            server = uvicorn.Server(uvicorn.Config(app, lifespan="off", log_level="error", access_log=False))
            serving = asyncio.create_task(server.serve(sockets=[sock]))
            try:
                async with asyncio.timeout(10):
                    while not server.started:
                        await asyncio.sleep(0.01)
                    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{sock.getsockname()[1]}") as client:
                        initial = (await client.get("/v2/events/log")).json()["cursor"]
                        async with repo.connection() as slow, repo.connection() as fast:
                            await raw(slow, "late")
                            await deps.emit_event(fast, "ordinary-inline", {"fixture": True})
                            async with client.stream("GET", "/v2/events", params={"after": initial}) as response:
                                response.raise_for_status()
                                lines = response.aiter_lines()
                                first = (await anext(lines)).removeprefix("id: ")
                                payload = json.loads((await anext(lines)).removeprefix("data: "))
                                assert payload["kind"] == "ordinary-inline" and payload["cursor"] == first
                            await slow.commit()
                        async with client.stream("GET", "/v2/events", headers={"Last-Event-ID": first}) as response:
                            response.raise_for_status()
                            lines = response.aiter_lines()
                            second = (await anext(lines)).removeprefix("id: ")
                            item = json.loads((await anext(lines)).removeprefix("data: "))
                            assert item["kind"] == "late" and item["cursor"] == second
                        assert not (await client.get("/v2/events/log", params={"after": second})).json()["events"]
            finally:
                server.should_exit = True
                await asyncio.wait_for(serving, 10)
        assert not deps.EVENT_QUEUE

    asyncio.run(run())


@pytest.mark.parametrize("backend", ["postgres"], indirect=True)
def test_existing_reaper_uses_one_connection_even_with_pool_of_one(backend, monkeypatch):
    from hive.bus.app import _step_events

    repo = backend.repo
    monkeypatch.setenv("HIVE_PG_EVENT_STREAM_V2", "1")
    monkeypatch.setenv("HIVE_PG_POOL_MAX", "1")

    async def run():
        await migrate(repo)
        async with repo.connection() as tx:
            await raw(tx, "pending-at-purge")
            await tx.commit()
            await asyncio.wait_for(_step_events(tx, repo), 3)
        assert (await stream.page(repo, None, 5))["events"][0]["kind"] == "pending-at-purge"

    asyncio.run(run())


@pytest.mark.parametrize("backend", ["postgres"], indirect=True)
def test_malformed_legacy_payload_does_not_poison_following_page(backend, monkeypatch):
    repo = backend.repo
    monkeypatch.setenv("HIVE_PG_EVENT_STREAM_V2", "1")
    monkeypatch.setattr(deps, "hive_repo", lambda: repo)
    app = FastAPI()
    app.include_router(events_v2.router)

    async def run():
        await migrate(repo)
        async with repo.connection() as tx:
            for payload in ("corrupt{", "1e9999", '"\\ud800"'):
                await tx.execute("INSERT INTO events (ts,kind,payload) VALUES (1,'old',?)", (payload,))
            await raw(tx, "after")
            await tx.commit()
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://fixture") as client:
            response = await client.get("/v2/events/log")
            response.raise_for_status()
            events = response.json()["events"]
            assert [(e["payload_encoding"], e["payload"]) for e in events[:2]] == [
                ("text", "corrupt{"),
                ("text", "1e9999"),
            ]
            assert events[2]["payload"] == "\ud800" and events[3]["kind"] == "after"

    asyncio.run(run())


def test_disconnect_before_stream_body_releases_subscriber(monkeypatch):
    monkeypatch.setattr(events_v2, "repository", lambda: object())

    async def page(*_args):
        return {"events": [], "more": False, "cursor": "fixture"}

    monkeypatch.setattr(events_v2, "http_page", page)

    async def run():
        before = set(deps.EVENT_QUEUE)
        response = await events_v2.events_v2(Connected())

        async def receive():
            await asyncio.Future()

        async def send(_):
            raise OSError("fixture disconnected before headers")

        with pytest.raises(OSError):
            await response({"type": "http", "method": "GET"}, receive, send)
        assert set(deps.EVENT_QUEUE) == before

    asyncio.run(run())
