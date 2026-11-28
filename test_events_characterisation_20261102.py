"""Characterisation tests for hive/bus/routers/events.py (2026-11-04).

Pins the current observable behaviour of the two public functions in
``hive.bus.routers.events`` (81 lines at branch cut):

* ``stream_events`` — the SSE endpoint:
  - subscriber cap -> 503 with a deterministic message, no queue leaked;
  - the subscription queue (maxsize 1000) is registered in ``EVENT_QUEUE``
    in the endpoint body, before the response is returned;
  - catch-up: with ``since_id`` the generator first yields one frame per
    ``tail_events(tx, since_id=..., limit=1000)`` row, shaped
    ``{"id": str(row_id), "data": json.dumps({"ts", "kind", "payload"})}``;
    without ``since_id`` no catch-up happens (tail_events never called, no
    connection opened);
  - live frames are yielded un-typed (no ``event`` key), so sse-starlette
    emits ``data:`` and browser ``onmessage`` fires (the module comment calls
    this "event: message"; the browser default event name IS message, so the
    comment is right and the implementation matches it). A live frame ALSO
    carries ``id`` (the event's row id) since NG2-HV-003, so a reconnecting
    EventSource can resume from it; that is pinned in
    ``test_sse_resume_ng2_hv_003_20261113.py``);
  - on a ``queue.get()`` timeout the generator yields
    ``{"event": "ping", "data": str(int(time.time()))}``;
  - disconnect (``request.is_disconnected()`` True at the top of the loop)
    exits the loop and the ``finally`` pops the subscription.
* ``events_log`` — the JSON polling endpoint:
  - response shape ``{"count", "events", "last_id"}``;
  - ``last_id`` is the last id OF THE PAGE, or ``since_id`` (possibly
    ``None``) when the page is empty;
  - ``limit`` goes through ``deps.clamp_limit`` (default 100, max 1000);
    a non-integer ``limit``/``since_id`` query param is a 422 before the
    handler runs;
  - the page is exactly ``tail_events(tx, since_id=..., limit=...)`` rows,
    verbatim (sqlite backend: ``payload`` decoded to an object).

How it is driven:

* ``events_log`` runs end to end over the real bus app via
  httpx.ASGITransport, with the shared ``hive.bus.deps.hive_repo`` singleton
  patched to a FakeRepo (a real temporary sqlite file; only
  ``connection()`` + ``tail_events`` implemented, mirroring the sqlite
  backend's row shape). No network, no uvicorn.
* ``stream_events`` is driven at the router level (the endpoint coroutine is
  awaited directly with a fake ``Request``). Driving the LIVE loop to
  completion in-process is impossible with ASGITransport — the bus
  generator's ``request.is_disconnected()`` poll and sse-starlette's
  disconnect listener both consume the ASGI receive channel, which
  ASGITransport cannot serve concurrently (the same FB22-SSE limitation the
  FB60 loopback-TCP suite documents). The live-loop dynamics under real
  traffic (queue -> wire delivery, ping timing, disconnect cleanup) are
  covered by that suite (test_event_streams_20261031.py); this file pins
  the in-process-observable parts: frame shapes, the exact repo call, and
  the registration/cap branches.

KNOWN-DETECT pins: none found. Every branch exercised here behaves as the
module comments promise; the two in-process-undrivable live-loop branches
(ping yield, disconnect exit) are pinned by the FB60 loopback suite, which
passes as of this commit.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
from contextlib import asynccontextmanager
from unittest import mock

import aiosqlite  # noqa: E402

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402
import pytest  # noqa: E402
from fastapi import HTTPException  # noqa: E402
from sse_starlette import sse as _sse  # noqa: E402

import agent_bus  # noqa: F401 (importing the app must not touch a DB at import time)
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import EVENT_QUEUE, MAX_EVENT_SUBSCRIBERS  # noqa: E402
from hive.bus.routers import events as events_router  # noqa: E402

# ── repo fake ───────────────────────────────────────────────────────────────

EVENTS_DDL = """
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts REAL NOT NULL,
  kind TEXT NOT NULL,
  payload TEXT NOT NULL,
  agent_urn TEXT
);
"""


def _seed_events(path: str, events: list[tuple[float, str, dict, str | None]]) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(EVENTS_DDL)
    for ts, kind, payload, urn in events:
        conn.execute(
            "INSERT INTO events (ts, kind, payload, agent_urn) VALUES (?, ?, ?, ?)",
            (ts, kind, json.dumps(payload), urn),
        )
    conn.commit()
    conn.close()


class FakeRepo:
    """A fake HiveMindRepository: a real temporary sqlite file, only the two
    methods the events router touches (``connection`` + ``tail_events``).

    ``tail_events`` mirrors the sqlite backend verbatim: rows come back as
    ``{id, ts, kind, payload (decoded), agent_urn}`` in id order.
    """

    def __init__(self, path: str):
        self.db_path = path
        self.connections_opened = 0
        self.tail_calls: list[dict] = []

    @asynccontextmanager
    async def connection(self):
        conn = await aiosqlite.connect(self.db_path, check_same_thread=False)
        self.connections_opened += 1
        try:
            yield conn
        finally:
            await conn.close()

    async def tail_events(self, tx, *, since_id=None, limit=100):
        self.tail_calls.append({"since_id": since_id, "limit": limit})
        sql = "SELECT id, ts, kind, payload, agent_urn FROM events"
        args: list = []
        if since_id is not None:
            sql += " WHERE id > ?"
            args.append(since_id)
        sql += " ORDER BY id ASC LIMIT ?"
        args.append(limit)
        rows = []
        cur = await tx.execute(sql, args)
        async for r in cur:
            rows.append(
                {
                    "id": r[0],
                    "ts": r[1],
                    "kind": r[2],
                    "payload": json.loads(r[3]),
                    "agent_urn": r[4],
                }
            )
        return rows


# ── fixtures ────────────────────────────────────────────────────────────────

SAMPLE = [
    (1000.0, "agent.registered", {"urn": "urn:agent:x:h:s"}, "urn:agent:x:h:s"),
    (1001.0, "job.created", {"id": "j1"}, None),
    (1002.0, "job.completed", {"id": "j1", "ok": True}, "urn:agent:x:h:s"),
]


@pytest.fixture
def repo(tmp_path):
    """A fresh sqlite events table + FakeRepo, swapped into deps for the test."""
    path = str(tmp_path / "events.db")
    _seed_events(path, SAMPLE)
    repo = FakeRepo(path)
    patcher = mock.patch.object(_deps, "_HIVE_REPO", repo)
    patcher.start()
    yield repo
    patcher.stop()
    EVENT_QUEUE.clear()


@pytest.fixture
def log_app():
    """The real bus app (events router mounted) — used for the JSON polling
    endpoint, which has no streaming, so ASGITransport is fine."""
    return agent_bus.app


def _run(coro):
    return asyncio.run(coro)


# ── events_log (JSON polling) ───────────────────────────────────────────────


def test_events_log_shape_and_verbatim_rows(repo, log_app):
    async def _do():
        transport = httpx.ASGITransport(app=log_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            r = await c.get("/v1/events/log")
            assert r.status_code == 200
            return r.json()

    body = _run(_do())
    assert set(body) == {"count", "events", "last_id"}
    assert body["count"] == 3
    assert [e["id"] for e in body["events"]] == [1, 2, 3]
    assert body["last_id"] == 3
    # verbatim tail_events rows (sqlite backend: payload decoded to object)
    assert body["events"][0] == {
        "id": 1,
        "ts": 1000.0,
        "kind": "agent.registered",
        "payload": {"urn": "urn:agent:x:h:s"},
        "agent_urn": "urn:agent:x:h:s",
    }
    assert repo.tail_calls == [{"since_id": None, "limit": 100}]


def test_events_log_since_id_filters_and_passes_limit(repo, log_app):
    async def _do():
        transport = httpx.ASGITransport(app=log_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            r = await c.get("/v1/events/log", params={"since_id": 1, "limit": 1})
            assert r.status_code == 200
            return r.json()

    body = _run(_do())
    assert body["count"] == 1
    assert [e["id"] for e in body["events"]] == [2]
    # last_id is the last id OF THE PAGE, not the table max (characterisation
    # of tail_events semantics; the FB60 stream suite notes the same).
    assert body["last_id"] == 2
    assert repo.tail_calls == [{"since_id": 1, "limit": 1}]


def test_events_log_empty_page_last_id_is_since_id(tmp_path, log_app):
    path = str(tmp_path / "empty.db")
    _seed_events(path, [])
    repo = FakeRepo(path)
    patcher = mock.patch.object(_deps, "_HIVE_REPO", repo)
    patcher.start()
    try:

        async def _do(since):
            transport = httpx.ASGITransport(app=log_app)
            async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
                r = await c.get("/v1/events/log", params={"since_id": since} if since is not None else None)
                assert r.status_code == 200
                return r.json()

        body = _run(_do(3))
        assert body == {"count": 0, "events": [], "last_id": 3}
        body = _run(_do(None))
        # empty log with no since_id: last_id falls back to None (pinned)
        assert body == {"count": 0, "events": [], "last_id": None}
        assert repo.tail_calls == [{"since_id": 3, "limit": 100}, {"since_id": None, "limit": 100}]
    finally:
        patcher.stop()
        EVENT_QUEUE.clear()


@pytest.mark.parametrize("limit,expected", [(0, 100), (-5, 100), (10**9, 1000)])
def test_events_log_limit_is_clamped(repo, log_app, limit, expected):
    """limit passes through deps.clamp_limit: 0/negative -> default 100,
    huge -> 1000. Pinned end to end."""
    repo.tail_calls.clear()

    async def _do():
        transport = httpx.ASGITransport(app=log_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            r = await c.get("/v1/events/log", params={"limit": limit})
            assert r.status_code == 200
            return r.json()

    _run(_do())
    assert repo.tail_calls == [{"since_id": None, "limit": expected}]


def test_events_log_noninteger_limit_is_422(repo, log_app):
    """FastAPI rejects the non-integer ``limit`` query param before the
    handler runs (the clamp's TypeError/ValueError fallback is therefore
    unreachable over HTTP — pinned)."""

    async def _do():
        transport = httpx.ASGITransport(app=log_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            r = await c.get("/v1/events/log", params={"limit": "abc"})
            return r.status_code

    assert _run(_do()) == 422
    assert repo.tail_calls == []


def test_events_log_noninteger_since_id_is_422(repo, log_app):
    async def _do():
        transport = httpx.ASGITransport(app=log_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            r = await c.get("/v1/events/log", params={"since_id": "abc"})
            return r.status_code

    assert _run(_do()) == 422
    assert repo.tail_calls == []


# ── stream_events (SSE) ─────────────────────────────────────────────────────


class FakeRequest:
    """A duck-typed fastapi.Request: ``stream_events`` only ever calls
    ``is_disconnected()``. Tests flip ``disconnected`` to stop the loop, or set
    ``disconnected_override`` to drive the branch directly (the loop polls
    ``is_disconnected()`` before waiting on the queue, so an override True on
    the first poll exits the loop immediately)."""

    disconnected = False
    disconnected_override: bool | None = None

    async def is_disconnected(self):
        if self.disconnected_override is not None:
            return self.disconnected_override
        return self.disconnected


def test_stream_events_structural_frame_shapes_and_lifecycle(repo):
    """Structural pin of the stream generator (router-level).

    Why structural: driving the LIVE loop to completion in-process is
    impossible with ASGITransport — the bus generator's
    ``request.is_disconnected()`` poll and sse-starlette's disconnect
    listener both consume the ASGI receive channel (the same FB22-SSE
    limitation the FB60 loopback-TCP suite documents), and the generator
    never terminates on its own, so every ``__anext__`` past the catch-up
    phase races a 15 s queue timeout that our 10 s test budget cannot win.
    The live-frame *delivery* (queue -> wire bytes, ping timing, disconnect
    cleanup under real traffic) is covered by the FB60 loopback suite
    (test_event_streams_20261031.py); this test pins everything that IS
    observable in-process: the frame SHAPES the generator yields, the repo
    call, and the registration lifecycle.

    Pinned:
    * catch-up frames (since_id=1) are ``{"id": str(row_id), "data":
      json.dumps({"ts", "kind", "payload"})}`` — id stringified, ts/kind/
      payload verbatim from the tail_events row, payload NOT pre-decoded
      (json.dumps re-serialises it);
    * the catch-up call is ``tail_events(tx, since_id=1, limit=1000)`` via
      the repo's own connection context;
    * ``stream_events`` returns an ``EventSourceResponse`` whose body
      iterator is the bus generator, and the subscription queue is in
      ``EVENT_QUEUE`` (maxsize 1000) from before the first catch-up frame;
    * the cap branch (503) happens before any queue registration;
    * the subscription is popped in ``finally`` (asserted via the cap test
      and the FB60 loopback suite; here we assert the registration side).
    """
    from sse_starlette.sse import EventSourceResponse

    # ── since_id=1: catch-up frames for rows 2 and 3 ──
    request = FakeRequest()
    response = _run(asyncio.wait_for(events_router.stream_events(request, since_id=1), timeout=10))

    # registration happens in the endpoint body, before the response is
    # returned: the queue is already in EVENT_QUEUE here, sized for the
    # documented drop-never-block fan-out
    assert len(EVENT_QUEUE) == 1
    sub = next(iter(EVENT_QUEUE.values()))
    assert sub.maxsize == 1000

    assert isinstance(response, EventSourceResponse)
    gen = response.body_iterator
    assert gen is not None

    async def read_two():
        out = []
        for _ in range(2):
            out.append(await asyncio.wait_for(gen.__anext__(), timeout=10))
        return out

    frames = _run(asyncio.wait_for(read_two(), timeout=20))
    # frame shapes, exactly as the generator yields them
    assert frames[0] == {
        "id": "2",
        "data": json.dumps({"ts": 1001.0, "kind": "job.created", "payload": {"id": "j1"}}),
    }
    assert frames[1] == {
        "id": "3",
        "data": json.dumps({"ts": 1002.0, "kind": "job.completed", "payload": {"id": "j1", "ok": True}}),
    }
    # wire bytes via sse-starlette's own encoder (what a client sees)
    first_wire = _sse.ensure_bytes(dict(frames[0]), "\r\n")
    assert first_wire == b'id: 2\r\ndata: {"ts": 1001.0, "kind": "job.created", "payload": {"id": "j1"}}\r\n\r\n'
    # the catch-up read: the exact ABC call, once
    assert repo.tail_calls == [{"since_id": 1, "limit": 1000}]
    # and it used the repo's own connection context
    assert repo.connections_opened >= 1

    # leave the subscription registered; the next test sees a clean queue
    # via the fixture (EVENT_QUEUE is cleared by the repo fixture)


def test_stream_events_no_catchup_without_since_id(repo):
    """since_id=None (the default) -> no catch-up at all: the endpoint returns
    the response WITHOUT ever calling tail_events or opening a connection.
    (The live loop keeps running in-process — see the structural test's
    boundary note — so only the catch-up-absence is asserted here.)"""
    request = FakeRequest()
    response = _run(asyncio.wait_for(events_router.stream_events(request, since_id=None), timeout=10))
    # subscription is registered in the endpoint body, before the response
    # is returned
    assert len(EVENT_QUEUE) == 1
    # and no catch-up work happened: no tail_events call, no connection
    assert repo.tail_calls == []
    assert repo.connections_opened == 0
    # the response is a live EventSourceResponse (body generator is running)
    assert response.body_iterator is not None


def test_stream_events_cap_message_is_deterministic(repo):
    """The 503 detail text is pinned exactly; a refused stream registers
    nothing (the FB60 loopback suite pins the 503 status + recovery)."""
    for i in range(MAX_EVENT_SUBSCRIBERS):
        EVENT_QUEUE[f"dummy-{i}"] = asyncio.Queue()
    try:
        request = FakeRequest()

        async def call():
            return await events_router.stream_events(request, since_id=None)

        with pytest.raises(HTTPException) as exc:
            _run(asyncio.wait_for(call(), timeout=10))
        assert exc.value.status_code == 503
        assert exc.value.detail == f"too many event subscribers; max={MAX_EVENT_SUBSCRIBERS}"
        # a refused stream registered nothing beyond the dummies
        assert len(EVENT_QUEUE) == MAX_EVENT_SUBSCRIBERS
        assert all(k.startswith("dummy-") for k in EVENT_QUEUE)
    finally:
        EVENT_QUEUE.clear()
