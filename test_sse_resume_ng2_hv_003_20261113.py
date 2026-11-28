"""NG2-HV-003: a reconnecting SSE stream must resume from the last LIVE frame.

Before this change ``/v1/events`` only ever put an ``id:`` on CATCH-UP frames.
Live frames were ``data: {"kind","ts","payload"}`` with no id, and the route
read no ``Last-Event-ID`` header, so a browser ``EventSource`` reconnect (the
dashboard opened ``new EventSource(BUS+'/v1/events')``) sent the id of the last
frame it saw, the server dropped it, and every event published while the
connection was down was lost until the 15 s safety poll.

The tests here drive the REAL route generator in-process (the same structural
approach as ``test_events_characterisation_20261102``; the live loop's wire
behaviour is covered by the FB60 loopback suite):

1. ``emit_event`` fans out frames that carry the inserted row's ``id``;
2. a live frame yields ``id:`` on the wire, so the browser can resume from it;
3. a reconnect that sends ONLY ``Last-Event-ID`` (no ``since_id``) gets exactly
   the events it missed;
4. an explicit ``since_id`` still wins over the header;
5. the cross-process relay fans out rows WITH their id, so a relay-delivered
   event is resumable like an inline one.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
from contextlib import asynccontextmanager, closing
from unittest import mock

import aiosqlite  # noqa: E402

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import pytest  # noqa: E402
from sse_starlette import sse as _sse  # noqa: E402

import agent_bus  # noqa: F401 (importing the app must not touch a DB at import time)
from hive.bus import deps as _deps  # noqa: E402
from hive.bus import event_relay  # noqa: E402
from hive.bus.deps import EVENT_QUEUE  # noqa: E402
from hive.bus.routers import events as events_router  # noqa: E402

EVENTS_DDL = """
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts REAL NOT NULL,
  kind TEXT NOT NULL,
  payload TEXT NOT NULL,
  agent_urn TEXT
);
"""


def _run(coro):
    return asyncio.run(coro)


class FakeRepo:
    """A real temporary sqlite ``events`` table, read exactly like the backend."""

    def __init__(self, path: str):
        self.db_path = path
        self.tail_calls: list[dict] = []
        self.open_connections = 0

    @asynccontextmanager
    async def connection(self):
        conn = await aiosqlite.connect(self.db_path, check_same_thread=False)
        self.open_connections += 1
        try:
            yield conn
        finally:
            await conn.close()
            self.open_connections -= 1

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


def _seed(path: str, events: list[tuple[float, str, dict]]) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(EVENTS_DDL)
    for ts, kind, payload in events:
        conn.execute(
            "INSERT INTO events (ts, kind, payload, agent_urn) VALUES (?, ?, ?, ?)",
            (ts, kind, json.dumps(payload), None),
        )
    conn.commit()
    conn.close()


@pytest.fixture
def repo(tmp_path):
    path = str(tmp_path / "events.db")
    _seed(path, [(1000.0, "agent.registered", {"urn": "urn:agent:x:h:s"})])
    fake = FakeRepo(path)
    with mock.patch.object(_deps, "_HIVE_REPO", fake):
        yield fake
    EVENT_QUEUE.clear()
    event_relay.reset()


class FakeRequest:
    """``stream_events`` calls ``is_disconnected()`` and reads ``headers``."""

    def __init__(self, headers: dict[str, str] | None = None):
        self.headers = headers or {}
        self.disconnected_override: bool | None = None

    async def is_disconnected(self):
        if self.disconnected_override is not None:
            return self.disconnected_override
        return False


# --------------------------------------------------------------------------- #
# 1. emit_event puts the inserted row id on every live frame
# --------------------------------------------------------------------------- #
def test_emit_event_live_frames_carry_the_row_id(repo):
    """The row id used to be read only in multiprocess mode; a single-process
    bus then fanned out an id-less frame, so nothing could be resumed."""

    async def scenario():
        q: asyncio.Queue = asyncio.Queue()
        EVENT_QUEUE["probe"] = q
        async with repo.connection() as db:
            await _deps.emit_event(db, "job.created", {"id": "j1"})
        return await asyncio.wait_for(q.get(), timeout=2)

    body = _run(scenario())
    assert body["kind"] == "job.created"
    assert body["payload"] == {"id": "j1"}
    # The event we just wrote is row 2 of the seeded table: its wire id.
    assert body.get("id") == 2, f"live frame has no usable id: {body}"


# --------------------------------------------------------------------------- #
# 2. a live frame yields ``id:`` on the wire
# --------------------------------------------------------------------------- #
def test_live_frame_yields_an_id_line(repo):
    """sse-starlette turns a frame dict's ``id`` into the ``id:`` SSE field."""

    async def scenario():
        request = FakeRequest()
        response = await events_router.stream_events(request)
        gen = response.body_iterator
        EVENT_QUEUE[next(iter(EVENT_QUEUE))].put_nowait(
            {"id": 7, "kind": "job.completed", "ts": 1.0, "payload": {"id": "j1"}}
        )
        frame = await asyncio.wait_for(gen.__anext__(), timeout=5)
        await gen.aclose()
        return frame

    frame = _run(asyncio.wait_for(scenario(), timeout=10))
    assert frame.get("id") == "7", f"live frame carried no id: {frame}"
    wire = _sse.ensure_bytes(dict(frame), "\r\n")
    assert wire.startswith(b"id: 7\r\n"), wire


# --------------------------------------------------------------------------- #
# 3. Last-Event-ID alone resumes the gap
# --------------------------------------------------------------------------- #
def test_last_event_id_header_resumes_the_live_gap(repo):
    """The acceptance case: emit 3, drop, emit 2, reconnect with only
    ``Last-Event-ID: 4`` (1 seeded + 3) and receive the 2 missed events."""
    gen = None

    async def scenario():
        nonlocal gen
        # First connection: 3 live events, then the client drops.
        request = FakeRequest()
        response = await events_router.stream_events(request)
        gen = response.body_iterator
        assert len(EVENT_QUEUE) == 1, "the stream registered exactly one subscriber"
        ids = []
        async with repo.connection() as db:
            for i in range(3):
                await _deps.emit_event(db, "job.created", {"n": i})
                frame = await asyncio.wait_for(gen.__anext__(), timeout=5)
                ids.append(frame.get("id"))
        assert ids == ["2", "3", "4"], ids
        request.disconnected_override = True
        await gen.aclose()
        EVENT_QUEUE.clear()

        # The 2 events published while the browser was away.
        async with repo.connection() as db:
            await _deps.emit_event(db, "job.completed", {"n": 3})
            await _deps.emit_event(db, "job.completed", {"n": 4})

        # Reconnect: a browser sends Last-Event-ID, never a since_id param.
        request2 = FakeRequest({"last-event-id": "4"})
        response2 = await events_router.stream_events(request2)
        gen = response2.body_iterator
        got = []
        for _ in range(2):
            frame = await asyncio.wait_for(gen.__anext__(), timeout=5)
            got.append((frame.get("id"), json.loads(frame["data"])["kind"]))
        await gen.aclose()
        EVENT_QUEUE.clear()
        return got

    try:
        got = _run(asyncio.wait_for(scenario(), timeout=20))
    finally:
        EVENT_QUEUE.clear()
    assert got == [("5", "job.completed"), ("6", "job.completed")], got


# --------------------------------------------------------------------------- #
# 4. an explicit since_id still wins over the header
# --------------------------------------------------------------------------- #
def test_reconnect_pages_backlog_and_recovers_live_queue_overflow(repo):
    def append(count, *, notify):
        with closing(sqlite3.connect(repo.db_path)) as db:
            db.executemany(
                "INSERT INTO events (ts, kind, payload) VALUES (1, 'job.created', '{}')",
                [()] * count,
            )
            db.commit()
            end = db.execute("SELECT MAX(id) FROM events").fetchone()[0]
        if notify:
            for event_id in range(end - count + 1, end + 1):
                event_relay._fanout({"id": event_id, "kind": "job.created", "ts": 1, "payload": {}})
        return end

    async def scenario():
        append(1500, notify=False)
        request = FakeRequest({"last-event-id": "1"})
        gen = (await events_router.stream_events(request)).body_iterator
        try:
            assert (await anext(gen))["id"] == "2"
            last = append(1100, notify=True)
            for expected in range(3, last + 1):
                frame = await asyncio.wait_for(anext(gen), 2)
                assert frame["id"] == str(expected)
                assert repo.open_connections == 0
            # The subscriber's live queue can still be full of overlap from replay.
            # A fresh frame arriving at this boundary must reach the same connection.
            final = append(1, notify=True)
            assert (await asyncio.wait_for(anext(gen), 2))["id"] == str(final)
        finally:
            await gen.aclose()
        assert not EVENT_QUEUE

    _run(scenario())


def test_replay_overlap_is_skipped_before_next_live_frame(repo):
    async def scenario():
        async with repo.connection() as db:
            for index in (2, 3):
                await _deps.emit_event(db, "job.created", {"n": index})
        gen = (await events_router.stream_events(FakeRequest(), since_id=1)).body_iterator
        try:
            assert (await anext(gen))["id"] == "2"
            # The relay delivers an already-durable row while replay is paused.
            event_relay._fanout({"id": 3, "ts": 1, "kind": "job.created", "payload": {"n": 3}})
            async with repo.connection() as db:
                await _deps.emit_event(db, "job.created", {"n": 4})
            frames = [await asyncio.wait_for(anext(gen), 2) for _ in range(2)]
            assert [frame["id"] for frame in frames] == ["3", "4"]
            assert json.loads(frames[-1]["data"])["id"] == 4  # normal live frame
        finally:
            await gen.aclose()

    _run(scenario())


def test_explicit_since_id_beats_the_header(tmp_path):
    """A caller that passes since_id=2 asks for everything after 2 even when
    the browser also sent Last-Event-ID: 4 (the query parameter is the more
    specific request)."""
    path = str(tmp_path / "events.db")
    _seed(
        path,
        [
            (1000.0, "event.a", {"n": 1}),
            (1001.0, "event.b", {"n": 2}),
            (1002.0, "event.c", {"n": 3}),
            (1003.0, "event.d", {"n": 4}),
            (1004.0, "event.e", {"n": 5}),
        ],
    )
    with mock.patch.object(_deps, "_HIVE_REPO", FakeRepo(path)):
        request = FakeRequest({"last-event-id": "4"})
        response = _run(asyncio.wait_for(events_router.stream_events(request, since_id=2), timeout=10))
        gen = response.body_iterator
        frame = _run(asyncio.wait_for(gen.__anext__(), timeout=5))
        _run(gen.aclose())
        EVENT_QUEUE.clear()
    assert frame.get("id") == "3", frame


# --------------------------------------------------------------------------- #
# 5. the multi-process relay delivers rows WITH their id
# --------------------------------------------------------------------------- #
def _relay_repo(tmp_path):
    """A sqlite repo that writes the way another process would."""

    class _Wiring:
        def __init__(self):
            self.path = str(tmp_path / "relay.db")
            self.repo = FakeRepo(self.path)
            self._patch = mock.patch.object(_deps, "_HIVE_REPO", self.repo)

        async def write(self, kind, payload):
            async with self.repo.connection() as db:
                await db.execute(
                    "INSERT INTO events (ts, kind, payload, agent_urn) VALUES (?, ?, ?, ?)",
                    (1.0, kind, json.dumps(payload), None),
                )
                await db.commit()

    wiring = _Wiring()
    _seed(wiring.path, [])
    return wiring


def test_relay_frames_carry_the_row_id(tmp_path):
    """A subscriber on process B is served by the relay, so its frames must be
    as resumable as an inline publisher's."""
    wiring = _relay_repo(tmp_path)

    async def scenario():
        q: asyncio.Queue = asyncio.Queue()
        EVENT_QUEUE["relay-sub"] = q
        event_relay.reset()
        await event_relay.prime()  # head 0
        await wiring.write("job.created", {"id": "j1"})
        for _ in range(10):
            if await event_relay.relay_once():
                break
            await asyncio.sleep(0.05)
        return await asyncio.wait_for(q.get(), timeout=2)

    with wiring._patch:
        body = _run(asyncio.wait_for(scenario(), timeout=10))
    EVENT_QUEUE.clear()
    event_relay.reset()
    assert body["kind"] == "job.created"
    assert body.get("id") == 1, f"relay frame has no usable id: {body}"


# --------------------------------------------------------------------------- #
# 6. the header name is matched however it is cased
# --------------------------------------------------------------------------- #
def test_last_event_id_is_case_insensitive_on_any_header_mapping(tmp_path):
    """A browser sends ``Last-Event-ID``; ASGI lowercases it to
    ``last-event-id``. Starlette's ``Headers`` is case-insensitive, a plain
    mapping is not — so the lookup must not depend on which spelling or which
    mapping type the request carries."""
    path = str(tmp_path / "events.db")
    _seed(
        path,
        [
            (1000.0, "event.a", {"n": 1}),
            (1001.0, "event.b", {"n": 2}),
            (1002.0, "event.c", {"n": 3}),
            (1003.0, "event.d", {"n": 4}),
        ],
    )

    class _MappingOnly:
        """``headers`` as a plain dict, exactly what a duck-typed request may be."""

        def __init__(self, headers):
            self.headers = headers

        async def is_disconnected(self):
            return False

    with mock.patch.object(_deps, "_HIVE_REPO", FakeRepo(path)):
        for headers in ({"Last-Event-ID": "2"}, {"last-event-id": "2"}, {"LAST-EVENT-ID": "2"}):
            request = _MappingOnly(headers)
            response = _run(asyncio.wait_for(events_router.stream_events(request), timeout=10))
            gen = response.body_iterator
            frame = _run(asyncio.wait_for(gen.__anext__(), timeout=5))
            _run(gen.aclose())
            EVENT_QUEUE.clear()
            assert frame.get("id") == "3", f"header {headers!r} did not resume: {frame}"


def test_unparseable_last_event_id_is_treated_as_no_cursor(repo):
    """A junk header must start a fresh stream, never raise: no catch-up read
    happens and the live frame still carries its id."""

    async def scenario():
        request = FakeRequest({"Last-Event-ID": "not-a-number"})
        response = await events_router.stream_events(request)
        gen = response.body_iterator
        sub = next(iter(EVENT_QUEUE.values()))
        sub.put_nowait({"id": 9, "kind": "job.created", "ts": 1.0, "payload": {}})
        frame = await asyncio.wait_for(gen.__anext__(), timeout=5)
        await gen.aclose()
        return frame

    frame = _run(asyncio.wait_for(scenario(), timeout=10))
    assert repo.tail_calls == [], "a junk header must not trigger catch-up"
    assert frame.get("id") == "9", frame
