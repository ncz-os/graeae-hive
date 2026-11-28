"""Events endpoints (Phase 1c router extraction).

GET /v1/events (SSE) + GET /v1/events/log (JSON polling). Storage via the
HiveMindRepository ABC (tail_events); the live SSE fan-out uses the shared
EVENT_QUEUE.

Cross-process (``docs/MULTIPROCESS.md``): ``EVENT_QUEUE`` is per-process, so an
event published by process A reaches a subscriber connected to process B
through the durable ``events`` table: :mod:`hive.bus.event_relay` tails it by id
and hands each new row to THIS process's queues in the very shape
``emit_event`` puts there (``{"id", "kind", "ts", "payload"}``). The routes
below do not change — same frames, same catch-up, same ping — only the
subscriber ceiling is divided across processes
(:data:`deps.LOCAL_MAX_EVENT_SUBSCRIBERS`) so the fleet total is still
``AGENT_BUS_MAX_EVENT_SUBSCRIBERS``.

Resume: every LIVE frame carries ``id``, the row id of the event, so a
browser ``EventSource`` reconnects with ``Last-Event-ID`` and the server
replays the gap from the durable log. ``since_id`` wins when both are given.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid

from fastapi import APIRouter, HTTPException, Request
from sse_starlette.sse import EventSourceResponse

from hive.bus.deps import (
    EVENT_QUEUE,
    LOCAL_MAX_EVENT_SUBSCRIBERS,
    MAX_EVENT_SUBSCRIBERS,
    SSE_PING_INTERVAL,
    clamp_limit,
    hive_repo,
)

router = APIRouter()


class _SubscriberQueue(asyncio.Queue):
    """Track whether a durable frame was dropped while this subscriber was busy."""

    overflowed = False

    def put_nowait(self, item):
        try:
            super().put_nowait(item)
        except asyncio.QueueFull:
            if item.get("id") is not None:
                self.overflowed = True
            raise


async def _event_page(since_id: int | None, limit: int) -> list[dict]:
    repo = hive_repo()
    async with repo.connection() as tx:
        return await repo.tail_events(tx, since_id=since_id, limit=limit)


def _last_event_id(request: Request) -> int | None:
    """The ``Last-Event-ID`` the browser sent on reconnect, if it is usable.

    ``EventSource`` re-sends the id of the last frame it saw automatically, so
    honouring this header is what makes a reconnect lose nothing. Anything
    unparseable is treated as absent (a fresh stream), never as an error.

    The lookup is case-insensitive on purpose: ASGI header names are
    lowercased (so a browser's ``Last-Event-ID`` arrives as ``last-event-id``),
    but Starlette's ``Headers`` and a plain mapping disagree about which
    spelling ``get`` accepts, so neither casing is trusted alone.
    """
    headers = getattr(request, "headers", None) or {}
    raw = None
    try:
        pairs = dict(headers).items()
    except (TypeError, ValueError):
        pairs = ()
    for name, value in pairs:
        if str(name).lower() == "last-event-id":
            raw = value
            break
    if raw is None:
        return None
    try:
        return int(str(raw).strip())
    except (TypeError, ValueError):
        return None


@router.get("/v1/events")
async def stream_events(request: Request, since_id: int | None = None):
    """SSE stream of events. Optional since_id for catch-up.

    An explicit ``since_id`` wins; otherwise the ``Last-Event-ID`` header a
    reconnecting browser sends is the resume cursor.
    """
    if since_id is None:
        since_id = _last_event_id(request)
    # This PROCESS's share of the fleet ceiling. One process => the whole
    # ceiling, and the 503 body is exactly the deployed one.
    if len(EVENT_QUEUE) >= LOCAL_MAX_EVENT_SUBSCRIBERS:
        detail = f"too many event subscribers; max={MAX_EVENT_SUBSCRIBERS}"
        if LOCAL_MAX_EVENT_SUBSCRIBERS != MAX_EVENT_SUBSCRIBERS:
            detail += f" (this process: {LOCAL_MAX_EVENT_SUBSCRIBERS})"
        raise HTTPException(503, detail)
    sub_id = str(uuid.uuid4())
    queue = _SubscriberQueue(maxsize=1000)
    EVENT_QUEUE[sub_id] = queue

    async def gen():
        cursor = since_id
        replay = cursor is not None
        # The queue may contain rows also returned by replay. Live frames advance the
        # recovery cursor, while only replayed rows are suppressed during handoff.
        replayed_through = None
        last_ping = time.time()
        try:
            while True:
                if replay or (cursor is not None and queue.overflowed):
                    queue.overflowed = False
                    rows = await _event_page(cursor, queue.maxsize)
                    for row in rows:
                        cursor = replayed_through = row["id"]
                        yield {
                            "id": str(cursor),
                            "data": json.dumps({"ts": row["ts"], "kind": row["kind"], "payload": row["payload"]}),
                        }
                    replay = len(rows) == queue.maxsize
                    if replay or queue.overflowed:
                        if await request.is_disconnected():
                            break
                        continue
                if await request.is_disconnected():
                    break
                try:
                    evt = await asyncio.wait_for(queue.get(), timeout=SSE_PING_INTERVAL)
                    event_id = evt.get("id")
                    if event_id is not None and cursor is not None:
                        if replayed_through is not None and event_id <= replayed_through:
                            continue
                        cursor = max(cursor, event_id)
                    # The id is what the browser echoes as Last-Event-ID on the
                    # next reconnect; a frame without one is not resumable.
                    frame = {"data": json.dumps(evt)}
                    if evt.get("id") is not None:
                        frame["id"] = str(evt["id"])
                    yield frame
                except asyncio.TimeoutError:  # noqa: UP041 (keep explicit for the SSE ping path)
                    if time.time() - last_ping >= SSE_PING_INTERVAL:
                        yield {"event": "ping", "data": str(int(time.time()))}
                        last_ping = time.time()
        finally:
            EVENT_QUEUE.pop(sub_id, None)

    return EventSourceResponse(gen())


@router.get("/v1/events/log")
async def events_log(since_id: int | None = None, limit: int = 100):
    """JSON polling alternative to SSE."""
    limit = clamp_limit(limit, default=100, max_limit=1000)
    rows = await _event_page(since_id, limit)
    return {
        "count": len(rows),
        "events": rows,
        "last_id": rows[-1]["id"] if rows else since_id,
    }
