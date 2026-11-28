"""Opt-in PostgreSQL event log and SSE stream sharing one durable cursor."""

import asyncio
import contextlib
import json
import uuid
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request, Response
from sse_starlette.sse import EventSourceResponse

from hive.bus import deps
from hive.bus.domain import event_publication as stream

router = APIRouter()


class _SubscriberResponse(EventSourceResponse):
    def __init__(self, frames, key):
        super().__init__(frames)
        self.subscriber_key = key

    async def __call__(self, scope, receive, send):
        # A failed response-start send happens before the generator is entered.
        try:
            await super().__call__(scope, receive, send)
        finally:
            deps.EVENT_QUEUE.pop(self.subscriber_key, None)


def repository():
    repo = deps.hive_repo()
    if not stream.enabled(repo):
        raise HTTPException(404, "v2 PostgreSQL event stream is disabled")
    return repo


def detail(exc):
    return {"reason": str(exc), "earliest_cursor": exc.earliest}


async def http_page(repo, after, limit):
    try:
        return await stream.page(repo, after, limit)
    except stream.StreamError as exc:
        raise HTTPException(exc.status, detail(exc)) from exc


@router.get("/v2/events/log")
async def log_v2(
    after: str | None = None,
    limit: int = Query(100, ge=1, le=1000),
    legacy_since_id: Annotated[int | None, Query(ge=0, le=2**63 - 1)] = None,
):
    """Page by publication cursor. A legacy source checkpoint requests replay of all retained events."""
    repo = repository()
    if after is not None and legacy_since_id is not None:
        raise HTTPException(400, "choose either a publication cursor or a legacy source checkpoint")
    page = await http_page(repo, after, limit)
    if legacy_since_id is not None:
        # A lower source ID may have committed after the numeric checkpoint.
        # Acknowledging consumers must deduplicate by source event identity.
        page["migration"] = {"legacy_since_id": str(legacy_since_id), "replay_from": page["earliest_cursor"]}
    # ASCII escaping also represents isolated surrogate escapes from legacy JSON.
    return Response(
        json.dumps(page, separators=(",", ":"), allow_nan=False),
        media_type="application/json",
        headers={"Cache-Control": "no-store"},
    )


@router.get("/v2/events")
async def events_v2(request: Request, after: str | None = None):
    repo = repository()
    cursor = after if after is not None else request.headers.get("last-event-id")
    # Validate a reconnect before streaming response headers. All later frames
    # also come from the journal. A local inline event is only a wakeup hint.
    initial = await http_page(repo, cursor, stream.BATCH)
    if len(deps.EVENT_QUEUE) >= deps.LOCAL_MAX_EVENT_SUBSCRIBERS:
        raise HTTPException(503, "too many event subscribers")
    key = str(uuid.uuid4())
    wake = asyncio.Queue(maxsize=1)

    async def frames():
        current = initial
        try:
            while not await request.is_disconnected():
                for event in current["events"]:
                    yield {"id": event["cursor"], "data": json.dumps(event, separators=(",", ":"))}
                if not current["events"] or not current["more"]:
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(wake.get(), timeout=1.0)
                current = await stream.page(repo, current["cursor"], stream.BATCH)
        except stream.StreamError as exc:
            # Preserve the last successfully consumed event id. Recovery
            # information is control data and must never advance a browser cursor.
            yield {"event": "stream-error", "data": json.dumps(detail(exc))}
        finally:
            deps.EVENT_QUEUE.pop(key, None)

    response = _SubscriberResponse(frames(), key)
    deps.EVENT_QUEUE[key] = wake
    return response
