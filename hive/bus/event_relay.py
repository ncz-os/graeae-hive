"""The SSE hub across processes: one relay task per process, one cursor.

The single-process bus fans an event out by putting it on every in-process
queue that ``POST /v1/events`` subscribers own (``hive.bus.deps.emit_event`` ->
``EVENT_QUEUE``). That works because publish and subscribe happen in the SAME
interpreter. Under N processes a subscriber on process B is invisible to the
``emit_event`` call that ran on process A, so the event silently never reaches
it (``docs/MULTIPROCESS.md``, row "SSE / event hub").

The durable log is already cross-process: every event is a row in ``events``
(``id INTEGER PRIMARY KEY AUTOINCREMENT`` on sqlite, a sequence on the server
backends) and ``GET /v1/events/log`` plus the SSE ``since_id`` catch-up already
read it. So the hub becomes a TAIL of that table:

1. Each process keeps a cursor: the highest event id it has fanned out.
2. A relay task (started by the lifespan in multiprocess mode only) re-reads
   ``tail_events(since_id=cursor)`` every ``relay_interval`` seconds and hands
   every new row to this process's local subscribers.
3. A process NEVER delivers an event twice. Two publishers cannot duplicate
   one row, and the id-ordered read plus the cursor means each row is handed
   out once per process.
4. The publisher ALSO fans out inline when it commits (``emit_event`` with
   ``commit=True``), after recording the inserted row's id as already
   delivered — so the common case is the same single-process latency and the
   cursor simply skips what was already fanned out.

The SSE CONTRACT is unchanged: same frames, same catch-up, same ping, same
``AGENT_BUS_MAX_EVENT_SUBSCRIBERS`` limit (divided across processes so the
fleet total is the configured one, see ``multiproc.aggregate_subscriber_limit``).
The relay is inert (never started, never consulted) in a single process, so
the deployed behaviour is byte-identical.

Cutover: an event committed before ``baseline`` (the highest id at startup) is
NOT replayed to live subscribers — it predates them and is available through
``since_id`` exactly as before. This is the single-process behaviour too (a
live SSE stream does not replay history unless asked).
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Callable
from typing import Any

from hive.bus import multiproc

#: How often the relay re-reads the events table (seconds).
RELAY_INTERVAL_ENV = "HIVE_BUS_EVENT_RELAY_INTERVAL"
RELAY_INTERVAL_DEFAULT = 0.25
#: Rows read per relay pass. A busy bus writes far fewer events than this per
#: quarter second; a backlog is drained over consecutive passes, never lost.
RELAY_BATCH_LIMIT = 500

#: Process-wide cursor and the set of ids already handed to local subscribers.
_state_lock = asyncio.Lock()
_cursor: int | None = None
_baseline: int | None = None
_delivered: set[int] = set()
_pending_inline: set[int] = set()
_delivered_max = 4096
#: Counters for /health and the smoke script: passes run, events fanned out.
stats: dict[str, int] = {"passes": 0, "delivered": 0, "errors": 0}


def _event_body(row: dict[str, Any]) -> dict[str, Any]:
    """The frame payload, exactly what ``emit_event`` puts on a local queue.

    The row id is included: an SSE client resumes from the ``id:`` of the last
    frame it saw, so a relay-delivered frame must be as resumable as an inline
    one (NG2-HV-003). It is None only when the backend omits the column.
    """
    return {"id": row.get("id"), "kind": row["kind"], "ts": row["ts"], "payload": row["payload"]}


def _local_queues() -> list[Any]:
    # Imported lazily: hive.bus.deps owns the dict and imports the repository,
    # which imports this package's backends. A module-level import here would
    # cycle on first use in the bus process.
    from hive.bus.deps import EVENT_QUEUE

    return list(EVENT_QUEUE.values())


def _fanout(body: dict[str, Any]) -> None:
    for queue in _local_queues():
        with contextlib.suppress(asyncio.QueueFull):
            queue.put_nowait(body)


def reset() -> None:
    """Forget the cursor and the delivered set (tests; a restart does the same).

    The lock is recreated too: ``asyncio.Lock`` binds to the loop that first
    acquires it, so reusing the module-level one across a second event loop
    (a test, or a fresh ``asyncio.run``) would wait forever on a dead loop.
    """
    global _cursor, _baseline, _state_lock
    _cursor = None
    _baseline = None
    _state_lock = asyncio.Lock()
    _delivered.clear()
    _pending_inline.clear()
    stats.update(passes=0, delivered=0, errors=0)


def cursor() -> int | None:
    """The highest event id this process has fanned out (None before start)."""
    return _cursor


def baseline() -> int | None:
    """The highest event id at startup: everything at or below it predates live subscribers."""
    return _baseline


async def _read_tail(since_id: int | None) -> list[dict[str, Any]]:
    from hive.bus.deps import hive_repo

    repo = hive_repo()
    async with repo.connection() as tx:
        return await repo.tail_events(tx, since_id=since_id, limit=RELAY_BATCH_LIMIT)


async def _head() -> int:
    """Highest event id currently in the log (0 when the log is empty)."""
    from hive.bus.deps import hive_repo

    repo = hive_repo()
    async with repo.connection() as tx:
        async with tx.execute("SELECT COALESCE(MAX(id), 0) FROM events") as cur:
            row = await cur.fetchone()
    try:
        return int(row[0] or 0) if row else 0
    except (TypeError, ValueError):
        return 0


async def prime() -> int:
    """Set the relay baseline/cursor to the current head. Idempotent.

    Runs once at startup (lifespan) so a process does not replay the whole
    history to a live subscriber that connected after it started.
    """
    global _cursor, _baseline
    async with _state_lock:
        if _baseline is not None:
            return _baseline
        head = await _head()
        _baseline = head
        _cursor = head
        return head


def _remember(event_id: int) -> None:
    """Record an id as delivered; keep the set bounded (ids are monotonic).

    Pruning is cursor-scoped: only ids the relay cursor has already passed are
    dropped, because ``relay_once`` tails ``since_id=cursor`` and can never
    hand those out again. Ids ABOVE the cursor are inline-delivered events the
    relay has yet to walk past; dropping those would make a late relay pass
    deliver them a second time (review finding: medium). The set is therefore
    bounded in practice by relay progress, not by an absolute cap.
    """
    _delivered.add(event_id)
    if len(_delivered) > _delivered_max and _cursor is not None:
        _delivered.difference_update({i for i in _delivered if i <= _cursor and i not in _pending_inline})


def _numeric_id(body: dict[str, Any]) -> int | None:
    try:
        return int(body["id"])
    except (TypeError, ValueError):
        return None


@contextlib.contextmanager
def pending_inline(frames: list[dict[str, Any]]):
    """Keep relay delivery evidence until the local publisher finishes or its transaction fails."""
    pending = {event_id for frame in frames if (event_id := _numeric_id(frame)) is not None}
    _pending_inline.update(pending)
    try:
        yield
    finally:
        _pending_inline.difference_update(pending)


async def publish_inline(body: dict[str, Any]) -> None:
    """Deliver a committed frame once even if the relay polled between the commit and this call."""
    event_id = _numeric_id(body)
    if event_id is None:
        # A relay reads the durable id from the table; an id-less inline copy would double-deliver.
        if _cursor is None:
            _fanout(body)
        return
    async with _state_lock:
        if _cursor is None:
            # Single-process or unprimed: there is no concurrent relay to deduplicate.
            _fanout(body)
        elif event_id not in _delivered:
            _fanout(body)
            _remember(event_id)


async def note_inline(event_id: int | None) -> None:
    """After an inline fanout of a committed event, remember it (no double delivery).

    Called by ``emit_event`` right after the commit and the local broadcast.
    Only the delivered set is touched: the cursor advances solely in
    ``relay_once`` (and ``prime``), which walk ids in order. Advancing it here
    to an inline id would skip foreign ids in between that no process has
    fanned out on this process yet (ids are a global sequence: an inline 100
    must not hide a foreign 90..99 still owed to local subscribers).
    """
    if event_id is None:
        return
    async with _state_lock:
        _remember(int(event_id))


async def relay_once() -> int:
    """One relay pass: read events past the cursor and fan them out locally.

    Returns the number of events fanned out. Never raises: an unreadable
    events table is counted and retried on the next pass (a read worker whose
    store blips must not take the whole read side down).
    """
    global _cursor
    async with _state_lock:
        since = _cursor
        if since is None:
            # Not primed yet (a relay started outside the lifespan): start at
            # the head; catch-up is what since_id is for.
            _cursor = await _head()
            stats["passes"] += 1
            return 0
        try:
            rows = await _read_tail(since)
        except Exception:  # noqa: BLE001 - a relay error is counted, never fatal
            stats["errors"] += 1
            return 0
        sent = 0
        for row in rows:
            try:
                event_id = int(row["id"])
            except (KeyError, TypeError, ValueError):
                continue
            if event_id <= since:
                continue
            body = _event_body(row)
            if event_id not in _delivered:
                # Fan out while holding the lock: the delivered set and the
                # queue put happen together, so an inline fanout that lands
                # concurrently cannot deliver the same event twice.
                _fanout(body)
                _remember(event_id)
                sent += 1
            if event_id > _cursor:
                _cursor = event_id
        stats["passes"] += 1
        stats["delivered"] += sent
        return sent


def interval_seconds(environ: dict[str, str] | None = None) -> float:
    import os

    env = os.environ if environ is None else environ
    raw = (env.get(RELAY_INTERVAL_ENV) or "").strip()
    if not raw:
        return RELAY_INTERVAL_DEFAULT
    try:
        value = float(raw)
    except ValueError:
        return RELAY_INTERVAL_DEFAULT
    return value if value > 0 else RELAY_INTERVAL_DEFAULT


async def relay_task(
    should_run: Callable[[], bool] | None = None,
    *,
    interval: float | None = None,
) -> None:
    """The per-process relay loop. Started by the bus lifespan in multiprocess mode."""
    step = interval_seconds() if interval is None else interval
    await prime()
    while True:
        try:
            await asyncio.sleep(step)
            if should_run is not None and not should_run():
                continue
            await relay_once()
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - the loop must survive any pass
            stats["errors"] += 1
            await asyncio.sleep(min(step * 4, 2.0))


def started_at() -> float:
    """Wall clock helper for health payloads (kept here so callers have one import)."""
    return time.time()


def health() -> dict[str, Any]:
    """The relay's state, as ``/health`` reports it (additive key)."""
    return {
        "role": multiproc.role(),
        "relay": {
            "cursor": _cursor,
            "baseline": _baseline,
            "passes": stats["passes"],
            "delivered": stats["delivered"],
            "errors": stats["errors"],
        },
    }
