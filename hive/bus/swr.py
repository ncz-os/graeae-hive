"""Shared stale-while-revalidate cache for the bus's read-only board routes.

Operator perf order 2026-11-08, item 3: ``/v1/work-items``, ``/v1/cp/overview``,
``/v1/cp/lifecycle`` (+ ``/v1/cp/lanes``) and ``/v1/hive/triage`` (and the
status board behind them) each rebuilt their whole snapshot inside the request
on every cache miss, so a poller paid the full build latency on the wire.

Three pieces:

* :class:`Entry` -- one snapshot with its build timestamp (and an optional
  ``etag`` for the route that serves one). Entries are stored and replaced
  whole, never mutated.
* :func:`serve` -- the serving path: a **fresh** entry (younger than
  ``TTL_SEC``) is a direct hit; a **stale** entry is served immediately too --
  the request never waits on a build -- and only then is the background
  refresher nudged; a miss is a single flight through the route's
  ``inflight[key] -> Task`` map, so N concurrent requests that miss together
  (or all arrive at an expired key) trigger exactly ONE build. ``build()`` takes
  no arguments and returns the snapshot (sync or async); only the builder that
  succeeded records its entry, so a failed build leaves the cache untouched and
  the next request (or tick) retries. The entry is stamped **when the request
  serve** (``now``, so a test that pins the route's clock pins the stamp), and
  the body carries its own rebuild for the background half.
* :func:`_refresh_loop` -- the background refresher: one task per event loop
  (idempotent, started lazily by :func:`spawn_refresher` on the first stale
  serve) waking every ``TICK_SEC`` to rebuild each stale key once, **never
  inside a request**. A failed refresh keeps the previous snapshot (the entry
  is replaced only on success) and the next tick retries, so while the
  refresher is alive the served snapshot is never older than
  ``TTL_SEC + TICK_SEC`` -- with ``TICK_SEC <= TTL_SEC / 2``, never older than
  ``2 x TTL``.

Cache keys follow each route's own contract: ``str`` keys where the routes
always keyed by string (``hive_status``, ``work_items``, ``cp_overview``,
``cp_lifecycle``) and **integer** keys where the route always keyed by int
(``hive_triage``'s clamped ``limit``), so characterisation tests asserting
``list(cache) == [limit]`` keep passing.

The rebuild factory attached to the body calls ``build()`` **again** (a new
coroutine each tick), so every refresh re-reads the clock the way these
builders always have (``build_status(now)``/``build_triage(limit, now)`` bind
``now`` when their coroutine is created).

``HIVE_BUS_SWR=0`` (also ``false``/``off``/``no``) disables the background
refresher: routes keep their synchronous miss path (build on miss).
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import os
import time
from typing import Any

#: A cached snapshot older than this is stale: served, and refreshed in the background.
TTL_SEC = 5.0
#: How often the background refresher wakes per key (``<= TTL_SEC / 2`` keeps
#: the served snapshot under ``2 x TTL`` even after a failed refresh + retry).
TICK_SEC = 2.0
#: One refresher task per (event loop, cache) (a test's ``asyncio.run`` per call: none linger). Keyed by the
#: cache too: with the loop alone, the first cache to spawn owned the only refresher and every other cache's
#: stale entries were served forever (2026-11-09: /v1/cp/lanes and /v1/cp/lifecycle froze at a bus restart
#: while the triage cache, which spawned first, stayed fresh).
_TASKS: dict[tuple[asyncio.AbstractEventLoop, int], asyncio.Task] = {}

log = logging.getLogger(__name__)
#: the key under which a snapshot body carries its own rebuild (underscored: the
#: routes put response dicts straight on the wire -- a public key would leak).
BUILD_KEY = "_swr_rebuild"

__all__ = ["TTL_SEC", "TICK_SEC", "BUILD_KEY", "Entry", "enabled", "new_cache", "serve", "spawn_refresher"]


def enabled() -> bool:
    """``False`` only when ``HIVE_BUS_SWR`` is explicitly falsy."""
    return str(os.environ.get("HIVE_BUS_SWR") or "1").strip().lower() not in {"0", "false", "off", "no"}


class Entry:
    """One cached snapshot: when it was built, what was built, and (optionally) its ETag.

    ``at``/``body`` mirror the old cache dicts so harnesses that read the value
    like one (``entry["at"]``, ``entry.get("body")``) keep working.
    """

    __slots__ = ("at", "body", "etag")

    def __init__(self, at: float, body: Any, etag: str | None = None):
        self.at = float(at)
        self.body = body
        self.etag = etag

    # the mapping reads old harnesses perform on cache values
    def __getitem__(self, item: str) -> Any:
        if item == "at":
            return self.at
        if item == "body":
            return self.body
        if item == "etag":
            if self.etag is None:
                raise KeyError(item)
            return self.etag
        raise KeyError(item)

    def get(self, item: str, default: Any = None) -> Any:
        try:
            return self[item]
        except KeyError:
            return default


def new_cache() -> dict[Any, Entry]:
    """A fresh cache dict: the unit a test resets with ``mock.patch.dict``."""
    return {}


def _done(task: asyncio.Task) -> bool:
    return task.done()  # type: ignore[attr-defined]


async def serve(
    cache: dict[Any, Entry],
    key: Any,
    build,
    *,
    inflight: dict[Any, asyncio.Task] | None = None,
    now: float | None = None,
    etag_of=None,
    replace: bool = False,
    attach: bool = True,
) -> Any:
    """The snapshot for ``key``: fresh hit, stale hit (+ background refresh), or the single build.

    ``build`` is a zero-argument callable returning the snapshot (sync or
    async). The one-shot ``inflight`` map (``key -> Task``) is the single
    flight: a miss joins a build already running instead of paying the full
    build again, and the miss that wins the map is the only builder -- N
    concurrent misses trigger exactly ONE build. The entry is recorded from the
    builder that succeeded, stamped at the clock ``serve`` read (``now``: the
    route's serve time, so a test that pins ``router.time.time`` pins the stamp
    with it); on failure nothing is recorded and the map is released for the
    next caller (or tick) to retry. ``replace=True`` keeps one entry per cache
    (a later key evicts the old window): multi-key caches hold their keys
    together and the refresher refreshes all of them on the same tick.

    ``attach=False`` skips the body's rebuild factory (the route manages its
    own refresh seam). The rebuild factory attached otherwise calls ``build()``
    **again** (a new coroutine each tick), so every refresh re-reads the clock
    the way these builders always have.
    """
    now = time.time() if now is None else float(now)
    # reset-by-convention (a harness's ``_cache.update(at=0.0, body=None)``): a
    # placeholder entry with no snapshot behaves as no entry at all
    entry = cache.get(key)
    if entry is not None and entry.body is None:
        entry = None
    if entry is not None:
        if now - float(entry.at) < TTL_SEC:
            return entry.body
        # Stale: serve it immediately; the refresher (not this request) rebuilds it.
        spawn_refresher(cache, key)
        return entry.body
    if replace:
        # a single-entry cache: a later key evicts the old window,
        # exactly as the old ``_cache.clear()``-on-write behaviour did
        for stale in [k for k in cache if k != key]:
            cache.pop(stale, None)
    if inflight is not None:
        task = inflight.get(key)
        if task is not None and not _done(task):
            return await asyncio.shield(task)  # ONE build for the whole burst
    out = build()  # creation is synchronous; the clock the coroutine reads binds here
    if not inspect.isawaitable(out):
        return _record(cache, key, out, build, etag_of, now, replace, attach)
    task = asyncio.ensure_future(_record_async(cache, key, out, build, etag_of, now, replace, attach))
    if inflight is not None:
        inflight[key] = task
    try:
        return await asyncio.shield(task)
    finally:
        if inflight is not None and inflight.get(key) is task:
            inflight.pop(key, None)  # success OR failure: no corpse in the map


async def _record_async(cache, key, body_coro, build, etag_of, now, replace, attach) -> Any:
    """Await the builder's coroutine; record the entry only if it succeeds."""
    body = await body_coro
    return _record(cache, key, body, build, etag_of, now, replace, attach)


def _record(cache, key, body, build, etag_of, now=None, replace=False, attach=True) -> Any:
    """Stamp the fresh window with the serve-time clock and give the body its rebuild.

    ``now`` is what ``serve`` read (the route's module ``time.time`` -- the
    clock a test pins pins this stamp too); the default keeps direct callers
    honest. ``replace`` drops every other key (one entry per cache: the reset
    stays a reset). ``attach=False`` records the body without a rebuild factory.
    """
    built_at = time.time() if now is None else float(now)
    if attach:
        _attach(body, build)
    etag = etag_of(body) if etag_of is not None else None
    cache[key] = Entry(built_at, body, etag)
    if replace:
        for stale in [k for k in cache if k != key]:
            cache.pop(stale, None)
    return body


def _attach(body, build) -> None:
    """Give the snapshot the rebuild the background refresher awaits (best effort)."""
    if isinstance(body, dict) and BUILD_KEY not in body:

        def factory():
            return build()  # a NEW coroutine each tick: fresh clock, fresh reads

        # a dict that refuses keys can simply carry no builder (served stale)
        with contextlib.suppress(TypeError):
            body[BUILD_KEY] = factory


def _rebuild_of(entry) -> Any:
    body = entry.body
    factory = body.get(BUILD_KEY) if isinstance(body, dict) else None
    return factory if callable(factory) else None


def spawn_refresher(cache, key: Any = None) -> None:
    """Start the background refresher for ``cache`` if it is not running: one
    task per event loop, refreshing every stale key -- once per TTL, never per
    request, and never inside a request. Idempotent: safe on every serve.

    ``cache`` may be a route module (anything with a ``_cache`` or ``entries``
    mapping) or the cache dict itself. ``key`` is accepted for call-site
    symmetry with :func:`serve` and ignored: one loop refreshes every key.
    """
    del key  # signature symmetry only
    if not enabled():
        return
    if not isinstance(cache, dict):
        cache = getattr(cache, "_cache", None) or getattr(cache, "entries", None)
    if not isinstance(cache, dict):
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return  # no loop yet: the next request starts it
    slot = (loop, id(cache))
    refresher = _TASKS.get(slot)
    if refresher is None or _done(refresher):
        _TASKS[slot] = loop.create_task(_refresh_loop(cache))


async def _refresh_loop(cache) -> None:
    """Wake every ``TICK_SEC``: rebuild each stale entry, once -- never in a request.

    A failed rebuild **keeps the previous snapshot** (the entry is only
    replaced on success) and the next tick retries, so the served data stays at
    most ``TTL_SEC + TICK_SEC`` old (``<= 2 x TTL`` with
    ``TICK_SEC <= TTL_SEC / 2``) while the refresher is alive. A rebuilt body
    that cannot carry its own ETag (the route computes one) keeps the previous
    entry's validator until the route recomputes it on the next serve.
    """
    failing: set = set()  # keys whose last rebuild failed: warn once per failure streak, not every tick
    while True:
        await asyncio.sleep(TICK_SEC)
        now = time.time()
        for key in list(cache):
            entry = cache.get(key)
            if entry is None or now - float(entry.at) < TTL_SEC:
                continue
            factory = _rebuild_of(entry)
            if factory is None:
                continue  # no builder attached: serve it stale (documented)
            try:
                out = factory()
                body = await out if inspect.isawaitable(out) else out
            except asyncio.CancelledError:
                raise  # our own shutdown
            except Exception as exc:  # noqa: BLE001 - a failed refresh: serve the old snapshot
                if key not in failing:
                    failing.add(key)
                    log.warning(
                        "swr: refresh of %r failed, serving the previous snapshot: %s: %s", key, type(exc).__name__, exc
                    )
                continue
            if key in failing:
                failing.discard(key)
                log.info("swr: refresh of %r recovered", key)
            # success replaces atomically; keep the body's builder (or re-attach the SAME one). Wrapping it
            # (``lambda f=factory: f()``) added a call frame per tick: after ~1000 ticks (TICK_SEC 2 s, about
            # 55 min after a bus start) every rebuild raised RecursionError and the dashboard froze on the last
            # snapshot (2026-11-09 19:16Z: lanes, lifecycle and the overview).
            if isinstance(body, dict) and BUILD_KEY not in body:
                with contextlib.suppress(TypeError):
                    body[BUILD_KEY] = factory
            cache[key] = Entry(time.time(), body, entry.etag)
