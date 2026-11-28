"""Multiprocess bus mode — one uvicorn per process, N processes behind a router.

Operator order 2026-11-08: "we need to multithread the bus". Python threads do
not lift this bus: it is a single uvicorn process, the GIL caps it near one
core, and it runs ~70% GIL-busy on PYTHIA. The fix is MULTIPLE PROCESSES, and
this module is the one place that knows what changes when there is more than
one of them. ``docs/MULTIPROCESS.md`` is the inventory of every piece of
in-process state and what each one does (or needs) under N processes.

Everything here is inert unless ``HIVE_BUS_WORKERS`` is set to an integer
greater than 1. With it unset (or 1) every helper answers exactly what the
single-process bus did before this module existed:

* :func:`worker_count` -> 1, :func:`is_multiprocess` -> False;
* :func:`role` -> ``"primary"`` (the deployed process is the primary in every
  sense: it claims, it reaps, it serves every route);
* :func:`claim_candidate_order` -> the candidate list, unchanged;
* :func:`cache_ttl` -> the configured TTL, unchanged;
* the event relay is not started at all.

So enabling the flag cannot change a single-process deployment, and disabling
it is always a complete rollback.

Deploy shape (see ``deploy/systemd/graeae-hive@.service`` and
``deploy/haproxy/graeae-hive.cfg``): one systemd instance per process — slot 1
is the primary on port 5005, slots 2..N are read workers on 5006..5005+N. A
front (haproxy) sends the anonymous GET reads to the workers round-robin and
everything else (writes, the claim path, heartbeats, the SSE hub) to the
primary. Workers never run the reaper (see :func:`runs_reaper`): the mutating
sweeps and the scheduled-job fan-out must fire once, not N times.
"""

from __future__ import annotations

import collections
import os
import random
import threading
from contextlib import suppress
from typing import Any

#: Number of bus processes the deployment runs. Unset/blank/1 = today's single
#: process; 0, a negative or a non-integer is refused and treated as 1 (the
#: safe, deployed behaviour), with a one-line notice on stderr.
WORKERS_ENV = "HIVE_BUS_WORKERS"

#: Role names. The primary is port 5005: the claim path, every write, the
#: heartbeat ingest and the SSE hub. A read worker serves the anonymous GET
#: listings the front routes to it and never mutates shared state.
ROLE_PRIMARY = "primary"
ROLE_READ = "read"
ROLE_EXPLICIT_ENV = "HIVE_BUS_ROLE"

#: Ports of the deploy shape: slot 1 = BASE_PORT, slot k = BASE_PORT + k - 1.
#: Matches ``deploy/haproxy/graeae-hive.cfg`` and the systemd template.
BASE_PORT = 5005

#: How far ``claim_candidate_order`` may rotate the candidate list to spread
#: concurrent claimers over distinct rows. Bounded so the jitter can never walk
#: far enough down the list to lose a job to the scan window.
JITTER_MAX = 3

#: Upper bound on the per-process fresh-claim deque (:func:`note_claim`).
RECENT_CLAIMS_MAX = 64


def worker_count(environ: dict[str, str] | None = None) -> int:
    """N: how many bus processes this deployment runs. 1 when unset/invalid."""
    env = os.environ if environ is None else environ
    raw = (env.get(WORKERS_ENV) or "").strip()
    if not raw:
        return 1
    try:
        count = int(raw)
    except (TypeError, ValueError):
        print(f"{WORKERS_ENV}={raw!r} is not an integer; running a single process", flush=True)
        return 1
    if count < 1:
        print(f"{WORKERS_ENV}={raw!r} must be >= 1; running a single process", flush=True)
        return 1
    return count


def is_multiprocess(environ: dict[str, str] | None = None) -> bool:
    """True only when the flag asks for more than one process."""
    return worker_count(environ) > 1


def ports(count: int | None = None) -> list[int]:
    """The deploy shape's port list: 5005 (primary) then 5006.. for the workers."""
    n = worker_count() if count is None else count
    return [BASE_PORT + k for k in range(max(int(n), 1))]


def role(environ: dict[str, str] | None = None) -> str:
    """``"primary"`` or ``"read"`` for THIS process.

    Default (single process, or anything unspecified) is ``primary``: the
    deployed bus is the primary in every observable way. ``HIVE_BUS_ROLE=read``
    names a read worker; ``HIVE_BUS_ROLE=primary`` overrides a stale
    ``HIVE_BUS_WORKERS`` above 1 so one process can be pinned back even while
    the deployment is multi-process.
    """
    env = os.environ if environ is None else environ
    explicit = (env.get(ROLE_EXPLICIT_ENV) or "").strip().lower()
    if explicit in (ROLE_PRIMARY, ROLE_READ):
        return explicit
    return ROLE_PRIMARY


def is_read_worker(environ: dict[str, str] | None = None) -> bool:
    return role(environ) == ROLE_READ


def runs_reaper(environ: dict[str, str] | None = None) -> bool:
    """Whether this process owns the periodic reaper (heartbeat/orphan/schedules).

    The primary does; a read worker does not. Running the reaper in N processes
    would fire every scheduled job N times and make N sweeps race the same
    rows, so the read workers are strictly read-only for background work.
    """
    return not is_read_worker(environ)


def cache_ttl(configured: float, environ: dict[str, str] | None = None) -> float:
    """The cache TTL this process may use for a configured window.

    Per-process caches stay in multiprocess mode (a shared cache would just be
    another single point of contention). What changes is the contract: an entry
    may be STALE up to its TTL because two processes populate independently.
    To keep the observable staleness no worse than the single-process window
    under N readers, a multi-process read worker halves the window (the front
    round-robins, so a client sees each process every N requests; half the
    window keeps the worst-case age at or under the single-process bound).

    A worker that also claims (``HIVE_BUS_ROLE`` unset on a worker) must never
    serve a stale view of a row it is about to mutate, so it keeps the full,
    un-shortened window. Single process: the configured value, unchanged.
    """
    if not is_multiprocess(environ) or not is_read_worker(environ):
        return float(configured)
    if claims_work(environ):
        return float(configured)
    return float(configured) / 2.0 if configured > 0 else float(configured)


def claims_work(environ: dict[str, str] | None = None) -> bool:
    """Whether claims may land on this process (the front sends them to the primary)."""
    return not is_read_worker(environ)


def claim_candidate_order(
    candidates: list[Any],
    environ: dict[str, str] | None = None,
    *,
    head_len: int = 0,
) -> list[Any]:
    """Rotate the candidate list so N claimers do not all try the same row first.

    THE FIX IS NOT HERE — it is in the storage layer: :meth:`claim_job`'s single
    ``UPDATE ... WHERE status='queued'`` with a rowcount check is what makes a
    claim atomic, so two processes racing one row always end with exactly one
    winner (the loser's rowcount is 0 and it moves on). But an atomic claim
    means that under P concurrent processes every claimer starts at the SAME
    highest-priority row and P-1 lose that round before trying the next, so
    N processes on a deep queue still serialise down the head. Rotating the
    head by a small, bounded offset among the first few candidates lets
    concurrent claimers land on distinct rows while priority ordering still
    dominates (a rotation of at most :data:`JITTER_MAX` can only reorder
    jobs of the same priority band, and only the first few of them).

    ``head_len`` (default 0) protects a prefix: rows ``[:head_len]`` are left in
    place and only the rows after them rotate. ``claim_candidate_list`` returns
    this agent's own OFFERS first, and those must never be reordered — a claimer
    should accept its own pending offer before anything else.

    Priority is preserved for the single-process deployment: with the flag
    unset this returns ``candidates`` unchanged (the exact list, not a copy).
    The rotation uses a per-claim random offset among the first
    min(JITTER_MAX, len) entries — no shared counter, nothing to break because
    every process draws its own.
    """
    if not is_multiprocess(environ) or not claims_work(environ):
        return candidates
    head_len = max(0, min(int(head_len), len(candidates)))
    prefix, tail = candidates[:head_len], candidates[head_len:]
    n = len(tail)
    if n < 2:
        return candidates
    head = min(JITTER_MAX, n - 1)
    offset = random.randrange(1, head + 1)
    return prefix + tail[offset:] + tail[:offset]


def aggregate_subscriber_limit(per_process: int, count: int | None = None) -> int:
    """The per-process SSE subscriber cap that keeps the FLEET total at ``per_process``.

    ``AGENT_BUS_MAX_EVENT_SUBSCRIBERS`` names the fleet-wide limit (100). In a
    single process it is the in-process dict size. Under N processes the hub is
    still per-process, so N processes would each admit 100 subscribers — a
    silent 5x. Divide (ceil) so the summed cap is exactly the configured one.

    ``count`` is the number of processes to divide by. When the caller supplies
    it (``describe()`` passes the worker count it resolved from a given
    ``environ``) that value is used VERBATIM; ``worker_count()`` is consulted
    only when ``count is None``. This matters because callers may reason about
    a hypothetical fleet size that differs from this process's environment.
    """
    if count is None:
        n = worker_count()
    else:
        n = int(count)
    if n <= 1:
        return int(per_process)
    return max(1, -(-int(per_process) // n))


def describe(environ: dict[str, str] | None = None) -> dict[str, Any]:
    """One JSON-able line describing this process's role (startup log / /health)."""
    env = os.environ if environ is None else environ
    count = worker_count(env)
    configured_cap = int(env.get("AGENT_BUS_MAX_EVENT_SUBSCRIBERS") or "100")
    return {
        "workers": count,
        "role": role(env),
        "multiprocess": count > 1,
        "runs_reaper": runs_reaper(env),
        "claims": claims_work(env),
        "ports": ports(count),
        "sse_subscriber_cap": aggregate_subscriber_limit(configured_cap, count),
    }


# ---------------------------------------------------------------------------
# Fresh-claim bookkeeping (a per-process signal, never a second source of truth)
# ---------------------------------------------------------------------------
#: Job ids this process claimed most recently, newest first. Purely advisory:
#: a claiming process can tell "my claim is still current" without re-reading
#: the row, and nothing in the bus may depend on it for correctness — the row
#: itself (status/lease) is authoritative in the DB and shared by every
#: process. Bounded; a stale entry only costs a re-read.
_RECENT_CLAIMS: collections.deque[str] = collections.deque(maxlen=RECENT_CLAIMS_MAX)
_RECENT_CLAIMS_LOCK = threading.Lock()


def note_claim(job_id: str) -> None:
    """Record that THIS process won the claim of ``job_id`` (advisory only)."""
    if not job_id:
        return
    with _RECENT_CLAIMS_LOCK:
        with suppress(ValueError):
            _RECENT_CLAIMS.remove(job_id)
        _RECENT_CLAIMS.appendleft(job_id)


def recent_claims() -> list[str]:
    """The job ids this process claimed recently, newest first (a copy)."""
    with _RECENT_CLAIMS_LOCK:
        return list(_RECENT_CLAIMS)


def reset_recent_claims() -> None:
    """Drop the advisory bookkeeping (tests; a process restart does the same)."""
    with _RECENT_CLAIMS_LOCK:
        _RECENT_CLAIMS.clear()


# ---------------------------------------------------------------------------
# Single-flight for the per-process cache refresh (an async lock, NOT a claim lock)
# ---------------------------------------------------------------------------
#: Which loop owns each lock. An ``asyncio.Lock`` is bound to the loop that
#: first awaited it and cannot be shared across loops (a test that runs many
#: loops, a reload): when the loop changes, a fresh lock is handed out instead
#: of deadlocking or raising. Same object for every caller on one loop, which
#: is the only place a lock has meaning anyway.
_LOOP_LOCKS: dict[str, tuple[Any, Any]] = {}


def loop_lock(name: str):
    """An ``asyncio.Lock`` per (event loop, name); safe to call at any time.

    These locks exist ONLY to keep a process from running the same cache build
    twice (single-flight). They are never a correctness boundary: no read-
    modify-write in this bus may be protected by an in-process lock, because a
    second process holds a different one. See ``docs/MULTIPROCESS.md``.
    """
    import asyncio

    loop = asyncio.get_running_loop()
    with _RECENT_CLAIMS_LOCK:
        entry = _LOOP_LOCKS.get(name)
        if entry is not None and entry[0] is loop:
            return entry[1]
        lock = asyncio.Lock()
        _LOOP_LOCKS[name] = (loop, lock)
        return lock
