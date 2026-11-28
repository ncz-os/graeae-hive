"""The decision log + replay harness (LOOP-ARCHITECTURE-20261110 step 2).

Every decision a tick makes is recorded with its inputs and the candidate row
it answered, kept ``LOG_KEEP_S`` (48 h). A deterministic replay of the same
candidate set is the equivalence test for every later refactor (the sweep kit
of step 3, the engines after it): same rows in, same per-row effects out.

One schema for every loop and sweep -- a log row is
``(tick_id, at, loop, seq, job_id, rule, action, tier, entry, row)``: the
decision record plus the candidate snapshot that produced it. The runner's
tick writes the log beside its own decision records (:func:`record_tick`, a
fail-safe write: a broken log never changes the tick), and retention is
:func:`prune` (age and row cap, batched, every tick; :func:`purge` is the
unbounded age-only form kept for callers and tests).

The comparison helpers are pure: :func:`effects` normalises entries to their
per-row identity and :func:`same_effects` compares a logged tick with its
replay. Summary/accounting entries (no ``job_id``) are not part of the
equivalence: their counts depend on store state, not on the candidate set.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import math
import os
import time
import uuid
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any

#: How long a logged tick is kept: the equivalence window for refactors.
LOG_KEEP_S = 48 * 3600.0

#: Retention the runner applies every tick (:func:`prune`), 2026-11-11. Nothing called :func:`purge` in the
#: runner, and production logged ~13 M rows a day (author_gap and triage ~15,000 entries a tick, disposition
#: ~6,800 at ~4.7 KB each): 8.1 M rows and an 18.7 GB cp.db after 15 hours. The age bound alone cannot hold
#: that volume, so a row cap bounds it too; both delete whole ticks, oldest first, in short batches.
LOG_KEEP_HOURS_ENV = "HIVE_CP_DECISION_LOG_KEEP_HOURS"
LOG_MAX_ROWS_ENV = "HIVE_CP_DECISION_LOG_MAX_ROWS"
DEFAULT_LOG_MAX_ROWS = 250_000
LOG_PRUNE_BATCH_ENV = "HIVE_CP_DECISION_LOG_PRUNE_BATCH"
DEFAULT_LOG_PRUNE_BATCH = 10_000
#: the most batches one call deletes, whatever the time budget says
LOG_PRUNE_MAX_BATCHES = 50


def _env_number(name: str, default: float, env: Mapping[str, str] | None = None) -> float:
    """A positive number from the environment; unset, blank, unparsable or not positive keeps ``default``."""
    raw = str((os.environ if env is None else env).get(name) or "").strip()
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return float(default)
    return value if value > 0 and math.isfinite(value) else float(default)


def keep_seconds(env: Mapping[str, str] | None = None) -> float:
    """``HIVE_CP_DECISION_LOG_KEEP_HOURS`` in seconds (default :data:`LOG_KEEP_S`)."""
    return _env_number(LOG_KEEP_HOURS_ENV, LOG_KEEP_S / 3600.0, env) * 3600.0


def max_rows(env: Mapping[str, str] | None = None) -> int:
    """``HIVE_CP_DECISION_LOG_MAX_ROWS`` (default :data:`DEFAULT_LOG_MAX_ROWS`)."""
    return int(_env_number(LOG_MAX_ROWS_ENV, DEFAULT_LOG_MAX_ROWS, env))


def prune_batch(env: Mapping[str, str] | None = None) -> int:
    """``HIVE_CP_DECISION_LOG_PRUNE_BATCH``: rows per DELETE (default :data:`DEFAULT_LOG_PRUNE_BATCH`)."""
    return int(_env_number(LOG_PRUNE_BATCH_ENV, DEFAULT_LOG_PRUNE_BATCH, env))


_DDL = (
    "CREATE TABLE IF NOT EXISTS decision_log ("
    " tick_id TEXT NOT NULL,"
    " at REAL NOT NULL,"
    " loop TEXT NOT NULL,"
    " seq INTEGER NOT NULL,"
    " job_id TEXT,"
    " rule TEXT,"
    " action TEXT,"
    " tier TEXT,"
    " entry_json TEXT NOT NULL,"
    " row_json TEXT"
    ")",
    "CREATE INDEX IF NOT EXISTS idx_decision_log_tick ON decision_log(tick_id)",
    "CREATE INDEX IF NOT EXISTS idx_decision_log_at ON decision_log(at)",
)


async def ensure_schema(conn: Any) -> None:
    """Create the log tables if they are not there yet (the entries, and what each decide read)."""
    from hive.cp import decision_inputs

    for statement in _DDL:
        await conn.execute(statement)
    await decision_inputs.ensure_schema(conn)


def _job_id(row: Mapping[str, Any] | None) -> str:
    if not isinstance(row, Mapping):
        return ""
    return str(row.get("job_id") or row.get("id") or "")


async def record_tick(
    conn: Any,
    loop: str,
    rows: Sequence[Mapping[str, Any]],
    entries: Sequence[Mapping[str, Any]],
    *,
    now: float,
    tick_id: str | None = None,
    inputs: Any = None,
) -> str | None:
    """Log one whole tick's entries with their inputs and candidate rows.

    ``inputs`` is what the decide READ through its recorded seams (a :class:`hive.cp.decision_inputs.Reads`,
    2026-11-12): stored with the tick so a sweep replays offline. It goes in under its own savepoint, so a
    failure to store it loses the inputs, never the entries. A tick with no entries logs nothing, its inputs
    included: there is no decision to replay.

    Returns the tick id, or ``None`` when the log could not be written: the
    write is fail-safe, so a broken log never changes what the tick decides
    (review 2026-11-10's lesson, applied from the start).

    The rows go in under a savepoint: a failure half-way (a lock, a full disk)
    rolls back exactly this tick's rows and nothing the caller had pending, so
    the caller's next ``commit`` can never persist a partial tick (2026-11-11;
    :func:`load_tick`, the replay and :func:`prune` all treat a logged tick as
    whole).
    """
    tick_id = tick_id or uuid.uuid4().hex
    by_job = {_job_id(row): row for row in rows or () if isinstance(row, Mapping)}
    try:
        await ensure_schema(conn)
        await conn.execute("SAVEPOINT decision_log_tick")
        try:
            for seq, entry in enumerate(entries or ()):
                if not isinstance(entry, Mapping):
                    continue
                job_id = _job_id(entry) or None
                row = by_job.get(job_id or "")
                await conn.execute(
                    "INSERT INTO decision_log (tick_id, at, loop, seq, job_id, rule, action, tier, entry_json, row_json)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        tick_id,
                        float(now),
                        str(loop),
                        seq,
                        job_id,
                        str(entry.get("rule") or ""),
                        str(entry.get("action") or ""),
                        str(entry.get("tier") or ""),
                        json.dumps(entry, sort_keys=True, default=str),
                        json.dumps(row, sort_keys=True, default=str) if row is not None else None,
                    ),
                )
        except Exception:
            await conn.execute("ROLLBACK TO SAVEPOINT decision_log_tick")
            await conn.execute("RELEASE SAVEPOINT decision_log_tick")
            raise
        stored: Any = ()
        if inputs is not None and len(inputs) and any(isinstance(e, Mapping) for e in entries or ()):
            stored = await _record_inputs(conn, tick_id, loop, inputs, now=now)
        await conn.execute("RELEASE SAVEPOINT decision_log_tick")
        await conn.commit()
        if stored:
            # committed: the next loop of this tick need not re-check these blobs (hive.cp.decision_inputs); a
            # memo failure is never the log's: the tick is written
            with contextlib.suppress(Exception):
                from hive.cp import decision_inputs

                decision_inputs.remember(conn, now, stored)
    except Exception:  # noqa: BLE001 - the log is never the tick's business
        return None
    return tick_id


async def _record_inputs(conn: Any, tick_id: str, loop: str, inputs: Any, *, now: float) -> Any:
    """The tick's reads under a nested savepoint: a failure drops the inputs and keeps the entries.

    Answers the blob hashes the store wrote or found (empty when it failed and was rolled back).
    """
    from hive.cp import decision_inputs

    await conn.execute("SAVEPOINT decision_log_inputs")
    stored: Any = ()
    try:
        stored = (await decision_inputs.store(conn, tick_id, loop, inputs, now=now)).get("confirmed") or ()
    except Exception:  # noqa: BLE001 - the inputs are evidence for a replay, never the tick's business
        await conn.execute("ROLLBACK TO SAVEPOINT decision_log_inputs")
        stored = ()
    await conn.execute("RELEASE SAVEPOINT decision_log_inputs")
    return stored


async def load_tick(conn: Any, tick_id: str) -> dict[str, Any]:
    """One logged tick as ``{"tick_id", "at", "loop", "rows", "entries"}`` (empty when unknown)."""
    cursor = await conn.execute(
        "SELECT at, loop, seq, entry_json, row_json FROM decision_log WHERE tick_id = ? ORDER BY seq",
        (str(tick_id),),
    )
    found = await cursor.fetchall()
    if not found:
        return {"tick_id": tick_id, "at": None, "loop": None, "rows": [], "entries": []}
    rows: list[dict] = []
    seen: set[str] = set()
    entries: list[dict] = []
    for _at, _loop, _seq, entry_json, row_json in found:
        try:
            entries.append(json.loads(entry_json))
        except (TypeError, ValueError):
            continue
        if row_json:
            try:
                row = json.loads(row_json)
            except (TypeError, ValueError):
                continue
            rid = _job_id(row)
            if rid not in seen:
                seen.add(rid)
                rows.append(row)
    return {"tick_id": tick_id, "at": found[0][0], "loop": found[0][1], "rows": rows, "entries": entries}


async def purge(conn: Any, now: float, keep_s: float = LOG_KEEP_S) -> int:
    """Drop log rows older than ``keep_s``; returns how many were dropped."""
    try:
        await ensure_schema(conn)
        cursor = await conn.execute("DELETE FROM decision_log WHERE at < ?", (float(now) - float(keep_s),))
        await conn.commit()
        return max(0, int(cursor.rowcount or 0))
    except Exception:  # noqa: BLE001 - a failed purge costs only disk
        return 0


async def _scalar(conn: Any, sql: str, params: tuple = ()) -> Any:
    cursor = await conn.execute(sql, params)
    row = await cursor.fetchone()
    return row[0] if row else None


async def prune_cutoff(conn: Any, now: float, *, keep_s: float, rows_cap: int) -> float:
    """The ``at`` below which every log row goes: the age bound, raised to drop whole ticks past the row cap.

    The row cap reads the newest rowid (inserts only append; deletes only take the oldest), so the row
    ``rows_cap`` places below it is one O(log n) lookup instead of an index scan; every row of that row's
    tick goes too (a tick shares one ``at``), so a kept tick is always complete for :func:`load_tick`.
    The cap is a ceiling: a rowid gap (none arise from this module's own deletes) only keeps fewer rows.
    """
    cutoff = float(now) - float(keep_s)
    if rows_cap > 0:
        top = await _scalar(conn, "SELECT max(rowid) FROM decision_log")
        if top is not None and int(top) > rows_cap:
            edge = await _scalar(
                conn,
                "SELECT at FROM decision_log WHERE rowid <= ? ORDER BY rowid DESC LIMIT 1",
                (int(top) - int(rows_cap),),
            )
            if edge is not None:
                cutoff = max(cutoff, math.nextafter(float(edge), math.inf))
    return cutoff


async def prune(
    conn: Any,
    now: float,
    *,
    keep_s: float | None = None,
    rows_cap: int | None = None,
    batch: int | None = None,
    max_batches: int = LOG_PRUNE_MAX_BATCHES,
    budget_s: float = 2.0,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, Any]:
    """Bounded retention for the log, run every tick: age AND row cap, oldest whole ticks first.

    Each batch deletes about ``batch`` rows, whole ticks only, committed on its own, so the write lock is held for one
    batch at a time and other writers get in between; the call stops at ``max_batches`` or once
    ``budget_s`` is spent, and the next tick carries on. Fail-safe like the writer: a failed prune costs
    only disk, never the tick. Answers ``{"deleted", "batches", "done", "cutoff_at"}`` (+ ``error``).
    """
    keep = keep_seconds() if keep_s is None else float(keep_s)
    cap = max_rows() if rows_cap is None else int(rows_cap)
    size = prune_batch() if batch is None else max(1, int(batch))
    out: dict[str, Any] = {"deleted": 0, "batches": 0, "done": False, "cutoff_at": None}
    started = clock()
    try:
        await ensure_schema(conn)
        await conn.commit()
        cutoff = await prune_cutoff(conn, now, keep_s=keep, rows_cap=cap)
        out["cutoff_at"] = cutoff
        while out["batches"] < max(1, int(max_batches)):
            # whole ticks per batch (review 2026-11-11): the batch ends at the tick holding the ``size``-th oldest
            # expired row, so a committed batch never leaves a partial tick for load_tick (a tick larger than
            # ``size`` goes in one batch). Fewer than ``size`` expired rows left: the rest go, and we are done.
            edge = await _scalar(
                conn,
                "SELECT at FROM decision_log WHERE at < ? ORDER BY at LIMIT 1 OFFSET ?",
                (cutoff, size - 1),
            )
            last = edge is None
            cursor = await conn.execute(
                "DELETE FROM decision_log WHERE at < ?" if last else "DELETE FROM decision_log WHERE at <= ?",
                (cutoff if last else float(edge),),
            )
            await conn.commit()
            gone = max(0, int(cursor.rowcount or 0))
            out["deleted"] += gone
            out["batches"] += 1
            if last:
                out["done"] = True
                break
            if clock() - started >= float(budget_s):
                break
            await asyncio.sleep(0)  # let the loop (and any other writer) in between batches
        # what each pruned tick READ goes with it (same cutoff, whole ticks), and every blob no kept tick
        # references (hive.cp.decision_inputs, 2026-11-12)
        from hive.cp import decision_inputs

        inputs_cutoff = cutoff
        if not out["done"]:
            # the log prune stopped at its batch or time budget with expired ticks still kept: their inputs stay
            # with them (S3b, 2026-11-12), so the inputs go only up to the oldest tick the log still holds
            oldest = await _scalar(conn, "SELECT min(at) FROM decision_log")
            if oldest is not None:
                inputs_cutoff = min(cutoff, float(oldest))
        out["inputs_prune"] = await decision_inputs.prune(conn, inputs_cutoff, batch=size, max_batches=max_batches)
    except Exception as exc:  # noqa: BLE001 - a failed prune costs only disk
        out["error"] = f"{type(exc).__name__}: {exc}"[:300]
        with contextlib.suppress(Exception):
            await conn.rollback()
    return out


# ---------------------------------------------------------------------------
# Replay: pure comparison of what a candidate set produced.
# ---------------------------------------------------------------------------


def effects(entries: Iterable[Mapping[str, Any]] | None) -> list[tuple[str, str, str]]:
    """The per-row effect multiset: ``(job_id, rule, action)`` for every job-scoped entry."""
    out = []
    for entry in entries or ():
        if not isinstance(entry, Mapping):
            continue
        job_id = _job_id(entry)
        if not job_id:
            continue  # a summary entry is accounting, not a row's effect
        out.append((job_id, str(entry.get("rule") or ""), str(entry.get("action") or "")))
    return sorted(out)


def same_effects(logged: Iterable[Mapping[str, Any]], replayed: Iterable[Mapping[str, Any]]) -> tuple[bool, str]:
    """Whether a logged tick and its replay answer every row the same way."""
    want, got = Counter(effects(logged)), Counter(effects(replayed))
    if want == got:
        return True, f"{sum(want.values())} per-row effects match"
    missing = sorted((want - got).elements())
    added = sorted((got - want).elements())
    return False, f"missing={missing[:5]} added={added[:5]}"


async def replay(evaluate: Callable[..., Any], tick: Mapping[str, Any]) -> list[dict]:
    """``evaluate(rows, now)`` over the logged candidate set.

    The evaluate closure adapts whichever decide function produced the tick
    (``lambda rows, now: dlq_sweep.decide(conn, rows, now=now)``); a tuple
    answer ``(entries, reason)`` is unwrapped. The result is what a refactored
    sweep must reproduce per :func:`same_effects`.
    """
    out = evaluate(list(tick.get("rows") or ()), tick.get("at"))
    if inspect.isawaitable(out):
        out = await out
    entries = out[0] if isinstance(out, tuple) else out
    return list(entries or ())
