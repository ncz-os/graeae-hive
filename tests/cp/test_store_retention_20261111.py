"""Bounded control-plane store retention (2026-11-11).

Live: PYTHIA ``/srv/agent-bus/cp.db`` reached 18.7 GB with 8.1 M decision_log
rows written in 15 hours (~13 M a day) while the runner warned "decisions
pruning may be behind". The runner pruned only ``decisions``; nothing ever
called :func:`hive.cp.decision_log.purge`. These pin: the tick prunes the log
(age AND row cap, whole ticks), every DELETE batch commits on its own so other
writers get the lock between batches, a call is bounded by batches and time,
the decisions row cap never takes the 48 h the refresh/verification caps
count, and the incremental vacuum only runs on an INCREMENTAL store.
"""

from __future__ import annotations

import asyncio
import sqlite3

import pytest

from hive.cp import decision_log, runner

NOW = 1_794_400_000.0


def _entries(n, job="j"):
    return [{"job_id": f"{job}{i}", "rule": "r", "action": "wait", "tier": "automatic"} for i in range(n)]


async def _log(conn, ticks):
    """``ticks`` = [(tick_id, at, n_entries)], written oldest first like the runner."""
    for tick_id, at, n in ticks:
        await decision_log.record_tick(conn, "triage", [], _entries(n, tick_id), now=at, tick_id=tick_id)


def _count(path, sql="SELECT count(*) FROM decision_log"):
    conn = sqlite3.connect(path)
    try:
        return conn.execute(sql).fetchone()[0]
    finally:
        conn.close()


def _ticks(path):
    conn = sqlite3.connect(path)
    try:
        return dict(conn.execute("SELECT tick_id, count(*) FROM decision_log GROUP BY tick_id").fetchall())
    finally:
        conn.close()


def test_the_row_cap_drops_the_oldest_whole_ticks(tmp_path):
    path = str(tmp_path / "cp.db")

    async def scenario():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            # all inside the age window: only the row cap can drop anything
            await _log(conn, [(f"t{i}", NOW - 600 + i, 7) for i in range(10)])
            return await decision_log.prune(conn, NOW, keep_s=48 * 3600.0, rows_cap=20, batch=1000)

    out = asyncio.run(scenario())
    kept = _ticks(path)
    assert out["done"] is True and out["deleted"] == 70 - sum(kept.values())
    assert sum(kept.values()) <= 20, "never more than the cap"
    assert set(kept) == {"t8", "t9"}, "the newest ticks are kept"
    assert all(n == 7 for n in kept.values()), "a kept tick is complete: the replay harness loads whole ticks"


def test_the_age_bound_still_applies_under_the_cap(tmp_path):
    path = str(tmp_path / "cp.db")

    async def scenario():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await _log(conn, [("old", NOW - 50 * 3600.0, 3), ("fresh", NOW, 3)])
            return await decision_log.prune(conn, NOW, keep_s=48 * 3600.0, rows_cap=1000)

    out = asyncio.run(scenario())
    assert out["deleted"] == 3 and _ticks(path) == {"fresh": 3}


def test_a_call_is_bounded_by_batches_and_carries_on_next_tick(tmp_path):
    path = str(tmp_path / "cp.db")

    async def scenario():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await _log(conn, [(f"old{i}", NOW - 50 * 3600.0 + i, 10) for i in range(10)] + [("fresh", NOW, 5)])
            first = await decision_log.prune(conn, NOW, keep_s=48 * 3600.0, rows_cap=0, batch=10, max_batches=3)
            rest = await decision_log.prune(conn, NOW, keep_s=48 * 3600.0, rows_cap=0, batch=10, max_batches=100)
            return first, rest

    first, rest = asyncio.run(scenario())
    assert first == {**first, "deleted": 30, "batches": 3, "done": False}
    assert rest["deleted"] == 70 and rest["done"] is True
    assert _ticks(path) == {"fresh": 5}


def test_every_batch_commits_so_another_writer_gets_the_lock_in_between(tmp_path):
    """The prune never holds the write lock across batches: between two batches a second connection writes
    with a zero busy timeout (it would raise ``database is locked`` if a transaction were still open)."""
    path = str(tmp_path / "cp.db")
    wrote = []

    def clock():
        other = sqlite3.connect(path, timeout=0)
        try:
            other.execute("CREATE TABLE IF NOT EXISTS probe (x)")
            other.execute("INSERT INTO probe VALUES (1)")
            other.commit()
            wrote.append(True)
        finally:
            other.close()
        return 0.0

    async def scenario():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await _log(conn, [(f"old{i}", NOW - 50 * 3600.0 + i, 10) for i in range(4)])
            return await decision_log.prune(
                conn, NOW, keep_s=48 * 3600.0, rows_cap=0, batch=10, max_batches=10, budget_s=100.0, clock=clock
            )

    out = asyncio.run(scenario())
    assert out["deleted"] == 40 and out["done"] is True
    assert len(wrote) >= 4, "the other writer got in after every full batch"


def test_the_time_budget_stops_the_call(tmp_path):
    path = str(tmp_path / "cp.db")
    ticks = iter([0.0, 5.0, 10.0, 15.0])

    async def scenario():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await _log(conn, [(f"old{i}", NOW - 50 * 3600.0 + i, 10) for i in range(5)])
            return await decision_log.prune(
                conn, NOW, keep_s=48 * 3600.0, rows_cap=0, batch=10, budget_s=2.0, clock=lambda: next(ticks)
            )

    out = asyncio.run(scenario())
    assert out["batches"] == 1 and out["deleted"] == 10 and out["done"] is False


def test_a_broken_store_never_fails_the_prune(tmp_path):
    class Broken:
        async def execute(self, *a, **k):
            raise sqlite3.OperationalError("disk I/O error")

        async def commit(self):
            return None

        async def rollback(self):
            return None

    out = asyncio.run(decision_log.prune(Broken(), NOW))
    assert out["deleted"] == 0 and "disk I/O error" in out["error"]


@pytest.mark.parametrize(
    ("env", "hours", "rows", "batch"),
    [
        ({}, 48.0, decision_log.DEFAULT_LOG_MAX_ROWS, decision_log.DEFAULT_LOG_PRUNE_BATCH),
        (
            {
                "HIVE_CP_DECISION_LOG_KEEP_HOURS": "6",
                "HIVE_CP_DECISION_LOG_MAX_ROWS": "1e6",
                "HIVE_CP_DECISION_LOG_PRUNE_BATCH": "500",
            },
            6.0,
            1_000_000,
            500,
        ),
        (
            {"HIVE_CP_DECISION_LOG_KEEP_HOURS": "0", "HIVE_CP_DECISION_LOG_MAX_ROWS": "x"},
            48.0,
            decision_log.DEFAULT_LOG_MAX_ROWS,
            10_000,
        ),
        (
            {"HIVE_CP_DECISION_LOG_KEEP_HOURS": "inf", "HIVE_CP_DECISION_LOG_MAX_ROWS": "-5"},
            48.0,
            decision_log.DEFAULT_LOG_MAX_ROWS,
            10_000,
        ),
    ],
)
def test_the_log_retention_knobs(env, hours, rows, batch):
    assert decision_log.keep_seconds(env) == hours * 3600.0
    assert decision_log.max_rows(env) == rows
    assert decision_log.prune_batch(env) == batch


# ---- the runner's tick housekeeping -------------------------------------------------------------------


def _insert_decisions(path, stamps):
    conn = sqlite3.connect(path)
    try:
        conn.executemany(
            "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at)"
            " VALUES (?, 'j', 'disposition', 'r', 'wait', 'automatic', 'dry_run', '{}', '{}', ?)",
            [(f"d{i}", at) for i, at in enumerate(stamps)],
        )
        conn.commit()
    finally:
        conn.close()


def test_the_tick_housekeeping_prunes_the_decision_log(tmp_path):
    """The regression: before 2026-11-11 the tick pruned decisions only and the log grew without bound."""
    path = str(tmp_path / "cp.db")

    async def scenario():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await _log(conn, [("old", NOW - 50 * 3600.0, 4), ("fresh", NOW, 2)])
            return await runner._store_housekeeping(conn, now=NOW)

    out = asyncio.run(scenario())
    assert out["decision_log_pruned"] == 4 and _ticks(path) == {"fresh": 2}
    assert out["decision_log_prune"]["done"] is True


def test_the_decisions_row_cap_never_takes_the_last_48_hours(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")

    async def init():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()

    asyncio.run(init())
    old = [NOW - 72 * 3600.0 + i for i in range(30)]  # inside the 7-day window, outside 48 h
    recent = [NOW - 3600.0 + i for i in range(30)]  # the refresh cap counts these
    _insert_decisions(path, old + recent)
    monkeypatch.setenv(runner.DECISIONS_MAX_ROWS_ENV, "10")

    async def housekeeping():
        async with runner.sqlite_connection(path) as conn:
            return await runner._store_housekeeping(conn, now=NOW)

    out = asyncio.run(housekeeping())
    assert out["pruned"] == 30, "the cap takes the old rows"
    assert _count(path, "SELECT count(*) FROM decisions") == 30
    assert _count(path, "SELECT min(created_at) FROM decisions") >= NOW - 3600.0, "the last 48 h stay whole"


def test_the_decisions_row_cap_trims_the_oldest_beyond_the_floor(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")

    async def init():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()

    asyncio.run(init())
    _insert_decisions(path, [NOW - 100 * 3600.0 + i for i in range(40)])
    monkeypatch.setenv(runner.DECISIONS_MAX_ROWS_ENV, "15")

    async def housekeeping():
        async with runner.sqlite_connection(path) as conn:
            return await runner._store_housekeeping(conn, now=NOW)

    asyncio.run(housekeeping())
    assert _count(path, "SELECT count(*) FROM decisions") == 15
    assert (
        _count(path, "SELECT min(id) FROM decisions WHERE created_at = (SELECT min(created_at) FROM decisions)")
        == "d25"
    )


def test_the_decisions_prune_runs_several_committed_batches_in_one_tick(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")

    async def init():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()

    asyncio.run(init())
    _insert_decisions(path, [NOW - 10 * 86400.0 + i for i in range(25)])
    monkeypatch.setattr(runner, "DECISIONS_PRUNE_BATCH", 10)

    async def housekeeping():
        async with runner.sqlite_connection(path) as conn:
            return await runner.prune_decisions_bounded(conn, now=NOW, deadline=float("inf"), batch=10)

    out = asyncio.run(housekeeping())
    assert out == {**out, "deleted": 25, "batches": 3, "done": True}
    assert _count(path, "SELECT count(*) FROM decisions") == 0


def test_the_size_report_counts_the_pages_pruning_freed(tmp_path):
    path = str(tmp_path / "cp.db")

    async def scenario():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await _log(conn, [("old", NOW - 50 * 3600.0, 400)])
            before = await runner.check_store_size(conn, now=NOW, threshold=1)
            await runner._store_housekeeping(conn, now=NOW)
            after = await runner.check_store_size(conn, now=NOW, threshold=1)
            return before, after

    before, after = asyncio.run(scenario())
    assert after["bytes"] == before["bytes"], "a DELETE never shrinks the file"
    assert after["free_bytes"] > before["free_bytes"], "the freed pages are reported"


# ---- incremental vacuum: only on an INCREMENTAL store ----------------------------------------------------


def _filled(path, *, incremental):
    conn = sqlite3.connect(path)
    try:
        if incremental:
            conn.execute("PRAGMA auto_vacuum = INCREMENTAL")
        conn.execute("CREATE TABLE junk (x TEXT)")
        conn.executemany("INSERT INTO junk VALUES (?)", [("x" * 2000,) for _ in range(500)])
        conn.commit()
        conn.execute("DELETE FROM junk")
        conn.commit()
        return conn.execute("PRAGMA freelist_count").fetchone()[0]
    finally:
        conn.close()


def test_the_incremental_vacuum_returns_free_pages_beyond_the_slack(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")
    free = _filled(path, incremental=True)
    monkeypatch.setattr(runner, "STORE_FREE_SLACK_PAGES", 10)

    async def scenario():
        async with runner.sqlite_connection(path) as conn:
            return await runner.incremental_vacuum(conn, pages=100)

    out = asyncio.run(scenario())
    assert out["auto_vacuum"] == 2 and out["vacuumed_pages"] == 100
    assert _count(path, "PRAGMA freelist_count") == free - 100


def test_the_incremental_vacuum_is_a_no_op_on_a_store_without_it(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")
    free = _filled(path, incremental=False)
    monkeypatch.setattr(runner, "STORE_FREE_SLACK_PAGES", 0)

    async def scenario():
        async with runner.sqlite_connection(path) as conn:
            return await runner.incremental_vacuum(conn)

    out = asyncio.run(scenario())
    assert out["auto_vacuum"] == 0 and out["vacuumed_pages"] == 0
    assert _count(path, "PRAGMA freelist_count") == free


def test_the_log_row_cap_is_a_ceiling_with_rowid_gaps(tmp_path):
    path = str(tmp_path / "cp.db")

    async def scenario():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await _log(conn, [(f"t{i}", NOW - 600 + i, 5) for i in range(10)])
            await conn.execute("DELETE FROM decision_log WHERE tick_id = 't7'")
            await conn.commit()
            return await decision_log.prune(conn, NOW, keep_s=48 * 3600.0, rows_cap=20, batch=1000)

    asyncio.run(scenario())
    kept = _ticks(path)
    assert sum(kept.values()) <= 20 and "t9" in kept and all(n == 5 for n in kept.values())


def test_a_batch_never_commits_a_partial_tick(tmp_path):
    """Review 2026-11-11: a tick larger than the batch, or one straddling the batch edge, goes whole."""
    path = str(tmp_path / "cp.db")
    seen = []

    def clock():
        seen.append(_ticks(path))  # what another reader sees after each committed batch
        return 0.0

    async def scenario():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            sizes = [7, 25, 3, 9]  # the second tick is bigger than the batch; the others straddle edges
            ticks = [(f"old{i}", NOW - 50 * 3600.0 + i, n) for i, n in enumerate(sizes)]
            await _log(conn, ticks + [("fresh", NOW, 4)])
            return await decision_log.prune(
                conn, NOW, keep_s=48 * 3600.0, rows_cap=0, batch=10, budget_s=100.0, clock=clock
            )

    out = asyncio.run(scenario())
    assert out["done"] is True and out["deleted"] == 44 and _ticks(path) == {"fresh": 4}
    full = {"old0": 7, "old1": 25, "old2": 3, "old3": 9, "fresh": 4}
    assert len(seen) >= 2, "more than one committed batch was observed"
    for snapshot in seen:
        assert all(full[tick] == n for tick, n in snapshot.items()), f"a partial tick was visible: {snapshot}"


# ---- lifecycle_transitions: the trigger-written state log had no retention at all ------------------------


def _insert_transitions(path, rows):
    conn = sqlite3.connect(path)
    try:
        conn.executemany(
            "INSERT INTO lifecycle_transitions (job_id, from_state, to_state, at) VALUES (?, ?, ?, ?)", rows
        )
        conn.commit()
    finally:
        conn.close()


def test_the_tick_housekeeping_prunes_old_lifecycle_transitions(tmp_path):
    """Before 2026-11-11 nothing deleted a transition row; the only reader looks back 26 h."""
    path = str(tmp_path / "cp.db")

    async def init():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()

    asyncio.run(init())
    _insert_transitions(
        path,
        [
            ("old", None, "queued", NOW - 40 * 86400.0),
            ("old", "queued", "authoring", NOW - 39 * 86400.0),
            ("fresh", None, "queued", NOW - 2 * 86400.0),
            ("fresh", "queued", "merge_ready", NOW - 3600.0),
        ],
    )

    async def housekeeping():
        async with runner.sqlite_connection(path) as conn:
            return await runner._store_housekeeping(conn, now=NOW)

    out = asyncio.run(housekeeping())
    assert out["transitions_prune"] == {**out["transitions_prune"], "deleted": 2, "done": True}
    assert _count(path, "SELECT count(DISTINCT job_id) FROM lifecycle_transitions") == 1
    assert _count(path, "SELECT min(at) FROM lifecycle_transitions") == NOW - 2 * 86400.0


def test_the_transitions_prune_runs_committed_batches_and_stops_at_the_deadline(tmp_path):
    path = str(tmp_path / "cp.db")

    async def init():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()

    asyncio.run(init())
    _insert_transitions(path, [(f"j{i}", None, "queued", NOW - 40 * 86400.0 + i) for i in range(25)])
    ticks = iter([10.0, 20.0, 30.0])  # the clock is read after each full batch

    async def first():
        async with runner.sqlite_connection(path) as conn:
            return await runner.prune_transitions_bounded(
                conn, now=NOW, deadline=5.0, clock=lambda: next(ticks), batch=10
            )

    out = asyncio.run(first())
    assert out == {**out, "deleted": 10, "batches": 1, "done": False}, "the deadline stops the call"
    assert _count(path, "SELECT count(*) FROM lifecycle_transitions") == 15

    async def rest():
        async with runner.sqlite_connection(path) as conn:
            return await runner.prune_transitions_bounded(conn, now=NOW, deadline=float("inf"), batch=10)

    out = asyncio.run(rest())
    assert out == {**out, "deleted": 15, "batches": 2, "done": True}
    assert _count(path, "SELECT count(*) FROM lifecycle_transitions") == 0


@pytest.mark.parametrize(
    ("env", "days"),
    [({}, 30.0), ({"HIVE_CP_TRANSITIONS_KEEP_DAYS": "7"}, 7.0), ({"HIVE_CP_TRANSITIONS_KEEP_DAYS": "-1"}, 30.0)],
)
def test_the_transitions_retention_knob(env, days):
    assert runner.transitions_keep_days(env) == days
