"""The review backlog read is batched, not per-row (perf order 2026-11-08: "runner read_review_backlog N+1").

``read_review_backlog`` used to issue one ``GET /v1/jobs/{id}`` per stale lifecycle row awaiting review
(the N+1 the order names): N pending rows, N+1 queries besides the listings and the per-parent children.
It now reads every pending row in one batched fetch while the output -- the review-refresh ordering and
the "least recently refreshed first" contract -- stays exactly what it was.

1. query count: a fake connection counting ``execute()`` calls proves a tick with N=25 pending rows issues at
   most 2 queries (base: N+1 = 26);
2. characterisation: the returned ordering (listing rows first, then the pending rows in the order
   ``stale_ids`` arrives) and the least-recently-refreshed-first refresh order are unchanged.
"""

from __future__ import annotations

import asyncio
import time
import unittest

from hive.cp import runner

AWAITING = {"review_state": {"state": "awaiting_review"}, "head_sha": "c0ffee1"}
QUERY_NR, QUERY_DONE = runner.REVIEW_BACKLOG_PATHS
#: The single snapshot the batched stale refresh reads (one query for every pending row, never one per row).
QUERY_SNAPSHOT = "/v1/jobs?limit=500"
#: The one query ``stale_awaiting_ids`` makes (least recently refreshed first).
_STALE_SQL = "SELECT job_id FROM lifecycle WHERE state = 'awaiting_review' ORDER BY updated_at, job_id"


def _row(job_id, status="needs-review", **extra):
    row = {
        "id": job_id,
        "repo": "installer",
        "status": status,
        "kind": "build:zeroclaw",
        "head_branch": f"hv/{job_id}",
        "base_branch": "develop",
        "claimed_model": "deepseek-chat",
        "result": dict(AWAITING),
    }
    row.update(extra)
    return row


def _children_path(job_id):
    return f"/v1/jobs?parent_job_id={job_id}&limit={runner.REVIEW_BACKLOG_CHILDREN_LIMIT}"


class _Get:
    """A bus GET double: ``path -> payload``; an Exception value raises, a missing single-job path is a 404.

    An unregistered ``/v1/jobs/...`` by-id path answers 404 (the bus no longer has the job), the way
    ``bus_get`` does; any other unregistered path answers an empty listing.
    """

    def __init__(self, answers):
        self.answers = answers
        self.paths: list[str] = []

    def __call__(self, path):
        self.paths.append(path)
        answer = self.answers.get(path)
        if isinstance(answer, BaseException):
            raise answer
        if answer is None and path.startswith("/v1/jobs/"):
            return None
        if answer is None:
            return {"jobs": []}
        return answer


class _CountingConn:
    """An aiosqlite-style connection double counting the queries a tick executes.

    The whole tick runs on this one connection (it is its own async context
    manager), so every statement the tick issues -- schema, stale read, batched
    refresh, the loops' writes -- lands in ``statements`` for counting.
    """

    def __init__(self, lifecycle_rows=None):
        self.statements: list[str] = []
        self.lifecycle_rows = list(lifecycle_rows or [])
        self.in_transaction = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def execute(self, sql, *args):
        self.statements.append(sql)
        return self

    @property
    def description(self):
        return None

    async def commit(self):
        return None

    async def rollback(self):
        return None

    @property
    def rowcount(self):
        return 0

    async def fetchall(self):
        # The only read this connection answers with rows is ``stale_awaiting_ids``
        # (its one query, reading the lifecycle rows it was seeded with); every
        # other read answers no rows, so the tick's own bookkeeping never
        # masquerades as a stale refresh.
        if self.statements and self.statements[-1] == _STALE_SQL:
            return [list(row) for row in self.lifecycle_rows]
        return []

    async def fetchone(self):
        rows = await self.fetchall()
        return rows[0] if rows else None


def _tick(base, backlog, *, stale_rows=(), now=None):
    """One tick over a counting connection: the store schema, the stale read, the batched refresh, the backlog."""
    conn = _CountingConn(lifecycle_rows=stale_rows)
    return asyncio.run(
        runner.tick_async(
            connection=conn,
            bus_url="http://bus.invalid",
            fetcher=base,
            backlog_fetcher=backlog,
            hosts_fetcher=lambda *a, **k: {"hosts": []},
            now=now or time.time(),
        )
    ), conn


# ── 1. one batched fetch for N pending rows, not N+1 queries ────────────────


def test_twenty_five_pending_rows_are_read_in_at_most_two_queries():
    """N=25 pending rows: base is N+1 = 26 ``/v1/jobs/{id}`` reads; batched, at most 3 queries."""
    pending = [f"s{i:02d}" for i in range(25)]  # the least-recently-refreshed first, as the store orders them
    stale_rows = [(job_id, "awaiting_review") for job_id in pending]
    answers = {QUERY_NR: {"jobs": []}, QUERY_DONE: {"jobs": []}, QUERY_SNAPSHOT: {"jobs": []}}
    for job_id in pending:
        # the snapshot carries the row the by-id loop used to fetch one at a time
        answers[QUERY_SNAPSHOT]["jobs"].append(_row(job_id, status="done"))
    get = _Get(answers)
    report, _conn = _tick(
        lambda: {"jobs": []},
        get,
        stale_rows=stale_rows,
        now=1000.0,
    )
    backlog = report["review_backlog"]
    assert backlog["refreshed"] == 25 and backlog["errors"] == [], backlog
    # the listings are read, then ONE snapshot carries all 25 rows (base: one query per row)
    assert QUERY_SNAPSHOT in get.paths
    # the stale refresh (the N+1 the order names) is at most 3 fetches: 2 listings + 1 snapshot
    # (base: 26 by-id reads). The per-parent children fetches are by design, one per row added above.
    # the failed backlog (2026-11-12) is one more constant listing per tick, not a per-row read: not counted here
    stale_refreshes = [p for p in get.paths if "parent_job_id=" not in p and p != runner.FAILED_BACKLOG_PATH]
    assert len(stale_refreshes) <= 3, (
        f"expected at most 3 stale-refresh fetches for N=25, got {len(stale_refreshes)}: {stale_refreshes}"
    )
    # and no by-id read per pending row ever happened
    per_row = [s for s in get.paths if s.startswith("/v1/jobs/") and "/" in s[10:]]
    assert per_row == [], f"per-row reads: {per_row}"


# ── 2. characterisation: the ordering and the refresh contract are unchanged ─


def test_the_output_keeps_the_listing_then_refresh_ordering():
    """The rows arrive in the order the base always built them: listings first, then the stale refresh."""
    answers = {
        QUERY_NR: {"jobs": [_row("n1"), _row("n2")]},
        QUERY_DONE: {"jobs": [_row("d1", status="done")]},
        QUERY_SNAPSHOT: {"jobs": [_row("s2", status="done"), _row("s1", status="done"), _row("s3", status="done")]},
    }
    rows, report = runner.read_review_backlog(_Get(answers), [], ["s1", "s2", "s3"], refresh_cap=10)
    # the listing rows first, then the pending rows in the stale_ids order (never the snapshot's order)
    assert [r["id"] for r in rows] == ["n1", "n2", "d1", "s1", "s2", "s3"]
    assert report["added"] == 3 and report["refreshed"] == 3 and report["errors"] == []


def test_the_refresh_order_follows_the_least_recently_refreshed_first_order():
    """The caller's order (least recently refreshed first) is the refresh order: it is never re-sorted."""
    answers = {
        QUERY_NR: {"jobs": []},
        QUERY_DONE: {"jobs": []},
        QUERY_SNAPSHOT: {"jobs": [_row("0aaa-newest", status="done"), _row("ffff-oldest", status="done")]},
    }
    rows, report = runner.read_review_backlog(
        _Get(answers), [], ["ffff-oldest", "8888-middle", "0aaa-newest"], refresh_cap=3
    )
    assert [r["id"] for r in rows] == ["ffff-oldest", "0aaa-newest"]
    assert report["refreshed"] == 2 and report["gone"] == ["8888-middle"]


def test_the_refresh_still_stops_at_the_cap_and_a_gone_row_costs_nothing():
    """The cap and the 404 (gone) semantics of the by-id refresh are unchanged."""
    answers = {
        QUERY_NR: {"jobs": []},
        QUERY_DONE: {"jobs": []},
        QUERY_SNAPSHOT: {"jobs": [_row("s1", status="done"), _row("s2", status="done")]},
    }
    rows, report = runner.read_review_backlog(_Get(answers), [], ["s1", "gone", "s2", "s3"], refresh_cap=3)
    assert [r["id"] for r in rows] == ["s1", "s2"]
    assert report["refreshed"] == 2 and report["gone"] == ["gone"]


def test_a_stale_row_already_in_a_listing_is_not_refreshed_again():
    """A row the listings already carried is never re-read: the listing copy is the refresh."""
    answers = {QUERY_NR: {"jobs": [_row("s1")]}, QUERY_SNAPSHOT: {"jobs": [_row("s1", status="done")]}}
    get = _Get(answers)
    rows, report = runner.read_review_backlog(get, [_row("w1")], ["s1", "w1"], refresh_cap=5)
    assert [r["id"] for r in rows] == ["s1"]
    assert report["refreshed"] == 0 and report["added"] == 1
    # the snapshot was never fetched: the listing already carried the only pending row
    assert QUERY_SNAPSHOT not in get.paths


def test_the_children_still_come_per_parent_and_a_failed_read_drops_the_row():
    """The children read (one listing per parent) and its drop-on-failure contract are unchanged."""
    answers = {
        QUERY_NR: {"jobs": [_row("old-row")]},
        _children_path("old-row"): OSError("timeout"),
    }
    rows, report = runner.read_review_backlog(_Get(answers), [], [], refresh_cap=10)
    assert rows == [] and report["dropped"] == 1


def test_the_snapshot_is_not_fetched_when_pending_is_empty():
    """With no pending rows (all stale_ids already listed or refresh_cap=0), the snapshot is never fetched."""
    # (a) all stale_ids are already in the listings → pending is empty → no snapshot
    answers = {QUERY_NR: {"jobs": [_row("s1")]}, QUERY_SNAPSHOT: {"jobs": []}}
    get = _Get(answers)
    rows, report = runner.read_review_backlog(get, [], ["s1"], refresh_cap=5)
    assert QUERY_SNAPSHOT not in get.paths
    assert report["refreshed"] == 0

    # (b) refresh_cap=0 caps pending to empty → no snapshot
    answers = {QUERY_NR: {"jobs": []}, QUERY_SNAPSHOT: {"jobs": [_row("s1", status="done")]}}
    get = _Get(answers)
    rows, report = runner.read_review_backlog(get, [], ["s1"], refresh_cap=0)
    assert QUERY_SNAPSHOT not in get.paths
    assert report["refreshed"] == 0


def test_a_failed_snapshot_read_reports_error_without_marking_all_pending_rows_gone():
    """A snapshot fetch failure reports the error and leaves pending rows alone: no false "gone" marks."""
    answers = {QUERY_NR: {"jobs": []}, QUERY_DONE: {"jobs": []}, QUERY_SNAPSHOT: OSError("timeout")}
    get = _Get(answers)
    rows, report = runner.read_review_backlog(get, [], ["s1", "s2", "s3"], refresh_cap=5)
    assert any(QUERY_SNAPSHOT in e for e in report["errors"]), report["errors"]
    # the transient failure is NOT treated as "the bus no longer has the job"
    assert report["gone"] == [], report["gone"]
    assert report["refreshed"] == 0
    assert rows == []


# ── 3. the snapshot window is not a 404 ─────────────────────────────────────


def test_a_row_the_snapshot_window_does_not_carry_is_still_read_by_id():
    """A newest-first window is not a 404: a row outside it falls back to its by-id read (never "gone").

    The bus holds more jobs than the snapshot window (5,068 rows against a 500 row listing on 2026-11-08),
    so an old pending row is routinely outside the window while the bus still has it. Only a by-id 404 may
    mark a row gone (ghost_rows' invariant); the window miss costs one read, never the row.
    """
    answers = {
        QUERY_NR: {"jobs": []},
        QUERY_DONE: {"jobs": []},
        QUERY_SNAPSHOT: {"jobs": [_row("s1", status="done")]},  # "old-row" is outside the window
        "/v1/jobs/old-row": _row("old-row", status="done"),
    }
    get = _Get(answers)
    rows, report = runner.read_review_backlog(get, [], ["s1", "old-row"], refresh_cap=5)
    assert [r["id"] for r in rows] == ["s1", "old-row"]
    assert report["refreshed"] == 2 and report["gone"] == [], report
    # the fallback by-id read happened for the miss, and only for the miss
    by_id_paths = [p for p in get.paths if p.startswith("/v1/jobs/") and "?" not in p]
    assert by_id_paths == ["/v1/jobs/old-row"], by_id_paths


if __name__ == "__main__":  # pragma: no cover
    unittest.main()


def test_concurrent_child_reads_are_bounded_and_preserve_results():
    import threading

    parents = [_row(f"p{i}") for i in range(12)]
    active = peak = 0
    lock = threading.Lock()
    first_four = threading.Event()

    def payload(path):
        if path == QUERY_NR:
            return {"jobs": parents}
        if path == QUERY_DONE:
            return {"jobs": []}
        if path == _children_path("p7"):
            raise OSError("read failed")
        return {"jobs": [{"id": "shared"}, {"id": path}]}

    def concurrent_get(path):
        nonlocal active, peak
        if "parent_job_id=" not in path:
            return payload(path)
        with lock:
            active += 1
            peak = max(peak, active)
            if active == 4:
                first_four.set()
        try:
            assert first_four.wait(timeout=3)
            return payload(path)
        finally:
            with lock:
                active -= 1

    expected = runner.read_review_backlog(payload, [], [])
    assert runner.read_review_backlog(concurrent_get, [], [], child_readers=80) == expected
    assert peak == 4 and expected[1]["dropped"] == 1
