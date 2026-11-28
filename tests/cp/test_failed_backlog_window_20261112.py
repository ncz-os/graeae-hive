"""The failed-row stage sees every failed row, not only the newest 500 jobs (2026-11-12).

Live 07:50Z, after ``relabel_delivered`` shipped: 0 relabel decisions while two
rows the merge port proved (remote tip == evidence commit) stayed failed. Their
latest recorded decisions were hours old -- one the bare ``terminal`` park -- and
neither was in ``GET /v1/jobs?limit=500``: the tick's bus snapshot carried 33 of
the 95 failed rows (10 of the 33 ``delivery_integrity_check_failed`` ones).
``runner._orphan_failure_entry`` decides nothing for a lifecycle row whose bus
row the snapshot does not carry, so every older failed row was never classified,
relabelled, resubmitted or asked about.

Pinned here: the failed backlog is read once per tick (``status=failed``), merged
by id like the review backlog, re-filtered, bounded, and off with
``HIVE_CP_FAILED_BACKLOG=0``; a failed read costs only that backlog; and through
the tick a failed row outside the window is decided by the stage -- with a proving
port, relabelled.
"""

from __future__ import annotations

import asyncio
import copy
import sqlite3
import time

import pytest

from hive.cp import live_mergetrain, orphan_failures, runner
from tests.cp.test_relabel_delivered_20261112 import BASE_SHA, BRANCH, REAL, SHA, Port
from tests.cp.test_runner import _set_mode

FAILED = runner.FAILED_BACKLOG_PATH


def _row(job_id, status="failed", **extra):
    row = {
        "id": job_id,
        "repo": "installer",
        "status": status,
        "kind": "build:zeroclaw",
        "head_branch": f"hv/{job_id}",
        "base_branch": "develop",
        "claimed_model": "coder-model",
        "result": {"failure_reason": "finalizer_error", "error": "finalizer: nothing staged"},
    }
    row.update(extra)
    return row


class _Get:
    """A bus GET double: ``path -> payload``; an Exception value raises; an unknown listing is empty."""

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


@pytest.fixture(autouse=True)
def _fresh_port_state():
    orphan_failures._PROOF_CACHE.clear()
    live_mergetrain.set_port(None)
    yield
    orphan_failures._PROOF_CACHE.clear()
    live_mergetrain.set_port(None)


# ── the read ──────────────────────────────────────────────────────────────


def test_the_failed_backlog_is_one_read_filtered_and_deduplicated_against_the_listings():
    get = _Get(
        {FAILED: {"jobs": [_row("f1"), _row("in-window"), _row("in-review"), _row("not-failed", status="done")]}}
    )
    rows, report = runner.read_failed_backlog(get, [_row("in-window")], [_row("in-review", status="needs-review")])
    assert [r["id"] for r in rows] == ["f1"]
    assert report == {"added": 1, "listed": 4, "errors": []}
    assert get.paths == [FAILED]
    assert FAILED == "/v1/jobs?status=failed&limit=300"


def test_a_failed_backlog_read_that_fails_costs_only_that_backlog():
    get = _Get({FAILED: OSError("bus timed out")})
    rows, report = runner.read_failed_backlog(get, [_row("in-window")])
    assert rows == []
    assert report["added"] == 0 and report["errors"] and "bus timed out" in report["errors"][0]


def test_the_switch(monkeypatch):
    monkeypatch.delenv(runner.FAILED_BACKLOG_ENV, raising=False)
    assert runner.failed_backlog_enabled()
    monkeypatch.setenv(runner.FAILED_BACKLOG_ENV, "0")
    assert not runner.failed_backlog_enabled()


# ── the tick: the stage decides the failed row outside the window ──────────


def _disposition_dry_run(db_path):
    """Every loop is OFF under a bare store: the disposition loop must be switched on to record anything."""

    async def schema():
        async with runner.sqlite_connection(str(db_path)) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()

    asyncio.run(schema())
    _set_mode(str(db_path), "disposition", "dry_run")


def _tick(db_path, base, backlog, now=None):
    return runner.tick(
        connection=runner.sqlite_connection(str(db_path)),
        bus_url="http://bus.invalid",
        fetcher=base,
        backlog_fetcher=backlog,
        hosts_fetcher=lambda *a, **k: {"hosts": []},
        now=now or time.time(),
    )


def _decisions(db_path, job_id):
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute(
            "SELECT rule, action FROM decisions WHERE job_id = ? AND loop = 'disposition' ORDER BY created_at",
            (job_id,),
        ).fetchall()
    finally:
        conn.close()


def _state(db_path, job_id):
    conn = sqlite3.connect(db_path)
    try:
        got = conn.execute("SELECT state FROM lifecycle WHERE job_id = ?", (job_id,)).fetchall()
    finally:
        conn.close()
    return got[0][0] if got else None


def test_the_tick_merges_the_failed_backlog_and_the_stage_decides_the_old_row(tmp_path, monkeypatch):
    monkeypatch.setenv(orphan_failures.PER_TICK_ENV, "10")
    db = tmp_path / "cp.db"
    _disposition_dry_run(db)
    old = _row("old-failed", ended_at=1000.0)
    get = _Get({FAILED: {"jobs": [old]}})
    report = _tick(db, lambda: {"jobs": [_row("in-window", status="queued")]}, get, now=100_000.0)
    assert report["failed_backlog"] == {"added": 1, "listed": 1, "errors": []}
    assert report["jobs"]["count_with_backlog"] == 2
    assert FAILED in get.paths
    assert _state(db, "old-failed") == "closed"
    rules = _decisions(db, "old-failed")
    assert rules, "the old failed row got no disposition decision at all"
    assert all(rule != "terminal" for rule, _action in rules), rules
    # the stage's own decision, a v2 rule, or the stage's question as the decision logic escalates it
    # (``decision_logic:failed_row_needs_human``, a finalizer_error is a question): never the bare park
    assert any(rule.startswith(("orphan_failure:", "R", "decision_logic:failed_row")) for rule, _action in rules), rules


def test_with_the_backlog_off_the_old_row_is_not_seen(tmp_path, monkeypatch):
    monkeypatch.setenv(runner.FAILED_BACKLOG_ENV, "0")
    db = tmp_path / "cp.db"
    get = _Get({FAILED: {"jobs": [_row("old-failed")]}})
    report = _tick(db, lambda: {"jobs": []}, get, now=100_000.0)
    assert report["failed_backlog"] == {"skipped": "disabled"}
    assert FAILED not in get.paths
    assert _state(db, "old-failed") is None


def test_a_failed_backlog_read_error_does_not_stop_the_tick(tmp_path):
    db = tmp_path / "cp.db"
    get = _Get({FAILED: OSError("bus timed out")})
    report = _tick(db, lambda: {"jobs": [_row("in-window", status="queued")]}, get, now=100_000.0)
    assert report["failed_backlog"]["added"] == 0 and report["failed_backlog"]["errors"]
    assert _state(db, "in-window") is not None


def test_a_proven_false_integrity_row_outside_the_window_is_relabelled_through_the_tick(tmp_path, monkeypatch):
    """The live 07:50Z case: the row is older than the window, the port proves it, the stage relabels it."""
    monkeypatch.setenv("HIVE_CP_SUPERSEDED_FROM_PORT", "1")
    port = Port({BRANCH: SHA}, {(BASE_SHA, SHA)})
    live_mergetrain.set_port(port)
    db = tmp_path / "cp.db"
    _disposition_dry_run(db)
    real = copy.deepcopy(REAL)
    get = _Get({FAILED: {"jobs": [real]}})
    now = float(real["ended_at"]) + 7200.0
    report = _tick(db, lambda: {"jobs": [_row("in-window", status="queued")]}, get, now=now)
    assert report["failed_backlog"]["added"] == 1
    rules = _decisions(db, real["id"])
    assert ("orphan_failure:false_integrity_failure:relabel", "relabel_delivered") in rules, rules
    assert port.reads >= 2  # the proof's two reads (the tick's unmerged check reads the same port too)
