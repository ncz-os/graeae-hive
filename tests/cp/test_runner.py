"""The control-plane loop runner (``python -m hive.cp.runner``).

A fake bus over real HTTP (``http.server``) serves the nine frozen merge_ready
rows from ``tests/cp/fixtures/merge_ready_frozen.json`` plus a handful of
failed and needs-review rows. Every request the runner makes is logged, so the
tests can prove it never writes to the bus (no non-GET request).

Covered: the status->state backfill, ``off`` writes nothing but its heartbeat,
``dry_run`` records the expected decisions and changes nothing, the per-hour
budget, the heartbeat, and that a second tick records no second decision for
the same (loop, job, action) while a new action does get a new record.

The store is injected: ``runner.tick(..., connection=...)`` takes the
``cp_connection()`` context manager, so the tests use a plain SQLite factory
on a temp file instead of the local shim.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

from hive.cp import runner
from hive.cp.lifecycle import DDL
from hive.cp.merge_lanes import Lane, sync_lanes

FIXTURE = Path(__file__).parent / "fixtures" / "merge_ready_frozen.json"
NOW = 1_800_000_000.0


def frozen_merge_ready() -> list[dict]:
    """The nine frozen rows as bus job rows (status/review marker added)."""
    return [
        {
            **row,
            "status": "needs-review",
            "result": {"review_state": {"state": "approved_mergeable"}},
        }
        for row in json.loads(FIXTURE.read_text())["rows"]
    ]


EXTRA_ROWS = [
    {
        "id": "f1",
        "repo": "worker",
        "base_branch": "deploy/integrate-20261017",
        "status": "failed",
        "head_branch": "hv/f1",
        "result": {"error": "boom"},
    },
    {
        "id": "f2",
        "repo": "worker",
        "base_branch": "deploy/integrate-20261017",
        "status": "failed_completion",
        "head_branch": "hv/f2",
    },
    {
        "id": "nr1",
        "repo": "installer",
        "base_branch": "develop",
        "status": "needs-review",
        # a delivered head and its author: a review needs both to pick a route
        "head_branch": "hv/nr1",
        "head_sha": "c0ffee1",
        "claimed_model": "deepseek-chat",
        "review_rounds": 1,
        "review_wait_min": 400,
    },
]


def bus_rows() -> list[dict]:
    rows = frozen_merge_ready() + [dict(row) for row in EXTRA_ROWS]
    for row in rows:
        row.setdefault("submitter", "operator")
    return rows


def _lane_tier(db, lane: str) -> str:
    """The merge tier for a lane: ``apply=true`` merges automatically, else it needs approval."""
    apply = _query(db, "SELECT apply FROM merge_lanes WHERE name = ?", (lane,))[0][0]
    return "automatic" if apply else "needs_approval"


def delete_job_rows(conn) -> None:
    """Drop the bus ``jobs`` table: the runner must not read it (the bus is HTTP-only)."""
    conn.execute("DROP TABLE IF EXISTS jobs")


class FakeBus:
    """A read-only HTTP bus: ``GET /v1/jobs`` answers the seeded rows."""

    def __init__(self, rows: list[dict]):
        self.rows = rows
        self.requests: list[tuple[str, str]] = []
        bus = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802 - http.server API
                parsed = urlparse(self.path)
                bus.requests.append(("GET", parsed.path))
                if parsed.path != "/v1/jobs":
                    self.send_response(404)
                    self.end_headers()
                    return
                limit = int(parse_qs(parsed.query).get("limit", ["100"])[0])
                payload = json.dumps({"count": len(bus.rows[:limit]), "jobs": bus.rows[:limit]}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def _refuse_write(self):
                bus.requests.append((self.command, urlparse(self.path).path))
                self.send_response(405)
                self.end_headers()

            do_POST = do_PUT = do_PATCH = do_DELETE = _refuse_write  # noqa: N815 - http.server API

            def log_message(self, *_args):  # keep test output clean
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self) -> FakeBus:
        self.thread.start()
        return self

    def __exit__(self, *_exc) -> None:
        self.server.shutdown()
        self.server.server_close()

    @property
    def writes(self) -> list[tuple[str, str]]:
        return [r for r in self.requests if r[0] != "GET"]


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "cp.db"
    conn = sqlite3.connect(path)
    conn.executescript(DDL)
    delete_job_rows(conn)
    sync_lanes(
        conn,
        {
            "kernel": Lane("kernel", "main", ("release/6.6", "main"), repo_class="kernel"),
            "worker": Lane("worker", "deploy/integrate-20261017", ("deploy/integrate-20261017",)),
            "installer": Lane("installer", "develop", ("develop",)),
        },
        mode="live",
    )
    conn.close()
    return path


def sqlite_connection(db_path):
    """A test ``cp_connection()``: a fresh aiosqlite-style handle per call."""

    @contextmanager
    def factory():
        conn = sqlite3.connect(db_path)
        try:
            yield conn
        finally:
            conn.close()

    return factory()


def _run_tick(db_path, bus_url, *, now=NOW) -> dict:
    """One tick with the ``--db`` connection factory the CLI passes."""
    return runner.tick(
        connection=runner.sqlite_connection(str(db_path)),
        bus_url=bus_url,
        now=now,
    )


def _set_mode(db_path, loop, mode, budget=100):
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
        "VALUES (?, ?, ?, 0, 0) ON CONFLICT(loop) DO UPDATE SET mode = excluded.mode, "
        "actions_per_hour = excluded.actions_per_hour",
        (loop, mode, budget),
    )
    conn.commit()
    conn.close()


def _query(db_path, sql, params=()):
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


def test_fetch_jobs_reads_only():
    with FakeBus(bus_rows()) as bus:
        body = runner.fetch_jobs(bus.url)
        assert len(body["jobs"]) == 12
        assert bus.writes == []


def test_backfill_maps_status_to_lifecycle_state(db):
    with FakeBus(bus_rows()) as bus:
        _run_tick(db, bus.url)
    states = dict(_query(db, "SELECT job_id, state FROM lifecycle"))
    assert states["f1"] == "closed" and states["f2"] == "closed"
    assert states["nr1"] == "awaiting_review"
    assert states["k1"] == "merge_ready" and states["w1"] == "merge_ready"
    assert len(states) == 12


def test_off_writes_no_decisions_but_heartbeats(db):
    with FakeBus(bus_rows()) as bus:
        report = _run_tick(db, bus.url)
        assert bus.writes == []
    assert _query(db, "SELECT COUNT(*) FROM decisions")[0][0] == 0
    modes = dict(_query(db, "SELECT loop, mode FROM loop_control"))
    assert set(modes) == set(runner.KNOWN_LOOPS)
    assert set(modes.values()) == {"off"}
    assert _query(db, "SELECT COUNT(*) FROM loop_control WHERE heartbeat_at = ?", (NOW,))[0][0] == len(
        runner.KNOWN_LOOPS
    )
    assert report["decisions"] == 0


def test_dry_run_records_merge_lane_decisions_and_never_writes_to_bus(db):
    _set_mode(db, "merge_train", "dry_run")
    _set_mode(db, "disposition", "dry_run")
    with FakeBus(bus_rows()) as bus:
        report = _run_tick(db, bus.url)
        _run_tick(db, bus.url)  # second tick: nothing new
        assert bus.writes == []
    merge = _query(
        db, "SELECT job_id, rule, action, tier, mode FROM decisions WHERE loop = 'merge_train' ORDER BY job_id"
    )
    by_job = {row[0]: row[1:] for row in merge}
    # 5 kernel rows: release/6.6 is a lane target -> merge, needs approval (apply=false)
    for jid in ("k1", "k2", "k3", "k4", "k5"):
        assert by_job[jid] == ("base_is_target:merge", "merge", "needs_approval", "dry_run")
    # fleet-ops has no lane -> one question (its base, main, is a kernel target only)
    # the question is never a resting state (decision logic, 2026-11-07): it is pending the decision step
    assert by_job["fo1"] == ("repo_not_configured:ask", "decision_pending", "needs_approval", "dry_run")
    # worker rows: the base is the lane target -> merge (the lane's apply flag gates the tier)
    expected_tier = _lane_tier(db, "worker")
    assert by_job["w1"] == ("base_is_target:merge", "merge", expected_tier, "dry_run")
    # installer: develop is a lane target -> merge
    assert by_job["inst1"] == ("base_is_target:merge", "merge", _lane_tier(db, "installer"), "dry_run")
    # recorded once each although the tick ran twice (a wait is still a decision)
    assert len(merge) == 9
    disp = {
        job: action for job, action in _query(db, "SELECT job_id, action FROM decisions WHERE loop = 'disposition'")
    }
    assert disp["f1"] == "wait"  # a failed row waits for the human retry
    assert "nr1" not in disp  # awaiting_review belongs to the reviewer loop
    # the disposition loop records what its own rows decide: the failed pair and
    # the terminal leftovers, never the merge_ready or awaiting_review rows
    assert len(disp) == 2
    assert report["loops"]["merge_train"]["recorded"] == 9
    # eight of the nine are merges: the actions the window pays for
    assert _query(db, "SELECT actions_in_window FROM loop_control WHERE loop = 'merge_train'")[0][0] == 8


def test_budget_caps_actions_per_hour(db):
    """The budget pays for actions: a spent window holds the merges, not the waits."""
    _set_mode(db, "merge_train", "dry_run", budget=3)
    with FakeBus(bus_rows()) as bus:
        report = _run_tick(db, bus.url)
    # eight merges and one question; the three paid merges and the question are
    # recorded, the five merges over budget wait for the next window
    assert report["loops"]["merge_train"]["actions_in_window"] == 3
    merge = "SELECT COUNT(*) FROM decisions WHERE loop = 'merge_train'"
    assert _query(db, merge)[0][0] == 4
    # a fresh window with a spent budget records the question and holds the merges
    conn = sqlite3.connect(db)
    conn.execute("DELETE FROM decisions WHERE loop = 'merge_train'")
    conn.execute(
        "UPDATE loop_control SET actions_in_window = 3, window_started_at = ? WHERE loop = 'merge_train'", (NOW,)
    )
    conn.commit()
    conn.close()
    with FakeBus(bus_rows()) as bus:
        report = _run_tick(db, bus.url, now=NOW + 30)
    assert report["loops"]["merge_train"]["actions_in_window"] == 3
    assert report["loops"]["merge_train"]["budget_exhausted"] is True
    # only the question lands: it is not an action, so no budget buys it
    recorded = [row[0] for row in _query(db, "SELECT action FROM decisions WHERE loop = 'merge_train'")]
    assert recorded == ["decision_pending"]


def test_live_is_logged_and_treated_as_dry_run(db):
    _set_mode(db, "merge_train", "live")
    with FakeBus(bus_rows()) as bus:
        report = _run_tick(db, bus.url)
        assert bus.writes == []
    modes = {row[0] for row in _query(db, "SELECT DISTINCT mode FROM decisions WHERE loop = 'merge_train'")}
    assert modes == {"dry_run"}
    assert report["loops"]["merge_train"]["live_not_enabled"] is True


def test_second_tick_is_idempotent_and_a_new_action_is_recorded(db):
    _set_mode(db, "disposition", "dry_run")
    # the awaiting_review row belongs to the reviewer loop: turn that loop on
    _set_mode(db, "reviewer", "dry_run")
    with FakeBus(bus_rows()) as bus:
        _run_tick(db, bus.url)
    first = _query(db, "SELECT COUNT(*) FROM decisions WHERE loop = 'disposition'")[0][0]
    with FakeBus(bus_rows()) as bus:
        _run_tick(db, bus.url, now=NOW + 60)
    assert _query(db, "SELECT COUNT(*) FROM decisions WHERE loop = 'disposition'")[0][0] == first
    # age the needs-review row far past its review timeout: a new action appears
    conn = sqlite3.connect(db)
    conn.execute("UPDATE lifecycle SET entered_at = ? WHERE job_id = 'nr1'", (NOW - 400 * 60,))
    conn.commit()
    conn.close()
    with FakeBus(bus_rows()) as bus:
        _run_tick(db, bus.url, now=NOW + 120)
    actions = [r[0] for r in _query(db, "SELECT action FROM decisions WHERE job_id = 'nr1'")]
    # the second tick records the review decision (a route was picked, or the
    # loop reports it is unavailable): either way it is new and it is recorded
    assert actions, "the aged awaiting_review row recorded no decision on the second tick"
    assert any(action != "wait" for action in actions), actions


def test_main_once_exits_zero_and_logs_to_stdout(db, capsys):
    _set_mode(db, "merge_train", "dry_run")
    with FakeBus(bus_rows()) as bus:
        code = runner.main(["--bus-url", bus.url, "--db", str(db), "--once"])
    captured = capsys.readouterr()
    assert code == 0
    # the tick's summary and the per-loop lines go to stdout (the journal carries them)
    assert "tick" in captured.out
    assert "merge_train" in captured.out


def test_main_interval_stops_on_sigterm(db, monkeypatch):
    """SIGTERM ends the interval loop with exit 0 (systemd-friendly)."""
    import signal

    _set_mode(db, "merge_train", "dry_run")
    monkeypatch.setattr(runner, "_sleep", lambda seconds: None)
    original_tick = runner.tick
    ticks = []

    def tick_and_terminate(**kwargs):
        report = original_tick(**kwargs)
        ticks.append(report)
        if len(ticks) == 1:
            os.kill(os.getpid(), signal.SIGTERM)
        return report

    with FakeBus(bus_rows()) as bus:
        monkeypatch.setattr(runner, "tick", tick_and_terminate)
        code = runner.main(["--bus-url", bus.url, "--db", str(db), "--interval", "30"])
    assert code == 0
    assert len(ticks) == 1
