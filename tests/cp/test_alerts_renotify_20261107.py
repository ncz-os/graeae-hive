"""HCP-07 (re-notify open questions, never auto-close) and HCP-08 (alerts computed in the runner tick).

Every clock is injected; the notifier is a recorder, so nothing goes on the network.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3

import aiosqlite
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from hive.cp import alerts, runner
from hive.cp.loops import _insert_decision

NOW = 1_800_000_000.0
DAY = 86400.0


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for name in (
        alerts.ALERTS_ENV,
        alerts.RENOTIFY_ENV,
        alerts.RENOTIFY_S_ENV,
        alerts.SILENT_ENV,
        alerts.QUESTION_ENV,
        alerts.LANE_FLOORS_ENV,
        alerts.LANE_WINDOW_ENV,
        alerts.NTFY_ENV,
    ):
        monkeypatch.delenv(name, raising=False)


class Recorder:
    def __init__(self, db_path=None):
        self.sent: list[dict] = []
        self.db_path = db_path
        self.lock_errors: list[str] = []

    def __call__(self, message):
        self.sent.append(dict(message))
        if self.db_path:
            other = sqlite3.connect(self.db_path, timeout=0)
            try:
                other.execute("CREATE TABLE IF NOT EXISTS probe (n INTEGER)")
                other.execute("INSERT INTO probe VALUES (1)")
                other.commit()
            except sqlite3.OperationalError as exc:
                self.lock_errors.append(str(exc))
            finally:
                other.close()


async def _escalate(conn, job="j1", *, at, loop="verifier", deadline=None):
    await _insert_decision(
        conn,
        job_id=job,
        loop=loop,
        rule="decision_logic:retry_cap",
        action="ask_human",
        tier="automatic",
        mode="live",
        inputs={"repo": "graeae-hive"},
        outcome={
            "escalation": {
                "human": "jperlow",
                "question": f"{job}: verification exhausted. Decide, or the row is abandoned at the deadline.",
                "deadline_at": deadline if deadline is not None else at + 10 * DAY,
                "default_action": "abandon",
            },
            "human": "jperlow",
        },
        timestamp=at,
    )


def _run(coro_fn, path=":memory:"):
    async def go():
        async with aiosqlite.connect(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            return await coro_fn(conn)

    return asyncio.run(go())


def test_an_escalated_question_is_renotified_every_24h_and_never_closed():
    async def body(conn):
        await _escalate(conn, at=NOW)
        await conn.commit()
        note = Recorder()
        seen = []
        for hours in (1, 23, 25, 30, 49, 73):
            out = await alerts.tick(conn, {}, [], now=NOW + hours * 3600, notifier=note)
            seen.append(out["renotified"])
        cursor = await conn.execute("SELECT loop, action FROM decisions WHERE job_id = 'j1' ORDER BY created_at, rowid")
        return seen, await cursor.fetchall(), note.sent

    seen, rows, sent = _run(body)
    assert seen == [0, 0, 1, 0, 1, 1]
    # the question itself is still the latest verifier decision: nothing closed it, nothing superseded it
    assert [r for r in rows if r[0] == "verifier"] == [("verifier", "ask_human")]
    assert [r[1] for r in rows if r[0] == alerts.NOTIFY_LOOP] == ["renotify"] * 3
    renotes = [m for m in sent if m["kind"] == "renotify"]
    assert len(renotes) == 3 and "jperlow:" in renotes[0]["message"] and "reminder 3" in renotes[-1]["message"]


def test_a_plain_question_alerts_after_24h_but_is_not_renotified():
    async def body(conn):
        await _insert_decision(
            conn,
            job_id="q1",
            loop="merge_train",
            rule="target_mismatch:ask",
            action="ask_human",
            tier="needs_approval",
            mode="dry_run",
            inputs={"repo": "graeae-hive"},
            outcome={"human": "operator", "question": "Port it onto the lane target?"},
            timestamp=NOW,
        )
        await conn.commit()
        early = await alerts.tick(conn, {}, [], now=NOW + 3600, notifier=Recorder())
        late = await alerts.tick(conn, {}, [], now=NOW + DAY + 60, notifier=Recorder())
        feed = await alerts.feed(conn, now=NOW + DAY + 60)
        return early, late, feed

    early, late, feed = _run(body)
    assert early["open"] == 0 and late["renotified"] == 0
    assert late["new"] == 1
    assert [a["kind"] for a in feed["alerts"]] == ["question_unanswered"]
    assert feed["alerts"][0]["details"]["job_id"] == "q1"


def test_a_needs_human_row_is_renotified_and_lane_b_never_is():
    rows = [
        {
            "job_id": "h1",
            "state": "needs_human",
            "entered_at": NOW - 2 * DAY,
            "repo": "graeae-hive",
            "owner": "jperlow",
        },
        {"job_id": "h2", "state": "needs_human", "entered_at": NOW - 2 * DAY, "repo": "riskyeats"},
    ]

    async def body(conn):
        note = Recorder()
        out = await alerts.tick(conn, {}, rows, now=NOW, notifier=note)
        again = await alerts.tick(conn, {}, rows, now=NOW + 3600, notifier=note)
        return out, again, note.sent

    out, again, sent = _run(body)
    assert out["renotified"] == 1 and again["renotified"] == 0
    assert any("h1" in m["message"] for m in sent if m["kind"] == "renotify")
    assert not any("h2" in m["message"] for m in sent)


def test_silent_loop_alert_opens_once_and_clears_when_the_loop_ticks_again():
    async def body(conn):
        await conn.execute(
            "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, heartbeat_at, updated_at) "
            "VALUES ('reviewer', 'live', 5, 0, ?, ?)",
            (NOW - 3600, NOW - 3600),
        )
        await conn.commit()
        note = Recorder()
        first = await alerts.tick(conn, {}, [], now=NOW, notifier=note)
        second = await alerts.tick(conn, {}, [], now=NOW + 60, notifier=note)
        await conn.execute("UPDATE loop_control SET heartbeat_at = ? WHERE loop = 'reviewer'", (NOW + 100,))
        await conn.commit()
        third = await alerts.tick(conn, {}, [], now=NOW + 120, notifier=note)
        feed = await alerts.feed(conn, now=NOW + 120, include_cleared=True)
        return first, second, third, note.sent, feed

    first, second, third, sent, feed = _run(body)
    assert (first["new"], second["new"], third["cleared"]) == (1, 0, 1)
    assert [m["kind"] for m in sent] == ["silent_loop"]  # one notification, not one per tick
    assert feed["alerts"][0]["cleared_at"] == NOW + 120
    assert feed["alerts"][0]["notified_at"] == NOW  # the one notification was recorded on the alert


def test_the_feed_reports_a_silent_runner_even_when_no_tick_recorded_it():
    async def body(conn):
        await conn.execute(
            "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, heartbeat_at, updated_at) "
            "VALUES ('disposition', 'dry_run', 0, 0, ?, ?)",
            (NOW - 7200, NOW - 7200),
        )
        await conn.commit()
        return await alerts.feed(conn, now=NOW)

    feed = _run(body)
    assert [(a["kind"], a["key"], a["source"]) for a in feed["alerts"]] == [("silent_loop", "disposition", "feed")]


def test_lane_under_floor_needs_waiting_rows_and_counts_the_window(monkeypatch):
    monkeypatch.setenv(alerts.LANE_FLOORS_ENV, "graeae-hive=1,tokenomics=1")
    rows = [{"job_id": "m1", "state": "merge_ready", "repo": "graeae-hive"}]

    async def body(conn):
        out = await alerts.tick(conn, {}, rows, now=NOW, notifier=Recorder())
        feed = await alerts.feed(conn, now=NOW)
        return out, feed

    out, feed = _run(body)
    kinds = [(a["kind"], a["key"]) for a in feed["alerts"]]
    assert kinds == [("lane_under_floor", "graeae-hive")]  # tokenomics has nothing waiting: no alert
    assert feed["alerts"][0]["details"]["floor"] == 3.0


def test_class_out_of_remedies_alerts_from_the_latest_class_row():
    from hive.cp import class_remedy as cr

    async def body(conn):
        await conn.executescript(cr.DDL)
        for applied, outcome in ((NOW - 100, "next_remedy"), (NOW - 50, "escalate")):
            await conn.execute(
                "INSERT INTO class_remedy (id, state, triage_class, repo, remedy, outcome, attempt, rows_before, "
                "applied_at, question) VALUES (?, 'merge_ready', 'fix_exhausted', 'graeae-hive', 'x', ?, 1, 4, ?, 'q?')",
                (f"c{applied}", outcome, applied),
            )
        await conn.commit()
        await alerts.tick(conn, {}, [], now=NOW, notifier=Recorder())
        return await alerts.feed(conn, now=NOW)

    feed = _run(body)
    assert [(a["kind"], a["key"]) for a in feed["alerts"]] == [
        ("class_out_of_remedies", "merge_ready/fix_exhausted/graeae-hive")
    ]


def test_notifications_are_sent_after_the_commit_never_inside_the_write_lock(tmp_path):
    path = str(tmp_path / "cp.db")

    async def body(conn):
        await conn.execute(
            "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, heartbeat_at, updated_at) "
            "VALUES ('reviewer', 'live', 5, 0, ?, ?)",
            (NOW - 3600, NOW - 3600),
        )
        await _escalate(conn, at=NOW - 2 * DAY)
        await conn.commit()
        note = Recorder(db_path=path)
        out = await alerts.tick(conn, {}, [], now=NOW, notifier=note)
        return out, note

    out, note = _run(body, path)
    assert out["sent"] == 3 and note.lock_errors == []  # one reminder, two new alerts


def test_kill_switches_turn_each_half_off(monkeypatch):
    monkeypatch.setenv(alerts.ALERTS_ENV, "off")

    async def body(conn):
        await _escalate(conn, at=NOW - 2 * DAY)
        await conn.commit()
        half = await alerts.tick(conn, {}, [], now=NOW, notifier=Recorder())
        monkeypatch.setenv(alerts.RENOTIFY_ENV, "0")
        none = await alerts.tick(conn, {}, [], now=NOW + 2 * DAY, notifier=Recorder())
        return half, none

    half, none = _run(body)
    assert half["alerts"] == "off" and half["renotified"] == 1
    assert none == {"alerts": "off", "renotify": "off"}


def test_a_failing_notifier_never_fails_the_tick():
    def broken(message):
        raise OSError("ntfy down")

    async def body(conn):
        await _escalate(conn, at=NOW - 2 * DAY)
        await conn.commit()
        return await alerts.tick(conn, {}, [], now=NOW, notifier=broken)

    out = _run(body)
    assert out["renotified"] == 1 and out["send_failed"] >= 1


def test_the_ntfy_notifier_is_built_only_when_the_url_is_set(monkeypatch):
    assert alerts.ntfy_notifier() is None
    monkeypatch.setenv(alerts.NTFY_ENV, "http://ntfy.example.invalid/hive")
    assert callable(alerts.ntfy_notifier())


def test_the_runner_tick_runs_the_alert_step(tmp_path, monkeypatch):
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).parent))
    from test_runner import FakeBus, _query, bus_rows  # noqa: E402
    from test_runner import db as _runner_db  # noqa: E402

    db = _runner_db.__wrapped__(tmp_path)
    with FakeBus(bus_rows()) as bus:
        report = runner.tick(connection=runner.sqlite_connection(str(db)), bus_url=bus.url, now=NOW)
    assert "alerts" in report and "error" not in report["alerts"], report.get("alerts")
    assert "rebased" in report and report["class_remedy"] == {"mode": "off"}
    assert _query(db, "SELECT name FROM sqlite_master WHERE name = 'cp_alerts'")


def test_the_alerts_route_serves_the_feed(tmp_path, monkeypatch):
    from contextlib import asynccontextmanager

    from hive.bus.routers import cp_console

    path = str(tmp_path / "cp.db")

    async def seed(conn):
        await conn.execute(
            "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, heartbeat_at, updated_at) "
            "VALUES ('placer', 'live', 5, 0, 0, 0)"
        )
        await conn.commit()

    _run(seed, path)

    @asynccontextmanager
    async def connection():
        async with aiosqlite.connect(path) as conn:
            yield conn

    monkeypatch.setattr(cp_console, "cp_connection", connection)
    app = FastAPI()
    app.include_router(cp_console.router)
    body = TestClient(app).get("/v1/cp/alerts").json()
    assert body["count"] == 1 and body["alerts"][0]["key"] == "placer"
    assert json.dumps(body)
