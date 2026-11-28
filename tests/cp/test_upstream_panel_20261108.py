"""The Upstream PRs panel: data + read endpoint (INBOX 26 part 1, closing slice).

Item 26 says a filed PR is "shown in a new dashboard panel 'Upstream PRs'
(URL, repo, opened-at, last-checked, upstream state: open|approved|
changes_requested|merged|closed|conflict|ci_failing, days open)". The store
already kept every PR row ("the panel's read") but served them raw, unshaped
its fields: ``updated_at`` moves on every poll, so the PR's opened date needs
its own column (first write wins -- the GitHub ``created_at`` is immutable),
and ``days open`` counts from it.
"""

from __future__ import annotations

import asyncio
import sqlite3

from hive.bus.routers import upstream as upstream_routes
from hive.cp import upstream

NOW = 1_794_170_000.0
DAY = 86400.0


def _seed(path, rows):
    conn = sqlite3.connect(path)
    try:
        conn.executescript(upstream.DDL)
        for row in rows:
            conn.execute(
                "INSERT INTO upstream_prs (job_id, url, repo, number, state, opened_at, last_checked, updated_at, rework_count) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    row["job_id"],
                    row["url"],
                    row.get("repo"),
                    row.get("number"),
                    row.get("state", "open"),
                    row.get("opened_at"),
                    row.get("last_checked"),
                    row.get("updated_at"),
                    row.get("rework_count", 0),
                ),
            )
        conn.commit()
    finally:
        conn.close()


def _call(monkeypatch, path):
    from contextlib import asynccontextmanager

    import aiosqlite

    @asynccontextmanager
    async def _cp():
        conn = await aiosqlite.connect(path)
        try:
            yield conn
        finally:
            await conn.close()

    monkeypatch.setattr(upstream_routes, "cp_connection", _cp)


def test_the_panel_rows_carry_the_fields_the_item_names():
    rows = [
        {
            "job_id": "j1",
            "url": "https://github.com/zeroclaw-labs/zeroclaw/pull/42",
            "repo": "zeroclaw-labs/zeroclaw",
            "number": 42,
            "state": "open",
            "opened_at": NOW - 3 * DAY,
            "last_checked": NOW - 60.0,
            "updated_at": NOW - 60.0,
            "rework_count": 1,
        }
    ]
    out = upstream.panel_rows(rows, now=NOW)
    assert len(out) == 1
    row = out[0]
    assert row["url"].endswith("/pull/42") and row["repo"] == "zeroclaw-labs/zeroclaw"
    assert row["number"] == 42 and row["state"] == "open"
    assert row["opened_at"] == NOW - 3 * DAY and row["last_checked"] == NOW - 60.0
    assert row["days_open"] == 3 and row["rework_count"] == 1
    assert "etag" not in row and "last_activity_id" not in row, "poll bookkeeping is not panel data"


def test_days_open_counts_from_the_pr_opened_date():
    rows = [{"job_id": "j1", "url": "u", "state": "open", "opened_at": NOW - 2.5 * DAY, "updated_at": NOW - 10.0}]
    assert upstream.panel_rows(rows, now=NOW)[0]["days_open"] == 2


def test_an_unknown_opened_date_falls_back_to_the_record():
    rows = [{"job_id": "j1", "url": "u", "state": "open", "opened_at": None, "updated_at": NOW - 5 * DAY}]
    assert upstream.panel_rows(rows, now=NOW)[0]["days_open"] == 5


def test_a_terminal_row_leaves_the_panel_after_seven_days():
    rows = [
        {"job_id": "gone", "url": "u", "state": "merged", "updated_at": NOW - 8 * DAY, "opened_at": NOW - 9 * DAY},
        {"job_id": "kept", "url": "u", "state": "closed", "updated_at": NOW - 6 * DAY, "opened_at": NOW - 9 * DAY},
        {"job_id": "open", "url": "u", "state": "open", "updated_at": NOW - 30 * DAY, "opened_at": NOW - 30 * DAY},
    ]
    ids = [row["job_id"] for row in upstream.panel_rows(rows, now=NOW)]
    assert ids == ["open", "kept"], ids  # oldest open first


def test_the_endpoint_serves_the_panel_rows_and_never_errors(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")
    _seed(
        path,
        [
            {"job_id": "j1", "url": "https://x/pr/1", "repo": "a/b", "number": 1, "state": "open", "opened_at": NOW - DAY, "updated_at": NOW - 10.0},
            {"job_id": "j2", "url": "https://x/pr/2", "repo": "a/b", "number": 2, "state": "merged", "updated_at": NOW - 9 * DAY, "opened_at": NOW - 10 * DAY},
        ],
    )
    _call(monkeypatch, path)
    body = asyncio.run(upstream_routes.list_upstream())
    assert body["count"] == 1 and [r["job_id"] for r in body["rows"]] == ["j1"]
    assert set(body["rows"][0]) >= {"job_id", "url", "repo", "number", "state", "opened_at", "last_checked", "days_open", "rework_count"}

    empty = str(tmp_path / "empty.db")
    _call(monkeypatch, empty)
    body = asyncio.run(upstream_routes.list_upstream())
    assert body["rows"] == [] and body["count"] == 0, "an empty store is an empty panel, not an error"


def test_the_pr_opened_date_is_recorded_once(tmp_path, monkeypatch):
    from hive.workers import upstream_monitor

    path = str(tmp_path / "cp.db")

    async def _run():
        import aiosqlite

        conn = await aiosqlite.connect(path)
        try:
            await upstream.ensure_schema(conn)
            await upstream.mark_submitted(
                conn, job_id="j1", url="https://x/pr/1", repo="a/b", number=1, state="open", now=NOW - DAY
            )
            await upstream.update_poll(conn, job_id="j1", opened_at=NOW - 4 * DAY, last_checked=NOW - 60.0)
            await upstream.update_poll(conn, job_id="j1", opened_at=NOW - 2 * DAY, last_checked=NOW - 30.0)
            await upstream.update_poll(conn, job_id="j1", last_checked=NOW)
            await conn.commit()
            row = await upstream.get(conn, "j1")
            return row
        finally:
            await conn.close()

    row = asyncio.run(_run())
    assert row["opened_at"] == NOW - 4 * DAY, "the PR's opened date is immutable: first write wins"
    assert row["last_checked"] == NOW

    # poll_one carries the payload's created_at into the result
    class _Client:
        def get(self, path, etag=""):
            if path.endswith("/pulls/1"):
                return 200, "W/x", {"state": "open", "created_at": "2026-11-04T12:00:00Z", "user": {"login": "a"}, "html_url": "u", "head": {"sha": "b" * 40}}
            return 200, "", {}

    out = upstream_monitor.poll_one({"job_id": "j1", "repo": "a/b", "number": 1}, client=_Client(), now=NOW)
    assert out["opened_at"] == upstream.iso_epoch("2026-11-04T12:00:00Z") is not None
