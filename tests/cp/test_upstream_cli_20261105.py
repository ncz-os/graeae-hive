"""The upstream monitor's entry point (INBOX 26c).

`--once` polls the stored PRs and writes back what it learned; `--backfill`
prints the report and moves nothing. These tests pin the write-back (etag,
state, activity, rework count), the report's grouping, and the no-writes rule.
"""

from __future__ import annotations

import asyncio
import json

from hive.cp import runner, upstream
from hive.workers import upstream_monitor as mon

NOW = 1_800_000_000.0
URL = "https://github.com/zeroclaw-labs/zeroclaw/pull/4242"


def _db(tmp_path):
    return str(tmp_path / "cp.db")


def _seed(path: str, **overrides) -> None:
    async def work():
        async with runner.sqlite_connection(path) as conn:
            await upstream.ensure_schema(conn)
            values = {
                "job_id": "j1",
                "url": URL,
                "repo": "zeroclaw-labs/zeroclaw",
                "number": 4242,
                "state": "open",
                "etag": 'W/"old"',
                "last_checked": 0.0,
            }
            values.update(overrides)
            await conn.execute(
                "INSERT INTO upstream_prs (job_id, url, repo, number, state, etag, last_checked, rework_count) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, 0)",
                (
                    values["job_id"],
                    values["url"],
                    values["repo"],
                    values["number"],
                    values["state"],
                    values["etag"],
                    values["last_checked"],
                ),
            )
            await conn.commit()

    asyncio.run(work())


def _row(path: str, job_id: str = "j1") -> dict:
    async def work():
        async with runner.sqlite_connection(path) as conn:
            return await upstream.get(conn, job_id)

    return asyncio.run(work())


class FakeClient:
    def __init__(self, payloads=None, status=200, etag='W/"new"'):
        self.calls = []
        self.payloads = payloads or {}
        self.status = status
        self.etag = etag

    def get(self, path, *, etag=""):
        self.calls.append((path, etag))
        if self.status == 304:
            return 304, etag, {}
        for needle, payload in self.payloads.items():
            if needle in path:
                return 200, self.etag, payload
        return 200, self.etag, []


def test_a_poll_writes_back_the_etag_and_the_activity(tmp_path):
    path = _db(tmp_path)
    _seed(path)
    client = FakeClient({"/pulls/4242": {"state": "open", "mergeable": True, "user": {"login": "author"}}})

    async def work():
        async with runner.sqlite_connection(path) as conn:
            report = await mon.poll_all(conn, client=client, now=NOW)
            return report, await upstream.get(conn, "j1")

    report, row = asyncio.run(work())
    assert report["checked"] == 1
    assert row["etag"] == 'W/"new"'
    assert float(row["last_checked"]) == NOW
    assert row["state"] == "open"


def test_a_rework_increments_the_counter_only_when_submitted(tmp_path):
    path = _db(tmp_path)
    _seed(path)
    client = FakeClient(
        {
            "/pulls/4242": {"state": "open", "mergeable": True, "user": {"login": "author"}},
            "/comments": [{"id": 11, "user": {"login": "maintainer"}, "body": "needs a test"}],
        }
    )
    submitted = []

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await mon.poll_all(
                conn,
                client=client,
                now=NOW,
                submit=lambda spec: submitted.append(spec) or {"id": "x"},
                get_job=lambda job_id: {"id": "j1", "kind": "fix:x", "repo": "zeroclaw"},
            )
            return await upstream.get(conn, "j1")

    row = asyncio.run(work())
    assert submitted
    assert int(row["rework_count"]) == 1
    assert json.loads(row["last_activity_id"])["comment_id"] == "11"


def test_a_merged_pr_is_marked_done(tmp_path):
    path = _db(tmp_path)
    _seed(path)
    client = FakeClient(
        {"/pulls/4242": {"state": "closed", "merged_at": "2026-11-05T00:00:00Z", "user": {"login": "a"}}}
    )

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await mon.poll_all(conn, client=client, now=NOW)
            return await upstream.get(conn, "j1")

    assert asyncio.run(work())["state"] == "merged"


def test_a_merged_pr_marks_the_bus_job_done(tmp_path):
    path = _db(tmp_path)
    _seed(path)
    client = FakeClient(
        {"/pulls/4242": {"state": "closed", "merged_at": "2026-11-05T00:00:00Z", "user": {"login": "a"}}}
    )
    marked = []

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await mon.poll_all(
                conn, client=client, now=NOW, mark_done=lambda job_id: marked.append(job_id) or {"ok": True}
            )
            return await upstream.get(conn, "j1")

    row = asyncio.run(work())
    assert marked == ["j1"], "a merge closes the job exactly once"
    assert row["state"] == "merged"


def test_an_open_pr_never_marks_the_job_done(tmp_path):
    path = _db(tmp_path)
    _seed(path)
    client = FakeClient({"/pulls/4242": {"state": "open", "mergeable": True, "user": {"login": "a"}}})
    marked = []

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await mon.poll_all(conn, client=client, now=NOW, mark_done=lambda job_id: marked.append(job_id) or {})

    asyncio.run(work())
    assert marked == []


def test_the_panel_drops_a_terminal_row_after_a_week(tmp_path, monkeypatch):
    import sqlite3
    import time as _time

    from hive.bus.routers import upstream as upstream_router

    path = _db(tmp_path)
    _seed(path)
    conn = sqlite3.connect(path)
    try:
        conn.execute("UPDATE upstream_prs SET state='merged', updated_at=?", (_time.time() - 8 * 86400,))
        conn.commit()
    finally:
        conn.close()

    from contextlib import asynccontextmanager

    import aiosqlite

    @asynccontextmanager
    async def _cp():
        inner = await aiosqlite.connect(path)
        try:
            yield inner
        finally:
            await inner.close()

    async def work():
        async with _cp() as inner:
            rows = await upstream.all_rows(inner)
        return rows

    assert asyncio.run(work())  # the row exists in the store
    monkeypatch.setattr(upstream_router, "cp_connection", _cp)
    body = asyncio.run(upstream_router.list_upstream())
    assert body["count"] == 0 and body["rows"] == [], "an 8-day-merged row left the panel"


def test_the_backfill_report_groups_by_repo_with_reasons():
    rows = [
        {
            "id": "j1",
            "repo": "t2linux",
            "status": "needs-review",
            "result": {"tail": URL, "doctor_next": {"reason": "upstream_pr_queue"}},
        },
        {"id": "j2", "repo": "t2linux", "status": "needs-review", "result": {"tail": URL}},
        {"id": "j3", "repo": "flashinfer", "status": "failed", "result": {"tail": "nothing"}},
    ]
    groups = mon.backfill_report(rows)
    assert [g["repo"] for g in groups] == ["t2linux"]
    assert groups[0]["count"] == 2
    assert {r["job_id"]: r["reason"] for r in groups[0]["rows"]} == {"j1": "upstream_pr_queue", "j2": ""}
    assert rows[0]["status"] == "needs-review"


def test_the_backfill_cli_prints_and_writes_nothing(capsys, monkeypatch):
    rows = [
        {
            "id": "j1",
            "repo": "t2linux",
            "status": "needs-review",
            "result": {"tail": URL, "doctor_next": {"reason": "upstream_pr_queue"}},
        },
    ]
    monkeypatch.setattr(mon, "fetch_jobs", lambda: rows)
    monkeypatch.setattr(mon, "default_submit", lambda spec: (_ for _ in ()).throw(AssertionError("no writes")))
    assert mon.main(["--backfill", "--json"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out[0]["repo"] == "t2linux" and out[0]["rows"][0]["job_id"] == "j1"


def test_a_terminal_row_leaves_the_panel_after_a_week():
    assert upstream.drop_after("merged", now=NOW, updated_at=NOW - 8 * 86400) is True
    assert upstream.drop_after("merged", now=NOW, updated_at=NOW - 86400) is False
    assert upstream.drop_after("open", now=NOW, updated_at=NOW - 9 * 86400) is False
