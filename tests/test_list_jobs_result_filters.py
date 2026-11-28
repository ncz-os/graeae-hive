"""GET /v1/jobs result filters: reason_prefix and review_state (NG-GH-03).

Failing-first contract for the two broken filters:

1. ``reason_prefix`` ran ``result LIKE '<prefix>%'`` against the WHOLE result
   JSON text (which starts with ``{``), so it could never match a reason.
   It must be a case-insensitive prefix match on the documented reason
   fields (``last_decline_reason``, ``last_release_reason``,
   ``failure_reason``, ``error``, ``note``) -- the same fields the
   Python fallback in ``routers/jobs.py:_reason_prefix_filter`` reads.
2. ``reason_prefix`` did not escape LIKE wildcards: ``_`` and ``%``/``{``
   matched any row instead of a literal prefix.
3. ``review_state=awaiting_review`` filtered AFTER the repository returned
   the newest ``limit`` rows (``routers/jobs.py``), so an awaiting row older
   than the newest window never appeared. It must be a SQL filter with the
   SQL COUNT of matching rows.

Tests run on a temp sqlite repo (the reference backend) plus the real ASGI
app for the router half.
"""

from __future__ import annotations

import asyncio
import json
import os
import time

import pytest

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402
from hive.review_queue import make_review_state  # noqa: E402

NOW = 1_794_000_000.0

#: one row per documented reason field, each prefixed distinctly
REASON_ROWS = [
    ("r-decline", {"last_decline_reason": "dead_letter: no worker for kind"}),
    ("r-release", {"last_release_reason": "dead_letter: lease expired"}),
    ("r-failure", {"failure_reason": "dead_letter: author failed"}),
    ("r-error", {"error": "dead_letter: boom"}),
    ("r-note", {"note": "dead_letter: no worker"}),
    ("r-other", {"note": "something else entirely"}),
]


def _run(coro):
    return asyncio.run(coro)


def _repo(tmp_path):
    repo = SqliteHiveRepository(str(tmp_path / "list-filters.db"))
    _run(repo.init())
    return repo


def _seed(repo, rows):
    async def go():
        async with repo.connection() as tx:
            for i, (job_id, result) in enumerate(rows):
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, description, status, "
                    "started_at, ended_at, result) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        job_id,
                        "urn:agent:test:h1",
                        "fix:test",
                        "desc",
                        "dead-letter",
                        NOW - 100 - i,
                        NOW - 50 - i,
                        json.dumps(result),
                    ),
                )
            await tx.commit()

    _run(go())


def _list(repo, **filters):
    async def go():
        async with repo.connection() as tx:
            return await repo.list_jobs(tx, **filters)

    return _run(go())


def test_reason_prefix_matches_each_documented_field(tmp_path):
    repo = _repo(tmp_path)
    _seed(repo, REASON_ROWS)
    total, rows = _list(repo, status="dead-letter", reason_prefix="dead_letter:")
    assert total == 5, (total, [r["id"] for r in rows])
    assert {r["id"] for r in rows} == {"r-decline", "r-release", "r-failure", "r-error", "r-note"}


def test_reason_prefix_matches_each_field_individually(tmp_path):
    repo = _repo(tmp_path)
    _seed(
        repo,
        [
            ("f-decline", {"last_decline_reason": "no_worker_here"}),
            ("f-release", {"last_release_reason": "released_by_owner"}),
            ("f-failure", {"failure_reason": "failed_hard"}),
            ("f-error", {"error": "exploded"}),
            ("f-note", {"note": "noted_it"}),
            ("f-other", {"note": "unrelated"}),
        ],
    )
    for prefix, want in [
        ("no_worker", {"f-decline"}),
        ("released_by", {"f-release"}),
        ("failed_h", {"f-failure"}),
        ("explod", {"f-error"}),
        ("noted", {"f-note"}),
    ]:
        total, rows = _list(repo, reason_prefix=prefix)
        assert {r["id"] for r in rows} == want, prefix
        assert total == 1, prefix


def test_reason_prefix_escapes_like_wildcards(tmp_path):
    repo = _repo(tmp_path)
    _seed(
        repo,
        [
            ("w-plain", {"note": "dead_letter: x"}),
            ("w-under", {"note": "_ead_letter: x"}),
        ],
    )
    # '_' is a one-char wildcard in LIKE: unescaped it matches "dead_letter:" too.
    total, rows = _list(repo, reason_prefix="_")
    assert total == 1, (total, [r["id"] for r in rows])
    assert rows[0]["id"] == "w-under"
    # '%' matches everything unescaped; as a literal prefix it matches nothing.
    total, rows = _list(repo, reason_prefix="%")
    assert total == 0, (total, [r["id"] for r in rows])
    # '{' starts the raw JSON text: matching it proves the predicate still
    # reads the whole blob instead of the reason fields.
    total, rows = _list(repo, reason_prefix="{")
    assert total == 0, (total, [r["id"] for r in rows])


def test_reason_prefix_is_case_insensitive(tmp_path):
    repo = _repo(tmp_path)
    _seed(repo, [("c-row", {"note": "dead_letter: no worker"})])
    total, rows = _list(repo, reason_prefix="DEAD_LETTER:")
    assert total == 1 and rows[0]["id"] == "c-row"


def _app(tmp_path):
    """The real ASGI app on a temporary SQLite database (no network, no fleet)."""
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    pytest.importorskip("sse_starlette")
    os.environ["AGENT_BUS_DB"] = str(tmp_path / "filters.db")
    os.environ["HIVE_BACKEND"] = "sqlite"
    _deps._HIVE_REPO = None
    _run(_deps.hive_repo().init())
    return agent_bus


def _request(app_module, method, path, body=None, actor=None):
    import httpx

    async def _do():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_module.app), base_url="http://t") as c:
            headers = {"X-Hive-Actor": actor} if actor else None
            return await c.request(method, path, json=body, headers=headers)

    return asyncio.run(_do())


def _register(app_module):
    resp = _request(
        app_module,
        "POST",
        "/v1/agents/register",
        {
            "kind": "opencode",
            "host": "ctr",
            "runtime": "opencode",
            "status": "online",
            "capabilities": ["code", "orchestrate"],
            "cost_tier": "C",
        },
    )
    assert resp.status_code == 200, resp.text
    return resp.json()["urn"]


def _done_rows_direct(result_rows):
    """Insert ``done`` rows straight into the temp DB (no claim/PATCH dance)."""

    async def go():
        async with _deps.hive_repo().connection() as tx:
            for job_id, result, started in result_rows:
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, description, status, "
                    "started_at, ended_at, result) VALUES (?, ?, ?, ?, 'done', ?, ?, ?)",
                    (
                        job_id,
                        "urn:agent:test:h1",
                        "fix:test",
                        "filter row",
                        started,
                        started + 10,
                        json.dumps(result),
                    ),
                )
            await tx.commit()

    _run(go())


def test_review_state_filter_reaches_past_the_newest_window(tmp_path):
    app_module = _app(tmp_path)
    _register(app_module)
    now = int(time.time())
    rs = make_review_state(
        "qwen38",
        [{"model_id": "gpt-oss-20b", "failure": "review_busy"}],
        attempt=1,
        next_attempt_at=now + 900,
        now=now - 60,
    )
    # the OLDEST done row carries the awaiting block; two newer done rows do not
    old_id = "01a20001-0000-7000-8000-000000000001"
    _done_rows_direct(
        [
            (old_id, {"head_sha": "a" * 40, "review_state": rs}, NOW - 300),
            ("01a20001-0000-7000-8000-000000000002", {"note": "plain"}, NOW - 200),
            ("01a20001-0000-7000-8000-000000000003", {"note": "plain"}, NOW - 100),
        ]
    )
    resp = _request(app_module, "GET", "/v1/jobs?status=done&review_state=awaiting_review&limit=1")
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert [j["id"] for j in body["jobs"]] == [old_id]
    assert body["total"] == 1
    assert body["count"] == 1
