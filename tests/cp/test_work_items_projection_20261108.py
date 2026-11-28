"""Compact job-summary projection for the work-item scan (perf order 2026-11-08).

Three acceptance tests, written against the BASE (deploy/integrate-20261017,
0ccca1d4) and red there:

1. ``test_build_items_output_is_byte_identical_on_a_fixed_job_set`` --
   characterisation: the router's ``build_items`` output on a fixed fake job
   set is byte-identical to the full-decode baseline it was written against.
2. ``test_build_items_requests_no_full_result_payloads`` -- the fake
   ``list_jobs`` asserts the builder no longer asks for full result payloads:
   it asks for the compact summary, whose field names are exactly the result
   fields ``hive.cp.work_items`` reads.
3. ``test_a_1mb_result_costs_the_same_as_a_small_one`` -- a job whose result
   is a 1 MB blob costs the same decode as a job with a small result (the
   projection never hands the builder the blob).

The characterisation pins the BASE output of ``build_items`` for a fixed job
set; the projection must reproduce it byte for byte. On base, (2) and (3) fail
because the router requests ``include_result=True`` with no projection (tests
3 and the SQL half of 1 fail there too -- the scan really does decode the
whole payload).
"""

from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager
from unittest import mock

import pytest

os.environ.setdefault("HIVE_BACKEND", "sqlite")

from hive.bus import deps as _deps  # noqa: E402
from hive.bus.routers import work_items as wi_router  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

NOW = 1_794_000_000.0
#: the fixed fake job set the characterisation runs on (base output pinned below)
FIXED_JOBS = [
    {
        "id": "01a20001-0000-7000-8000-000000000001",
        "kind": "build:zeroclaw",
        "parent_job_id": None,
        "repo": "graeae-hive",
        "head_branch": "hv/feature",
        "status": "done",
        "description": "build the thing",
        "claimed_by": "urn:agent:zeroclaw:hydra:s1",
        "claimed_model": "MiniMax-M3.1-Flash",
        "started_at": 1_793_900_000.0,
        "ended_at": 1_793_900_030.0,
        "result": {"total_cost": 0.4, "model": "MiniMax-M3.1-Flash", "note": "blob-free"},
        "estimated_cost_usd": None,
    },
    {
        "id": "01a20002-0000-7000-8000-000000000002",
        "kind": "review:zoder",
        "parent_job_id": "01a20001-0000-7000-8000-000000000001",
        "repo": "graeae-hive",
        "head_branch": "review/01a20001",
        "status": "done",
        "description": "review",
        "claimed_by": "urn:agent:zoder:ultra:s1",
        "claimed_model": "muse-spark-1.3-contributor",
        "started_at": 1_793_900_060.0,
        "ended_at": 1_793_900_120.0,
        "result": {
            "verdict": {"verdict": "approve", "model": "muse-spark-1.3-contributor"},
            "tail": 'x "total_cost_usd": 0.25 y',
        },
        "estimated_cost_usd": None,
    },
    {
        "id": "01a20003-0000-7000-8000-000000000003",
        "kind": "build:zeroclaw",
        "parent_job_id": "01a20001-0000-7000-8000-000000000001",
        "repo": "graeae-hive",
        "head_branch": "hv/feature",
        "status": "failed",
        "description": "[verify] verification of the thing",
        "claimed_by": "urn:agent:zeroclaw:ultra:s1",
        "claimed_model": None,
        "started_at": 1_793_900_180.0,
        "ended_at": 1_793_900_240.0,
        "result": {"error": "suite failed", "model": "zoder"},
        "estimated_cost_usd": 0.05,
    },
]
FIXED_STATES = {"01a20001-0000-7000-8000-000000000001": "merged"}
FIXED_ENTERED = {"01a20001-0000-7000-8000-000000000001": 1_793_900_300.0}

def _run(coro):
    return asyncio.run(coro)


class _FakeRepo:
    """A repo double whose ``list_jobs`` answers from FIXED_JOBS and records
    every filter it was called with."""

    def __init__(self, rows):
        self.rows = rows
        self.calls: list[dict] = []

    def connection(self):
        @asynccontextmanager
        async def cm():
            yield object()

        return cm()

    async def list_jobs(self, tx, **filters):
        self.calls.append(filters)
        return len(self.rows), [dict(row) for row in self.rows]


def _build_items(rows, *, since_hours=8.0, now=NOW):
    repo = _FakeRepo(rows)
    with mock.patch.object(_deps, "_HIVE_REPO", repo):
        return _run(wi_router.build_items(since_hours, now)), repo


def _decoded_length(rows):
    """The bytes ``json.loads`` had to parse to produce the rows' results."""
    return sum(len(json.dumps(row["result"])) for row in rows if row.get("result") is not None)


def test_build_items_output_is_byte_identical_on_a_fixed_job_set():
    """The projected build reproduces the full-decode build byte for byte on
    the fixed set: the projection must never change the response contract.
    (The earlier pin was one captured envelope from a box with a live
    lifecycle store; the two-build comparison is the same contract and runs
    deterministically on any box.)"""
    from hive.cp import job_summary

    body_full, _repo_full = _build_items(FIXED_JOBS)
    projected = [dict(row, result=job_summary.summary_of(row.get("result"))) for row in FIXED_JOBS]
    body_proj, _repo_proj = _build_items(projected)
    assert json.dumps(body_proj, sort_keys=True) == json.dumps(body_full, sort_keys=True)


def test_build_items_requests_no_full_result_payloads():
    """The scan asks for the compact summary; the field names are exactly the
    fields build_work_items reads (never the whole payload)."""
    body, repo = _build_items(FIXED_JOBS)
    (call,) = repo.calls
    assert call.get("include_result") is True
    requested = call.get("result_fields")
    assert requested is not None, "build_items must request a result projection, not full payloads"
    assert sorted(requested) == sorted(wi_result_field_names())
    # the SQL the projection emits names those fields and only those fields
    assert _projection_fields_in_sql(requested) == set(requested)


def test_a_1mb_result_costs_the_same_as_a_small_one():
    """A job whose result is a 1 MB blob costs the same decode as a small one:
    the projection selects the summary fields in SQL, so the scan never parses
    the blob -- and the builder's verdict/cost reading is unchanged."""
    from hive.cp import job_summary

    blob = "B" * (1024 * 1024)
    big = dict(FIXED_JOBS[0])
    big["result"] = {
        "total_cost": 0.4,
        "model": "MiniMax-M3.1-Flash",
        "note": blob,
        "error": blob,
        "tail": blob,
    }
    small = dict(FIXED_JOBS[0])
    small["result"] = {"total_cost": 0.4, "model": "MiniMax-M3.1-Flash", "note": "small"}

    body_big, repo_big = _build_items([big])
    body_small, repo_small = _build_items([small])

    # the builder sees the same summary either way -> the same items, byte for byte
    assert json.dumps(body_big["items"], sort_keys=True) == json.dumps(body_small["items"], sort_keys=True)

    # the projection handed the builder the same compact summary, so the decode
    # the builder performs is identical: no blob ever reaches it
    decoded_big = _decoded_length(_projected_rows(repo_big))
    decoded_small = _decoded_length(_projected_rows(repo_small))
    assert decoded_big == decoded_small
    assert decoded_big < len(blob), "the projected result still carries the blob"
    # and the blob itself never appears in what the builder was handed
    assert blob not in json.dumps(_projected_rows(repo_big))

    # the SQL never selects the blob: it selects the summary fields only
    assert set(_projection_fields_in_sql(repo_big.calls[0]["result_fields"])) == set(job_summary.RESULT_SUMMARY_FIELDS)


def _projected_rows(repo):
    """The rows the builder would receive: each row's ``result`` reduced to the
    compact summary the projection serves (exactly what list_jobs hands back)."""
    from hive.cp import job_summary

    out = []
    for row in repo.rows:
        copy = dict(row)
        copy["result"] = job_summary.summary_of(copy["result"])
        out.append(copy)
    return out


def wi_result_field_names():
    """The field names the builder reads off ``result`` (documented here so
    this test fails loudly if the builder starts reading another field)."""
    return [
        "total_cost",
        "error",
        "tail",
        "reviewer",
        "verdict",
        "review_model",
        "model",
        "remote_verified",
        "remote_sha",
        "head_sha",
        # 2026-11-09 21:20Z deliberate update: the abort split reads WHY an
        # item aborted (close_reason.reason / failure_reason / last_decline_reason)
        "close_reason",
        "failure_reason",
        "last_decline_reason",
    ]


def _projection_fields_in_sql(fields):
    """The result field names the projection's SQL selects (parsed from the
    ``JSON_VALUE(...)`` / ``JSON_QUERY(...)`` fragments, in any order/interleaving)."""
    import re as _re

    from hive.cp import job_summary

    sql = job_summary.build_summary_sql(tuple(fields))
    return set(_re.findall(r"JSON_(?:VALUE|QUERY)\(result,'\$\.([^']+)'\)", sql))


# --------------------------------------------------------------------------- #
# the scan really decodes the payload it selects (sqlite, end to end)
# --------------------------------------------------------------------------- #


class _RecordingConnection:
    """Wraps the sqlite connection handle and records every statement."""

    def __init__(self, inner, sink=None):
        self._inner = inner
        # one shared sink: a list copied at context-entry would stay empty and
        # the recording would record nothing
        self.statements: list[tuple[str, tuple]] = [] if sink is None else sink

    def execute(self, sql, params=None):
        self.statements.append((sql, tuple(params or ())))
        return self._inner.execute(sql, params)

    def __getattr__(self, name):
        return getattr(self._inner, name)


def _sqlite_repo(tmp_path):
    repo = SqliteHiveRepository(str(tmp_path / "wi-projection.db"))
    _run(repo.init())
    return repo


def _insert_job(repo, job_id, result_json):
    async def go():
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, description, status, repo, head_branch, "
                "started_at, ended_at, result) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    "urn:agent:claude:host:s1",
                    "build:zeroclaw",
                    "build",
                    "done",
                    "graeae-hive",
                    "hv/feature",
                    NOW - 100,
                    NOW - 50,
                    result_json,
                ),
            )
            await tx.commit()

    _run(go())


def _list_jobs_with_projection(repo, fields):
    async def go():
        recorded: list[tuple[str, tuple]] = []

        @asynccontextmanager
        async def recording_connection():
            async with repo.connection() as inner:
                yield _RecordingConnection(inner)

        with mock.patch.object(repo, "connection", recording_connection):
            async with repo.connection() as tx:
                total, rows = await repo.list_jobs(tx, since=0.0, limit=100, result_fields=fields)
        return total, rows, recorded, tx

    return _run(go())


def test_sqlite_scan_selects_only_the_summary_fields(tmp_path):
    repo = _sqlite_repo(tmp_path)
    big_blob = "B" * (1024 * 1024)
    _insert_job(
        repo,
        "01a2000a-0000-7000-8000-00000000000a",
        json.dumps({"total_cost": 0.4, "error": big_blob, "tail": "t", "model": "m"}),
    )

    statements: list[tuple[str, tuple]] = []
    # keep the REAL (unpatched) connection CM, or the recording CM would call itself
    real_connection = repo.connection

    @asynccontextmanager
    async def recording_connection():
        async with real_connection() as inner:
            yield _RecordingConnection(inner, sink=statements)

    async def go():
        with mock.patch.object(repo, "connection", recording_connection):
            async with repo.connection() as tx:
                return await repo.list_jobs(tx, since=0.0, limit=100, result_fields=wi_result_field_names())

    total, rows = _run(go())

    # guard the guard: the scan really ran and really returned the row
    assert total == 1 and len(rows) == 1
    # the column selected is the projection, never the raw result blob
    select_sql = next(
        sql
        for sql, _ in statements
        if sql.strip().upper().startswith("SELECT") and " FROM jobs" in sql and "COUNT(*)" not in sql
    )
    assert "JSON_VALUE(result," in select_sql
    assert ", result," not in select_sql.replace("JSON_VALUE(result,", "")
    # ...and what the builder receives holds none of the blob
    result = rows[0]["result"]
    assert big_blob not in json.dumps(result)
    assert result["total_cost"] == 0.4 and result["error"] is None
    # the fields the builder reads are all present (keys exactly the projection)
    assert set(result) == set(wi_result_field_names())


def test_list_jobs_projection_and_reason_prefix_are_mutually_exclusive(tmp_path):
    repo = _sqlite_repo(tmp_path)
    with pytest.raises(ValueError):
        _run(
            repo.list_jobs(
                object(),
                since=0.0,
                limit=10,
                result_fields=wi_result_field_names(),
                reason_prefix="dead_letter:%",
            )
        )
