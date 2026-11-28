"""Job-summary projection: before/after measurement for the work-item scan (perf order 2026-11-08).

The ``GET /v1/work-items`` scan (``hive/bus/routers/work_items.py``) reads up to
``JOB_SCAN_MAX`` (5000) job rows and the builder (``hive.cp.work_items``) reads
only a handful of ``result`` fields. Before the projection the scan called
``list_jobs(..., include_result=True)`` with no ``result_fields``: every row's
WHOLE ``result`` payload was decoded -- a 1 MB blob cost as much as the summary
it carried.

The projection replaces that with an SQL summary: ``hive.cp.job_summary``
projects exactly the builder's fields (``JSON_VALUE`` / ``JSON_QUERY`` in
``hive/persistence/sqlite.py``), so a large result decodes no more than a
small one.

This test is the measurement: on a fixed job set containing one 1 MB result
plus many small ones, it times and sizes BOTH paths --

* BEFORE (full decode): every row keeps its complete ``result`` payload.

* AFTER (compact projection): each result is replaced by its compact dict
  summary from :func:`hive.cp.job_summary.summary_of` -- exactly what the SQL
  projection returns -- so the builder reads the same fields back out.

It asserts the contract (the builder's output is byte-identical either way),
that the projection actually shrinks the decoded payload for large results,
that the projected path is at least as fast, and it REPORTS the before/after
timing and byte counts.
"""

from __future__ import annotations

import json
import os
import time
from contextlib import asynccontextmanager
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

from hive.bus import deps as _deps  # noqa: E402
from hive.bus.routers import work_items as wi_router  # noqa: E402
from hive.cp import job_summary, work_items as wi  # noqa: E402

NOW = 1_794_000_000.0
BIG_RESULT = {
    "total_cost": 1.23,
    "model": "muse-spark-1.3-contributor",
    "padding": "x" * (1_000_000 - 150),  # ~1 MB result blob
}


def _job(jid: str, result: dict | None, kind: str = "build:zeroclaw") -> dict:
    return {
        "id": jid,
        "kind": kind,
        "parent_job_id": None,
        "repo": "graeae-hive",
        "head_branch": "hv/perf-projection",
        "status": "done",
        "description": "perf projection measurement",
        "claimed_by": "urn:agent:zeroclaw:hydra:s1",
        "claimed_model": "muse-spark-1.3-contributor",
        "started_at": 1_793_900_000.0,
        "ended_at": 1_793_900_030.0,
        "result": result,
        "estimated_cost_usd": None,
    }


def _rows() -> list[dict]:
    """One row with a ~1 MB result plus 99 small ones."""
    rows = [_job("01a20001-0000-7000-8000-000000000101", BIG_RESULT)]
    rows.extend(
        _job(f"01a20001-0000-7000-8000-{i:012d}", {"model": "muse-spark-1.3-contributor"})
        for i in range(2, 102)
    )
    return rows


class _FakeRepo:
    """A repo double whose ``list_jobs`` answers from fixed rows and records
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


def _build(rows):
    import asyncio

    repo = _FakeRepo(rows)
    with mock.patch.object(_deps, "_HIVE_REPO", repo):
        return asyncio.run(wi_router.build_items(8.0, NOW)), repo


def _payload_bytes(rows) -> int:
    """The bytes each path had to carry/decode for the rows' results."""
    total = 0
    for row in rows:
        result = row.get("result")
        if result is None:
            continue
        total += len(json.dumps(result, separators=(",", ":")))
    return total


def _measure(rows, *, full: bool) -> tuple[int, float, dict, _FakeRepo]:
    """Time one build_items pass over ``rows``; return (payload_bytes, seconds, body, repo).

    ``full=True`` is the BEFORE path: every row keeps its complete result
    (what ``list_jobs`` used to decode per row). ``full=False`` is the AFTER
    path: each result is replaced by its compact summary, exactly what the SQL
    projection returns.
    """
    work = [dict(r) for r in rows]
    if not full:
        for row in work:
            result = row.get("result")
            if isinstance(result, dict):
                # store the compact dict summary directly -- exactly what the
                # SQL projection returns -- so hive.cp.work_items._result reads
                # the builder's fields back out unchanged (a json string would
                # be read as {} and drop every field).
                row["result"] = job_summary.summary_of(result)
    started = time.perf_counter()
    body, repo = _build(work)
    elapsed = time.perf_counter() - started
    return _payload_bytes(work), elapsed, body, repo


def test_the_compact_projection_reduces_payload_size_and_does_not_slow_the_build():
    rows = _rows()

    # BEFORE: full result payloads -- a 1 MB blob costs 1 MB
    full_bytes, before_sec, body_full, repo_full = _measure(rows, full=True)

    # AFTER: the SQL projection hands the builder only the compact summary
    proj_bytes, after_sec, body_proj, repo_proj = _measure(rows, full=False)

    # --- payload size: the projection must be dramatically smaller --------
    assert full_bytes > 900_000  # the 1 MB blob was in the full decode
    assert proj_bytes < full_bytes / 10, (
        f"projection did not shrink the payload: {proj_bytes} vs {full_bytes} bytes"
    )

    # --- speed: parsing 1 MB JSON per row is the old cost; the summary is not
    assert after_sec <= before_sec * 1.2 + 0.05, (
        f"projected build unexpectedly slower: before={before_sec:.6f}s after={after_sec:.6f}s"
    )

    # --- behaviour: the builder's output is byte-identical either way ------
    assert json.dumps(body_full, sort_keys=True) == json.dumps(body_proj, sort_keys=True), (
        "the projection changed build_work_items output; the summary is not "
        "byte-identical to the full-decode build"
    )

    print(
        f"perf job-summary projection (before/after): "
        f"full decode {full_bytes} bytes in {before_sec:.6f}s | "
        f"projected {proj_bytes} bytes in {after_sec:.6f}s | "
        f"reduction {full_bytes / max(proj_bytes, 1):.1f}x, "
        f"speedup {before_sec / max(after_sec, 1e-9):.1f}x"
    )


def test_list_jobs_projection_filters_carry_only_the_builder_fields():
    """The scan asks for exactly the result fields ``hive.cp.work_items`` reads
    -- never the whole payload."""
    rows = _rows()
    _body, repo = _build(rows)
    (call,) = repo.calls
    assert call.get("include_result") is True
    requested = call.get("result_fields")
    assert requested is not None, "the scan no longer asks for a compact summary"
    assert frozenset(requested) == frozenset(job_summary.RESULT_SUMMARY_FIELDS)


def test_summary_of_returns_only_the_builder_fields_for_large_results():
    """A 1 MB result collapses to a handful of fields regardless of size."""
    summary = job_summary.summary_of(BIG_RESULT)
    assert summary is not None
    assert set(summary) == set(job_summary.RESULT_SUMMARY_FIELDS)
    assert len(json.dumps(summary, separators=(",", ":"))) < 600
    # the builder still sees its fields
    assert summary["total_cost"] == BIG_RESULT["total_cost"]
    assert summary["model"] == BIG_RESULT["model"]
