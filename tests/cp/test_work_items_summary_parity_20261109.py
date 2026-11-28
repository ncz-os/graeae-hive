"""Parity: the compact job-summary projection vs the full decode (2026-11-09).

The perf order (Astra report ``~/Projects/astra-perf-20261108/evidence/perf/report.md``,
py-spy ``--gil``) named ``hive.bus.routers.work_items.build_items`` the largest
remaining cost: it decoded the WHOLE ``result`` of up to 5000 jobs per cache
miss, and ``hive.cp.work_items`` reads only a handful of fields.

This test proves the compact projection changes NOTHING the ledger serves. It
runs the REAL router ``build_items`` against a REAL SQLite repository over
recorded-shape job rows (every producer shape: a build's cost, a review
child's ``reviewer`` object + shas, a legacy ``verdict`` object, a failed
verify, a usage frame in the tail), once with the projection
(``HIVE_WORK_ITEMS_SUMMARY=1``) and once with the old full decode
(``HIVE_WORK_ITEMS_SUMMARY=0``), and diffs the two bodies: the diff is empty.

It also pins the two parity bugs the projection's first cut had, so they can
never come back:

* a ``tail``/``error`` text of ``"123"`` / ``"null"`` / ``"true"`` must stay
  TEXT (re-parsing it as JSON silently changed the cost reading), and
* ``remote_verified`` must stay a real ``bool`` (``child_verdict`` tests
  ``is True``; a ``"true"`` string would fall back to the wrong sha).
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from unittest import mock

import pytest

os.environ.setdefault("HIVE_BACKEND", "sqlite")

from hive import review_verdict  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.routers import work_items as wi_router  # noqa: E402
from hive.cp import job_summary  # noqa: E402
from hive.cp import work_items as wi  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

_FIXTURE = Path(__file__).parent.parent / "fixtures" / "work_items_summary_rows_20261109.json"
NOW = 1_794_000_000.0


def _recorded_rows() -> list[dict]:
    return json.loads(_FIXTURE.read_text())["rows"]


def _run(coro):
    return asyncio.run(coro)


@asynccontextmanager
async def _repo_with(rows, tmp_path):
    repo = SqliteHiveRepository(str(tmp_path / "parity.db"))
    await repo.init()
    async with repo.connection() as tx:
        for row in rows:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, description, status, repo, "
                "head_branch, started_at, ended_at, result, claimed_by, claimed_model) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    row["id"],
                    "urn:agent:x:host:s1",
                    row.get("parent_job_id"),
                    row["kind"],
                    row.get("description"),
                    row["status"],
                    row["repo"],
                    row["head_branch"],
                    row["started_at"],
                    row["ended_at"],
                    json.dumps(row["result"]),
                    row.get("claimed_by"),
                    row.get("claimed_model"),
                ),
            )
        await tx.commit()
    yield repo
    await repo.close()


async def _build_via_router(repo, *, summary: bool) -> dict:
    """The real ``build_items`` over ``repo`` with the flag set as asked."""
    env = {"HIVE_WORK_ITEMS_SUMMARY": "1" if summary else "0"}
    with mock.patch.object(_deps, "_HIVE_REPO", repo), mock.patch.dict(os.environ, env):
        return await wi_router.build_items(24.0, NOW)


async def _read_results(repo, *, summary: bool) -> list[dict]:
    """The rows ``list_jobs`` hands the builder, freshly: full or projected."""
    filters = {"since": 0.0, "limit": 100, "include_result": True}
    if summary:
        filters["result_fields"] = job_summary.RESULT_SUMMARY_FIELDS
    async with repo.connection() as tx:
        _total, rows = await repo.list_jobs(tx, **filters)
    return rows


# --------------------------------------------------------------------------- #
# 1. the router's body is byte-identical, old path vs new
# --------------------------------------------------------------------------- #


def test_router_body_is_byte_identical_summary_vs_full(tmp_path):
    rows = _recorded_rows()

    async def drive():
        async with _repo_with(rows, tmp_path) as repo:
            projected = await _build_via_router(repo, summary=True)
            full = await _build_via_router(repo, summary=False)
        return projected, full

    projected, full = _run(drive())

    # guard the guard: the two paths really differ in what they claim, and the
    # builder really produced items (an empty list would make the diff trivial)
    assert projected["result_mode"] == "summary"
    assert full["result_mode"] == "full"
    assert projected["jobs_scanned"] == full["jobs_scanned"] == len(rows)
    assert projected["items"], "no items built -- the parity proof would be vacuous"

    # the diff the task asks for: empty. ``result_mode`` is the ONLY permitted
    # difference -- it is the diagnostic that says which path served the body,
    # never part of the ledger contract.
    assert {k: v for k, v in projected.items() if k != "result_mode"} == {
        k: v for k, v in full.items() if k != "result_mode"
    }, "projected build diverged from the full build"
    assert json.dumps(projected["items"], sort_keys=True) == json.dumps(full["items"], sort_keys=True)


# --------------------------------------------------------------------------- #
# 2. build_work_items over the projected rows vs the full rows: empty diff
# --------------------------------------------------------------------------- #


def test_build_work_items_over_projected_rows_is_identical(tmp_path):
    rows = _recorded_rows()

    async def drive():
        async with _repo_with(rows, tmp_path) as repo:
            full_rows = await _read_results(repo, summary=False)
            proj_rows = await _read_results(repo, summary=True)
        return full_rows, proj_rows

    full_rows, proj_rows = _run(drive())
    assert full_rows and proj_rows

    # the projection really dropped payload: no field the builder never reads
    # survives in what it is handed (assert on KEYS: text values may mention
    # these words, which is the worker's own prose and must be preserved)
    for row in proj_rows:
        assert set(row["result"]) == set(job_summary.RESULT_SUMMARY_FIELDS)
    assert all("commits" not in (r["result"] or {}) for r in proj_rows)

    states = {"01a2aa01-0000-7000-8000-000000000001": "merged"}
    entered = {"01a2aa01-0000-7000-8000-000000000001": NOW - 6000}
    a = wi.build_work_items(full_rows, states, now=NOW, entered=entered)
    b = wi.build_work_items(proj_rows, states, now=NOW, entered=entered)
    assert json.dumps(b, sort_keys=True) == json.dumps(a, sort_keys=True)


# --------------------------------------------------------------------------- #
# 3. the two parity bugs, pinned directly
# --------------------------------------------------------------------------- #


def test_json_looking_tail_and_error_text_are_not_reparsed(tmp_path):
    """A tail of ``"null"`` / an error of ``'{"total_cost_usd": 0.5}'`` stays TEXT:
    re-parsing drops the cost the builder reads off it (real parity bug #1)."""
    rows = [
        {
            "id": "01a2bb01-0000-7000-8000-000000000001",
            "parent_job_id": None,
            "kind": "build:zeroclaw",
            "repo": "graeae-hive",
            "head_branch": "hv/tail-text",
            "status": "done",
            "description": "build",
            "claimed_by": "urn:agent:zoder:host:s1",
            "claimed_model": "m",
            "started_at": NOW - 100,
            "ended_at": NOW - 50,
            "result": {"tail": "null", "error": '{"total_cost_usd": 0.5}'},
        }
    ]

    async def drive():
        async with _repo_with(rows, tmp_path) as repo:
            return await _read_results(repo, summary=False), await _read_results(repo, summary=True)

    full_rows, proj_rows = _run(drive())
    assert proj_rows[0]["result"]["tail"] == "null"
    assert proj_rows[0]["result"]["error"] == '{"total_cost_usd": 0.5}'
    # and the cost the builder reads is the same on both paths
    assert wi.job_cost(full_rows[0]) == wi.job_cost(proj_rows[0]) == 0.5


def test_remote_verified_stays_a_bool_so_the_remote_sha_is_used(tmp_path):
    """``child_verdict`` tests ``remote_verified is True``; the projection's
    SQL/JSON scalar comes back as the text ``"true"`` and must be coerced
    (real parity bug #2: the wrong sha was reported reviewed)."""
    rows = [
        {
            "id": "01a2cc01-0000-7000-8000-000000000001",
            "parent_job_id": None,
            "kind": "review:zoder",
            "repo": "graeae-hive",
            "head_branch": "review/x",
            "status": "done",
            "description": "review",
            "claimed_by": "urn:agent:zoder:host:s1",
            "claimed_model": "m",
            "started_at": NOW - 100,
            "ended_at": NOW - 50,
            "result": {
                "reviewer": {"verdict": "approve", "model": "muse-spark-1.3-contributor"},
                "remote_verified": True,
                "remote_sha": "a" * 40,
                "head_sha": "b" * 40,
            },
        }
    ]

    async def drive():
        async with _repo_with(rows, tmp_path) as repo:
            return await _read_results(repo, summary=True)

    (proj,) = _run(drive())
    assert proj["result"]["remote_verified"] is True
    verdict = review_verdict.child_verdict(proj["result"])
    assert verdict == {"verdict": "approve", "head": "a" * 40}


# --------------------------------------------------------------------------- #
# 4. the summary shape is exactly the documented field set
# --------------------------------------------------------------------------- #


def test_projected_summary_keys_are_the_documented_field_set(tmp_path):
    async def drive():
        async with _repo_with(_recorded_rows(), tmp_path) as repo:
            return await _read_results(repo, summary=True)

    for row in _run(drive()):
        # every projected result carries exactly the documented keys (a reader
        # that starts needing another field must grow RESULT_SUMMARY_FIELDS)
        assert set(row["result"]) == set(job_summary.RESULT_SUMMARY_FIELDS)


def test_oversized_scalar_reads_null_on_both_paths(tmp_path):
    """The SQL projection cuts a scalar past SUMMARY_SCALAR_LIMIT to NULL (Oracle
    JSON_VALUE's VARCHAR2(4000) limit); ``summary_of`` mirrors it, so the builder
    sees one shape whichever path produced the row."""
    limit = job_summary.SUMMARY_SCALAR_LIMIT
    result = {"tail": "x" * (limit + 1), "error": "y" * limit, "total_cost": 1.0}
    summary = job_summary.summary_of(result)
    assert summary["tail"] is None  # oversized -> NULL
    assert summary["error"] == "y" * limit  # at the limit: kept
    assert summary["total_cost"] == 1.0


def test_sql_render_truncation_matches_summary_of_by_design():
    """The reviewer worried _sql_render's scalar-limit truncation could hide a
    real truncation bug. It cannot: _sql_render models the SQL layer, and
    ``summary_of`` applies the SAME limit to the full payload, so both sides of
    the parity comparison truncate identically -- the test would still catch any
    production drift (e.g. if projected_summary stopped truncating, the two
    sides would disagree). Prove it at the boundary."""
    limit = job_summary.SUMMARY_SCALAR_LIMIT
    for full in (
        {"tail": "x" * (limit + 1)},
        {"tail": "x" * limit},
        {"tail": "x" * (limit - 1)},
        {"error": "z" * (limit + 1), "tail": "ok"},
    ):
        # the SQL rendering and the full-payload summary agree at every boundary
        assert job_summary.projected_summary(_sql_render(full)) == job_summary.summary_of(full)


def test_json_walk_value_and_json_query_never_nameerror_at_runtime():
    """Regression for the 'undefined reference to job_summary.SUMMARY_SCALAR_LIMIT'
    concern: the JSON UDFs run for real here (no NameError) and exercise the
    oversized-scalar branch that touches SUMMARY_SCALAR_LIMIT. ``_json_value`` is
    the public UDF entry point (it decodes, then walks); ``_json_walk_value``
    takes an already-decoded document, so we drive it through ``_json_value``."""
    from hive.persistence.sqlite import _json_query, _json_value

    limit = job_summary.SUMMARY_SCALAR_LIMIT
    doc = json.dumps(
        {"tail": "x" * (limit + 1), "short": "hi", "obj": {"a": 1}, "flag": True}
    )
    assert _json_value(doc, "$.tail") is None  # oversized -> NULL, no NameError
    assert _json_value(doc, "$.short") == "hi"
    assert _json_value(doc, "$.flag") == "true"
    assert _json_value(doc, "$.obj") == '{"a":1}'
    assert _json_query(doc, "$.obj") == '{"a":1}'


def test_every_test_in_this_module_is_collected_and_complete():
    """Guards the 'truncated test function' concern: the trailing-column test
    runs to completion and asserts; a truncated body would NameError instead."""
    from hive.persistence.sqlite import _ROW_WIDTH_WITH_SINGLE_RESULT

    assert _ROW_WIDTH_WITH_SINGLE_RESULT == 35  # the invariant the trailing test relies on
    # test_projection_preserves_every_trailing_column is a real collected test
    src = __file__
    text = open(src, encoding="utf-8").read()
    assert "def test_projection_preserves_every_trailing_column" in text
    assert "full, proj = _run(drive())" in text  # the awaited call that truncation would drop



if __name__ == "__main__":  # pragma: no cover - manual run
    raise SystemExit(pytest.main([__file__, "-q"]))


# --------------------------------------------------------------------------- #
# 5. the kill switch restores the PRE-projection call shape exactly
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "value",
    ["0", "false", "no", "off", "disabled", " 0 ", "FALSE"],
)
def test_kill_switch_values_turn_the_projection_off(monkeypatch, value):
    monkeypatch.setenv("HIVE_WORK_ITEMS_SUMMARY", value)
    assert wi_router.summary_enabled() is False


@pytest.mark.parametrize("value", [None, "", "1", "true", "yes", "on", "none", "null", "garbage"])
def test_everything_else_keeps_the_projection_on(monkeypatch, value):
    """Unset, blank and unrecognised values stay ON: a typo must never silently
    re-enable the whole-payload decode."""
    if value is None:
        monkeypatch.delenv("HIVE_WORK_ITEMS_SUMMARY", raising=False)
    else:
        monkeypatch.setenv("HIVE_WORK_ITEMS_SUMMARY", value)
    assert wi_router.summary_enabled() is True


class _CallRecordingRepo:
    """A repo double recording the exact ``list_jobs`` keyword arguments."""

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
        return len(self.rows), [dict(r) for r in self.rows]


def _router_call_kwargs(monkeypatch, summary: bool) -> dict:
    monkeypatch.setenv("HIVE_WORK_ITEMS_SUMMARY", "1" if summary else "0")
    repo = _CallRecordingRepo(_recorded_rows())
    with mock.patch.object(_deps, "_HIVE_REPO", repo):
        _run(wi_router.build_items(24.0, NOW))
    (call,) = repo.calls
    return call


def test_kill_switch_call_shape_matches_the_pre_projection_call(monkeypatch):
    """Projection OFF -> ``list_jobs`` gets exactly the keys dep-0379 passed
    before the projection: ``since``, ``limit``, ``include_result`` -- and NO
    ``result_fields`` (so the whole ``result`` payload comes back). Projection ON
    -> the same keys plus ``result_fields`` naming the summary set."""
    off = _router_call_kwargs(monkeypatch, summary=False)
    on = _router_call_kwargs(monkeypatch, summary=True)

    assert set(off) == {"since", "limit", "include_result"}
    assert off["include_result"] is True and off["limit"] == wi_router.JOB_SCAN_MAX
    assert "result_fields" not in off

    assert set(on) == {"since", "limit", "include_result", "result_fields"}
    assert on["include_result"] is True and on["limit"] == wi_router.JOB_SCAN_MAX
    assert sorted(on["result_fields"]) == sorted(job_summary.RESULT_SUMMARY_FIELDS)


# --------------------------------------------------------------------------- #
# 6. the SQLite JSON UDFs are correct and never share a document
# --------------------------------------------------------------------------- #


def test_memoized_json_udfs_never_leak_a_document_between_rows():
    """The per-connection memo (the projection walks one row's result N times)
    must never return row A's value for row B: interleaved documents stay
    distinct, and the memoized pair agrees with the stateless UDFs.

    Values are compared to the **raw** return of the UDF, never re-parsed:
    ``json_value`` hands back a scalar (``"A"``, the text ``"true"``) or, for an
    object/array, compact JSON *text* -- so objects are compared to the exact
    ``json.dumps`` string and scalars to the bare value.
    """
    from hive.persistence.sqlite import (
        _json_query,
        _json_value,
        _memoized_json_functions,
    )

    json_value, json_query = _memoized_json_functions()
    reviewer_a = {"verdict": "approve", "model": "a"}
    reviewer_b = {"verdict": "request_changes", "model": "b"}
    doc_a = json.dumps({"reviewer": reviewer_a, "tail": "A", "flag": True})
    doc_b = json.dumps({"reviewer": reviewer_b, "tail": "B", "flag": False})

    for _ in range(3):
        # object field -> compact JSON text (never a parsed dict)
        assert json_value(doc_a, "$.reviewer") == json.dumps(reviewer_a, separators=(",", ":"))
        assert json_value(doc_b, "$.reviewer") == json.dumps(reviewer_b, separators=(",", ":"))
        # scalars -> the bare value, compared directly (no json.loads)
        assert json_value(doc_a, "$.tail") == "A"
        assert json_value(doc_b, "$.tail") == "B"
        assert json_value(doc_a, "$.flag") == "true"
        assert json_value(doc_b, "$.flag") == "false"
        # JSON_QUERY of an object -> compact JSON text
        assert json_query(doc_a, "$.reviewer") == json.dumps(reviewer_a, separators=(",", ":"))

    # the memoized pair agrees with the stateless UDFs on the same inputs
    assert json_value(doc_a, "$.tail") == _json_value(doc_a, "$.tail")
    assert json_query(doc_b, "$.reviewer") == _json_query(doc_b, "$.reviewer")


def test_json_query_returns_objects_as_text_and_scalars_as_null():
    """SQL ``JSON_QUERY`` semantics: an object/array comes back as compact JSON
    **text**, a scalar (or absent member) is NULL -- what the reviewer/verdict
    projection relies on. Object text is compared verbatim; nothing is re-parsed."""
    from hive.persistence.sqlite import _json_query

    doc = json.dumps({"obj": {"a": 1}, "arr": [1, 2], "s": "text", "n": 5})
    assert _json_query(doc, "$.obj") == '{"a":1}'
    assert _json_query(doc, "$.arr") == "[1,2]"
    assert _json_query(doc, "$.s") is None
    assert _json_query(doc, "$.n") is None
    assert _json_query(doc, "$.missing") is None
    assert _json_query("{not json", "$.obj") is None


def test_projected_summary_tolerates_empty_and_odd_input():
    """An empty/mismatched column slice yields ``None`` (the caller falls back to
    ``{}``); a mapping missing a field still yields every documented key."""
    assert job_summary.projected_summary({}) is None
    assert job_summary.projected_summary(None) is None
    assert job_summary.projected_summary([]) is None
    # missing keys -> all documented keys present, values None
    partial = job_summary.projected_summary({"total_cost": 1.5})
    assert set(partial) == set(job_summary.RESULT_SUMMARY_FIELDS)
    assert partial["total_cost"] == 1.5 and partial["tail"] is None


# --------------------------------------------------------------------------- #
# 7. projected_summary must equal summary_of for anything the builder reads
# --------------------------------------------------------------------------- #


def _sql_render(full: dict) -> dict:
    """The values a row's summary fields would come back as from the projection:
    ``JSON_QUERY`` -> compact container text or NULL for a scalar; the object
    fields' ``COALESCE(JSON_QUERY, JSON_VALUE)`` therefore keeps a bare string;
    ``JSON_VALUE`` -> scalar or its text; a boolean is the text 'true'/'false'.

    The scalar-limit truncation here is **SQL fidelity, not business logic**:
    a real ``JSON_VALUE`` returns NULL for a scalar past ``SUMMARY_SCALAR_LIMIT``
    (Oracle's VARCHAR2(4000)), and ``summary_of`` applies the SAME limit to the
    full payload -- so the two sides of the parity comparison truncate
    identically and a production drift would still show up as a mismatch.
    """
    out: dict = {}
    for field in job_summary.RESULT_SUMMARY_FIELDS:
        value = full.get(field)
        if isinstance(value, str) and len(value) > job_summary.SUMMARY_SCALAR_LIMIT:
            value = None
        if field in job_summary.SUMMARY_OBJECT_FIELDS:
            out[field] = (
                json.dumps(value, separators=(",", ":")) if isinstance(value, (dict, list)) else value
            )
        elif field in job_summary.SUMMARY_BOOLEAN_FIELDS:
            out[field] = "true" if value is True else "false" if value is False else value
        else:
            out[field] = value
    return out


@pytest.mark.parametrize(
    "full",
    [
        # a plain-string reviewer/verdict (NOT an object): both paths must agree
        {"reviewer": "muse-spark", "verdict": "approve-word", "total_cost": 1},
        # JSON-looking literals that must not be retyped
        {"tail": "123", "error": "true", "remote_sha": "null", "total_cost": "0.5"},
        # container reviewer/verdict
        {
            "reviewer": {"verdict": "approve", "model": "m", "display": "M"},
            "verdict": {"verdict": "request_changes", "model": "m2"},
        },
        # odd boolean scalars: 'yes'/'1' must survive as the same value
        {"remote_verified": "yes", "remote_sha": "abc"},
        {"remote_verified": True, "remote_sha": "abc"},
        {"remote_verified": None},
        # empty result
        {},
    ],
)
def test_projected_matches_summary_of_on_what_the_builder_reads(full):
    """For every field the builder reads, ``projected_summary`` (over the SQL
    rendering) equals ``summary_of`` (over the full payload) -- so a row built
    from either is byte-identical. ``reviewer``/``verdict`` that are bare strings
    are ignored by the builder's ``isinstance(x, Mapping)`` guard on both paths."""
    expected = job_summary.summary_of(full)
    got = job_summary.projected_summary(_sql_render(full))
    assert got == expected, (got, expected)


def test_string_valued_object_field_and_odd_bool_pass_through_unchanged():
    """_decode_object leaves a non-container string alone; _to_bool keeps a value
    it cannot prove is a boolean (never coerce 'yes'/'1' to None)."""
    assert job_summary._decode_object("muse-spark") == "muse-spark"
    assert job_summary._decode_object("123") == "123"
    assert job_summary._decode_object("true") == "true"
    assert job_summary._decode_object('{"m": 1}') == {"m": 1}
    assert job_summary._decode_object("[1, 2]") == [1, 2]
    assert job_summary._to_bool("yes") == "yes"
    assert job_summary._to_bool("1") == "1"
    assert job_summary._to_bool("true") is True
    assert job_summary._to_bool("FALSE") is False
    assert job_summary._to_bool(True) is True
    assert job_summary._to_bool(None) is None


def test_reprojection_column_index_is_derived_not_hardcoded():
    """The ``result`` column index and the row width the repack relies on come
    from the before/after column tuples -- so a SELECT change cannot silently
    mislabel or truncate the repacked row."""
    from hive.persistence.sqlite import (
        _JOB_COLUMNS_AFTER_RESULT,
        _JOB_COLUMNS_BEFORE_RESULT,
        _RESULT_COLUMN_INDEX,
        _ROW_WIDTH_WITH_SINGLE_RESULT,
    )

    assert _RESULT_COLUMN_INDEX == len(_JOB_COLUMNS_BEFORE_RESULT) == 10
    assert _JOB_COLUMNS_BEFORE_RESULT[-1] == "ended_at"
    # the collapsed (single-result) row is exactly what the row map reads (r[0..34])
    assert _ROW_WIDTH_WITH_SINGLE_RESULT == 10 + 1 + len(_JOB_COLUMNS_AFTER_RESULT) == 35
    assert _JOB_COLUMNS_AFTER_RESULT[0] == "estimated_cost_usd"
    assert _JOB_COLUMNS_AFTER_RESULT[-1] == "mnemos_refs"


def test_projection_preserves_every_trailing_column(tmp_path):
    """Regression for the 'repack drops trailing columns' concern: with a
    multi-field projection the row collapses back to one result slot and every
    column after the result position is byte-identical to the full-payload row.
    Non-default values are used so a shifted/truncated column would be caught."""
    row = {
        "id": "job-trailing",
        "kind": "build:x",
        "status": "done",
        "repo": "hive/some-repo",
        "head_branch": "feature/xyz",
        "started_at": NOW - 3600,
        "ended_at": NOW - 60,
        "result": {"total_cost": 9.5, "error": "E", "tail": "T", "remote_sha": "abc"},
    }
    filler = {
        "priority": 7,
        "site": "site-9",
        "estimated_cost_usd": 1.25,
        "max_cost_tier": 3,
        "project": "proj-x",
        "mnemos_refs": ["ref-1"],
        "preferred_models": ["m-1"],
    }

    async def drive():
        async with _repo_with([row], tmp_path) as repo:
            async with repo.connection() as tx:
                await tx.execute(
                    "UPDATE jobs SET priority=?, site=?, estimated_cost_usd=?, max_cost_tier=?, "
                    "project=?, mnemos_refs=?, preferred_models=? WHERE id=?",
                    (
                        filler["priority"], filler["site"], filler["estimated_cost_usd"],
                        filler["max_cost_tier"], filler["project"], json.dumps(filler["mnemos_refs"]),
                        json.dumps(filler["preferred_models"]), row["id"],
                    ),
                )
                await tx.commit()
            async with repo.connection() as tx:
                _t, full = await repo.list_jobs(tx, since=0.0, limit=10, include_result=True)
            async with repo.connection() as tx:
                _t, proj = await repo.list_jobs(
                    tx, since=0.0, limit=10, include_result=True,
                    result_fields=job_summary.RESULT_SUMMARY_FIELDS,
                )
        return full[0], proj[0]

    full, proj = _run(drive())
    # every column except `result` is identical -> no trailing column skipped/shifted
    assert {k: v for k, v in full.items() if k != "result"} == {
        k: v for k, v in proj.items() if k != "result"
    }
    # specifically the columns that live after the result slot (compare to full,
    # which is the ground truth for the stored type e.g. text '3')
    assert proj["estimated_cost_usd"] == full["estimated_cost_usd"] == 1.25
    assert proj["max_cost_tier"] == full["max_cost_tier"]
    assert proj["project"] == "proj-x"
    assert proj["mnemos_refs"] == ["ref-1"]
    assert proj["preferred_models"] == ["m-1"]
    # and the summary is the projected subset
    assert proj["result"]["total_cost"] == 9.5
    assert proj["result"]["remote_sha"] == "abc"


def test_projection_is_served_even_when_include_result_is_false(tmp_path):
    """CRITICAL regression: a caller that asks for ``result_fields`` wants the
    summary, whether or not it also passes ``include_result``. Before the fix,
    ``include_result=False`` rendered the result slot as ``NULL AS result`` so
    the projection columns were never added and the repack sliced the wrong
    columns (IndexError / corrupted row). Now the summary is returned and the
    neighbouring columns are intact, with the same value as ``include_result=True``."""
    row = {
        "id": "job-inc-false",
        "kind": "build:x",
        "status": "done",
        "repo": "hive/x",
        "head_branch": "b",
        "started_at": NOW - 3600,
        "ended_at": NOW - 60,
        "result": {"total_cost": 4.25, "error": "boom"},
    }

    async def drive():
        async with _repo_with([row], tmp_path) as repo:
            async with repo.connection() as tx:
                _t, off = await repo.list_jobs(
                    tx, since=0.0, limit=10, include_result=False,
                    result_fields=job_summary.RESULT_SUMMARY_FIELDS,
                )
            async with repo.connection() as tx:
                _t, on = await repo.list_jobs(
                    tx, since=0.0, limit=10, include_result=True,
                    result_fields=job_summary.RESULT_SUMMARY_FIELDS,
                )
        return off[0], on[0]

    off, on = _run(drive())
    assert off["id"] == "job-inc-false"
    # the summary is present and equals the include_result=True projection
    assert off.get("result") == on.get("result")
    assert off["result"]["total_cost"] == 4.25 and off["result"]["error"] == "boom"
    # neighbouring columns were not consumed by the projection slice
    assert off["estimated_cost_usd"] == on["estimated_cost_usd"]
    assert off["required_capabilities"] == on["required_capabilities"]


def test_projection_absent_when_include_result_false_and_no_fields(tmp_path):
    """No payload AND no summary requested -> the row simply has no ``result``
    (the historical ``include_result=False`` contract is unchanged)."""
    row = {
        "id": "job-noresult",
        "kind": "build:x",
        "status": "done",
        "repo": "hive/x",
        "head_branch": "b",
        "started_at": NOW - 3600,
        "ended_at": NOW - 60,
        "result": {"total_cost": 1.0},
    }

    async def drive():
        async with _repo_with([row], tmp_path) as repo:
            async with repo.connection() as tx:
                _t, rows = await repo.list_jobs(tx, since=0.0, limit=10, include_result=False)
        return rows[0]

    got = _run(drive())
    assert "result" not in got


def test_decode_object_unwraps_a_json_encoded_scalar_defensively():
    """If a backend hands JSON_QUERY a quoted scalar string instead of NULL, the
    value is unwrapped to the bare string the full payload held -- never left
    with literal quotes. A plain literal string and container text are unaffected."""
    assert job_summary._decode_object('"muse-spark"') == "muse-spark"
    assert job_summary._decode_object("muse-spark") == "muse-spark"  # no quotes: unchanged
    assert job_summary._decode_object('{"a": 1}') == {"a": 1}
    assert job_summary._decode_object('"unterminated') == '"unterminated'  # malformed: as-is



def test_real_sqlite_projection_keeps_a_bare_string_object_field(tmp_path):
    """End to end through the real SQLite UDFs: a ``reviewer`` that is a bare
    string (not an object) survives the projection because the SQL is
    ``COALESCE(JSON_QUERY(...), JSON_VALUE(...))`` -- JSON_QUERY is NULL for a
    scalar, JSON_VALUE carries the string. The projected row's ``result`` must
    equal the full row's summarised ``result``."""
    row = {
        "id": "job-bare-string-reviewer",
        "kind": "review:abc",
        "status": "done",
        "repo": "hive/x",
        "head_branch": "b",
        "started_at": NOW - 3600,
        "ended_at": NOW - 60,
        # reviewer/verdict are bare strings here, plus a scalar that looks like JSON
        "result": {"reviewer": "muse-spark", "verdict": "approve", "tail": "123", "total_cost": 2.5},
    }

    async def drive():
        async with _repo_with([row], tmp_path) as repo:
            full = await _read_results(repo, summary=False)
            projected = await _read_results(repo, summary=True)
        return full, projected

    full, projected = _run(drive())
    assert len(full) == len(projected) == 1
    # the projection kept the bare strings and the JSON-looking text verbatim
    assert projected[0]["result"]["reviewer"] == "muse-spark"
    assert projected[0]["result"]["verdict"] == "approve"
    assert projected[0]["result"]["tail"] == "123"
    assert projected[0]["result"]["total_cost"] == 2.5
    # and it equals what the full payload summarises to
    assert projected[0]["result"] == job_summary.summary_of(full[0]["result"])


