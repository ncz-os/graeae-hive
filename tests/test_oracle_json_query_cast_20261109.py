"""Oracle-dialect compile/exec tests for the JSON summary projection.

2026-11-09 09:20Z regression: the summary projection
``COALESCE(JSON_QUERY(result,'$.x'), JSON_VALUE(result,'$.x'))`` compiled green
on SQLite and raised ORA-00932 on the live Oracle (JSON_QUERY types CLOB,
JSON_VALUE types CHAR) -- /v1/work-items and /v1/cp/overview 500'd until the
projection was disabled with HIVE_WORK_ITEMS_SUMMARY=0. The Oracle translator
now gives ``JSON_QUERY`` an explicit ``RETURNING VARCHAR2(4000)`` so both
COALESCE arms are VARCHAR2 (the same cap JSON_VALUE already has).

These tests pin the rewrite unconditionally, and -- when
``HIVE_TEST_ORACLE_DSN`` is set (``HIVE_TEST_ORACLE_USER``/``_PASSWORD``) --
parse (EXPLAIN PLAN), execute and byte-compare the projection against the
Python ``summary_of`` path on a REAL Oracle, so this class cannot ship green on
SQLite only.
"""

from __future__ import annotations

import json
import os

import pytest

from hive.cp.job_summary import (
    RESULT_SUMMARY_FIELDS,
    SUMMARY_OBJECT_FIELDS,
    build_summary_sql,
    projected_summary,
    summary_of,
)
from hive.persistence.oracle import _translate_sql


def _fragment() -> str:
    return f"SELECT {build_summary_sql()} FROM hive_jobs"


def test_every_json_call_gets_char_semantic_returning():
    """Every JSON_QUERY/JSON_VALUE compiles to VARCHAR2(4000 CHAR)-returning.

    CHAR semantics: plain VARCHAR2(4000) is BYTES, so a 4000-char multibyte
    scalar would overflow to NULL while the Python summary_of path reads it.
    """
    translated, _ = _translate_sql(_fragment())
    assert translated is not None
    calls = translated.count("JSON_QUERY(") + translated.count("JSON_VALUE(")
    assert calls >= len(RESULT_SUMMARY_FIELDS) + len(SUMMARY_OBJECT_FIELDS)
    assert translated.count("RETURNING VARCHAR2(32767 CHAR)") == calls
    for field in SUMMARY_OBJECT_FIELDS:
        assert f"JSON_QUERY(result,'$.{field}' RETURNING VARCHAR2(32767 CHAR))" in translated


def test_a_json_call_that_already_returns_is_untouched():
    sql = "SELECT JSON_QUERY(result,'$.x' RETURNING CLOB) FROM hive_jobs"
    translated, _ = _translate_sql(sql)
    assert translated is not None
    assert translated.count("RETURNING") == 1
    assert "RETURNING CLOB" in translated


def test_the_coalesce_arms_are_type_compatible_after_translation():
    """The compile contract at string level: both arms of every COALESCE are
    VARCHAR2(4000 CHAR)-typed."""
    translated, _ = _translate_sql(_fragment())
    assert translated is not None
    for field in SUMMARY_OBJECT_FIELDS:
        frag = f"COALESCE(JSON_QUERY(result,'$.{field}' RETURNING VARCHAR2(32767 CHAR)), JSON_VALUE(result,'$.{field}' RETURNING VARCHAR2(32767 CHAR)))"
        assert frag in translated


# --------------------------------------------------------------------------- #
# Live Oracle: parse + execute + byte-parity with the Python path
# --------------------------------------------------------------------------- #
_ORACLE_DSN = os.environ.get("HIVE_TEST_ORACLE_DSN")
_oracle = pytest.mark.skipif(
    not _ORACLE_DSN,
    reason="HIVE_TEST_ORACLE_DSN not set: live Oracle compile/exec test skipped (SQLite-only green is what this guards; run with the bus Oracle DSN)",
)


def _connect():
    import oracledb

    return oracledb.connect(
        user=os.environ.get("HIVE_TEST_ORACLE_USER", "mnemos"),
        password=os.environ.get("HIVE_TEST_ORACLE_PASSWORD", "mnemos_dev"),
        dsn=_ORACLE_DSN,
    )


@_oracle
def test_the_projection_parses_on_real_oracle():
    """EXPLAIN PLAN is Oracle's own parse: the translated statement must compile."""
    translated, _ = _translate_sql(_fragment() + " WHERE ROWNUM <= 5")
    assert translated is not None
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute("EXPLAIN PLAN FOR " + translated)
        cur.execute(
            "SELECT COUNT(*) FROM plan_table WHERE statement_id IS NOT NULL"
        )
    finally:
        conn.close()


@_oracle
def test_the_projection_is_byte_identical_to_the_python_path():
    """Projected columns == summary_of(raw result) for every sampled row."""
    translated, _ = _translate_sql(
        f"SELECT {build_summary_sql()}, result FROM hive_jobs WHERE ROWNUM <= 50"
    )
    assert translated is not None
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(translated)
        rows = cur.fetchall()
    finally:
        conn.close()
    compared = 0
    for row in rows:
        projected = dict(zip(RESULT_SUMMARY_FIELDS, row[:-1]))
        raw = row[-1]
        try:
            result = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
        except (TypeError, ValueError):
            result = None
        expected = summary_of(result)
        got = projected_summary(projected)
        assert got == expected, f"projection diverged from summary_of: {got!r} != {expected!r}"
        compared += 1
    assert compared > 0, "no rows sampled to compare"
