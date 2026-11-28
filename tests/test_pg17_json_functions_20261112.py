"""Postgres 17 made ``JSON_VALUE`` / ``JSON_QUERY`` SQL/JSON syntax (2026-11-12, plan question 16).

The bus created compatibility functions named ``json_value(text, text)`` and ``json_query(text, text)`` for the
shared (sqlite reference) SQL; on 17 ``CREATE FUNCTION json_value(`` is a syntax error (42601) and the bus never
starts. The functions are now ``hive_json_value`` / ``hive_json_query`` and the postgres connection rewrites the
shared SQL's calls to them, so one schema runs on 16 and 17 and keeps the NULL-on-error contract (17's native
``JSON_VALUE`` raises on a malformed document). These tests need no server; the live 16/17 runs are the
persistence contract suite with ``POSTGRES_DSN`` set.
"""

from __future__ import annotations

import re

import pytest

from hive.persistence import postgres as pg

#: every PG17 keyword the shared SQL could call as a function name (the SQL/JSON family 17 added)
PG17_SQLJSON_KEYWORDS = ("json_value", "json_query", "json_exists", "json_table", "json_scalar", "json_serialize")


def test_no_compat_function_is_named_after_a_pg17_keyword():
    for ddl in pg.PG_COMPAT_FUNCTIONS:
        name = re.search(r"FUNCTION\s+([A-Za-z_\"]+)\s*\(", ddl).group(1).strip('"').lower()
        assert name not in PG17_SQLJSON_KEYWORDS, ddl.splitlines()[0]
    names = {re.search(r"FUNCTION\s+(\w+)", d).group(1) for d in pg.PG_COMPAT_FUNCTIONS}
    assert {"hive_json_value", "hive_json_query"} <= names


@pytest.mark.parametrize(
    ("sql", "want"),
    [
        ("SELECT JSON_VALUE(result,'$.a') FROM jobs", "SELECT hive_json_value(result,'$.a') FROM jobs"),
        (
            "select json_query(result, '$.b'), Json_Value (x,'$.c')",
            "select hive_json_query(result, '$.b'), hive_json_value (x,'$.c')",
        ),
        # inside a string literal or a quoted identifier it is data, never a call
        ("SELECT 'JSON_VALUE(' AS t, \"json_value\"(a,b)", "SELECT 'JSON_VALUE(' AS t, \"json_value\"(a,b)"),
        (
            "SELECT 'it''s JSON_VALUE(x)' , JSON_VALUE(r,'$.x')",
            "SELECT 'it''s JSON_VALUE(x)' , hive_json_value(r,'$.x')",
        ),
        # a longer identifier that merely contains the name is not the function
        (
            "SELECT my_json_value(a), json_value_x(b), hive_json_value(c,'$')",
            "SELECT my_json_value(a), json_value_x(b), hive_json_value(c,'$')",
        ),
        # a column called json_value (no call) is left alone
        ("SELECT json_value FROM t", "SELECT json_value FROM t"),
    ],
)
def test_shared_sql_calls_are_renamed(sql, want):
    assert pg.rename_json_functions(sql) == want


def test_every_statement_path_renames():
    """``_run`` and ``executemany`` both send the renamed SQL; a raw ``JSON_VALUE(`` never reaches the server."""

    class Conn:
        def __init__(self):
            self.sent = []

        def transaction(self):
            class T:
                async def start(self):
                    return None

            return T()

        async def fetch(self, sql, *args):
            self.sent.append(sql)
            return []

        async def execute(self, sql, *args):
            self.sent.append(sql)
            return "UPDATE 0"

        async def executemany(self, sql, seq):
            self.sent.append(sql)

    import asyncio

    raw = Conn()
    conn = pg._PgConnection(raw)

    async def go():
        await conn._run("SELECT JSON_VALUE(result,'$.a') FROM jobs WHERE id = ?", ("x",))
        await conn._run("UPDATE jobs SET x = 1 WHERE JSON_QUERY(result,'$.b') IS NOT NULL", ())
        await conn.executemany("UPDATE jobs SET y = ? WHERE JSON_VALUE(result,'$.c') = ?", [(1, "a")])

    asyncio.run(go())
    assert len(raw.sent) == 3
    for sql in raw.sent:
        assert not re.search(r"(?<![\w\"])json_(value|query)\s*\(", sql, re.IGNORECASE), sql
        assert "hive_json_" in sql


def test_legacy_cleanup_migration_quotes_the_old_names():
    """The migration that drops the pre-17 names must parse on 17: the names are quoted there."""
    from pathlib import Path

    text = (Path(__file__).resolve().parents[1] / "migrations" / "2026-11-12-pg17-json-functions.sql").read_text()
    # the statements, without the explanatory comments
    text = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))
    for name in ("json_value", "json_query"):
        assert f'DROP FUNCTION IF EXISTS "{name}"(text, text)' in text
        unquoted = re.search(rf"(?<![\w\"]){name}\s*\(", text.replace(f'"{name}"(', ""))
        assert unquoted is None, f"an unquoted {name}( call in the migration"
    assert "CREATE OR REPLACE FUNCTION hive_json_value(doc text, path text)" in text
