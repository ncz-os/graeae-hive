"""Characterisation: `create_schema` for merge lanes (FB906).

`hive/cp/merge_lanes.py` creates one additive table: `merge_lanes`, one row per
repository, migrated from the merge pass's TOML target table.
"""

from __future__ import annotations

import sqlite3

from hive.cp.merge_lanes import DDL, create_schema

EXPECTED = [
    ("name", "TEXT", 0, 1),
    ("project", "TEXT", 0, 0),
    ("repo", "TEXT", 0, 0),
    ("target", "TEXT", 0, 0),
    ("targets_json", "TEXT", 0, 0),
    ("aliases_json", "TEXT", 0, 0),
    ("kind", "TEXT", 0, 0),
    ("apply", "INTEGER", 0, 0),
    ("build_hosts_json", "TEXT", 0, 0),
    ("repo_class", "TEXT", 0, 0),
    ("repo_owner", "TEXT", 0, 0),
    ("updated_at", "REAL", 0, 0),
    ("merge_policy", "TEXT", 0, 0),
    ("merge_cap_per_hour", "INTEGER", 0, 0),
]


def fresh():
    return sqlite3.connect(":memory:")


def table_columns(conn):
    return [(row[1], row[2], row[3], row[5]) for row in conn.execute("PRAGMA table_info(merge_lanes)")]


def schema_snapshot(conn):
    return [tuple(row) for row in conn.execute("SELECT type, name, sql FROM sqlite_master ORDER BY type, name")]


def test_create_schema_creates_the_table():
    conn = fresh()
    create_schema(conn)
    names = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    assert "merge_lanes" in names


def test_the_documented_columns_exist_in_order():
    conn = fresh()
    create_schema(conn)
    assert table_columns(conn) == EXPECTED


def test_name_is_the_only_primary_key():
    conn = fresh()
    create_schema(conn)
    primary = [column for column in table_columns(conn) if column[3]]
    assert primary == [("name", "TEXT", 0, 1)]


def test_no_column_is_declared_not_null():
    conn = fresh()
    create_schema(conn)
    assert all(column[2] == 0 for column in table_columns(conn))


def test_applying_twice_is_a_no_op():
    conn = fresh()
    create_schema(conn)
    first = schema_snapshot(conn)
    create_schema(conn)
    assert schema_snapshot(conn) == first


def test_existing_rows_survive_a_second_application():
    conn = fresh()
    create_schema(conn)
    conn.execute("INSERT INTO merge_lanes (name, target) VALUES ('hive', 'main')")
    conn.commit()
    create_schema(conn)
    assert conn.execute("SELECT name, target FROM merge_lanes").fetchall() == [("hive", "main")]


def test_the_ddl_is_additive_only():
    upper = DDL.upper()
    for destructive in ("DROP ", "DELETE ", "TRUNCATE", "ALTER ", "REPLACE INTO"):
        assert destructive not in upper


def test_the_ddl_uses_if_not_exists():
    assert "CREATE TABLE IF NOT EXISTS MERGE_LANES" in DDL.upper()


def test_the_ddl_creates_one_table_and_no_index():
    assert DDL.upper().count("CREATE TABLE") == 1
    assert "CREATE INDEX" not in DDL.upper()
    conn = fresh()
    create_schema(conn)
    indexes = [
        row[0]
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'index'")
        if not row[0].startswith("sqlite_autoindex")
    ]
    assert indexes == []


def test_a_bare_insert_leaves_the_other_columns_null():
    conn = fresh()
    create_schema(conn)
    conn.execute("INSERT INTO merge_lanes (name) VALUES ('hive')")
    row = conn.execute(
        "SELECT project, repo, target, apply, updated_at FROM merge_lanes WHERE name = 'hive'"
    ).fetchone()
    assert row == (None, None, None, None, None)


def test_create_schema_commits_an_open_transaction():
    conn = fresh()
    create_schema(conn)
    conn.execute("INSERT INTO merge_lanes (name) VALUES ('pending')")
    assert conn.in_transaction is True
    create_schema(conn)
    assert conn.in_transaction is False
    assert conn.execute("SELECT count(*) FROM merge_lanes").fetchone()[0] == 1


def test_create_schema_returns_none():
    conn = fresh()
    assert create_schema(conn) is None
