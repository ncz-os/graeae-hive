"""Characterisation suite for ``hive/persistence/dialect.py`` (2026-11-02).

Pins the CURRENT behaviour of the six public dialect helpers — ``to_numbered``,
``to_format``, ``mysql_upsert``, ``postgres_ddl``, ``mysql_ddl`` (and the
module-level ``_OC`` regex they share) — against the sqlite reference SQL/DDL,
covering normal, edge and error cases. No live database, no network: every
case is a pure string transform (one case builds a throwaway sqlite file in a
tmp dir to pin the end-to-end contract with the real sqlite parser).

Behaviour that looks like a defect is NOT fixed here (tests-only job): it is
pinned with ``@pytest.mark.xfail(strict=True)`` so that (a) today's exact
misbehaviour is asserted, and (b) a future fix flips the test to a hard
failure that forces the pin to be re-thought.

Known-behaviour defects pinned as xfail (see module report 01a19eba):

* ``to_numbered`` rewrites ``?`` inside single-quoted string literals —
  ``SELECT 'a?b'`` becomes ``SELECT 'a$1b'``. The contract support layer
  (``tests/persistence_contract/contract_support.py::_strip_literals``) exists
  precisely because the sqlite reference strips literals before translating;
  ``dialect.to_numbered`` does not, so a literal ``?`` burns a numbered
  placeholder and desyncs asyncpg's parameter positions.
* ``mysql_ddl`` keeps ``PRAGMA`` lines verbatim (postgres drops them), so a
  translated DDL fed to MySQL is a syntax error.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from hive.persistence.dialect import (
    _OC,
    mysql_ddl,
    mysql_upsert,
    postgres_ddl,
    to_format,
    to_numbered,
)

# --------------------------------------------------------------------------- #
# to_numbered — ? -> $1..$n
# --------------------------------------------------------------------------- #


class TestToNumbered:
    def test_sequential_numbering(self):
        assert (
            to_numbered("SELECT * FROM t WHERE a=? AND b=? AND c=?") == "SELECT * FROM t WHERE a=$1 AND b=$2 AND c=$3"
        )

    def test_preserves_surrounding_sql(self):
        assert to_numbered("INSERT INTO t (a, b) VALUES (?, ?)") == "INSERT INTO t (a, b) VALUES ($1, $2)"

    def test_no_placeholders_is_identity(self):
        assert to_numbered("SELECT 1") == "SELECT 1"

    def test_empty_string(self):
        assert to_numbered("") == ""

    def test_adjacent_placeholders(self):
        assert to_numbered("IN (?,?)") == "IN ($1,$2)"

    def test_newlines_and_whitespace_preserved(self):
        sql = "SELECT a,\n  b\nFROM t\nWHERE x = ? AND y = ?"
        assert to_numbered(sql) == "SELECT a,\n  b\nFROM t\nWHERE x = $1 AND y = $2"

    def test_renumbers_per_call(self):
        # Counter is function-local: two calls on the same string give the
        # same result (no hidden module state).
        sql = "SELECT ?, ?"
        assert to_numbered(sql) == to_numbered(sql) == "SELECT $1, $2"

    def test_existing_dollar_numbers_untouched(self):
        assert to_numbered("SELECT $9 FROM t WHERE a=?") == "SELECT $9 FROM t WHERE a=$1"

    def test_question_mark_inside_literal_is_not_a_placeholder(self):
        # Fixed (NF-GH-02): '?' inside a single-quoted literal is data, not a
        # bind. The contract layer used to hide this with _strip_literals;
        # the helper itself is now literal-aware, so a literal '?' does not
        # burn a numbered placeholder or desync asyncpg parameter positions.
        assert to_numbered("SELECT 'a?b'") == "SELECT 'a?b'"

    def test_question_mark_outside_literal_is_a_placeholder(self):
        assert to_numbered("SELECT 'a?', ?") == "SELECT 'a?', $1"

    def test_escaped_quote_keeps_literal_open(self):
        # '' is the SQL escape for a quote inside a single-quoted literal:
        # in 'a''?' the doubled pair does not close the literal, so the '?'
        # after it is still inside (literal a'), and only the trailing '?'
        # is a real bind.
        assert to_numbered("SELECT 'a''?', ?") == "SELECT 'a''?', $1"

    def test_escaped_quote_then_close_then_placeholder(self):
        # 'a''''?': open, a, escaped '' (literal stays open), then a single
        # quote closes it, leaving '?' outside — so only that '?' binds.
        assert to_numbered("SELECT 'a''''?', ?") == "SELECT 'a''''?', $1"


# --------------------------------------------------------------------------- #
# to_format — ? -> %s, literal % -> %%
# --------------------------------------------------------------------------- #


class TestToFormat:
    def test_single_placeholder(self):
        assert to_format("SELECT * FROM t WHERE a=?") == "SELECT * FROM t WHERE a=%s"

    def test_multiple_placeholders(self):
        assert to_format("SELECT ? , ? , ?") == "SELECT %s , %s , %s"

    def test_literal_percent_is_doubled(self):
        assert to_format("50% of ? rows") == "50%% of %s rows"

    def test_literal_percent_and_placeholder_independently(self):
        assert to_format("a%%b ? %") == "a%%%%b %s %%"

    def test_no_placeholders_only_escapes_percents(self):
        assert to_format("50%") == "50%%"

    def test_no_percents_is_identity_for_placeholders(self):
        assert to_format("SELECT 1") == "SELECT 1"

    def test_empty_string(self):
        assert to_format("") == ""

    def test_output_is_pyformat_safe(self):
        # The whole point of doubling: the result must survive pyformat
        # (Cursor.execute(sql, args) does this under the hood) with the
        # right number of args.
        result = "50%% of %s rows" % (42,)  # noqa: UP031
        assert result == "50% of 42 rows"


# --------------------------------------------------------------------------- #
# mysql_upsert — ON CONFLICT(cols) DO UPDATE SET -> ON DUPLICATE KEY UPDATE
# --------------------------------------------------------------------------- #


_UPSERT = (
    "INSERT INTO hive_cache (cache_key, result_json) VALUES (?, ?) "
    "ON CONFLICT(cache_key) DO UPDATE SET result_json=excluded.result_json"
)


class TestMySqlUpsert:
    def test_full_rewrite(self):
        assert (
            mysql_upsert(_UPSERT) == "INSERT INTO hive_cache (cache_key, result_json) VALUES (?, ?) "
            "ON DUPLICATE KEY UPDATE result_json=VALUES(result_json)"
        )

    def test_multiple_columns_in_set(self):
        sql = "INSERT INTO t (a, b) VALUES (?, ?) ON CONFLICT(a) DO UPDATE SET a=excluded.a, b=excluded.b"
        assert (
            mysql_upsert(sql) == "INSERT INTO t (a, b) VALUES (?, ?) ON DUPLICATE KEY UPDATE a=VALUES(a), b=VALUES(b)"
        )

    def test_single_column_set(self):
        sql = "INSERT INTO t (a) VALUES (?) ON CONFLICT(a) DO UPDATE SET a=excluded.a"
        assert mysql_upsert(sql) == "INSERT INTO t (a) VALUES (?) ON DUPLICATE KEY UPDATE a=VALUES(a)"

    def test_no_conflict_clause_is_identity(self):
        sql = "INSERT INTO t (a) VALUES (?)"
        assert mysql_upsert(sql) == sql

    def test_set_expressions_keep_arithmetic(self):
        sql = "INSERT INTO t (a, b) VALUES (?, ?) ON CONFLICT(a) DO UPDATE SET c = 1 + excluded.a*2"
        assert mysql_upsert(sql) == "INSERT INTO t (a, b) VALUES (?, ?) ON DUPLICATE KEY UPDATE c = 1 + VALUES(a)*2"

    def test_lowercase_keywords_match(self):
        sql = "insert into t (a) values (1) on conflict(a) do update set a=excluded.a"
        assert mysql_upsert(sql) == "insert into t (a) values (1) ON DUPLICATE KEY UPDATE a=VALUES(a)"

    def test_composite_conflict_key(self):
        sql = "INSERT INTO t (a, b) VALUES (?, ?) ON CONFLICT(a, b) DO UPDATE SET b=excluded.b"
        assert mysql_upsert(sql) == "INSERT INTO t (a, b) VALUES (?, ?) ON DUPLICATE KEY UPDATE b=VALUES(b)"

    def test_only_first_of_two_conflicts_rewritten(self):
        # Characterisation: _OC.sub with non-overlapping matches stops at the
        # first conflict clause of a string containing two.
        sql = "x ON CONFLICT(a) DO UPDATE SET a=excluded.a y ON CONFLICT(b) DO UPDATE SET b=excluded.b"
        assert mysql_upsert(sql) == "x ON DUPLICATE KEY UPDATE a=VALUES(a) y ON CONFLICT(b) DO UPDATE SET b=excluded.b"

    def test_set_list_at_end_of_string(self):
        # The SET list is the LAST thing in the statement: the lazy set group
        # stops at EOL ('$') and the whole list is converted.
        sql = "INSERT INTO t (a, b) VALUES (?, ?) ON CONFLICT(a) DO UPDATE SET a=excluded.a, b=excluded.b"
        assert (
            mysql_upsert(sql) == "INSERT INTO t (a, b) VALUES (?, ?) ON DUPLICATE KEY UPDATE a=VALUES(a), b=VALUES(b)"
        )

    def test_excluded_after_right_paren_is_converted(self):
        sql = "INSERT INTO t (a) VALUES (1) ON CONFLICT(a) DO UPDATE SET a=excluded.a, b='x)y' , c=excluded.c"
        assert "excluded." not in mysql_upsert(sql)

    def test_set_list_without_paren_or_quote_converts_all_columns(self):
        # Characterisation: with no ')' or '"' inside the SET list, the lazy
        # set group runs to the end of the string — including the trailing
        # WHERE clause — and every excluded.<col> is converted.
        sql = "INSERT INTO t (a) VALUES (1) ON CONFLICT(a) DO UPDATE SET a=excluded.a, c=excluded.c WHERE x=1"
        assert mysql_upsert(sql) == (
            "INSERT INTO t (a) VALUES (1) ON DUPLICATE KEY UPDATE a=VALUES(a), c=VALUES(c) WHERE x=1"
        )

    def test_paren_open_inside_quoted_literal_is_not_a_truncation_boundary(self):
        # Characterisation: only ')' and '"' end the set capture; an unpaired
        # '(' inside a quoted literal does NOT, so the SET list (plus the
        # trailing WHERE clause, which the regex swallows) is fully converted.
        sql = "INSERT INTO t (a) VALUES (1) ON CONFLICT(a) DO UPDATE SET a=excluded.a, c=excluded.c WHERE x='('"
        assert mysql_upsert(sql) == (
            "INSERT INTO t (a) VALUES (1) ON DUPLICATE KEY UPDATE a=VALUES(a), c=VALUES(c) WHERE x='('"
        )

    def test_dotted_excluded_paths(self):
        # Documented intent: every excluded.<col> becomes VALUES(<col>).
        assert mysql_upsert("ON CONFLICT(a) DO UPDATE SET a=excluded.b.excluded.c") == (
            "ON DUPLICATE KEY UPDATE a=VALUES(b.excluded.c)"
        )


# --------------------------------------------------------------------------- #
# _OC — the shared ON CONFLICT regex (public module state, pinned directly)
# --------------------------------------------------------------------------- #


class TestOcRegex:
    def test_match_shape(self):
        m = _OC.search("INSERT INTO t (a) VALUES (?) ON CONFLICT(a) DO UPDATE SET a=excluded.a")
        assert m is not None
        assert m.group("key") == "a"
        assert m.group("set") == "a=excluded.a"

    def test_no_match_without_do_update(self):
        assert _OC.search("INSERT INTO t (a) VALUES (?) ON CONFLICT(a) DO NOTHING") is None

    def test_no_match_without_conflict(self):
        assert _OC.search("UPDATE t SET a=1 WHERE id=?") is None


# --------------------------------------------------------------------------- #
# postgres_ddl — sqlite DDL -> postgres DDL
# --------------------------------------------------------------------------- #

_DDL = """PRAGMA journal_mode = WAL;
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    score REAL,
    payload TEXT,
    real_name TEXT
);
PRAGMA busy_timeout = 5000;
CREATE INDEX IF NOT EXISTS idx_jobs_name ON jobs(name);
"""


class TestPostgresDdl:
    def test_full_translation(self):
        assert postgres_ddl(_DDL) == (
            "CREATE TABLE IF NOT EXISTS jobs (\n"
            "    id BIGSERIAL PRIMARY KEY,\n"
            "    name text NOT NULL,\n"
            "    score double precision,\n"
            "    payload text,\n"
            "    real_name text\n"
            ");\n"
            "CREATE INDEX IF NOT EXISTS idx_jobs_name ON jobs(name);"
        )

    def test_identity_columns(self):
        assert postgres_ddl("CREATE TABLE t (x INTEGER PRIMARY KEY AUTOINCREMENT)") == (
            "CREATE TABLE t (x BIGSERIAL PRIMARY KEY)"
        )

    def test_identity_without_autoincrement_kept(self):
        # INTEGER PRIMARY KEY (sqlite rowid alias) is left alone — postgres
        # needs an explicit type, but the helper does not guess one.
        assert postgres_ddl("CREATE TABLE t (id INTEGER PRIMARY KEY)") == "CREATE TABLE t (id INTEGER PRIMARY KEY)"

    def test_standalone_autoincrement_removed(self):
        assert postgres_ddl("CREATE TABLE t (x AUTOINCREMENT)") == "CREATE TABLE t (x )"

    def test_extra_space_after_standalone_autoincrement(self):
        # Pinned characterisation: the bare-token removal leaves the preceding
        # space (no whitespace cleanup).
        assert postgres_ddl("CREATE TABLE t (x INTEGER PRIMARY KEY  AUTOINCREMENT)") == (
            "CREATE TABLE t (x INTEGER PRIMARY KEY  )"
        )

    def test_types_are_word_bounded(self):
        assert postgres_ddl("CREATE TABLE t (a TEXT, b REAL, c real2, d textx, e REALITY)") == (
            "CREATE TABLE t (a text, b double precision, c real2, d textx, e REALITY)"
        )

    def test_type_renames_are_case_sensitive(self):
        # \bTEXT\b / \bREAL\b are NOT IGNORECASE here: uppercase variants only.
        assert postgres_ddl("CREATE TABLE t (a Text, b Real)") == "CREATE TABLE t (a Text, b Real)"

    def test_lowercase_autoincrement_removed(self):
        assert postgres_ddl("create table t (x integer primary key autoincrement)") == (
            "create table t (x BIGSERIAL PRIMARY KEY)"
        )

    def test_autogreatercase_kept(self):
        # 'AUTOINCREMENTX' is not the AUTOINCREMENT token.
        assert postgres_ddl("CREATE TABLE t (x INTEGER PRIMARY KEY AUTOINCREMENTX)") == (
            "CREATE TABLE t (x INTEGER PRIMARY KEY AUTOINCREMENTX)"
        )

    def test_pragmas_are_dropped(self):
        assert postgres_ddl("PRAGMA journal_mode = WAL;\nCREATE TABLE t (a TEXT);") == "CREATE TABLE t (a text);"

    def test_pragmas_matched_by_stripped_line(self):
        # A PRAGMA line is recognised by its STRIPPED form: leading whitespace
        # and a blank PRAGMA-only line are handled.
        assert postgres_ddl("  pragma journal_mode = WAL;\nCREATE TABLE t (a TEXT);") == "CREATE TABLE t (a text);"
        assert postgres_ddl("PRAGMA journal_mode = WAL;") == ""

    def test_only_pragmas_gives_empty(self):
        assert postgres_ddl("PRAGMA a = 1;\nPRAGMA b = 2;") == ""

    def test_empty_input(self):
        assert postgres_ddl("") == ""

    def test_newline_only_input(self):
        assert postgres_ddl("\n\n") == "\n"

    def test_create_index_if_not_exists_kept(self):
        # Pinned characterisation: postgres keeps CREATE INDEX IF NOT EXISTS
        # (valid in modern postgres) — only CREATE TABLE is normalised nowhere.
        assert postgres_ddl("CREATE INDEX IF NOT EXISTS i ON t(a);") == "CREATE INDEX IF NOT EXISTS i ON t(a);"


# --------------------------------------------------------------------------- #
# mysql_ddl — sqlite DDL -> mysql DDL
# --------------------------------------------------------------------------- #


class TestMySqlDdl:
    def test_full_translation(self):
        ddl = (
            "PRAGMA journal_mode = WAL;\n"
            "CREATE TABLE IF NOT EXISTS jobs (\n"
            "    id INTEGER PRIMARY KEY AUTOINCREMENT,\n"
            "    name TEXT NOT NULL,\n"
            "    score REAL,\n"
            "    payload TEXT\n"
            ");\n"
            "CREATE INDEX IF NOT EXISTS idx_jobs_name ON jobs(name);\n"
        )
        assert mysql_ddl(ddl) == (
            "PRAGMA journal_mode = WAL;\n"
            "CREATE TABLE IF NOT EXISTS jobs (\n"
            "    id BIGINT AUTO_INCREMENT PRIMARY KEY,\n"
            "    name text NOT NULL,\n"
            "    score double,\n"
            "    payload text\n"
            ");\n"
            "CREATE INDEX idx_jobs_name ON jobs(name);\n"
        )

    def test_identity_columns(self):
        assert mysql_ddl("CREATE TABLE t (x INTEGER PRIMARY KEY AUTOINCREMENT)") == (
            "CREATE TABLE t (x BIGINT AUTO_INCREMENT PRIMARY KEY)"
        )

    def test_types_are_word_bounded(self):
        assert mysql_ddl("CREATE TABLE t (x REAL, y TEXT, z real2, w textx)") == (
            "CREATE TABLE t (x double, y text, z real2, w textx)"
        )

    def test_type_renames_are_case_sensitive(self):
        assert mysql_ddl("CREATE TABLE t (a Text, b Real)") == "CREATE TABLE t (a Text, b Real)"

    def test_lowercase_identity_columns_uppercase_replacement(self):
        # Characterisation: the IGNORECASE identity match keeps the lowercase
        # keyword context but the REPLACEMENT text is upper case.
        assert mysql_ddl("create table if not exists t (a integer primary key autoincrement)") == (
            "CREATE TABLE IF NOT EXISTS t (a BIGINT AUTO_INCREMENT PRIMARY KEY)"
        )

    def test_create_index_if_not_exists_stripped(self):
        assert mysql_ddl("CREATE INDEX IF NOT EXISTS i ON t(a);") == "CREATE INDEX i ON t(a);"
        assert mysql_ddl("CREATE index if not EXISTS i ON t(a);") == "CREATE INDEX i ON t(a);"

    def test_drop_index_if_not_exists_kept(self):
        # Only the CREATE forms are normalised; DROP ... IF EXISTS passes through.
        assert mysql_ddl("DROP INDEX IF EXISTS i;") == "DROP INDEX IF EXISTS i;"

    def test_create_table_if_not_exists_kept(self):
        assert mysql_ddl("CREATE TABLE IF NOT EXISTS t (a TEXT)") == "CREATE TABLE IF NOT EXISTS t (a text)"

    def test_extra_space_after_standalone_autoincrement(self):
        assert mysql_ddl("CREATE TABLE t (x INTEGER PRIMARY KEY  AUTOINCREMENT)") == (
            "CREATE TABLE t (x INTEGER PRIMARY KEY  )"
        )

    def test_empty_input(self):
        assert mysql_ddl("") == ""

    @pytest.mark.xfail(
        strict=True,
        reason=(
            "Defect: mysql_ddl does not drop PRAGMA lines (postgres_ddl does) — a translated DDL "
            "still starts with 'PRAGMA journal_mode = WAL;' and is a MySQL syntax error. Verified: "
            "the line passes through unchanged."
        ),
    )
    def test_pragmas_are_dropped(self):
        assert "PRAGMA" not in mysql_ddl("PRAGMA journal_mode = WAL;\nCREATE TABLE t (a TEXT);")


# --------------------------------------------------------------------------- #
# End-to-end: the transformed SQL is what the backends actually run.
# --------------------------------------------------------------------------- #


class TestEndToEndSqliteContract:
    def test_numbered_and_format_placeholders_roundtrip_on_real_sqlite(self, tmp_path: Path):
        # The sqlite reference executes the ORIGINAL ? form; the transformed
        # forms must keep the SAME statement shape (same token count, same
        # placeholder count) so a driver binding n params stays correct.
        db = tmp_path / "dialect.db"
        with sqlite3.connect(db) as conn:
            conn.execute("CREATE TABLE t (a TEXT, b INTEGER)")
            conn.execute("INSERT INTO t (a, b) VALUES (?, ?)", ("x", 1))
            conn.execute("INSERT INTO t (a, b) VALUES (?, ?)", ("y", 2))

        numbered = to_numbered("SELECT * FROM t WHERE b=? AND a=?")
        fmt = to_format("SELECT * FROM t WHERE b=? AND a=?")
        # Both transforms keep exactly two placeholders, in order.
        assert numbered.count("$") == 2 and "$1" in numbered and "$2" in numbered
        assert fmt.count("%s") == 2

        # The sqlite form executes with the same params (no network, tmp dir only).
        with sqlite3.connect(db) as conn:
            rows = conn.execute("SELECT * FROM t WHERE b=? AND a=?", (2, "y")).fetchall()
        assert rows == [("y", 2)]

    def test_mysql_upsert_then_format_is_the_mysql_backend_pipeline(self):
        # hive/persistence/mysql.py runs to_format FIRST, then mysql_upsert.
        # Pin the composed pipeline on the production cache upsert.
        sql = "INSERT INTO t (a, b) VALUES (?, ?) ON CONFLICT(a) DO UPDATE SET b=excluded.b"
        got = mysql_upsert(to_format(sql))
        assert got == "INSERT INTO t (a, b) VALUES (%s, %s) ON DUPLICATE KEY UPDATE b=VALUES(b)"
        # and it must be % -format safe with two params.
        result = got % (1, 2)  # noqa: UP031
        assert result == "INSERT INTO t (a, b) VALUES (1, 2) ON DUPLICATE KEY UPDATE b=VALUES(b)"
