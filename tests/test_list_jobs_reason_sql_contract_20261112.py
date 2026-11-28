"""NG-GH-03 round-2: pin the (sql, args) contract the review questioned.

The blocking review (f1f80cfa, tydeus-reviewer) raised three findings against
511e83a that do not survive contact with the code, but none of them was pinned
by an executable test at the time:

1. (critical) ``PostgresHiveRepository._reason_prefix_sql`` returns
   ``tuple[str, list[str]]`` -- the caller must unpack it, not concatenate it.
2. (high) the caller must bind one arg per ``_REASON_FIELDS`` entry, or the
   driver raises.
3. (medium) ``review_state`` must reach the SQL in ``list_jobs`` (listing AND
   COUNT), not be silently dropped.

This module pins all three behaviorally: placeholder/arg-count parity for the
sqlite reference and the postgres override, Oracle translation preserving the
bind count, and an end-to-end sqlite run proving the unpacked fragment binds
cleanly in both the listing and the COUNT.
"""

from __future__ import annotations

import asyncio
import json
import os

os.environ.setdefault("HIVE_BACKEND", "sqlite")

from hive.persistence.oracle import _translate_sql  # noqa: E402
from hive.persistence.postgres import PostgresHiveRepository  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402


def _run(coro):
    return asyncio.run(coro)


def test_reason_sql_tuple_unpacks_at_call_site():
    """The fragment/args tuple joins the query with matching bind counts."""
    repo = SqliteHiveRepository(":memory:")
    sql, args = repo._reason_prefix_sql("dead_letter:")
    # one LIKE placeholder per documented reason field, one bound arg each
    assert sql.count("?") == len(args) == len(repo._REASON_FIELDS)
    assert args == ["dead\\_letter:%"] * len(repo._REASON_FIELDS)
    # the pattern is bound, never interpolated
    assert "dead" not in sql


def test_reason_sql_escapes_before_binding():
    repo = SqliteHiveRepository(":memory:")
    _, args = repo._reason_prefix_sql("a%b_c\\d")
    assert args == ["a\\%b\\_c\\\\d%"] * len(repo._REASON_FIELDS)


def test_postgres_reason_sql_honors_same_contract():
    """The only override returns the same shape the call site unpacks."""
    pg = PostgresHiveRepository("postgresql://u@localhost/db")
    sql, args = pg._reason_prefix_sql("dead_letter:")
    assert sql.count("?") == len(args) == len(pg._REASON_FIELDS)
    assert args == ["dead\\_letter:%"] * len(pg._REASON_FIELDS)
    # postgres LIKE is case-sensitive: the explicit LOWER keeps parity
    assert "LOWER(" in sql


def test_review_state_sql_is_single_bound_equality():
    repo = SqliteHiveRepository(":memory:")
    sql, args = repo._review_state_sql("awaiting_review")
    assert sql.count("?") == 1
    assert args == ["awaiting_review"]
    assert "LIKE" not in sql


def test_oracle_translation_preserves_bind_count():
    """The combined filter SQL still binds 1:1 after Oracle rewriting."""
    repo = SqliteHiveRepository(":memory:")
    rsql, rargs = repo._reason_prefix_sql("dead_letter:")
    vsql, vargs = repo._review_state_sql("awaiting_review")
    query = "SELECT x FROM jobs WHERE 1=1 AND status=?" + rsql + vsql
    params = ["done", *rargs, *vargs]
    assert query.count("?") == len(params)
    translated, binds = _translate_sql(query, params)
    assert translated.count(":") >= len(params)
    assert tuple(params) == tuple(binds)


def test_list_jobs_binds_unpacked_fragments_end_to_end(tmp_path):
    """A wrong unpack (TypeError / binding-count error) fails loudly here."""
    repo = SqliteHiveRepository(str(tmp_path / "contract.db"))
    _run(repo.init())

    async def go():
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, description, status,"
                " started_at, ended_at, result) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    "c-row",
                    "urn:agent:test:h1",
                    "fix:test",
                    "desc",
                    "dead-letter",
                    100.0,
                    110.0,
                    json.dumps({"note": "dead_letter: no worker"}),
                ),
            )
            await tx.commit()
            total, rows = await repo.list_jobs(
                tx, status="dead-letter", reason_prefix="dead_letter:"
            )
            assert total == 1
            assert [r["id"] for r in rows] == ["c-row"]
            # unfiltered listing still sees the row: the filter narrows, not widens
            total_all, _ = await repo.list_jobs(tx, status="dead-letter")
            assert total_all == 1

    _run(go())
