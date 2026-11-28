"""Recompute job costs from 2026-11-18 16:00 UTC. Defaults to a read-only preview.

Run from the repository root:
    python3 -m scripts.recompute_job_costs --sqlite PATH [--apply]
    python3 -m scripts.recompute_job_costs --oracle [--apply]      # uses ORACLE_DSN
    python3 -m scripts.recompute_job_costs --postgres [--apply]    # uses POSTGRES_DSN

Updates jobs.estimated_cost_usd and result.cost_estimate together for the
new provider shapes (``custom.*`` / ``zoder.*``) that entered the queue after
the cutoff. Worker and provider usage ledgers are historical aggregates and
are outside this backfill.

With ``--apply`` the write runs inside one transaction: the old values of
every job being rewritten are copied into a ``jobs_cost_fix`` backup table
before the rows are updated, so an aborted transaction leaves both untouched
and a completed run keeps the previous state recoverable. The update is
idempotent -- a job whose stored cost and evidence already match the
recomputed values is left alone, so re-running the script is a no-op.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
from collections import Counter
from datetime import datetime
from pathlib import Path

from hive.core.job_pricing import decode_result, estimate_job_cost, has_usage
from hive.persistence.factory import get_hive_repository
from hive.persistence.sqlite import aiosqlite

CUTOFF = datetime.fromisoformat("2026-11-18T16:00:00+00:00").timestamp()

#: The jobs table this backfill rewrites; its backup lives in <table>_cost_fix.
TABLE = "jobs"
BACKUP_TABLE = TABLE + "_cost_fix"
#: Columns copied into the backup table: the primary key, the values being
#: replaced and the state they are compared against when deciding whether to
#: write.
BACKUP_COLUMNS = ("id", "estimated_cost_usd", "result")

#: The rows this script ever touches: the new provider shapes that entered the
#: queue since the cutoff. LOWER makes matching case-insensitive on every
#: supported dialect, regardless of SQLite's case_sensitive_like setting.
ROW_FILTER = "LOWER(claimed_provider) LIKE 'custom.%' OR LOWER(claimed_provider) LIKE 'zoder.%'"


async def recompute(tx, *, apply=False, oracle=False, postgres=False):
    # Lock the selected rows in Oracle/Postgres, or take SQLite's writer lock,
    # before reading result JSON that a worker could otherwise update
    # concurrently.
    if apply and not oracle and not postgres:
        await tx.execute("BEGIN IMMEDIATE")
    lock = " FOR UPDATE" if apply and (oracle or postgres) else ""
    async with tx.execute(
        "SELECT id, claimed_provider, claimed_model, tokens_in, tokens_out, result, estimated_cost_usd "
        "FROM jobs WHERE started_at >= ? AND (" + ROW_FILTER + ")" + lock,
        (CUTOFF,),
    ) as cursor:
        rows = await cursor.fetchall()

    touched = 0
    before = after = 0.0
    sources = Counter()
    for job_id, provider, model, tokens_in, tokens_out, raw_result, old_cost in rows:
        if not (provider or "").lower().startswith(("custom.", "zoder.")):
            continue
        result = decode_result(raw_result)
        if old_cost is None and tokens_in is None and tokens_out is None and not has_usage(result):
            continue
        estimate = estimate_job_cost(provider, model, tokens_in, tokens_out, result)
        before += old_cost or 0
        after += estimate.usd or 0
        sources[estimate.source] += 1
        if old_cost == estimate.usd and result.get("cost_estimate") == estimate.evidence():
            continue
        touched += 1
        if not apply:
            print(f"{job_id}: cost {old_cost!r} -> {estimate.usd!r}; "
                  f"evidence {result.get('cost_estimate')!r} -> {estimate.evidence()!r}")
        if apply:
            result["cost_estimate"] = estimate.evidence()
            async with tx.execute(
                "UPDATE jobs SET estimated_cost_usd = ?, result = ? WHERE id = ?",
                (estimate.usd, json.dumps(result), job_id),
            ):
                pass

    if apply:
        await tx.commit()
    mode = "Applied" if apply else "Dry run"
    print(f"{mode} | jobs touched {touched} | total before ${before:.6f} | total after ${after:.6f}")
    if sources:
        print("Pricing sources | " + ", ".join(f"{source}={count}" for source, count in sorted(sources.items())))


# ---------------------------------------------------------------------------
# Postgres (asyncpg) adapter
# ---------------------------------------------------------------------------


class _PgAdapterCursor:
    """Cursor interface the shared :func:`recompute` expects (aiosqlite-style)."""

    def __init__(self, rows: list[tuple], rowcount: int = 0):
        self._rows = list(rows)
        self.rowcount = rowcount

    async def __aenter__(self) -> "_PgAdapterCursor":
        return self

    async def __aexit__(self, *exc) -> None:
        return None

    async def fetchall(self) -> list[tuple]:
        return self._rows

    async def close(self) -> None:
        return None


class _PgAdapterConnection:
    """aiosqlite-shaped facade over one ``asyncpg`` connection.

    Translates sqlite-style placeholders to numbered Postgres parameters.
    Statements run
    inside one explicit transaction that is either committed by
    :func:`recompute` or rolled back when the ``connection()`` context exits.
    """

    def __init__(self, conn):
        self._conn = conn
        self._tx = None
        self._started = False

    async def _ensure_transaction(self) -> None:
        if self._tx is None:
            self._tx = self._conn.transaction()
            await self._tx.start()
            self._started = True

    @staticmethod
    def _translate(sql: str) -> str:
        # Preserve quoted SQL strings and identifiers, including escaped quotes.
        tokens = re.split(r'''('(?:''|[^'])*'|"(?:""|[^"])*")''', sql)
        number = 0
        for i in range(0, len(tokens), 2):
            def placeholder(_match):
                nonlocal number
                number += 1
                return f"${number}"
            tokens[i] = re.sub(r"\?", placeholder, tokens[i])
        return "".join(tokens)

    def execute(self, sql: str, params=None):
        return _PgAdapterStatement(self, self._translate(sql), params or ())

    async def commit(self) -> None:
        if self._tx is not None:
            await self._tx.commit()
            self._tx = None
            self._started = False

    async def rollback(self) -> None:
        if self._tx is not None:
            await self._tx.rollback()
            self._tx = None
            self._started = False

    async def close(self) -> None:
        if self._tx is not None:
            await self.rollback()


class _PgAdapterStatement:
    """Awaitable statement and async context manager over one translated query."""

    def __init__(self, adapter: _PgAdapterConnection, sql: str, params: tuple):
        self._adapter = adapter
        self._sql = sql
        self._params = params
        self._cursor = _PgAdapterCursor([])

    async def _run(self) -> _PgAdapterCursor:
        await self._adapter._ensure_transaction()
        if self._sql.lstrip().startswith(("SELECT", "WITH")):
            rows = [tuple(record) for record in await self._adapter._conn.fetch(self._sql, *self._params)]
            return _PgAdapterCursor(rows, rowcount=len(rows))
        tag = await self._adapter._conn.execute(self._sql, *self._params)
        count = tag.rsplit(" ", 1)[-1]
        return _PgAdapterCursor([], rowcount=int(count) if count.isdigit() else 0)

    def __await__(self):
        return self._run().__await__()

    async def __aenter__(self) -> _PgAdapterCursor:
        self._cursor = await self._run()
        return self._cursor

    async def __aexit__(self, *exc) -> None:
        return None


async def recompute_pg(conn, *, apply=False):
    """The Postgres write path inside one explicit transaction.

    ``conn`` is a live asyncpg connection (not the :class:`_PgAdapterConnection`
    facade), so this manages the transaction boundary itself: begin before any
    read, back up the old values into :data:`BACKUP_TABLE`, apply the updates
    and commit; any failure rolls the whole thing back.
    """
    async with conn.transaction():
        if apply:
            await _ensure_backup_table(conn)
        cutoff = CUTOFF
        rows = await conn.fetch(
            "SELECT id, claimed_provider, claimed_model, tokens_in, tokens_out, result, estimated_cost_usd "
            "FROM jobs WHERE started_at >= $1 AND ("
            "LOWER(claimed_provider) LIKE 'custom.%' OR "
            "LOWER(claimed_provider) LIKE 'zoder.%')"
            + (" FOR UPDATE" if apply else ""),
            cutoff,
        )
        touched = 0
        before = after = 0.0
        sources = Counter()
        for record in rows:
            job_id = record[0]
            provider = record[1]
            model = record[2]
            tokens_in = record[3]
            tokens_out = record[4]
            raw_result = record[5]
            old_cost = record[6]
            if not (provider or "").lower().startswith(("custom.", "zoder.")):
                continue
            result = decode_result(raw_result)
            if old_cost is None and tokens_in is None and tokens_out is None and not has_usage(result):
                continue
            estimate = estimate_job_cost(provider, model, tokens_in, tokens_out, result)
            before += old_cost or 0
            after += estimate.usd or 0
            sources[estimate.source] += 1
            if old_cost == estimate.usd and result.get("cost_estimate") == estimate.evidence():
                continue
            touched += 1
            if not apply:
                print(f"{job_id}: cost {old_cost!r} -> {estimate.usd!r}; "
                      f"evidence {result.get('cost_estimate')!r} -> {estimate.evidence()!r}")
            if apply:
                result["cost_estimate"] = estimate.evidence()
                new_result = json.dumps(result)
                # Back up the old values before writing them away.
                await conn.execute(
                    f"INSERT INTO {BACKUP_TABLE} ({', '.join(BACKUP_COLUMNS)}) "
                    f"VALUES ($1, $2, $3) ON CONFLICT (id) DO NOTHING",
                    job_id, old_cost, raw_result,
                )
                await conn.execute(
                    "UPDATE jobs SET estimated_cost_usd = $1, result = $2 WHERE id = $3",
                    estimate.usd, new_result, job_id,
                )
        mode = "Applied" if apply else "Dry run"
        print(f"{mode} | jobs touched {touched} | total before ${before:.6f} | total after ${after:.6f}")
        if sources:
            print("Pricing sources | " + ", ".join(
                f"{source}={count}" for source, count in sorted(sources.items())
            ))


async def _ensure_backup_table(conn) -> None:
    """Create the backup table if it does not exist yet (idempotent)."""
    await conn.execute(
        f"CREATE TABLE IF NOT EXISTS {BACKUP_TABLE} ("
        "id TEXT PRIMARY KEY, "
        "estimated_cost_usd DOUBLE PRECISION, "
        "result TEXT, "
        "backed_up_at TIMESTAMPTZ NOT NULL DEFAULT now()"
        ")"
    )


async def _run_pg(args) -> None:
    import asyncpg

    conn = await asyncpg.connect(args.dsn)
    try:
        await recompute_pg(conn, apply=args.apply)
    finally:
        await conn.close()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


async def _run(args):
    if args.oracle:
        repo = get_hive_repository("oracle", dsn=os.environ["ORACLE_DSN"])
        async with repo.connection() as tx:
            await recompute(tx, apply=args.apply, oracle=True)
    elif args.postgres:
        await _run_pg(args)
    else:
        mode = "rw" if args.apply else "ro"
        tx = await aiosqlite.connect(f"{args.sqlite.resolve().as_uri()}?mode={mode}", uri=True)
        try:
            await recompute(tx, apply=args.apply)
        finally:
            await tx.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    database = parser.add_mutually_exclusive_group(required=True)
    database.add_argument("--sqlite", type=Path, help="Path to an existing SQLite database")
    database.add_argument("--oracle", action="store_true", help="Use Oracle with an explicitly configured ORACLE_DSN")
    database.add_argument("--postgres", action="store_true",
                          help="Use Postgres with POSTGRES_DSN (or --dsn)")
    parser.add_argument("--dsn", default=None,
                        help="Postgres DSN (defaults to the POSTGRES_DSN environment variable)")
    parser.add_argument("--apply", action="store_true", help="Write and commit the recomputed values")
    args = parser.parse_args(argv)
    if args.oracle and not os.environ.get("ORACLE_DSN"):
        parser.error("--oracle requires ORACLE_DSN")
    if args.postgres:
        args.dsn = args.dsn or os.environ.get("POSTGRES_DSN")
        if not args.dsn:
            parser.error("--postgres requires POSTGRES_DSN or --dsn")
    asyncio.run(_run(args))


if __name__ == "__main__":
    main()
