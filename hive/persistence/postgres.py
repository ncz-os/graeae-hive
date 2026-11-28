"""PostgreSQL repository — the ABC over asyncpg.

Dialect differences vs the sqlite reference are handled in ``dialect.py``
(numbered placeholders, BIGSERIAL identity, no PRAGMAs); postgres speaks the
sqlite ``ON CONFLICT`` upsert natively, so no upsert rewrite is needed.

Driver is imported lazily so the package imports without asyncpg installed.
"""

from __future__ import annotations

import asyncio
import itertools
import os
import re
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from typing import Any

from hive.cp.gpu_slots import api_pin_exclusion_sql as _api_pin_exclusion_sql

from . import spend
from .dialect import postgres_ddl, to_numbered
from .sqlite import (
    ACTIVE_DEDUP_INDEX,
    ACTIVE_LEASE_PREDICATE,
    CONTROL_PLANE_DDL,
    EVENT_INSERT_SQL,
    LIVE_COLUMNS,
    LIVE_INDEXES,
    MERGE_LANES_DDL,
    REVIEW_INTENT_DDL,
    USAGE_LEDGER_DDL,
    SqliteHiveRepository,
)
from .sqlite import DDL as _SQLITE_DDL


def split_sql_script(script: str) -> list[str]:
    """Split a DDL script into statements: ``--`` comments dropped, ``;`` split only outside quotes.

    The sqlite DDL carries trailing ``-- ...`` comments that themselves contain ``;``, and a comment-only chunk is
    an empty query that asyncpg cannot execute, so a plain ``split(";")`` is not enough for postgres.
    """
    out: list[str] = []
    buf: list[str] = []
    i, n = 0, len(script)
    quote: str | None = None
    while i < n:
        ch = script[i]
        if quote:
            buf.append(ch)
            if ch == quote:
                if i + 1 < n and script[i + 1] == quote:  # doubled quote = escaped
                    buf.append(script[i + 1])
                    i += 1
                else:
                    quote = None
        elif ch in ("'", '"'):
            quote = ch
            buf.append(ch)
        elif script.startswith("--", i):
            j = script.find("\n", i)
            i = n if j < 0 else j
            continue
        elif ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                out.append(stmt)
            buf = []
        else:
            buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        out.append(tail)
    return out


#: The scalar functions the shared (sqlite reference) SQL calls that postgres lacks: the Oracle-style JSON_VALUE /
#: JSON_QUERY (sqlite registers them as UDFs), two-argument ROUND over double precision, and sqlite's
#: ``datetime(epoch, 'unixepoch')`` / ``date(epoch, 'unixepoch')``. Created idempotently by ``init``. JSON errors yield NULL, as Oracle's default
#: NULL ON ERROR and the sqlite UDFs do.
#:
#: The two JSON functions are ``hive_json_value`` / ``hive_json_query`` (2026-11-12): Postgres 17 made
#: ``JSON_VALUE`` / ``JSON_QUERY`` SQL/JSON syntax, so ``CREATE FUNCTION json_value(`` is a syntax error there
#: (SQLSTATE 42601, the bus never started) and an unquoted call parses as the native construct, which raises on a
#: malformed document instead of answering NULL. :func:`rename_json_functions` rewrites the shared SQL's calls on
#: every statement this connection sends, so one schema runs on 16 and 17. The pre-17 names are no longer created;
#: on a database that has them they are left for a bus process still running the old code (a rolling restart)
#: and dropped by ``migrations/2026-11-12-pg17-json-functions.sql`` once every process runs this code.
PG_JSON_FUNCTIONS = {"json_value": "hive_json_value", "json_query": "hive_json_query"}

PG_COMPAT_FUNCTIONS: tuple[str, ...] = (
    """CREATE OR REPLACE FUNCTION hive_json_value(doc text, path text) RETURNS text
    LANGUAGE plpgsql IMMUTABLE AS $f$
    BEGIN
      RETURN jsonb_path_query_first(doc::jsonb, path::jsonpath) #>> '{}';
    EXCEPTION WHEN others THEN
      RETURN NULL;
    END $f$""",
    """CREATE OR REPLACE FUNCTION hive_json_query(doc text, path text) RETURNS text
    LANGUAGE plpgsql IMMUTABLE AS $f$
    BEGIN
      RETURN jsonb_path_query_first(doc::jsonb, path::jsonpath)::text;
    EXCEPTION WHEN others THEN
      RETURN NULL;
    END $f$""",
    """CREATE OR REPLACE FUNCTION round(v double precision, digits integer) RETURNS double precision
    LANGUAGE sql IMMUTABLE AS $f$ SELECT round(v::numeric, digits)::double precision $f$""",
    """CREATE OR REPLACE FUNCTION datetime(v double precision, modifier text) RETURNS text
    LANGUAGE sql IMMUTABLE AS $f$
      SELECT CASE WHEN v IS NULL THEN NULL
                  ELSE to_char(to_timestamp(v) AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') END
    $f$""",
    # sqlite's ``DATE(epoch, 'unixepoch')`` (the per-day cost stats bucket; audit 2026-11-11, M5)
    """CREATE OR REPLACE FUNCTION date(v double precision, modifier text) RETURNS text
    LANGUAGE sql IMMUTABLE AS $f$
      SELECT CASE WHEN v IS NULL THEN NULL
                  ELSE to_char(to_timestamp(v) AT TIME ZONE 'UTC', 'YYYY-MM-DD') END
    $f$""",
)

_NULL_CHECK = re.compile(r"\$(\d+)(\s+IS\s+(?:NOT\s+)?NULL)", re.IGNORECASE)

#: a quoted SQL token (a string literal or a quoted identifier, doubled quotes escaped): never rewritten
_QUOTED = re.compile(r"('(?:[^']|'')*'|\"(?:[^\"]|\"\")*\")")
#: an unquoted call of one of the renamed functions: not part of a longer identifier, followed by ``(``
_JSON_CALL = re.compile(r"(?<![\w$])(json_value|json_query)(\s*\()", re.IGNORECASE)


def rename_json_functions(sql: str) -> str:
    """The shared SQL's ``JSON_VALUE(`` / ``JSON_QUERY(`` calls as ``hive_json_value(`` / ``hive_json_query(``.

    Only unquoted calls change: a string literal, a quoted identifier, a longer name that contains the word and a
    bare column called ``json_value`` are left as they are (see :data:`PG_JSON_FUNCTIONS`).
    """
    if "json_" not in sql.lower():
        return sql
    parts = _QUOTED.split(sql)
    for i in range(0, len(parts), 2):  # even indexes are outside quotes
        parts[i] = _JSON_CALL.sub(lambda m: PG_JSON_FUNCTIONS[m.group(1).lower()] + m.group(2), parts[i])
    return "".join(parts)


def _pg_type_for(value: Any) -> str:
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "bigint"
    if isinstance(value, float):
        return "double precision"
    return "text"


def type_null_checks(sql: str, params: Any) -> str:
    """``$n IS [NOT] NULL`` -> ``$n::<type> IS [NOT] NULL``.

    A bind that appears only in a NULL test has no type postgres can infer (IndeterminateDatatypeError); the shared
    SQL uses that shape for null-safe compare-and-set. The cast type comes from the bound Python value (None casts
    to text, which is correct for a NULL of any type).
    """
    values = list(params or ())

    def repl(m: re.Match) -> str:
        idx = int(m.group(1)) - 1
        value = values[idx] if 0 <= idx < len(values) else None
        return f"${m.group(1)}::{_pg_type_for(value)}{m.group(2)}"

    return _NULL_CHECK.sub(repl, sql)


class _PgCursor:
    """Mimics the aiosqlite cursor surface the ABC uses (fetchone/fetchall/iterate)."""

    def __init__(self, rows: list[Any] | None = None, rowcount: int = 0):
        self._rows = rows or []
        self._i = 0
        self.rowcount = rowcount

    async def __aenter__(self) -> _PgCursor:
        return self

    async def __aexit__(self, *_exc) -> None:
        return None

    def __aiter__(self) -> _PgCursor:
        return self

    async def __anext__(self) -> Any:
        if self._i >= len(self._rows):
            raise StopAsyncIteration
        row = self._rows[self._i]
        self._i += 1
        return row

    async def fetchone(self) -> Any:
        return self._rows[0] if self._rows else None

    async def fetchall(self) -> list[Any]:
        return list(self._rows)

    async def close(self) -> None:
        return None


class _PgConnection:
    def __init__(self, conn: Any):
        self._conn = conn
        self._transaction = None

    def execute(self, sql: str, params: Any = None):
        return _PgExecute(self, sql, params)

    async def _begin(self) -> None:
        if self._transaction is None:
            transaction = self._conn.transaction()
            await transaction.start()
            self._transaction = transaction

    async def _run(self, sql: str, params: Any = None) -> _PgCursor:
        await self._begin()
        translated = type_null_checks(to_numbered(rename_json_functions(sql)), params)
        upper = sql.lstrip().upper()
        if upper.startswith(("SELECT", "WITH", "PRAGMA")):
            rows = await self._conn.fetch(translated, *(params or ()))
            return _PgCursor(rows=[tuple(r) for r in rows], rowcount=len(rows))
        tag = await self._conn.execute(translated, *(params or ()))
        # asyncpg returns command tags (UPDATE 0, DELETE 2, INSERT 0 1).
        # A lost compare-and-set must remain zero; never retry failed writes.
        count = tag.rsplit(" ", 1)[-1]
        return _PgCursor(rowcount=int(count) if count.isdigit() else 0)

    async def executemany(self, sql: str, seq: list[tuple[Any, ...]]) -> _PgCursor:
        await self._begin()
        translated = type_null_checks(to_numbered(rename_json_functions(sql)), seq[0] if seq else ())
        await self._conn.executemany(translated, [tuple(p) for p in seq])
        return _PgCursor(rowcount=len(seq))

    async def executescript(self, script: str) -> _PgCursor:
        await self._begin()
        for stmt in split_sql_script(script):
            await self._conn.execute(rename_json_functions(stmt))
        return _PgCursor()

    async def commit(self) -> None:
        if self._transaction is not None:
            await self._transaction.commit()
            self._transaction = None

    async def rollback(self) -> None:
        if self._transaction is not None:
            await self._transaction.rollback()
            self._transaction = None

    async def close(self) -> None:
        return None


class _PgExecute:
    def __init__(self, conn: _PgConnection, sql: str, params: Any):
        self._conn, self._sql, self._params = conn, sql, params

    def __await__(self):
        return self._conn._run(self._sql, self._params).__await__()

    async def __aenter__(self) -> _PgCursor:
        return await self._conn._run(self._sql, self._params)

    async def __aexit__(self, *_exc) -> None:
        return None


#: Kill switch: ``HIVE_PG_POOL=0`` opens one connection per ``connection()`` (the pre-pool behaviour).
POOL_ENV = "HIVE_PG_POOL"
POOL_MAX_ENV = "HIVE_PG_POOL_MAX"
#: Advisory-lock key every pooled (GPU role-slot) claim serialises on; any constant shared by all bus processes.
POOL_CAP_LOCK_KEY = 0x48495645  # "HIVE"
PROVIDER_SLOT_LOCK_KEY = 0x48534C54  # "HSLT"
#: Savepoint names are per-process unique; nesting inside one transaction stays unambiguous.
_SAVEPOINT_SEQ = itertools.count(1)


def _pool_max(environ: Any = None) -> int:
    """``HIVE_PG_POOL_MAX`` as a positive int; an unset, non-numeric or < 1 value falls back to 20."""
    raw = (os.environ if environ is None else environ).get(POOL_MAX_ENV, "")
    try:
        value = int(str(raw).strip())
    except ValueError:
        return 20
    return value if value >= 1 else 20


class PostgresHiveRepository(SqliteHiveRepository):
    _event_returning_sql = f"WITH inserted AS ({EVENT_INSERT_SQL} RETURNING id) SELECT id FROM inserted"
    supports_atomic_pool_cap = True

    #: The auto-retry pre-read locks its row, as on Oracle/Db2: two concurrent retries cannot both read
    #: ``retry_count`` N and both spend it (audit 2026-11-11, M4).
    _retry_lock_clause = " FOR UPDATE"

    @asynccontextmanager
    async def savepoint(self, tx: Any) -> AsyncIterator[None]:
        """``SAVEPOINT`` around a best-effort block: a failing statement is rolled back to the savepoint
        instead of aborting the whole transaction (M3). The exception propagates."""
        name = f"hive_sp_{next(_SAVEPOINT_SEQ)}"
        await tx.execute(f"SAVEPOINT {name}")
        try:
            yield
        except Exception:
            await tx.execute(f"ROLLBACK TO SAVEPOINT {name}")
            raise
        await tx.execute(f"RELEASE SAVEPOINT {name}")

    list_jobs_sql_reason = True  # reason_prefix is expressed in SQL here too
    #: Native ``JSON_VALUE`` scalar reads arrive as text (the module contract in
    #: hive/persistence/sqlite.py -- every non-reference backend runs the SQL/JSON
    #: ``JSON_VALUE`` the shared SQL names), so the summary projection's repack
    #: restores the numeric fields. Safe by outcome even if a backend returns
    #: typed values: ``_to_num`` is a no-op on non-strings, so the flag only ever
    #: re-types text. Not yet validated against a live PG.
    projection_scalars_are_text = True
    #: Standard SQL null-safe equality (``IS $n`` does not parse on postgres).
    _result_cas_sql = "result IS NOT DISTINCT FROM ?"

    def __init__(self, dsn: str) -> None:
        super().__init__(":memory:")
        self.dsn = dsn
        # one pool per event loop: an asyncpg pool is bound to the loop that created it (the bus runs one loop;
        # the contract suite runs every scenario on a fresh loop)
        self._pool: Any = None
        self._pool_loop: Any = None
        self._pool_lock: asyncio.Lock | None = None
        self._pool_lock_loop: Any = None

    def _drop_pool(self) -> None:
        """Forget the current pool, terminating it first: ``terminate`` closes its connections without awaiting,
        so it is safe from a loop other than the one that created the pool (that loop may already be gone)."""
        pool, owner, self._pool, self._pool_loop = self._pool, self._pool_loop, None, None
        if pool is None or pool._closed:
            return
        if owner is not None and owner.is_closed():
            # the owning loop is gone (asyncio.run finished): its transports cannot be driven any more, so there
            # is nothing asyncpg can close; the sockets go with the dead loop's objects
            return
        pool.terminate()

    async def _get_pool(self) -> Any:
        import asyncpg

        loop = asyncio.get_running_loop()
        if self._pool is not None and self._pool_loop is loop and not self._pool._closed:
            return self._pool
        # an asyncio.Lock binds to the loop it is first used on: one per loop, like the pool
        if self._pool_lock is None or self._pool_lock_loop is not loop:
            self._pool_lock, self._pool_lock_loop = asyncio.Lock(), loop
        async with self._pool_lock:
            if self._pool is None or self._pool_loop is not loop or self._pool._closed:
                self._drop_pool()
                self._pool = await asyncpg.create_pool(self.dsn, min_size=1, max_size=_pool_max())
                self._pool_loop = loop
        return self._pool

    def _reason_prefix_sql(self, prefix: str) -> tuple[str, list[str]]:
        # postgres LIKE is case-SENSITIVE by default: wrap both sides in
        # LOWER so the prefix match stays case-insensitive (the contract the
        # sqlite reference provides for free). Same JSON_VALUE-per-field
        # shape as the reference; ESCAPE is standard SQL. The pattern
        # (escaped prefix + %) is bound, never interpolated.
        ors = " OR ".join(f"LOWER(JSON_VALUE(result,'$.{f}')) LIKE LOWER(?) ESCAPE '\\'" for f in self._REASON_FIELDS)
        pattern = f"{self._escape_like(prefix)}%"
        return f" AND ({ors})", [pattern] * len(self._REASON_FIELDS)

    async def init(self, schema: str | None = None) -> None:
        try:
            import asyncpg  # noqa: F401
        except Exception as exc:  # noqa: BLE001
            raise RuntimeError(f"HIVE_BACKEND=postgres requires asyncpg importable: {exc}") from exc
        async with self.connection() as db:
            # same shape the sqlite reference converges to: base + control plane + merge lanes, the additive
            # live columns, then the live indexes and the active-dedup partial index
            await db.executescript(
                postgres_ddl((schema or _SQLITE_DDL) + CONTROL_PLANE_DDL + MERGE_LANES_DDL + USAGE_LEDGER_DDL)
            )
            await db.executescript(spend.portable_ddl("postgres"))
            for table, _col, ddl_fragment in LIVE_COLUMNS:
                await db.executescript(postgres_ddl(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {ddl_fragment}"))
            await db.executescript(postgres_ddl("ALTER TABLE jobs ADD COLUMN IF NOT EXISTS dedup_hash TEXT"))
            await db.executescript(REVIEW_INTENT_DDL)
            await db.executescript("ALTER TABLE review_intent_failures ADD COLUMN IF NOT EXISTS observed_at DOUBLE PRECISION NOT NULL DEFAULT 0")
            for stmt in LIVE_INDEXES:
                await db.executescript(postgres_ddl(stmt))
            await db.executescript(postgres_ddl(ACTIVE_DEDUP_INDEX))
            for fn in PG_COMPAT_FUNCTIONS:
                await db._conn.execute(fn)  # dollar-quoted bodies: never through the statement splitter
            await db.commit()

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[Any]:
        try:
            import asyncpg
        except Exception as exc:  # noqa: BLE001
            raise RuntimeError(f"HIVE_BACKEND=postgres requires asyncpg importable: {exc}") from exc
        pooled = os.environ.get(POOL_ENV, "1") != "0"
        pool = await self._get_pool() if pooled else None
        conn = await pool.acquire() if pool is not None else await asyncpg.connect(self.dsn)
        db = _PgConnection(conn)
        db._repo = self
        try:
            yield db
        finally:
            try:
                await db.rollback()
            finally:
                if pool is not None:
                    await pool.release(conn)
                else:
                    await conn.close()

    async def close(self) -> None:
        if self._pool is not None and self._pool_loop is asyncio.get_running_loop() and not self._pool._closed:
            pool, self._pool, self._pool_loop = self._pool, None, None
            await pool.close()
        else:
            self._drop_pool()

    async def lock_provider_slots(self, tx: Any) -> None:
        async with tx.execute("SELECT pg_advisory_xact_lock(?)", (PROVIDER_SLOT_LOCK_KEY,)) as cur:
            await cur.fetchone()

    async def lock_gpu_pool(self, tx: Any) -> None:
        """Use the existing transaction-scoped pool mutex."""
        async with tx.execute("SELECT pg_advisory_xact_lock(?)", (POOL_CAP_LOCK_KEY,)) as cur:
            await cur.fetchone()

    async def claim_job(
        self,
        tx: Any,
        *,
        job_id: str,
        agent_urn: str,
        now: float,
        lease_expires_at: float,
        runtime: str,
        model: str,
        provider: str,
        cost_tier: str,
        pool_cap: int | None = None,
        pool_models: Sequence[str] | None = None,
    ) -> int:
        """Atomic GPU pool-slot cap, as on Oracle: serialise, count, then claim.

        Postgres is read-committed, so the sqlite reference's ``count < cap`` sub-select would let two sessions pass
        before either commits. A transaction-scoped advisory lock makes every pooled claim wait for the previous one
        to commit; the count then sees the committed rows. The lock is released with the transaction.
        """
        if pool_cap is not None:
            models = [str(m or "").strip().lower() for m in (pool_models or ()) if str(m or "").strip()]
            if not models:
                models = [str(model or "").strip().lower()]
            placeholders = ",".join("?" for _ in models)
            await self.lock_gpu_pool(tx)
            async with tx.execute(
                f"SELECT COUNT(*) FROM jobs WHERE {ACTIVE_LEASE_PREDICATE} "
                f"AND id != ? AND lower(claimed_model) IN ({placeholders}){_api_pin_exclusion_sql(pool_models=models)}",
                (now, job_id, *models),
            ) as cur:
                row = await cur.fetchone()
            if row and int(row[0]) >= int(pool_cap):
                return 0
        return await super().claim_job(
            tx,
            job_id=job_id,
            agent_urn=agent_urn,
            now=now,
            lease_expires_at=lease_expires_at,
            runtime=runtime,
            model=model,
            provider=provider,
            cost_tier=cost_tier,
            pool_cap=None,
        )
