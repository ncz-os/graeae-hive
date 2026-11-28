"""Oracle Hive Mind repository.

The live Oracle SQL translation shim remains behavior-compatible with the
pre-refactor bus. This module owns Oracle backend selection; the FastAPI layer
uses the repository factory instead of branching on HIVE_BACKEND.
"""

from __future__ import annotations

import datetime as _dt
import inspect
import json as _json
import os
import re
import uuid as _uuid
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from decimal import Decimal as _Decimal
from typing import Any
from urllib.parse import unquote, urlparse

from hive.cp.gpu_slots import api_pin_exclusion_sql as _api_pin_exclusion_sql

from . import spend
from .route_manifest import REPORT_COLUMNS, STATE_COLUMNS
from .sqlite import REQUEUE_RECEIPT_COLUMNS, SqliteHiveRepository

_ORACLE_JOB_ADDITIONS = {
    "REQUIRED_AUTONOMY": "required_autonomy VARCHAR2(32)",
    # Fault 2026-10-17: both were in _ORACLE_REQUIRED_JOB_COLUMNS but were NOT
    # in this additive map, so a legacy HIVE_JOBS never got them -> verification
    # warned / inserts and reads of the submitter's prefs silently failed.
    "PREFERRED_PROVIDERS": "preferred_providers CLOB CHECK (preferred_providers IS JSON)",
    "PREFERRED_MODELS": "preferred_models CLOB CHECK (preferred_models IS JSON)",
    "REQUIRED_RESOURCES": "required_resources CLOB CHECK (required_resources IS JSON)",
    "CLAIMED_HOST_CAPS": "claimed_host_caps CLOB CHECK (claimed_host_caps IS JSON)",
    "PROJECT": "project VARCHAR2(120)",
    "TAGS": "tags CLOB CHECK (tags IS JSON)",
    "DEPENDS_ON": "depends_on CLOB CHECK (depends_on IS JSON)",
    "RETRY_COUNT": "retry_count NUMBER(5) DEFAULT 0 NOT NULL",
    "MAX_RETRIES": "max_retries NUMBER(5) DEFAULT 2 NOT NULL",
    "RETRY_BACKOFF_UNTIL": "retry_backoff_until NUMBER",
    "LAST_UPDATE_AT": "last_update_at NUMBER",
    "ELIGIBLE_HOSTS": "eligible_hosts CLOB CHECK (eligible_hosts IS JSON)",
    "CLAIM_LEASE_EXPIRES_AT": "claim_lease_expires_at NUMBER",
    "DECLINE_COUNT": "decline_count NUMBER(5) DEFAULT 0 NOT NULL",
    "DEDUP_HASH": "dedup_hash VARCHAR2(64)",
    # base_branch (2026-10-21): optional upstream branch head_branch forks off;
    # worker clones base_branch when head_branch doesn't exist upstream. The
    # migration loop above is "ADD only if missing" (ADD COLUMN is itself
    # idempotent-safe via the missing-column gate in _job_columns), so this
    # addition is safe on BOTH a fresh HIVE_JOBS install and a legacy live
    # HIVE_JOBS table pre-dating the column.
    "BASE_BRANCH": "base_branch VARCHAR2(255)",
    # branch_created_from (2026-10-25): submit-time branch admission records
    # the base_branch the worker will create head_branch from when the head
    # ref is absent on origin. Additive-only, same idempotent gate.
    "BRANCH_CREATED_FROM": "branch_created_from VARCHAR2(255)",
    # control-plane placer (rank 12): nullable, additive, same idempotent gate.
    "REQUIREMENTS": "requirements CLOB CHECK (requirements IS JSON)",
    "FAILED_HOSTS": "failed_hosts CLOB CHECK (failed_hosts IS JSON)",
    "PLACEMENT_REASON": "placement_reason VARCHAR2(512)",
    # submitter-declared complexity tier and routing lane (2026-11-27):
    # nullable, additive, same idempotent "ADD only if missing" gate.
    "COMPLEXITY_TIER": "complexity_tier VARCHAR2(32)",
    "LANE": "lane VARCHAR2(32)",
}
_ORACLE_REQUIRED_JOB_COLUMNS = {
    "ID",
    "SUBMITTER_URN",
    "PARENT_JOB_ID",
    "KIND",
    "DESCRIPTION",
    "PRIORITY",
    "DEADLINE",
    "REQUIRED_CAPABILITIES",
    "ELIGIBLE_KINDS",
    "ELIGIBLE_HOSTS",
    "PROJECT",
    "STATUS",
    "CLAIMED_BY",
    "CLAIMED_AT",
    "STARTED_AT",
    "ENDED_AT",
    "RESULT",
    "REQUIRED_AUTONOMY",
    "MAX_COST_TIER",
    "PREFERRED_PROVIDERS",
    "PREFERRED_MODELS",
    "CLAIMED_RUNTIME",
    "CLAIMED_MODEL",
    "CLAIMED_PROVIDER",
    "CLAIMED_COST_TIER",
    "TOKENS_IN",
    "TOKENS_OUT",
    "ESTIMATED_COST_USD",
    "MNEMOS_REFS",
    "RESULT_MNEMOS_ID",
    "REQUIRED_RESOURCES",
    "CLAIMED_HOST_CAPS",
    "TAGS",
    "DEPENDS_ON",
    "RETRY_COUNT",
    "MAX_RETRIES",
    "RETRY_BACKOFF_UNTIL",
    "LAST_UPDATE_AT",
    "CLAIM_LEASE_EXPIRES_AT",
    "DECLINE_COUNT",
    "DEDUP_HASH",
}
_ORACLE_JOB_STATUSES = (
    "queued",
    "offered",
    "claimed",
    "running",
    "done",
    "failed",
    "failed_completion",
    "cancelled",
    "dead-letter",
    "needs-review",
)


async def _await_if_needed(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


async def _raw_execute(raw: Any, sql: str, params: tuple[Any, ...] = ()) -> list[Any]:
    cursor = raw.cursor()
    try:
        if params:
            await _await_if_needed(cursor.execute(sql, params))
        else:
            await _await_if_needed(cursor.execute(sql))
        fetchall = getattr(cursor, "fetchall", None)
        if fetchall is None or getattr(cursor, "description", None) is None:
            return []
        return list(await _await_if_needed(fetchall()))
    finally:
        await _await_if_needed(cursor.close())


def _parse_oracle_url(url: str) -> tuple[str, str, str]:
    parsed = urlparse(url)
    if parsed.scheme != "oracle":
        return "", "", url
    user = unquote(parsed.username or "")
    password = unquote(parsed.password or "")
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 1521
    service = (parsed.path or "/ORCLPDB1").lstrip("/")
    return user, password, f"{host}:{port}/{service}"


_TABLE_MAP = {
    "agents": "hive_agents",
    "jobs": "hive_jobs",
    "messages": "hive_messages",
    "events": "hive_events",
    "hive_cache": "hive_cache",
    "scheduled_jobs": "hive_scheduled_jobs",
    "worker_kind_stats": "hive_worker_kind_stats",
    "job_audit_log": "hive_job_audit_log",
    "job_result_history": "hive_job_result_history",
    "job_codex_authorizations": "hive_job_codex_authorizations",
}


def _replace_qmarks(sql: str) -> str:
    out: list[str] = []
    bind_index = 1
    in_single = False
    in_double = False
    i = 0
    while i < len(sql):
        ch = sql[i]
        if ch == "'" and not in_double:
            out.append(ch)
            if in_single and i + 1 < len(sql) and sql[i + 1] == "'":
                out.append(sql[i + 1])
                i += 2
                continue
            in_single = not in_single
        elif ch == '"' and not in_single:
            out.append(ch)
            in_double = not in_double
        elif ch == "?" and not in_single and not in_double:
            out.append(f":{bind_index}")
            bind_index += 1
        else:
            out.append(ch)
        i += 1
    return "".join(out)


def _rewrite_tables(sql: str) -> str:
    names = "|".join(sorted(map(re.escape, _TABLE_MAP), key=len, reverse=True))

    def repl(match: re.Match) -> str:
        return f"{match.group(1)} {_TABLE_MAP[match.group(2).lower()]}"

    sql = re.sub(
        rf"\b(FROM|INTO|UPDATE|DELETE\s+FROM|JOIN)\s+({names})\b",
        repl,
        sql,
        flags=re.IGNORECASE,
    )
    sql = re.sub(
        rf"\b(ALTER\s+TABLE|CREATE\s+TABLE(?:\s+IF\s+NOT\s+EXISTS)?|DROP\s+TABLE)\s+({names})\b",
        repl,
        sql,
        flags=re.IGNORECASE,
    )
    sql = re.sub(rf"\b(ON)\s+({names})\b", repl, sql, flags=re.IGNORECASE)
    return sql


def _rewrite_limit(sql: str) -> str:
    return re.sub(
        r"\s+LIMIT\s+(:\d+|\d+)\s*$",
        r" FETCH FIRST \1 ROWS ONLY",
        sql,
        flags=re.IGNORECASE,
    )


def _rewrite_sqlite_time_funcs(sql: str) -> str:
    sql = re.sub(
        r"datetime\((\w+),'unixepoch'\)",
        r"TO_CHAR(TIMESTAMP '1970-01-01 00:00:00' + NUMTODSINTERVAL(\1, 'SECOND'), 'YYYY-MM-DD HH24:MI:SS')",
        sql,
        flags=re.IGNORECASE,
    )
    sql = re.sub(
        r"DATE\((\w+), 'unixepoch'\)",
        r"TRUNC(TIMESTAMP '1970-01-01 00:00:00' + NUMTODSINTERVAL(\1, 'SECOND'))",
        sql,
        flags=re.IGNORECASE,
    )
    return sql


def _translate_upsert(sql: str) -> str | None:
    normalized = " ".join(sql.split())
    cache_pattern = (
        r"INSERT INTO hive_cache \(cache_key, result_json, source_job_id, result_mnemos_id, "
        r"hit_count, cost_saved_usd, model, provider, cached_at, last_hit_at\) VALUES "
        r"\(:1, :2, :3, :4, 0, 0, :5, :6, :7, NULL\) ON CONFLICT\(cache_key\) DO UPDATE SET"
    )
    if re.search(cache_pattern, normalized, flags=re.IGNORECASE):
        return (
            "MERGE INTO hive_cache t "
            "USING (SELECT :1 cache_key, :2 result_json, :3 source_job_id, :4 result_mnemos_id, "
            ":5 model, :6 provider, :7 cached_at FROM dual) s "
            "ON (t.cache_key = s.cache_key) "
            "WHEN MATCHED THEN UPDATE SET t.result_json=s.result_json, t.source_job_id=s.source_job_id, "
            "t.result_mnemos_id=s.result_mnemos_id, t.cached_at=s.cached_at, t.model=s.model, t.provider=s.provider "
            "WHEN NOT MATCHED THEN INSERT "
            "(cache_key, result_json, source_job_id, result_mnemos_id, hit_count, cost_saved_usd, model, provider, cached_at, last_hit_at) "
            "VALUES (s.cache_key, s.result_json, s.source_job_id, s.result_mnemos_id, 0, 0, s.model, s.provider, s.cached_at, NULL)"
        )
    stats_match = re.search(
        r"INSERT INTO hive_worker_kind_stats \(urn, kind, (success_count|fail_count|cancelled_count), "
        r"total_tokens_in, total_tokens_out, total_cost_usd, total_duration_sec, last_run\) "
        r"VALUES \(:1, :2, 1, :3, :4, :5, :6, :7\) ON CONFLICT\(urn, kind\) DO UPDATE SET",
        normalized,
        flags=re.IGNORECASE,
    )
    if stats_match:
        col = stats_match.group(1)
        return (
            "MERGE INTO hive_worker_kind_stats t "
            "USING (SELECT :1 urn, :2 kind, :3 ins_tokens_in, :4 ins_tokens_out, :5 ins_cost, "
            ":6 ins_duration, :7 ins_last_run, :8 upd_tokens_in, :9 upd_tokens_out, "
            ":10 upd_cost, :11 upd_duration, :12 upd_last_run FROM dual) s "
            "ON (t.urn = s.urn AND t.kind = s.kind) "
            f"WHEN MATCHED THEN UPDATE SET t.{col}=t.{col}+1, "
            "t.total_tokens_in=t.total_tokens_in+s.upd_tokens_in, t.total_tokens_out=t.total_tokens_out+s.upd_tokens_out, "
            "t.total_cost_usd=t.total_cost_usd+s.upd_cost, t.total_duration_sec=t.total_duration_sec+s.upd_duration, "
            "t.last_run=s.upd_last_run "
            "WHEN NOT MATCHED THEN INSERT "
            f"(urn, kind, {col}, total_tokens_in, total_tokens_out, total_cost_usd, total_duration_sec, last_run) "
            f"VALUES (s.urn, s.kind, 1, s.ins_tokens_in, s.ins_tokens_out, s.ins_cost, s.ins_duration, s.ins_last_run)"
        )
    return None


#: ``JSON_QUERY(a, 'p')``/``JSON_VALUE(a, 'p')`` -> same call with
#: ``RETURNING VARCHAR2(32767 CHAR)``.
#:
#: The common projection dialect COALESCEs JSON_QUERY (object text) with
#: JSON_VALUE (scalar) for the two summary object fields. Oracle types those
#: JSON/CLOB vs CHAR and raises ORA-00932 on the COALESCE (the 2026-11-09
#: 09:20Z regression). Explicit VARCHAR2 RETURNING makes both arms one type.
#: The CHAR semantics and width matter too: VARCHAR2(4000) (CHAR or BYTE)
#: is capped at 4000 BYTES in a STANDARD MAX_STRING_SIZE PDB, so a
#: 4000-character multibyte scalar overflows and reads NULL while the Python
#: ``summary_of`` path (char-count limit 4000) reads the value. The wide
#: RETURNING defers the limit to ``projected_summary``, which applies the
#: exact summary_of rule (len > 4000 chars -> NULL) -- parity by construction. A call that already carries a RETURNING clause is left alone (the
#: regex requires the closing paren right after the path literal).
_JSON_FUNC_RE = re.compile(r"((?:JSON_QUERY|JSON_VALUE)\s*\(\s*[^,()]+\s*,\s*'[^']*')\s*\)", re.IGNORECASE)


def _rewrite_json_returning(sql: str) -> str:
    return _JSON_FUNC_RE.sub(r"\1 RETURNING VARCHAR2(32767 CHAR))", sql)


def _translate_sql(sql: str, params: Any = None) -> tuple[str | None, Any]:
    stripped = sql.strip()
    upper = stripped.upper()
    if not stripped:
        return None, params
    if upper.startswith("PRAGMA"):
        return None, params
    if upper in {"BEGIN", "BEGIN IMMEDIATE"}:
        return None, params
    if upper.startswith(("CREATE ", "ALTER TABLE ", "DROP TABLE ")):
        return None, params
    if "SQLITE_MASTER" in upper:
        return (
            "SELECT 'CREATE TABLE agents (status TEXT CHECK(status IN (''online'',''idle'',''stale'',''offline'',''error'')))' FROM dual",
            (),
        )

    sql = _rewrite_tables(stripped)
    sql = _rewrite_json_returning(sql)
    sql = _replace_qmarks(sql)
    sql = _rewrite_sqlite_time_funcs(sql)
    upsert_sql = _translate_upsert(sql)
    if upsert_sql:
        return upsert_sql, tuple(params or ())
    sql = _rewrite_limit(sql)
    return sql, tuple(params or ())


def _plain_json(value):
    """True only for driver JSON that survives the existing dumps/loads unchanged.

    Unusual driver objects and wide integers keep the old codec path (the
    optional fast decoder can round integers beyond its native range).
    """
    if type(value) is dict:
        return all(type(k) is str and _plain_json(v) for k, v in value.items())
    if type(value) is list:
        return all(_plain_json(v) for v in value)
    if type(value) is int:
        return -(2**63) <= value < 2**64
    return value is None or type(value) in (str, bool, float)


class BackendCursor:
    def __init__(self, cursor=None, rows: list | None = None, rowcount: int = -1):
        self._cursor = cursor
        self._rows = rows
        self._index = 0
        self._preserve_json = False
        self.rowcount = rowcount if cursor is None else getattr(cursor, "rowcount", rowcount)
        self.lastrowid = getattr(cursor, "lastrowid", None) if cursor is not None else None

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.close()

    def __aiter__(self):
        return self

    async def __anext__(self):
        row = await self.fetchone()
        if row is None:
            raise StopAsyncIteration
        return row

    def preserve_json(self):
        """Opt in only when the consumer accepts decoded dict/list columns."""
        self._preserve_json = True

    @staticmethod
    async def _normalize_row(row, preserve_json=False):
        if row is None:
            return None

        def default(value):
            if isinstance(value, _Decimal):
                return float(value) if value != value.to_integral_value() else int(value)
            if isinstance(value, (bytes, bytearray)):
                if len(value) == 16:
                    return str(_uuid.UUID(bytes=bytes(value)))
                return value.decode("utf-8", errors="replace")
            if isinstance(value, _dt.datetime):
                return value.isoformat()
            raise TypeError(f"unhandled type {type(value).__name__}")

        out = []
        for value in row:
            if isinstance(value, (dict, list)):
                if preserve_json and _plain_json(value):
                    out.append(value)
                else:
                    out.append(_json.dumps(value, separators=(",", ":"), default=default))
            elif hasattr(value, "read") and callable(value.read):
                result = value.read()
                if hasattr(result, "__await__"):
                    result = await result
                out.append(result)
            elif isinstance(value, _Decimal):
                out.append(int(value) if value == value.to_integral_value() else float(value))
            elif isinstance(value, _dt.datetime):
                if value.tzinfo is None:
                    value = value.replace(tzinfo=_dt.UTC)
                out.append(value.timestamp())
            elif isinstance(value, (bytes, bytearray)) and len(value) == 16:
                out.append(str(_uuid.UUID(bytes=bytes(value))))
            else:
                out.append(value)
        return tuple(out)

    async def fetchone(self):
        if self._rows is not None:
            if self._index >= len(self._rows):
                return None
            row = self._rows[self._index]
            self._index += 1
            return await self._normalize_row(row, self._preserve_json)
        return await self._normalize_row(await self._cursor.fetchone(), self._preserve_json)

    async def fetchall(self):
        if self._rows is not None:
            rows = self._rows[self._index :]
            self._index = len(self._rows)
            return [await self._normalize_row(row, self._preserve_json) for row in rows]
        return [await self._normalize_row(row, self._preserve_json) for row in await self._cursor.fetchall()]

    async def close(self):
        if self._cursor is not None:
            close = getattr(self._cursor, "close", None)
            if close:
                result = close()
                if hasattr(result, "__await__"):
                    await result


class _OracleExecuteResult:
    def __init__(self, conn: OracleConnection, sql: str, params: Any = None):
        self._conn = conn
        self._sql = sql
        self._params = params
        self._cursor = None

    def __await__(self):
        return self._run().__await__()

    async def _run(self):
        self._cursor = await self._conn._execute(self._sql, self._params)
        return self._cursor

    async def __aenter__(self):
        return await self._run()

    async def __aexit__(self, exc_type, exc, tb):
        if self._cursor is not None:
            await self._cursor.close()


class OracleConnection:
    def __init__(self, conn):
        self._conn = conn

    def execute(self, sql: str, params: Any = None):
        return _OracleExecuteResult(self, sql, params)

    async def _execute(self, sql: str, params: Any = None):
        match = re.match(r"^\s*PRAGMA\s+table_info\((\w+)\)", sql, flags=re.IGNORECASE)
        if match:
            mapped = _TABLE_MAP.get(match.group(1).lower(), match.group(1))
            cur = self._conn.cursor()
            await cur.execute(
                "SELECT column_name FROM user_tab_columns WHERE table_name = :1 ORDER BY column_id",
                (mapped.upper(),),
            )
            rows = [(i, row[0].lower(), None, None, None, None) for i, row in enumerate(await cur.fetchall())]
            await BackendCursor(cur).close()
            return BackendCursor(rows=rows)
        translated, translated_params = _translate_sql(sql, params)
        if translated is None:
            return BackendCursor(rows=[])
        cur = self._conn.cursor()
        await cur.execute(translated, translated_params)
        return BackendCursor(cur)

    async def executemany(self, sql: str, seq_of_params):
        translated, _ = _translate_sql(sql, ())
        if translated is None:
            return BackendCursor(rows=[])
        cur = self._conn.cursor()
        await cur.executemany(_rewrite_limit(translated), [tuple(p) for p in seq_of_params])
        return BackendCursor(cur)

    async def executescript(self, script: str):
        return BackendCursor(rows=[])

    def cursor(self):
        return BackendCursor(self._conn.cursor())

    async def commit(self):
        result = self._conn.commit()
        if hasattr(result, "__await__"):
            await result

    async def rollback(self):
        result = self._conn.rollback()
        if hasattr(result, "__await__"):
            await result

    async def close(self):
        result = self._conn.close()
        if hasattr(result, "__await__"):
            await result


class OracleHiveRepository(SqliteHiveRepository):
    _event_rowid_lookup = "SELECT id FROM events WHERE ROWID = CHARTOROWID(?)"

    async def cp_blocker_observe(self, tx, job_id, rule, now):
        # Like merge_queue_load, this receives the local CP store transaction,
        # never an Oracle bus connection. Keep the CP ledger identical on both backends.
        return await super().cp_blocker_observe(tx, job_id, rule, now)

    async def cp_blocker_retry(self, tx, job_id, rule, *, now, retry_at, expected_attempts):
        return await super().cp_blocker_retry(
            tx, job_id, rule, now=now, retry_at=retry_at, expected_attempts=expected_attempts)

    #: The atomic form is a serialised count on the pool lock row (created at init;
    #: the table name predates the role-slot registry and needs a migration window).
    supports_atomic_pool_cap = True
    #: Native ``JSON_VALUE`` returns scalars as TEXT (VARCHAR2), so the summary
    #: projection's repack restores the numeric fields from number-as-text.
    projection_scalars_are_text = True
    """Oracle backend using the repository-owned SQL compatibility adapter."""

    #: Oracle row-lock for the auto-retry read.
    # Keyset claim pages and locked exclusion recovery are inherited from
    # SQLite: portable comparisons/UPDATE locks, with LIMIT translated below.
    _retry_lock_clause = " FOR UPDATE"
    #: ``IS :n`` is ORA-00908, and HIVE_JOBS.RESULT comes from the canonical
    #: MNEMOS schema (not in this repo; every JSON column added here is
    #: ``CLOB CHECK (... IS JSON)``) -- a CLOB/JSON value cannot be an ``=``
    #: operand (ORA-00932). So the payload guard is a locked read + Python
    #: compare, which holds whatever the column's LOB/JSON/VARCHAR2 type.
    _result_cas_sql = None

    connection_class: Any = OracleConnection

    review_intents_supported = False

    def __init__(self, dsn: str) -> None:
        super().__init__(":memory:")
        self.dsn = dsn
        self._pool = None

    async def init(self, schema: str | None = None) -> None:
        try:
            import oracledb
        except Exception as exc:
            raise RuntimeError(f"HIVE_BACKEND=oracle requires python-oracledb importable: {exc}") from exc
        user, password, dsn = _parse_oracle_url(self.dsn)
        raw = await oracledb.connect_async(user=user, password=password, dsn=dsn)
        try:
            await self._apply_migrations(raw)
            try:
                await self._verify_schema(raw)
            except Exception as ve:  # noqa: BLE001
                # Verification is diagnostic. A capability gap — e.g. the live
                # STATUS is VARCHAR2(16) and the >=17 widening is forbidden by an
                # index (ORA-30556) — must NOT down the bus; the queue starts with
                # the column it has and a real schema problem surfaces at query
                # time. (The inline block this replaced was non-fatal by design.)
                print(f"oracle schema verification warning (non-fatal): {ve}", flush=True)
            await _await_if_needed(raw.commit())
        except Exception:
            await _await_if_needed(raw.rollback())
            raise
        finally:
            await _await_if_needed(raw.close())

    @staticmethod
    async def _job_columns(raw: Any) -> dict[str, tuple[str, int | None]]:
        rows = await _raw_execute(
            raw,
            "SELECT column_name, data_type, data_length FROM user_tab_columns WHERE table_name = 'HIVE_JOBS'",
        )
        return {
            str(name).strip().upper(): (
                str(data_type).strip().upper(),
                int(length) if length is not None else None,
            )
            for name, data_type, length in rows
        }

    @staticmethod
    async def _indexes(raw: Any) -> set[str]:
        rows = await _raw_execute(
            raw,
            "SELECT index_name FROM user_indexes WHERE table_name = 'HIVE_JOBS'",
        )
        return {str(row[0]).strip().upper() for row in rows}

    async def _apply_migrations(self, raw: Any) -> None:
        if not await _raw_execute(raw, "SELECT table_name FROM user_tables WHERE table_name='HOST_DRAINS'"):
            await _raw_execute(raw, "CREATE TABLE host_drains (host VARCHAR2(63) PRIMARY KEY, deadline NUMBER NOT NULL)")
        await self._ensure_capacity_tables(raw)
        await self._ensure_qwen_pool_lock(raw)
        await self._ensure_plan_lane(raw)
        await self._ensure_provider_slots(raw)
        await self._ensure_route_manifest(raw)
        await self._ensure_result_history_table(raw)
        await self._ensure_requeue_receipts(raw)
        await self._ensure_codex_authorizations_table(raw)
        for name in spend.TABLES:
            if not await _raw_execute(raw, "SELECT table_name FROM user_tables WHERE table_name = :1", (name.upper(),)):
                try:
                    await _raw_execute(raw, spend.table_ddl(name, "oracle"))
                except Exception as exc:
                    if "ORA-00955" not in str(exc):
                        raise
        for name, target in spend.INDEXES.items():
            if not await _raw_execute(raw, "SELECT index_name FROM user_indexes WHERE index_name = :1", (name.upper(),)):
                try:
                    await _raw_execute(raw, f"CREATE INDEX {name} ON {target}")
                except Exception as exc:
                    if "ORA-00955" not in str(exc):
                        raise
        columns = await self._job_columns(raw)
        if not columns:
            raise RuntimeError(
                "Oracle schema migration failed: HIVE_JOBS is missing; apply the canonical MNEMOS Oracle schema first"
            )
        for name, definition in _ORACLE_JOB_ADDITIONS.items():
            if name not in columns:
                await _raw_execute(raw, f"ALTER TABLE HIVE_JOBS ADD ({definition})")
        columns = await self._job_columns(raw)
        status_type, status_length = columns.get("STATUS", ("", 0))
        if status_type not in {"VARCHAR2", "VARCHAR"} or (status_length or 0) < 32:
            # Best-effort widening. ORA-30556: an INDEXED column cannot be
            # MODIFYed, and the live HIVE_JOBS.STATUS carries IDX_HIVE_JOBS_STATUS
            # — so a failed widening is skipped, never fatal. The statuses the bus
            # actually writes fit the existing width.
            try:
                await _raw_execute(raw, "ALTER TABLE HIVE_JOBS MODIFY (status VARCHAR2(32))")
            except Exception as we:  # noqa: BLE001
                print(f"oracle status widening skipped (non-fatal): {we}", flush=True)

        checks = await _raw_execute(
            raw,
            "SELECT constraint_name, search_condition_vc FROM user_constraints "
            "WHERE table_name = 'HIVE_JOBS' AND constraint_type = 'C'",
        )
        status_checks = [
            (str(name).strip().upper(), str(condition or ""))
            for name, condition in checks
            if re.search(r"\bSTATUS\b\s+IN\s*\(", str(condition or ""), flags=re.IGNORECASE)
        ]
        if not any(
            all(value.upper() in condition.upper() for value in _ORACLE_JOB_STATUSES)
            for _name, condition in status_checks
        ):
            for name, _condition in status_checks:
                await _raw_execute(raw, f"ALTER TABLE HIVE_JOBS DROP CONSTRAINT {name}")
            values = ",".join(f"'{value}'" for value in _ORACLE_JOB_STATUSES)
            await _raw_execute(
                raw,
                f"ALTER TABLE HIVE_JOBS ADD CONSTRAINT CK_HIVE_JOBS_STATUS_RUNTIME CHECK (status IN ({values}))",
            )

        indexes = await self._indexes(raw)
        if "IDX_HIVE_JOBS_CLAIM_LEASE" not in indexes:
            await _raw_execute(
                raw,
                "CREATE INDEX IDX_HIVE_JOBS_CLAIM_LEASE ON HIVE_JOBS(CLAIM_LEASE_EXPIRES_AT)",
            )
        if not ({"JOBS_ACTIVE_DEDUP_UQ", "HIVE_JOBS_ACTIVE_DEDUP_UQ"} & indexes):
            await _raw_execute(raw, "LOCK TABLE HIVE_JOBS IN EXCLUSIVE MODE")
            active = await _raw_execute(
                raw,
                "SELECT id, dedup_hash FROM HIVE_JOBS WHERE dedup_hash IS NOT NULL "
                "AND status IN ('queued','offered','claimed','running') "
                "ORDER BY dedup_hash, started_at, id",
            )
            seen_hashes: set[str] = set()
            migration_result = _json.dumps(
                {
                    "reason": "oracle_migration:duplicate_active_dedup_hash",
                }
            )
            for job_id, dedup_hash in active:
                if dedup_hash not in seen_hashes:
                    seen_hashes.add(dedup_hash)
                    continue
                # Only nulling dedup_hash satisfied the unique index while
                # leaving the duplicate ACTIVE, so a worker still claimed and
                # ran it -- the exact double-execution the index exists to
                # prevent. Db2 dead-letters these (db2.py); match that.
                await _raw_execute(
                    raw,
                    "UPDATE HIVE_JOBS SET status='dead-letter', dedup_hash=NULL, "
                    "ended_at=SYSTIMESTAMP, last_update_at=SYSTIMESTAMP, "
                    "result=COALESCE(result, :1) WHERE id=:2 "
                    "AND status IN ('queued','offered','claimed','running')",
                    (migration_result, job_id),
                )
            await _raw_execute(
                raw,
                "CREATE UNIQUE INDEX JOBS_ACTIVE_DEDUP_UQ ON HIVE_JOBS "
                "(CASE WHEN status IN ('queued','offered','claimed','running') THEN dedup_hash END)",
            )

    async def _ensure_capacity_tables(self, raw: Any) -> None:
        """Create the Phase 5 capacity ledger tables if absent (additive DDL)."""
        existing = {
            str(r[0]).upper()
            for r in await _raw_execute(
                raw,
                "SELECT table_name FROM user_tables WHERE table_name IN ('CAPACITY_LEDGER','CAPACITY_USAGE')",
            )
        }
        if "CAPACITY_LEDGER" not in existing:
            await _raw_execute(
                raw,
                "CREATE TABLE capacity_ledger (service VARCHAR2(64) PRIMARY KEY, in_flight NUMBER DEFAULT 0, "
                "tokens_used NUMBER DEFAULT 0, spent_usd NUMBER DEFAULT 0, limited_until NUMBER DEFAULT 0, "
                "window_start NUMBER DEFAULT 0, updated_at NUMBER DEFAULT 0)",
            )
        if "CAPACITY_USAGE" not in existing:
            await _raw_execute(
                raw,
                "CREATE TABLE capacity_usage (dedup_key VARCHAR2(200) PRIMARY KEY, service VARCHAR2(64), "
                "tokens NUMBER DEFAULT 0, cost_usd NUMBER DEFAULT 0, ts NUMBER)",
            )

    async def _ensure_plan_lane(self, raw):
        rows = await _raw_execute(raw, "SELECT table_name FROM user_tables WHERE table_name='PLAN_LANE_LEASE'")
        if not rows:
            await _raw_execute(raw, "CREATE TABLE plan_lane_lease (id NUMBER PRIMARY KEY, state_json CLOB)")
        await _raw_execute(
            raw,
            "MERGE INTO plan_lane_lease t USING (SELECT 1 id FROM dual) s ON (t.id=s.id) "
            "WHEN NOT MATCHED THEN INSERT (id, state_json) VALUES (s.id, NULL)",
        )

    async def _ensure_route_manifest(self, raw):
        for table, columns in (
            ("route_manifest_state", STATE_COLUMNS.replace("BIGINT", "NUMBER(19)")),
            ("route_manifest_reports", REPORT_COLUMNS.replace(" REAL", " NUMBER")),
        ):
            rows = await _raw_execute(raw, "SELECT table_name FROM user_tables WHERE table_name=:1", (table.upper(),))
            if not rows:
                await _raw_execute(raw, f"CREATE TABLE {table} ({columns.replace('VARCHAR(', 'VARCHAR2(')})")
        await _raw_execute(
            raw,
            "MERGE INTO route_manifest_state t USING (SELECT 1 id FROM dual) s ON (t.id=s.id) "
            "WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)",
        )

    async def _ensure_provider_slots(self, raw):
        from hive.persistence.sqlite import PROVIDER_SLOT_ACTIVITY_COLUMNS, PROVIDER_SLOT_LEASE_COLUMNS

        lease_columns = PROVIDER_SLOT_LEASE_COLUMNS.replace("VARCHAR(", "VARCHAR2(").replace(" REAL", " NUMBER")
        for table, columns in (
            ("provider_slot_leases", lease_columns),
            ("provider_slot_mutex", "id NUMBER PRIMARY KEY"),
            ("provider_slot_activity", PROVIDER_SLOT_ACTIVITY_COLUMNS.replace("VARCHAR(", "VARCHAR2(").replace(" REAL", " NUMBER")),
        ):
            rows = await _raw_execute(raw, "SELECT table_name FROM user_tables WHERE table_name=:1", (table.upper(),))
            if not rows:
                await _raw_execute(raw, f"CREATE TABLE {table} ({columns})")
        for table, ddl in (
            ("provider_slot_learning", "provider VARCHAR2(64) PRIMARY KEY, learned_cap NUMBER NOT NULL, clean_streak NUMBER DEFAULT 0 NOT NULL, cooling_until NUMBER DEFAULT 0 NOT NULL"),
            ("provider_slot_reports", "job_id VARCHAR2(64) PRIMARY KEY, provider VARCHAR2(64) NOT NULL, outcome VARCHAR2(16) NOT NULL, reported_at NUMBER NOT NULL"),
        ):
            if not await _raw_execute(raw, "SELECT table_name FROM user_tables WHERE table_name=:1", (table.upper(),)):
                await _raw_execute(raw, f"CREATE TABLE {table} ({ddl})")
        for name, target in (
            ("idx_provider_slot_expiry", "provider_slot_leases(released_at, expires_at)"),
            ("idx_slot_activity", "provider_slot_activity(provider, observed_at)"),
        ):
            indexes = await _raw_execute(
                raw, f"SELECT index_name FROM user_indexes WHERE index_name='{name.upper()}'"
            )
            if not indexes:
                await _raw_execute(raw, f"CREATE INDEX {name} ON {target}")
        await _raw_execute(
            raw,
            "MERGE INTO provider_slot_mutex t USING (SELECT 1 id FROM dual) s ON (t.id=s.id) "
            "WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)",
        )

    async def lock_provider_slots(self, tx):
        async with tx.execute("SELECT id FROM provider_slot_mutex WHERE id=1 FOR UPDATE") as cur:
            if await cur.fetchone() is None:
                raise RuntimeError("missing provider slot mutex")

    async def plan_lane_lock(self, tx):
        async with tx.execute("SELECT id FROM plan_lane_lease WHERE id=1 FOR UPDATE") as cur:
            if await cur.fetchone() is None:
                raise RuntimeError("missing plan lane mutex")

    async def _ensure_qwen_pool_lock(self, raw: Any) -> None:
        """Create the singleton row every pooled claim serialises on (additive DDL)."""
        existing = {
            str(r[0]).upper()
            for r in await _raw_execute(raw, "SELECT table_name FROM user_tables WHERE table_name = 'QWEN_POOL_LOCK'")
        }
        if "QWEN_POOL_LOCK" not in existing:
            await _raw_execute(raw, "CREATE TABLE qwen_pool_lock (id NUMBER PRIMARY KEY, note VARCHAR2(64))")
        await _raw_execute(
            raw,
            "MERGE INTO qwen_pool_lock t USING (SELECT 1 id FROM dual) s ON (t.id = s.id) "
            "WHEN NOT MATCHED THEN INSERT (id, note) VALUES (1, 'serialises pool claims')",
        )

    async def lock_gpu_pool(self, tx: Any) -> None:
        """Use the existing transaction-scoped pool mutex."""
        async with tx.execute("SELECT id FROM qwen_pool_lock WHERE id = 1 FOR UPDATE") as cur:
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
        """Oracle atomic pool cap: lock the singleton row, then count, then claim.

        Oracle is read-committed, so a bare ``count < cap`` predicate lets two
        sessions pass before either commits. ``SELECT ... FOR UPDATE`` on the one
        ``qwen_pool_lock`` row (schema name predates the role-slot registry; it is
        a pure mutex and renaming it needs a migration window) makes every pooled
        claim take that row's write lock; the second session blocks until the
        first commits and then re-counts against the committed rows. The lock is
        released with this transaction. The pool's model set is registry data.
        """
        if pool_cap is not None:
            models = [str(m or "").strip().lower() for m in (pool_models or ()) if str(m or "").strip()]
            if not models:
                models = [str(model or "").strip().lower()]
            placeholders = ",".join("?" for _ in models)
            await self.lock_gpu_pool(tx)
            async with tx.execute(
                "SELECT COUNT(*) FROM jobs WHERE status IN ('offered','claimed','running') "
                f"AND id != ? AND lower(claimed_model) IN ({placeholders}){_api_pin_exclusion_sql(pool_models=models)} "
                "AND (claim_lease_expires_at IS NULL OR claim_lease_expires_at > ?)",
                (job_id, *models, now),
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

    async def _ensure_requeue_receipts(self, raw: Any) -> None:
        if not await _raw_execute(raw, "SELECT table_name FROM user_tables WHERE table_name='JOB_REQUEUE_RECEIPTS'"):
            try:
                columns = REQUEUE_RECEIPT_COLUMNS.replace("VARCHAR(", "VARCHAR2(")
                await _raw_execute(raw, f"CREATE TABLE job_requeue_receipts ({columns})")
            except Exception as exc:
                if "ORA-00955" not in str(exc):
                    raise

    async def _ensure_result_history_table(self, raw: Any) -> None:
        """Create the FB51 result archive if absent (additive DDL).

        Same idiom as the capacity tables: the shared SQL mentions
        ``job_result_history`` and the adapter rewrites it to
        ``hive_job_result_history``, so this table must exist under that name.
        """
        existing = {
            str(r[0]).upper()
            for r in await _raw_execute(
                raw,
                "SELECT table_name FROM user_tables WHERE table_name = 'HIVE_JOB_RESULT_HISTORY'",
            )
        }
        if "HIVE_JOB_RESULT_HISTORY" not in existing:
            await _raw_execute(
                raw,
                "CREATE TABLE hive_job_result_history ("
                "id VARCHAR2(64) PRIMARY KEY, job_id VARCHAR2(64) NOT NULL, attempt NUMBER NOT NULL, "
                "prior_status VARCHAR2(32), archived_at NUMBER NOT NULL, actor_urn VARCHAR2(512), "
                "reason VARCHAR2(2000), action VARCHAR2(32), payload CLOB NOT NULL)",
            )

    async def _ensure_codex_authorizations_table(self, raw: Any) -> None:
        """Create and converge the single-valued authorization table."""
        existing = {
            str(r[0]).upper()
            for r in await _raw_execute(
                raw,
                "SELECT table_name FROM user_tables WHERE table_name = 'HIVE_JOB_CODEX_AUTHORIZATIONS'",
            )
        }
        if "HIVE_JOB_CODEX_AUTHORIZATIONS" not in existing:
            await _raw_execute(
                raw,
                "CREATE TABLE hive_job_codex_authorizations ("
                "job_id VARCHAR2(64) NOT NULL, model VARCHAR2(128) NOT NULL, "
                "actor_urn VARCHAR2(512) NOT NULL, created_at NUMBER NOT NULL, "
                "CONSTRAINT pk_hive_job_codex_auth PRIMARY KEY (job_id))",
            )
            return

        # Older releases keyed rows by (job_id, model). Keep the newest row
        # before switching that live constraint to one authorization per job.
        await _raw_execute(
            raw,
            "DELETE FROM hive_job_codex_authorizations WHERE ROWID NOT IN "
            "(SELECT rid FROM (SELECT ROWID rid, ROW_NUMBER() OVER "
            "(PARTITION BY job_id ORDER BY created_at DESC, model DESC, ROWID DESC) rn "
            "FROM hive_job_codex_authorizations) WHERE rn=1)",
        )
        constraints = await _raw_execute(
            raw,
            "SELECT c.constraint_name, cc.column_name FROM user_constraints c "
            "JOIN user_cons_columns cc ON cc.constraint_name=c.constraint_name "
            "WHERE c.table_name='HIVE_JOB_CODEX_AUTHORIZATIONS' AND c.constraint_type='P' "
            "ORDER BY cc.position",
        )
        pk_columns = [str(row[1]).upper() for row in constraints]
        if pk_columns != ["JOB_ID"]:
            if constraints:
                constraint_name = str(constraints[0][0])
                if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_$#]{0,127}", constraint_name):
                    raise RuntimeError("Oracle authorization primary key has an invalid constraint name")
                await _raw_execute(
                    raw,
                    f'ALTER TABLE hive_job_codex_authorizations DROP CONSTRAINT "{constraint_name}"',
                )
            await _raw_execute(
                raw,
                "ALTER TABLE hive_job_codex_authorizations ADD CONSTRAINT "
                "pk_hive_job_codex_auth PRIMARY KEY (job_id)",
            )

    async def _verify_schema(self, raw: Any) -> None:
        columns = await self._job_columns(raw)
        missing = _ORACLE_REQUIRED_JOB_COLUMNS - set(columns)
        if missing:
            raise RuntimeError(f"Oracle schema verification failed: HIVE_JOBS missing {sorted(missing)}")
        status_type, status_length = columns["STATUS"]
        if status_type not in {"VARCHAR2", "VARCHAR"} or (status_length or 0) < 17:
            raise RuntimeError(
                f"Oracle schema verification failed: HIVE_JOBS.STATUS is {status_type}({status_length}), expected VARCHAR2(>=17)"
            )
        dedup_type, dedup_length = columns["DEDUP_HASH"]
        if dedup_type not in {"VARCHAR2", "VARCHAR"} or (dedup_length or 0) < 64:
            raise RuntimeError(
                f"Oracle schema verification failed: HIVE_JOBS.DEDUP_HASH is {dedup_type}({dedup_length}), expected VARCHAR2(>=64)"
            )
        if columns["CLAIM_LEASE_EXPIRES_AT"][0] != "NUMBER":
            raise RuntimeError("Oracle schema verification failed: HIVE_JOBS.CLAIM_LEASE_EXPIRES_AT must be NUMBER")
        if columns["ELIGIBLE_HOSTS"][0] not in {"CLOB", "JSON"}:
            raise RuntimeError("Oracle schema verification failed: HIVE_JOBS.ELIGIBLE_HOSTS must be CLOB or JSON")
        indexes = await self._indexes(raw)
        if "IDX_HIVE_JOBS_CLAIM_LEASE" not in indexes:
            raise RuntimeError("Oracle schema verification failed: claim lease index is missing")
        if not ({"JOBS_ACTIVE_DEDUP_UQ", "HIVE_JOBS_ACTIVE_DEDUP_UQ"} & indexes):
            raise RuntimeError("Oracle schema verification failed: active dedup index is missing")

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None
        await super().close()

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[Any]:
        try:
            import oracledb
        except Exception as exc:
            raise RuntimeError(f"HIVE_BACKEND=oracle requires python-oracledb importable: {exc}") from exc
        user, password, dsn = _parse_oracle_url(self.dsn)
        pooled = os.environ.get("HIVE_ORACLE_POOL", "1") != "0"
        if pooled:
            if self._pool is None:
                # create_pool_async constructs synchronously: no await between
                # checking and assigning, so concurrent tasks share one pool.
                self._pool = oracledb.create_pool_async(
                    user=user,
                    password=password,
                    dsn=dsn,
                    min=1,
                    max=int(os.environ.get("HIVE_ORACLE_POOL_MAX", "16")),
                    increment=1,
                    getmode=oracledb.POOL_GETMODE_TIMEDWAIT,
                    wait_timeout=5000,
                )
            raw = await self._pool.acquire()
        else:
            raw = await oracledb.connect_async(user=user, password=password, dsn=dsn)
        try:
            connection = self.connection_class(raw)
            connection._repo = self
            yield connection
        finally:
            try:
                if pooled:
                    # Never leak an unfinished transaction to the next borrower.
                    await _await_if_needed(raw.rollback())
            finally:
                await _await_if_needed(raw.close())
