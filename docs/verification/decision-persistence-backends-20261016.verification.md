# Verification: docs/decision-persistence-backends-20261016.md

Checked 2026-11-07 against this branch's HEAD
(`hv/bl-dv-docs-decision-persistence-backends-20261016-20261107`), which is cut
from `deploy/integrate-20261017`. Every concrete claim in the document (file
paths, module/function names, env variables, default values, table/index/column
names, status strings and their lengths, error codes, numbers) is listed below.
Status per claim: **VERIFIED** (matches source), **WRONG** (fixed in the
separate docs-fix commit), **UNVERIFIED** (a claim about the live deployment,
not checkable from the repo). Opinions and framing are out of scope and were
not touched. `doc:N` citations in the *claim* column point at the base
(`489094a6`) line numbers of the pre-fix document — the WRONG rows quote the
pre-fix wording, which is what was fixed — while the *correction* column
describes the post-fix text. The fix commit added 8 net lines, so post-fix
line numbers in the latter half of the doc run ~8 higher (e.g. "Non-fatal
convergence" is doc:39-41 pre-fix, doc:47-49 post-fix). Source citations
(`file:function`) point at the post-fix tree, which is what the branch carries.

Note on the canonical MNEMOS Oracle schema: the live `HIVE_JOBS`/`HIVE_AGENTS`
DDL is NOT in this repo (see the comment at
`hive/persistence/oracle.py` — "HIVE_JOBS.RESULT comes from the canonical
MNEMOS schema (not in this repo)"). Claims about the *live* Oracle schema can
therefore only be confirmed where this repo's code comments, migrations, or
error handling document them.

## Claim table

| # | Claim (doc line) | Where checked (file:function) | Status | Correction |
| --- | --- | --- | --- | --- |
| 1 | Bus reaches storage only through `hive.persistence.base.HiveMindRepository`, the ABC (`doc:7-8`) | hive/persistence/base.py:37 (`class HiveMindRepository(ABC)`); hive/bus/app.py (`hive_repo()`; no backend branch in lifespan, app.py:480-485) | VERIFIED | — |
| 2 | "EPIMONE tx-taking shape: every method takes the caller's `tx` first" (`doc:8`) | hive/persistence/base.py:3-12 (module docstring cites the MNEMOS/EPIMONE convention); every abstract method except `init`/`close`/`connection` takes `tx: Transaction` first (base.py:55-415) | VERIFIED | — |
| 3 | Backends: `sqlite.py` (reference), `oracle.py` and `db2.py` (`doc:9`) | hive/persistence/sqlite.py:345 (`SqliteHiveRepository`), oracle.py:469, db2.py:689 | VERIFIED | The pre-fix list was incomplete (`postgres.py`/`mysql.py` also subclass sqlite — postgres.py:122, mysql.py:106); the fix commit added them to the sentence |
| 4 | "sqlite repo, overriding dialect via `_retry_lock_clause`, `_translate_sql`, `_rewrite_*`, `_translate_upsert`" (pre-fix `doc:10-11`) | oracle.py:473 (`_retry_lock_clause`), oracle.py:279 (`def _translate_sql`), oracle.py:187/209/218 (`_rewrite_tables`/`_rewrite_limit`/`_rewrite_sqlite_time_funcs`), oracle.py:234 (`def _translate_upsert`); db2.py:691 (`_retry_lock_clause`), db2.py:31 (`_rewrite_tables`) | WRONG (fixed) | The names exist, but only `_retry_lock_clause` is an overridden repo class attribute; `_translate_sql`/`_rewrite_*`/`_translate_upsert` are **module-level functions of `oracle.py`**, consumed by `BackendCursor`/`OracleConnection` (oracle.py:432, 440, 444), not overrides of `SqliteHiveRepository` methods. The pre-fix wording ("overriding dialect via") made them read like repo overrides; the fix reworded it to the actual mechanism |
| 5 | Factory `hive.persistence.factory.get_hive_repository` resolves backend from `HIVE_BACKEND`/DSN env only (`doc:11-13`) | hive/persistence/factory.py:11-45 (`get_hive_repository`, `HIVE_BACKEND`, `ORACLE_DSN`, `DB2_DSN`/`HIVE_DB2_DSN`, `POSTGRES_DSN`, `MYSQL_DSN`/`MARIADB_DSN`) | VERIFIED | The factory also supports `postgres` and `mysql/mariadb` (factory.py:32-43); "resolves the backend from `HIVE_BACKEND`/DSN env only — the bus never branches" is still accurate |
| 6 | Live = Oracle, `HIVE_BACKEND=oracle`, `ORACLE_DSN=…ORCLPDB1` on PYTHIA (`doc:17`) | `HIVE_BACKEND` + `ORACLE_DSN` exist (factory.py:12, 24); `ORCLPDB1` is the factory default DSN suffix (factory.py:24) and the `_parse_oracle_url` fallback (oracle.py:143); PYTHIA hosts MNEMOS (hive/mcp/bridge.py:404-449) | UNVERIFIED | The deployment facts ("Live = Oracle … on PYTHIA") are stated as the decision's canonical finding (commit `f0b98d62`, 2026-10-16) but no repo file pins the live value of `HIVE_BACKEND` or the live DSN |
| 7 | `HIVE_JOBS`/`HIVE_AGENTS` live on Oracle; `HIVE_JOBS` carries MNEMOS's columns (`doc:18-19`) | hive/persistence/oracle.py:147-157 (`_TABLE_MAP`: `jobs→hive_jobs`, `agents→hive_agents`); required-column set oracle.py:58-97; additive map oracle.py:20-51 | VERIFIED | — |
| 8 | `HIVE_JOBS` columns `DECLINE_COUNT`, `SITE`, `REPO`, `HEAD_BRANCH`, `PR_NUMBER` (`doc:19-20`) | `DECLINE_COUNT`: oracle.py:41 (additive) and oracle.py:96 (required). `SITE`, `REPO`, `HEAD_BRANCH`, `PR_NUMBER`: present in the sqlite DDL (sqlite.py:138-143) and in the shared `submit_job` insert (sqlite.py:809), which Oracle executes via table mapping | UNVERIFIED | The four git-site columns are **not** in `_ORACLE_JOB_ADDITIONS` (oracle.py:20-51) nor `_ORACLE_REQUIRED_JOB_COLUMNS` (oracle.py:58-97), so this repo neither defines nor migrates them on the live Oracle HIVE_JOBS; only the shared-dialect insert references them |
| 9 | The `CK_HIVE_JOBS_STATUS` check constraint (`doc:20`) | oracle.py:576 (`ADD CONSTRAINT CK_HIVE_JOBS_STATUS_RUNTIME`); test_defect_fixes.py:541 (live check named `CK_HIVE_JOBS_STATUS`); sqlite.py:544 (comment referencing "CK_HIVE_JOBS_STATUS") | VERIFIED | The code adds/renames it as `CK_HIVE_JOBS_STATUS_RUNTIME`; tests show the legacy name is plain `CK_HIVE_JOBS_STATUS`. The doc's name matches the test evidence |
| 10 | Function-based `HIVE_JOBS_ACTIVE_DEDUP_UQ` (`doc:20`, `doc:53`) | oracle.py:617-619 (`CREATE UNIQUE INDEX JOBS_ACTIVE_DEDUP_UQ ON HIVE_JOBS (CASE WHEN status IN (…) THEN dedup_hash END)` — genuinely function-based); oracle.py:585, 689 (accepts both `JOBS_ACTIVE_DEDUP_UQ` and `HIVE_JOBS_ACTIVE_DEDUP_UQ`); hive/bus/domain/jobs.py:23 (error matcher keys on `HIVE_JOBS_ACTIVE_DEDUP_UQ`) | VERIFIED | The *migration* creates it as `JOBS_ACTIVE_DEDUP_UQ`; the `HIVE_JOBS_ACTIVE_DEDUP_UQ` spelling is the live/canonical name the code accepts. Function-based: confirmed by the `CASE WHEN` expression |
| 11 | Sqlite = dev/test reference via `AGENT_BUS_DB` (`doc:21`) | factory.py:15 (`AGENT_BUS_DB`, default `/srv/agent-bus/agents.db`); docs/ENVIRONMENT.md:75 | VERIFIED | — |
| 12 | Db2 = experimental, "its own DDL + migration versions" (`doc:22`) | hive/persistence/db2.py:54-220 (own `CREATE TABLE` DDL), db2.py:209/762-864 (`hive_schema_migrations` versions 1 and 2), db2.py:793-798 (VARCHAR(16) widening migration) | VERIFIED | — |
| 13 | "**No raw SQL in the bus.** Routers, the reaper, and the lifespan call ABC methods only (verified: 0 `execute` calls in `hive/bus/app.py`)" (pre-fix `doc:30-31`) | hive/bus/app.py (whole file): the only occurrence of the substring "execute" is a comment (app.py:244 "sub-jobs execute"); hive/bus/routers/: 46 `tx.execute`/`db.execute` sites | WRONG (fixed) | "Routers … call ABC methods only" was factually false — routers contain 46 `tx.execute`/`db.execute` pre-read sites (dialect-neutral, translated by the adapters). The "0 execute calls in app.py" literal was true. The fix reworded the invariant to the verified claim ("no raw *backend-specific* SQL in the bus") |
| 14 | `SqliteHiveRepository.init()` owns the sqlite schema + additive migrations + index re-creates (`doc:32-33`) | sqlite.py:366 (`async def init`, docstring "Owns ALL sqlite DDL (Phase 1e): base schema, additive live-column migrations, status-CHECK rebuilds, and idempotent index re-creates"); migrations at sqlite.py:380-590; index re-creates at sqlite.py:579-583 | VERIFIED | — |
| 15 | `OracleHiveRepository.init()` owns `_apply_migrations`/`_verify_schema` (`doc:33-34`) | oracle.py:487 (`init`), oracle.py:534 (`_apply_migrations`), oracle.py:667 (`_verify_schema`); called at oracle.py:498-499 | VERIFIED | — |
| 16 | Lifespan just calls `await repo.init()` with no per-backend branching (`doc:34-35`) | hive/bus/app.py:480-485 (`lifespan`, "No per-backend branching in the bus", `await repo.init()`) | VERIFIED | — |
| 17 | `oracle._translate_upsert` rewrites sqlite `INSERT … ON CONFLICT(…) DO UPDATE` to `MERGE` (`doc:36-38`) | oracle.py:234-276 (`_translate_upsert` returns `MERGE INTO hive_cache` / `MERGE INTO hive_worker_kind_stats`) | VERIFIED | — |
| 18 | The upserts are the "cache + worker-kind stats" ones; no separate Oracle `cache_store` needed (`doc:45-46`) | oracle.py:234-276 (`_translate_upsert`): the only two SQL shapes it matches are the cache pattern (oracle.py:236-241, `MERGE INTO hive_cache` at 243) and the worker-kind-stats pattern (oracle.py:253-259, `MERGE INTO hive_worker_kind_stats` at 263); sqlite `cache_store`/`upsert_worker_kind_stats` is inherited by Oracle | VERIFIED | — |
| 19 | Oracle DDL the live schema forbids (e.g. widening an indexed column) is "logged + skipped, never fatal" (`doc:39-41`) | oracle.py:548-555 (`ALTER TABLE HIVE_JOBS MODIFY (status VARCHAR2(32))` in try/except; `print(f"oracle status widening skipped (non-fatal): {we}")`) | VERIFIED | — |
| 20 | "the pre-refactor inline block was non-fatal by design; that behaviour is preserved" (`doc:41-42`) | oracle.py:503-504 ("The inline block this replaced was non-fatal by design"); commit `54c0cf9b` (Phase 1d) which removed the old inline block | VERIFIED | — |
| 21 | Phase 1d removed the legacy `agent_bus`-side raw-SQL→Oracle shim: `BackendCursor`, `OracleConnection`, `_translate_sql`, `_rewrite_*`, `_TABLE_MAP`, `_parse_oracle_url` (`doc:44-48`) | commit `54c0cf9b` "chore(hive): purge dead legacy SQL->Oracle shim (Phase 1d)" — 423 lines removed from agent_bus.py listing exactly those names; hive/bus/app.py:148-151 comment confirms REMOVED | VERIFIED | The names now also exist in `hive/persistence/oracle.py` (the replacement), which the doc acknowledges ("superseded by `oracle.py`") |
| 22 | `HIVE_JOBS.STATUS` is `VARCHAR2(16)` on the live Oracle (`doc:52`) | oracle.py:500-501 comment ("the live STATUS is VARCHAR2(16) and the >=17 widening is forbidden by an index (ORA-30556)"); the widening gate requires >=32 (oracle.py:546); Db2 core used VARCHAR(16) (db2.py:793) | VERIFIED | Confirmed by in-repo code comments documenting the live schema; the live DDL itself is not in the repo |
| 23 | Widening blocked by the function-based dedup index → `ORA-30556` (`doc:53-54`) | oracle.py:501 and oracle.py:548 (ORA-30556: an INDEXED column cannot be MODIFYed; live STATUS carries the index); the dedup index is function-based (claim 10) | VERIFIED | The ORA-30556 code and its mechanism are documented in the code comments; the actual live error is not reproducible from the repo |
| 24 | `needs-review` is 12 chars, `dead-letter` is 11 (`doc:54`) | computed: len("needs-review")=12, len("dead-letter")=11 | VERIFIED | — |
| 25 | `failed_completion` is 17 chars and does not fit `VARCHAR2(16)` (`doc:54`) | computed: len("failed_completion")=17; db2.py:793 ("failed_completion needs 17 characters") | VERIFIED | — |
| 26 | "The bus's own completion path writes `needs-review`, so this is latent" (`doc:55-56`) | hive/bus/routers/jobs.py:1654-1661 (completion-evidence gate rewrites `done` → `needs-review` in the bus's own PATCH path) | VERIFIED | — |
| 27 | Enabling `failed_completion` needs dropping + recreating the dedup index around the `MODIFY` (`doc:56-57`) | Mechanism: the dedup index is function-based on `status`/`dedup_hash` (oracle.py:617-619), so any MODIFY on an indexed expression column hits ORA-30556 (oracle.py:548); the maintenance recipe itself is an operational prescription | UNVERIFIED | The *need* (indexed column → ORA-30556) is source-backed; the specific procedure is a stated plan, not code |
| 28 | "sqlite schema has no `usage_ledger` table" (`doc:58-59`) | hive/persistence/sqlite.py DDL (all `CREATE TABLE` at sqlite.py:100-304 — no `usage_ledger`); `usage_ledger_insert` at sqlite.py:1775 raises "no such table" on fresh sqlite; tests/persistence_contract/test_persistence_contract_behaviour.py:407-413 (strict xfail, "no backend's DDL creates usage_ledger, so the reference schema raises 'no such table'") | VERIFIED | Strongly corroborated by the strict xfail test |
| 29 | "the ledger write is skipped … the bus logs and continues" (`doc:59-60`) | hive/bus/routers/jobs.py:1948-1963 (`usage_ledger_insert` inside try/except; `print(f"usage_ledger write skipped for {job_id}: {_le}")`) | VERIFIED | — |
| 30 | "(Oracle/MNEMOS has it)" (`doc:59`) | No `CREATE TABLE usage_ledger` anywhere in this repo (hive/persistence/*, migrations/); it is part of the canonical MNEMOS schema | UNVERIFIED | Consistent with the code (the xfail says *no backend's DDL* in this repo creates it), but the table's existence on the live Oracle/MNEMOS cannot be checked here |
| 31 | Phase attribution: "Phase: refactor-plan Phase 3" (`doc:3`); dead paths "removed (Phase 1d)" (`doc:44`) | docs/refactor-plan-20261015.md:96 ("Phase 3 — Persistence cleanup … document which backend is canonical (live = Oracle). Remove dead paths"); docs/refactor-plan-20261015.md:88 (Phase 1d shim); commit `f0b98d62` (Phase 3 doc) and `54c0cf9b` (Phase 1d purge) | VERIFIED | — |
| 32 | `SqliteHiveRepository` is the reference implementation; "A method added to the ABC + sqlite is therefore live-usable via the Oracle adapter's translations" (`doc:24-26`) | oracle.py:469 (`class OracleHiveRepository(SqliteHiveRepository)`), db2.py:689 (same); sqlite.py:345 implements the full ABC; `_translate_sql` applies to inherited method SQL (oracle.py:432) | VERIFIED | Accurate as far as the Oracle adapter is concerned; new postgres/mysql backends also inherit |

## Counts

| Verdict | Count |
| --- | --- |
| VERIFIED | 26 |
| WRONG (fixed in docs-fix commit) | 2 |
| UNVERIFIED (live-deployment facts) | 4 |

Wrong claims fixed in the separate docs-fix commit (table rows 4 and 13):

1. **Row 4 — "overriding dialect via `_retry_lock_clause`, `_translate_sql`,
   `_rewrite_*`, `_translate_upsert`"** — the name list is real but only
   `_retry_lock_clause` (oracle.py:473, db2.py:691) is an overridden repo
   class attribute; the rest are module-level functions in `oracle.py`
   (consumed by `BackendCursor`/`OracleConnection`), not method overrides.
   Reworded to name the actual mechanism. (Same fix also completed the
   backend list with `postgres.py`/`mysql.py`, row 3.)
2. **Row 13 — "No raw SQL in the bus. Routers, the reaper, and the lifespan
   call ABC methods only (verified: 0 `execute` calls in `hive/bus/app.py`)"**
   — the 0 count was true for `app.py`, but "routers call ABC methods only"
   was false: `hive/bus/routers/` contains 46 `tx.execute`/`db.execute`
   pre-read sites. Reworded to the verified invariant: no raw
   *backend-specific* SQL in the bus; the router pre-reads are dialect-neutral
   and translated by the adapters.
