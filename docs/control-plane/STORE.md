# Control-plane store — where the `cp` tables live

`hive/cp/store.py` answers one question: which connection the control-plane
tables (`lifecycle`, `decisions`, `loop_control`, `merge_lanes`,
`class_remedy`, `host_caps`, `routes`, `base_suite_cache`) are read from and
written to.

`cp_connection()` is an async context manager yielding the connection;
`cp_backend()` names it (`sqlite` = the bus connection, `file` = the
dedicated SQLite file). The yielded connection has the same
`execute`/`executescript`/`commit`/`rollback`/`cursor` API the `cp` modules
already use, so no module changes its SQL.

| `HIVE_BACKEND` | `HIVE_CP_STORE` | Store |
|---|---|---|
| sqlite / unset | anything | the bus database — **unchanged behaviour** |
| anything else | unset, `file` | the control-plane file |
| anything else | `bus` | the bus connection (logged-and-broken: schema is sqlite-only) |

File path: `HIVE_CP_DB`, else `cp.db` next to `AGENT_BUS_DB`, else `./cp.db`.
Created on demand, WAL mode, every table's DDL applied idempotently from the modules' own `DDL` constants, never forked,
once per process per file (see *Opening never takes the write lock* below).
`cp_connection(read_only=True)` opens the file through the SQLite URI `mode=ro`; the listings use it.

## Contention and reclaim (2026-11-11)

The bus and the runner open the same file from two processes, and the runner's
tick holds the write lock while it records hundreds of decision rows. The opener
(`hive/cp/store.py`, `_open_cp_db`) therefore waits `BUSY_TIMEOUT_S` (30 s, as
the connect timeout and `PRAGMA busy_timeout`) before a write fails; before that
it waited aiosqlite's default 5 s and the bus logged `database is locked` as a
500 on `POST /v1/stats/api-usage/ingest` several times an hour. A lock that
outlasts the wait is answered 503 with `Retry-After` on that route (the shipper
keeps its offset and reposts; the cursor makes a repeat harmless).

A DELETE only moves pages to the file's freelist. The opener sets
`PRAGMA auto_vacuum=INCREMENTAL` so the runner's per-tick housekeeping
(`incremental_vacuum`) and the ingest's retention delete (`store.reclaim_pages`)
can hand freed pages back in bounded steps, but SQLite honours that change on a
new file only: an existing store keeps `auto_vacuum=0` until a one-time manual
`VACUUM` (or the copy made by `scripts/cp_store_reclaim.py`), run with the bus and
the runner stopped. Until then both steps are no-ops and the file does not shrink.

Retention in the file: `decisions` (age + row cap, the runner), `decision_log`
(age + row cap, whole ticks, the runner), `lifecycle_transitions`
(`HIVE_CP_TRANSITIONS_KEEP_DAYS`, 30, the runner), `api_usage_minute` (8 days, on
ingest), `verify_ledger` (14 days, when a listing holds verify children).
`lifecycle` rows are never deleted (one per job the control plane has seen).

## Opening never takes the write lock (2026-11-12)

Live (prod tip `ab01037f`, 03:29-03:35Z): the bus still answered 500 `database is
locked` on READ endpoints (`GET /v1/cp/loops`, `/v1/cp/questions`, `/v1/cp/upstream`,
`/v1/cp/decisions`; `POST /v1/admin/jobs/review` through the review-dispatch head
lookup) about ten times per fifty minutes, traceback inside `_open_cp_db`. WAL plus the
30 s busy timeout protect a *read*; the opener itself was the writer: every open ran
`PRAGMA auto_vacuum=INCREMENTAL`, which SQLite compiles as a write transaction (it reads
and sets a header cookie under the RESERVED lock) even on a populated file where the
change is a documented no-op, so the open waited the whole busy timeout behind the
runner's tick and failed. Measured on a WAL file holding the schema while another
connection sat in `BEGIN IMMEDIATE`: that pragma was the one open-time statement that
failed; the schema script, `journal_mode=WAL` on a WAL file and the merge_lanes column
check ran as reads (but were repeated on every open).

The opener now:

* applies the schema (DDL, `merge_lanes` column upgrade, file-mode pragmas) **once per
  process per file**, recorded by the file's identity (path, device, inode) so a deleted
  and recreated file is set up again; later opens set only the connection-local
  `busy_timeout` and `synchronous`. `HIVE_CP_SCHEMA_ALWAYS=1` restores apply-on-every-open;
  `store.forget_schema()` clears the record (tests);
* issues `PRAGMA auto_vacuum=INCREMENTAL` on an empty (new) file only, the one case SQLite
  honours it; a populated store keeps its mode until the operator's one-time VACUUM and the
  pragma is never issued against it;
* issues `PRAGMA journal_mode=WAL` only when `PRAGMA journal_mode` does not already answer
  `wal`;
* `cp_connection(read_only=True)` / `_open_cp_db(path, read_only=True)` open through
  `file:<path>?mode=ro`: a write on that connection fails at once (`attempt to write a
  readonly database`) instead of waiting for a lock a listing must never take. A read-only
  open of a file this process has not set up yet makes one writable open first, so the
  first read of a deployment still creates the store. The `GET /v1/cp/{decisions,loops,
  questions,lifecycle,lanes}` routers use it; the bus connection (reference backend)
  accepts and ignores the flag.

Two coroutines opening the same new file at once may both apply the DDL (`IF NOT EXISTS`
throughout: a parse, never a fault); a per-path `asyncio.Lock` would bind to the first
event loop that touched it, which the one-loop-per-test suite forbids.

Still able to take the write lock on open, by design: the very first open of a brand-new
file (it creates the tables) and the first open after a `merge_lanes` column was added
(`ALTER TABLE`). Both happen once per deployment, inside the busy timeout.

Tests: `tests/cp/test_cp_store_open_locked_20261112.py` (second open and read-only open
behind a `BEGIN IMMEDIATE` writer with a short busy timeout; once-per-process; the pragmas;
every listing on the file store behind a writer).

## Paths

| Path | Control-plane connection | Bus connection |
|---|---|---|
| `PUT /v1/cp/loops/{loop}` | `loop_control`, `decisions` read/write | — |
| `GET /v1/cp/routes` | `routes` read | — |
| `GET /v1/cp/hosts` | `host_caps` read/write | `agents.metadata` roster read |
| `POST /v1/cp/replay` | `lifecycle` read | `jobs` read |

A path that needs both opens them one after the other, never nested: with
sqlite both are the same file and an open write transaction on one connection
would block the other. `hive/cp/placer_bus.py` (claim path) still takes one
bus connection and stays behind `HIVE_LOOP_PLACER_MODE=off`; the dual-connection
live path is a marked TODO there.

Tests: `tests/cp/test_store_schema.py` (the file has every table),
`tests/cp/test_cp_store_endpoints.py` (`oracle` + a `hive_repo()` double vs `sqlite` unchanged),
`tests/cp/test_cp_store_open_20261111.py` (busy timeout, vacuum mode) and
`tests/cp/test_cp_store_open_locked_20261112.py` (opening behind a writer).

**Reading the rows.** `execute()` has two shapes in play: aiosqlite's is a
coroutine context manager, while the shim and the bus transaction return an
awaitable that is also one. Write the form that is correct for both:
`async with await db.execute(...) as cur:` (`AsyncExecuteTests` pins it).
