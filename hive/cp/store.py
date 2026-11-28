"""Where the control-plane tables live.

The control-plane tables (``lifecycle``, ``decisions``, ``loop_control``,
``merge_lanes``, ``class_remedy``, ``host_caps``, ``routes``,
``base_suite_cache``, ``verify_ledger``) are SQLite DDL only. On the reference backend
(``HIVE_BACKEND=sqlite`` or unset) they live in the bus database, which is
what the bus repository's connection already speaks, so nothing changes.
On any other backend the bus connection is a translated Oracle/Db2/... one
that cannot create or read those tables (live: ORA-00942 on
``GET /v1/cp/hosts``), so the control plane gets its own SQLite file:

* ``cp_backend()`` names the backend the control plane is served from
  (``sqlite`` on the reference backend, ``file`` everywhere else);
* ``cp_connection()`` is an async context manager yielding a connection with
  the same ``execute`` / ``executemany`` / ``executescript`` / ``commit`` /
  ``rollback`` / ``cursor`` API the control-plane modules already use;
  ``read_only=True`` opens the file through the SQLite URI ``mode=ro`` so a
  listing can never take the write lock (ignored on the bus connection);
* ``cp_db_path()`` resolves the file: ``HIVE_CP_DB`` if set, else ``cp.db``
  next to ``AGENT_BUS_DB``, else ``./cp.db``. The directory is created on
  demand, the file is opened in WAL mode and every control-plane table's DDL
  (the constants in :mod:`hive.cp.lifecycle`, :mod:`hive.cp.merge_lanes`,
  :mod:`hive.cp.class_remedy`, :mod:`hive.cp.host_caps`,
  :mod:`hive.cp.routes`) is applied idempotently, once per process per file,
  before the connection is handed out.

Paths that touch BOTH bus tables (``jobs``/``agents``) and control-plane
tables open two connections: the bus tables through ``hive_repo()`` and the
control-plane tables through ``cp_connection()``. Take the bus read first,
release it, then open the control-plane connection: on the reference backend
both are the same file, and an open write transaction on one connection
would block the other.

``HIVE_CP_STORE`` names the choice explicitly (``bus`` | ``file``). New
behaviour sits behind a flag that defaults OFF: unset (or unparseable) means
"keep today's behaviour", which is ``bus`` on ``HIVE_BACKEND=sqlite``; on a
translated backend the file store is the only working choice and is what the
unset default resolves to there. An explicit ``bus`` there is honoured and
fails the way it does today, so a rollback is always one env var away.

Opening must never need the write lock (2026-11-12)
---------------------------------------------------

The bus and the control-plane runner open the same file from two processes,
and the runner's tick holds a write transaction for most of its minutes. The
file is WAL, so a read never waits for that writer; the opener did: every
open ran ``PRAGMA auto_vacuum=INCREMENTAL``, which SQLite compiles as a write
transaction (it reads and sets a header cookie under the RESERVED lock) even
on a populated file where the change is a documented no-op, so a plain
``GET /v1/cp/loops`` waited the full busy timeout behind the runner and the
bus answered 500 ``database is locked`` about ten times an hour. Every open
also re-parsed the whole schema script and re-issued ``journal_mode=WAL``
(both read transactions on a file that already has them, but needless work
on a hot path). Now:

* the schema (DDL, the merge_lanes column upgrade, the file-mode pragmas) is
  applied once per process per file (:data:`_SCHEMA_READY`, keyed by the
  file's identity so a deleted and recreated file is set up again); a later
  open sets the connection-local ``busy_timeout`` / ``synchronous`` only.
  ``HIVE_CP_SCHEMA_ALWAYS=1`` applies it on every open again (the escape
  hatch), :func:`forget_schema` resets the record (tests);
* ``PRAGMA auto_vacuum=INCREMENTAL`` runs on a brand-new (empty) file only,
  the one case SQLite honours it; a populated file keeps its mode until the
  operator's one-time VACUUM, and the pragma is never issued against it;
* ``PRAGMA journal_mode=WAL`` runs only when ``PRAGMA journal_mode`` does not
  answer ``wal`` already;
* ``read_only=True`` opens through ``file:<path>?mode=ro``: SQLite refuses a
  write on that connection outright (``attempt to write a readonly
  database``) instead of waiting for a lock it may not take. A read-only open
  of a file whose schema this process has not ensured yet makes one writable
  open first, so the first read of a deployment creates the store.

The record is a plain set. Two coroutines that open the same new file at the
same instant may both apply the DDL; it is ``IF NOT EXISTS`` throughout, so
that costs a parse, never a fault, and a per-path ``asyncio.Lock`` would bind
to whichever event loop touched it first (tests run one loop per case).
"""

from __future__ import annotations

import inspect
import os
import sqlite3
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from urllib.parse import quote

try:
    import aiosqlite
except ModuleNotFoundError:  # pragma: no cover - the vendored shim mirrors the API
    from hive.persistence import _sqlite_async as aiosqlite

from hive.cp import (
    approvals,
    class_remedy,
    host_caps,
    lifecycle,
    matrix,
    merge_lanes,
    merge_train,
    restart_ledger,
    routes,
    upstream,
    verify_ledger,
)

#: Backend choices: ``bus`` (the bus connection, today's behaviour) or
#: ``file`` (the dedicated control-plane SQLite file).
STORE_ENV = "HIVE_CP_STORE"
STORE_BUS = "bus"
STORE_FILE = "file"
STORE_MODES = (STORE_BUS, STORE_FILE)

#: The dedicated control-plane database file.
CP_DB_ENV = "HIVE_CP_DB"
CP_DB_NAME = "cp.db"

#: ``1`` / ``true`` / ``yes`` / ``on``: apply the schema on every open again
#: (the pre-2026-11-12 behaviour), should a deployment ever need it.
SCHEMA_ALWAYS_ENV = "HIVE_CP_SCHEMA_ALWAYS"
_TRUE = ("1", "true", "yes", "on")

#: ``cp_backend()`` answers: the control plane is served from the bus
#: connection, or from its own SQLite file.
BACKEND_SQLITE = "sqlite"
BACKEND_FILE = "file"

#: How long a connection waits for the write lock (seconds). The bus and the
#: runner open the same file from two processes; the runner's tick holds the
#: lock while it records hundreds of decision rows, so a bus write
#: (``POST /v1/stats/api-usage/ingest``) must wait, not fail: with aiosqlite's
#: default 5 s and no ``busy_timeout`` the bus logged ``database is locked``
#: as a 500 several times an hour (2026-11-11). Applied twice on purpose: as
#: the connect ``timeout`` (sqlite3's own busy handler for this connection)
#: and as ``PRAGMA busy_timeout`` so the value is readable and survives a
#: driver that ignores the connect keyword.
BUSY_TIMEOUT_S = 30.0
#: What the bus tells a writer that still met the lock after that wait.
BUSY_RETRY_AFTER_S = 5
#: Pages one bounded ``PRAGMA incremental_vacuum`` step hands back (4 KiB pages: 4 MiB).
RECLAIM_PAGES = 1024

#: The control-plane table DDL, reused from the modules that own it (never
#: forked). aiosqlite's ``executescript`` is a coroutine, so the modules'
#: sync ``create_schema`` cannot be used: the schema is each module's ``DDL``
#: constant, applied through :meth:`Connection.executescript`.
_SCHEMA_MODULES = (
    lifecycle,
    merge_lanes,
    class_remedy,
    host_caps,
    routes,
    merge_train,
    matrix,
    upstream,
    approvals,
    verify_ledger,
    restart_ledger,
)

#: The files whose schema this process has applied: ``(absolute path, device,
#: inode, mtime_ns)``, so the record names the file itself and not the path. The
#: mtime distinguishes a file that was deleted and recreated under the same name
#: (and on a filesystem that happens to recycle the inode) from the one this
#: process already set up.
_SCHEMA_READY: set[tuple[str, int, int, int]] = set()


def _env(environ: Mapping[str, str] | None) -> Mapping[str, str]:
    return os.environ if environ is None else environ


def bus_backend(environ: Mapping[str, str] | None = None) -> str:
    """``HIVE_BACKEND`` as the factory reads it (sqlite when unset or empty)."""
    return (_env(environ).get("HIVE_BACKEND") or "sqlite").strip().lower() or "sqlite"


def schema_ddl() -> str:
    """Every control-plane table's DDL, in module order, as one script.

    ``CREATE TABLE IF NOT EXISTS`` / ``CREATE INDEX IF NOT EXISTS`` throughout,
    so applying it to an existing file changes nothing.
    """
    return "\n".join(module.DDL.strip() for module in _SCHEMA_MODULES) + "\n"


def store_mode(environ: Mapping[str, str] | None = None) -> str:
    """``HIVE_CP_STORE`` normalised to ``bus`` or ``file``.

    Unset or empty keeps ``bus`` (today's behaviour). An unknown value falls
    back to the backend default rather than to a guess, so a typo can never
    silently move the control plane away from the backend the code assumes:
    ``bus`` on the reference backend, the file store on every other.
    """
    env = _env(environ)
    raw = (env.get(STORE_ENV) or "").strip().lower()
    if raw in STORE_MODES:
        return raw
    return STORE_BUS if bus_backend(env) == "sqlite" else STORE_FILE


def cp_backend(environ: Mapping[str, str] | None = None) -> str:
    """Where the control plane is served from: ``sqlite`` (the bus) or ``file``.

    The reference backend always answers ``sqlite``. Every other backend
    answers ``file`` unless ``HIVE_CP_STORE=bus`` is set explicitly: the bus
    connection there goes through the regex SQL translator, which cannot
    create or read the control-plane tables (live: ORA-00942).
    """
    if bus_backend(environ) == "sqlite":
        return BACKEND_SQLITE
    return BACKEND_FILE if store_mode(environ) == STORE_FILE else BACKEND_SQLITE


def uses_file_store(environ: Mapping[str, str] | None = None) -> bool:
    """True when control-plane tables live in their own SQLite file."""
    return cp_backend(environ) == BACKEND_FILE


def cp_db_path(environ: Mapping[str, str] | None = None) -> str:
    """Resolve the control-plane database path.

    ``HIVE_CP_DB`` when set, else ``cp.db`` next to ``AGENT_BUS_DB``, else
    ``./cp.db``. Only meaningful when :func:`uses_file_store` is true.
    """
    env = _env(environ)
    explicit = (env.get(CP_DB_ENV) or "").strip()
    if explicit:
        return explicit
    bus_db = (env.get("AGENT_BUS_DB") or "").strip()
    if bus_db:
        return str(Path(bus_db).expanduser().parent / CP_DB_NAME)
    return str(Path.cwd() / CP_DB_NAME)


def schema_always(environ: Mapping[str, str] | None = None) -> bool:
    """True when ``HIVE_CP_SCHEMA_ALWAYS`` asks for the schema on every open."""
    return (_env(environ).get(SCHEMA_ALWAYS_ENV) or "").strip().lower() in _TRUE


def _schema_key(path: str) -> tuple[str, int, int, int] | None:
    """The file's identity, or None when it does not exist yet.

    The modification time is part of the identity: after a delete, a recreated
    file carries a fresh mtime even when the filesystem hands out the same
    inode, so an old record cannot mistake it for the file that was already
    prepared.
    """
    try:
        st = os.stat(path)
    except OSError:
        return None
    return (os.path.abspath(path), st.st_dev, st.st_ino, st.st_mtime_ns)


def schema_ensured(path: str) -> bool:
    """True when this process has applied the schema to the file at ``path``."""
    key = _schema_key(path)
    return key is not None and key in _SCHEMA_READY


def forget_schema(path: str | None = None) -> None:
    """Drop the record that the schema was applied (every file, or the one at ``path``).

    The next open applies it again. Tests use this between cases; nothing in
    the running bus or runner needs it.
    """
    if path is None:
        _SCHEMA_READY.clear()
        return
    key = _schema_key(path)
    if key is not None:
        _SCHEMA_READY.discard(key)


async def ensure_cp_schema(conn: Any) -> None:
    """Apply every control-plane table's DDL on ``conn`` idempotently.

    ``conn`` is an aiosqlite-style connection. The DDL is built from the
    modules' own ``DDL`` constants, so it cannot drift from the tables the
    code queries, and re-applying it to an existing file changes nothing.
    """
    await conn.executescript(schema_ddl())
    # columns added to a table after it first shipped (CREATE IF NOT EXISTS never adds them)
    await merge_lanes.ensure_columns_async(conn)
    await conn.commit()


def is_locked_error(exc: BaseException) -> bool:
    """True for SQLite's lock failures (``database is locked``, ``database table is locked``, ``database is busy``).

    Those are the only operational errors a caller may answer with "retry": an I/O
    error or a missing table is a fault, not contention.
    """
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    text = str(exc).lower()
    return "locked" in text or "busy" in text


async def reclaim_pages(conn: Any, pages: int = RECLAIM_PAGES) -> int:
    """One bounded ``PRAGMA incremental_vacuum`` step; the pages handed back (0 on a store without INCREMENTAL).

    A DELETE only moves pages to the freelist; the file shrinks when they are
    vacuumed. Bounded so a caller inside a request never pays for the whole
    backlog: the next delete takes the next step. The runner's housekeeping
    (:func:`hive.cp.runner.incremental_vacuum`) does the same per tick.
    """
    mode = await _one(conn, "PRAGMA auto_vacuum")
    if not mode or int(mode[0]) != 2:
        return 0
    free = await _one(conn, "PRAGMA freelist_count")
    count = min(max(1, int(pages)), int(free[0]) if free else 0)
    if count <= 0:
        return 0
    cursor = await _maybe(conn.execute(f"PRAGMA incremental_vacuum({count})"))
    await _maybe(cursor.fetchall())
    return count


async def _maybe(value: Any) -> Any:
    """Await ``value`` when it is awaitable: the callers' connections are aiosqlite or a sync sqlite3 shim."""
    return await value if inspect.isawaitable(value) else value


async def _one(conn: Any, sql: str) -> Any:
    cursor = await _maybe(conn.execute(sql))
    return await _maybe(cursor.fetchone())


def _read_only_uri(path: str) -> str:
    """``file:<absolute path>?mode=ro`` for :func:`sqlite3.connect` with ``uri=True``."""
    return f"file:{quote(os.path.abspath(path))}?mode=ro"


async def _prepare_file(conn: Any, path: str) -> None:
    """The once-per-file setup: file-mode pragmas and the schema, on a writable connection."""
    # INCREMENTAL lets ``PRAGMA incremental_vacuum`` (reclaim_pages here, the runner's housekeeping)
    # hand deleted pages back to the filesystem. SQLite honours the change on a NEW file only (set
    # before the first table): an existing store keeps its mode until a one-time manual VACUUM, which
    # the operator runs with the bus and the runner stopped (live 2026-11-11: 20 GB, 91 % free pages,
    # auto_vacuum 0). The pragma is a write transaction whatever it changes, so it is issued only
    # where it has an effect: on an empty file.
    pages = await _one(conn, "PRAGMA page_count")
    if not pages or int(pages[0]) == 0:
        await conn.execute("PRAGMA auto_vacuum=INCREMENTAL")
    mode = await _one(conn, "PRAGMA journal_mode")
    if not mode or str(mode[0]).lower() != "wal":
        await conn.execute("PRAGMA journal_mode=WAL")
    await ensure_cp_schema(conn)
    key = _schema_key(path)  # the file exists now
    if key is not None:
        _SCHEMA_READY.add(key)


async def _open_cp_db(path: str, *, read_only: bool = False, environ: Mapping[str, str] | None = None):
    directory = Path(path).expanduser().parent
    if str(directory) and not directory.exists():
        directory.mkdir(parents=True, exist_ok=True)
    if read_only:
        if schema_always(environ) or not schema_ensured(path):
            # the store may not exist yet (mode=ro cannot create it) or may predate a column
            setup = await _open_cp_db(path, environ=environ)
            await setup.close()
        conn = await aiosqlite.connect(_read_only_uri(path), uri=True, timeout=BUSY_TIMEOUT_S)
        try:
            await conn.execute(f"PRAGMA busy_timeout={int(BUSY_TIMEOUT_S * 1000)}")
        except BaseException:
            await conn.close()
            raise
        return conn
    conn = await aiosqlite.connect(path, timeout=BUSY_TIMEOUT_S)
    try:
        await conn.execute(f"PRAGMA busy_timeout={int(BUSY_TIMEOUT_S * 1000)}")
        await conn.execute("PRAGMA synchronous=NORMAL")
        if schema_always(environ) or not schema_ensured(path):
            await _prepare_file(conn, path)
    except BaseException:
        await conn.close()
        raise
    return conn


@asynccontextmanager
async def cp_connection(environ: Mapping[str, str] | None = None, *, read_only: bool = False) -> AsyncIterator[Any]:
    """Yield the connection the control-plane tables live on.

    Reference backend (or ``HIVE_CP_STORE=bus``): the bus's own connection,
    exactly as :func:`hive.bus.deps.connect_db` yields it, so behaviour is
    unchanged (``read_only`` is accepted and ignored there). File store: an
    aiosqlite connection to :func:`cp_db_path` in WAL mode with the
    control-plane DDL already applied; ``read_only=True`` opens it through the
    SQLite URI ``mode=ro`` so the connection can never take the write lock.
    """
    if not uses_file_store(environ):
        from hive.bus.deps import connect_db  # local import: avoids an import cycle via hive.bus

        async with connect_db() as db:
            yield db
        return
    conn = await _open_cp_db(cp_db_path(environ), read_only=read_only, environ=environ)
    try:
        yield conn
    finally:
        await conn.close()
