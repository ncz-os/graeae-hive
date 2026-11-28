#!/usr/bin/env python3
"""One-time reclaim of an oversized control-plane store (cp.db), 2026-11-11.

Why: nothing pruned ``decision_log`` before 2026-11-11, so PYTHIA's cp.db grew
to 18.7 GB (8.1 M log rows in 15 hours). The runner now prunes every tick, but
SQLite never shrinks a file on DELETE: the freed pages stay in the file. This
script writes a NEW, compact store beside the old one and swaps it in. The old
file is never modified (beyond a WAL checkpoint), so rollback is a rename.

How: a fresh file (``auto_vacuum = INCREMENTAL``, so the runner can hand freed
pages back from then on) gets every table, index, trigger and view of the old
schema; every table is copied whole except ``decision_log``, of which only the
newest ``--keep-log-rows`` rows (whole ticks) inside ``--keep-log-hours`` are
copied. Nothing reads the old 15 GB of log pages, so the copy takes about as
long as the kept data (seconds to a few minutes), and it needs only the new
file's size in free disk.

Read-only by default (``plan``): row counts, what would be kept, free disk.
``--apply`` refuses while any process holds the store open (stop the runner
and every reader first), checks the copy (``quick_check`` + per-table row
counts), then renames ``cp.db`` -> ``cp.db.pre-reclaim-<stamp>`` (with its
``-wal``/``-shm``) and the copy -> ``cp.db``, keeping owner and mode.

    python3 scripts/cp_store_reclaim.py --db /srv/agent-bus/cp.db            # plan, read-only
    python3 scripts/cp_store_reclaim.py --db /srv/agent-bus/cp.db --apply    # runner stopped

Stdlib only, so it can be piped to a host without the checkout: ``python3 - --db ... < cp_store_reclaim.py``.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import shutil
import sqlite3
import sys
import time
from pathlib import Path

LOG_TABLE = "decision_log"
DEFAULT_KEEP_LOG_ROWS = 250_000  # hive.cp.decision_log.DEFAULT_LOG_MAX_ROWS
DEFAULT_KEEP_LOG_HOURS = 48.0  # hive.cp.decision_log.LOG_KEEP_S


def _ro(path: str) -> sqlite3.Connection:
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)


def holders(path: str) -> list[int]:
    """Pids (Linux ``/proc``) with the store, its WAL or its shm open; empty where /proc is not readable."""
    targets = {os.path.realpath(p) for p in (path, f"{path}-wal", f"{path}-shm")}
    found: set[int] = set()
    proc = Path("/proc")
    if not proc.is_dir():
        return []
    for entry in proc.iterdir():
        if not entry.name.isdigit() or int(entry.name) == os.getpid():
            continue
        try:
            for fd in (entry / "fd").iterdir():
                try:
                    if os.path.realpath(fd) in targets:
                        found.add(int(entry.name))
                        break
                except OSError:
                    continue
        except OSError:
            continue
    return sorted(found)


def log_cutoff(conn: sqlite3.Connection, *, now: float, keep_rows: int, keep_hours: float) -> float:
    """Keep ``decision_log`` rows with ``at >= cutoff``: inside the age window and among the newest whole ticks.

    ``keep_rows`` is a ceiling: the edge is ``keep_rows`` rowids below the newest. Rowids are contiguous at the
    top (rows are appended; retention only takes the oldest), and a gap could only make it keep fewer rows,
    never more.
    """
    cutoff = float(now) - float(keep_hours) * 3600.0
    top = conn.execute(f"SELECT max(rowid) FROM {LOG_TABLE}").fetchone()[0]
    if keep_rows <= 0:
        return float("inf")
    if top is not None and int(top) > keep_rows:
        edge = conn.execute(
            f"SELECT at FROM {LOG_TABLE} WHERE rowid <= ? ORDER BY rowid DESC LIMIT 1", (int(top) - keep_rows,)
        ).fetchone()
        if edge and edge[0] is not None:
            import math

            cutoff = max(cutoff, math.nextafter(float(edge[0]), math.inf))
    return cutoff


def _schema(conn: sqlite3.Connection, prefix: str = "") -> list[tuple[str, str, str]]:
    rows = conn.execute(
        f"SELECT type, name, sql FROM {prefix}sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%'"
        " ORDER BY CASE type WHEN 'table' THEN 0 WHEN 'index' THEN 1 WHEN 'view' THEN 2 ELSE 3 END, rowid"
    ).fetchall()
    return [(str(t), str(n), str(s)) for t, n, s in rows]


def plan(path: str, *, now: float, keep_rows: int, keep_hours: float) -> dict:
    conn = _ro(path)
    try:
        page_size = conn.execute("PRAGMA page_size").fetchone()[0]
        pages = conn.execute("PRAGMA page_count").fetchone()[0]
        free = conn.execute("PRAGMA freelist_count").fetchone()[0]
        tables = [n for t, n, _ in _schema(conn) if t == "table"]
        counts = {name: conn.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0] for name in tables}
        out = {
            "db": path,
            "bytes": int(page_size) * int(pages),
            "free_bytes": int(page_size) * int(free),
            "auto_vacuum": conn.execute("PRAGMA auto_vacuum").fetchone()[0],
            "rows": counts,
        }
        if LOG_TABLE in counts:
            cutoff = log_cutoff(conn, now=now, keep_rows=keep_rows, keep_hours=keep_hours)
            keep = conn.execute(f"SELECT count(*) FROM {LOG_TABLE} WHERE at >= ?", (cutoff,)).fetchone()[0]
            out["decision_log_keep_rows"] = keep
            out["decision_log_cutoff_at"] = None if cutoff == float("inf") else cutoff
        out["disk_free_bytes"] = shutil.disk_usage(os.path.dirname(os.path.abspath(path))).free
        out["holders"] = holders(path)
        return out
    finally:
        conn.close()


def build(path: str, new_path: str, *, now: float, keep_rows: int, keep_hours: float) -> dict:
    """Write the compact copy at ``new_path`` (the old file is only read) and verify it."""
    if os.path.exists(new_path):
        raise SystemExit(f"refusing: {new_path} exists (remove it first)")
    if not os.path.isfile(path):
        raise SystemExit(f"refusing: {path} is not a file")  # never let connect() create an empty store
    started = time.monotonic()
    src = sqlite3.connect(path, timeout=30)
    try:
        src.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
        cutoff = log_cutoff(src, now=now, keep_rows=keep_rows, keep_hours=keep_hours) if _has_log(src) else None
    finally:
        src.close()
    dst = sqlite3.connect(new_path, isolation_level=None)
    expected: dict[str, int] = {}
    try:
        dst.execute("PRAGMA auto_vacuum = INCREMENTAL")
        dst.execute("PRAGMA page_size = 4096")
        dst.execute("ATTACH DATABASE ? AS src", (path,))
        dst.execute("BEGIN")
        schema = _schema(dst, "src.")
        for kind, name, sql in schema:
            if kind != "table":
                continue
            dst.execute(sql)
            order = "" if "WITHOUT ROWID" in sql.upper() else " ORDER BY rowid"
            if name == LOG_TABLE and cutoff is not None:
                dst.execute(f'INSERT INTO main."{name}" SELECT * FROM src."{name}" WHERE at >= ?{order}', (cutoff,))
                expected[name] = dst.execute(f'SELECT count(*) FROM src."{name}" WHERE at >= ?', (cutoff,)).fetchone()[
                    0
                ]
            else:
                dst.execute(f'INSERT INTO main."{name}" SELECT * FROM src."{name}"{order}')
                expected[name] = dst.execute(f'SELECT count(*) FROM src."{name}"').fetchone()[0]
        if dst.execute("SELECT count(*) FROM src.sqlite_master WHERE name = 'sqlite_sequence'").fetchone()[0]:
            dst.execute("DELETE FROM main.sqlite_sequence")
            dst.execute("INSERT INTO main.sqlite_sequence SELECT * FROM src.sqlite_sequence")
        for kind, _name, sql in schema:
            if kind != "table":
                dst.execute(sql)
        dst.execute("COMMIT")
        dst.execute("DETACH DATABASE src")
        got = {name: dst.execute(f'SELECT count(*) FROM main."{name}"').fetchone()[0] for name in expected}
        check = dst.execute("PRAGMA quick_check").fetchall()
        # the store is a WAL store (hive.cp.store sets it on every open); closing this, the only connection,
        # checkpoints and removes the WAL, and swap() refuses a copy whose WAL is not empty
        dst.execute("PRAGMA journal_mode = WAL").fetchall()
        auto_vacuum = dst.execute("PRAGMA auto_vacuum").fetchone()[0]
    finally:
        dst.close()
    ok = got == expected and check == [("ok",)] and auto_vacuum == 2
    return {
        "new": new_path,
        "new_bytes": os.path.getsize(new_path),
        "rows": got,
        "expected": expected,
        "quick_check": [c[0] for c in check][:5],
        "auto_vacuum": auto_vacuum,
        "decision_log_cutoff_at": cutoff,
        "elapsed_s": round(time.monotonic() - started, 1),
        "ok": ok,
    }


def _has_log(conn: sqlite3.Connection) -> bool:
    return bool(
        conn.execute("SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?", (LOG_TABLE,)).fetchone()[0]
    )


def swap(path: str, new_path: str, *, stamp: str) -> dict:
    """``cp.db`` (+ -wal/-shm) -> ``cp.db.pre-reclaim-<stamp>``; the verified copy -> ``cp.db``; owner and mode kept."""
    st = os.stat(path)
    # every check before the first rename: a refusal leaves the old store exactly where it was
    if not os.path.isfile(new_path) or os.path.getsize(new_path) == 0:
        raise SystemExit(f"refusing: the verified copy {new_path} is missing or empty; the old store is untouched")
    if os.path.exists(new_path + "-wal") and os.path.getsize(new_path + "-wal") > 0:
        raise SystemExit(f"refusing: {new_path}-wal is not empty; the old store is untouched")
    old = f"{path}.pre-reclaim-{stamp}"
    for suffix in ("", "-wal", "-shm"):
        if os.path.exists(old + suffix):
            raise SystemExit(f"refusing: backup {old}{suffix} already exists; the old store is untouched")
    for suffix in ("-wal", "-shm"):
        if os.path.exists(new_path + suffix):
            os.remove(new_path + suffix)  # checkpointed and closed: an empty WAL/shm carries nothing
    moved = []
    for suffix in ("", "-wal", "-shm"):
        if os.path.exists(path + suffix):
            os.rename(path + suffix, old + suffix)
            moved.append(old + suffix)
    os.rename(new_path, path)
    with contextlib.suppress(PermissionError):  # not root: the file is already ours
        os.chown(path, st.st_uid, st.st_gid)
    os.chmod(path, st.st_mode & 0o7777)
    return {
        "old": moved,
        "db": path,
        "rollback": f"mv {old} {path}"
        + "".join(f" && mv {old}{s} {path}{s}" for s in ("-wal", "-shm") if (old + s) in moved),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--db", required=True)
    parser.add_argument("--keep-log-rows", type=int, default=DEFAULT_KEEP_LOG_ROWS)
    parser.add_argument("--keep-log-hours", type=float, default=DEFAULT_KEEP_LOG_HOURS)
    parser.add_argument("--new", default=None, help="where the copy is written (default <db>.reclaim-new)")
    parser.add_argument("--apply", action="store_true", help="build, verify and swap (the store must be closed)")
    parser.add_argument("--no-swap", action="store_true", help="with --apply: build and verify the copy only")
    parser.add_argument("--now", type=float, default=None)
    args = parser.parse_args(argv)
    now = time.time() if args.now is None else float(args.now)
    report: dict = {"plan": plan(args.db, now=now, keep_rows=args.keep_log_rows, keep_hours=args.keep_log_hours)}
    if args.apply:
        if report["plan"]["holders"]:
            report["refused"] = f"store is open by pids {report['plan']['holders']}: stop them first"
            json.dump(report, sys.stdout, indent=1, default=str)
            sys.stdout.write("\n")
            return 3
        new_path = args.new or f"{args.db}.reclaim-new"
        report["build"] = build(
            args.db, new_path, now=now, keep_rows=args.keep_log_rows, keep_hours=args.keep_log_hours
        )
        if not report["build"]["ok"]:
            report["refused"] = "the copy did not verify; the old store is untouched"
            json.dump(report, sys.stdout, indent=1, default=str)
            sys.stdout.write("\n")
            return 4
        if not args.no_swap:
            if holders(args.db):
                report["refused"] = "the store was opened during the build; the verified copy is left at " + new_path
                json.dump(report, sys.stdout, indent=1, default=str)
                sys.stdout.write("\n")
                return 3
            report["swap"] = swap(args.db, new_path, stamp=time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(now)))
    json.dump(report, sys.stdout, indent=1, default=str)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
