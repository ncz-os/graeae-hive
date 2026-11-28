"""The one-time cp.db reclaim (scripts/cp_store_reclaim.py, 2026-11-11).

The plan is read-only; ``--apply`` refuses while another process holds the
store, writes a compact INCREMENTAL copy (every table whole except the newest
whole ticks of decision_log), verifies it and swaps it in, keeping the old
file for rollback; the runner then opens and prunes the new store as before.
"""

from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import json
import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import pytest

from hive.cp import decision_log, runner

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "cp_store_reclaim.py"
NOW = 1_794_400_000.0


def _module():
    spec = importlib.util.spec_from_file_location("cp_store_reclaim", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _store(path):
    async def scenario():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            for i in range(20):  # 20 ticks x 5 rows, oldest first
                entries = [{"job_id": f"t{i}-{k}", "rule": "r", "action": "wait"} for k in range(5)]
                await decision_log.record_tick(conn, "triage", [], entries, now=NOW - 3600 + i, tick_id=f"t{i}")
            await conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at)"
                " VALUES ('d1', 'j1', 'merge_train', 'r', 'merge', 'automatic', 'live', '{}', '{}', ?)",
                (NOW,),
            )
            await conn.commit()

    asyncio.run(scenario())


def _rows(path, sql):
    conn = sqlite3.connect(path)
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


def _digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _main(argv, capsys):
    code = _module().main(argv)
    return code, json.loads(capsys.readouterr().out)


def test_the_plan_is_read_only(tmp_path, capsys):
    path = str(tmp_path / "cp.db")
    _store(path)
    before = _digest(path)
    code, report = _main(["--db", path, "--keep-log-rows", "12", "--now", str(NOW)], capsys)
    assert code == 0 and _digest(path) == before
    assert report["plan"]["rows"]["decision_log"] == 100
    assert report["plan"]["decision_log_keep_rows"] == 10, "whole ticks only: two ticks of five fit under 12"
    assert not os.path.exists(path + ".reclaim-new")


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="the holder check reads /proc")
def test_apply_refuses_while_another_process_holds_the_store(tmp_path, capsys):
    path = str(tmp_path / "cp.db")
    _store(path)
    holder = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import sqlite3,sys,time; c=sqlite3.connect(sys.argv[1]); c.execute('select 1'); "
            "print('open', flush=True); time.sleep(60)",
            path,
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout.readline().strip() == "open"
        code, report = _main(["--db", path, "--apply", "--now", str(NOW)], capsys)
    finally:
        holder.kill()
        holder.wait()
    assert code == 3 and holder.pid in report["plan"]["holders"] and "refused" in report
    assert not os.path.exists(path + ".reclaim-new") and not list(tmp_path.glob("cp.db.pre-reclaim-*"))


def test_apply_writes_a_verified_incremental_copy_and_keeps_the_old_file(tmp_path, capsys):
    path = str(tmp_path / "cp.db")
    _store(path)
    lifecycle_before = _rows(path, "SELECT count(*) FROM lifecycle")
    code, report = _main(["--db", path, "--apply", "--keep-log-rows", "12", "--now", str(NOW)], capsys)
    assert code == 0 and report["build"]["ok"] is True
    old = report["swap"]["old"][0]
    assert os.path.exists(old) and old.startswith(path + ".pre-reclaim-")
    assert _rows(old, "SELECT count(*) FROM decision_log") == [(100,)], "the old store is untouched"
    assert _rows(path, "SELECT count(*) FROM decision_log") == [(10,)]
    assert _rows(path, "SELECT tick_id, count(*) FROM decision_log GROUP BY tick_id ORDER BY tick_id") == [
        ("t18", 5),
        ("t19", 5),
    ]
    assert _rows(path, "SELECT id FROM decisions") == [("d1",)]
    assert _rows(path, "SELECT count(*) FROM lifecycle") == lifecycle_before
    assert _rows(path, "PRAGMA auto_vacuum") == [(2,)] and _rows(path, "PRAGMA journal_mode") == [("wal",)]
    indexes = {name for (name,) in _rows(path, "SELECT name FROM sqlite_master WHERE type='index' AND sql IS NOT NULL")}
    assert {"idx_decision_log_at", "idx_decision_log_tick", "idx_decisions_job_created"} <= indexes
    assert report["swap"]["rollback"].startswith(f"mv {old} {path}")


def test_the_runner_runs_on_the_reclaimed_store(tmp_path, capsys):
    path = str(tmp_path / "cp.db")
    _store(path)
    code, _report = _main(["--db", path, "--apply", "--keep-log-rows", "0", "--now", str(NOW)], capsys)
    assert code == 0 and _rows(path, "SELECT count(*) FROM decision_log") == [(0,)]

    async def tick():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await decision_log.record_tick(conn, "triage", [], [{"job_id": "x"}], now=time.time(), tick_id="new")
            return await runner._store_housekeeping(conn, now=time.time())

    out = asyncio.run(tick())
    assert "prune_error" not in out and "decision_log_prune_error" not in out
    assert out["vacuum"]["auto_vacuum"] == 2
    assert _rows(path, "SELECT tick_id FROM decision_log") == [("new",)]


def test_apply_refuses_to_overwrite_an_existing_copy(tmp_path, capsys):
    path = str(tmp_path / "cp.db")
    _store(path)
    Path(path + ".reclaim-new").write_text("leftover")
    with pytest.raises(SystemExit, match="exists"):
        _module().main(["--db", path, "--apply", "--now", str(NOW)])
    assert _rows(path, "SELECT count(*) FROM decision_log") == [(100,)]


def test_build_never_creates_a_missing_store(tmp_path):
    with pytest.raises(SystemExit, match="not a file"):
        _module().build(str(tmp_path / "missing.db"), str(tmp_path / "new.db"), now=NOW, keep_rows=10, keep_hours=1)
    assert not (tmp_path / "missing.db").exists()


def test_the_copy_leaves_no_wal_and_a_non_empty_wal_refuses_the_swap(tmp_path, capsys):
    path = str(tmp_path / "cp.db")
    _store(path)
    code, report = _main(["--db", path, "--apply", "--no-swap", "--now", str(NOW)], capsys)
    new = report["build"]["new"]
    assert code == 0 and report["build"]["ok"] and not os.path.exists(new + "-wal"), "checkpointed and closed"
    Path(new + "-wal").write_bytes(b"x")
    with pytest.raises(SystemExit, match="not empty"):
        _module().swap(path, new, stamp="t")
    assert _rows(path, "SELECT count(*) FROM decision_log") == [(100,)], "the old store stays in place"


def test_the_keep_rows_bound_is_a_ceiling_even_with_rowid_gaps(tmp_path, capsys):
    path = str(tmp_path / "cp.db")
    _store(path)
    conn = sqlite3.connect(path)
    conn.execute("DELETE FROM decision_log WHERE tick_id IN ('t15', 't16')")  # a gap below the top
    conn.commit()
    conn.close()
    _code, report = _main(["--db", path, "--keep-log-rows", "30", "--now", str(NOW)], capsys)
    assert report["plan"]["decision_log_keep_rows"] <= 30
