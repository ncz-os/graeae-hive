"""The offline replay of the decision log (``scripts/cp_replay_log.py``, PRODUCT-RELEASE-PLAN 6.1 item 3)."""

from __future__ import annotations

import importlib.util
import json
import socket
import sqlite3
import sys
import urllib.request
from pathlib import Path

import pytest
import tick_twice_kit as kit
from test_runner import _set_mode, bus_rows

from hive.cp import runner
from hive.cp.lifecycle import DDL
from hive.cp.merge_lanes import Lane, sync_lanes

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "cp_replay_log.py"


def _load():
    spec = importlib.util.spec_from_file_location("cp_replay_log", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    sys.modules["cp_replay_log"] = module
    spec.loader.exec_module(module)
    return module


replay = _load()


def _merge_store(tmp_path):
    """A store whose decision log holds one real merge_train dry-run tick (the frozen merge-ready rows)."""
    path = tmp_path / "cp.db"
    conn = sqlite3.connect(path)
    conn.executescript(DDL)
    sync_lanes(
        conn,
        {
            "kernel": Lane("kernel", "main", ("release/6.6", "main"), repo_class="kernel"),
            "worker": Lane("worker", "deploy/integrate-20261017", ("deploy/integrate-20261017",)),
            "installer": Lane("installer", "develop", ("develop",)),
        },
        mode="live",
    )
    conn.close()
    _set_mode(path, "merge_train", "dry_run")
    world = kit.World(bus_rows())
    with kit.HttpBus() as http:
        kit.run_tick(path, world, http, now=kit.NOW)
    assert world.calls == []
    return path


def _dlq_store(tmp_path, monkeypatch):
    """A store whose decision log holds one real dlq_sweep tick."""
    for name in ("DLQ_PROTECT_KIND_PREFIXES", "DLQ_PROTECT_PROJECTS", "HIVE_CP_DLQ_SWEEP", "DLQ_SWEEP_DRY_RUN"):
        monkeypatch.delenv(name, raising=False)
    row = {
        "id": "dl-1",
        "kind": "build:x",
        "status": "dead-letter",
        "repo": "graeae-hive",
        "max_retries": 2,
        "retry_count": 0,
        "result": {"dead_letter": True, "error": "connection refused by daemon.sock"},
    }
    store = kit.new_store(tmp_path / "cp.db")
    _set_mode(store, "dlq_sweep", "dry_run")
    with kit.HttpBus() as http:
        kit.run_tick(store, kit.World([row]), http, now=kit.NOW)
    return store


def _run(store, tmp_path, *extra):
    out = tmp_path / "report.json"
    code = replay.main(
        ["--db", str(store), "--work", str(tmp_path / "work"), "--hours", "1", "--json", str(out), *extra]
    )
    return code, json.loads(out.read_text())


def test_the_tick_and_the_replay_share_one_argument_table():
    for loop, decider in runner.DECIDERS.items():
        assert isinstance(runner.decider_kwargs(decider, bus=object(), backlog_get=None), dict), loop


def test_a_dry_run_tick_replays_to_the_same_effects(tmp_path):
    store = _merge_store(tmp_path)
    code, report = _run(store, tmp_path, "--loop", "merge_train")
    per = report["loops"]["merge_train"]
    assert code == 0, report
    assert per["ticks"] == 1 and per["same_ticks"] == 1 and per["changed"] == [] and per["errors"] == 0
    assert per["rows"] >= 9
    assert not any((tmp_path / "work").iterdir()), "the scratch copy is removed"


def test_a_changed_decide_is_reported_and_fails_the_run(tmp_path, monkeypatch):
    store = _merge_store(tmp_path)
    real = runner.DECIDERS["merge_train"]

    async def changed(conn, rows, **kwargs):
        entries, reason = await real(conn, rows, **kwargs)
        for entry in entries:
            if entry.get("job_id") == "w1" and entry.get("action") == "merge":
                entry["action"] = "retarget_to_configured_branch"
        return entries, reason

    monkeypatch.setitem(runner.DECIDERS, "merge_train", changed)
    code, report = _run(store, tmp_path, "--loop", "merge_train")
    assert code == 3
    changed_rows = report["loops"]["merge_train"]["changed"]
    assert [c["job_id"] for c in changed_rows] == ["w1"]
    assert changed_rows[0]["logged"][1] == "merge" and changed_rows[0]["replayed"][1] == "retarget_to_configured_branch"


def test_a_sweep_tick_replays_from_its_logged_inputs(tmp_path, monkeypatch):
    """The sweeps decide on bus listings: the tick logs what it read (hive/cp/decision_inputs.py, 2026-11-12),
    and the replay plays it back. Every sweep, the not-replayable cases and the v2 stage:
    tests/cp/test_sweep_replay_20261112.py."""
    store = _dlq_store(tmp_path, monkeypatch)
    code, report = _run(store, tmp_path, "--loop", "dlq_sweep")
    per = report["loops"]["dlq_sweep"]
    assert code == 0
    assert per.get("from_inputs") == 1 and per["same_ticks"] == 1 and per["changed"] == []
    assert "not_replayable" not in per


def test_the_source_store_is_never_written(tmp_path):
    store = _merge_store(tmp_path)
    before = store.read_bytes()
    replay.main(["--db", str(store), "--work", str(tmp_path / "work"), "--hours", "1"])
    assert store.read_bytes() == before


def test_the_replay_is_offline():
    with replay.offline():
        with pytest.raises(replay.OfflineError):
            urllib.request.urlopen("http://bus.invalid/v1/jobs")
        with pytest.raises(replay.OfflineError):
            socket.create_connection(("127.0.0.1", 9))
    # restored afterwards
    assert urllib.request.urlopen is not None


def test_a_missing_store_is_a_usage_error(tmp_path):
    assert replay.main(["--db", str(tmp_path / "nope.db"), "--work", str(tmp_path / "w")]) == 2
