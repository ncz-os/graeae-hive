import importlib
import json
import time
from pathlib import Path
from unittest.mock import patch

import pytest

ROOT = Path(__file__).resolve().parents[2]


def fixture(name):
    parts = (ROOT / "tests/fixtures/storage" / (name + ".txt")).read_text().split("### ")[1:]
    return {p.split("\n", 1)[0]: p.split("\n", 1)[1] for p in parts}


@pytest.mark.parametrize(
    "host,size,alloc,date,snap,nfs,arc",
    [
        ("argonas", 11974368821248, 3391429214208, "2026-10-25", 226, 19, 33009937528),
        ("argonas2", 55989193670656, 26296401289216, "2026-10-26", 377, 10, 12032563608),
    ],
)
def test_storage_real(host, size, alloc, date, snap, nfs, arc):
    probe = importlib.import_module("hive.watchers.storage_probe")
    data = probe.parse_capture(fixture(host), now=1794873600)
    pool = next(p for p in data["pools"] if p["name"] == "datapool")
    assert (pool["health"], pool["size"], pool["alloc"]) == ("ONLINE", size, alloc)
    assert pool["scrub"]["completed_at"].startswith(date)
    assert pool["scrub"]["errors"] == 0
    assert pool["error_totals"] == {"read": 0, "write": 0, "cksum": 0}
    assert data["snapshot_count"] == snap and data["nfs_clients"] == nfs
    assert data["arc"]["size"] == arc and data["arc"]["hit_ratio"] > 95
    assert len(data["disks"]) == (8 if host == "argonas" else 6)
    assert data["datasets"][0]["compressratio"] > 0
    assert data["uptime_sec"] > 800000


@pytest.mark.parametrize("state", ["DEGRADED", "FAULTED", "UNAVAIL"])
def test_storage_alerts(state):
    probe = importlib.import_module("hive.watchers.storage_probe")
    data = probe.parse_capture(
        {
            "zpool list": f"tank\t1000\t910\t90\t55\t91\t1.00\t{state}\t-\n",
            "zpool status": f"  pool: tank\n state: {state}\n scan: none requested\nconfig:\n\n NAME STATE READ WRITE CKSUM\n tank {state} 1 2 3\n   disk0 {state} 1 2 3\nerrors: Permanent errors have been detected\n",
        }
    )
    codes = {a["code"] for a in data["alerts"]}
    assert {
        "pool_health",
        "device_health",
        "io_errors",
        "data_errors",
        "capacity",
        "scrub_overdue",
        "fragmentation",
    } <= codes
    assert data["pools"][0]["bad_devices"][0]["name"] == "disk0"
    assert next(a for a in data["alerts"] if a["code"] == "capacity")["level"] == "crit"


def test_scrub_progress_and_old():
    probe = importlib.import_module("hive.watchers.storage_probe")
    cap = fixture("argonas")
    cap["zpool status"] = cap["zpool status"].replace(
        "scrub repaired 0B in 00:16:29 with 0 errors on Sun Oct 25 00:16:30 2026",
        "scrub in progress since Tue Nov 17 00:00:00 2026\n  12.5% done, 01:02:03 to go",
    )
    data = probe.parse_capture(cap)
    assert data["pools"][1]["scrub"]["percent"] == 12.5
    assert data["pools"][1]["scrub"]["eta"] == "01:02:03"
    assert any(a["code"] == "scrub_progress" for a in data["alerts"])
    assert any(a["code"] == "scrub_overdue" for a in probe.parse_capture(fixture("argonas"), now=1800000000)["alerts"])


def test_missing_zpool():
    probe = importlib.import_module("hive.watchers.storage_probe")
    with patch.object(probe, "find_bin", return_value=None):
        result = probe.collect()
    assert result["ok"] is False and "zpool" in result["reason"]


def test_plugin_timeout_cache_and_bound(tmp_path, monkeypatch):
    import system_watcher as watcher

    plugin = tmp_path / "storage_probe.py"
    monkeypatch.setenv("HIVE_WATCHER_PLUGINS", str(plugin))
    monkeypatch.setenv("HIVE_WATCHER_PLUGIN_TIMEOUT_S", "0.15")
    plugin.write_text('def collect(): return {"pools": ["tank"]}\n')
    first = watcher.collect_plugins()["storage"]
    assert first["ok"] and first["data"]["pools"] == ["tank"]
    plugin.write_text("import time\ndef collect(): time.sleep(30)\n")
    start = time.monotonic()
    failed = watcher.collect_plugins()["storage"]
    assert time.monotonic() - start < 1.5
    assert not failed["ok"] and failed["data"] == first["data"]
    with patch.object(watcher.time, "time", return_value=time.time() + 301):
        assert "data" not in watcher.collect_plugins()["storage"]
    plugin.write_text('def collect(): return {"big": "x"*70000}\n')
    assert not watcher.collect_plugins()["storage"]["ok"]
    plugin.write_text('def collect(): raise ValueError("bad")\n')
    assert not watcher.collect_plugins()["storage"]["ok"]


def test_hook_off_and_heartbeat(tmp_path, monkeypatch):
    import system_watcher as watcher

    monkeypatch.delenv("HIVE_WATCHER_PLUGINS", raising=False)
    with patch.object(watcher, "dynamic_load", return_value={}), patch.object(watcher, "_http") as http:
        watcher.heartbeat()
        assert "plugins" not in http.call_args.args[2]["metadata"]
        p = tmp_path / "process_probe.py"
        p.write_text('def collect(): return {"groups": []}\n')
        monkeypatch.setenv("HIVE_WATCHER_PLUGINS", str(p))
        watcher.heartbeat()
        assert http.call_args.args[2]["metadata"]["plugins"]["processes"]["ok"]


def test_process_groups_and_redaction():
    p = importlib.import_module("hive.watchers.process_probe")
    config = json.loads((ROOT / "config/studio-processes.json").read_text())
    result = p.parse_processes(
        (ROOT / "tests/fixtures/processes/ps.txt").read_text(),
        config,
        (ROOT / "tests/fixtures/processes/tmux.txt").read_text(),
        cwd_lookup=lambda pid: "/Users/jason/project",
    )
    groups = {g["name"]: g for g in result["groups"]}
    assert groups["freebuff"]["running"] and groups["freebuff"]["oldest_etime_s"] == 93784
    assert groups["freebuff"]["tmux_sessions"] == ["freebuff"]
    assert groups["claude"]["count"] == 2 and groups["claude"]["cwd_basenames"] == ["project"]
    assert groups["claude"]["cpu_pct"] == 4 and groups["claude"]["rss_mb"] == 5
    assert not groups["agy"]["running"] and groups["agy"]["expected"]
    assert "sk-fake" not in json.dumps(result)
    assert "***" in p.sanitize("token=abc password=hello Bearer abcdefgh sk-abcdefghijklmnop")
    assert len(p.sanitize("a " * 200)) <= 120
    assert p.parse_etime("02:03:04") == 7384


def test_hanging_plugin_does_not_prevent_other_plugin_or_heartbeat(tmp_path, monkeypatch):
    import system_watcher as watcher

    hang = tmp_path / "hang.py"
    hang.write_text("import time\ndef collect(): time.sleep(30)\n")
    good = tmp_path / "good.py"
    good.write_text('def collect(): return {"ready": True}\n')
    monkeypatch.setenv("HIVE_WATCHER_PLUGINS", str(hang) + "," + str(good))
    monkeypatch.setenv("HIVE_WATCHER_PLUGIN_TIMEOUT_S", "0.1")
    with patch.object(watcher, "dynamic_load", return_value={}), patch.object(watcher, "_http") as http:
        watcher.heartbeat()
    plugins = http.call_args.args[2]["metadata"]["plugins"]
    assert not plugins["hang"]["ok"] and plugins["good"]["data"]["ready"]


def test_failed_probe_preserves_partial_diagnostics(tmp_path, monkeypatch):
    import system_watcher as watcher

    plugin = tmp_path / "storage_probe.py"
    plugin.write_text('def collect(): return {"ok": False, "reason": "ss unavailable", "pools": ["tank"]}\n')
    monkeypatch.setenv("HIVE_WATCHER_PLUGINS", str(plugin))
    result = watcher.collect_plugins()["storage"]
    assert not result["ok"] and result["data"]["pools"] == ["tank"]
    assert result["error"] == "ss unavailable"
