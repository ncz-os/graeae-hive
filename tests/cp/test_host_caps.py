"""host_caps: the capability record per host, built from the watcher specs the
bus already stores on ``agents.metadata`` plus an optional per-host file."""

from __future__ import annotations

import asyncio
import json
import sqlite3

import aiosqlite
import pytest

from hive.cp.host_caps import (
    DEFAULT_CLASSES,
    HOST_CAPS_FILE_ENV,
    caps_from_watcher,
    create_schema,
    gpu_vendor,
    load_caps_file,
    merge_host_caps,
    normalise_arch,
    refresh_host_caps,
    to_host_capabilities,
    to_host_state,
)
from hive.cp.placer import HostClass


def test_schema_creates_host_caps_table_only():
    conn = sqlite3.connect(":memory:")
    create_schema(conn)
    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert tables == {"host_caps"}
    create_schema(conn)  # idempotent


@pytest.mark.parametrize(
    ("raw", "expect"),
    [
        ("x86_64", "amd64"),
        ("AMD64", "amd64"),
        ("aarch64", "arm64"),
        ("arm64", "arm64"),
        ("riscv64", "riscv64"),
        (None, "amd64"),
        ("", "amd64"),
    ],
)
def test_arch_is_normalised_to_the_placer_vocabulary(raw, expect):
    assert normalise_arch(raw) == expect


def test_gpu_vendor_is_taken_from_the_watcher_gpu_list():
    assert gpu_vendor([{"name": "NVIDIA GeForce RTX 4090"}]) == "nvidia"
    assert gpu_vendor(["AMD Radeon RX 7900"]) == "amd"
    assert gpu_vendor([{"vendor": "Intel"}]) == "intel"
    assert gpu_vendor([]) is None
    assert gpu_vendor(None) is None
    assert gpu_vendor([{"name": "Some Accelerator"}]) == "unknown"


def test_caps_from_watcher_specs():
    specs = {"arch": "aarch64", "cpu_threads": 8, "ram_gb": 15.6, "gpus": [], "has_npu": True}
    caps = caps_from_watcher("pi1", specs)
    assert caps["host"] == "pi1" and caps["arch"] == "arm64" and caps["cores"] == 8
    assert caps["ram_gb"] == 15.6 and caps["gpu"] is None and caps["npu"] == "npu"
    assert caps["source"] == "watcher"
    # cpu_count is the older key; missing numbers become safe defaults
    assert caps_from_watcher("x", {"cpu_count": 4})["cores"] == 4
    assert caps_from_watcher("x", {})["cores"] == 1 and caps_from_watcher("x", {})["ram_gb"] == 0.0


def test_caps_file_json_and_toml(tmp_path):
    body = {
        "hosts": {
            "pi1": {"classes": ["test"], "hardware_id": "rpi5-a", "temporary": True, "drain_at": 1000, "slots": 1},
            "g1": {"classes": ["model", "general"], "slots": 4},
        }
    }
    js = tmp_path / "caps.json"
    js.write_text(json.dumps(body))
    loaded = load_caps_file(js)
    assert loaded["pi1"]["hardware_id"] == "rpi5-a" and loaded["g1"]["slots"] == 4
    toml = tmp_path / "caps.toml"
    toml.write_text('[hosts.pi1]\nclasses = ["test"]\nhardware_id = "rpi5-a"\n')
    assert load_caps_file(toml)["pi1"]["classes"] == ["test"]
    assert load_caps_file(tmp_path / "absent.json") == {}
    bad = tmp_path / "bad.json"
    bad.write_text("{nope")
    assert load_caps_file(bad) == {}


def test_merge_applies_file_overrides_and_defaults_unknown_worker_hosts():
    watcher = [caps_from_watcher("pi1", {"arch": "aarch64", "cpu_threads": 4, "ram_gb": 8})]
    overrides = {
        "pi1": {"classes": ["test"], "hardware_id": "rpi5-a", "temporary": True, "drain_at": 50},
        "only-in-file": {"arch": "amd64", "cores": 32, "ram_gb": 128, "classes": ["build"], "slots": 8},
    }
    rows = merge_host_caps(watcher, overrides, worker_hosts={"pi1", "plain-worker"}, now=100)
    by_host = {r["host"]: r for r in rows}
    assert set(by_host) == {"pi1", "only-in-file", "plain-worker"}
    pi = by_host["pi1"]
    assert pi["classes"] == ["test"] and pi["hardware_id"] == "rpi5-a" and pi["temporary"] == 1
    assert pi["state"] == "draining"  # drain_at already passed
    assert pi["source"] == "watcher+file"
    assert by_host["only-in-file"]["source"] == "file" and by_host["only-in-file"]["slots"] == 8
    plain = by_host["plain-worker"]
    assert plain["source"] == "default" and plain["arch"] == "amd64" and plain["temporary"] == 0
    assert sorted(plain["classes"]) == sorted(c.value for c in DEFAULT_CLASSES)
    assert plain["state"] == "admitted"


def test_unknown_class_names_are_dropped_not_fatal():
    rows = merge_host_caps([], {"h": {"classes": ["build", "nonsense"]}}, worker_hosts=set(), now=0)
    assert rows[0]["classes"] == ["build"]


def test_default_slots_follow_the_pool_manager_formula():
    big = caps_from_watcher("big", {"cpu_threads": 32, "ram_gb": 64, "gpus": [{"name": "NVIDIA A10"}]})
    rows = merge_host_caps([big], {}, worker_hosts=set(), now=0)
    # min(cores/4, ram/8) + gpus = min(8, 8) + 1
    assert rows[0]["slots"] == 9
    tiny = caps_from_watcher("tiny", {"cpu_threads": 2, "ram_gb": 4})
    assert merge_host_caps([tiny], {}, worker_hosts=set(), now=0)[0]["slots"] == 1


def test_row_to_placer_types():
    row = merge_host_caps(
        [],
        {
            "g1": {
                "arch": "amd64",
                "cores": 24,
                "ram_gb": 128,
                "gpu": "nvidia",
                "classes": ["model", "general"],
                "slots": 4,
            }
        },
        worker_hosts=set(),
        now=0,
    )[0]
    caps = to_host_capabilities(row)
    assert caps.gpu == "nvidia" and HostClass.MODEL_SERVING in caps.classes and caps.arch == "amd64"
    state = to_host_state(row, now=0, in_flight=3)
    assert state.slots == 4 and state.free_slots == 1 and not state.draining
    row["quarantined_until"] = 500
    assert to_host_state(row, now=10, in_flight=0).quarantined_until == 500


def _agents_db():
    async def _mk():
        db = await aiosqlite.connect(":memory:")
        await db.execute(
            "CREATE TABLE agents (urn TEXT PRIMARY KEY, kind TEXT, host TEXT, status TEXT, last_heartbeat REAL, metadata TEXT)"
        )
        await db.execute(
            "INSERT INTO agents VALUES (?,?,?,?,?,?)",
            (
                "urn:agent:system:pi1:1",
                "system",
                "pi1",
                "online",
                90.0,
                json.dumps({"specs": {"arch": "aarch64", "cpu_threads": 4, "ram_gb": 8, "has_npu": False}}),
            ),
        )
        await db.execute(
            "INSERT INTO agents VALUES (?,?,?,?,?,?)",
            ("urn:agent:zeroclaw:plain:1", "zeroclaw", "plain", "online", 90.0, None),
        )
        await db.commit()
        return db

    return _mk


def test_refresh_upserts_rows_from_agents_table_and_file(tmp_path, monkeypatch):
    caps_file = tmp_path / "caps.json"
    caps_file.write_text(json.dumps({"hosts": {"pi1": {"classes": ["test"], "temporary": True, "drain_at": 10}}}))
    monkeypatch.setenv(HOST_CAPS_FILE_ENV, str(caps_file))

    async def run():
        db = await _agents_db()()
        rows = await refresh_host_caps(db, now=100.0)
        by_host = {r["host"]: r for r in rows}
        assert by_host["pi1"]["arch"] == "arm64" and by_host["pi1"]["classes"] == ["test"]
        assert by_host["pi1"]["state"] == "draining" and by_host["pi1"]["temporary"] == 1
        assert by_host["plain"]["source"] == "default"
        # the ledger columns survive a refresh (the pool manager owns them)
        await db.execute("UPDATE host_caps SET consecutive_failures=2, quarantined_until=900 WHERE host='pi1'")
        rows = await refresh_host_caps(db, now=100.0)
        pi = next(r for r in rows if r["host"] == "pi1")
        assert pi["consecutive_failures"] == 2 and pi["quarantined_until"] == 900 and pi["state"] == "quarantined"
        async with db.execute("SELECT count(*) FROM host_caps") as cur:
            assert (await cur.fetchone())[0] == 2
        await db.close()

    asyncio.run(run())


def test_refresh_without_a_caps_file_uses_watcher_only(monkeypatch):
    monkeypatch.delenv(HOST_CAPS_FILE_ENV, raising=False)

    async def run():
        db = await _agents_db()()
        rows = await refresh_host_caps(db, now=100.0)
        pi = next(r for r in rows if r["host"] == "pi1")
        assert pi["source"] == "watcher" and pi["state"] == "admitted"
        assert sorted(pi["classes"]) == sorted(c.value for c in DEFAULT_CLASSES)
        await db.close()

    asyncio.run(run())


def test_hosts_listing_works_on_a_non_sqlite_backend_through_the_cp_file(tmp_path, monkeypatch):
    """HIVE_BACKEND=oracle: host_caps is served from the control-plane file.

    Replaces the old ``supported=false`` degrade. The roster comes from the
    bus repository (a double here) and ``host_caps`` from ``HIVE_CP_DB``.
    """
    import asyncio
    from contextlib import asynccontextmanager

    from hive.bus.routers import cp_hosts
    from hive.persistence import _sqlite_async

    bus_path = tmp_path / "agents.db"
    cp_path = tmp_path / "cp.db"
    monkeypatch.setenv("HIVE_BACKEND", "oracle")
    monkeypatch.setenv("HIVE_CP_DB", str(cp_path))

    class _Bus:
        @asynccontextmanager
        async def connection(self):
            conn = await _sqlite_async.connect(str(bus_path))
            try:
                yield conn
            finally:
                await conn.close()

    async def seed():
        conn = sqlite3.connect(bus_path)
        conn.execute(
            "CREATE TABLE agents (urn TEXT PRIMARY KEY, kind TEXT, host TEXT, session_id TEXT, status TEXT, "
            "last_heartbeat REAL, metadata TEXT)"
        )
        conn.execute(
            "INSERT INTO agents VALUES (?, 'system', 'pi1', 's1', 'online', ?, ?)",
            ("urn:agent:system:pi1:s1", 1.0e12, json.dumps({"specs": {"arch": "aarch64", "cpu_threads": 4}})),
        )
        conn.commit()
        conn.close()

    asyncio.run(seed())
    monkeypatch.setattr(cp_hosts, "hive_repo", lambda: _Bus())
    out = asyncio.run(cp_hosts.list_cp_hosts(refresh=True))
    assert out["count"] == 1 and out["hosts"][0]["host"] == "pi1"
    assert out["hosts"][0]["arch"] == "arm64"
    assert "supported" not in out
    assert cp_path.exists()


def test_a_junk_consecutive_failures_in_the_file_is_zero_not_an_exception():
    """A hand-edited caps file must not kill the tick: junk reads as 0."""
    rows = merge_host_caps([], {"pi1": {"consecutive_failures": "bogus"}}, worker_hosts=(), now=100)
    assert rows[0]["consecutive_failures"] == 0
    rows = merge_host_caps([], {"pi1": {"consecutive_failures": 3}}, worker_hosts=(), now=100)
    assert rows[0]["consecutive_failures"] == 3


def test_a_quarantine_declared_by_the_file_is_not_offered_work():
    """The file's backoff holds even before the live ledger catches up."""
    rows = merge_host_caps([], {"pi1": {"quarantined_until": 900}}, worker_hosts=(), now=100)
    assert rows[0]["state"] == "quarantined" and rows[0]["quarantined_until"] == 900


def test_a_host_s_slots_are_its_online_worker_count_not_the_cores_ram_formula():
    """ARGOS had 8 formula slots and 4 workers: the placer kept offering it jobs it could not start."""
    from hive.cp.host_caps import merge_host_caps

    watcher = [
        {
            "host": "argos",
            "arch": "amd64",
            "cores": 20,
            "ram_gb": 61.0,
            "gpus": [],
            "source": "watcher",
            "watcher_urn": "u",
            "last_heartbeat": 1.0,
        }
    ]
    rows = merge_host_caps(watcher, {}, worker_hosts={"argos": 4, "hydra": 6}, now=100.0)
    by = {r["host"]: r for r in rows}
    assert by["argos"]["slots"] == 4
    assert by["hydra"]["slots"] == 6  # a worker-only host still gets its count
    # an explicit slot count in the capability file wins
    rows = merge_host_caps(watcher, {"argos": {"slots": 9}}, worker_hosts={"argos": 4}, now=100.0)
    assert {r["host"]: r for r in rows}["argos"]["slots"] == 9


def test_the_roster_read_returns_worker_counts_not_just_host_names(tmp_path, monkeypatch):
    """``read_roster`` hands the worker half over as a MAPPING.

    The roster used to return a set of host names; it now returns
    ``{host: online worker count}`` so a host's slot count is the number of
    workers that really heartbeated (2026-11-06).  A caller that still
    assumed a set would silently lose the counts, so the shape is pinned
    here: the keys are the worker host names and the values are the counts.
    """
    from contextlib import asynccontextmanager

    from hive.bus.routers import cp_hosts
    from hive.persistence import _sqlite_async

    bus_path = tmp_path / "agents.db"

    class _Bus:
        @asynccontextmanager
        async def connection(self):
            conn = await _sqlite_async.connect(str(bus_path))
            try:
                yield conn
            finally:
                await conn.close()

    now = 1.0e12
    conn = sqlite3.connect(bus_path)
    conn.execute(
        "CREATE TABLE agents (urn TEXT PRIMARY KEY, kind TEXT, host TEXT, session_id TEXT, status TEXT, "
        "last_heartbeat REAL, metadata TEXT)"
    )
    # a system watcher: it belongs to the watcher half, never the worker half
    conn.execute(
        "INSERT INTO agents VALUES (?, 'system', 'pi1', 's1', 'online', ?, ?)",
        ("urn:agent:system:pi1:s1", now, json.dumps({"specs": {"arch": "aarch64", "cpu_threads": 4}})),
    )
    # two ONLINE workers on argos -> the host's real headroom is 2
    for i in (1, 2):
        conn.execute(
            "INSERT INTO agents VALUES (?, 'worker', 'argos', ?, 'online', ?, '{}')",
            (f"urn:agent:worker:argos:{i}", f"s{i}", now),
        )
    # one worker that heartbeated long ago -> not counted, but the host is still known
    conn.execute(
        "INSERT INTO agents VALUES (?, 'worker', 'hydra', 's9', 'online', ?, '{}')",
        ("urn:agent:worker:hydra:9", now - 10_000),
    )
    conn.commit()
    conn.close()

    monkeypatch.setattr(cp_hosts, "hive_repo", lambda: _Bus())
    watcher_rows, worker_hosts = asyncio.run(cp_hosts.read_roster(now, stale_after_s=86_400.0))
    # the watcher half is keyed by host and holds the watcher's caps
    assert set(watcher_rows) == {"pi1"}
    assert watcher_rows["pi1"]["arch"] == "arm64"
    # the worker half is a MAPPING of host -> online worker count
    assert isinstance(worker_hosts, dict)
    assert worker_hosts == {"argos": 2, "hydra": 0}

    # and the mapping is what merge_host_caps consumes for the slot count
    rows = merge_host_caps(watcher_rows.values(), {}, worker_hosts=worker_hosts, now=now)
    by = {r["host"]: r for r in rows}
    assert by["argos"]["slots"] == 2


def test_merge_host_caps_accepts_both_a_name_list_and_a_count_mapping():
    """Both spellings of ``worker_hosts`` name the same hosts.

    The mapping form (host -> online worker count) sets the slot count; the
    plain iterable form (names only) keeps the cores/ram formula.  A caller
    may pass either, so the two are accepted side by side.
    """
    from hive.cp.host_caps import merge_host_caps

    named = merge_host_caps([], {}, worker_hosts={"pi1"}, now=100.0)
    assert [r["host"] for r in named] == ["pi1"]
    counted = merge_host_caps([], {}, worker_hosts={"pi1": 3}, now=100.0)
    assert [r["host"] for r in counted] == ["pi1"]
    assert counted[0]["slots"] == 3
    # a name-only host keeps the formula slots
    assert named[0]["slots"] == 1
