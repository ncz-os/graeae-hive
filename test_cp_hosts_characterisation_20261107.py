"""Characterisation tests for ``hive/bus/routers/cp_hosts.py`` (``GET /v1/cp/hosts``).

The module has two public functions and one route:

* :func:`hive.bus.routers.cp_hosts.read_roster` -- one ``agents`` read that
  splits the fleet into the watcher half (``{host: caps}``: system agents that
  heartbeated inside the window, newest first) and the worker half
  (``{host: online worker count}``: hosts with any fresh agent, count of the
  ones still online within ``ONLINE_WORKER_S``).
* :func:`hive.bus.routers.cp_hosts.sync_host_caps` -- rebuild the
  ``host_caps`` table on a control-plane connection: roster read through the
  bus repository, ledger read through the CP connection, one upsert per merged
  row (the ledger columns survive a refresh).
* the ``/v1/cp/hosts`` route -- refresh-or-read and the JSON envelope
  (``count``/``placer_mode``/``caps_file``/``hosts`` sorted by host).

Everything runs on doubles and temp files (no network): a bus double (an
``aiosqlite`` file behind ``hive_repo()``) and the real file-store opener
(``hive.cp.store._open_cp_db``) behind a pinned ``cp_connection``.  Both are
monkeypatched per test, so no live environment is needed.

Pinned defects (xfail strict):

* ``test_route_null_host_row_crashes_the_sort`` -- a stored row with a NULL
  host 500s the endpoint (``sorted`` compares None with str).
* ``test_route_backend_outage_propagates_to_caller`` -- a bus outage during
  the roster read raises and 500s; the route has no catch/fallback.  (Pinned
  as xfail so the pin flips loudly if a guard ever lands.)
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
from contextlib import asynccontextmanager
from pathlib import Path

import pytest

from hive.bus.routers import cp_hosts
from hive.cp import host_caps as _hc
from hive.cp import store as _store
from hive.persistence import _sqlite_async

NOW = 1.8e12  # far from the 86400.0 / 10-year windows, so the pins are exact
DAY = 86_400.0


# --------------------------------------------------------------------- doubles


def _file_store(path: str):
    """A ``cp_connection`` replacement that always opens the file store.

    ``cp_connection`` decides the store location from the environment at call
    time; pinning it keeps every test on its own temp file regardless of the
    ambient ``HIVE_BACKEND``/``HIVE_CP_DB``.
    """

    @asynccontextmanager
    async def _conn(environ=None):
        conn = await _store._open_cp_db(path)
        try:
            yield conn
        finally:
            await conn.close()

    return _conn


def seed_bus(path: Path, agents: list[dict]) -> None:
    """Create and fill the ``agents`` table the roster read expects.

    Each agent dict: ``urn`` (required); ``kind`` (default ``worker``);
    ``host``; ``session``; ``status`` (default ``online``); ``hb`` (default
    NOW); ``meta`` -- the metadata column verbatim (JSON text or None).
    """
    conn = sqlite3.connect(path)
    try:
        conn.execute("DROP TABLE IF EXISTS agents")
        conn.execute(
            "CREATE TABLE agents (urn TEXT PRIMARY KEY, kind TEXT, host TEXT, session_id TEXT, "
            "status TEXT, last_heartbeat REAL, metadata TEXT)"
        )
        for agent in agents:
            conn.execute(
                "INSERT INTO agents (urn, kind, host, session_id, status, last_heartbeat, metadata) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    agent["urn"],
                    agent.get("kind", "worker"),
                    agent.get("host"),
                    agent.get("session", "s1"),
                    agent.get("status", "online"),
                    agent.get("hb", NOW),
                    agent.get("meta"),
                ),
            )
        conn.commit()
    finally:
        conn.close()


def _watcher_meta(specs: dict) -> str:
    """The legacy metadata wrapper the roster read honours: ``{"specs": ...}``."""
    return json.dumps({"specs": specs})


def _pin_bus(monkeypatch, path: Path, agents: list[dict] | None) -> None:
    """Seed a bus file and point the router's ``hive_repo`` at it."""
    if agents is not None:
        seed_bus(path, agents)
    monkeypatch.setattr(cp_hosts, "hive_repo", lambda: _BusRepo(str(path)))


class _BusRepo:
    """A bus repository double: the ``agents`` table on an aiosqlite file."""

    def __init__(self, path: str):
        self.path = path

    @asynccontextmanager
    async def connection(self):
        conn = await _sqlite_async.connect(self.path)
        try:
            yield conn
        finally:
            await conn.close()


class _DeadBusRepo:
    """A bus whose connection raises (a backend outage).

    ``connection`` is a plain async method that raises before it returns an
    awaitable/context manager.  The production read is
    ``async with hive_repo().connection() as db:`` -- when ``connection`` is
    an ordinary ``async def``, calling it returns a coroutine, and ``async
    with`` on a coroutine raises ``TypeError`` ("does not support the
    asynchronous context manager protocol") with a ``RuntimeWarning`` that
    the coroutine was never awaited.  That is the observable current
    behaviour for a bus outage at the repository boundary: a 500, not a
    clean RuntimeError, and no fallback.

    (An ``@asynccontextmanager`` generator double would be wrong: the
    generator body does not start until ``__aenter__`` is awaited, and
    ``async with`` on a not-yet-entered context manager also raises
    TypeError -- but it would hide the "never awaited" warning, so the plain
    method is the honest shape.)
    """

    async def connection(self):
        raise RuntimeError("bus backend unavailable")


def _route_env(tmp_path: Path, monkeypatch) -> None:
    """Pin the route's collaborators: file-store CP, no caps file, placer off."""
    monkeypatch.setattr(cp_hosts, "cp_connection", _file_store(str(tmp_path / "cp.db")))
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    monkeypatch.delenv("HIVE_LOOP_PLACER_MODE", raising=False)


# ----------------------------------------------------------------- read_roster


def _roster(tmp_path: Path, agents: list[dict], monkeypatch, *, stale_after_s: float = DAY):
    path = tmp_path / "agents.db"
    _pin_bus(monkeypatch, path, agents)
    return asyncio.run(cp_hosts.read_roster(NOW, stale_after_s=stale_after_s))


def test_read_roster_normal_split(tmp_path, monkeypatch):
    """Fresh watcher -> the caps dict; fresh online workers -> their count."""
    watcher_rows, worker_hosts = _roster(
        tmp_path,
        [
            # the legacy wrapper the roster read honours
            {
                "urn": "u:sys:pi1",
                "kind": "system",
                "host": "pi1",
                "meta": _watcher_meta(
                    {"arch": "aarch64", "cpu_threads": 4, "ram_gb": 8, "gpus": [{"vendor": "nvidia", "name": "H100"}]}
                ),
            },
            {"urn": "u:wk:argos:1", "host": "argos", "session": "w1"},
            {"urn": "u:wk:argos:2", "host": "argos", "session": "w2"},
        ],
        monkeypatch,
    )
    assert set(watcher_rows) == {"pi1"}
    caps = watcher_rows["pi1"]
    assert caps["arch"] == "arm64" and caps["cores"] == 4 and caps["ram_gb"] == 8.0
    assert caps["gpu"] == "nvidia" and caps["npu"] is None
    assert caps["source"] == "watcher" and caps["watcher_urn"] == "u:sys:pi1"
    assert worker_hosts == {"argos": 2}


def test_read_roster_flat_specs_degrade_to_defaults(tmp_path, monkeypatch):
    """DEFECT (pinned): a specs dict posted flat under metadata (no "specs"
    wrapper) is silently dropped -- the host degrades to amd64/1 core/0 ram.

    The watcher's own docstring (hive/cp/host_caps.py) says the caps come from
    the watcher's ``metadata.specs``; the roster read only honours the wrapper
    ``meta["specs"]``, so a flat payload (what ``caps_from_watcher`` would
    happily parse) is ignored. Pinned 2026-11-07 -- if the guard ever learns
    to read the flat form, this test fails and the pin is stale.
    """
    watcher_rows, _ = _roster(
        tmp_path,
        [
            {
                "urn": "u:sys:pi1",
                "kind": "system",
                "host": "pi1",
                "meta": json.dumps({"arch": "aarch64", "cpu_threads": 4, "ram_gb": 8}),
            },
        ],
        monkeypatch,
    )
    caps = watcher_rows["pi1"]
    assert caps["arch"] == "amd64" and caps["cores"] == 1 and caps["ram_gb"] == 0.0
    assert caps["source"] == "watcher"


def test_read_roster_worker_only_hosts_are_known_with_zero(tmp_path, monkeypatch):
    """A host whose workers are all offline/stale is still a host: count 0."""
    _, worker_hosts = _roster(
        tmp_path,
        [
            {"urn": "u:wk:hydra:9", "host": "hydra", "session": "w9", "hb": NOW - 10_000},
            {"urn": "u:wk:hydra:8", "host": "hydra", "session": "w8", "status": "offline"},
        ],
        monkeypatch,
    )
    assert worker_hosts == {"hydra": 0}


def test_read_roster_stale_window_filters_everything(tmp_path, monkeypatch):
    """No agent inside ``stale_after_s`` -> both halves empty."""
    watcher_rows, worker_hosts = _roster(
        tmp_path,
        [
            {
                "urn": "u:sys:pi1",
                "kind": "system",
                "host": "pi1",
                "hb": NOW - DAY - 1,
                "meta": _watcher_meta({"arch": "x86_64"}),
            },
            {"urn": "u:wk:argos:1", "host": "argos", "hb": NOW - DAY - 1},
        ],
        monkeypatch,
    )
    assert watcher_rows == {} and worker_hosts == {}


def test_read_roster_null_host_and_null_heartbeat_are_dropped(tmp_path, monkeypatch):
    """``host IS NULL`` / ``last_heartbeat IS NULL`` rows are never hosts."""
    watcher_rows, worker_hosts = _roster(
        tmp_path,
        [
            {"urn": "u:wk:none:1", "host": None},
            {"urn": "u:wk:nullhb:1", "host": "argos", "hb": None},
            {"urn": "u:sys:nullhost", "kind": "system", "host": None, "meta": _watcher_meta({"arch": "amd64"})},
        ],
        monkeypatch,
    )
    assert watcher_rows == {} and worker_hosts == {}


def test_read_roster_duplicate_system_watchers_newest_first(tmp_path, monkeypatch):
    """Two system agents on one host: the newest heartbeat's specs win."""
    watcher_rows, _ = _roster(
        tmp_path,
        [
            {
                "urn": "u:sys:old",
                "kind": "system",
                "host": "pi1",
                "session": "s1",
                "hb": NOW - 500,
                "meta": _watcher_meta({"arch": "x86_64", "cpu_threads": 2}),
            },
            {
                "urn": "u:sys:new",
                "kind": "system",
                "host": "pi1",
                "session": "s2",
                "meta": _watcher_meta({"arch": "aarch64", "cpu_threads": 16}),
            },
        ],
        monkeypatch,
    )
    assert watcher_rows["pi1"]["watcher_urn"] == "u:sys:new"
    assert watcher_rows["pi1"]["cores"] == 16 and watcher_rows["pi1"]["arch"] == "arm64"


def test_read_roster_malformed_metadata_is_not_fatal(tmp_path, monkeypatch):
    """Junk metadata degrades to empty caps (amd64/1 core/0 ram), not an error."""
    watcher_rows, _ = _roster(
        tmp_path,
        [
            {"urn": "u:sys:h1", "kind": "system", "host": "h1", "meta": "{not json"},
            {"urn": "u:sys:h2", "kind": "system", "host": "h2", "meta": None},
            # "specs" present but not a Mapping: the guard drops it
            {"urn": "u:sys:h3", "kind": "system", "host": "h3", "meta": json.dumps({"specs": "not-a-dict"})},
            # metadata is a JSON list: not a Mapping at all
            {"urn": "u:sys:h4", "kind": "system", "host": "h4", "meta": json.dumps(["not", "a", "dict"])},
            # metadata is a Mapping without the "specs" key
            {"urn": "u:sys:h5", "kind": "system", "host": "h5", "meta": json.dumps({"no_specs_key": 1})},
        ],
        monkeypatch,
    )
    assert set(watcher_rows) == {"h1", "h2", "h3", "h4", "h5"}
    for host, caps in watcher_rows.items():
        assert caps["arch"] == "amd64" and caps["cores"] == 1 and caps["ram_gb"] == 0.0, host


def test_read_roster_non_online_status_not_counted(tmp_path, monkeypatch):
    """A freshly heartbeated ``idle`` worker is known, not counted."""
    _, worker_hosts = _roster(tmp_path, [{"urn": "u:wk:idle:1", "host": "argos", "status": "idle"}], monkeypatch)
    assert worker_hosts == {"argos": 0}


def test_read_roster_stale_worker_not_counted(tmp_path, monkeypatch):
    """Heartbeat older than ``ONLINE_WORKER_S`` -> the host is known, count 0."""
    _, worker_hosts = _roster(
        tmp_path, [{"urn": "u:wk:old:1", "host": "argos", "hb": NOW - _hc.ONLINE_WORKER_S - 1}], monkeypatch
    )
    assert worker_hosts == {"argos": 0}


def test_read_roster_empty_table(tmp_path, monkeypatch):
    watcher_rows, worker_hosts = _roster(tmp_path, [], monkeypatch)
    assert watcher_rows == {} and worker_hosts == {}


def test_read_roster_backend_outage_propagates(tmp_path, monkeypatch):
    """A bus outage at the repository boundary surfaces as-is: the route has
    no fallback.  Pinned: with a repository whose ``connection`` is an
    ordinary ``async def``, the production read
    (``async with hive_repo().connection() as db:``) raises ``TypeError`` on
    the never-awaited coroutine -- a 500 either way, but the exact error
    shape is pinned here."""
    _pin_bus(monkeypatch, tmp_path / "agents.db", [])
    monkeypatch.setattr(cp_hosts, "hive_repo", lambda: _DeadBusRepo())
    with pytest.raises(TypeError, match="asynchronous context manager protocol"):
        with pytest.warns(RuntimeWarning, match="was never awaited"):
            asyncio.run(cp_hosts.read_roster(NOW, stale_after_s=DAY))


# ------------------------------------------------------------ sync_host_caps


def _synced(tmp_path: Path, monkeypatch, agents: list[dict], **kwargs) -> list[dict]:
    """Run ``sync_host_caps`` on the file store with a seeded bus.

    The connection handed to ``sync_host_caps`` is the SAME one the file store
    holds, so a follow-up refresh in the test body sees the committed rows.
    """
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _pin_bus(monkeypatch, tmp_path / "agents.db", agents)
    conn = asyncio.run(_store._open_cp_db(str(tmp_path / "cp.db")))
    try:
        kwargs.setdefault("caps_file", None)
        return asyncio.run(cp_hosts.sync_host_caps(conn, now=NOW, stale_after_s=DAY, **kwargs))
    finally:
        asyncio.run(conn.close())


def test_sync_host_caps_inserts_rows(tmp_path, monkeypatch):
    rows = _synced(
        tmp_path,
        monkeypatch,
        [
            {
                "urn": "u:sys:pi1",
                "kind": "system",
                "host": "pi1",
                "meta": _watcher_meta({"arch": "aarch64", "cpu_threads": 8, "ram_gb": 16}),
            },
            {"urn": "u:wk:argos:1", "host": "argos", "session": "w1"},
        ],
    )
    by = {r["host"]: r for r in rows}
    assert set(by) == {"pi1", "argos"}
    assert by["pi1"]["arch"] == "arm64" and by["pi1"]["cores"] == 8
    assert by["argos"]["source"] == "default" and by["argos"]["slots"] == 1
    # the ledger columns default to a healthy zero on insert
    assert by["pi1"]["consecutive_failures"] == 0 and by["pi1"]["quarantined_until"] is None


def test_sync_host_caps_upsert_preserves_ledger(tmp_path, monkeypatch):
    """``ON CONFLICT ... DO UPDATE`` skips the two ledger columns."""
    # seed the row with a plain sync (the file store is the only store in
    # play: _open_cp_db directly, no cp_connection env involvement)
    _pin_bus(monkeypatch, tmp_path / "agents.db", [{"urn": "u:wk:argos:1", "host": "argos", "session": "w1"}])
    conn = asyncio.run(_store._open_cp_db(str(tmp_path / "cp.db")))
    try:
        # the first sync must be COMMITTED before the pool manager (a separate
        # connection) can see the row to quarantine
        rows = asyncio.run(cp_hosts.sync_host_caps(conn, now=NOW, caps_file=None, stale_after_s=DAY))
        asyncio.run(conn.commit())
        assert rows[0]["host"] == "argos"
        # place the host in quarantine (the pool manager's columns), then
        # re-sync and check the ledger columns survived the upsert
        asyncio.run(
            conn.execute("UPDATE host_caps SET consecutive_failures=3, quarantined_until=999999.0 WHERE host='argos'")
        )
        asyncio.run(conn.commit())
        rows = asyncio.run(cp_hosts.sync_host_caps(conn, now=NOW, caps_file=None, stale_after_s=DAY))
        assert rows[0]["consecutive_failures"] == 3
        assert rows[0]["quarantined_until"] == 999999.0
        # pinned: state = quarantine only while now < until; at NOW=1.8e12 the
        # 999999.0 expiry is long past, so the row is admitted again
        assert rows[0]["state"] == "admitted"
    finally:
        asyncio.run(conn.close())


def test_sync_host_caps_caps_file_override(tmp_path, monkeypatch):
    """The capability file is reread on every sync (classes/temporary/slots)."""
    caps = tmp_path / "caps.json"
    caps.write_text(json.dumps({"hosts": {"argos": {"classes": ["test"], "temporary": True, "slots": 5}}}))
    rows = _synced(
        tmp_path,
        monkeypatch,
        [{"urn": "u:wk:argos:1", "host": "argos", "session": "w1"}],
        caps_file=str(caps),
    )
    row = rows[0]
    assert row["host"] == "argos"
    assert row["classes"] == ["test"] and row["temporary"] == 1 and row["slots"] == 5


def test_sync_host_caps_missing_caps_file_is_ignored(tmp_path, monkeypatch):
    rows = _synced(
        tmp_path,
        monkeypatch,
        [{"urn": "u:wk:argos:1", "host": "argos", "session": "w1"}],
        caps_file=str(tmp_path / "nope.json"),
    )
    assert rows[0]["host"] == "argos" and rows[0]["source"] == "default"


def test_sync_host_caps_junk_caps_file_is_ignored(tmp_path, monkeypatch):
    bad = tmp_path / "caps.json"
    bad.write_text("{not json")
    rows = _synced(
        tmp_path,
        monkeypatch,
        [{"urn": "u:wk:argos:1", "host": "argos", "session": "w1"}],
        caps_file=str(bad),
    )
    assert rows[0]["host"] == "argos" and rows[0]["source"] == "default"


def test_sync_host_caps_empty_fleet_writes_nothing(tmp_path, monkeypatch):
    assert _synced(tmp_path, monkeypatch, []) == []


# ---------------------------------------------------------------- the route


def _route(tmp_path: Path, monkeypatch, agents: list[dict] | None, **params):
    """``list_cp_hosts`` with the file-store CP and a seeded bus double."""
    _route_env(tmp_path, monkeypatch)
    _pin_bus(monkeypatch, tmp_path / "agents.db", agents)
    return asyncio.run(cp_hosts.list_cp_hosts(**params))


def test_route_refresh_default_shape(tmp_path, monkeypatch):
    out = _route(
        tmp_path,
        monkeypatch,
        [
            {
                "urn": "u:sys:pi1",
                "kind": "system",
                "host": "pi1",
                "meta": _watcher_meta({"arch": "aarch64", "cpu_threads": 4}),
            },
            {"urn": "u:wk:argos:1", "host": "argos", "session": "w1"},
            {"urn": "u:wk:argos:2", "host": "argos", "session": "w2"},
        ],
    )
    assert set(out) == {"count", "placer_mode", "caps_file", "hosts"}
    assert out["count"] == 2
    assert out["placer_mode"] == "off"  # HIVE_LOOP_PLACER_MODE unset
    assert out["caps_file"] is None  # HIVE_HOST_CAPS_FILE unset
    assert [h["host"] for h in out["hosts"]] == ["argos", "pi1"]  # sorted by host
    argos, pi1 = out["hosts"]
    assert argos["slots"] == 2  # two online workers -> two slots
    assert pi1["arch"] == "arm64" and pi1["cores"] == 4
    assert "supported" not in out  # no legacy degrade shape


def test_route_refresh_false_reads_stored_rows(tmp_path, monkeypatch):
    """``refresh=false`` answers from the table without touching the roster."""
    _route(
        tmp_path,
        monkeypatch,
        [{"urn": "u:sys:pi1", "kind": "system", "host": "pi1", "meta": _watcher_meta({"arch": "aarch64"})}],
        refresh=True,
    )
    # replace the bus with a different fleet: the stored row must still be served
    _pin_bus(monkeypatch, tmp_path / "agents.db", [{"urn": "u:wk:hydra:1", "host": "hydra", "session": "w1"}])
    out = asyncio.run(cp_hosts.list_cp_hosts(refresh=False))
    assert [h["host"] for h in out["hosts"]] == ["pi1"]
    assert out["hosts"][0]["arch"] == "arm64"


def test_route_refresh_false_on_empty_table(tmp_path, monkeypatch):
    _route(tmp_path, monkeypatch, [], refresh=False)
    out = asyncio.run(cp_hosts.list_cp_hosts(refresh=False))
    assert out == {"count": 0, "placer_mode": "off", "caps_file": None, "hosts": []}


def test_route_include_stale_uses_ten_year_window(tmp_path, monkeypatch):
    """``include_stale=true`` widens the roster window to a decade (pins the magic).

    The route reads ``time.time()`` for ``now``, so the heartbeat must be
    relative to the wall clock, not the NOW constant (which is far in the
    future and would make every agent look freshly heartbeated).
    """
    import time as _time

    now = _time.time()
    agents = [
        {
            "urn": "u:sys:pi1",
            "kind": "system",
            "host": "pi1",
            "hb": now - 5 * DAY,
            "meta": _watcher_meta({"arch": "amd64"}),
        }
    ]
    # a watcher from 5 days ago is dropped by the default one-day window...
    out_default = _route(tmp_path, monkeypatch, agents)
    assert out_default["count"] == 0 and out_default["hosts"] == []
    # ...and picked up by the ten-year window
    out_stale = _route(tmp_path, monkeypatch, agents, include_stale=True)
    assert out_stale["count"] == 1 and out_stale["hosts"][0]["host"] == "pi1"


def test_route_caps_file_env_is_reported(tmp_path, monkeypatch):
    """``HIVE_HOST_CAPS_FILE`` is read at call time and reported in the envelope."""
    _route_env(tmp_path, monkeypatch)
    _pin_bus(monkeypatch, tmp_path / "agents.db", [])
    caps = tmp_path / "caps.json"
    caps.write_text(json.dumps({"hosts": {"filehost": {"classes": ["model"]}}}))
    monkeypatch.setenv("HIVE_HOST_CAPS_FILE", str(caps))
    out = asyncio.run(cp_hosts.list_cp_hosts())
    assert out["caps_file"] == str(caps)
    assert out["count"] == 1 and out["hosts"][0]["host"] == "filehost"
    # the class alias is normalised on the way in ("model" -> "model-serving")
    assert out["hosts"][0]["classes"] == ["model-serving"] and out["hosts"][0]["source"] == "file"


def test_route_placer_mode_passthrough_and_fallback(tmp_path, monkeypatch):
    _route_env(tmp_path, monkeypatch)
    _pin_bus(monkeypatch, tmp_path / "agents.db", [])
    monkeypatch.setenv("HIVE_LOOP_PLACER_MODE", "dry_run")
    assert asyncio.run(cp_hosts.list_cp_hosts(refresh=False))["placer_mode"] == "dry_run"
    monkeypatch.setenv("HIVE_LOOP_PLACER_MODE", "sideways")
    assert asyncio.run(cp_hosts.list_cp_hosts(refresh=False))["placer_mode"] == "off"
    monkeypatch.setenv("HIVE_LOOP_PLACER_MODE", "live")
    assert asyncio.run(cp_hosts.list_cp_hosts(refresh=False))["placer_mode"] == "live"


@pytest.mark.xfail(
    strict=True,
    reason="DEFECT: a bus outage during the roster read propagates out of "
    "list_cp_hosts (refresh=true) -- no catch, no fallback; the endpoint 500s "
    "(here: TypeError on the never-awaited connection coroutine) instead of "
    "degrading (e.g. serving the stored rows). Pinned 2026-11-07.",
)
def test_route_backend_outage_propagates_to_caller(tmp_path, monkeypatch):
    """Pin: the refresh path has no bus-failure fallback (it 500s)."""
    _route_env(tmp_path, monkeypatch)
    _pin_bus(monkeypatch, tmp_path / "agents.db", [])
    monkeypatch.setattr(cp_hosts, "hive_repo", lambda: _DeadBusRepo())
    with pytest.warns(RuntimeWarning, match="was never awaited"):
        out = asyncio.run(cp_hosts.list_cp_hosts())
    # the behaviour we WANT: degrade to the stored rows
    assert out["count"] == 0


def test_route_refresh_false_survives_a_dead_bus(tmp_path, monkeypatch):
    """``refresh=false`` never touches the bus: it reads the CP table only."""
    _route(
        tmp_path,
        monkeypatch,
        [{"urn": "u:sys:pi1", "kind": "system", "host": "pi1", "meta": _watcher_meta({"arch": "aarch64"})}],
        refresh=True,
    )
    monkeypatch.setattr(cp_hosts, "hive_repo", lambda: _DeadBusRepo())
    out = asyncio.run(cp_hosts.list_cp_hosts(refresh=False))
    assert out["count"] == 1 and out["hosts"][0]["host"] == "pi1"


# ------------------------------------------------------------- pinned defects


@pytest.mark.xfail(
    strict=True,
    reason="DEFECT: a stored host_caps row with a NULL host crashes "
    "list_cp_hosts(refresh=false): sorted(rows, key=r['host']) compares None "
    "with str and raises TypeError -> the endpoint 500s. The DDL puts no "
    "NOT NULL/CHECK on host_caps.host, so the row is insertable. "
    "Pinned 2026-11-07.",
)
def test_route_null_host_row_crashes_the_sort(tmp_path, monkeypatch):
    """Pin: one stored row with ``host IS NULL`` alongside a named row 500s."""
    _route_env(tmp_path, monkeypatch)
    _pin_bus(monkeypatch, tmp_path / "agents.db", [])

    async def seed_rows():
        conn = await _store._open_cp_db(str(tmp_path / "cp.db"))
        try:
            for host in (None, "argos"):
                await conn.execute(
                    "INSERT INTO host_caps (host, arch, cores, ram_gb, temporary, draining, source) "
                    "VALUES (?, 'amd64', 1, 0.0, 0, 0, 'default')",
                    (host,),
                )
            await conn.commit()
        finally:
            await conn.close()

    asyncio.run(seed_rows())
    out = asyncio.run(cp_hosts.list_cp_hosts(refresh=False))
    # the behaviour we WANT (both rows served, None last); the current code
    # raises TypeError before reaching this line.
    assert [h.get("host") for h in out["hosts"]] == [None, "argos"]
