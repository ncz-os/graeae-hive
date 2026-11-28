"""The suite must be unable to reach a production bus or database (2026-11-09).

Pins bus_guard_20261109.py + conftest.py (the session guard): the sqlite target
is forced to a tmp sqlite app, and every non-loopback TCP connect from inside the
process is refused whatever client library makes it. This is the fix for the
five urn:agent:zeroclaw:contract:* phantom agents a contract suite registered
into the live registry (fixed 2027 fixture heartbeat, no bus in the way).
"""

from __future__ import annotations

import importlib.util
import os
import socket
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import bus_guard_20261109 as bg  # noqa: E402


def _root_conftest():
    """Load conftest.py by path: 'import conftest' collides with the nested
    conftest files pytest already imported under that name."""
    spec = importlib.util.spec_from_file_location("lt_root_conftest", ROOT / "conftest.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _fake_config():
    return types.SimpleNamespace(
        addinivalue_line=lambda *a, **k: None,
        add_cleanup=lambda *a, **k: None,
    )


class TestHostOf:
    def test_url_host(self):
        assert bg.host_of("http://192.0.2.10:5005") == "192.0.2.10"

    def test_postgres_url_host(self):
        assert bg.host_of("postgresql://user:pass@dbhost.example:5432/x") == "dbhost.example"

    def test_oracle_ezconnect_host(self):
        assert bg.host_of("scott/tiger@dbhost.example:1521/ORCLPDB1") == "dbhost.example"

    def test_odbc_hostname(self):
        assert bg.host_of("DATABASE=SAMPLE;HOSTNAME=dbhost.example;PORT=50000") == "dbhost.example"

    def test_odbc_host_keyword(self):
        assert bg.host_of("DATABASE=SAMPLE;HOST=dbhost.example;PORT=50000") == "dbhost.example"

    def test_odbc_server_keyword(self):
        assert bg.host_of("DRIVER=x;SERVER=dbhost.example;UID=u") == "dbhost.example"

    def test_libpq_keyword_string(self):
        assert bg.host_of("dbname=hive host=dbhost.example port=5432") == "dbhost.example"

    def test_bare_host_port(self):
        assert bg.host_of("dbhost.example:5432") == "dbhost.example"

    def test_sqlite_path_names_no_host(self):
        assert bg.host_of("/var/tmp/contract.db") is None

    def test_keyword_dsn_with_remote_host_is_refused(self):
        bad = bg.violations({"POSTGRES_DSN": "dbname=hive host=192.0.2.10"})
        assert len(bad) == 1 and "POSTGRES_DSN" in bad[0]

    def test_sqlite_url_names_no_host(self):
        assert bg.host_of("sqlite:////tmp/contract.db") is None


class TestViolations:
    def test_clean_environment_is_empty(self):
        assert bg.violations({}) == []

    def test_remote_bus_url_is_refused(self):
        bad = bg.violations({"HIVE_URL": "http://192.0.2.10:5005"})
        assert len(bad) == 1 and "HIVE_URL" in bad[0]

    def test_loopback_bus_url_is_allowed(self):
        assert bg.violations({"HIVE_URL": "http://127.0.0.1:5005"}) == []
        assert bg.violations({"HIVE_URL": "http://localhost:5005"}) == []

    def test_remote_dsn_is_refused(self):
        assert bg.violations({"POSTGRES_DSN": "postgresql://u:p@192.0.2.10:5432/hive"})

    def test_remote_oracle_dsn_is_refused(self):
        assert bg.violations({"ORACLE_DSN": "u/p@192.0.2.10:1521/ORCLPDB1"})

    def test_loopback_dsn_is_allowed(self):
        assert bg.violations({"POSTGRES_DSN": "postgresql://u:p@127.0.0.1:5432/hive"}) == []

    def test_sqlite_dsn_is_allowed(self):
        assert bg.violations({"ORACLE_DSN": "/tmp/scratch.db"}) == []

    def test_every_dsn_env_is_covered(self):
        for var in bg.DSN_ENVS:
            assert bg.violations({var: "u/p@192.0.2.10:9/x"}) != [], var

    def test_dsn_violation_names_the_refusal(self):
        msg = bg.dsn_violation("ORACLE_DSN", "u/p@192.0.2.10:1521/ORCL")
        assert msg and "refusing to open ORACLE_DSN" in msg
        assert bg.dsn_violation("ORACLE_DSN", "u/p@127.0.0.1:1521/ORCL") is None

    def test_dsn_violation_and_violations_agree_on_sqlite_files(self):
        # review finding (muse medium): the two entry points must share one rule
        for raw in ("/tmp/scratch.db", "sqlite:////tmp/scratch.db"):
            assert bg.dsn_violation("ORACLE_DSN", raw) is None
            assert bg.violations({"ORACLE_DSN": raw}) == []


class TestTmpSqliteForcing:
    def test_configure_forces_a_tmp_sqlite_app_when_unset(self, monkeypatch):
        monkeypatch.delenv("AGENT_BUS_DB", raising=False)
        _root_conftest().pytest_configure(_fake_config())
        forced = os.environ["AGENT_BUS_DB"]
        assert forced != bg.PRODUCTION_SQLITE_DEFAULT
        assert "hive-test-db-" in forced and forced.endswith("agents.db")

    def test_configure_replaces_the_shared_production_default(self, monkeypatch):
        monkeypatch.setenv("AGENT_BUS_DB", bg.PRODUCTION_SQLITE_DEFAULT)
        _root_conftest().pytest_configure(_fake_config())
        assert os.environ["AGENT_BUS_DB"] != bg.PRODUCTION_SQLITE_DEFAULT

    def test_configure_keeps_an_explicit_local_db(self, monkeypatch):
        monkeypatch.setenv("AGENT_BUS_DB", "/tmp/myown-scratch.db")
        _root_conftest().pytest_configure(_fake_config())
        assert os.environ["AGENT_BUS_DB"] == "/tmp/myown-scratch.db"


class TestConnectionGuard:
    def test_refuses_a_nonlocal_connect(self, monkeypatch):
        guard = bg.ConnectionGuard().install(monkeypatch)
        with pytest.raises(OSError, match="refused"):
            socket.socket().connect(("192.0.2.10", 80))
        assert guard.refused

    def test_refuses_a_nonlocal_connect_ex(self, monkeypatch):
        bg.ConnectionGuard().install(monkeypatch)
        with pytest.raises(OSError, match="refused"):
            socket.socket().connect_ex(("192.0.2.10", 80))

    def test_refuses_a_nonlocal_create_connection(self, monkeypatch):
        bg.ConnectionGuard().install(monkeypatch)
        with pytest.raises(OSError, match="refused"):
            socket.create_connection(("192.0.2.10", 80), timeout=1)

    def test_allows_loopback_and_unix(self, monkeypatch):
        guard = bg.ConnectionGuard().install(monkeypatch)
        guard._refuse(("127.0.0.1", 80), "connect")  # must not raise
        guard._refuse("/tmp/any.sock", "connect")  # AF_UNIX: must not raise

    def test_addr_predicate(self):
        assert bg.addr_is_loopback(("127.0.0.1", 80))
        assert bg.addr_is_loopback(("localhost", 80))
        assert bg.addr_is_loopback("::1")
        assert not bg.addr_is_loopback(("192.0.2.10", 80))
        assert not bg.addr_is_loopback(("hive-test-bus.invalid", 80))


class TestRootConftestWiring:
    def test_root_conftest_installs_the_guard_and_the_marker(self):
        mod = _root_conftest()
        assert hasattr(mod, "_no_nonlocal_tcp")
        assert hasattr(mod, "pytest_configure")

    def test_teardown_check_fires_when_a_test_swallows_the_refusal(self):
        # review finding (nemotron high) claimed the fixture's pytest.fail can
        # never run because "yield never completes"; this pins the truth: the
        # post-yield check runs at teardown even when the test body raises, and
        # it fires the clear message for a swallowed refusal.
        mod = _root_conftest()
        mp = pytest.MonkeyPatch()
        req = types.SimpleNamespace(node=types.SimpleNamespace(get_closest_marker=lambda name: None))
        gen = mod._no_nonlocal_tcp.__wrapped__(mp, req)
        next(gen)  # setup: installs the connection guard
        try:
            with pytest.raises(OSError, match="refused"):
                socket.socket().connect(("192.0.2.10", 80))
            with pytest.raises(pytest.fail.Exception, match="test tried to CONNECT"):
                next(gen)  # teardown: the clear pytest.fail
        finally:
            mp.undo()

    def test_teardown_allows_a_marked_refusal(self):
        mod = _root_conftest()
        mp = pytest.MonkeyPatch()
        marker = types.SimpleNamespace(name="refused_network_expected")
        req = types.SimpleNamespace(node=types.SimpleNamespace(get_closest_marker=lambda name: marker))
        gen = mod._no_nonlocal_tcp.__wrapped__(mp, req)
        next(gen)
        try:
            with pytest.raises(OSError):
                socket.socket().connect(("192.0.2.10", 80))
            with pytest.raises(StopIteration):
                next(gen)  # teardown completes silently: the marker allows it
        finally:
            mp.undo()
