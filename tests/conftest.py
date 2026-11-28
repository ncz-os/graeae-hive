"""Collection-time locality guard for tests (2026-11-09 12:10Z phantom-agent order).

A contract/characterisation test registered phantom agents against the LIVE
production bus: ``HIVE_URL`` leaked into the test environment and the
persistence-contract suite wrote fixture-NOW rows through whatever ``ORACLE_DSN``
named -- the production Oracle schema. Make it impossible by default:

* ``HIVE_URL`` must be local (127.0.0.1 / localhost / ::1), a reserved
  ``.invalid`` name (RFC 6761 -- never resolves; the suite's dead-bus
  convention), or unset -- hard refusal for anything that could actually
  resolve. An in-process app (tmp sqlite / TestClient) needs no HIVE_URL at
  all, so the ordinary test run is unaffected.
* Database DSNs (``ORACLE_DSN`` and friends) must be local or unset, unless the
  caller explicitly sets ``HIVE_TEST_ALLOW_REMOTE=1`` -- the documented escape
  hatch for an intentional live run (e.g. the read-only Oracle deploy-bar parity
  test, which must run against the production schema but only ever SELECTs).

The refusal happens in ``pytest_configure`` -- before any test runs -- so a
leaked production URL aborts the whole run instead of silently touching the bus.
Pinned by tests/test_bus_locality_guard_20261109.py.
"""

from __future__ import annotations

import os

import pytest

LOCAL_HOSTS = {"127.0.0.1", "localhost", "::1", "[::1]"}

#: database DSN environment variables (the hive persistence factory's own names)
DSN_ENVS = (
    "ORACLE_DSN",
    "POSTGRES_DSN",
    "HIVE_PG_DSN",
    "MYSQL_DSN",
    "MARIADB_DSN",
    "DB2_DSN",
    "HIVE_DB2_DSN",
)

#: explicit opt-in for a deliberate live READ-ONLY run against a remote target
ALLOW_REMOTE_ENV = "HIVE_TEST_ALLOW_REMOTE"


def _hostname(target: str) -> str:
    """The host part of a URL or DSN (``scheme://user:pass@host:port/db``)."""
    value = target.strip()
    if not value:
        return ""
    if "://" in value:
        from urllib.parse import urlparse

        return (urlparse(value).hostname or "").lower()
    # scheme-less DSN forms: [user[:pass]@]host[:port]/db  (sqlite paths land in
    # the empty-host bucket below and are always allowed)
    no_creds = value.rsplit("@", 1)[-1]
    return no_creds.split(":")[0].split("/")[0].lower()


def _is_allowed_host(host: str) -> bool:
    """Local, or a reserved ``.invalid`` name (RFC 6761 -- DNS never resolves
    it, so the dead-bus convention cannot dial anything)."""
    return host in LOCAL_HOSTS or host.endswith(".invalid")


def pytest_configure(config):  # noqa: ARG001 - pytest hook signature
    hive_url = os.environ.get("HIVE_URL", "").strip()
    if hive_url and not _is_allowed_host(_hostname(hive_url)):
        raise pytest.UsageError(
            f"tests refuse to run against a non-local HIVE_URL ({hive_url}): a test "
            "must never touch the production bus. Unset HIVE_URL (in-process app / "
            "tmp sqlite needs none) or point it at 127.0.0.1 / a .invalid dead name."
        )
    if os.environ.get(ALLOW_REMOTE_ENV):
        return
    for var in DSN_ENVS:
        value = os.environ.get(var, "").strip()
        if value and not _is_allowed_host(_hostname(value)):
            raise pytest.UsageError(
                f"tests refuse to run against a non-local {var} ({value}): the test "
                "suites include write-path scenarios and must not hit a production "
                f"database. Unset {var}, use a local server, or set "
                f"{ALLOW_REMOTE_ENV}=1 for a deliberate live READ-ONLY run."
            )
