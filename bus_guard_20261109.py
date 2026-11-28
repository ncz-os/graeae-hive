"""Tests must never reach a production bus or database (2026-11-09 order).

A contract/characterisation suite registered five ``urn:agent:zeroclaw:contract:*``
agents (fixed 2027 test-fixture heartbeat) straight into the LIVE registry: its
repository backend resolved a production DSN and wrote there without any bus in
the way. The suite's target rules, used by ``conftest.py`` (session sqlite
forcing + a socket-level connection guard) and by the persistence contract
fixtures (per-backend DSN refusal):

* the HTTP bus is allowed only on a loopback address, or not at all;
* a database is allowed only on a loopback server or as a tmp sqlite app.

Anything else is refused: a connection attempt raises, the suite does not run
against it. ``violations()`` reports what a raw environment would refuse (the
fleet declarations legitimately NAME the live addresses for string assertions;
the guards stop anything from ever connecting to them).
"""

from __future__ import annotations

import os
import re
import socket

#: Environment variables naming the HTTP bus a client would call.
BUS_URL_ENVS = ("HIVE_URL", "HIVE_BUS_URL", "HIVE_BASE_URL", "AGENT_BUS_URL")

#: Environment variables naming a database backend DSN the persistence suite
#: would open (the names ``hive.persistence.factory`` reads).
DSN_ENVS = (
    "POSTGRES_DSN", "HIVE_PG_DSN", "MYSQL_DSN", "MARIADB_DSN",
    "ORACLE_DSN", "DB2_DSN", "HIVE_DB2_DSN",
)

#: The factory default: the bus host's SHARED sqlite file. Never a test target.
PRODUCTION_SQLITE_DEFAULT = "/srv/agent-bus/agents.db"

LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1", "[::1]", "0:0:0:0:0:0:0:1", "0.0.0.0"})

_SCHEME_HOST = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.\-]*://(?:[^@/\s]*@)?(\[[^\]]+\]|[^:/\s]+)")
# HOST=/HOSTNAME=/SERVER= keyword styles (ODBC, libpq, db2cli)
_ODBC_HOST = re.compile(r"(?i)\b(?:HOSTNAME|HOST|SERVER)\s*=\s*([^;,\s]+)")
_ORACLE_HOST = re.compile(r"@(\[[^\]]+\]|[^:/\s]+)")
_BARE_HOSTPORT = re.compile(r"^(?:\[[^\]]+\]|[^:/\s]+):\d+$")


def host_of(value: str) -> str | None:
    """The host a DSN/URL names, or None when it names no host (a sqlite file)."""
    value = value.strip()
    if not value:
        return None
    if value.startswith("sqlite:") or ("/" in value and "://" not in value and "@" not in value and "=" not in value):
        return None
    m = _SCHEME_HOST.match(value)
    if m:
        host = m.group(1)
        return None if host.lower() in {"", "sqlite"} else host
    m = _ODBC_HOST.search(value)
    if m:
        return m.group(1)
    m = _ORACLE_HOST.search(value)
    if m:
        return m.group(1)
    m = _BARE_HOSTPORT.match(value)
    if m:
        return value.rsplit(":", 1)[0]
    return None


def is_loopback(host: str | None) -> bool:
    return host is not None and host.lower() in LOOPBACK_HOSTS


def addr_is_loopback(sockaddr) -> bool:
    """True for AF_UNIX / loopback TCP endpoints, False for anything routable."""
    if isinstance(sockaddr, (str, bytes)):
        return True  # AF_UNIX: a filesystem socket, never the LAN
    if not isinstance(sockaddr, tuple) or not sockaddr:
        return False
    host = sockaddr[0]
    if not isinstance(host, str):
        return False
    if host.lower() in LOOPBACK_HOSTS:
        return True
    # 127.0.0.0/8 and ::1 forms
    return host.startswith("127.") or host in {"::1", "[::1]"}


def violations(env: dict | None = None) -> list[str]:
    """What a raw environment would refuse (empty = every configured target is local)."""
    env = os.environ if env is None else env
    bad: list[str] = []
    for var in BUS_URL_ENVS:
        raw = env.get(var)
        if not raw:
            continue
        host = host_of(raw)
        if not is_loopback(host):
            bad.append(f"{var}={raw!r} names bus host {host!r}: tests may only target a loopback bus")
    for var in DSN_ENVS:
        raw = env.get(var)
        if not raw:
            continue
        host = host_of(raw)
        if host is None:
            continue  # a sqlite file: the tmp-sqlite-app target
        if not is_loopback(host):
            bad.append(f"{var} points at host {host!r}: tests may only open a loopback server or a sqlite file")
    return bad


def dsn_violation(var: str, raw: str) -> str | None:
    """Refusal reason for one configured backend DSN (None = local, allowed)."""
    host = host_of(raw)
    if host is None:
        return None  # a sqlite file: the tmp-sqlite-app target (same rule as violations())
    if is_loopback(host):
        return None
    return (
        f"refusing to open {var} (host {host!r}): tests may only run against a "
        "loopback server or a tmp sqlite app (ssh -L the server to localhost)"
    )


class ConnectionGuard:
    """Refuses every non-loopback TCP connect from inside the test process.

    Sits BELOW the urllib shim in conftest.py (which fakes non-loopback reads
    and refuses writes): any other client -- httpx, aiohttp, a DB driver, a raw
    socket -- raises here instead of reaching the production bus or database.
    """

    def __init__(self):
        self.refused: list[str] = []

    def _refuse(self, sockaddr, kind: str):
        if addr_is_loopback(sockaddr):
            return None
        # the same wording as the fixture's teardown pytest.fail: whichever of
        # the two lands in the report, it names the accidental connect clearly
        msg = f"test tried to CONNECT to a non-local target (refused): {sockaddr!r}"
        self.refused.append(f"{kind} {sockaddr!r}")
        raise OSError(msg)

    def install(self, monkeypatch) -> "ConnectionGuard":
        real_connect = socket.socket.connect
        real_connect_ex = socket.socket.connect_ex
        real_create_connection = socket.create_connection

        def connect(sock, sockaddr, *args, **kwargs):
            self._refuse(sockaddr, "connect")
            return real_connect(sock, sockaddr, *args, **kwargs)

        def connect_ex(sock, sockaddr, *args, **kwargs):
            self._refuse(sockaddr, "connect_ex")
            return real_connect_ex(sock, sockaddr, *args, **kwargs)

        def create_connection(address, *args, **kwargs):
            self._refuse(address, "create_connection")
            return real_create_connection(address, *args, **kwargs)

        monkeypatch.setattr(socket.socket, "connect", connect)
        monkeypatch.setattr(socket.socket, "connect_ex", connect_ex)
        monkeypatch.setattr(socket, "create_connection", create_connection)
        return self
