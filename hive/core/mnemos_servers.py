"""Every mnemos server's own status and its federation status, for the dashboard.

Operator order (2026-11-05): "Federation status and mnemos status should show for
all mnemos servers in the hive dashboard". This module is the whole of that:
``GET /v1/mnemos/servers`` (hive/bus/routers/mnemos_servers.py) is a thin route
over :func:`snapshot`, which reads the server list and probes each server.

The server list is operator data, never source: ``HIVE_MNEMOS_SERVERS_FILE``
names a JSON or TOML file, and unset it falls back to :data:`DEFAULT_SERVERS`
(the fleet's primary and its replica). The file::

    {"servers": [
      {"name": "pythia",  "base_url": "http://<host>:5002", "role": "primary"},
      {"name": "cyclops", "base_url": "http://<host>:5002", "role": "replica",
       "expected_peer": "pythia"}
    ]}

``role`` is ``primary`` | ``replica`` | ``standby`` (anything else is standby);
``expected_peer`` names the server a replica should be following, which is what
makes a replica's federation health checkable. TOML uses ``[[servers]]`` rows.

Each server is probed for three read-only GETs, all fetched in parallel and each
bounded by ``PER_CALL_TIMEOUT_S``, so ONE hanging server costs one timeout and
never the endpoint's deadline (:data:`ENDPOINT_DEADLINE_S`):

* ``/health`` -- status, version, profile, database_connected, worker states;
* ``/stats``  -- total/native/federated memories and memories_by_peer;
* ``/v1/federation/status`` -- peers (name, enabled, last_sync_at, total_pulled,
  last_error, last_error_at, compat_mode, peer_mnemos_version).

Derived per server: ``state`` (ok | degraded | down | unreachable) with a
``reason``; ``replica_lag`` for a replica (primary total minus replica total,
and a percent); ``version_skew`` when a server's version differs from the
fleet's; and ``peer_errors``. A server that does not answer federation (401, 404,
anything that is not a federation document) reports federation ``unavailable``
-- never an error. Nothing here raises: a fetcher that throws, hangs or returns
garbage degrades to a state with a reason.

Stdlib only (the fetcher is a plain callable), so the module is testable with
fakes and importable on its own.
"""

from __future__ import annotations

import asyncio
import json
import os
import threading
import time
from collections.abc import Callable, Mapping
from pathlib import Path

try:  # Python 3.11+
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - the project requires 3.11+
    tomllib = None  # type: ignore[assignment]

SCHEMA_VERSION = 1

#: Environment variable naming the server-list file. No default path.
SERVERS_FILE_ENV = "HIVE_MNEMOS_SERVERS_FILE"

#: One probe's budget. Short on purpose: a mnemos server answers /health in
#: milliseconds, and the dashboard must not wait on a dead one.
PER_CALL_TIMEOUT_S = 3.0

#: The whole snapshot's deadline. More than one per-call timeout (so a slow
#: server still gets its answer in), well under the panel's polling period.
ENDPOINT_DEADLINE_S = 6.0

#: The documented default pair, used when nothing is configured: the fleet's
#: primary and its replica. These are the ONLY addresses in source -- every
#: other server comes from ``HIVE_MNEMOS_SERVERS_FILE`` (see
#: docs/MNEMOS_SERVERS.md).
DEFAULT_SERVERS: list[dict] = [
    {"name": "pythia", "base_url": "http://192.168.207.67:5002", "role": "primary", "expected_peer": None},
    {"name": "cyclops", "base_url": "http://192.168.207.89:5002", "role": "replica", "expected_peer": "pythia"},
]

ROLES = ("primary", "replica", "standby")

#: A replica whose total is this far behind its primary (memories, or percent)
#: is degraded rather than merely noted.
LAG_DEGRADED_MEMORIES = 1
LAG_DEGRADED_PERCENT = 1.0

STATES = ("ok", "degraded", "down", "unreachable")

#: ``fetcher(url, timeout) -> (status, body)``. ``body`` is the decoded JSON
#: document (any JSON value) or the raw text when it does not parse.
Fetcher = Callable[[str, float], "tuple[int, object]"]


# ── the server list ───────────────────────────────────────────────────────


def servers_file(env: Mapping[str, str] | None = None) -> str:
    """The configured server-list path, or ``""`` when nothing is configured."""
    source = os.environ if env is None else env
    return str(source.get(SERVERS_FILE_ENV) or "").strip()


def _normalize_row(raw: object) -> dict | None:
    """One server row, or None when it names no server or no URL."""
    if not isinstance(raw, Mapping):
        return None
    name = str(raw.get("name") or "").strip()
    base_url = str(raw.get("base_url") or raw.get("url") or "").strip().rstrip("/")
    if not name or not base_url:
        return None
    role = str(raw.get("role") or "primary").strip().lower()
    if role not in ROLES:
        role = "standby"
    peer = str(raw.get("expected_peer") or "").strip() or None
    return {"name": name, "base_url": base_url, "role": role, "expected_peer": peer}


def load_servers(env: Mapping[str, str] | None = None) -> list[dict]:
    """The configured servers, or :data:`DEFAULT_SERVERS` when nothing is set.

    An unreadable or malformed file falls back to the defaults (with a reason in
    the document) rather than an empty panel. A readable file that declares an
    empty list means "no servers" and is honoured.
    """
    path = servers_file(env)
    if not path:
        return [dict(row) for row in DEFAULT_SERVERS]
    file = Path(path).expanduser()
    try:
        raw_bytes = file.read_bytes()
    except OSError:
        return [dict(row) for row in DEFAULT_SERVERS]
    try:
        if file.suffix.lower() == ".toml":
            data = tomllib.loads(raw_bytes.decode("utf-8")) if tomllib else None
        else:
            data = json.loads(raw_bytes)
    except (ValueError, UnicodeDecodeError):
        return [dict(row) for row in DEFAULT_SERVERS]
    rows = data.get("servers") if isinstance(data, Mapping) else None
    if rows is None and isinstance(data, list):
        rows = data
    if not isinstance(rows, list):
        return [dict(row) for row in DEFAULT_SERVERS]
    out: list[dict] = []
    for raw in rows:
        row = _normalize_row(raw)
        if row is not None:
            out.append(row)
    return out


# ── probing ───────────────────────────────────────────────────────────────


async def _call(fetcher: Fetcher, url: str, timeout: float) -> tuple[int, object] | None:
    """One bounded GET. ``None`` when the call failed or outlasted its budget."""
    loop = asyncio.get_running_loop()
    try:
        return await asyncio.wait_for(loop.run_in_executor(None, fetcher, url, timeout), timeout=timeout)
    except asyncio.TimeoutError:  # noqa: UP041 - alias of TimeoutError; spelled per review
        # asyncio.TimeoutError is TimeoutError on 3.11+ (the same class object);
        # named explicitly so the intent survives a future interpreter change
        return None
    except Exception:  # noqa: BLE001 - a probe never raises into the snapshot
        return None


def _doc(body: object) -> Mapping | None:
    """The response as a JSON object, or None (text, a list, a scalar)."""
    if isinstance(body, Mapping):
        return body
    if isinstance(body, bytes | bytearray):
        try:
            body = body.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(body, str):
        try:
            body = json.loads(body)
        except ValueError:
            return None
    return body if isinstance(body, Mapping) else None


def _num(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int | float):
        return float(value)
    try:
        return float(str(value))
    except (TypeError, ValueError):
        return None


def _ts(value: object) -> float | None:
    """An epoch number, or an ISO-8601 string ("2026-11-06T01:25:54+00:00" or "2026-09-18 03:33:45"), as epoch seconds.

    Mnemos reports ``last_sync_at`` as an ISO string; reading it as a number made every
    peer look "last sync never" on the dashboard.
    """
    n = _num(value)
    if n is not None:
        return n
    if not isinstance(value, str) or not value.strip():
        return None
    from datetime import datetime, timezone

    text = value.strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def _int(value: object) -> int | None:
    n = _num(value)
    return None if n is None else int(n)


def _probe_health(body: object) -> dict:
    """The /health document as the panel needs it, or a reason it is unusable."""
    doc = _doc(body)
    if doc is None:
        return {"ok": False, "reason": "health: not a JSON object", "fields": {}}
    workers = doc.get("workers")
    states: dict[str, object] = {}
    if isinstance(workers, Mapping):
        for name, value in list(workers.items())[:24]:
            if isinstance(value, Mapping):
                states[str(name)[:40]] = str(value.get("state") or "")[:40] or None
            else:
                states[str(name)[:40]] = str(value)[:40] or None
    connected = doc.get("database_connected")
    fields = {
        "status": str(doc.get("status") or "")[:40] or None,
        "version": str(doc.get("version") or "")[:40] or None,
        "profile": str(doc.get("profile") or "")[:40] or None,
        "database_connected": connected if isinstance(connected, bool) else None,
        "workers": states,
    }
    return {"ok": True, "reason": "", "fields": fields}


def _probe_stats(body: object) -> dict | None:
    doc = _doc(body)
    if doc is None:
        return None
    by_peer = doc.get("memories_by_peer")
    peers: dict[str, int] = {}
    if isinstance(by_peer, Mapping):
        for name, value in list(by_peer.items())[:24]:
            n = _int(value)
            if n is not None:
                peers[str(name)[:40]] = n
    return {
        "total": _int(doc.get("total_memories")),
        "native": _int(doc.get("native_memories")),
        "federated": _int(doc.get("federated_memories")),
        "by_peer": peers,
    }


def _probe_vault_count(reply: "tuple[int, object] | None") -> int | None:
    """How many memories sit in the secret-vault namespace, or None when the server will not say.

    The vault is never federated unless a peer is explicitly enabled for it, so it is reported
    apart from the other memories: a replica that lacks the vault is not behind. Only the count
    is read; the one returned memory is dropped here and never stored or shown.
    """
    if reply is None or reply[0] != 200:
        return None
    doc = _doc(reply[1])
    return None if doc is None else _int(doc.get("count"))


def _probe_federation(status: int, body: object, now: float) -> dict:
    """The federation document, or ``unavailable`` (401/404/not a document).

    A server that does not answer federation is a normal state of the fleet, not
    a fault: the panel shows "unavailable" and the server is judged on its own
    mnemos health alone.
    """
    if status in (401, 403, 404):
        return {"status": "unavailable", "reason": f"HTTP {status}"}
    if status >= 500 or status != 200:
        return {"status": "error", "reason": f"HTTP {status}"}
    doc = _doc(body)
    if doc is None:
        return {"status": "error", "reason": "not a federation document"}
    raw_peers = doc.get("peers")
    if raw_peers is None and not isinstance(doc.get("enabled"), bool):
        return {"status": "error", "reason": "not a federation document"}
    peers = []
    if isinstance(raw_peers, list):
        for raw in raw_peers[:24]:
            if not isinstance(raw, Mapping):
                continue
            sync = _ts(raw.get("last_sync_at"))
            error_at = _ts(raw.get("last_error_at"))
            peers.append(
                {
                    "name": str(raw.get("name") or "?")[:40],
                    "enabled": raw.get("enabled") if isinstance(raw.get("enabled"), bool) else None,
                    "last_sync_at": sync,
                    "last_sync_age_s": None if sync is None else max(0, int(now - sync)),
                    "total_pulled": _int(raw.get("total_pulled")),
                    "last_error": (str(raw.get("last_error"))[:200] or None) if raw.get("last_error") else None,
                    "last_error_at": error_at,
                    "compat_mode": (str(raw.get("compat_mode"))[:40] or None) if raw.get("compat_mode") else None,
                    "peer_mnemos_version": (str(raw.get("peer_mnemos_version"))[:40] or None)
                    if raw.get("peer_mnemos_version")
                    else None,
                }
            )
    enabled = doc.get("enabled") if isinstance(doc.get("enabled"), bool) else None
    ages = [p["last_sync_age_s"] for p in peers if p["last_sync_age_s"] is not None]
    return {
        "status": "ok",
        "enabled": enabled,
        "peers": peers,
        "last_sync_age_s": min(ages) if ages else None,
    }


def _server_doc(row: dict, health: dict, memories: dict | None, federation: dict | None) -> dict:
    """One server's card: what was asked, what came back, and the state it earns."""
    fields = health["fields"] if health["ok"] else {}
    return {
        "name": row["name"],
        "role": row["role"],
        "base_url": row["base_url"],
        "expected_peer": row.get("expected_peer"),
        "state": "ok",
        "reason": "",
        "version": fields.get("version"),
        "profile": fields.get("profile"),
        "database_connected": fields.get("database_connected"),
        "workers": fields.get("workers") or {},
        "health_status": fields.get("status"),
        "memories": memories,
        "federation": federation,
        "replica_lag": None,
        "version_skew": None,
        "peer_errors": [],
        "_health_ok": health["ok"],
        "_health_reason": health["reason"],
        "_stats_missing": memories is None,
    }


async def _probe_row(fetcher: Fetcher, row: dict, now: float, timeout: float) -> dict:
    base = row["base_url"]
    health_reply, stats_reply, fed_reply, vault_reply = await asyncio.gather(
        _call(fetcher, base + "/health", timeout),
        _call(fetcher, base + "/stats", timeout),
        _call(fetcher, base + "/v1/federation/status", timeout),
        _call(fetcher, base + "/v1/memories?namespace=vault&limit=1", timeout),
    )
    health = {"ok": False, "reason": "health: timeout", "fields": {}}
    status, body = (health_reply if health_reply is not None else (0, None))
    if health_reply is not None:
        if status == 200:
            health = _probe_health(body)
        elif status:
            health = {"ok": False, "reason": f"health: HTTP {status}", "fields": {}}
        else:
            health = {"ok": False, "reason": "health: no answer", "fields": {}}
    memories = None
    if stats_reply is not None and stats_reply[0] == 200:
        memories = _probe_stats(stats_reply[1])
        if memories is not None:
            memories["vault"] = _probe_vault_count(vault_reply)
    federation = None
    if fed_reply is not None and health["ok"]:
        federation = _probe_federation(fed_reply[0], fed_reply[1], now)
    return _server_doc(row, health, memories, federation)


def _common_version(servers: list[dict]) -> str | None:
    """The version most servers report (ties go to the primary/first seen)."""
    counts: dict[str, int] = {}
    for s in servers:
        v = s.get("version")
        if v:
            counts[v] = counts.get(v, 0) + 1
    if not counts:
        return None
    return max(counts, key=lambda v: (counts[v], -list(counts).index(v)))


def _judge(servers: list[dict]) -> None:
    """Derive each server's state and reason, then the fleet verdict."""
    by_name = {s["name"]: s for s in servers}
    # the fleet's version first: a skewed server's card says which way it is off
    version = _common_version(servers)
    for s in servers:
        if version and s.get("version") and s["version"] != version:
            s["version_skew"] = {"expected": version, "actual": s["version"]}
    for s in servers:
        problems: list[str] = []
        health_ok = s.pop("_health_ok", False)
        health_reason = s.pop("_health_reason", "") or "no answer"
        stats_missing = s.pop("_stats_missing", True)
        fed = s.get("federation") or {}
        if not health_ok:
            reason = health_reason
            lowered = reason.lower()
            s["state"] = "unreachable" if ("timeout" in lowered or "no answer" in lowered) else "down"
            s["reason"] = reason
            # a down/unreachable server is not judged on lag or federation
            _peer_errors(s)
            continue
        if s.get("database_connected") is False:
            problems.append("database not connected")
        # a replica's lag against its primary
        peer_name = s.get("expected_peer")
        if s["role"] in ("replica", "standby") and peer_name:
            primary = by_name.get(peer_name)
            total = (s["memories"] or {}).get("total")
            p_total = ((primary or {}).get("memories") or {}).get("total")
            if total is not None and p_total is not None:
                # compare what federates: the vault is counted apart (operator 2026-11-06), so a
                # replica without the vault is not behind by the vault's size
                p_vault = int(((primary or {}).get("memories") or {}).get("vault") or 0)
                r_vault = int((s["memories"] or {}).get("vault") or 0)
                p_open, r_open = int(p_total) - p_vault, int(total) - r_vault
                lag = p_open - r_open
                pct = round(100.0 * lag / p_open, 1) if p_open else 0.0
                s["replica_lag"] = {"memories": lag, "percent": pct, "primary": peer_name, "primary_total": p_total,
                                    "primary_vault": p_vault, "replica_vault": r_vault}
                if abs(pct) >= LAG_DEGRADED_PERCENT:  # a few rows are never relayed (federated-in); only a real gap degrades
                    problems.append(f"replica lag {lag} memories ({pct}%) excluding the vault")
            elif primary is not None and primary.get("state") in ("down", "unreachable"):
                pass  # the primary is already reported down; no lag to state
            elif primary is not None:
                problems.append(f"lag unknown (no memory totals for {peer_name})")
        if stats_missing and (s["role"] not in ("replica", "standby") or s.get("replica_lag") is None):
            problems.append("stats unavailable")
        _peer_errors(s)
        if isinstance(s.get("version_skew"), dict):
            problems.append(f"version skew {s['version_skew']['actual']} vs {s['version_skew']['expected']}")
        if fed.get("status") == "error":
            problems.append("federation status unreadable")
        if fed.get("status") == "ok":
            names = {p["name"] for p in fed.get("peers", [])}
            unreachable = ("down", "unreachable")
            if (
                peer_name
                and fed.get("enabled")
                and peer_name not in names
                and (by_name.get(peer_name) or {}).get("state") not in unreachable
            ):
                problems.append(f"federation enabled but not following {peer_name}")
            if fed.get("enabled") is False:
                problems.append("federation disabled")
            if s["peer_errors"]:
                problems.append(f"{len(s['peer_errors'])} peer error{'s' if len(s['peer_errors']) != 1 else ''}")
        s["state"] = "degraded" if problems else "ok"
        s["reason"] = "; ".join(problems)


def _peer_errors(server: dict) -> None:
    fed = server.get("federation") or {}
    peers = fed.get("peers") if isinstance(fed.get("peers"), list) else []
    server["peer_errors"] = [
        {"peer": p["name"], "error": p["last_error"], "at": p.get("last_error_at")}
        for p in peers
        if isinstance(p, dict) and p.get("last_error") and p.get("enabled") is not False
    ]


def _verdict(servers: list[dict]) -> tuple[str, str]:
    if not servers:
        return "empty", "no mnemos server configured"
    states = [s.get("state") for s in servers]
    bad = [s for s in servers if s.get("state") in ("down", "unreachable")]
    if bad:
        # reachable-but-refusing is DOWN; silent is DEGRADED (the rest still answers)
        word = "down" if any(s.get("state") == "down" for s in bad) else "degraded"
        detail = "; ".join(f"{s['name']}: {s['reason']}" for s in bad)
        return word, f"{len(bad)} of {len(servers)} server{'s' if len(servers) != 1 else ''} {word}: {detail}"
    if "degraded" in states:
        detail = "; ".join(f"{s['name']}: {s['reason']}" for s in servers if s.get("state") == "degraded")
        return "degraded", detail
    return "ok", f"{len(servers)} of {len(servers)} servers ok"


def _clean(server: dict) -> dict:
    return {k: v for k, v in server.items() if not k.startswith("_")}


async def snapshot(
    *,
    servers: list[dict] | None = None,
    fetcher: Fetcher | None = None,
    now: float | None = None,
    per_call_timeout: float = PER_CALL_TIMEOUT_S,
    deadline: float = ENDPOINT_DEADLINE_S,
) -> dict:
    """The whole fleet's mnemos + federation status. Never raises, never hangs.

    ``servers`` and ``fetcher`` are injected (tests use fakes); ``now`` stamps
    the sync ages. The per-server probes run in parallel; the whole gather is
    bounded by ``deadline``, so a fetcher that ignores its timeout cannot stall
    the answer.
    """
    stamp = time.time() if now is None else float(now)
    rows = load_servers() if servers is None else servers
    fetch = fetcher if fetcher is not None else http_fetcher
    timeout = max(0.01, float(per_call_timeout))
    probes = [_probe_row(fetch, row, stamp, timeout) for row in rows] or []
    results: list[dict]
    try:
        results = await asyncio.wait_for(
            asyncio.gather(*probes, return_exceptions=True), timeout=max(timeout, float(deadline))
        )
    except asyncio.TimeoutError:  # noqa: UP041 - alias of TimeoutError; spelled per review
        # the gather itself outlasted the deadline (a fetcher ignoring its
        # timeout): report every row as unreachable rather than hanging
        results = [
            _server_doc(
                row,
                {"ok": False, "reason": "timeout: endpoint deadline exceeded", "fields": {}},
                None,
                {"status": "unavailable", "reason": "timeout"},
            )
            for row in rows
        ]
    results = [
        r if isinstance(r, dict) else _server_doc(row, {"ok": False, "reason": "probe failed", "fields": {}}, None,
                                                  {"status": "unavailable", "reason": "probe failed"})
        for row, r in zip(rows, results, strict=False)
    ]
    _judge(results)
    judged = [_clean(s) for s in results]
    verdict, detail = _verdict(judged)
    return {
        "v": SCHEMA_VERSION,
        "generated_at": stamp,
        "verdict": verdict,
        "verdict_detail": detail,
        "servers": judged,
    }


# ── the real fetcher ──────────────────────────────────────────────────────


def server_token(url: str, env: "Mapping[str, str] | None" = None) -> str:
    """Bearer token for a server that runs with auth on (``HIVE_MNEMOS_TOKEN_<host>``).

    The host's dots become underscores (``HIVE_MNEMOS_TOKEN_192_168_207_11``).
    Unset means an open server (the fleet default); the value is never logged.
    """
    from urllib.parse import urlparse

    host = urlparse(url).hostname or ""
    source = os.environ if env is None else env
    return str(source.get("HIVE_MNEMOS_TOKEN_" + host.replace(".", "_").replace("-", "_")) or "").strip()


def http_fetcher(url: str, timeout: float) -> tuple[int, object]:
    """GET ``url`` with a hard wall-clock bound; ``(status, decoded body)``.

    ``urlopen``'s own timeout is per-socket-operation, so a server that trickles
    bytes can hold a call open far longer than ``timeout``. Like the doctor's
    probe sweep, the request runs in a worker thread and the caller stops
    waiting at the deadline -- the thread is a daemon and is abandoned.
    """
    from urllib.request import Request, urlopen

    box: dict[str, object] = {}

    def run() -> None:
        try:
            headers = {"Accept": "application/json"}
            token = server_token(url)
            if token:
                headers["Authorization"] = "Bearer " + token
            req = Request(url, method="GET", headers=headers)
            with urlopen(req, timeout=timeout) as resp:  # noqa: S310 - operator-configured LAN URL
                box["status"] = int(getattr(resp, "status", 200))
                box["body"] = resp.read(1_000_000)
        except Exception as exc:  # noqa: BLE001
            status = getattr(exc, "code", None)
            if isinstance(status, int):
                box["status"] = status
                try:
                    box["body"] = exc.read(200_000)  # type: ignore[attr-defined]
                except Exception:  # noqa: BLE001
                    box["body"] = b""
            else:
                box["error"] = exc

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(timeout)
    # The worker stores its answer before it exits, so a box that holds a
    # result is usable even if the thread is still winding down; only a box
    # with neither key is a timeout. (Checking the box first, not the thread
    # first, avoids turning a completed fetch into a spurious TimeoutError.)
    if "error" in box:
        raise box["error"]  # type: ignore[misc]
    if "status" in box:
        return int(box["status"]), box.get("body", b"")  # type: ignore[arg-type]
    raise TimeoutError(f"no answer within {timeout}s")
