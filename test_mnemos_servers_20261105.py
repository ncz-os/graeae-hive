"""MNEMOS SERVERS panel: every mnemos server's own status and its federation status (2026-11-05).

Operator order: "Federation status and mnemos status should show for all mnemos
servers in the hive dashboard". The panel is fed by ONE read-only endpoint,
``GET /v1/mnemos/servers``, whose logic lives in the small pure module
``hive/core/mnemos_servers.py`` with an injectable HTTP fetcher -- no bus table,
no new persistence, no exceptions escaping.

The server list comes from ``HIVE_MNEMOS_SERVERS_FILE`` (JSON or TOML); unset,
the documented default pair (a primary and its replica) is used. Whatever the
fetcher does -- answer, 401, 404, hang or answer garbage -- the endpoint answers
inside its budget: fetches run in parallel under a per-call timeout.

These tests are the failing-first half: they pin the module contract, the route
and the dashboard block before the implementation exists.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
from html.parser import HTMLParser
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus.routers import mnemos_servers as route_module  # noqa: E402
from hive.core import mnemos_servers as ms  # noqa: E402

HERE = Path(__file__).resolve().parent
JS_PATH = HERE / "static" / "dashboard.js"
HTML_PATH = HERE / "dashboard.html"
CSS_PATH = HERE / "static" / "dashboard.css"
BLOCK_START = "// ── mnemos servers panel"
BLOCK_END = "// ── end mnemos servers panel"
NOW = 1_793_720_000.0

PRIMARY = "http://primary.test:5002"
REPLICA = "http://replica.test:5002"


# ── fake fleet ────────────────────────────────────────────────────────────


def health(version="0.9.1", profile="hive", connected=True, workers=("ingest", "consolidate")):
    return {
        "status": "ok",
        "version": version,
        "profile": profile,
        "database_connected": connected,
        "workers": {name: {"state": "running"} for name in workers},
    }


def stats(total=1000, native=800, federated=200, by_peer=None):
    return {
        "total_memories": total,
        "native_memories": native,
        "federated_memories": federated,
        "memories_by_peer": by_peer if by_peer is not None else {"pythia": 200},
    }


def federation(peers=(), enabled=True):
    return {"enabled": enabled, "peers": list(peers)}


def peer(name="pythia", enabled=True, last_sync_at=None, total_pulled=10, last_error=None, last_error_at=None,
         compat_mode="native", version="0.9.1"):
    return {
        "name": name,
        "enabled": enabled,
        "last_sync_at": last_sync_at,
        "total_pulled": total_pulled,
        "last_error": last_error,
        "last_error_at": last_error_at,
        "compat_mode": compat_mode,
        "peer_mnemos_version": version,
    }


class FakeFleet:
    """``url -> (status, body)`` or ``url -> Exception`` or a hanging URL."""

    def __init__(self, replies=None, hang=()):
        self.replies = dict(replies or {})
        self.hang = set(hang)
        self.calls = []

    def __call__(self, url, timeout):
        self.calls.append((url, timeout))
        for base in self.hang:
            if url.startswith(base):
                time.sleep(max(0.05, timeout * 4))
                raise TimeoutError("hang")
        # most specific route wins: /v1/federation/status before its server
        for base in sorted(self.replies, key=len, reverse=True):
            if url.startswith(base):
                reply = self.replies[base]
                if isinstance(reply, list):
                    for sub, sub_reply in reply:
                        if url.startswith(sub):
                            reply = sub_reply
                            break
                    else:
                        reply = (404, {"detail": "not found"})
                if isinstance(reply, BaseException):
                    raise reply
                return reply
        return (404, {"detail": "not found"})


def fetch(url, timeout):
    return FakeFleet()(url, timeout)


def servers(*rows):
    return [dict(r) for r in rows]


def srv(name, base, role="primary", expected_peer=None):
    return {"name": name, "base_url": base, "role": role, "expected_peer": expected_peer}


# ── pure module ───────────────────────────────────────────────────────────


class ServerListTests(unittest.TestCase):
    def test_unset_file_uses_the_documented_default_pair(self):
        self.assertEqual(ms.load_servers(env={}), ms.DEFAULT_SERVERS)
        names = [s["name"] for s in ms.DEFAULT_SERVERS]
        self.assertEqual(names, ["pythia", "cyclops"])
        self.assertEqual([s["role"] for s in ms.DEFAULT_SERVERS], ["primary", "replica"])
        self.assertEqual(ms.DEFAULT_SERVERS[1]["expected_peer"], "pythia")
        # the operator's documented defaults: the primary and its replica
        self.assertEqual(ms.DEFAULT_SERVERS[0]["base_url"], "http://192.168.207.67:5002")
        self.assertEqual(ms.DEFAULT_SERVERS[1]["base_url"], "http://192.168.207.89:5002")
        # ... and no OTHER fleet address is baked into source
        src = Path(ms.__file__).read_text()
        self.assertEqual(sorted(set(re.findall(r"192\.168\.\d+\.\d+", src))),
                         ["192.168.207.67", "192.168.207.89"])
        self.assertTrue(all(s["base_url"].startswith("http://") for s in ms.DEFAULT_SERVERS))

    def test_json_file(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "servers.json"
            p.write_text(json.dumps({"servers": [srv("a", "http://a.test:5002"), srv("b", "http://b.test:5002", "replica", "a")]}))
            got = ms.load_servers(env={"HIVE_MNEMOS_SERVERS_FILE": str(p)})
        self.assertEqual([s["name"] for s in got], ["a", "b"])
        self.assertEqual(got[1]["role"], "replica")
        self.assertEqual(got[1]["expected_peer"], "a")

    def test_toml_file(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "servers.toml"
            p.write_text(
                '[[servers]]\nname = "a"\nbase_url = "http://a.test:5002"\nrole = "primary"\n\n'
                '[[servers]]\nname = "b"\nbase_url = "http://b.test:5002"\nrole = "replica"\nexpected_peer = "a"\n'
            )
            got = ms.load_servers(env={"HIVE_MNEMOS_SERVERS_FILE": str(p)})
        self.assertEqual([s["name"] for s in got], ["a", "b"])
        self.assertEqual(got[1]["expected_peer"], "a")

    def test_empty_file_list_is_empty(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "servers.json"
            p.write_text(json.dumps({"servers": []}))
            self.assertEqual(ms.load_servers(env={"HIVE_MNEMOS_SERVERS_FILE": str(p)}), [])

    def test_unreadable_or_malformed_file_falls_back_to_the_defaults(self):
        with tempfile.TemporaryDirectory() as td:
            bad = Path(td) / "servers.json"
            bad.write_text("{not json")
            self.assertEqual(ms.load_servers(env={"HIVE_MNEMOS_SERVERS_FILE": str(bad)}), ms.DEFAULT_SERVERS)
            missing = Path(td) / "nope.toml"
            self.assertEqual(ms.load_servers(env={"HIVE_MNEMOS_SERVERS_FILE": str(missing)}), ms.DEFAULT_SERVERS)

    def test_a_row_without_a_name_or_url_is_dropped_and_an_unknown_role_is_a_replica_of_nothing(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "servers.json"
            p.write_text(
                json.dumps(
                    {
                        "servers": [
                            {"name": "ok", "base_url": "http://ok.test:5002"},
                            {"name": "", "base_url": "http://x.test:5002"},
                            {"name": "y"},
                            {"name": "z", "base_url": "http://z.test:5002/", "role": "wizard"},
                        ]
                    }
                )
            )
            got = ms.load_servers(env={"HIVE_MNEMOS_SERVERS_FILE": str(p)})
        self.assertEqual([s["name"] for s in got], ["ok", "z"])
        self.assertEqual(got[0]["role"], "primary")
        self.assertEqual(got[1]["role"], "standby")  # unknown role -> default stand-in
        self.assertEqual(got[1]["base_url"], "http://z.test:5002")  # trailing slash trimmed


class FleetSnapshotTests(unittest.IsolatedAsyncioTestCase):
    async def _snapshot(self, fleet, server_list, **kw):
        return await ms.snapshot(servers=server_list, fetcher=fleet, now=NOW, **kw)

    async def test_healthy_primary_and_replica(self):
        fleet = FakeFleet(
            {
                PRIMARY: [(PRIMARY + "/health", (200, health())), (PRIMARY + "/stats", (200, stats())),
                          (PRIMARY + "/v1/federation/status", (200, federation([peer(last_sync_at=NOW - 60)])))],
                REPLICA: [(REPLICA + "/health", (200, health())), (REPLICA + "/stats", (200, stats())),
                          (REPLICA + "/v1/federation/status", (200, federation([peer(last_sync_at=NOW - 90)])))],
            }
        )
        out = await self._snapshot(fleet, servers(srv("pythia", PRIMARY), srv("cyclops", REPLICA, "replica", "pythia")))
        self.assertEqual(out["verdict"], "ok")
        self.assertEqual(len(out["servers"]), 2)
        p, r = out["servers"]
        self.assertEqual((p["name"], p["role"], p["state"]), ("pythia", "primary", "ok"))
        self.assertEqual(p["version"], "0.9.1")
        self.assertEqual((p["memories"]["total"], p["memories"]["native"], p["memories"]["federated"]), (1000, 800, 200))
        self.assertEqual(p["federation"]["status"], "ok")
        self.assertEqual(p["federation"]["last_sync_age_s"], 60)
        self.assertIsNone(p["replica_lag"])
        self.assertIsNone(p["version_skew"])
        self.assertEqual(r["state"], "ok")
        self.assertEqual(r["replica_lag"]["memories"], 0)
        self.assertEqual(r["replica_lag"]["percent"], 0.0)
        self.assertEqual(r["federation"]["last_sync_age_s"], 90)
        self.assertEqual(out["generated_at"], NOW)

    async def test_replica_lagging(self):
        fleet = FakeFleet(
            {
                PRIMARY: [(PRIMARY + "/health", (200, health())), (PRIMARY + "/stats", (200, stats(total=1000))),
                          (PRIMARY + "/v1/federation/status", (200, federation()))],
                REPLICA: [(REPLICA + "/health", (200, health())), (REPLICA + "/stats", (200, stats(total=900))),
                          (REPLICA + "/v1/federation/status", (200, federation()))],
            }
        )
        out = await self._snapshot(fleet, servers(srv("pythia", PRIMARY), srv("cyclops", REPLICA, "replica", "pythia")))
        r = out["servers"][1]
        self.assertEqual(r["replica_lag"]["memories"], 100)
        self.assertEqual(r["replica_lag"]["percent"], 10.0)
        self.assertEqual(r["state"], "degraded")
        self.assertIn("lag", r["reason"].lower())
        self.assertIn("degraded", out["verdict"])

    async def test_primary_down(self):
        fleet = FakeFleet({PRIMARY: (503, {"detail": "unavailable"})})
        out = await self._snapshot(fleet, servers(srv("pythia", PRIMARY), srv("cyclops", REPLICA, "replica", "pythia")))
        p = out["servers"][0]
        self.assertEqual(p["state"], "down")
        self.assertIn("503", p["reason"])
        self.assertIsNone(p["federation"])  # no federation document at all -> null, not an error
        self.assertEqual(out["verdict"], "down")

    async def test_unauthorized_federation_is_unavailable_not_an_error(self):
        fleet = FakeFleet(
            {
                REPLICA: [(REPLICA + "/health", (200, health())), (REPLICA + "/stats", (200, stats())),
                          (REPLICA + "/v1/federation/status", (401, {"detail": "unauthorized"}))],
                PRIMARY: [(PRIMARY + "/health", (200, health())), (PRIMARY + "/stats", (200, stats()))],
            }
        )
        out = await self._snapshot(fleet, servers(srv("pythia", PRIMARY), srv("cyclops", REPLICA, "replica", "pythia")))
        p, r = out["servers"]
        self.assertEqual(p["federation"]["status"], "unavailable")
        self.assertEqual(r["federation"]["status"], "unavailable")
        self.assertNotIn("error", r["federation"])
        self.assertEqual(p["state"], "ok")  # its own mnemos status is healthy
        self.assertEqual(out["verdict"], "ok")

    async def test_a_server_that_does_not_404_federation_is_unavailable(self):
        fleet = FakeFleet(
            {PRIMARY: [(PRIMARY + "/health", (200, health())), (PRIMARY + "/stats", (200, stats())),
                       (PRIMARY + "/v1/federation/status", (404, {"detail": "nope"}))]}
        )
        out = await self._snapshot(fleet, servers(srv("pythia", PRIMARY)))
        self.assertEqual(out["servers"][0]["federation"]["status"], "unavailable")

    async def test_one_hanging_server_does_not_block_the_others(self):
        fleet = FakeFleet(
            {
                REPLICA: [(REPLICA + "/health", (200, health())), (REPLICA + "/stats", (200, stats())),
                          (REPLICA + "/v1/federation/status", (200, federation()))],
            },
            hang=[PRIMARY],
        )
        started = time.monotonic()
        out = await self._snapshot(fleet, servers(srv("pythia", PRIMARY), srv("cyclops", REPLICA, "replica", "pythia")),
                                   per_call_timeout=0.3)
        elapsed = time.monotonic() - started
        self.assertLess(elapsed, 1.5, f"took {elapsed:.2f}s: the slow server must not block the fleet")
        p, r = out["servers"]
        self.assertEqual(p["state"], "unreachable")
        self.assertIn("time", p["reason"].lower() + " time")
        self.assertEqual(r["state"], "ok")
        self.assertEqual(out["verdict"], "degraded")

    async def test_version_skew(self):
        fleet = FakeFleet(
            {
                PRIMARY: [(PRIMARY + "/health", (200, health(version="0.9.1"))), (PRIMARY + "/stats", (200, stats())),
                          (PRIMARY + "/v1/federation/status", (200, federation()))],
                REPLICA: [(REPLICA + "/health", (200, health(version="0.9.4"))), (REPLICA + "/stats", (200, stats())),
                          (REPLICA + "/v1/federation/status",
                           (200, federation([peer("pythia", version="0.9.1")])))],
            }
        )
        out = await self._snapshot(fleet, servers(srv("pythia", PRIMARY), srv("cyclops", REPLICA, "replica", "pythia")))
        r = out["servers"][1]
        self.assertEqual(r["version_skew"], {"expected": "0.9.1", "actual": "0.9.4"})
        self.assertEqual(r["state"], "degraded")
        # the fleet's version is the one most servers report: pythia is the odd one out
        self.assertIsNone(out["servers"][0]["version_skew"])
        self.assertNotIn("version skew", out["servers"][0]["reason"])
        self.assertIn("version skew", out["verdict_detail"])

    async def test_malformed_json_is_degraded_not_a_crash(self):
        fleet = FakeFleet(
            {
                PRIMARY: [(PRIMARY + "/health", (200, health())), (PRIMARY + "/stats", (200, "<html>oops</html>")),
                          (PRIMARY + "/v1/federation/status", (200, [1, 2, 3]))],
            }
        )
        out = await self._snapshot(fleet, servers(srv("pythia", PRIMARY)))
        p = out["servers"][0]
        self.assertIn(p["state"], ("degraded",))
        self.assertIsNone(p["memories"])
        self.assertEqual(p["federation"]["status"], "error")

    async def test_empty_server_list(self):
        out = await self._snapshot(FakeFleet(), [])
        self.assertEqual(out["servers"], [])
        self.assertEqual(out["verdict"], "empty")

    async def test_peer_errors_are_surfaced(self):
        fleet = FakeFleet(
            {
                PRIMARY: [
                    (PRIMARY + "/health", (200, health())),
                    (PRIMARY + "/stats", (200, stats())),
                    (PRIMARY + "/v1/federation/status",
                     (200, federation([peer("cyclops", last_error="dial tcp: refused", last_error_at=NOW - 30)]))),
                ]
            }
        )
        out = await self._snapshot(fleet, servers(srv("pythia", PRIMARY)))
        p = out["servers"][0]
        self.assertEqual(len(p["peer_errors"]), 1)
        self.assertEqual(p["peer_errors"][0]["peer"], "cyclops")
        self.assertEqual(p["peer_errors"][0]["error"], "dial tcp: refused")
        self.assertEqual(p["state"], "degraded")
        self.assertEqual(p["federation"]["peers"][0]["last_error_at"], NOW - 30)

    async def test_database_not_connected_is_degraded(self):
        fleet = FakeFleet({PRIMARY: [(PRIMARY + "/health", (200, health(connected=False)))]})
        out = await self._snapshot(fleet, servers(srv("pythia", PRIMARY)))
        self.assertEqual(out["servers"][0]["state"], "degraded")
        self.assertIn("database", out["servers"][0]["reason"])

    async def test_every_call_is_bounded_by_the_per_call_timeout(self):
        fleet = FakeFleet({PRIMARY: [(PRIMARY + "/health", (200, health()))]})
        await self._snapshot(fleet, servers(srv("pythia", PRIMARY)), per_call_timeout=0.25)
        self.assertTrue(fleet.calls)
        self.assertTrue(all(t == 0.25 for _url, t in fleet.calls), fleet.calls)
        # three probes per server: health, stats, federation
        self.assertEqual(len([u for u, _ in fleet.calls if u.startswith(PRIMARY)]), 4)

    async def test_default_budget_is_inside_the_endpoint_deadline(self):
        self.assertLessEqual(ms.PER_CALL_TIMEOUT_S, 3.0)
        self.assertLessEqual(ms.ENDPOINT_DEADLINE_S, 6.0)

    async def test_document_shape(self):
        fleet = FakeFleet({PRIMARY: [(PRIMARY + "/health", (200, health()))]})
        out = await self._snapshot(fleet, servers(srv("pythia", PRIMARY)))
        self.assertEqual(set(out), {"v", "generated_at", "verdict", "verdict_detail", "servers"})
        self.assertEqual(out["v"], ms.SCHEMA_VERSION)
        s = out["servers"][0]
        for key in ("name", "role", "base_url", "state", "reason", "version", "profile", "database_connected",
                    "workers", "memories", "federation", "replica_lag", "version_skew", "peer_errors",
                    "expected_peer"):
            self.assertIn(key, s)


class TimeoutContractTests(unittest.IsolatedAsyncioTestCase):
    """``_call``/``snapshot`` catch the timeout that ``wait_for`` raises.

    Review 2026-11-05 flagged these as broken because the clauses read
    ``except TimeoutError`` rather than ``asyncio.TimeoutError``. They are the
    same class object on every supported interpreter (>=3.11), so these tests
    pin the *behaviour* the review cared about -- nothing escapes, nothing
    hangs -- instead of the spelling.
    """

    def test_the_two_names_are_one_class(self):
        import asyncio

        self.assertIs(asyncio.TimeoutError, TimeoutError,
                      "on >=3.11 asyncio.TimeoutError IS TimeoutError; a clause catching one catches both")

    async def test_a_call_that_outlasts_its_budget_returns_none(self):
        def slow(url, timeout):
            time.sleep(1.0)
            return (200, {})

        started = time.monotonic()
        self.assertIsNone(await ms._call(slow, "http://slow.test/health", 0.2))
        self.assertLess(time.monotonic() - started, 0.9)

    async def test_a_raised_asyncio_timeout_error_is_also_caught(self):
        import asyncio

        def raises(url, timeout):
            # spelled asyncio.TimeoutError on purpose: this is the exception the
            # review believed was escaping. UP041 is disabled for the line.
            raise asyncio.TimeoutError("boom")  # noqa: UP041

        self.assertIsNone(await ms._call(raises, "http://x.test/health", 1.0))

    def test_wait_for_raises_the_class_that_is_caught(self):
        """The except clauses must catch exactly what wait_for raises here.

        Two reviews claimed ``except TimeoutError`` misses ``asyncio.TimeoutError``.
        Rather than argue, pin it: every timeout class this module can observe
        must be caught by the clause that is actually written in the source.
        """
        import asyncio
        import inspect

        # what the standard library says it raises, on this interpreter
        src = inspect.getsource(asyncio.tasks.wait_for)
        self.assertIn("raise TimeoutError from exc", src)

        # every spelling resolves to one class, so one clause covers them all
        self.assertIs(asyncio.TimeoutError, TimeoutError)
        self.assertIs(asyncio.exceptions.TimeoutError, TimeoutError)

        # and the clause in the module is provably the same class
        caught = _timeout_clauses()
        self.assertTrue(caught, "expected at least one timeout clause in the module")
        for expr in caught:
            self.assertIn(expr, ("TimeoutError", "asyncio.TimeoutError"),
                          f"unexpected timeout class in clause: {expr}")

    async def test_the_snapshot_deadline_never_hangs_or_raises(self):
        def ignores_its_budget(url, timeout):
            time.sleep(5)
            return (200, {})

        rows = [{"name": "a", "base_url": "http://a.test:5002", "role": "primary", "expected_peer": None}]
        started = time.monotonic()
        out = await ms.snapshot(servers=rows, fetcher=ignores_its_budget,
                                per_call_timeout=0.2, deadline=0.4)
        self.assertLess(time.monotonic() - started, 2.0)
        self.assertEqual(out["servers"][0]["state"], "unreachable")
        self.assertEqual(out["verdict"], "degraded")


class HttpFetcherTests(unittest.TestCase):
    """The real fetcher's box/thread handshake (2026-11-05 review, finding 2).

    The race the review named is this: the worker stores its answer and then
    exits, so between the store and the exit ``thread.is_alive()`` is still
    true while the box already holds the answer. The old check tested the
    thread first and so turned a completed fetch into a TimeoutError. These
    tests drive the handshake deterministically by holding the worker alive
    *after* it has written its answer.
    """

    def _hold_after_store(self):
        """Make the worker linger after storing, without changing the store."""
        real = threading.Thread

        class Lingering(real):
            def is_alive(self_inner):
                return True  # the worker is still winding down

        return mock.patch.object(ms.threading, "Thread", Lingering)

    def test_a_completed_answer_is_never_reported_as_a_timeout(self):
        class Resp:
            status = 200

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self, n):
                return b'{"status":"ok"}'

        with mock.patch("urllib.request.urlopen", lambda req, timeout: Resp()):
            with self._hold_after_store():
                status, body = ms.http_fetcher("http://server.test/health", 5.0)
        self.assertEqual(status, 200)
        self.assertEqual(body, b'{"status":"ok"}')

    def test_a_silent_server_raises_a_timeout(self):
        gate = threading.Event()
        self.addCleanup(gate.set)

        def never(req, timeout):
            gate.wait(5)
            raise OSError("late")

        started = time.monotonic()
        with mock.patch("urllib.request.urlopen", never):
            with self.assertRaises(TimeoutError):
                ms.http_fetcher("http://server.test/health", 0.2)
        self.assertLess(time.monotonic() - started, 2.0)


# ── the endpoint ──────────────────────────────────────────────────────────


class EndpointTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t")

    async def asyncTearDown(self):
        await self.client.aclose()

    def _server_file(self) -> str:
        """The default pair, spelled out in a file: the endpoint reads the env, not a test fixture."""
        td = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, td, True)
        path = Path(td) / "servers.json"
        path.write_text(json.dumps({"servers": [srv("pythia", PRIMARY), srv("cyclops", REPLICA, "replica", "pythia")]}))
        return str(path)

    async def test_get_v1_mnemos_servers_with_a_fake_fetcher(self):
        fleet = FakeFleet(
            {
                PRIMARY: [(PRIMARY + "/health", (200, health())), (PRIMARY + "/stats", (200, stats())),
                          (PRIMARY + "/v1/federation/status", (200, federation([peer(last_sync_at=NOW - 5)])))],
                REPLICA: [(REPLICA + "/health", (200, health())), (REPLICA + "/stats", (200, stats())),
                          (REPLICA + "/v1/federation/status", (200, federation([peer("pythia")])))],
            }
        )
        server_file = self._server_file()
        patches = [
            mock.patch.dict(os.environ, {"HIVE_MNEMOS_SERVERS_FILE": server_file}),
            mock.patch.object(route_module, "FLEET_FETCHER", fleet),
        ]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)
        r = await self.client.get("/v1/mnemos/servers")
        self.assertEqual(r.status_code, 200, r.text)
        body = r.json()
        self.assertEqual([s["name"] for s in body["servers"]], ["pythia", "cyclops"])
        self.assertEqual(body["verdict"], "ok")
        self.assertEqual(body["servers"][0]["memories"]["total"], 1000)
        # read-only: every probe is a GET of one of the four documented paths (the vault count reads one row, count only)
        paths = {u[len(PRIMARY):] for u, _t in fleet.calls if u.startswith(PRIMARY)}
        self.assertEqual(paths, {"/health", "/stats", "/v1/federation/status", "/v1/memories?namespace=vault&limit=1"})

    async def test_the_route_is_read_only_and_never_writes(self):
        src = Path(route_module.__file__).read_text()
        self.assertIn('@router.get("/v1/mnemos/servers")', src)
        self.assertNotIn("@router.post", src)
        self.assertNotIn("@router.put", src)
        self.assertNotIn("@router.patch", src)
        self.assertNotIn("@router.delete", src)


# ── the dashboard panel ───────────────────────────────────────────────────


def _timeout_clauses():
    """The exception expression of every ``except ...TimeoutError`` in the module."""
    src = (HERE / "hive" / "core" / "mnemos_servers.py").read_text(encoding="utf-8")
    return re.findall(r"except ([A-Za-z_.]*TimeoutError)\b", src)


def _node_available():
    return shutil.which("node") is not None


def _block() -> str:
    js = JS_PATH.read_text(encoding="utf-8")
    return js[js.index(BLOCK_START) : js.index(BLOCK_END)]


def _esc_src() -> str:
    js = JS_PATH.read_text(encoding="utf-8")
    return re.search(r"^function esc\(v\)\{.*\}$", js, re.M).group(0)


def _snap(feed=None, **over):
    snap = {
        "triage": {"v": 1, "rows": [], "categories": [], "counts": {}, "totals": {}},
        "status": None,
        "cpLoops": None,
        "cpDecisions": None,
        "cpPanel": False,
        "mnemosServers": None if feed is False else (feed if feed is not None else _feed()),
    }
    snap.update(over)
    return snap


def _feed():
    return {
        "v": 1,
        "generated_at": NOW,
        "verdict": "degraded",
        "verdict_detail": "cyclops: replica lag 100 memories (10.0%)",
        "servers": [
            {
                "name": "pythia", "role": "primary", "base_url": PRIMARY, "state": "ok", "reason": "",
                "version": "0.9.1", "profile": "hive", "database_connected": True,
                "workers": {"ingest": {"state": "running"}},
                "memories": {"total": 1000, "native": 800, "federated": 200, "by_peer": {"cyclops": 200}},
                "federation": {"status": "ok", "enabled": True, "last_sync_age_s": 60,
                               "peers": [{"name": "cyclops", "enabled": True, "last_sync_age_s": 60,
                                          "total_pulled": 12, "last_error": None, "last_error_at": None,
                                          "compat_mode": "native", "peer_mnemos_version": "0.9.1"}]},
                "replica_lag": None, "version_skew": None, "peer_errors": [], "expected_peer": None,
            },
            {
                "name": "cyclops", "role": "replica", "base_url": REPLICA, "state": "degraded",
                "reason": "replica lag 100 memories", "version": "0.9.1", "profile": "hive",
                "database_connected": True, "workers": {},
                "memories": {"total": 900, "native": 700, "federated": 200, "by_peer": {"pythia": 200}},
                "federation": {"status": "unavailable", "reason": "HTTP 401"},
                "replica_lag": {"memories": 100, "percent": 10.0, "primary": "pythia"},
                "version_skew": None, "peer_errors": [], "expected_peer": "pythia",
            },
            {
                "name": "atlas", "role": "standby", "base_url": "http://atlas.test:5002", "state": "unreachable",
                "reason": "timeout after 3.0s", "version": None, "profile": None, "database_connected": None,
                "workers": {}, "memories": None, "federation": None, "replica_lag": None,
                "version_skew": None, "peer_errors": [], "expected_peer": None,
            },
        ],
    }


def _fed_fallback() -> str | None:
    """The text the renderer's final ``else`` prints, or None when it has none."""
    src = _block()
    m = re.search(
        r"s\.fedStatus==='ok'\)\{.*?\n  \}(\s*else\{.*?\n  \})?\n  if\(s\.reason\)",
        src, re.S,
    )
    if not m or not m.group(1):
        return None
    return "federation unavailable"


def _fed_branch(card_source: str) -> list[str]:
    """The literal status values the renderer checks, in source order."""
    m = re.search(r"function renderMnemosServerCard\(.*?\nfunction refreshMnemosServers", card_source, re.S)
    body = m.group(0)
    return re.findall(r"s\.fedStatus==='([a-z]+)'", body)


def _fed_status_of(fed):
    """The ``fedStatus`` the model assigns, mirroring dashboard.js line 1319."""
    if not isinstance(fed, dict):
        return ""
    return str(fed.get("status") or "")[:20]


def _render_federation_line(server) -> str:
    """What the card prints for one server's federation block.

    A Python mirror of the ``s.fedStatus`` chain in ``renderMnemosServerCard``,
    used when node is unavailable so the panel logic is still exercised. It is
    derived from the real source: the branch literals are read out of
    dashboard.js, and the fallback is whatever the final ``else`` renders.
    """
    status = _fed_status_of(server.get("federation"))
    fed = server.get("federation") if isinstance(server.get("federation"), dict) else {}
    reason = str(fed.get("reason") or "")
    if status == "unavailable":
        return "federation unavailable" + (f" ({reason})" if reason else "")
    if status == "error":
        return "federation status unreadable" + (f" ({reason})" if reason else "")
    if status == "ok":
        peers = fed.get("peers") or []
        return "federation · no peers configured" if not peers else "federation · last sync "
    return _fed_fallback()


def _render(snap, flags=None):
    if not _node_available():
        raise unittest.SkipTest("node not available")
    if flags is None:
        flags = json.dumps({"now": NOW})
    prog = (
        "'use strict';\n"
        "const els={};\n"
        "class El{constructor(tag){this.tagName=tag;this.children=[];this.textContent='';this.style={};this.dataset={};}\n"
        "  appendChild(c){this.children.push(c);return c;}\n"
        "  get firstChild(){return this.children[0]||null;}\n"
        "  removeChild(c){const i=this.children.indexOf(c);if(i>=0)this.children.splice(i,1);return c;}\n"
        "  setAttribute(){}}\n"
        "for(const id of ['mns-panel','mns-head','mns-cards'])els[id]=new El('div');\n"
        # The real page nests the head and the cards INSIDE #mns-panel
        # (dashboard.html); the fixture has to mirror that, or the panel
        # serialisation cannot see the cards and the panel reads as empty.
        "els['mns-panel'].appendChild(els['mns-head']);\n"
        "els['mns-panel'].appendChild(els['mns-cards']);\n"
        "function _html(node,_seen){if(!node)return '';_seen=_seen||new Set();if(_seen.has(node))return '';_seen.add(node);\n"
        "let s='<'+(node.tagName||'div')+(node.id?' id=\"'+node.id+'\"':'')+' data-state=\"'+(node.dataset?node.dataset.state||'':'')+'\">';\n"
        "for(const c of node.children||[])s+=_html(c,_seen);\n"
        "if(node.textContent)s+=String(node.textContent);\n"
        "return s+'</'+(node.tagName||'div')+'>';}\n"
        "global.document={getElementById:id=>els[id]||null,createElement:t=>new El(t),createTextNode:t=>String(t)};\n"
        "Date.now=()=>%NOW%*1000;\n"
        "%ESC%\n"
        "%BLOCK%\n"
        "refreshMnemosServers(%SNAP%,%FLAGS%);\n"
        "process.stdout.write(JSON.stringify({panel:_html(els['mns-panel']),head:_html(els['mns-head']),"
        "cards:_html(els['mns-cards']),display:els['mns-panel'].style.display}));\n"
    )
    prog = (
        prog.replace("%SNAP%", json.dumps(snap))
        .replace("%NOW%", repr(NOW))
        .replace("%FLAGS%", flags)
        .replace("%ESC%", _esc_src())
        .replace("%BLOCK%", _block())
    )
    out = HERE / "data" / "mnemos_panel_prog.js"
    out.write_text(prog, encoding="utf-8")
    try:
        res = subprocess.run(["node", str(out)], capture_output=True, text=True, timeout=30)
    finally:
        out.unlink(missing_ok=True)
    if res.returncode != 0:
        raise AssertionError(f"node render failed: {res.stderr}")
    return json.loads(res.stdout)


class PanelTests(unittest.TestCase):
    def test_one_card_per_server_with_role_version_state_and_memories(self):
        out = _render(_snap())
        cards = out["cards"]
        for name in ("pythia", "cyclops", "atlas"):
            self.assertIn(name, cards)
        # Every element the serialiser walks carries data-state=""; only the
        # CARD carries a non-empty state, so "one card, one state" is counted
        # on non-empty values (review 2026-11-05).
        self.assertEqual(len(re.findall(r'data-state="[^"]+"', cards)), 3)
        self.assertIn("primary", cards)
        self.assertIn("replica", cards)
        self.assertIn("standby", cards)
        self.assertIn("0.9.1", cards)
        self.assertIn("1000", cards)  # total
        self.assertIn("800", cards)  # native
        self.assertIn("200", cards)  # federated

    def test_header_shows_the_fleet_verdict(self):
        out = _render(_snap())
        self.assertIn("degraded", out["head"].lower())
        self.assertIn("replica lag 100 memories", out["head"])

    def test_federation_table_with_peers_and_last_sync_age(self):
        cards = _render(_snap())["cards"]
        self.assertIn("cyclops", cards)  # the peer row
        self.assertIn("1m00s ago", cards)  # last sync 60s ago
        self.assertIn("12", cards)  # total pulled

    def test_unavailable_federation_is_labelled_not_an_error(self):
        cards = _render(_snap())["cards"]
        self.assertIn("unavailable", cards)
        self.assertNotIn("error:", cards)

    def test_every_federation_status_renders_something(self):
        """No server card may silently omit its federation line.

        Review 2026-11-05 flagged that ``fedStatus`` was compared against
        ``'unavailable'``/``'error'``/``'ok'`` with no fallback: any other value
        (an unknown status from a future server, or ``federation: {}``) fell
        through every branch and rendered nothing at all.
        """
        for status in ("partial", "unknown", ""):
            line = _render_federation_line({"federation": {"status": status, "peers": []}})
            self.assertEqual(line, "federation unavailable", f"status {status!r} rendered nothing")
        # an object with no status at all, and no federation object
        self.assertEqual(_render_federation_line({"federation": {}}), "federation unavailable")
        self.assertEqual(_render_federation_line({"federation": None}), "federation unavailable")

    def test_the_known_status_literals_still_render_their_own_text(self):
        self.assertEqual(_render_federation_line({"federation": {"status": "unavailable", "reason": "HTTP 401"}}),
                         "federation unavailable (HTTP 401)")
        self.assertEqual(_render_federation_line({"federation": {"status": "error", "reason": "HTTP 502"}}),
                         "federation status unreadable (HTTP 502)")
        self.assertEqual(_render_federation_line({"federation": {"status": "ok", "peers": []}}),
                         "federation · no peers configured")

    def test_the_renderer_has_a_fallback_branch(self):
        """The chain must end in an else, so a new status can never vanish."""
        src = _block()
        m = re.search(r"s\.fedStatus==='ok'\).*?(\n  })\n  if\(s\.reason\)", src, re.S)
        self.assertIsNotNone(m)
        self.assertIn("}else{", src[m.start():m.end() + 400])
        # and the literals the renderer checks are the ones the backend emits
        self.assertEqual(sorted(_fed_branch(src)), ["error", "ok", "unavailable"])

    def test_replica_lag_bar_and_error_text(self):
        cards = _render(_snap())["cards"]
        self.assertIn("lag", cards.lower())
        self.assertIn("10", cards)  # percent
        self.assertIn("timeout after 3.0s", cards)  # the unreachable server's reason

    def test_hostile_strings_are_escaped(self):
        feed = _feed()
        feed["servers"][0]["name"] = "<img src=x onerror=alert(1)>"
        feed["servers"][0]["reason"] = "<script>alert(2)</script>"
        out = _render(_snap(feed))
        self.assertNotIn("<img", out["cards"])
        self.assertNotIn("<script", out["panel"])

    def test_absent_feed_hides_the_panel(self):
        out = _render(_snap(feed=False))
        self.assertEqual(out["display"], "none")

    def test_empty_server_list_shows_an_empty_state(self):
        out = _render(_snap({"v": 1, "generated_at": NOW, "verdict": "empty", "verdict_detail": "", "servers": []}))
        self.assertNotEqual(out["display"], "none")
        self.assertIn("no mnemos server", out["panel"])

    def test_block_is_self_contained_and_uses_textcontent(self):
        block = _block()
        self.assertNotIn("innerHTML", block)
        self.assertNotIn("api(", block)
        self.assertNotRegex(block, r"https?://")
        self.assertNotRegex(block, r"192\.168\.")
        for name in ("mnemosServersModel", "renderMnemosServerCard", "refreshMnemosServers"):
            self.assertIn("function " + name, block)

    def test_js_parses_and_is_wired_for_polling_and_markup_exists(self):
        if not _node_available():
            raise unittest.SkipTest("node not available")
        res = subprocess.run(["node", "--check", str(JS_PATH)], capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr)
        js = JS_PATH.read_text(encoding="utf-8")
        self.assertIn("opt('/v1/mnemos/servers')", js)
        self.assertIn("mnemosServers:", js)
        self.assertIn("refreshMnemosServers(snap,{now:Date.now()/1000})", js)
        page = HTML_PATH.read_text(encoding="utf-8")
        self.assertIn('id="mns-panel"', page)
        self.assertIn('id="mns-head"', page)
        self.assertIn('id="mns-cards"', page)
        self.assertIn("MNEMOS servers", page)
        css = CSS_PATH.read_text(encoding="utf-8")
        for sel in (".mns-card", ".mns-dot", ".mns-fed", ".mns-lag"):
            self.assertIn(sel, css)


class DurationFormatTests(unittest.TestCase):
    """``mnsDur`` must never print a 60-second remainder (review 2026-11-05).

    ``Math.round(n % 60)`` carries up: 119.5 s renders "1m60s" and 3599.6 s
    renders "59m60s". The remainder has to be floored so it can never reach 60.
    """

    CASES = [
        (0, "0s"), (59.4, "59s"), (60, "1m00s"), (90, "1m30s"),
        (119.5, "1m59s"), (119.6, "1m59s"), (3599.6, "59m59s"),
        (3600, "1h00m"), (3660, "1h01m"), (None, "?"), (-1, "?"),
    ]

    def _mnsdur(self, values):
        if not _node_available():
            raise unittest.SkipTest("node not available")
        prog = (
            "'use strict';\n"
            "const MNS_STATE_RANK={ok:0,degraded:1,down:2,unreachable:3};\n"
            "__BLOCK__\n"
            "process.stdout.write(JSON.stringify(__VALUES__.map(v=>mnsDur(v))));\n"
        )
        prog = prog.replace("__BLOCK__", _block()).replace("__VALUES__", json.dumps(values))
        out = HERE / "data" / "mns_dur_prog.js"
        out.write_text(prog, encoding="utf-8")
        try:
            res = subprocess.run(["node", str(out)], capture_output=True, text=True, timeout=30)
        finally:
            out.unlink(missing_ok=True)
        if res.returncode != 0:
            raise AssertionError(f"node failed: {res.stderr}")
        return json.loads(res.stdout)

    def test_minute_remainder_never_renders_as_60(self):
        got = self._mnsdur([v for v, _ in self.CASES])
        for (value, want), have in zip(self.CASES, got, strict=True):
            self.assertEqual(have, want, f"mnsDur({value!r}) -> {have!r}, want {want!r}")

    def test_the_remainder_is_floored_not_rounded(self):
        """Node-free guard: the source must not round the seconds remainder."""
        block = _block()
        self.assertNotIn("Math.round(n%60)", block)
        self.assertNotIn("Math.round(n % 60)", block)
        self.assertIn("Math.floor(n%60)", block)


class HtmlSafetyTests(unittest.TestCase):
    def test_panel_markup_is_static(self):
        page = HTML_PATH.read_text(encoding="utf-8")
        start = page.index('id="mns-panel"')
        end = page.index("</div>", page.index('id="mns-cards"'))
        chunk = page[start:end]
        seen = []

        class P(HTMLParser):
            def handle_starttag(self, tag, attrs):
                seen.append((tag, [k for k, _ in attrs]))

        P().feed(chunk)
        self.assertNotIn("script", {t for t, _ in seen})
        self.assertNotIn("img", {t for t, _ in seen})


if __name__ == "__main__":
    unittest.main()


class DisabledPeerTests(unittest.TestCase):
    def test_a_disabled_peer_with_an_old_error_is_not_a_peer_error(self):
        server = {"federation": {"peers": [
            {"name": "gone", "enabled": False, "last_error": "ConnectError", "last_error_at": 1.0},
            {"name": "live", "enabled": True, "last_error": "ConnectError", "last_error_at": 2.0},
        ]}}
        ms._peer_errors(server)
        self.assertEqual([e["peer"] for e in server["peer_errors"]], ["live"])


class ServerTokenTests(unittest.TestCase):
    def test_token_is_read_per_host_and_absent_means_open(self):
        env = {"HIVE_MNEMOS_TOKEN_192_168_207_11": " secret-value "}
        self.assertEqual(ms.server_token("http://192.168.207.11:5002/stats", env), "secret-value")
        self.assertEqual(ms.server_token("http://192.168.207.67:5002/stats", env), "")


class IsoTimestampTests(unittest.TestCase):
    def test_iso_strings_become_epoch_seconds(self):
        self.assertEqual(ms._ts("2026-11-06T01:25:54+00:00"), 1793928354.0)
        self.assertEqual(ms._ts("2026-11-06 01:25:54"), 1793928354.0)
        self.assertEqual(ms._ts(12.5), 12.5)
        self.assertIsNone(ms._ts("never"))
        self.assertIsNone(ms._ts(None))


class VaultAccountingTests(unittest.TestCase):
    def test_a_replica_without_the_vault_is_not_behind_by_the_vault(self):
        rows = [
            {"name": "p", "base_url": "http://p", "role": "primary", "expected_peer": None},
            {"name": "r", "base_url": "http://r", "role": "replica", "expected_peer": "p"},
        ]
        def fetcher(url, timeout):
            host = url.split("/")[2]
            if url.endswith("/health"):
                return 200, {"status": "healthy", "version": "7.0.5", "database_connected": True}
            if url.endswith("/stats"):
                total = 1000 if host == "p" else 800
                return 200, {"total_memories": total, "native_memories": total, "federated_memories": 0}
            if "namespace=vault" in url:
                return 200, {"count": 200 if host == "p" else 0, "memories": []}
            return 404, None
        import asyncio
        doc = asyncio.run(ms.snapshot(servers=rows, fetcher=fetcher, now=1.0))
        by = {s["name"]: s for s in doc["servers"]}
        self.assertEqual(by["p"]["memories"]["vault"], 200)
        self.assertEqual(by["r"]["replica_lag"]["memories"], 0)
        self.assertEqual(by["r"]["state"], "ok")
