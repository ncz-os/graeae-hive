"""The admin / control-plane tier is orchestrator-only (operator, 2026-11-06).

``/v1/admin/*``, ``POST /v1/jobs/purge``, ``PUT /v1/cp/loops/{loop}`` and
``POST /v1/cp/replay`` used ``require_mutation_actor`` (or nothing), which only
checks that ``X-Hive-Actor`` names a registered, active agent -- so any of the
fleet's zeroclaw workers could requeue, reclassify or purge. They now use
``require_orchestrator_actor``: the actor's registered KIND must be in
``HIVE_ORCHESTRATOR_KINDS`` (default ``claude-code,codex,opencode,human,doctor,
system``). Worker routes (claim/next/update/release, heartbeat, register,
messages) keep their old gate.
"""

from __future__ import annotations

import asyncio
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402
from fastapi.routing import APIRoute  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

ADMIN_TOKEN = "admintok-20261106"
AUTH = {"Authorization": f"Bearer {ADMIN_TOKEN}"}

#: (method, path, json body) for every route the gate must cover.
GATED_CALLS = [
    ("POST", "/v1/admin/jobs/requeue", {"job_ids": ["nope"], "reason": "t"}),
    ("POST", "/v1/admin/jobs/review", {"job_id": "nope"}),
    ("POST", "/v1/admin/jobs/review-reroute", {"job_id": "nope"}),
    ("POST", "/v1/admin/jobs/offer", {"job_id": "nope", "hosts": ["hydra"], "reason": "t"}),
    ("POST", "/v1/admin/jobs/purge", {"job_ids": ["nope"]}),
    ("POST", "/v1/jobs/purge", {"ids": ["nope"], "status": "failed"}),
    ("POST", "/v1/admin/jobs/reclassify", {"job_ids": ["nope"], "reason": "t"}),
    ("POST", "/v1/admin/jobs/upstream", {"job_id": "nope", "url": "https://example.invalid/pr/1"}),
    ("POST", "/v1/admin/cp/approve", {"job_id": "nope", "approved_by": "t"}),
    ("POST", "/v1/admin/hosts/hydra/maintenance", {"reap": True}),
    ("GET", "/v1/admin/jobs/nope/history", None),
    ("PUT", "/v1/cp/loops/disposition", {"mode": "off"}),
    ("POST", "/v1/cp/replay", {"rows": []}),
]

#: Paths (method, path template) that must carry the orchestrator gate.
GATED_TEMPLATES = {
    ("POST", "/v1/agents/{urn_path:path}/plan-reset"),
    ("PUT", "/v1/cp/loops/{loop}"),
    ("POST", "/v1/cp/replay"),
    ("POST", "/v1/cp/questions/{question_id}/answer"),
    ("POST", "/v1/jobs/purge"),
    ("POST", "/v1/jobs/{job_id}/codex-authorization"),
}

#: Worker routes whose gate must NOT change.
WORKER_TEMPLATES = {
    ("POST", "/v1/jobs/next"),
    ("POST", "/v1/jobs/{job_id}/claim"),
    ("POST", "/v1/jobs/{job_id}/release"),
    ("PATCH", "/v1/jobs/{job_id}"),
    ("POST", "/v1/agents/heartbeat"),
    ("POST", "/v1/agents/register"),
    ("POST", "/v1/messages"),
    ("GET", "/v1/messages"),
}


def _run(coro):
    return asyncio.run(coro)


def _dependency_calls(dependant) -> set:
    found = set()
    for dep in dependant.dependencies:
        if dep.call is not None:
            found.add(dep.call)
        found |= _dependency_calls(dep)
    return found


def _api_routes():
    for route in agent_bus.app.routes:
        if isinstance(route, APIRoute):
            for method in route.methods:
                yield method, route.path, route


class _BusCase(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        root = Path(self._td.name)
        self.bus_path = str(root / "agents.db")
        env = mock.patch.dict(
            os.environ,
            {
                "AGENT_BUS_DB": self.bus_path,
                "HIVE_CP_DB": str(root / "cp.db"),
                "HIVE_BACKEND": "sqlite",
                "HIVE_BUS_ADMIN_TOKEN": ADMIN_TOKEN,
            },
            clear=False,
        )
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("HIVE_ORCHESTRATOR_KINDS", None)
        os.environ.pop("HIVE_SHARED_SECRET", None)
        _run(SqliteHiveRepository(self.bus_path).init())
        repo = mock.patch.object(_deps, "_HIVE_REPO", SqliteHiveRepository(self.bus_path))
        repo.start()
        self.addCleanup(repo.stop)

    def _agent(self, kind: str | None, *, urn_kind: str | None = None, status: str = "online") -> str:
        urn = f"urn:agent:{urn_kind or kind}:host:{kind}-{time.monotonic_ns()}"

        async def _seed():
            async with _deps.hive_repo().connection() as db:
                await db.execute(
                    "INSERT INTO agents (urn, kind, runtime, host, session_id, started_at, status, last_heartbeat) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (urn, kind, kind, "host", "s1", time.time(), status, time.time()),
                )
                await db.commit()

        _run(_seed())
        return urn

    def _call(self, method, path, body=None, *, actor=None, headers=None):
        hdrs = dict(AUTH)
        if actor:
            hdrs["X-Hive-Actor"] = actor
        hdrs.update(headers or {})

        async def _do():
            transport = httpx.ASGITransport(app=agent_bus.app)
            async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
                r = await c.request(method, path, json=body, headers=hdrs)
                try:
                    payload = r.json()
                except ValueError:
                    payload = r.text
                return r.status_code, payload

        return _run(_do())

    def assertOrchestratorOnly(self, status, payload):
        self.assertEqual(status, 403, payload)
        self.assertIn("orchestrator_only", str(payload))

    def assertNotOrchestratorRefusal(self, status, payload):
        self.assertNotIn("orchestrator_only", str(payload))
        self.assertNotIn(status, (401,), payload)


class OrchestratorGateTests(_BusCase):
    def test_zeroclaw_actor_is_refused_on_requeue(self):
        worker = self._agent("zeroclaw")
        status, payload = self._call("POST", "/v1/admin/jobs/requeue", {"job_ids": ["nope"]}, actor=worker)
        self.assertOrchestratorOnly(status, payload)

    def test_every_orchestrator_kind_passes_requeue(self):
        for kind in ("claude-code", "codex", "opencode", "doctor", "system", "human"):
            with self.subTest(kind=kind):
                actor = self._agent(kind)
                status, payload = self._call("POST", "/v1/admin/jobs/requeue", {"job_ids": ["nope"]}, actor=actor)
                self.assertEqual(status, 200, payload)

    def test_the_live_control_plane_actor_shape_passes(self):
        """HIVE_CP_ACTOR_URN on PYTHIA is a claude-code URN; the runner's writes must keep working."""
        actor = self._agent("claude-code", urn_kind="claude-code")
        self.assertTrue(actor.startswith("urn:agent:claude-code:"))
        status, payload = self._call("POST", "/v1/admin/jobs/requeue", {"job_ids": ["nope"]}, actor=actor)
        self.assertEqual(status, 200, payload)

    def test_worker_and_helper_kinds_are_refused(self):
        for kind in ("zeroclaw", "freebuff", "verifier", "hermes"):
            with self.subTest(kind=kind):
                actor = self._agent(kind)
                status, payload = self._call("POST", "/v1/admin/jobs/requeue", {"job_ids": ["nope"]}, actor=actor)
                self.assertOrchestratorOnly(status, payload)

    def test_unknown_kind_is_refused(self):
        actor = self._agent("mystery-kind")
        status, payload = self._call("POST", "/v1/admin/jobs/requeue", {"job_ids": ["nope"]}, actor=actor)
        self.assertOrchestratorOnly(status, payload)

    def test_blank_kind_falls_back_to_the_urn_segment(self):
        orchestrator = self._agent("", urn_kind="codex")
        status, payload = self._call("POST", "/v1/admin/jobs/requeue", {"job_ids": ["nope"]}, actor=orchestrator)
        self.assertEqual(status, 200, payload)
        worker = self._agent("", urn_kind="zeroclaw")
        status, payload = self._call("POST", "/v1/admin/jobs/requeue", {"job_ids": ["nope"]}, actor=worker)
        self.assertOrchestratorOnly(status, payload)

    def test_the_registered_kind_wins_over_the_urn_segment(self):
        spoof = self._agent("zeroclaw", urn_kind="claude-code")
        status, payload = self._call("POST", "/v1/admin/jobs/requeue", {"job_ids": ["nope"]}, actor=spoof)
        self.assertOrchestratorOnly(status, payload)

    def test_env_override_replaces_the_default_set(self):
        worker = self._agent("zeroclaw")
        claude = self._agent("claude-code")
        with mock.patch.dict(os.environ, {"HIVE_ORCHESTRATOR_KINDS": " Zeroclaw , ops "}):
            status, payload = self._call("POST", "/v1/admin/jobs/requeue", {"job_ids": ["nope"]}, actor=worker)
            self.assertEqual(status, 200, payload)
            status, payload = self._call("POST", "/v1/admin/jobs/requeue", {"job_ids": ["nope"]}, actor=claude)
            self.assertOrchestratorOnly(status, payload)

    def test_unregistered_or_missing_actor_keeps_the_old_refusals(self):
        status, _ = self._call("POST", "/v1/admin/jobs/requeue", {"job_ids": ["nope"]})
        self.assertEqual(status, 401)
        status, _ = self._call("POST", "/v1/admin/jobs/requeue", {"job_ids": ["nope"]}, actor="urn:agent:codex:x:y")
        self.assertEqual(status, 403)

    def test_inactive_orchestrator_is_refused(self):
        actor = self._agent("codex", status="offline")
        status, payload = self._call("POST", "/v1/admin/jobs/requeue", {"job_ids": ["nope"]}, actor=actor)
        self.assertEqual(status, 403, payload)

    def test_zeroclaw_is_refused_on_every_gated_route(self):
        worker = self._agent("zeroclaw")
        for method, path, body in GATED_CALLS:
            with self.subTest(route=f"{method} {path}"):
                status, payload = self._call(method, path, body, actor=worker)
                self.assertOrchestratorOnly(status, payload)

    def test_an_orchestrator_is_not_refused_by_the_gate_on_any_gated_route(self):
        actor = self._agent("claude-code")
        for method, path, body in GATED_CALLS:
            with self.subTest(route=f"{method} {path}"):
                status, payload = self._call(method, path, body, actor=actor)
                self.assertNotOrchestratorRefusal(status, payload)

    def test_replay_now_needs_an_actor(self):
        status, _ = self._call("POST", "/v1/cp/replay", {"rows": []})
        self.assertEqual(status, 401)


class WorkerRoutesUnchangedTests(_BusCase):
    def test_zeroclaw_can_still_poll_heartbeat_and_message(self):
        worker = self._agent("zeroclaw")
        status, payload = self._call("POST", f"/v1/jobs/next?agent_urn={worker}", None, actor=worker)
        self.assertIn(status, (200, 204), payload)
        status, payload = self._call("POST", "/v1/agents/heartbeat", {"urn": worker, "status": "online"}, actor=worker)
        self.assertEqual(status, 200, payload)
        status, payload = self._call(
            "POST", "/v1/messages", {"from_urn": worker, "topic": "t", "payload": {}}, actor=worker
        )
        self.assertEqual(status, 200, payload)


class RouteTableTests(unittest.TestCase):
    def test_every_admin_and_control_route_carries_the_orchestrator_gate(self):
        missing = []
        for method, path, route in _api_routes():
            gated = path.startswith("/v1/admin/") or (method, path) in GATED_TEMPLATES
            if gated and _deps.require_orchestrator_actor not in _dependency_calls(route.dependant):
                missing.append(f"{method} {path}")
        self.assertEqual(missing, [])

    def test_only_admin_and_control_routes_carry_the_gate(self):
        extra = []
        for method, path, route in _api_routes():
            gated = path.startswith("/v1/admin/") or (method, path) in GATED_TEMPLATES
            if not gated and _deps.require_orchestrator_actor in _dependency_calls(route.dependant):
                extra.append(f"{method} {path}")
        self.assertEqual(extra, [])

    def test_worker_routes_do_not_carry_the_gate(self):
        seen = set()
        for method, path, route in _api_routes():
            if (method, path) in WORKER_TEMPLATES:
                seen.add((method, path))
                self.assertNotIn(_deps.require_orchestrator_actor, _dependency_calls(route.dependant), path)
        self.assertEqual(seen, WORKER_TEMPLATES)


class KindPredicateTests(unittest.TestCase):
    def test_default_set(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("HIVE_ORCHESTRATOR_KINDS", None)
            self.assertEqual(
                _deps.orchestrator_kinds(),
                frozenset({"claude-code", "codex", "opencode", "human", "doctor", "system"}),
            )
            for kind in ("claude-code", "CODEX", " opencode "):
                self.assertTrue(_deps.is_orchestrator_kind(kind), kind)
            for kind in ("zeroclaw", "freebuff", "verifier", "", None, "unknown"):
                self.assertFalse(_deps.is_orchestrator_kind(kind), kind)

    def test_blank_override_falls_back_to_the_default(self):
        with mock.patch.dict(os.environ, {"HIVE_ORCHESTRATOR_KINDS": " , "}):
            self.assertIn("claude-code", _deps.orchestrator_kinds())

    def test_urn_kind(self):
        self.assertEqual(_deps.urn_kind("urn:agent:claude-code:studio:2bb420a1"), "claude-code")
        self.assertEqual(_deps.urn_kind("urn:agent:Codex:h:s"), "codex")
        for bad in ("", None, "operator", "urn:agent:", "urn:other:codex:h:s"):
            self.assertEqual(_deps.urn_kind(bad), "", bad)


if __name__ == "__main__":
    unittest.main()
