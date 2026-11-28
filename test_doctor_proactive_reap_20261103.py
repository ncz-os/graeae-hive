"""Proactive disk reaping (operator 2026-11-03: "reap those disks and the doctor
should know how to reap and proactively do it").

STUDIO reached 91% and PROTEUS / ACHILLES had earlier crises because nothing
reaped between the scratch reaper's 3-hour timer ticks. Workers now reap on
their own above 80% and report it on every heartbeat; this file covers the
bus and doctor halves:

1. BUS -- ``POST /v1/admin/hosts/{host}/maintenance`` records a reap (or
   drain) request on that host's worker agents; the heartbeat answer carries
   it back to the worker as ``directives``. Nothing else changes for a
   heartbeat with no request (old workers ignore the extra key).
2. DOCTOR -- :mod:`hive.workers.doctor_disk` reads per-host disk and reaper
   fields from heartbeats, requests a reap on a managed worker host above
   ``HIVE_DOCTOR_REAP_PCT`` (85) that has not reaped recently (bounded per
   host and per sweep), and when the worker says the reap was ineffective or
   the host stays above 92% after two attempts, drains it and files ONE
   needs_human decision per TTL. STUDIO and ARGOS are report-only.
3. CATALOG -- ``trigger_reaper`` / ``drain_worker`` name the real primitive and
   stay gated for the supervisor.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
import tomllib
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402
import pytest  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.workers import doctor_disk as dd  # noqa: E402
from hive.workers.doctor_state import DurableStateStore, MemoryBackend  # noqa: E402

ROOT = Path(__file__).resolve().parent
ADMIN = "unit-test-admin-token"  # test fixture value, not a credential
ADMIN_HDR = {"Authorization": f"Bearer {ADMIN}"}
NOW = 1793700000.0


# ── 1. bus: the maintenance request and the heartbeat directive ─────────────


class HostMaintenanceRouteTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from hive.bus import deps

        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        env = mock.patch.dict(
            os.environ,
            {"AGENT_BUS_DB": os.path.join(self._td.name, "maint.db"), "HIVE_BUS_ADMIN_TOKEN": ADMIN},
        )
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("HIVE_SHARED_SECRET", None)
        repository = mock.patch.object(deps, "_HIVE_REPO", None)
        repository.start()
        self.addCleanup(repository.stop)
        await hive_repo().init()
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t")

    async def asyncTearDown(self):
        await self.client.aclose()

    async def _register(self, kind="zeroclaw", host="hydra", slot="1") -> str:
        r = await self.client.post(
            "/v1/agents/register",
            json={
                "kind": kind,
                "runtime": kind,
                "host": host,
                "instance": f"hive-worker-{kind}-{slot}",
                "status": "online",
                "auth_method": "api",
            },
            headers=ADMIN_HDR,
        )
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()["urn"]

    async def _beat(self, urn, metadata=None):
        r = await self.client.post("/v1/agents/heartbeat", json={"urn": urn, "metadata": metadata or {}})
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    async def _request(self, host, body, actor, headers=ADMIN_HDR):
        return await self.client.post(
            f"/v1/admin/hosts/{host}/maintenance", json=body, headers={**headers, "X-Hive-Actor": actor}
        )

    async def test_reap_request_reaches_only_that_hosts_workers_through_the_heartbeat(self):
        w1 = await self._register("zeroclaw", "hydra", "1")
        w2 = await self._register("codex", "hydra", "2")
        other = await self._register("zeroclaw", "minos", "1")
        doctor = await self._register("doctor", "pythia", "1")
        self.assertNotIn("directives", await self._beat(w1))  # no request: the answer is unchanged
        r = await self._request("hydra", {"reap": True, "reason": "disk 88%"}, doctor)
        self.assertEqual(r.status_code, 200, r.text)
        body = r.json()
        self.assertEqual(sorted(body["agents"]), sorted([w1, w2]))
        at = body["reap_requested_at"]
        self.assertIsInstance(at, float)
        for urn in (w1, w2):
            got = await self._beat(urn, {"disk_pct": 88.0})
            self.assertEqual(got["directives"]["reap_requested_at"], at)
            self.assertNotIn("drain_requested_at", got["directives"])
        self.assertNotIn("directives", await self._beat(other))
        self.assertNotIn("directives", await self._beat(doctor))

    async def test_a_heartbeat_merge_keeps_the_request(self):
        w1 = await self._register()
        doctor = await self._register("doctor", "pythia")
        r = await self._request("hydra", {"reap": True}, doctor)
        at = r.json()["reap_requested_at"]
        await self._beat(w1, {"disk_pct": 90.0, "reaper_last_run": NOW})
        got = await self._beat(w1, {"disk_pct": 90.5})
        self.assertEqual(got["directives"]["reap_requested_at"], at)

    async def test_drain_request_carries_its_reason(self):
        w1 = await self._register()
        doctor = await self._register("doctor", "pythia")
        r = await self._request("hydra", {"drain": True, "reason": "reap ineffective at 95%"}, doctor)
        self.assertEqual(r.status_code, 200, r.text)
        got = await self._beat(w1)
        self.assertEqual(got["directives"]["drain_requested_at"], r.json()["drain_requested_at"])
        self.assertIn("reap ineffective", got["directives"]["drain_reason"])
        self.assertNotIn("reap_requested_at", got["directives"])

    async def test_route_needs_a_registered_actor_and_the_admin_tier(self):
        await self._register()
        doctor = await self._register("doctor", "pythia")
        r = await self.client.post("/v1/admin/hosts/hydra/maintenance", json={"reap": True}, headers=ADMIN_HDR)
        self.assertEqual(r.status_code, 401, r.text)
        r = await self._request("hydra", {"reap": True}, doctor, headers={})
        self.assertEqual(r.status_code, 403, r.text)
        r = await self._request("hydra", {"reap": True}, "urn:agent:nobody")
        self.assertIn(r.status_code, (401, 403), r.text)

    async def test_nothing_asked_or_no_worker_on_the_host_is_refused(self):
        await self._register()
        doctor = await self._register("doctor", "pythia")
        r = await self._request("hydra", {}, doctor)
        self.assertEqual(r.status_code, 422, r.text)
        r = await self._request("studio", {"reap": True}, doctor)
        self.assertEqual(r.status_code, 404, r.text)
        # a stale "online" worker row is not a live worker (Codex luna round)
        stale = await self._register("zeroclaw", "proteus")
        async with hive_repo().connection() as tx:
            await tx.execute("UPDATE agents SET last_heartbeat=? WHERE urn=?", (time.time() - 3600, stale))
            await tx.commit()
        r = await self._request("proteus", {"reap": True}, doctor)
        self.assertEqual(r.status_code, 404, r.text)
        r = await self._request("bad host!", {"reap": True}, doctor)
        self.assertIn(r.status_code, (404, 422), r.text)


# ── 2. doctor: the disk pass ────────────────────────────────────────────────


def store():
    return DurableStateStore(MemoryBackend(), refresh_secs=0.0)


def worker(host, slot=1, *, kind="zeroclaw", age=10.0, status="online", **meta):
    return {
        "urn": f"urn:agent:{kind}:{host}:{slot}",
        "kind": kind,
        "runtime": kind,
        "host": host,
        "status": status,
        "last_heartbeat": NOW - age,
        "metadata": dict(meta),
    }


def watcher(host, root_pct):
    return {
        "urn": f"urn:agent:system:{host}",
        "kind": "system",
        "host": host,
        "status": "online",
        "last_heartbeat": NOW - 5,
        "metadata": {
            "load": {
                "volumes": [{"mount": "/", "used_pct": root_pct}, {"mount": "/mnt/argonas/datapool", "used_pct": 1.3}]
            }
        },
    }


class Bus:
    """The doctor's two callables: the maintenance request and the broadcast."""

    def __init__(self, code=200):
        self.code = code
        self.requests: list[tuple[str, dict]] = []
        self.messages: list[tuple[str, dict]] = []
        self.at = NOW + 1

    def request(self, host, body):
        self.requests.append((host, dict(body)))
        out = {"host": host, "agents": [f"urn:{host}"]}
        if body.get("reap"):
            out["reap_requested_at"] = self.at
        if body.get("drain"):
            out["drain_requested_at"] = self.at
        return self.code, out

    def publish(self, topic, payload):
        self.messages.append((topic, payload))


def run(agents, *, state=None, bus=None, now=NOW, dry_run=False):
    state = state or store()
    bus = bus or Bus()
    bus.at = now + 1
    # the heartbeats are as fresh at ``now`` as they were at NOW
    agents = [{**a, "last_heartbeat": a["last_heartbeat"] + (now - NOW)} for a in agents]
    summary = dd.DiskPass(state=state, request=bus.request, publish=bus.publish, now=now, dry_run=dry_run).run(agents)
    return summary, state, bus


def test_host_view_reads_disk_and_reaper_fields_from_heartbeats():
    agents = [
        worker("hydra", 1, disk_pct=81.0, reaper_last_run=NOW - 100, reaper_freed_bytes=5 * 1024**3),
        worker("hydra", 2, disk_pct=81.4, reap_request_honored=NOW - 50, reaper_top_kept=[{"path": "/x", "bytes": 9}]),
        worker("proteus", 1, disk_pct=40.0, reap_ineffective=True),
        worker("minos", 1, disk_pct=99.0, age=3600.0),  # stale heartbeat: not evidence
        watcher("argos", 87.5),
        {
            "urn": "urn:agent:claude-code:studio",
            "kind": "claude-code",
            "host": "studio",
            "status": "online",
            "last_heartbeat": NOW,
            "metadata": {},
        },
    ]
    view = dd.host_view(agents, now=NOW)
    hydra = view["hydra"]
    assert hydra["managed"] is True and hydra["workers"] == 2
    assert hydra["disk_pct"] == pytest.approx(81.4)
    assert hydra["reaper_last_run"] == NOW - 100
    assert hydra["reap_request_honored"] == NOW - 50
    assert hydra["reaper_freed_bytes"] == 5 * 1024**3
    assert hydra["top_consumers"] == [{"path": "/x", "bytes": 9}]
    assert view["proteus"]["reap_ineffective"] is True
    assert "minos" not in view or view["minos"]["managed"] is False
    assert view["argos"]["managed"] is False and view["argos"]["disk_pct"] == pytest.approx(87.5)


def test_requests_a_reap_on_a_full_managed_host_with_no_recent_reap():
    summary, state, bus = run([worker("hydra", disk_pct=88.0, reaper_last_run=NOW - 7200)])
    assert bus.requests == [("hydra", {"reap": True, "reason": mock.ANY})]
    assert "88" in bus.requests[0][1]["reason"]
    assert summary["acted"].get("reap_requested") == 1
    rec = state.value(dd.record_key("hydra"))
    assert rec["attempts"] == 1 and rec["last_request"] == bus.at


@pytest.mark.parametrize(
    "meta",
    [
        {"disk_pct": 84.0},  # below the threshold
        {"disk_pct": 88.0, "reaper_last_run": NOW - 60},  # the worker just reaped
        {"disk_pct": 88.0, "build_busy": "bitbake pid 1"},  # the worker will not reap during a build
    ],
)
def test_no_request_when_not_needed(meta):
    _summary, _state, bus = run([worker("hydra", **meta)])
    assert bus.requests == []


def test_one_request_per_host_per_interval_and_a_per_sweep_cap(monkeypatch):
    monkeypatch.setattr(dd, "MAX_PER_SWEEP", 2)
    agents = [worker(h, disk_pct=90.0) for h in ("achilles", "cerberus", "hydra")]
    summary, state, bus = run(agents)
    assert len(bus.requests) == 2
    assert summary["skipped"].get("capped") == 1
    _summary, _state, bus2 = run(agents, state=state, now=NOW + 60)
    asked = {h for h, _ in bus2.requests}
    assert asked == {"achilles", "cerberus", "hydra"} - {h for h, _ in bus.requests}


def test_studio_argos_and_hosts_without_workers_are_report_only():
    agents = [
        worker("studio", disk_pct=91.0),
        worker("argos", disk_pct=95.0, reap_ineffective=True),
        watcher("pythia", 93.0),
    ]
    summary, _state, bus = run(agents)
    assert bus.requests == [] and bus.messages == []
    reported = {r["host"] for r in summary["report_only"]}
    assert reported == {"studio", "argos", "pythia"}


def test_reap_ineffective_drains_and_files_one_decision_per_ttl():
    top = [{"path": "/home/u/Projects/big", "bytes": 300 * 1024**3, "protected_by": "dirty"}]
    agents = [worker("achilles", disk_pct=95.0, reap_ineffective=True, reaper_last_run=NOW - 30, reaper_top_kept=top)]
    summary, state, bus = run(agents)
    assert ("achilles", {"drain": True, "reason": mock.ANY}) in bus.requests
    decisions = [p for t, p in bus.messages if t == "orchestrator.coordination"]
    assert len(decisions) == 1
    d = decisions[0]
    assert d["kind"] == "decision_request" and d["needs_human"] is True
    assert d["host"] == "achilles" and d["disk_pct"] == pytest.approx(95.0)
    assert d["top_consumers"] == top
    assert summary["acted"].get("escalated") == 1
    _s, _st, bus2 = run(agents, state=state, now=NOW + 600)
    assert bus2.messages == [] and bus2.requests == []
    _s, _st, bus3 = run(agents, state=state, now=NOW + dd.ESCALATE_TTL_SEC + 60)
    assert len([1 for t, _ in bus3.messages if t == "orchestrator.coordination"]) == 1


def test_already_draining_host_gets_the_decision_but_no_second_drain():
    agents = [worker("achilles", disk_pct=95.0, reap_ineffective=True, draining=True)]
    _summary, _state, bus = run(agents)
    assert all(not b.get("drain") for _h, b in bus.requests)
    assert len(bus.messages) == 1


def test_still_above_92_after_two_honoured_attempts_escalates():
    state = store()
    agents = [worker("cerberus", disk_pct=94.0)]
    _s, state, bus = run(agents, state=state)
    assert bus.requests[0][1].get("reap") is True
    # the worker honoured it, reaped, and the disk did not move
    t2 = NOW + dd.REQUEST_EVERY_SEC + 1
    agents = [worker("cerberus", disk_pct=94.0, reap_request_honored=bus.at, reaper_last_run=NOW - dd.RECENT_SEC)]
    _s, state, bus2 = run(agents, state=state, now=t2)
    assert [b.get("reap") for _h, b in bus2.requests] == [True]
    assert bus2.messages == []
    t3 = t2 + dd.REQUEST_EVERY_SEC + 1
    agents = [worker("cerberus", disk_pct=94.0, reap_request_honored=bus2.at, reaper_last_run=t2 - dd.RECENT_SEC)]
    summary, state, bus3 = run(agents, state=state, now=t3)
    assert any(b.get("drain") for _h, b in bus3.requests)
    assert len(bus3.messages) == 1
    assert "2 reap attempt" in bus3.messages[0][1]["decision"]


def test_episode_ends_when_the_disk_recovers():
    _s, state, _bus = run([worker("hydra", disk_pct=88.0)])
    assert state.value(dd.record_key("hydra"))
    run([worker("hydra", disk_pct=60.0)], state=state, now=NOW + 60)
    assert not state.value(dd.record_key("hydra"))


def test_dry_run_previews_without_writing():
    agents = [worker("hydra", disk_pct=88.0), worker("achilles", disk_pct=96.0, reap_ineffective=True)]
    summary, state, bus = run(agents, dry_run=True)
    assert bus.requests == [] and bus.messages == []
    assert summary["acted"].get("would_request") == 1 and summary["acted"].get("would_escalate") == 1
    assert state.value(dd.record_key("hydra")) is None


def test_failed_bus_request_is_not_an_attempt():
    _s, state, _bus = run([worker("hydra", disk_pct=88.0)], bus=Bus(code=500))
    assert not (state.value(dd.record_key("hydra")) or {}).get("attempts")


@pytest.mark.parametrize("switch", ["ENABLED", "proactive"])
def test_switches_refuse(monkeypatch, switch):
    if switch == "ENABLED":
        monkeypatch.setattr(dd, "ENABLED", False)
    else:
        from hive.workers import doctor_proactive

        monkeypatch.setattr(doctor_proactive, "ENABLED", False)
    summary, _state, bus = run([worker("hydra", disk_pct=99.0, reap_ineffective=True)])
    assert summary.get("refused") and bus.requests == [] and bus.messages == []


def test_doctor_wires_the_pass_to_the_bus(monkeypatch):
    from hive.workers import doctor

    sent = []

    def http(method, path, body=None, timeout=15.0):
        sent.append((method, path, body))
        return 200, {"host": "hydra", "agents": ["u"], "reap_requested_at": NOW}

    monkeypatch.setattr(doctor, "_http", http)
    monkeypatch.setattr(doctor, "_list_agents", lambda: [worker("hydra", age=0.0, disk_pct=89.0)])
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **k: None)
    monkeypatch.setattr(doctor, "STATE", store())
    summary = doctor.run_disk_pass(now=NOW)
    assert ("POST", "/v1/admin/hosts/hydra/maintenance", {"reap": True, "reason": mock.ANY}) in sent
    assert summary["acted"].get("reap_requested") == 1


def test_closure_sweep_runs_the_disk_pass():
    src = (ROOT / "hive" / "workers" / "doctor.py").read_text()
    body = src.split("def run_closure_sweep", 1)[1].split("\ndef ", 1)[0]
    assert "run_disk_pass(" in body


# ── 3. the supervisor catalog and the playbook ──────────────────────────────


def test_catalog_maps_trigger_reaper_and_drain_to_the_real_primitive_and_keeps_them_gated():
    tools = {t["name"]: t for t in json.loads((ROOT / "hive/core/supervisor/tools.json").read_text())["tools"]}
    for name in ("trigger_reaper", "drain_worker"):
        assert tools[name]["risk"] == "gated"
        assert "/v1/admin/hosts/{host}/maintenance" in tools[name]["primitive"]
    entry = next(
        e
        for e in tomllib.loads((ROOT / "hive/core/supervisor/playbook/infra.toml").read_text())["entry"]
        if e["id"] == "host_disk_full"
    )
    text = json.dumps(entry)
    assert "doctor_disk" in text and "reap_ineffective" in text


def test_host_health_reports_disk_and_reaper_facts():
    from hive.workers import supervisor_tools as st

    agents = [
        worker("hydra", 1, disk_pct=81.0, reaper_last_run=NOW - 100),
        worker("hydra", 2, disk_pct=93.5, reap_ineffective=True),
    ]
    out = st.host_health("hydra", agents, now=NOW)
    assert out["disk_pct"] == pytest.approx(93.5)
    assert out["reap_ineffective"] is True
    assert out["reaper_last_run_age_sec"] == pytest.approx(100.0)
