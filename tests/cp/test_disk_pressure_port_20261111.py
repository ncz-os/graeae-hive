"""The doctor's disk pass as a pool-manager decision with an executor (DOCTOR-RETIREMENT.md row 24).

The legacy ``run_disk_pass`` (``hive/workers/doctor_disk.py``) read every worker
heartbeat's disk and reaper facts, asked a managed host above
``HIVE_DOCTOR_REAP_PCT`` for a reap through ``POST /v1/admin/hosts/{host}/maintenance``,
and drained the host plus filed one ``needs_human`` decision when the reap was
ineffective or the host stayed above the hard line. The pool manager only
decided drain/quarantine and executed nothing. This file pins the doctor's
decisions on heartbeat rows shaped like the bus's ``GET /v1/agents`` answer
(2026-11-11: ``disk_pct``, ``reaper_last_run``, ``reap_request_honored``,
``reap_ineffective``, ``reaper_top_kept``, ``draining``, ``build_busy``), then
the port: the same view (``doctor_disk.host_view``, imported), the same
thresholds, the same escalation rule, as ``request_reap`` / ``drain_host``
decisions the pool manager's live executor carries out.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from hive.cp import action_coverage, bus_client, disk_pressure, live_registry, runner
from hive.cp.store import cp_connection
from hive.workers import doctor_disk

NOW = 1_794_436_800.0
HOST_KEY = disk_pressure.host_key


def _worker(host: str, **meta) -> dict:
    """One ``zeroclaw`` worker heartbeat row as the bus lists it (secrets stripped)."""
    metadata = {
        "current_job": None,
        "draining": False,
        "build_busy": "",
        "light_admitted": False,
        "load": {"cores": 14, "load1": 2.1, "mem_free_gib": 40.2},
        "gate_reason": "idle",
        "disk_full": "",
        "reaper_last_run": None,
        "reaper_freed_bytes": None,
        "disk_pct_before": None,
        "disk_pct_after": None,
        "reap_request_honored": None,
        "reaper_top_kept": [
            {"bytes": 94_660_529_047, "kind": "hive", "path": "<kept>", "protected_by": "git-dirty"},
            {"bytes": 38_657_420_425, "kind": "tmp", "path": "<kept>", "protected_by": "open-file/cwd"},
        ],
        "disk_pct": 40.0,
        "reap_enabled": True,
        "reap_ineffective": False,
    }
    metadata.update(meta)
    return {
        "urn": f"urn:agent:zeroclaw:{host}:{abs(hash(host)) % 10_000}",
        "host": host,
        "kind": "zeroclaw",
        "runtime": "zeroclaw",
        "status": "online",
        "last_heartbeat": NOW - 20,
        "metadata": metadata,
    }


def _watcher(host: str, used_pct: float) -> dict:
    return {
        "urn": f"urn:agent:system:{host}:watcher",
        "host": host,
        "kind": "system",
        "status": "online",
        "last_heartbeat": NOW - 10,
        "metadata": {"load": {"volumes": [{"mount": "/", "used_pct": used_pct}]}},
    }


AGENTS = [
    _worker("h-fine", disk_pct=59.9, reaper_last_run=NOW - 7200),
    _worker("h-hot", disk_pct=88.0),
    _worker("h-ineffective", disk_pct=93.5, reap_ineffective=True),
    _worker("h-build", disk_pct=86.0, build_busy="bitbake"),
    _worker("h-reaped", disk_pct=90.0, reaper_last_run=NOW - 60),
    _worker("h-excluded", disk_pct=95.0),  # named in the exclusion list below
    _watcher("h-watcher-only", 97.0),  # no worker: report-only
    {**_worker("h-stale", disk_pct=99.0), "last_heartbeat": NOW - 3600},  # not evidence
]
EXCLUDED = frozenset({"h-excluded"})


@pytest.fixture(autouse=True)
def _exclude(monkeypatch):
    monkeypatch.setattr(doctor_disk, "EXCLUDE_HOSTS", EXCLUDED)


# ---------------------------------------------------------------------------
# the doctor's view, imported, on the live heartbeat shape
# ---------------------------------------------------------------------------


def test_the_doctor_view_reads_the_worker_heartbeat_fields():
    view = doctor_disk.host_view(AGENTS, now=NOW)
    assert view["h-hot"]["disk_pct"] == 88.0 and view["h-hot"]["source"] == "worker"
    assert view["h-hot"]["managed"] is True
    assert view["h-ineffective"]["reap_ineffective"] is True
    assert view["h-build"]["build_busy"] == "bitbake"
    assert view["h-reaped"]["reaper_last_run"] == NOW - 60
    assert view["h-excluded"]["managed"] is False
    assert view["h-watcher-only"] == {
        **view["h-watcher-only"],
        "disk_pct": 97.0,
        "source": "system-watcher",
        "managed": False,
        "workers": 0,
    }
    assert "h-stale" not in view
    assert view["h-hot"]["top_consumers"][0]["bytes"] == 94_660_529_047


# ---------------------------------------------------------------------------
# the decision: the doctor's DiskPass rules, as pool-manager entries
# ---------------------------------------------------------------------------


def _decide(agents=AGENTS, history=None, now=NOW):
    view = doctor_disk.host_view(agents, now=now)
    return disk_pressure.decide(view, history or {}, now=now)


def _by_action(entries):
    out: dict[str, list[str]] = {}
    for entry in entries:
        out.setdefault(entry["action"], []).append(entry["inputs"]["host"])
    return out


def test_a_managed_host_above_the_threshold_gets_one_reap_request():
    entries = _decide()
    actions = _by_action(entries)
    assert actions[disk_pressure.ACT_REAP] == ["h-hot"]
    reap = next(e for e in entries if e["action"] == disk_pressure.ACT_REAP)
    assert reap["job_id"] == HOST_KEY("h-hot")
    assert reap["rule"] == disk_pressure.RULE_PRESSURE
    assert reap["tier"] == "automatic"
    assert reap["inputs"]["disk_pct"] == 88.0
    assert reap["inputs"]["threshold_pct"] == doctor_disk.REAP_PCT
    assert reap["inputs"]["attempts"] == 0
    assert reap["outcome"]["evidence"]["top_consumers"][0]["bytes"] == 94_660_529_047


def test_the_doctor_skips_are_the_ports_skips():
    actions = _by_action(_decide())
    reaped = set(actions.get(disk_pressure.ACT_REAP, ()))
    # a build holds the host; the worker reaped a minute ago; the excluded host and the
    # watcher-only host are report-only; a stale heartbeat is not evidence of the disk
    assert not reaped & {"h-build", "h-reaped", "h-excluded", "h-watcher-only", "h-stale", "h-fine"}


def test_an_ineffective_reap_drains_the_host_and_asks_once():
    entries = _decide()
    drains = [e for e in entries if e["action"] == disk_pressure.ACT_DRAIN]
    asks = [e for e in entries if e["action"] == "ask_human"]
    assert [e["inputs"]["host"] for e in drains] == ["h-ineffective"]
    assert [e["inputs"]["host"] for e in asks] == ["h-ineffective"]
    assert drains[0]["rule"] == asks[0]["rule"] == disk_pressure.RULE_ESCALATED
    assert drains[0]["tier"] == "automatic" and asks[0]["tier"] == "needs_approval"
    assert "ineffective" in asks[0]["outcome"]["question"]
    assert asks[0]["outcome"]["options"] == list(disk_pressure.ESCALATION_OPTIONS)
    # the drain and the question share the host key, so the executor's cooldown is per host
    assert drains[0]["job_id"] == asks[0]["job_id"] == HOST_KEY("h-ineffective")


def test_a_recent_escalation_is_not_repeated_inside_its_ttl():
    history = {"h-ineffective": {"escalated_at": NOW - doctor_disk.ESCALATE_TTL_SEC / 2}}
    actions = _by_action(_decide(history=history))
    assert "h-ineffective" not in actions.get(disk_pressure.ACT_DRAIN, [])
    assert "h-ineffective" not in actions.get("ask_human", [])
    stale = {"h-ineffective": {"escalated_at": NOW - doctor_disk.ESCALATE_TTL_SEC - 1}}
    assert "h-ineffective" in _by_action(_decide(history=stale))[disk_pressure.ACT_DRAIN]


def test_an_already_draining_host_is_asked_about_but_not_drained_again():
    agents = [_worker("h-ineffective", disk_pct=93.5, reap_ineffective=True, draining=True)]
    actions = _by_action(_decide(agents))
    assert disk_pressure.ACT_DRAIN not in actions
    assert actions["ask_human"] == ["h-ineffective"]


def test_spent_attempts_above_the_hard_line_escalate_once_the_request_was_honoured_or_went_unanswered():
    hot = [_worker("h-hot", disk_pct=93.0, reap_request_honored=NOW - 100)]
    # two attempts, the last one honoured: escalate (drain + question)
    history = {"h-hot": {"attempts": doctor_disk.MAX_ATTEMPTS, "last_request_at": NOW - 200}}
    actions = _by_action(_decide(hot, history))
    assert actions[disk_pressure.ACT_DRAIN] == ["h-hot"] and actions["ask_human"] == ["h-hot"]
    # the last request may still be honoured (recent, unanswered): nothing yet
    pending = [_worker("h-hot", disk_pct=93.0)]
    history = {"h-hot": {"attempts": doctor_disk.MAX_ATTEMPTS, "last_request_at": NOW - 200}}
    assert _by_action(_decide(pending, history)) == {}
    # unanswered for two request intervals: escalate
    history = {
        "h-hot": {"attempts": doctor_disk.MAX_ATTEMPTS, "last_request_at": NOW - 2 * doctor_disk.REQUEST_EVERY_SEC}
    }
    assert _by_action(_decide(pending, history))[disk_pressure.ACT_DRAIN] == ["h-hot"]


def test_spent_attempts_under_the_hard_line_wait():
    hot = [_worker("h-hot", disk_pct=88.0, reap_request_honored=NOW - 100)]
    history = {"h-hot": {"attempts": doctor_disk.MAX_ATTEMPTS, "last_request_at": NOW - 200}}
    assert _decide(hot, history) == []


def test_a_recent_request_is_not_repeated():
    history = {"h-hot": {"attempts": 1, "last_request_at": NOW - doctor_disk.REQUEST_EVERY_SEC / 2}}
    assert disk_pressure.ACT_REAP not in _by_action(_decide(history=history))
    history = {"h-hot": {"attempts": 1, "last_request_at": NOW - doctor_disk.REQUEST_EVERY_SEC - 1}}
    reap = next(e for e in _decide(history=history) if e["action"] == disk_pressure.ACT_REAP)
    assert reap["inputs"]["attempts"] == 1


def test_the_per_tick_cap_is_the_doctors(monkeypatch):
    agents = [_worker(f"h-hot-{i}", disk_pct=86.0 + i) for i in range(5)]
    entries = _decide(agents)
    assert len([e for e in entries if e["action"] == disk_pressure.ACT_REAP]) == doctor_disk.MAX_PER_SWEEP
    # the hottest hosts first, as the doctor sorted them
    assert [e["inputs"]["host"] for e in entries] == ["h-hot-4", "h-hot-3"]


def test_a_host_back_under_the_threshold_closes_its_episode():
    cool = [_worker("h-hot", disk_pct=70.0)]
    entries = _decide(cool, {"h-hot": {"attempts": 1, "last_request_at": NOW - 400}})
    assert [(e["rule"], e["action"]) for e in entries] == [(disk_pressure.RULE_RECOVERED, "wait")]
    assert entries[0]["job_id"] == HOST_KEY("h-hot")
    # with no episode there is nothing to close
    assert _decide(cool, {}) == []


# ---------------------------------------------------------------------------
# the history: the executor's own records are the attempt ledger
# ---------------------------------------------------------------------------


def _record(host, action, *, at, executed=True, rule=None, mode=None):
    return (
        HOST_KEY(host),
        rule
        or (
            disk_pressure.RULE_ESCALATED
            if action in (disk_pressure.ACT_DRAIN, "ask_human")
            else disk_pressure.RULE_PRESSURE
        ),
        action,
        mode or ("live" if executed else "dry_run"),
        json.dumps({"executed": executed}),
        at,
    )


def test_history_counts_executed_requests_since_the_last_recovery():
    rows = [
        _record("h-hot", disk_pressure.ACT_REAP, at=NOW - 9000),  # before the recovery: an old episode
        _record("h-hot", "wait", at=NOW - 8000, rule=disk_pressure.RULE_RECOVERED, mode="dry_run", executed=False),
        _record("h-hot", disk_pressure.ACT_REAP, at=NOW - 4000),
        _record("h-hot", disk_pressure.ACT_REAP, at=NOW - 2000, executed=False),  # a failed call: not an attempt
        _record("h-hot", disk_pressure.ACT_REAP, at=NOW - 1000),
        _record("h-other", disk_pressure.ACT_DRAIN, at=NOW - 500),
        _record("h-asked", "ask_human", at=NOW - 300, executed=False),
    ]
    history = disk_pressure.history_from_records(rows, now=NOW)
    assert history["h-hot"] == {"attempts": 2, "last_request_at": NOW - 1000, "escalated_at": None}
    assert history["h-other"]["escalated_at"] == NOW - 500
    assert history["h-asked"]["escalated_at"] == NOW - 300  # a recorded question is the escalation too


def test_history_is_read_from_the_store(tmp_path):
    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    "d1",
                    HOST_KEY("h-hot"),
                    "pool_manager",
                    disk_pressure.RULE_PRESSURE,
                    disk_pressure.ACT_REAP,
                    "automatic",
                    "live",
                    "{}",
                    json.dumps({"executed": True}),
                    NOW - 100,
                ),
            )
            await conn.commit()
            return await disk_pressure.history(conn, now=NOW)

    assert asyncio.run(go())["h-hot"]["attempts"] == 1


# ---------------------------------------------------------------------------
# the handlers: the bus maintenance request the worker honours
# ---------------------------------------------------------------------------


class _Client:
    def __init__(self):
        self.calls: list[tuple] = []

    def request_host_maintenance(self, host, *, reap=False, drain=False, reason=""):
        self.calls.append((host, reap, drain, reason))
        return {"host": host, "agents": [f"urn:agent:zeroclaw:{host}:1"], "reap_requested_at": NOW}


def _entry(host="h-hot", action=disk_pressure.ACT_REAP, **inputs):
    base = {"host": host, "disk_pct": 88.0, "threshold_pct": doctor_disk.REAP_PCT, "draining": False}
    base.update(inputs)
    return {
        "job_id": HOST_KEY(host),
        "rule": disk_pressure.RULE_PRESSURE,
        "action": action,
        "tier": "automatic",
        "inputs": base,
    }


def test_request_reap_posts_the_maintenance_request():
    client = _Client()
    response = disk_pressure.request_reap(client, _entry(), {})
    assert client.calls == [("h-hot", True, False, client.calls[0][3])]
    assert "88.0%" in client.calls[0][3]
    assert response["reap_requested_at"] == NOW


def test_drain_host_posts_the_drain_request():
    client = _Client()
    disk_pressure.drain_host(client, _entry(action=disk_pressure.ACT_DRAIN, disk_pct=93.5, why="ineffective"), {})
    assert client.calls[0][:3] == ("h-hot", False, True)
    assert client.calls[0][3].startswith("control plane: ")


@pytest.mark.parametrize(
    ("entry", "row", "reason"),
    [
        (_entry(host=""), {}, "no_host"),
        (_entry(host="h-excluded"), {}, "excluded_host"),
        (_entry(disk_pct=50.0), {}, "below_threshold"),
        (_entry(), {"repo": "riskyeats"}, bus_client.LANE_B_REASON),
        (_entry(), {"lane_b_excluded": True}, bus_client.LANE_B_REASON),
    ],
)
def test_the_reap_handler_refuses_what_the_doctor_refused(entry, row, reason):
    client = _Client()
    with pytest.raises(live_registry.Refused, match=reason):
        disk_pressure.request_reap(client, entry, row)
    assert client.calls == []


def test_the_drain_handler_refuses_a_host_already_draining():
    client = _Client()
    with pytest.raises(live_registry.Refused, match="already_draining"):
        disk_pressure.drain_host(client, _entry(action=disk_pressure.ACT_DRAIN, disk_pct=93.5, draining=True), {})
    assert client.calls == []


def test_the_stage_can_be_switched_off(monkeypatch):
    monkeypatch.setenv(disk_pressure.ENV, "0")
    with pytest.raises(live_registry.Refused, match="disk_pressure_disabled"):
        disk_pressure.request_reap(_Client(), _entry(), {})
    assert disk_pressure.decide(doctor_disk.host_view(AGENTS, now=NOW), {}, now=NOW) == []


def test_the_bus_client_posts_the_maintenance_request_with_the_actor():
    seen = {}

    class _Response:
        def __init__(self, body):
            self.body = body

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return self.body

    def opener(request, timeout):
        seen["url"] = request.full_url
        seen["headers"] = {k.lower(): v for k, v in request.header_items()}
        seen["body"] = json.loads(request.data)
        return _Response(json.dumps({"host": "h-hot", "reap_requested_at": NOW}).encode())

    client = bus_client.HttpBusClient("http://bus.invalid", "urn:agent:system:cp:1", opener=opener)
    client.request_host_maintenance("H-Hot", reap=True, reason="disk 88%")
    assert seen["url"] == "http://bus.invalid/v1/admin/hosts/h-hot/maintenance"
    assert seen["body"] == {"reap": True, "drain": False, "reason": "disk 88%"}
    assert seen["headers"]["x-hive-actor"] == "urn:agent:system:cp:1"
    assert "authorization" not in seen["headers"]


def test_the_admin_bearer_rides_only_the_maintenance_call_and_only_when_configured(monkeypatch):
    seen: list[dict] = []

    class _Response:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return b"{}"

    def opener(request, timeout):
        seen.append({k.lower(): v for k, v in request.header_items()})
        return _Response()

    monkeypatch.setenv(bus_client.ADMIN_TOKEN_ENV, "secret-token")
    client = bus_client.HttpBusClient("http://bus.invalid", "urn:agent:system:cp:1", opener=opener)
    client.request_host_maintenance("h-hot", drain=True, reason="x")
    client.requeue("j1", "r")
    assert seen[0]["authorization"] == "Bearer secret-token"
    assert "authorization" not in seen[1]


# ---------------------------------------------------------------------------
# off by default; registered; classified; wired into the pool manager's tick
# ---------------------------------------------------------------------------


def test_the_handlers_are_registered_but_not_allowed_by_default():
    assert live_registry.handler_for("pool_manager", disk_pressure.ACT_REAP) is disk_pressure.request_reap
    assert live_registry.handler_for("pool_manager", disk_pressure.ACT_DRAIN) is disk_pressure.drain_host
    assert bus_client.live_actions({}, loop="pool_manager") == frozenset()
    allowed = bus_client.live_actions(
        {"HIVE_CP_LIVE_ACTIONS_POOL_MANAGER": "request_reap,drain_host"}, loop="pool_manager"
    )
    assert allowed == {disk_pressure.ACT_REAP, disk_pressure.ACT_DRAIN}
    assert action_coverage.classify("pool_manager", disk_pressure.ACT_REAP) == "handler"
    assert action_coverage.classify("pool_manager", disk_pressure.ACT_DRAIN) == "handler"
    assert action_coverage.gaps() == []


def test_the_pool_manager_tick_emits_the_disk_decisions(tmp_path):
    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}
    hosts = {
        "count": 1,
        "hosts": [
            {
                "host": "h-hot",
                "urn": "urn:agent:system:h-hot:watcher",
                "status": "online",
                "last_heartbeat": NOW - 5,
                "cpu_threads": 16,
                "ram_gb": 64,
                "arch": "amd64",
                "gpus": [],
                "load_1min": 1.0,
                "ram_used_pct": 30.0,
            }
        ],
    }

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            bus = runner.BusReads(
                [], base_url="http://bus.invalid", hosts_fetcher=lambda _url: hosts, agents_fetcher=lambda _url: AGENTS
            )
            decisions, failure = await runner.decide_pool_manager(conn, [], now=NOW, bus=bus)
            return decisions, failure

    decisions, failure = asyncio.run(go())
    assert failure is None
    reaps = [d for d in decisions if d["action"] == disk_pressure.ACT_REAP]
    assert [d["inputs"]["host"] for d in reaps] == ["h-hot"]
    assert reaps[0]["job_id"] == HOST_KEY("h-hot")
    assert {d["action"] for d in decisions if d["rule"] == disk_pressure.RULE_ESCALATED} == {"drain_host", "ask_human"}


def test_a_recovery_closes_the_attempts_but_not_the_escalation_window():
    """The doctor forgot its per-host record on recovery but kept the separate escalation marker (its own TTL):
    a host that recovers and runs hot again inside the TTL is not drained and asked a second time."""
    rows = [
        _record("h-hot", disk_pressure.ACT_REAP, at=NOW - 5000),
        _record("h-hot", disk_pressure.ACT_DRAIN, at=NOW - 4000),
        _record("h-hot", "ask_human", at=NOW - 4000, executed=False),
        _record("h-hot", "wait", at=NOW - 3000, rule=disk_pressure.RULE_RECOVERED, mode="dry_run", executed=False),
    ]
    history = disk_pressure.history_from_records(rows, now=NOW)
    assert history["h-hot"] == {"attempts": 0, "last_request_at": None, "escalated_at": NOW - 4000}
    ineffective = [_worker("h-hot", disk_pct=93.5, reap_ineffective=True)]
    assert _decide(ineffective, history) == []  # inside ESCALATE_TTL_SEC: no second drain or question
    expired = {"h-hot": {**history["h-hot"], "escalated_at": NOW - doctor_disk.ESCALATE_TTL_SEC - 1}}
    assert _by_action(_decide(ineffective, expired))[disk_pressure.ACT_DRAIN] == ["h-hot"]
