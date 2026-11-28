"""The doctor's unclaimable-queued sweep as a placer decision with an executor (DOCTOR-RETIREMENT.md row 10).

The legacy ``sweep_unclaimable_queued`` re-dispatched a queued row pinned to
``eligible_hosts`` that named no host with an online worker (2026-10-28: a
build pinned to a host that ran no worker unit sat queued for hours). The
disposition engine named the control-plane answer (``host_pin_unsatisfiable``
-> ``convert_pin_to_requirement``) but nothing produced the class and nothing
executed the action. This file pins the doctor's predicate on queued rows
shaped like the bus's ``GET /v1/jobs`` answer (2026-11-11 sample), then the
port: the placer loop decides it, the handler runs the bus's own pin
conversion on exactly that row, and both are refused for anything the doctor
refused plus a reasoned pin and a placer offer. Off by default:
``HIVE_CP_LIVE_ACTIONS_PLACER=convert_pin_to_requirement``.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from hive.cp import action_coverage, bus_client, live_registry, matrix, pin_conversion, runner
from hive.cp.store import cp_connection

NOW = 1_794_436_800.0
STALE = pin_conversion.STALE_QUEUE_SEC_DEFAULT


def _queued(**over) -> dict:
    """One queued job as the bus lists it (secrets stripped; the fields the sweep read)."""
    job = {
        "id": "01a1cd00-1234-7000-8000-000000000001",
        "kind": "build:zeroclaw",
        "status": "queued",
        "repo": "graeae-hive",
        "project": "ncz",
        "head_branch": "hv/x-20261111",
        "base_branch": "deploy/integrate-20261017",
        "description": "Build the thing.",
        "priority": 5,
        "eligible_hosts": ["hydra"],
        "eligible_kinds": None,
        "pin_reason": None,
        "placement_reason": None,
        "requirements": None,
        "required_capabilities": None,
        "claimed_by": None,
        "started_at": NOW - 2 * STALE,
        "retry_count": 0,
        "max_retries": 2,
        "result": {},
    }
    job.update(over)
    return job


def _agent(host, kind="zeroclaw", status="online"):
    return {"urn": f"urn:agent:{kind}:{host}:1", "host": host, "kind": kind, "status": status, "last_heartbeat": NOW}


AGENTS = [_agent("achilles"), _agent("typhon.lan"), _agent("hydra", kind="system"), _agent("minos", status="offline")]
LIVE = pin_conversion.worker_hosts(AGENTS)


# ---------------------------------------------------------------------------
# the doctor's predicate (characterisation)
# ---------------------------------------------------------------------------


def test_the_worker_hosts_are_the_online_worker_agents_hosts():
    assert {"achilles", "typhon"} == LIVE  # the watcher is not a worker; an offline worker does not count
    assert pin_conversion.worker_hosts([]) is None and pin_conversion.worker_hosts(None) is None
    assert pin_conversion.worker_hosts([_agent("hydra", kind="system")]) is None


def test_pins_are_read_as_a_list_or_a_json_string():
    assert pin_conversion.pinned_hosts(_queued(eligible_hosts='["Hydra", "proteus"]')) == ["hydra", "proteus"]
    assert pin_conversion.pinned_hosts(_queued(eligible_hosts="not json")) == []
    assert pin_conversion.pinned_hosts(_queued(eligible_hosts=None)) == []


def test_a_stale_queued_row_pinned_to_a_host_with_no_worker_is_acted_on():
    assert pin_conversion.refusal(_queued(), LIVE, now=NOW) == ""
    entry = pin_conversion.decision(_queued(), LIVE, now=NOW)
    assert entry["job_id"] == "01a1cd00-1234-7000-8000-000000000001"
    assert (entry["rule"], entry["action"], entry["tier"]) == (
        "host_pin_unsatisfiable",
        "convert_pin_to_requirement",
        "automatic",
    )
    assert entry["inputs"]["eligible_hosts"] == ["hydra"] and entry["inputs"]["worker_hosts"] == ["achilles", "typhon"]
    assert entry["inputs"]["queued_for_s"] == 2 * STALE


@pytest.mark.parametrize(
    ("over", "why"),
    [
        ({"eligible_hosts": ["achilles"]}, "pin_satisfiable"),  # a live worker host can still take it
        ({"eligible_hosts": ["hydra", "TYPHON"]}, "pin_satisfiable"),
        ({"eligible_hosts": None}, "unpinned"),  # unset eligibility is claimable by anyone
        ({"eligible_hosts": ["*"]}, "unpinned"),
        ({"claimed_by": "urn:agent:zeroclaw:achilles:1"}, "claimed"),
        ({"result": {"infrastructure_parked": True, "parked_at": NOW - 100}}, "infra_parked"),
        ({"result": json.dumps({"infrastructure_parked": True})}, "infra_parked"),
        ({"started_at": NOW - STALE + 1}, "young"),
        ({"status": "claimed"}, "not_queued:claimed"),
        ({"repo": "riskyeats"}, bus_client.LANE_B_REASON),
        ({"repo": None, "head_branch": "etlantis/hv-fix"}, bus_client.LANE_B_REASON),
        # the two guards the control plane adds to the doctor's predicate
        ({"pin_reason": "verify retry: avoid achilles (infrastructure failure)"}, "pin_reason"),
        ({"placement_reason": "live:offer:scheduler"}, "placer_offer"),
    ],
)
def test_what_the_doctor_refused_and_what_the_control_plane_adds(over, why):
    assert pin_conversion.refusal(_queued(**over), LIVE, now=NOW) == why
    assert pin_conversion.decision(_queued(**over), LIVE, now=NOW) is None


def test_an_owner_protected_row_is_never_converted(monkeypatch):
    monkeypatch.setenv("DLQ_PROTECT_KIND_PREFIXES", "build:zeroclaw")
    assert pin_conversion.refusal(_queued(), LIVE, now=NOW) == "dlq_protected"


def test_an_unreadable_worker_listing_never_guesses():
    assert pin_conversion.refusal(_queued(), None, now=NOW) == "workers_unknown"
    assert pin_conversion.decision(_queued(), None, now=NOW) is None


def test_the_stage_can_be_switched_off(monkeypatch):
    monkeypatch.setenv(pin_conversion.ENV, "0")
    assert pin_conversion.decision(_queued(), LIVE, now=NOW) is None
    with pytest.raises(live_registry.Refused, match="pin_conversion_disabled"):
        pin_conversion.convert_pin_to_requirement(_Client([]), _entry(), {})


# ---------------------------------------------------------------------------
# the tick
# ---------------------------------------------------------------------------


def test_entries_come_from_the_bus_snapshot_and_the_agent_listing():
    rows = [_queued(), _queued(id="x2", eligible_hosts=["achilles"]), _queued(id="x3", status="claimed")]
    bus = runner.BusReads(rows, base_url="http://bus.invalid", agents_fetcher=lambda _u: AGENTS)
    entries = pin_conversion.entries(bus, now=NOW)
    assert [e["job_id"] for e in entries] == ["01a1cd00-1234-7000-8000-000000000001"]


def test_the_placer_tick_emits_the_conversion(tmp_path):
    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}
    hosts = {
        "count": 1,
        "hosts": [
            {
                "host": "achilles",
                "urn": "urn:agent:system:achilles:w",
                "status": "online",
                "last_heartbeat": NOW - 5,
                "cpu_threads": 16,
                "ram_gb": 30,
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
                [_queued()],
                base_url="http://bus.invalid",
                hosts_fetcher=lambda _u: hosts,
                agents_fetcher=lambda _u: AGENTS,
            )
            decisions, failure = await runner.decide_placer(conn, [], now=NOW, bus=bus)
            return decisions, failure

    decisions, failure = asyncio.run(go())
    assert failure is None
    converts = [d for d in decisions if d["action"] == "convert_pin_to_requirement"]
    assert len(converts) == 1 and converts[0]["rule"] == "host_pin_unsatisfiable"


# ---------------------------------------------------------------------------
# the handler: the bus's own conversion, on exactly this row
# ---------------------------------------------------------------------------


class _Client:
    def __init__(self, rows, *, applied=1, status="converted", skipped=None):
        self.bus_job_rows = rows
        self.calls: list[tuple] = []
        self.report = {
            "applied": applied,
            "rows": [{"job_id": rows[0]["id"], "status": status}] if rows else [],
            "skipped": skipped or {"lane_b": [], "placer_offer": []},
        }

    def convert_pin(self, job_id, reason):
        self.calls.append((job_id, reason))
        return self.report


def _entry(job_id="01a1cd00-1234-7000-8000-000000000001"):
    return {
        "job_id": job_id,
        "rule": "host_pin_unsatisfiable",
        "action": "convert_pin_to_requirement",
        "tier": "automatic",
        "inputs": {"eligible_hosts": ["hydra"], "reason": "pinned to hydra, none of which runs a worker"},
    }


def test_the_handler_converts_exactly_the_decided_row():
    client = _Client([_queued()])
    report = pin_conversion.convert_pin_to_requirement(
        client, _entry(), {"job_id": "01a1cd00-1234-7000-8000-000000000001"}
    )
    assert client.calls == [("01a1cd00-1234-7000-8000-000000000001", "host_pin_unsatisfiable")]
    assert report["applied"] == 1


def test_a_conversion_the_bus_did_not_apply_is_a_refusal_with_its_status():
    client = _Client([_queued()], applied=0, status="pin_unsatisfiable")
    with pytest.raises(live_registry.Refused, match="not_converted:pin_unsatisfiable"):
        pin_conversion.convert_pin_to_requirement(client, _entry(), {})
    skipped = _Client([_queued()], applied=0, status="", skipped={"lane_b": [], "placer_offer": ["x"]})
    skipped.report["rows"] = []
    with pytest.raises(live_registry.Refused, match="not_converted:placer_offer"):
        pin_conversion.convert_pin_to_requirement(skipped, _entry(), {})


@pytest.mark.parametrize(
    ("row", "reason"),
    [
        (_queued(pin_reason="hardware: the T2 test host"), "pin_reason"),
        (_queued(claimed_by="urn:agent:zeroclaw:achilles:1"), "claimed"),
        (_queued(status="done"), "not_queued:done"),
        (_queued(eligible_hosts=None), "unpinned"),
        (_queued(repo="calliope"), bus_client.LANE_B_REASON),
        (_queued(placement_reason="live:offer:scheduler"), "placer_offer"),
    ],
)
def test_the_handler_re_checks_the_live_row(row, reason):
    client = _Client([row])
    with pytest.raises(live_registry.Refused, match=reason):
        pin_conversion.convert_pin_to_requirement(client, _entry(), {})
    assert client.calls == []


def test_the_handler_refuses_a_row_the_bus_no_longer_has():
    with pytest.raises(live_registry.Refused, match="no_bus_row"):
        pin_conversion.convert_pin_to_requirement(_Client([]), _entry(), {})


def test_the_handler_refuses_a_lane_b_row_the_runner_flagged():
    client = _Client([_queued()])
    with pytest.raises(live_registry.Refused, match=bus_client.LANE_B_REASON):
        pin_conversion.convert_pin_to_requirement(client, _entry(), {"lane_b_excluded": True})
    assert client.calls == []


def test_the_bus_client_posts_the_conversion_for_one_row():
    seen = {}

    class _Response:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return json.dumps({"applied": 1, "rows": []}).encode()

    def opener(request, timeout):
        seen["url"] = request.full_url
        seen["body"] = json.loads(request.data)
        return _Response()

    client = bus_client.HttpBusClient("http://bus.invalid", "urn:agent:system:cp:1", opener=opener)
    client.convert_pin("j1", "why")
    assert seen["url"] == "http://bus.invalid/v1/admin/cp/pins/convert"
    assert seen["body"] == {"apply": True, "job_ids": ["j1"], "limit": 1}


# ---------------------------------------------------------------------------
# off by default; registered for both loops; classified; in the matrix
# ---------------------------------------------------------------------------


def test_the_handler_is_registered_but_not_allowed_by_default():
    handler = pin_conversion.convert_pin_to_requirement
    assert live_registry.handler_for("placer", "convert_pin_to_requirement") is handler
    assert live_registry.handler_for("disposition", "convert_pin_to_requirement") is handler
    assert "convert_pin_to_requirement" not in bus_client.live_actions({}, loop="placer")
    assert "convert_pin_to_requirement" not in bus_client.live_actions({}, loop="disposition")
    assert "convert_pin_to_requirement" in bus_client.live_actions(
        {"HIVE_CP_LIVE_ACTIONS_PLACER": "offer,convert_pin_to_requirement"}, loop="placer"
    )
    assert action_coverage.classify("placer", "convert_pin_to_requirement") == "handler"
    assert action_coverage.classify("disposition", "convert_pin_to_requirement") == "handler"
    assert action_coverage.gaps() == []
    assert matrix.row_for("placer:host_pin_unsatisfiable:convert_pin_to_requirement:automatic") is not None
    assert matrix.row_for("disposition:host_pin_unsatisfiable:convert_pin_to_requirement:automatic") is not None


# ---------------------------------------------------------------------------
# review 2026-11-11: an unreadable started_at never crashes the decision or the tick
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("started", ["foo", {"x": 1}, [1], object()])
def test_an_unreadable_started_at_reads_as_just_queued(started):
    job = _queued(started_at=started)
    assert pin_conversion.queued_for(job, NOW) == 0.0
    # young by default; with the window at 0 the row is decided and still does not raise
    assert pin_conversion.refusal(job, LIVE, now=NOW) == "young"
    env = {pin_conversion.STALE_QUEUE_ENV: "0"}
    entry = pin_conversion.decision(job, LIVE, now=NOW, env=env)
    assert entry is not None and entry["inputs"]["queued_for_s"] == 0.0


def test_one_malformed_row_never_costs_the_others_their_decision(monkeypatch):
    monkeypatch.setenv(pin_conversion.STALE_QUEUE_ENV, "0")
    good = _queued(id="good-1")
    poisoned = _queued(id="bad-1", eligible_hosts=object())  # pinned_hosts survives it; decision may not
    real = pin_conversion.decision

    def flaky(job, live, **kw):
        if job.get("id") == "bad-1":
            raise RuntimeError("boom")
        return real(job, live, **kw)

    monkeypatch.setattr(pin_conversion, "decision", flaky)
    bus = runner.BusReads([poisoned, good], base_url="http://bus.invalid", agents_fetcher=lambda _u: AGENTS)
    assert [e["job_id"] for e in pin_conversion.entries(bus, now=NOW)] == ["good-1"]
