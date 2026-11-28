"""Tests can never reach the live bus; a fake-clock ``since`` heals (orchestrator 2026-11-02).

Five LIVE rows (01a19d43-0e2d, 01a19d03-1a89, 01a19ca9-2af8, 01a19c59-2ca2,
01a1926d-d8a8) carried ``result.doctor_next.since = 1000``: a sweep run by the
test suite with ``now=1000.0`` reached the real bus, because the suite's fleet
env (tests/fixtures/test_fleet_env.json) declares the LIVE bus address and the
doctor reads it into ``HIVE_URL`` at import. conftest now refuses every
non-loopback HTTP call from a test (and fails the test that tried), and
``with_since`` restarts an implausible ``since`` so those rows heal.
"""

from __future__ import annotations

import contextlib
import urllib.request

import pytest

from hive.workers import doctor
from hive.workers import doctor_closure as dc
from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

LIVE_BUS = "http://192.168.207.67:5005"
NOW = 1793644000.0


@pytest.mark.refused_network_expected
def test_a_live_sweep_in_a_test_makes_zero_network_calls(monkeypatch):
    """dry_run=False, a fake clock, HIVE_URL = the live bus: nothing leaves the process."""
    monkeypatch.setenv("HIVE_URL", LIVE_BUS)
    monkeypatch.setattr(doctor, "HIVE_URL", LIVE_BUS)
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor, "STATE", DurableStateStore(MemoryBackend(), refresh_secs=0))
    monkeypatch.setattr(doctor.review_queue, "load_roster", lambda: [{"id": "m", "model_id": "m"}])
    reached = []
    real_socket = __import__("socket").create_connection

    def no_socket(address, *a, **k):
        reached.append(address)
        return real_socket(("127.0.0.1", 9), timeout=0.01)  # refused locally, never the bus

    monkeypatch.setattr("socket.create_connection", no_socket)
    guard = urllib.request.urlopen  # conftest's guard
    attempts = []

    def counting(req, *a, **k):
        attempts.append(getattr(req, "full_url", str(req)))
        return guard(req, *a, **k)

    monkeypatch.setattr(urllib.request, "urlopen", counting)
    with contextlib.suppress(RuntimeError):  # a refused listing is the expected outcome
        doctor.run_remediation_sweep(dry_run=False, now=1000.0)
    assert attempts, "the sweep did try the bus"
    assert reached == []  # zero network connections


@pytest.mark.refused_network_expected
def test_the_guard_refuses_a_write_and_answers_a_read_locally():
    with pytest.raises(OSError, match="test isolation"):
        urllib.request.urlopen(urllib.request.Request(LIVE_BUS + "/v1/jobs/x", data=b"{}", method="PATCH"), timeout=1)
    with urllib.request.urlopen(LIVE_BUS + "/v1/jobs?limit=5", timeout=1) as reply:
        assert reply.status == 200 and b'"jobs": []' in reply.read()


def test_the_bus_env_points_at_a_reserved_test_name_inside_a_test():
    import os

    for name in ("HIVE_URL", "HIVE_BUS_URL", "HIVE_BASE_URL"):
        assert os.environ[name] == "http://hive-test-bus.invalid:5005"


@pytest.mark.parametrize("since", [1000, 1000.0, 0, -5, "1000", None, True, 999_999_999])
def test_an_implausible_since_restarts_at_now(since):
    old = {"reason": "not_pushed", "action": "a", "owner": "operator", "since": since}
    new = dc.with_since({"reason": "not_pushed", "action": "a", "owner": "operator"}, old, now=NOW)
    assert new["since"] == NOW


def test_a_plausible_since_is_kept():
    old = {"reason": "not_pushed", "action": "a", "owner": "operator", "since": NOW - 3600}
    assert (
        dc.with_since({"reason": "not_pushed", "action": "a", "owner": "operator"}, old, now=NOW)["since"] == NOW - 3600
    )


def test_a_live_row_with_since_1000_is_rewritten_on_the_next_sweep():
    """The five live rows: same reason/action/owner, since=1000 -> one PATCH that heals it."""
    row = {
        "id": "01a19ca9-2af8-7b1d-aa05-c45b2ba5b4a3",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "meta-cix",
        "result": {"head_sha": "a" * 40, "commits": ["a" * 40], "remote_verified": False, "pushed": False},
    }
    nxt = dc.doctor_next_for(row, {"closure": "not_pushed"})
    row["result"]["doctor_next"] = {**nxt, "since": 1000}
    patches = []
    dc.closure_sweep(
        [row],
        state=DurableStateStore(MemoryBackend(), refresh_secs=0.0),
        children=lambda r: [],
        pick=lambda r: [],
        submit=lambda *a: "x",
        patch_result=lambda r, u: patches.append(u) or True,
        publish=lambda t, p: None,
        agents=lambda: [],
        now=NOW,
    )
    assert patches and patches[0]["doctor_next"]["since"] == NOW
