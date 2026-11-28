"""The doctor safety rails move into the control plane (06:07Z program port 3).

``hive/workers/doctor_gates.py`` held three rails the doctor's sweeps used:
the destructive-action APPROVAL gate (scoped, expiring, single-use grants), the
PURGE contracts (one intent per route: where it goes, which key carries the
ids, what the response means) and the RESTART allowlist (the fleet-inventory
target table + resolver; production hosts never). With zc-doctor gone these
rails must live where the surviving actors are -- the deployer loop and the
live handlers -- so DOCTOR-RETIREMENT.md row 32 (``doctor_gates``,
"not moved yet") moves to ``hive/cp/gates.py`` and the doctor module keeps only
wrappers and the doctor's own env knobs.

This pins:

* the doctor's rail semantics verbatim (digest stability, grant lifecycle,
  purge request/response accounting including its exact-vs-attribution rules,
  restart resolution order);
* the port: the doctor names are aliases of the cp ones (one home), the doctor
  ApprovalGate subclass is driven by the doctor's env knobs, the bus client's
  purge call is built by the shared contract, and the deployer's blocklist and
  target resolver come from the same table.
"""

from __future__ import annotations

import pytest

from hive.cp import gates, live_deployer
from hive.cp.bus_client import HttpBusClient
from hive.workers import doctor_gates
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

NOW = 1_762_000_000.0


def _store():
    return DurableStateStore(MemoryBackend())


# ---------------------------------------------------------------------------
# Approval gate (characterisation: these pin what exists).
# ---------------------------------------------------------------------------


def test_the_digest_is_stable_across_process_and_part_order():
    # an approval recorded before a restart must still match after it
    assert gates.action_digest("restart_service", host="hydra", service="w") == gates.action_digest(
        "restart_service", service="w", host="hydra"
    )
    assert gates.action_digest("restart_service", host="hydra", service="w") != gates.action_digest(
        "restart_service", host="hydra", service="x"
    )
    assert gates.action_digest("dlq_remove", job_ids=["a", "b"]) == gates.action_digest("dlq_remove", job_ids=["a", "b"])


def test_a_grant_needs_a_known_action_and_an_operator_identity():
    gate = gates.ApprovalGate(_store(), gate_enabled=True, auto_approve=False, ttl=900.0)
    with pytest.raises(ValueError):
        gate.record_approval("launch_missiles", "x" * 32, by="operator:test")
    with pytest.raises(ValueError):
        gate.record_approval("dlq_remove", "x" * 32, by="someone-else:test")
    with pytest.raises(ValueError):
        gate.record_approval("dlq_remove", "x" * 32, by="operator:")
    gate.record_approval("dlq_remove", "x" * 32, by="operator:test")  # the real shape works


def test_a_grant_is_scoped_expiring_and_single_use():
    store = _store()
    gate = gates.ApprovalGate(store, gate_enabled=True, auto_approve=False, ttl=900.0)
    digest = gates.action_digest("dlq_remove", job_ids=["j1"])
    gate.record_approval("dlq_remove", digest, by="operator:test")
    assert gate.approved("dlq_remove", digest) is True
    # require() consumes the grant: the second call must refuse
    assert gate.require("dlq_remove", job_ids=["j1"]) is None
    assert gate.approved("dlq_remove", digest) is False
    refusal = gate.require("dlq_remove", job_ids=["j1"])
    assert "needs a scoped operator grant" in refusal
    assert digest[:12] in refusal


def test_a_non_destructive_kind_needs_no_grant():
    gate = gates.ApprovalGate(_store(), gate_enabled=True, auto_approve=False, ttl=900.0)
    assert gate.require("say_hello", what="x") is None


def test_a_revoked_grant_is_gone():
    gate = gates.ApprovalGate(_store(), gate_enabled=True, auto_approve=False, ttl=900.0)
    digest = gates.action_digest("cancel_jobs", job_ids=["j"])
    gate.record_approval("cancel_jobs", digest, by="operator:test")
    gate.revoke(digest)
    assert gate.approved("cancel_jobs", digest) is False


def test_the_ttl_is_clamped_to_fifteen_minutes():
    gate = gates.ApprovalGate(_store(), gate_enabled=True, auto_approve=False, ttl=100_000.0)
    assert gate.ttl == 900.0


# ---------------------------------------------------------------------------
# Purge contracts (characterisation).
# ---------------------------------------------------------------------------


def test_the_purge_intents_pair_each_route_with_its_own_keys():
    path, body = gates.purge_request("cancel_failed", ["a", "b"], "why")
    assert path == "/v1/jobs/purge"
    assert body == {"status": "failed", "ids": ["a", "b"], "reason": "why"}
    path, body = gates.purge_request("dlq_remove", ["c"], "why")
    assert path == "/v1/admin/jobs/purge"
    assert body == {"job_ids": ["c"], "reason": "why"}


def test_an_unknown_intent_raises_instead_of_guessing():
    # the ids/job_ids mismatch happened because a path was guessed
    with pytest.raises(KeyError):
        gates.purge_request("mystery", ["a"], "why")


def test_the_result_counts_only_what_the_route_confirmed():
    # dlq_remove: the route names what it deleted; a skip is never counted
    out = gates.purge_result("dlq_remove", {"ok": ["a"], "skipped_not_dead_letter": ["b"]}, ["a", "b"])
    assert out["removed"] == 1
    assert out["skipped"] == ["b"]
    assert out["partial"] is True
    assert out["attributed"] is False
    # cancel_failed with named ids: the named list is the exact truth over the count
    out = gates.purge_result("cancel_failed", {"deleted": 5, "matched_ids": ["x"]}, ["x", "y"])
    assert out["removed"] == 1
    assert out["skipped"] == ["y"]
    assert out["attributed"] is False


def test_a_count_without_ids_is_an_attribution_not_an_observation():
    out = gates.purge_result("cancel_failed", {"deleted": 1}, ["a", "b"])
    assert out["removed"] == 1
    assert out["skipped"] == ["b"]
    assert out["partial"] is True
    assert out["attributed"] is True  # the caller must not print skipped as observed


def test_a_count_only_partial_purge_reports_the_shortfall_as_skipped():
    # review 2026-11-10: the shared tail attributed the shortfall only to
    # `untouched`, so a dlq_remove count-only partial purge arrived as
    # partial:True beside an empty skipped list. The docstring promises the
    # shortfall is attributed against the tail of the requested list.
    out = gates.purge_result("dlq_remove", {"ok": 1}, ["a", "b"])
    assert out["removed"] == 1
    assert out["partial"] is True
    assert out["skipped"] == ["b"]  # red today: [] -- attribution lives only in untouched
    assert out["untouched"] == ["b"]
    assert out["attributed"] is True
    # a route-named skip and the attribution merge without duplicates
    out = gates.purge_result("dlq_remove", {"ok": 1, "skipped_not_dead_letter": ["b"]}, ["a", "b", "c"])
    assert out["skipped"] == ["b", "c"]


def test_an_id_list_field_is_never_iterated_as_a_string():
    assert gates._as_id_list("ok") == []
    assert gates._as_id_list(["a", 2]) == ["a", "2"]
    assert gates._as_id_list(None) == []


# ---------------------------------------------------------------------------
# Restart allowlist (characterisation).
# ---------------------------------------------------------------------------


def _targets():
    return {
        "hydra": {"address": "10.0.0.1", "user": "jasonperlow", "auth": "key"},
        "cixmini": {"address_env": "CIXMINI_IP", "user_env": "DOCTOR_CIXMINI_SUDO_USER", "user": "mini", "auth": "password", "password_env": "CIXMINI_SSH_PASSWORD"},
    }


def _resolve(host, env, targets=None):
    import hive.cp.gates as g

    old = g.RESTART_TARGETS
    g.RESTART_TARGETS = dict(targets if targets is not None else _targets())
    try:
        return g.resolve_restart_target(host, env)
    finally:
        g.RESTART_TARGETS = old


def test_the_blocklist_is_checked_first_and_wins(monkeypatch):
    # a stale allowlist entry must not re-open ARGOS
    target, refusal = _resolve("argos", {})
    assert target is None
    assert "blocklist" in refusal
    target, refusal = _resolve("pythia", {})
    assert target is None
    assert "blocklist" in refusal


def test_an_unknown_host_is_refused_and_the_known_targets_are_named():
    target, refusal = _resolve("cixmini2", {})
    assert target is None
    assert "is not a restart target" in refusal
    assert "hydra" in refusal  # the list is offered so the prompt cannot invent one


def test_a_target_without_an_address_names_the_variable_to_set():
    target, refusal = _resolve("cixmini", {})
    assert target is None
    assert "CIXMINI_IP" in refusal
    target, refusal = _resolve("cixmini", {"CIXMINI_IP": "10.0.0.2"})
    assert target is None  # still: the password is unset
    assert "CIXMINI_SSH_PASSWORD" in refusal
    target, refusal = _resolve(
        "cixmini", {"CIXMINI_IP": "10.0.0.2", "CIXMINI_SSH_PASSWORD": "pw"}
    )
    assert refusal == ""
    assert target == {"host": "cixmini", "address": "10.0.0.2", "user": "mini", "auth": "password"}


def test_the_user_falls_back_to_the_entry_default_but_env_wins():
    target, refusal = _resolve("hydra", {})
    assert refusal == ""
    assert target["user"] == "jasonperlow"
    _target, refusal = _resolve(
        "hydra", {}, targets={"hydra": {"address_env": "H_ADDR", "user_env": "H_USER", "user": "mini", "auth": "key"}}
    )
    assert "H_ADDR" in refusal  # no address yet
    target, refusal = _resolve(
        "hydra",
        {"H_ADDR": "10.0.0.9", "H_USER": "boss"},
        targets={"hydra": {"address_env": "H_ADDR", "user_env": "H_USER", "user": "mini", "auth": "key"}},
    )
    assert refusal == ""
    assert target["user"] == "boss"  # the env override wins


# ---------------------------------------------------------------------------
# The port: one home, thin wrappers, one wire contract.
# ---------------------------------------------------------------------------


def test_the_doctor_rail_names_are_the_cp_ones():
    # The shared builders and constants stay one home: pure aliases of the cp
    # module, so the doctor and the deployer never drift.
    assert doctor_gates.action_digest is gates.action_digest
    assert doctor_gates.purge_request is gates.purge_request
    assert doctor_gates.PURGE_INTENTS is gates.PURGE_INTENTS
    assert doctor_gates.DESTRUCTIVE_ACTIONS is gates.DESTRUCTIVE_ACTIONS
    assert doctor_gates.RESTART_BLOCKED_HOSTS is gates.RESTART_BLOCKED_HOSTS
    # The doctor rail is owned by the wrapper, not copied by reference: the
    # characterisation (test_doctor_gates_characterisation_20261108.py) reloads
    # the module against a temporary HIVE_FLEET_INVENTORY, so RESTART_TARGETS must
    # be rebuilt from the live env and the resolver/purge tail must read that
    # rebuilt table rather than the cp import-time constant.
    assert doctor_gates.RESTART_TARGETS is not gates.RESTART_TARGETS
    assert doctor_gates.RESTART_TARGETS == gates.RESTART_TARGETS
    assert doctor_gates.restart_target_names() == gates.restart_target_names()


def test_the_doctor_gate_keeps_the_doctors_knobs_as_its_defaults(monkeypatch):
    state = _store()
    assert isinstance(doctor_gates.ApprovalGate(state), gates.ApprovalGate)
    monkeypatch.setattr(doctor_gates, "GATE_DESTRUCTIVE", False)
    monkeypatch.setattr(doctor_gates, "AUTO_APPROVE_DESTRUCTIVE", True)
    gate = doctor_gates.ApprovalGate(state)
    assert gate.gate_enabled is False  # the doctor module attributes are still the knobs
    assert gate.auto_approve is True
    # and explicit constructor options still win
    assert doctor_gates.ApprovalGate(state, gate_enabled=True).gate_enabled is True


def test_the_bus_purge_call_is_built_by_the_shared_contract():
    seen = {}

    class _Resp:
        def read(self):
            return b'{"ok": ["w1"]}'

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def opener(request, timeout):
        seen["path"] = request.full_url
        seen["body"] = request.data
        return _Resp()

    client = HttpBusClient("http://bus", "urn:test", opener=opener)
    client.purge_dead_letter("w1", "why-not")
    path, body = gates.purge_request("dlq_remove", ["w1"], "why-not")
    import json

    assert seen["path"].endswith(path)
    assert json.loads(seen["body"]) == body


def test_the_deployer_reads_the_shared_restart_rail():
    assert live_deployer.RESTART_BLOCKED_HOSTS is gates.RESTART_BLOCKED_HOSTS
    target, refusal = live_deployer.restart_target("argos")
    assert target is None
    assert "blocklist" in refusal
