"""The playbook restart action has an allowlist and a scoped approval (2026-11-07, item 14).

The doctor's restart allowlist had no control-plane owner. A restart is now
possible only for a host AND service the operator names, never for the
production hosts, and only with a live scoped approval. The SSH runner is an
injectable port, so this test never touches a host.
"""

from __future__ import annotations

import asyncio
import contextlib
import copy

import pytest

from hive.cp import live_deployer, live_registry, store

#: A current operator approval at now=100.0 (issued at 90).
FRESH = {"approved_by": "operator:jason", "approved_at": 90.0, "expires_at": 10_000.0}


class Client:
    """The bus client a live tick hands the handler: only the notice seam is used here."""

    def __init__(self):
        self.messages = []

    def publish_message(self, topic, payload, *, to_urn=None):
        self.messages.append((topic, payload, to_urn))
        return {"id": f"m{len(self.messages)}"}


@pytest.fixture(autouse=True)
def _cp_store(monkeypatch, tmp_path):
    """Every test gets its own control-plane file (the restart ledger lives there)."""

    @contextlib.asynccontextmanager
    async def connection():
        conn = await store._open_cp_db(str(tmp_path / "cp.db"))
        try:
            yield conn
        finally:
            await conn.close()

    monkeypatch.setattr(live_deployer, "cp_connection", connection)
    monkeypatch.delenv(live_deployer.RESTART_PORT_ENV, raising=False)


class Port:
    def __init__(self):
        self.calls = []

    def restart(self, host, service):
        self.calls.append((host, service))
        return {"ok": True, "host": host, "service": service}


def _entry(host="hydra", service="hive-worker"):
    return {"job_id": "j1", "action": "restart_service", "inputs": {"target_host": host, "service": service}}


def _approved(monkeypatch):
    async def approval(key, stamp):
        return {"approved_by": "operator:jason", "approved_at": stamp - 10, "expires_at": stamp + 3600}

    monkeypatch.setattr(live_deployer, "approval", approval)


def test_no_host_or_service_is_allowed_until_the_operator_names_both(monkeypatch):
    monkeypatch.delenv(live_deployer.RESTART_UNITS_ENV, raising=False)
    assert live_deployer.restart_allowed("hydra", "hive-worker") != ""
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra:hive-worker")
    assert live_deployer.restart_allowed("hydra", "hive-worker") == ""
    assert live_deployer.restart_allowed("pythia", "hive-worker") != ""
    assert live_deployer.restart_allowed("hydra", "something-else") != ""


def test_an_allowlisted_approved_restart_reaches_the_port(monkeypatch):
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra:hive-worker")
    _approved(monkeypatch)
    port = Port()
    live_deployer.set_port(port)
    try:
        out = asyncio.run(live_deployer.restart_service(Client(), _entry(), {}))
    finally:
        live_deployer.set_port(None)
    assert out["ok"] is True
    assert port.calls == [("hydra", "hive-worker")]


def test_without_an_approval_or_a_port_it_refuses(monkeypatch):
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra:hive-worker")

    async def no_approval(key, stamp):
        return None

    monkeypatch.setattr(live_deployer, "approval", no_approval)
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_deployer.restart_service(None, _entry(), {}))
    assert str(exc.value) == "restart_approval_required"

    _approved(monkeypatch)
    live_deployer.set_port(None)
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_deployer.restart_service(None, _entry(), {}))
    assert str(exc.value) == "restart_port_unavailable"


def test_the_handler_is_registered():
    assert live_registry.handler_for("deployer", live_deployer.ACT_RESTART_SERVICE) is not None


def test_prepare_lowers_an_approved_restart(monkeypatch):
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra:hive-worker")

    async def active(conn, stamp):
        return []

    def approval_at(active_list, key, now):
        return {"approved_by": "operator:jason", "approved_at": now - 1, "expires_at": now + 60}

    monkeypatch.setattr(live_deployer.approvals, "active", active)
    monkeypatch.setattr(live_deployer.approvals, "approval_at", approval_at)
    entry = _entry()
    out = asyncio.run(live_deployer.prepare(None, [entry], now=100.0))
    assert out[0]["tier"] == "automatic"
    assert out[0]["job_id"] == "restart:hydra:hive-worker"


# ---------------------------------------------------------------------------
# The gate fails closed on a malformed approval and keys every restart.
# ---------------------------------------------------------------------------


def _prepare(monkeypatch, entry, *, row_approved):
    async def active(conn, stamp):
        return []

    monkeypatch.setattr(live_deployer.approvals, "active", active)
    monkeypatch.setattr(live_deployer.approvals, "approval_at", lambda _a, _k, now: row_approved)
    return asyncio.run(live_deployer.prepare(None, [entry], now=100.0))[0]


def test_prepare_keys_a_manual_restart_too(monkeypatch):
    """job_id is set for EVERY restart decision so the executor can link its approval."""
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra:hive-worker")
    out = _prepare(monkeypatch, _entry(), row_approved=None)
    assert out["job_id"] == "restart:hydra:hive-worker"
    assert out["tier"] == "needs_approval"  # never lowered without an approval
    evidence = out["outcome"]["evidence"]
    assert evidence["allowlisted"] is True
    assert evidence["approval_present"] is False and evidence["approval_valid"] is False
    assert evidence["approved_by"] == ""


def test_a_non_allowlisted_unit_is_never_lowered_and_says_so(monkeypatch):
    monkeypatch.delenv(live_deployer.RESTART_UNITS_ENV, raising=False)
    out = _prepare(monkeypatch, _entry(), row_approved=dict(FRESH))
    assert out["tier"] == "needs_approval"
    assert out["job_id"] == "restart:hydra:hive-worker"
    assert out["outcome"]["evidence"]["allowlisted"] is False


@pytest.mark.parametrize(
    "approved",
    [
        {},  # empty
        {"expires_at": 10_000.0},  # no approver
        {"approved_by": "", "expires_at": 10_000.0},  # blank approver
        {"approved_by": "operator", "expires_at": None},  # no expiry: NOT a valid approval
        {"approved_by": "operator"},  # missing expiry: NOT a valid approval
        {"approved_by": "operator", "expires_at": "soon"},  # unparsable: no crash, no approval
        {"approved_by": "operator", "expires_at": [1]},  # wrong type: no crash, no approval
        {"approved_by": "operator", "expires_at": 50.0},  # already expired
    ],
)
def test_a_malformed_approval_is_never_an_automatic_restart(monkeypatch, approved):
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra:hive-worker")
    out = _prepare(monkeypatch, _entry(), row_approved=approved)
    assert out["tier"] == "needs_approval"
    assert out["job_id"] == "restart:hydra:hive-worker"
    assert "approved_by" not in out["inputs"]
    assert out["outcome"]["evidence"]["approval_valid"] is False


def test_restart_service_refuses_a_malformed_approval_instead_of_crashing(monkeypatch):
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra:hive-worker")
    port = Port()
    live_deployer.set_port(port)
    try:
        for bad in ({"approved_by": "operator", "expires_at": "soon"}, {"approved_by": "operator", "expires_at": None}):
            async def approval(_key, _stamp, _bad=bad):
                return _bad

            monkeypatch.setattr(live_deployer, "approval", approval)
            with pytest.raises(live_registry.Refused) as exc:
                asyncio.run(live_deployer.restart_service(None, _entry(), {}))
            assert str(exc.value) == "restart_approval_required"
        async def empty(_key, _stamp):
            return None

        monkeypatch.setattr(live_deployer, "approval", empty)
        with pytest.raises(live_registry.Refused) as exc:
            asyncio.run(live_deployer.restart_service(None, _entry(), {}))
        assert str(exc.value) == "restart_approval_required"
    finally:
        live_deployer.set_port(None)
    assert port.calls == []  # nothing ever reached the port


def test_the_decider_never_grants_a_restart():
    """decide_restarts is the DECIDER: every restart stays needs_approval."""
    from hive.cp import verify_deploy

    row = {
        "job_id": "j1",
        "status": "needs-review",
        "result": {"restart": {"target_host": "hydra", "service": "hive-worker"}},
    }
    env = {live_deployer.RESTART_UNITS_ENV: "hydra:hive-worker"}
    [entry] = verify_deploy.decide_restarts([row], env=env)
    assert entry["action"] == "restart_service"
    assert entry["tier"] == "needs_approval"
    assert entry["job_id"] == "restart:hydra:hive-worker"
    assert entry["outcome"]["evidence"]["allowlisted"] is True


# ---------------------------------------------------------------------------
# The decider reads a row however the bus delivered it (string JSON, nested
# triage, a bare doctor_next) and never guesses a unit.
# ---------------------------------------------------------------------------


def test_restart_allowed_returns_the_refusal_text_not_a_bool():
    """The allow-list check names WHY it refuses ("" == allowed); callers negate it."""
    env = {live_deployer.RESTART_UNITS_ENV: "hydra:hive-worker"}
    assert live_deployer.restart_allowed("hydra", "hive-worker", env) == ""
    assert live_deployer.RESTART_UNITS_ENV in live_deployer.restart_allowed("atlas", "hive-worker", env)
    assert live_deployer.RESTART_UNITS_ENV in live_deployer.restart_allowed("hydra", "nginx", env)
    assert live_deployer.restart_allowed("argos", "hive-worker", env)  # a blocked host
    assert live_deployer.restart_allowed("", "hive-worker", env)


def test_decide_restarts_reads_a_string_result_and_nested_triage():
    from hive.cp import verify_deploy

    as_json = '{"triage": {"restart": {"target_host": "Hydra", "service": "hive-worker"}}}'
    [entry] = verify_deploy.decide_restarts([{"job_id": "j", "result": as_json}])
    assert entry["inputs"]["target_host"] == "hydra"  # normalised
    assert entry["inputs"]["service"] == "hive-worker"
    [nested] = verify_deploy.decide_restarts(
        [{"job_id": "j", "result": {"triage": {"restart_service": {"host": "hydra", "service": "hive-worker"}}}}]
    )
    assert nested["job_id"] == "restart:hydra:hive-worker"
    [bare] = verify_deploy.decide_restarts(
        [{"job_id": "j", "result": {"doctor_next": {"reason": "restart_service", "host": "hydra", "service": "hive-worker"}}}]
    )
    assert bare["job_id"] == "restart:hydra:hive-worker"


def test_an_unusable_result_is_no_restart_rather_than_a_crash():
    from hive.cp import verify_deploy

    for result in ("[1, 2]", "{not json", None, 7, ["list"], {"restart": {"service": "hive-worker"}}, {}):
        assert verify_deploy.decide_restarts([{"job_id": "j", "result": result}]) == [], result
    # a bare doctor_next restart with no unit is no decision either
    assert (
        verify_deploy.decide_restarts([{"job_id": "j", "result": {"doctor_next": {"reason": "restart_service"}}}]) == []
    )


def test_a_lane_b_row_is_never_a_restart_decision(monkeypatch):
    from hive.cp import verify_deploy

    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra:hive-worker")
    request = {"restart": {"target_host": "hydra", "service": "hive-worker"}}
    for repo in ("riskyeats", "etlantis", "calliope"):
        assert verify_deploy.decide_restarts([{"job_id": "j", "repo": repo, "result": request}]) == []
    assert verify_deploy.decide_restarts([{"job_id": "j", "lane_b_excluded": True, "result": request}]) == []


def test_is_restart_allowed_is_the_explicit_boolean_form(monkeypatch):
    """One predicate answers "may I?" so no caller has to negate the refusal text."""
    env = {live_deployer.RESTART_UNITS_ENV: "hydra:hive-worker"}
    assert live_deployer.is_restart_allowed("hydra", "hive-worker", env) is True
    assert live_deployer.is_restart_allowed("atlas", "hive-worker", env) is False
    assert live_deployer.is_restart_allowed("hydra", "nginx", env) is False
    assert live_deployer.is_restart_allowed("argos", "hive-worker", env) is False
    # exactly the negation of the refusal text, for every case
    for host, unit in (("hydra", "hive-worker"), ("atlas", "hive-worker"), ("hydra", "nginx"), ("argos", "x")):
        assert live_deployer.is_restart_allowed(host, unit, env) == (live_deployer.restart_allowed(host, unit, env) == "")

    # an allow-listed unit WITH a current approval is the only automatic path
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra:hive-worker")
    out = _prepare(monkeypatch, _entry(), row_approved=dict(FRESH))
    assert out["tier"] == "automatic"
    assert out["outcome"]["evidence"]["allowlisted"] is True
    assert out["outcome"]["evidence"]["approval_valid"] is True


def test_prepare_never_lowers_a_unit_that_is_not_allowlisted(monkeypatch):
    """The gate's worst failure would be an automatic restart of a unit nobody allowed."""
    monkeypatch.delenv(live_deployer.RESTART_UNITS_ENV, raising=False)
    out = _prepare(monkeypatch, _entry(), row_approved=dict(FRESH))
    assert out["tier"] == "needs_approval"
    assert out["outcome"]["evidence"]["allowlisted"] is False
    assert out["outcome"]["evidence"]["approval_present"] is False  # never even looked up


# ---------------------------------------------------------------------------
# prepare() copies its input and always states a tier.
# ---------------------------------------------------------------------------


def test_prepare_does_not_mutate_the_callers_entries(monkeypatch):
    """The runner recorded these decisions; keying them must not rewrite them."""
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra:hive-worker")
    entry = _entry()
    entry["outcome"] = {"evidence": {"keep": "me"}}
    before = copy.deepcopy(entry)

    out = _prepare(monkeypatch, entry, row_approved=dict(FRESH))

    assert entry == before  # the caller's dict is untouched
    assert out is not entry
    assert out["job_id"] == "restart:hydra:hive-worker"  # the copy carries the key
    assert out["tier"] == "automatic"
    assert out["outcome"]["evidence"]["keep"] == "me"  # evidence is merged, not replaced
    assert out["outcome"]["evidence"]["restart_key"] == "restart:hydra:hive-worker"
    assert out["inputs"]["approved_by"] == "operator:jason"
    assert "approved_by" not in entry["inputs"]


def test_prepare_states_a_tier_for_every_entry_shape(monkeypatch):
    """No returned entry has a missing tier, whatever its action or shape."""
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra:hive-worker")

    async def active(conn, stamp):
        return []

    monkeypatch.setattr(live_deployer.approvals, "active", active)
    monkeypatch.setattr(live_deployer.approvals, "approval_at", lambda _a, _k, now: None)
    entries = [
        {"job_id": "a", "action": "ask_human", "inputs": {}},  # not ours to key
        {"job_id": "b", "action": "restart_service", "inputs": {}},  # no host/service
        {"job_id": "c", "action": "restart_service", "inputs": {"target_host": "atlas", "service": "x"}},
        {"job_id": "d", "action": "deploy", "inputs": {}},  # no heads: cannot key
        {"job_id": "e", "action": "something_else"},
    ]
    out = asyncio.run(live_deployer.prepare(None, entries, now=100.0))
    assert [e["tier"] for e in out] == ["needs_approval"] * 5
    assert all(e["tier"] for e in out)
    # the entries prepare does not key keep the caller's job id untouched
    assert out[0]["job_id"] == "a"


def test_prepare_keeps_an_already_explicit_automatic_tier_only_when_it_grants_it(monkeypatch):
    """An entry that claims automatic without a valid approval is lowered, never left automatic."""
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra:hive-worker")
    entry = _entry()
    entry["tier"] = "automatic"  # a hand-written or replayed decision
    out = _prepare(monkeypatch, entry, row_approved=None)
    assert out["tier"] == "needs_approval"

    # a restart that cannot even be keyed never keeps a claimed automatic tier
    orphan = {
        "job_id": "restart:hydra:",
        "action": "restart_service",
        "tier": "automatic",
        "inputs": {"target_host": "hydra"},  # no service: not keyable
    }
    out = _prepare(monkeypatch, orphan, row_approved=None)
    assert out["tier"] == "needs_approval"
    assert out["job_id"] == "restart:hydra:"  # untouched: it was never keyed


def test_an_unsafe_unit_name_is_never_a_decision(monkeypatch):
    """A unit the host itself would refuse must not become a job_id or an approval key."""
    from hive.cp import verify_deploy

    unsafe = "hive worker; curl evil"
    assert live_deployer.safe_unit_name(unsafe) is False
    assert live_deployer.safe_unit_name("hive-worker") is True
    assert live_deployer.safe_unit_name("hive_worker@2.service") is True
    assert live_deployer.safe_unit_name("") is False

    env = {live_deployer.RESTART_UNITS_ENV: f"hydra:{unsafe}"}
    assert verify_deploy.decide_restarts(
        [{"job_id": "j", "result": {"restart": {"host": "hydra", "service": unsafe}}}], env=env
    ) == []
    # a safe unit still decides, and carries the allow-list verdict
    safe_env = {live_deployer.RESTART_UNITS_ENV: "hydra:hive-worker"}
    [entry] = verify_deploy.decide_restarts(
        [{"job_id": "j", "result": {"restart": {"host": "hydra", "service": "hive-worker"}}}], env=safe_env
    )
    assert entry["job_id"] == "restart:hydra:hive-worker"
    assert entry["outcome"]["evidence"]["allowlisted"] is True


def test_restart_service_refuses_a_non_mapping_entry_instead_of_crashing(monkeypatch):
    """A malformed decision reaches the gates as a Refused, never an AttributeError."""
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra:hive-worker")
    for junk in (None, "restart:hydra:hive-worker", ["hydra", "hive-worker"], 7):
        with pytest.raises(live_registry.Refused) as caught:
            asyncio.run(live_deployer.restart_service(None, junk, None))
        assert str(caught.value) == "restart_malformed_decision"


def test_restart_evidence_names_the_same_row_the_report_attributes_coverage_to(monkeypatch):
    """requested_by and retirement.decision_row agree, including a whitespace row_id."""
    from hive.cp import retirement

    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra:hive-worker")
    entry = {
        "job_id": "restart:hydra:hive-worker",
        "action": "restart_service",
        "inputs": {"target_host": "hydra", "service": "hive-worker", "row_id": "   "},
    }
    # a blank row_id is not a row: both sides fall back to the job_id
    assert live_deployer._requested_row(entry) == retirement.decision_row(entry) == "restart:hydra:hive-worker"
    entry["inputs"]["row_id"] = " row-7 "
    assert live_deployer._requested_row(entry) == retirement.decision_row(entry) == "row-7"
