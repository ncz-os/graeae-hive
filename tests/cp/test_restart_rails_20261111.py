"""The doctor's restart rails, ported to the deployer (DOCTOR-RETIREMENT.md row 32, 2026-11-11).

``restart_service`` was kept off the deployer allow-list because, live, it
would restart a unit with no lane-B announce and no rate cap. These tests pin
the rails that make allow-listing it safe, each in both directions:

* the allow-list is exact ``host:unit`` pairs, never a host x service product;
* the bus / control-plane units and every lane-B unit are refused on any host;
* an approval authorises ONE restart, only when an ``operator:`` named it and
  it is fresh;
* the durable ledger caps restarts fleet-wide per hour and per host, and an
  attempt is reserved before the effect;
* lane B is told on the coordination topic before (or nothing happens) and after.
"""

from __future__ import annotations

import asyncio
import contextlib
import io
import json

import pytest

from hive.cp import bus_client, gates, live_deployer, live_registry, restart_ledger, store

NOW = 1_800_000_000.0


class Client:
    def __init__(self, *, fail=False):
        self.messages = []
        self.fail = fail

    def publish_message(self, topic, payload, *, to_urn=None):
        if self.fail:
            raise bus_client.BusCallError("HTTP 403 /v1/messages", status=403)
        self.messages.append((topic, payload, to_urn))
        return {"id": f"m{len(self.messages)}"}


class Port:
    def __init__(self, log=None, *, result=None, raises=None):
        self.calls = []
        self.log = log if log is not None else []
        self.result = result
        self.raises = raises

    def restart(self, host, service):
        self.calls.append((host, service))
        self.log.append(("port", host, service))
        if self.raises:
            raise self.raises
        return self.result if self.result is not None else {"ok": True, "active": "active"}


class LoggingClient(Client):
    def __init__(self, log):
        super().__init__()
        self.log = log

    def publish_message(self, topic, payload, *, to_urn=None):
        self.log.append(("notice", payload["phase"]))
        return super().publish_message(topic, payload, to_urn=to_urn)


def _file_store(monkeypatch, path):
    """Point the handler's control-plane connection at a fresh file (the ledger lives there)."""

    @contextlib.asynccontextmanager
    async def connection():
        conn = await store._open_cp_db(str(path))
        try:
            yield conn
        finally:
            await conn.close()

    monkeypatch.setattr(live_deployer, "cp_connection", connection)


@pytest.fixture(autouse=True)
def _store(monkeypatch, tmp_path):
    _file_store(monkeypatch, tmp_path / "cp.db")
    monkeypatch.setenv(
        live_deployer.RESTART_UNITS_ENV, "hydra:zeroclaw-worker@1,hydra:zeroclaw-worker@2,ultra:zeroclaw-worker@1"
    )
    for name in (
        live_deployer.RESTART_PORT_ENV,
        live_deployer.RESTART_MAX_PER_HOUR_ENV,
        live_deployer.RESTART_HOST_COOLDOWN_ENV,
        live_deployer.RESTART_APPROVAL_MAX_AGE_ENV,
        live_deployer.RESTART_NOTICE_TO_URNS_ENV,
        live_deployer.RESTART_NOTICE_SESSION_ENV,
        live_deployer.LEGACY_RESTART_HOSTS_ENV,
        live_deployer.LEGACY_RESTART_SERVICES_ENV,
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(live_deployer, "now", lambda: NOW)
    yield
    live_deployer.set_port(None)


def _approve(monkeypatch, *, by="operator:jason", issued=NOW - 30, expires=NOW + 600):
    async def approval(_key, _stamp):
        return {"approved_by": by, "approved_at": issued, "expires_at": expires}

    monkeypatch.setattr(live_deployer, "approval", approval)


def _entry(host="hydra", service="zeroclaw-worker@1", row="row-1"):
    return {
        "job_id": live_deployer.restart_key(host, service),
        "action": "restart_service",
        "inputs": {"target_host": host, "service": service, "row_id": row},
    }


def _run(entry, client=None, row=None):
    return asyncio.run(live_deployer.restart_service(client if client is not None else Client(), entry, row or {}))


def _refusal(entry, client=None):
    with pytest.raises(live_registry.Refused) as caught:
        _run(entry, client)
    return str(caught.value)


async def _ledger_rows():
    async with live_deployer.cp_connection() as conn:
        await restart_ledger.ensure_schema(conn)
        cursor = await conn.execute("SELECT restart_key, host, phase, approval_at FROM cp_restart_ledger ORDER BY at")
        return [tuple(r) for r in await cursor.fetchall()]


# -- the allow-list ------------------------------------------------------------


def test_the_allow_list_is_exact_pairs_never_a_host_by_service_product(monkeypatch):
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra:alpha,ultra:beta")
    assert live_deployer.is_restart_allowed("hydra", "alpha")
    assert live_deployer.is_restart_allowed("ultra", "beta")
    assert live_deployer.is_restart_allowed("hydra", "alpha.service")  # the suffix is the same unit
    assert not live_deployer.is_restart_allowed("hydra", "beta")  # the product the old env allowed
    assert not live_deployer.is_restart_allowed("ultra", "alpha")
    # a malformed entry allows nothing on that host
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra, :x, ultra:")
    assert live_deployer.allowed_units() == frozenset()


def test_the_retired_cross_product_env_allows_nothing_and_says_so(monkeypatch):
    monkeypatch.delenv(live_deployer.RESTART_UNITS_ENV, raising=False)
    monkeypatch.setenv(live_deployer.LEGACY_RESTART_HOSTS_ENV, "hydra")
    monkeypatch.setenv(live_deployer.LEGACY_RESTART_SERVICES_ENV, "zeroclaw-worker@1")
    refusal = live_deployer.restart_allowed("hydra", "zeroclaw-worker@1")
    assert refusal and "retired and ignored" in refusal


@pytest.mark.parametrize(
    "host,unit",
    [
        ("hydra", "graeae-hive"),
        ("hydra", "graeae-hive.service"),
        ("hydra", "hive-cp-runner"),
        ("hydra", "hive-cp-runner@x.service"),
        ("hydra", "agent-bus"),
        ("hydra", "riskyeats-listener"),
        ("hydra", "RiskyEatsListener"),
        ("ultra", "etlantis-worker"),
        ("ultra", "calliope.service"),
        ("pythia", "zeroclaw-worker@1"),
        ("argos", "zeroclaw-worker@1"),
    ],
)
def test_bus_control_plane_lane_b_units_and_production_hosts_are_refused_even_when_listed(monkeypatch, host, unit):
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, f"{host}:{unit}")
    assert not live_deployer.is_restart_allowed(host, unit)
    _approve(monkeypatch)
    port = Port()
    live_deployer.set_port(port)
    assert _refusal(_entry(host, unit)) == "restart_not_allowed"
    assert port.calls == []


def test_an_extra_excluded_repo_protects_its_units_too(monkeypatch):
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "hydra:tokenomics-sync")
    assert live_deployer.is_restart_allowed("hydra", "tokenomics-sync")
    monkeypatch.setenv(bus_client.EXCLUDE_REPOS_ENV, "tokenomics")
    assert "lane B" in live_deployer.restart_allowed("hydra", "tokenomics-sync")


def test_a_worker_unit_that_merely_resembles_a_protected_name_is_not_protected():
    assert live_deployer.protected_unit_reason("graeae-hivemind-exporter") == ""
    assert live_deployer.protected_unit_reason("zeroclaw-worker@2") == ""


# -- the approval contract -----------------------------------------------------


@pytest.mark.parametrize(
    "by,issued,expected",
    [
        ("operator", NOW - 30, "restart_approval_not_operator"),
        ("orchestrator:claude", NOW - 30, "restart_approval_not_operator"),
        ("operator:", NOW - 30, "restart_approval_not_operator"),
        ("operator:jason", NOW - 901, "restart_approval_stale"),
        ("operator:jason", None, "restart_approval_required"),
    ],
)
def test_only_a_fresh_operator_approval_authorises_a_restart(monkeypatch, by, issued, expected):
    _approve(monkeypatch, by=by, issued=issued)
    port = Port()
    live_deployer.set_port(port)
    assert _refusal(_entry()) == expected
    assert port.calls == []


def test_a_fresh_operator_approval_reaches_the_port_and_records_the_evidence(monkeypatch):
    _approve(monkeypatch)
    port = Port()
    live_deployer.set_port(port)
    out = _run(_entry())
    assert port.calls == [("hydra", "zeroclaw-worker@1")]
    evidence = out["evidence"]
    assert evidence["approved_by"] == "operator:jason"
    assert evidence["restart_key"] == "restart:hydra:zeroclaw-worker@1"
    assert evidence["requested_by"] == "row-1"
    assert evidence["ledger_id"]
    rows = asyncio.run(_ledger_rows())
    assert rows == [("restart:hydra:zeroclaw-worker@1", "hydra", "done", NOW - 30)]


def test_one_approval_is_one_restart(monkeypatch):
    monkeypatch.setenv(live_deployer.RESTART_HOST_COOLDOWN_ENV, "0")
    _approve(monkeypatch)
    port = Port()
    live_deployer.set_port(port)
    _run(_entry())
    assert _refusal(_entry()) == "restart_approval_spent"
    assert len(port.calls) == 1
    # a NEW approval (issued after the restart) authorises the next one
    _approve(monkeypatch, issued=NOW + 1)
    _run(_entry())
    assert len(port.calls) == 2


def test_the_age_limit_is_configurable_but_never_beyond_an_hour(monkeypatch):
    monkeypatch.setenv(live_deployer.RESTART_APPROVAL_MAX_AGE_ENV, "999999")
    assert live_deployer.restart_caps()["approval_max_age_s"] == 3600.0
    monkeypatch.setenv(live_deployer.RESTART_APPROVAL_MAX_AGE_ENV, "junk")
    assert live_deployer.restart_caps()["approval_max_age_s"] == 0.0  # junk: no approval is fresh


# -- the durable rate caps -------------------------------------------------------


def test_the_fleet_wide_hourly_cap_holds_across_hosts(monkeypatch):
    monkeypatch.setenv(live_deployer.RESTART_MAX_PER_HOUR_ENV, "1")
    _approve(monkeypatch)
    port = Port()
    live_deployer.set_port(port)
    _run(_entry("hydra", "zeroclaw-worker@1"))
    assert _refusal(_entry("ultra", "zeroclaw-worker@1")) == "restart_rate_capped"
    assert port.calls == [("hydra", "zeroclaw-worker@1")]


def test_a_junk_hourly_cap_is_no_restarts(monkeypatch):
    monkeypatch.setenv(live_deployer.RESTART_MAX_PER_HOUR_ENV, "lots")
    _approve(monkeypatch)
    live_deployer.set_port(Port())
    assert _refusal(_entry()) == "restart_rate_capped"


def test_one_host_waits_out_its_cooldown_whatever_the_unit(monkeypatch):
    _approve(monkeypatch)
    port = Port()
    live_deployer.set_port(port)
    _run(_entry("hydra", "zeroclaw-worker@1"))
    assert _refusal(_entry("hydra", "zeroclaw-worker@2")) == "restart_host_cooldown"
    # another host is not held by hydra's cooldown
    _run(_entry("ultra", "zeroclaw-worker@1"))
    assert port.calls == [("hydra", "zeroclaw-worker@1"), ("ultra", "zeroclaw-worker@1")]
    # past the cooldown the host is free again
    monkeypatch.setattr(live_deployer, "now", lambda: NOW + 1801)
    _approve(monkeypatch, issued=NOW + 1700, expires=NOW + 9999)
    _run(_entry("hydra", "zeroclaw-worker@2"))
    assert len(port.calls) == 3


def test_a_failed_restart_still_spends_its_budget(monkeypatch):
    monkeypatch.setenv(live_deployer.RESTART_MAX_PER_HOUR_ENV, "1")
    _approve(monkeypatch)
    live_deployer.set_port(Port(result={"ok": False, "stderr_tail": "Unit not found"}))
    client = Client()
    with pytest.raises(RuntimeError, match="Unit not found"):
        _run(_entry(), client)
    assert asyncio.run(_ledger_rows())[0][2] == "failed"
    assert _refusal(_entry("ultra", "zeroclaw-worker@1")) == "restart_rate_capped"
    # lane B heard the failure too
    assert [p["phase"] for _t, p, _u in client.messages] == ["before", "after"]
    assert client.messages[-1][1]["ok"] is False


def test_a_port_that_raises_is_a_failed_attempt_on_the_ledger(monkeypatch):
    _approve(monkeypatch)
    live_deployer.set_port(Port(raises=OSError("ssh: connect timed out")))
    with pytest.raises(OSError):
        _run(_entry())
    assert asyncio.run(_ledger_rows())[0][2] == "failed"


# -- the lane-B notice -----------------------------------------------------------


def test_lane_b_hears_before_the_restart_and_after_it(monkeypatch):
    monkeypatch.setenv(live_deployer.RESTART_NOTICE_TO_URNS_ENV, "urn:agent:claude-code:studio:lane-b")
    _approve(monkeypatch)
    log: list = []
    client = LoggingClient(log)
    live_deployer.set_port(Port(log))
    out = _run(_entry(), client)
    # before (broadcast + direct copy), then the port, then after (broadcast + copy)
    assert log == [
        ("notice", "before"),
        ("notice", "before"),
        ("port", "hydra", "zeroclaw-worker@1"),
        ("notice", "after"),
        ("notice", "after"),
    ]
    topics = {topic for topic, _p, _u in client.messages}
    assert topics == {"orchestrator.coordination"}
    assert [urn for _t, _p, urn in client.messages] == [None, "urn:agent:claude-code:studio:lane-b"] * 2
    before = client.messages[0][1]
    assert before["notify_session"] == "jasonperlow-0a"
    assert before["restart_key"] == "restart:hydra:zeroclaw-worker@1"
    assert before["approved_by"] == "operator:jason"
    assert client.messages[-1][1]["ok"] is True
    assert out["evidence"]["notice_before"] == ["m1", "m2"]


def test_no_notice_no_restart_and_the_aborted_reservation_costs_nothing(monkeypatch):
    monkeypatch.setenv(live_deployer.RESTART_MAX_PER_HOUR_ENV, "1")
    _approve(monkeypatch)
    port = Port()
    live_deployer.set_port(port)
    assert _refusal(_entry(), Client(fail=True)) == "restart_notice_failed"
    assert port.calls == []
    assert [row[2] for row in asyncio.run(_ledger_rows())] == ["aborted"]
    # the aborted attempt neither spent the approval nor the hourly cap
    _run(_entry())
    assert port.calls == [("hydra", "zeroclaw-worker@1")]


def test_a_client_that_cannot_post_a_notice_never_restarts(monkeypatch):
    _approve(monkeypatch)
    port = Port()
    live_deployer.set_port(port)
    assert _refusal(_entry(), object()) == "restart_notice_unavailable"
    assert port.calls == []


def test_an_after_notice_failure_is_recorded_not_raised(monkeypatch):
    _approve(monkeypatch)

    class FlakyClient(Client):
        def publish_message(self, topic, payload, *, to_urn=None):
            if payload["phase"] == "after":
                raise bus_client.BusCallError("HTTP 503 /v1/messages", status=503)
            return super().publish_message(topic, payload, to_urn=to_urn)

    live_deployer.set_port(Port())
    out = _run(_entry(), FlakyClient())
    assert str(out["evidence"]["notice_after"]).startswith("failed:")
    assert asyncio.run(_ledger_rows())[0][2] == "done"


def test_the_http_client_posts_the_notice_as_the_loop_actor():
    sent = []

    class Response(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    def opener(request, timeout):
        sent.append((request.full_url, json.loads(request.data), dict(request.header_items())))
        return Response(b'{"id": "m1", "ts": 1.0}')

    client = bus_client.HttpBusClient("http://bus", "urn:agent:test:actor", opener=opener)
    assert client.publish_message("orchestrator.coordination", {"phase": "before"})["id"] == "m1"
    url, body, headers = sent[0]
    assert url == "http://bus/v1/messages"
    assert body == {
        "from_urn": "urn:agent:test:actor",
        "to_urn": None,
        "topic": "orchestrator.coordination",
        "payload": {"phase": "before"},
    }
    assert headers.get("X-hive-actor") == "urn:agent:test:actor"


# -- prepare: a spent approval is never lowered ----------------------------------


def test_prepare_does_not_lower_a_restart_whose_approval_was_already_spent(monkeypatch):
    async def scenario():
        async with live_deployer.cp_connection() as conn:
            await restart_ledger.reserve(
                conn,
                restart_key="restart:hydra:zeroclaw-worker@1",
                host="hydra",
                service="zeroclaw-worker@1",
                approved_by="operator:jason",
                approval_at=NOW - 30,
                now=NOW - 20,
            )
            fresh = {"approved_by": "operator:jason", "approved_at": NOW - 30, "expires_at": NOW + 600}
            monkeypatch.setattr(live_deployer.approvals, "approval_at", lambda _a, _k, now: fresh)
            spent = await live_deployer.prepare(conn, [_entry()], now=NOW)
            renewed = {**fresh, "approved_at": NOW - 5}
            monkeypatch.setattr(live_deployer.approvals, "approval_at", lambda _a, _k, now: renewed)
            again = await live_deployer.prepare(conn, [_entry()], now=NOW)
            return spent[0], again[0]

    spent, again = asyncio.run(scenario())
    assert spent["tier"] == "needs_approval"
    assert spent["outcome"]["evidence"]["approval_refusal"] == "restart_approval_spent"
    assert again["tier"] == "automatic"


def test_prepare_does_not_lower_a_non_operator_approval(monkeypatch):
    async def active(conn, stamp):
        return {}

    monkeypatch.setattr(live_deployer.approvals, "active", active)
    monkeypatch.setattr(
        live_deployer.approvals,
        "approval_at",
        lambda _a, _k, now: {"approved_by": "model:muse", "approved_at": NOW - 5, "expires_at": NOW + 60},
    )
    out = asyncio.run(live_deployer.prepare(None, [_entry()], now=NOW))[0]
    assert out["tier"] == "needs_approval"
    assert out["outcome"]["evidence"]["approval_refusal"] == "restart_approval_not_operator"


# -- the SSH port ------------------------------------------------------------------


class Done:
    def __init__(self, returncode=0, stdout="active\n", stderr=""):
        self.returncode, self.stdout, self.stderr = returncode, stdout, stderr


def test_the_ssh_port_is_only_installed_on_request(monkeypatch):
    assert live_deployer.configured_port() is None
    monkeypatch.setenv(live_deployer.RESTART_PORT_ENV, "ssh")
    assert isinstance(live_deployer.configured_port(), live_deployer.SshRestartPort)
    _approve(monkeypatch)
    monkeypatch.delitem(gates.RESTART_TARGETS, "hydra", raising=False)
    # it reaches the real port, which refuses a host the inventory does not name
    with pytest.raises(RuntimeError, match="not a restart target"):
        _run(_entry(), Client())


def test_the_ssh_port_runs_a_batch_mode_sudo_restart_on_a_key_host(monkeypatch):
    monkeypatch.setitem(gates.RESTART_TARGETS, "hydra", {"address": "10.9.9.9", "user": "worker", "auth": "key"})
    monkeypatch.delenv("DOCTOR_SUDO_PASSWORD", raising=False)
    monkeypatch.delenv("HIVE_CP_RESTART_SUDO_PASSWORD", raising=False)
    calls = []

    def runner(argv, **kwargs):
        calls.append((argv, kwargs))
        return Done()

    out = live_deployer.SshRestartPort(runner).restart("hydra", "zeroclaw-worker@1")
    assert out["ok"] is True and out["active"] == "active"
    argv, kwargs = calls[0]
    assert argv[:3] == ["ssh", "-o", "BatchMode=yes"]
    assert "worker@10.9.9.9" in argv
    assert argv[-1] == "sudo -n systemctl restart -- zeroclaw-worker@1 && systemctl is-active -- zeroclaw-worker@1"
    assert kwargs["timeout"] == live_deployer.SshRestartPort.timeout_s


def test_the_ssh_port_never_puts_a_password_on_a_command_line(monkeypatch):
    monkeypatch.setenv("CIXMINI_IP", "10.8.8.8")
    monkeypatch.setenv("CIXMINI_SSH_PASSWORD", "s3cret-value")
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "cixmini:zeroclaw-worker@1")
    calls = []

    def runner(argv, **kwargs):
        calls.append((argv, kwargs))
        return Done()

    out = live_deployer.SshRestartPort(runner).restart("cixmini", "zeroclaw-worker@1")
    assert out["ok"] is True
    argv, kwargs = calls[0]
    assert argv[:3] == ["sshpass", "-e", "ssh"]
    assert all("s3cret-value" not in part for part in argv)
    assert kwargs["env"]["SSHPASS"] == "s3cret-value"
    assert kwargs["input"] == "s3cret-value\n"


def test_the_ssh_port_rechecks_the_allow_list_itself(monkeypatch):
    monkeypatch.setitem(gates.RESTART_TARGETS, "hydra", {"address": "10.9.9.9", "user": "worker", "auth": "key"})
    called = []
    port = live_deployer.SshRestartPort(lambda *a, **k: called.append(a) or Done())
    assert port.restart("hydra", "graeae-hive") == {"ok": False, "error": "restart_not_allowed"}
    assert port.restart("hydra", "nginx") == {"ok": False, "error": "restart_not_allowed"}
    assert called == []


def test_a_failed_ssh_restart_is_reported_not_ok(monkeypatch):
    monkeypatch.setitem(gates.RESTART_TARGETS, "hydra", {"address": "10.9.9.9", "user": "worker", "auth": "key"})
    port = live_deployer.SshRestartPort(lambda *a, **k: Done(returncode=5, stdout="", stderr="Failed to restart"))
    out = port.restart("hydra", "zeroclaw-worker@1")
    assert out["ok"] is False and "Failed to restart" in out["stderr_tail"]


def test_no_store_connection_is_held_across_the_restart(monkeypatch):
    """Review 2026-11-11: the reservation is committed and its connection closed before the SSH call."""
    _approve(monkeypatch)
    real = live_deployer.cp_connection
    state = {"open": 0, "open_during_port": None}

    @contextlib.asynccontextmanager
    async def counting():
        state["open"] += 1
        try:
            async with real() as conn:
                yield conn
        finally:
            state["open"] -= 1

    monkeypatch.setattr(live_deployer, "cp_connection", counting)

    class WatchingPort(Port):
        def restart(self, host, service):
            state["open_during_port"] = state["open"]
            return super().restart(host, service)

    live_deployer.set_port(WatchingPort())
    _run(_entry())
    assert state["open_during_port"] == 0
    rows = asyncio.run(_ledger_rows())
    assert [row[2] for row in rows] == ["done"]


@pytest.mark.parametrize("raw", ["inf", "-inf", "nan", "1e400"])
def test_an_infinite_or_nan_cap_fails_closed_instead_of_raising(monkeypatch, raw):
    """Review 2026-11-11: int(inf) raised; every non-finite value is junk."""
    monkeypatch.setenv(live_deployer.RESTART_MAX_PER_HOUR_ENV, raw)
    monkeypatch.setenv(live_deployer.RESTART_APPROVAL_MAX_AGE_ENV, raw)
    monkeypatch.setenv(live_deployer.RESTART_HOST_COOLDOWN_ENV, raw)
    caps = live_deployer.restart_caps()
    assert caps["max_per_hour"] == 0
    assert caps["approval_max_age_s"] == 0.0
    assert caps["host_cooldown_s"] == live_deployer.DEFAULT_RESTART_HOST_COOLDOWN_S
