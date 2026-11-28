"""Agent register/heartbeat contracts (FB410, 2026-11-06).

Pins ``hive/bus/routers/agents.py`` at the function boundary with a fake store:

* ``register`` — identity validation (host, runtime/kind, autonomy, auth method),
  the minted URN shape, the one-row write, and the ``(host, kind, instance)``
  dedup that makes a worker restart REPLACE its row instead of duplicating it.
* ``heartbeat`` — a live URN is acked, an unknown one is a structured 409 that
  tells the worker to re-register, and host maintenance directives ride back on
  the ack.
* ``_maintenance_directives`` — a missing/unreadable row is ``{}``; a heartbeat
  is never failed by the directive read.
* ``_authorize_deregister`` — admin tier or the agent itself, with the shared
  secret layer the mutating routes use.

No ASGI app and no database: ``hive_repo``/``connect_db`` are replaced by
recorders, everything else (schemas, ``make_urn``, ``cost_tier_for``,
``bound_heartbeat_metadata``, ``is_admin_tier``) is the real code.

At the function boundary these are the cheap twins of the route-level suites:
``test_agent_deregister_20261029`` drives deregister through the ASGI app and
``tests/test_maintenance_directives_20261106`` (FB587) drives the directive read
against real sqlite. This file asserts the same contracts one layer down, where
a caller cannot reach them, plus the whitespace-only directive survivor and the
admin-over-shared-secret ordering that neither of those covers.
"""

from __future__ import annotations

import asyncio
import json
import pathlib
import sys

import pytest
from fastapi import HTTPException

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from hive import scheduler as sched  # noqa: E402
from hive.bus.routers import agents  # noqa: E402
from hive.bus.schemas import AgentHeartbeat, AgentRegister  # noqa: E402

ADMIN_TOKEN = "unit-test-admin-token"  # fixture value, not a credential


def run(coro):
    return asyncio.run(coro)


# ── fake store ─────────────────────────────────────────────────────────────


class FakeCursor:
    def __init__(self, row=None):
        self.row = row

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False

    async def fetchone(self):
        return self.row


class FakeTx:
    def __init__(self):
        self.statements: list[tuple[str, tuple]] = []
        self.commits = 0

    async def execute(self, sql: str, params: tuple = ()):
        self.statements.append((sql, params))
        return FakeCursor()

    async def commit(self):
        self.commits += 1


class FakeRepo:
    def __init__(self, heartbeat_rowcount: int = 1):
        self.transactions: list[FakeTx] = []
        self.registered: list[dict] = []
        self.dedups: list[dict] = []
        self.heartbeats: list[dict] = []
        self.heartbeat_rowcount = heartbeat_rowcount
        self.dedup_error: Exception | None = None

    def connection(self):
        tx = FakeTx()
        self.transactions.append(tx)
        return _Open(tx)

    async def register_agent(self, tx, **fields):
        self.registered.append(fields)

    async def dedup_agent_instance(self, tx, **fields):
        self.dedups.append(fields)
        if self.dedup_error is not None:
            raise self.dedup_error
        return []

    async def heartbeat_agent(self, tx, **fields):
        self.heartbeats.append(fields)
        return self.heartbeat_rowcount


class _Open:
    def __init__(self, value):
        self.value = value

    async def __aenter__(self):
        return self.value

    async def __aexit__(self, *_exc):
        return False


class FakeDb:
    def __init__(self):
        self.row = None
        self.error: Exception | None = None

    def execute(self, _sql, _params=()):
        if self.error is not None:
            raise self.error
        return FakeCursor(self.row)


@pytest.fixture
def repo(monkeypatch):
    fake = FakeRepo()
    events: list[tuple[str, dict]] = []

    async def record(_db, kind, payload, *, commit=True):
        events.append((kind, payload))

    monkeypatch.setattr(agents, "hive_repo", lambda: fake)
    monkeypatch.setattr(agents, "emit_event", record)
    fake.events = events
    ticks: list = []

    async def _no_tick(_repo):
        ticks.append(_repo)

    monkeypatch.setattr("hive.bus.plan_lane.tick", _no_tick)
    fake.ticks = ticks
    return fake


@pytest.fixture
def db(monkeypatch):
    fake = FakeDb()
    monkeypatch.setattr(agents, "connect_db", lambda: _Open(fake))
    return fake


def register(**overrides):
    payload = {"kind": "zeroclaw", "host": "studio", "runtime": "zeroclaw", **overrides}
    return run(agents.register(AgentRegister(**payload)))


def http_error(coro) -> HTTPException:
    with pytest.raises(HTTPException) as caught:
        run(coro)
    return caught.value


# ── register: identity validation ──────────────────────────────────────────


def test_register_refuses_a_blank_host(repo):
    error = http_error(agents.register(AgentRegister(host="  ")))
    assert error.status_code == 422
    assert "host is required" in error.detail
    assert repo.registered == []


def test_register_refuses_a_denylisted_host(repo, monkeypatch):
    monkeypatch.setattr(agents, "HOST_DENYLIST", {"blocked"})
    error = http_error(agents.register(AgentRegister(host="Blocked")))
    assert error.status_code == 403
    assert "HIVE_HOST_DENYLIST" in error.detail
    assert repo.registered == []


def test_register_requires_a_runtime_or_a_known_kind(repo):
    error = http_error(agents.register(AgentRegister(host="studio")))
    assert error.status_code == 422
    assert "must provide runtime" in error.detail
    error = http_error(agents.register(AgentRegister(host="studio", kind="mystery")))
    assert error.status_code == 422
    assert "cannot infer runtime" in error.detail
    assert repo.registered == []


def test_register_refuses_a_runtime_kind_mismatch(repo):
    error = http_error(agents.register(AgentRegister(host="studio", runtime="claude-code", kind="opencode")))
    assert error.status_code == 422
    assert "identity-mismatch" in error.detail
    assert repo.registered == []


def test_register_refuses_unknown_autonomy_and_auth_method(repo):
    # ``register`` raises before returning, so the coroutine is built here.
    error = http_error(agents.register(AgentRegister(kind="zeroclaw", host="studio", autonomy_level="sentient")))
    assert error.status_code == 422
    assert "autonomy_level" in error.detail
    error = http_error(agents.register(AgentRegister(kind="zeroclaw", host="studio", auth_method="barter")))
    assert error.status_code == 422
    assert "auth_method" in error.detail
    assert repo.registered == []


# ── register: the row it writes ────────────────────────────────────────────


def test_register_mints_a_urn_and_writes_one_row(repo):
    out = register(model="MiniMax-M2.7", provider="minimax", auth_method="subscription", pid=42)
    assert out["urn"] == f"urn:agent:zeroclaw:studio:{out['session_id']}"
    assert out["session_id"] and out["urn"].endswith(out["session_id"])
    assert out["kind"] == "zeroclaw" and out["runtime"] == "zeroclaw"
    # A plain MiniMax model is only lower-cased, never rewritten: this is the
    # "not the EIH label" branch, so pinning a literal here is intentional (the
    # rewrite target in the test below is derived from sched.MINIMAX_MODEL).
    assert out["model"] == "minimax-m2.7"
    assert out["plan_cap_usd"] == 200.0
    assert len(repo.registered) == 1
    row = repo.registered[0]
    assert row["urn"] == out["urn"] and row["host"] == "studio" and row["kind"] == "zeroclaw"
    assert row["pid"] == 42 and row["auth_method"] == "subscription" and row["plan_cap_usd"] == 200.0
    assert row["started_at"] == row["last_heartbeat"] == out["registered_at"]
    assert [kind for kind, _payload in repo.events] == ["agent.online"]
    assert repo.events[0][1]["urn"] == out["urn"]
    assert len(repo.transactions) == 1 and repo.transactions[0].commits == 1


def test_register_defaults_the_plan_cap_by_auth_method(repo):
    expected = {"subscription": 200.0, "api": 1000.0, "free": 0.0, "unknown": 50.0}
    for auth_method, cap in expected.items():
        register(auth_method=auth_method)
        assert repo.registered[-1]["plan_cap_usd"] == cap, auth_method


def test_register_normalises_the_forbidden_eih_label(repo):
    out = register(model="gpt-5.5", provider="openai", auth_method="api")
    # The EIH/closed-frontier label is normalised to the real served upstream;
    # the exact model string is the scheduler's canonical model, not a literal.
    assert (out["model"], out["provider"]) == (sched.MINIMAX_MODEL, "minimax")
    assert (repo.registered[-1]["model"], repo.registered[-1]["provider"]) == (sched.MINIMAX_MODEL, "minimax")


def test_register_lifts_the_flexible_kinds_to_tier_a(repo):
    for kind in ("opencode", "codex", "doctor", "zeroclaw"):
        out = register(kind=kind, runtime=kind, provider="anthropic")
        assert out["cost_tier"] == "A", kind


# ── register: the dedup contract ───────────────────────────────────────────


def test_re_registering_the_same_instance_replaces_its_row(repo):
    first = register(instance="zc-worker@1")
    second = register(instance="zc-worker@1")
    # The URN is server-minted per call, so the stable identity is the instance:
    # the repository is told to replace the prior (host, kind, instance) row and
    # keep the NEWEST urn. Two inserts, no third identity in the fleet.
    assert first["urn"] != second["urn"]
    assert [call["keep_urn"] for call in repo.dedups] == [first["urn"], second["urn"]]
    assert repo.dedups[-1] == {
        "host": "studio",
        "kind": "zeroclaw",
        "instance": "zc-worker@1",
        "keep_urn": second["urn"],
    }
    assert len(repo.registered) == 2
    assert json.loads(repo.registered[-1]["metadata_json"])["_instance"] == "zc-worker@1"


def test_register_without_an_instance_never_dedups(repo):
    register()
    register()
    assert repo.dedups == []
    assert repo.registered[0]["metadata_json"] is None


def test_a_failing_dedup_never_fails_the_register(repo, capsys):
    repo.dedup_error = RuntimeError("dedup exploded")
    out = register(instance="zc-worker@1")
    assert out["urn"].startswith("urn:agent:zeroclaw:studio:")
    assert len(repo.registered) == 1
    assert repo.transactions[0].commits == 1
    assert "register dedup skipped" in capsys.readouterr().out


# ── heartbeat ──────────────────────────────────────────────────────────────


def heartbeat(**overrides):
    payload = {"urn": "urn:agent:zeroclaw:studio:s1", **overrides}
    return run(agents.heartbeat(AgentHeartbeat(**payload)))


def test_heartbeat_for_an_unknown_urn_is_a_structured_conflict(repo, db):
    repo.heartbeat_rowcount = 0
    error = http_error(agents.heartbeat(AgentHeartbeat(urn="urn:agent:zeroclaw:studio:gone")))
    assert error.status_code == 409
    assert error.detail == "agent not registered: urn:agent:zeroclaw:studio:gone"
    assert repo.transactions[0].commits == 0


def test_heartbeat_acks_and_returns_maintenance_directives(repo, db):
    # The router reads ``(metadata, host_drain_deadline)`` in one LEFT JOIN;
    # ``None`` deadline means the host is not in a timed drain.
    db.row = (json.dumps({"reap_requested_at": 12.0, "drain_reason": "", "cwd": "/srv/x"}), None)
    out = heartbeat()
    assert out["ack"] is True
    assert out["directives"] == {"reap_requested_at": 12.0}
    call = repo.heartbeats[0]
    assert call["urn"] == "urn:agent:zeroclaw:studio:s1"
    assert call["status"] == "online"
    assert call["ts"] == out["ts"]
    assert call["metadata_patch"] is None
    assert repo.transactions[0].commits == 1
    assert repo.ticks == [repo]


def test_heartbeat_without_a_maintenance_request_omits_the_key(repo, db):
    db.row = None
    out = heartbeat(status="idle")
    assert "directives" not in out
    assert repo.heartbeats[0]["status"] == "idle"


def test_heartbeat_refuses_an_unknown_status(repo, db):
    error = http_error(agents.heartbeat(AgentHeartbeat(urn="u", status="zombie")))
    assert error.status_code == 422
    assert "agent status must be one of" in error.detail
    assert repo.heartbeats == []


# ── _maintenance_directives ────────────────────────────────────────────────


def test_maintenance_directives_are_empty_for_an_unmaintained_host(db):
    db.row = None
    assert run(agents._maintenance_directives("urn:agent:zeroclaw:h:1")) == {}


def test_maintenance_directives_never_fail_a_heartbeat(db):
    db.error = RuntimeError("db down")
    assert run(agents._maintenance_directives("urn:agent:zeroclaw:h:1")) == {}
    db.error = None
    db.row = (json.dumps(["not", "a", "dict"]), None)
    assert run(agents._maintenance_directives("urn:agent:zeroclaw:h:1")) == {}
    db.row = (None, None)
    assert run(agents._maintenance_directives("urn:agent:zeroclaw:h:1")) == {}


def test_maintenance_directives_drop_only_none_and_empty_strings(db):
    db.row = (json.dumps({"reap_requested_at": 3.0, "drain_requested_at": None, "drain_reason": " "}), None)
    # The filter is `not in (None, "")`, so a whitespace-only reason survives
    # (pinned as-is; the router itself strips the reason before writing it).
    assert run(agents._maintenance_directives("urn:agent:zeroclaw:h:1")) == {
        "reap_requested_at": 3.0,
        "drain_reason": " ",
    }
    # A live host drain rides back as its deadline float.
    db.row = (None, 99999.0)
    assert run(agents._maintenance_directives("urn:agent:zeroclaw:h:1")) == {"drain_deadline": 99999.0}


# ── _authorize_deregister ──────────────────────────────────────────────────


@pytest.fixture
def no_secret(monkeypatch):
    monkeypatch.delenv("HIVE_BUS_ADMIN_TOKEN", raising=False)
    monkeypatch.delenv("HIVE_SHARED_SECRET", raising=False)


async def _call(fn, *args):
    return fn(*args)


def test_deregister_requires_some_identity(no_secret):
    urn = "urn:agent:zeroclaw:studio:s1"
    error = http_error(_call(agents._authorize_deregister, urn, None, None, None))
    assert error.status_code == 401
    assert "X-Hive-Actor" in error.detail
    error = http_error(_call(agents._authorize_deregister, urn, "  ", None, None))
    assert error.status_code == 401


def test_deregister_refuses_another_agent(no_secret):
    error = http_error(_call(agents._authorize_deregister, "urn:a", "urn:b", None, None))
    assert error.status_code == 403
    assert "agent itself" in error.detail


def test_deregister_allows_the_agent_itself(no_secret):
    run(_call(agents._authorize_deregister, "urn:a", "urn:a", None, None))


def test_deregister_allows_the_admin_tier_for_any_urn(monkeypatch):
    monkeypatch.setenv("HIVE_BUS_ADMIN_TOKEN", ADMIN_TOKEN)
    monkeypatch.delenv("HIVE_SHARED_SECRET", raising=False)
    run(_call(agents._authorize_deregister, "urn:a", None, f"Bearer {ADMIN_TOKEN}", None))
    run(_call(agents._authorize_deregister, "urn:a", "urn:someone-else", f"Bearer {ADMIN_TOKEN}", None))


def test_deregister_admin_tier_bypasses_the_shared_secret(monkeypatch):
    # The admin branch returns before the HIVE_SHARED_SECRET check, so an
    # admin-authorized call needs no X-Hive-Token even when the secret is set
    # and the token is absent or wrong. Pin the ordering: moving the secret
    # check above the admin return would break this.
    monkeypatch.setenv("HIVE_BUS_ADMIN_TOKEN", ADMIN_TOKEN)
    monkeypatch.setenv("HIVE_SHARED_SECRET", "unit-test-shared")
    run(_call(agents._authorize_deregister, "urn:a", None, f"Bearer {ADMIN_TOKEN}", None))
    run(_call(agents._authorize_deregister, "urn:a", None, f"Bearer {ADMIN_TOKEN}", "wrong"))


def test_deregister_admin_token_unset_means_no_one_is_admin(monkeypatch):
    monkeypatch.delenv("HIVE_BUS_ADMIN_TOKEN", raising=False)
    monkeypatch.delenv("HIVE_SHARED_SECRET", raising=False)
    error = http_error(_call(agents._authorize_deregister, "urn:a", None, "Bearer x", None))
    assert error.status_code == 401


def test_deregister_honours_the_shared_secret(monkeypatch):
    monkeypatch.delenv("HIVE_BUS_ADMIN_TOKEN", raising=False)
    monkeypatch.setenv("HIVE_SHARED_SECRET", "unit-test-shared")
    error = http_error(_call(agents._authorize_deregister, "urn:a", "urn:a", None, None))
    assert error.status_code == 401
    assert "X-Hive-Token" in error.detail
    error = http_error(_call(agents._authorize_deregister, "urn:a", "urn:a", None, "wrong"))
    assert error.status_code == 401
    run(_call(agents._authorize_deregister, "urn:a", "urn:a", None, "unit-test-shared"))
