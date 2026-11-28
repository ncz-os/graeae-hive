"""Control-loop mode, budget, heartbeat, dry-run decorator and PUT endpoint tests."""

import asyncio
import json
import os
from unittest import mock

import pytest

from hive.cp.lifecycle import DDL
from hive.cp.loops import KNOWN_LOOPS, dry_run_action, set_loop_control
from hive.persistence import _sqlite_async


def _run(coro):
    return asyncio.run(coro)


async def _connection():
    db = await _sqlite_async.connect(":memory:")
    await db.executescript(DDL)
    return db


async def _control(db, loop="placer"):
    cursor = await db.execute(
        "SELECT mode, actions_per_hour, actions_in_window, window_started_at, heartbeat_at "
        "FROM loop_control WHERE loop = ?",
        (loop,),
    )
    return await cursor.fetchone()


async def _decisions(db):
    cursor = await db.execute("SELECT loop, action, mode, outcome_json FROM decisions ORDER BY created_at, id")
    return await cursor.fetchall()


def test_ddl_is_additive_and_idempotent():
    async def scenario():
        db = await _connection()
        await db.executescript(DDL)
        cursor = await db.execute("PRAGMA table_info(loop_control)")
        cols = {r[1]: r for r in await cursor.fetchall()}
        await db.close()
        return cols

    cols = _run(scenario())
    assert {"loop", "mode", "actions_per_hour", "actions_in_window", "window_started_at", "heartbeat_at"} <= set(cols)
    assert cols["changed_by"][3] == 0 and cols["changed_at"][3] == 0  # nullable


def test_dry_run_records_decision_without_invoking_action():
    async def scenario():
        db = await _connection()
        await set_loop_control(db, "placer", "dry_run", 2, actor="op", now=1)
        called = False

        async def action(_db):
            nonlocal called
            called = True

        result = await dry_run_action(action)(db, loop="placer", rule="place", inputs={"job": "x"}, now=2)
        decisions = await _decisions(db)
        state = await _control(db)
        await db.close()
        return result, decisions, state, called

    result, decisions, state, called = _run(scenario())
    assert result["reason"] == "dry_run"
    placed = [d for d in decisions if d[1] == "would_run"]
    assert placed[0][2] == "dry_run"
    assert json.loads(placed[0][3]) == {"performed": False, "reason": "dry_run"}
    assert state[4] == 2.0 and state[2] == 0
    assert not called


def test_off_never_invokes_action_and_records_heartbeat():
    async def scenario():
        db = await _connection()
        await set_loop_control(db, "placer", "off", 10, actor="op", now=1)

        async def action(_db):
            raise AssertionError("off mode must not invoke action")

        result = await dry_run_action(action)(db, loop="placer", rule="place", now=3)
        state = await _control(db)
        await db.close()
        return result, state

    result, state = _run(scenario())
    assert result["reason"] == "off"
    assert state[0] == "off" and state[4] == 3.0


def test_off_stops_a_live_loop_on_the_next_tick():
    async def scenario():
        db = await _connection()
        await set_loop_control(db, "placer", "live", 5, actor="op", now=1)
        calls = 0

        async def action(_db):
            nonlocal calls
            calls += 1

        wrapped = dry_run_action(action)
        first = await wrapped(db, loop="placer", rule="r", now=2)
        await set_loop_control(db, "placer", "off", 5, actor="op", now=3)
        second = await wrapped(db, loop="placer", rule="r", now=4)
        await db.close()
        return first, second, calls

    first, second, calls = _run(scenario())
    assert first["performed"] is True and second["performed"] is False
    assert calls == 1


def test_unconfigured_loop_defaults_off_and_gets_heartbeat():
    async def scenario():
        db = await _connection()

        async def action(_db):
            raise AssertionError("unconfigured loops must default off")

        result = await dry_run_action(action)(db, loop="new-loop", rule="tick", now=4)
        state = await _control(db, "new-loop")
        await db.close()
        return result, state

    result, state = _run(scenario())
    assert result["reason"] == "off"
    assert state[0] == "off" and state[4] == 4.0


def test_live_action_obeys_per_hour_budget_and_resets_on_the_hour_boundary():
    async def scenario():
        db = await _connection()
        await set_loop_control(db, "placer", "live", 1, actor="op", now=1)
        calls = 0

        async def action(_db):
            nonlocal calls
            calls += 1
            return "acted"

        wrapped = dry_run_action(action)
        out = [await wrapped(db, loop="placer", rule="p", now=t) for t in (10, 20, 3600, 3601)]
        await db.close()
        return out, calls

    out, calls = _run(scenario())
    assert [o["performed"] for o in out] == [True, False, False, True]
    assert out[1]["reason"] == "budget_exhausted"
    assert calls == 2


def test_live_with_zero_budget_never_acts():
    async def scenario():
        db = await _connection()
        await set_loop_control(db, "placer", "live", 0, actor="op", now=1)

        async def action(_db):
            raise AssertionError("zero budget")

        result = await dry_run_action(action)(db, loop="placer", rule="p", now=2)
        await db.close()
        return result

    assert _run(scenario())["reason"] == "budget_exhausted"


def test_live_action_failure_records_decision_spends_budget_and_reraises():
    async def scenario():
        db = await _connection()
        await set_loop_control(db, "placer", "live", 3, actor="op", now=1)

        async def action(conn):
            await conn.execute(
                "INSERT INTO decisions (id, loop, action, created_at) VALUES ('partial', 'placer', 'partial', 1)"
            )
            raise RuntimeError("boom")

        with pytest.raises(RuntimeError, match="boom"):
            await dry_run_action(action)(db, loop="placer", rule="p", job_id="j1", now=5)
        decisions = await _decisions(db)
        state = await _control(db)
        await db.close()
        return decisions, state

    decisions, state = _run(scenario())
    failed = [d for d in decisions if d[1] == "failed"]
    assert len(failed) == 1 and failed[0][2] == "live"
    outcome = json.loads(failed[0][3])
    assert outcome["performed"] is False and "RuntimeError" in outcome["error"] and "boom" in outcome["error"]
    assert not [d for d in decisions if d[1] == "partial"]  # action partial write rolled back
    assert state[2] == 1 and state[4] == 5.0  # attempt spent budget, heartbeat recorded


def test_failed_attempts_count_against_the_hourly_budget():
    async def scenario():
        db = await _connection()
        await set_loop_control(db, "placer", "live", 1, actor="op", now=1)
        calls = 0

        async def action(_db):
            nonlocal calls
            calls += 1
            raise ValueError("nope")

        wrapped = dry_run_action(action)
        with pytest.raises(ValueError):
            await wrapped(db, loop="placer", rule="p", now=5)
        second = await wrapped(db, loop="placer", rule="p", now=6)
        await db.close()
        return second, calls

    second, calls = _run(scenario())
    assert second["reason"] == "budget_exhausted" and calls == 1


def test_set_loop_control_validates_and_logs_decision():
    async def scenario():
        db = await _connection()
        with pytest.raises(ValueError):
            await set_loop_control(db, "placer", "bogus", 1, actor="op")
        with pytest.raises(KeyError):
            await set_loop_control(db, "no-such-loop", "off", 1, actor="op")
        first = await set_loop_control(db, "placer", "dry_run", 4, actor="alice", now=10)
        second = await set_loop_control(db, "placer", "live", None, actor="bob", now=20)
        decisions = await db.execute("SELECT loop, rule, action, inputs_json FROM decisions ORDER BY created_at")
        rows = await decisions.fetchall()
        await db.close()
        return first, second, rows

    first, second, rows = _run(scenario())
    assert first["mode"] == "dry_run" and first["changed_by"] == "alice" and first["changed_at"] == 10
    assert second["mode"] == "live" and second["actions_per_hour"] == 4  # budget kept when omitted
    assert len(rows) == 2 and rows[1][1] == "set_mode"
    assert json.loads(rows[1][3]) == {"actor": "bob", "from": "dry_run", "to": "live", "actions_per_hour": 4}


def test_known_loops_listed():
    assert "placer" in KNOWN_LOOPS and len(KNOWN_LOOPS) >= 6


# ---- HTTP endpoint ----

httpx = pytest.importorskip("httpx")


@pytest.fixture()
def bus(tmp_path):
    os.environ.setdefault("HIVE_BACKEND", "sqlite")
    import agent_bus
    from hive.bus import deps as _deps

    env = {"AGENT_BUS_DB": str(tmp_path / "bus.db"), "HIVE_BACKEND": "sqlite", "HIVE_BUS_ADMIN_TOKEN": "adm"}
    with mock.patch.dict(os.environ, env):
        for var in ("MNEMOS_URL", "MNEMOS_TOKEN", "HIVE_SHARED_SECRET"):
            os.environ.pop(var, None)
        with mock.patch.object(_deps, "_HIVE_REPO", None):
            _run(_deps.hive_repo().init())
            yield agent_bus, _deps


def _call(agent_bus, method, path, body=None, actor=None, admin=True):
    headers = {}
    if actor:
        headers["X-Hive-Actor"] = actor
    if admin:
        headers["Authorization"] = "Bearer adm"

    async def go():
        transport = httpx.ASGITransport(app=agent_bus.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            return await c.request(method, path, json=body, headers=headers)

    return _run(go())


def _register(agent_bus):
    payload = {
        "kind": "opencode",
        "host": "m1",
        "runtime": "opencode",
        "status": "online",
        "capabilities": ["code"],
        "cost_tier": "B",
    }
    return _call(agent_bus, "POST", "/v1/agents/register", payload, admin=False).json()["urn"]


def test_put_loop_sets_mode_reports_actor_and_writes_decision(bus):
    agent_bus, deps = bus
    urn = _register(agent_bus)
    r = _call(agent_bus, "PUT", "/v1/cp/loops/placer", {"mode": "dry_run", "actions_per_hour": 7}, actor=urn)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["mode"] == "dry_run" and body["actions_per_hour"] == 7
    assert body["changed_by"] == urn and body["changed_at"] > 0

    async def rows():
        async with deps.connect_db() as db:
            cur = await db.execute("SELECT loop, rule, mode FROM decisions")
            return await cur.fetchall()

    assert [tuple(x) for x in _run(rows())] == [("placer", "set_mode", "dry_run")]


def test_put_loop_error_codes(bus):
    agent_bus, _ = bus
    urn = _register(agent_bus)
    put = "/v1/cp/loops/placer"
    assert _call(agent_bus, "PUT", put, {"mode": "live"}, admin=False).status_code == 401
    assert _call(agent_bus, "PUT", put, {"mode": "live"}, actor=urn, admin=False).status_code == 403
    assert _call(agent_bus, "PUT", put, {"mode": "bogus"}, actor=urn).status_code == 422
    assert _call(agent_bus, "PUT", put, {"mode": "live", "actions_per_hour": -1}, actor=urn).status_code == 422
    assert _call(agent_bus, "PUT", "/v1/cp/loops/nope", {"mode": "live"}, actor=urn).status_code == 404
