"""One live executor, a registry per loop (2026-11-05, INBOX item 20 / TASK A).

``hive/cp/live_executor.py`` was built for the disposition loop alone: it
hard-codes ``LOOP = "disposition"`` and ``ACTIONS = {"requeue_elsewhere":
"requeue"}``, and both of its store queries filter on that loop name. Every
other live loop (reviewer, pool, placer, verifier, deployer, merge_train) has no
way in, and the allow-list is one global.

This is the foundation the other five live loops register into:

* ``hive/cp/live_registry.py`` holds ``HANDLERS[loop][action] = handler`` with
  the disposition entry registered, and a handler is ``(client, entry, row) ->
  response`` (async or not) that raises on failure;
* ``bus_client.live_actions(loop=...)`` reads ``HIVE_CP_LIVE_ACTIONS_<LOOP>``,
  falling back to the global list ONLY for disposition -- every other loop
  defaults to NOTHING allowed, so a loop flipped live without an allow-list
  refuses everything instead of inheriting the disposition allow-list;
* ``live_executor.execute(loop=...)`` looks its handler up in the registry (no
  handler -> ``action_not_executable``) and scopes its cooldown, failure and
  refusal queries to that loop, so two live loops have independent windows;
* ``runner`` uses the same registry to decide whether a live loop has an
  executor at all.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import bus_client, live_executor, live_registry, runner


def _run(coro):
    return asyncio.run(coro)


# ── the registry ──────────────────────────────────────────────────────────


def test_the_disposition_entry_is_registered():
    handler = live_registry.handler_for("disposition", "requeue_elsewhere")
    assert callable(handler)
    assert live_registry.has_handlers("disposition") is True


def test_an_unknown_loop_or_action_has_no_handler():
    assert live_registry.handler_for("verifier", "verify_delivery") is None
    assert live_registry.handler_for("disposition", "not_an_action") is None
    assert live_registry.has_handlers("nope") is False


def test_registering_the_same_handler_twice_is_idempotent():
    handler = live_registry.handler_for("disposition", "requeue_elsewhere")
    live_registry.register("disposition", "requeue_elsewhere", handler)
    assert live_registry.handler_for("disposition", "requeue_elsewhere") is handler


def test_registering_a_different_handler_over_one_is_refused():
    async def first(client, entry, row):
        return {}

    async def second(client, entry, row):
        return {}

    live_registry.register("selftest-overwrite", "do_thing", first)
    try:
        with pytest.raises(ValueError):
            live_registry.register("selftest-overwrite", "do_thing", second)
        assert live_registry.handler_for("selftest-overwrite", "do_thing") is first
    finally:
        live_registry.unregister("selftest-overwrite", "do_thing")
    assert live_registry.handler_for("selftest-overwrite", "do_thing") is None


def test_registering_a_loop_adds_one_entry_without_touching_the_others():
    async def handler(client, entry, row):
        return {"ok": True}

    live_registry.register("selftest-loop", "do_thing", handler)
    try:
        assert live_registry.handler_for("selftest-loop", "do_thing") is handler
        assert live_registry.handler_for("disposition", "requeue_elsewhere") is not None
    finally:
        live_registry.unregister("selftest-loop", "do_thing")


# ── the per-loop allow-list ───────────────────────────────────────────────


def test_the_disposition_falls_back_to_the_global_list(monkeypatch):
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_DISPOSITION", raising=False)
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", "requeue_elsewhere")
    assert bus_client.live_actions(loop="disposition") == frozenset({"requeue_elsewhere"})


def test_the_disposition_loop_own_list_wins_over_the_global_one(monkeypatch):
    """``HIVE_CP_LIVE_ACTIONS_DISPOSITION`` is the disposition loop's list if set."""
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", "requeue_elsewhere")
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_DISPOSITION", "requeue_elsewhere,other_action")
    assert bus_client.live_actions(loop="disposition") == frozenset({"requeue_elsewhere", "other_action"})


def test_a_blank_disposition_list_falls_back_to_the_global_one(monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", "requeue_elsewhere")
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_DISPOSITION", "   ")
    assert bus_client.live_actions(loop="disposition") == frozenset({"requeue_elsewhere"})


def test_another_loop_never_inherits_the_global_list(monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", "requeue_elsewhere")
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", raising=False)
    assert bus_client.live_actions(loop="reviewer") == frozenset()


def test_another_loop_reads_its_own_list(monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", "requeue_elsewhere")
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", "submit_review, requeue_elsewhere")
    assert bus_client.live_actions(loop="reviewer") == frozenset({"submit_review", "requeue_elsewhere"})


def test_with_no_loop_named_the_global_list_is_unchanged(monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", "requeue_elsewhere")
    assert bus_client.live_actions() == frozenset({"requeue_elsewhere"})


# ── the executor: no handler, no allow-list ───────────────────────────────


class FakeClient:
    """Records the calls the executor makes; one method per handler in the tests."""

    def __init__(self, fail: bool = False):
        self.calls: list[tuple] = []
        self.avoided: list[tuple] = []
        self.fail = fail
        self.actor_urn = "urn:test"

    def requeue(self, job_id, reason, *, failed_hosts=(), avoid_models=()):
        self.calls.append(("requeue", job_id, tuple(failed_hosts)))
        self.avoided.append((job_id, tuple(avoid_models)))
        if self.fail:
            raise bus_client.BusCallError("nope")
        return {"ok": True}


def _entry(job_id: str, *, action: str = "requeue_elsewhere", rule: str = "r") -> dict:
    return {
        "job_id": job_id,
        "rule": rule,
        "action": action,
        "tier": "automatic",
        "inputs": {},
        "outcome": {},
    }


async def _with_db(path: str, work):
    """Run ``work(conn)`` against a real (async) control-plane store."""
    async with runner.sqlite_connection(path) as conn:
        await runner.ensure_schema(conn)
        await conn.commit()
        return await work(conn)


def test_an_unknown_loop_refuses_every_entry(tmp_path):
    client = FakeClient()

    async def work(conn):
        return await live_executor.execute(
            conn,
            [_entry("j1")],
            loop="no-such-loop",
            client=client,
            rows={},
            budget=10,
            used=0,
            window_start=0.0,
            now=1_800_000_000.0,
            cooldown_s=1800.0,
            record_decisions=runner.record_decisions,
            fail_cooldown_s_value=600.0,
        )

    out = _run(_with_db(str(tmp_path / "cp.db"), work))
    assert out["live_executed"] == 0
    assert out["live_refused"] == 1
    assert client.calls == []


def test_a_loop_with_no_allow_list_refuses_every_entry(tmp_path, monkeypatch):
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_SELFTEST", raising=False)
    client = FakeClient()

    async def handle(client_, entry, row):
        client_.calls.append(("selftest", entry.get("job_id")))
        return {"ok": True}

    live_registry.register("selftest", "requeue_elsewhere", handle)
    try:

        async def work(conn):
            return await live_executor.execute(
                conn,
                [_entry("j1")],
                loop="selftest",
                client=client,
                rows={},
                budget=10,
                used=0,
                window_start=0.0,
                now=1_800_000_000.0,
                cooldown_s=1800.0,
                record_decisions=runner.record_decisions,
                fail_cooldown_s_value=600.0,
            )

        out = _run(_with_db(str(tmp_path / "cp2.db"), work))
    finally:
        live_registry.unregister("selftest", "requeue_elsewhere")
    assert out["live_executed"] == 0
    assert client.calls == []


def test_two_loops_keep_independent_cooldowns(tmp_path, monkeypatch):
    """A live call in one loop must not silence the same job in another."""
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", "requeue_elsewhere")
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_OTHER", "requeue_elsewhere")

    async def handle(client_, entry, row):
        return client_.requeue(entry["job_id"], "why")

    live_registry.register("other", "requeue_elsewhere", handle)
    client = FakeClient()
    now = 1_800_000_000.0

    async def work(conn):
        first = await live_executor.execute(
            conn,
            [_entry("same-job")],
            loop="disposition",
            client=client,
            rows={},
            budget=10,
            used=0,
            window_start=now - 60,
            now=now,
            cooldown_s=1800.0,
            record_decisions=runner.record_decisions,
            fail_cooldown_s_value=600.0,
        )
        await conn.commit()
        second = await live_executor.execute(
            conn,
            [_entry("same-job")],
            loop="other",
            client=client,
            rows={},
            budget=10,
            used=0,
            window_start=now - 60,
            now=now,
            cooldown_s=1800.0,
            record_decisions=runner.record_decisions,
            fail_cooldown_s_value=600.0,
        )
        await conn.commit()
        return first, second

    try:
        first, second = _run(_with_db(str(tmp_path / "cp3.db"), work))
    finally:
        live_registry.unregister("other", "requeue_elsewhere")
    assert first["live_executed"] == 1
    assert second["live_executed"] == 1, "the other loop's cooldown is its own"


def test_one_loop_failing_never_stops_the_other(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", "requeue_elsewhere")
    client = FakeClient(fail=True)

    async def work(conn):
        return await live_executor.execute(
            conn,
            [_entry("j-fail"), _entry("j-ok")],
            loop="disposition",
            client=client,
            rows={},
            budget=10,
            used=0,
            window_start=0.0,
            now=1_800_000_000.0,
            cooldown_s=1800.0,
            record_decisions=runner.record_decisions,
            fail_cooldown_s_value=600.0,
        )

    out = _run(_with_db(str(tmp_path / "cp4.db"), work))
    assert out["live_failed"] == 2  # both attempts failed, neither stopped the tick
    assert len(client.calls) == 2


def test_the_runner_offers_a_client_to_any_loop_with_handlers(monkeypatch):
    monkeypatch.setenv("HIVE_CP_ACTOR_URN", "urn:agent:cp:test")
    assert runner._live_bus_client("disposition", "live", "http://bus.invalid", None) is not None
    assert runner._live_bus_client("deployer", "live", "http://bus.invalid", None) is not None


def test_two_loops_spend_independent_hourly_budgets(tmp_path, monkeypatch):
    """One unit spent in a loop must not take the other loop's unit in the same hour (TASK A)."""
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", "requeue_elsewhere")
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_OTHERB", "requeue_elsewhere")

    async def handle(client_, entry, row):
        return client_.requeue(entry["job_id"], "why")

    live_registry.register("otherb", "requeue_elsewhere", handle)
    client = FakeClient()
    now = 1_800_000_000.0

    async def work(conn):
        # both loops go live with ONE unit of budget each, same hour window
        for loop in ("disposition", "otherb"):
            await conn.execute(
                "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
                "VALUES (?, 'live', 1, 0, 0) ON CONFLICT(loop) DO UPDATE SET mode = 'live', actions_per_hour = 1",
                (loop,),
            )
        await conn.commit()
        first = await runner.execute_live(conn, "disposition", [_entry("j-a")], [], client=client, now=now)
        await conn.commit()
        second = await runner.execute_live(conn, "otherb", [_entry("j-b")], [], client=client, now=now)
        await conn.commit()
        return first, second

    try:
        first, second = _run(_with_db(str(tmp_path / "cp-budget.db"), work))
    finally:
        live_registry.unregister("otherb", "requeue_elsewhere")
    assert first["live_executed"] == 1
    assert second["live_executed"] == 1, "the other loop's hourly budget is its own"


def test_a_failing_handler_in_one_loop_never_stops_the_other_loop(tmp_path, monkeypatch):
    """A handler that raises is contained to its own loop; the next loop still acts live (TASK A)."""
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", "requeue_elsewhere")
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_OTHERC", "requeue_elsewhere")

    async def boom(client_, entry, row):
        raise RuntimeError("handler bug")

    async def ok(client_, entry, row):
        return client_.requeue(entry["job_id"], "why")

    live_registry.register("otherc", "requeue_elsewhere", boom)
    live_registry.register("otherd", "requeue_elsewhere", ok)
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_OTHERD", "requeue_elsewhere")
    client = FakeClient()
    now = 1_800_000_000.0

    async def work(conn):
        first = await live_executor.execute(
            conn,
            [_entry("j-1")],
            loop="otherc",
            client=client,
            rows={},
            budget=10,
            used=0,
            window_start=0.0,
            now=now,
            cooldown_s=1800.0,
            record_decisions=runner.record_decisions,
            fail_cooldown_s_value=600.0,
        )
        await conn.commit()
        second = await live_executor.execute(
            conn,
            [_entry("j-2")],
            loop="otherd",
            client=client,
            rows={},
            budget=10,
            used=0,
            window_start=0.0,
            now=now,
            cooldown_s=1800.0,
            record_decisions=runner.record_decisions,
            fail_cooldown_s_value=600.0,
        )
        await conn.commit()
        return first, second

    try:
        first, second = _run(_with_db(str(tmp_path / "cp-crossloop.db"), work))
    finally:
        live_registry.unregister("otherc", "requeue_elsewhere")
        live_registry.unregister("otherd", "requeue_elsewhere")
    assert first["live_executed"] == 0 and first["live_failed"] == 1
    assert second["live_executed"] == 1, "a failing handler in one loop never stops the other loop"
    assert [c[1] for c in client.calls] == ["j-2"]
