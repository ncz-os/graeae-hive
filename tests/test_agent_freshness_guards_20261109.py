"""Phantom-agent guards: server-clock freshness (2026-11-09 12:10Z order).

Five phantom ``urn:agent:zeroclaw:contract:*`` agents reached the production
registry with ``last_heartbeat = 1_800_000_000`` (a test-fixture NOW in 2027):
they never went stale (every cutoff is ``last_heartbeat < now - X`` -- a
future-dated heartbeat is never older than anything) and counted as live
zeroclaw slots the placer could offer work to. The vector was a contract /
characterisation test calling the repository's ``register_agent`` directly
(HTTP routes already stamp server time) with a fixture clock.

Two guards, each red on the pre-fix tree (286053c7):

1. ``register_agent`` / ``heartbeat_agent`` REJECT agent timestamps more than a
   few minutes in the future (server stamps time; client time cannot persist).
2. The tests' own locality guard lives in tests/conftest.py and is pinned by
   tests/test_bus_locality_guard_20261109.py.

The reap side of the order is integrate's landed clock-skew contract
(``select_clock_skew_agent_urns`` -> ``mark_agents_stale``, pinned by
tests/test_agent_clock_guard_20261109.py): a future-dated heartbeat is swept
to ``stale`` regardless of its value. The branch's parallel server-clock
backstop (straight to ``offline``) is dropped on the 215082e1 rebase -- it
reaped the same rows twice with a harder terminal state than the deployed
contract.
"""

from __future__ import annotations

import asyncio
import time

import pytest

from hive.persistence.sqlite import SqliteHiveRepository


def _run(coro):
    return asyncio.run(coro)


async def _repo_with_agent(urn: str, *, last_heartbeat: float) -> SqliteHiveRepository:
    import tempfile
    from pathlib import Path

    tmp = tempfile.TemporaryDirectory()
    repo = SqliteHiveRepository(str(Path(tmp.name) / "freshness.db"))
    await repo.init()
    async with repo.connection() as tx:
        await repo.register_agent(
            tx,
            urn=urn,
            kind="zeroclaw",
            runtime="zeroclaw",
            model="contract-model",
            provider="contract-provider",
            cost_tier="B",
            autonomy_level="interactive",
            auth_method="api",
            plan_cap_usd=10.0,
            host="contract-host",
            session_id="s1",
            pid=4242,
            started_at=last_heartbeat - 10,
            last_heartbeat=last_heartbeat,
        )
        await tx.commit()
    repo._tmpdir = tmp  # keep the TemporaryDirectory alive for the repo's lifetime
    return repo


# --------------------------------------------------------------------------- #
# guard 1 -- the repository rejects future agent timestamps
# --------------------------------------------------------------------------- #


def test_register_rejects_a_future_heartbeat_timestamp():
    """``register_agent(last_heartbeat=now+1h)`` must raise -- the phantom rows'
    exact vector (a fixture NOW in 2027 written through the repo layer)."""

    async def scenario():
        import tempfile
        from pathlib import Path

        tmp = tempfile.TemporaryDirectory()
        repo = SqliteHiveRepository(str(Path(tmp.name) / "freshness.db"))
        await repo.init()
        async with repo.connection() as tx:
            with pytest.raises(ValueError):
                await repo.register_agent(
                    tx,
                    urn="urn:agent:zeroclaw:contract:future-hb",
                    kind="zeroclaw",
                    runtime="zeroclaw",
                    model="m",
                    provider="p",
                    cost_tier="B",
                    autonomy_level="interactive",
                    auth_method="api",
                    plan_cap_usd=10.0,
                    host="contract-host",
                    session_id="s1",
                    pid=1,
                    started_at=time.time(),
                    last_heartbeat=time.time() + 3600,
                )

    _run(scenario())


def test_register_rejects_a_future_started_at():
    async def scenario():
        import tempfile
        from pathlib import Path

        tmp = tempfile.TemporaryDirectory()
        repo = SqliteHiveRepository(str(Path(tmp.name) / "freshness.db"))
        await repo.init()
        async with repo.connection() as tx:
            with pytest.raises(ValueError):
                await repo.register_agent(
                    tx,
                    urn="urn:agent:zeroclaw:contract:future-started",
                    kind="zeroclaw",
                    runtime="zeroclaw",
                    model="m",
                    provider="p",
                    cost_tier="B",
                    autonomy_level="interactive",
                    auth_method="api",
                    plan_cap_usd=10.0,
                    host="contract-host",
                    session_id="s1",
                    pid=1,
                    started_at=time.time() + 3600,
                    last_heartbeat=time.time(),
                )

    _run(scenario())


def test_heartbeat_rejects_a_future_timestamp():
    async def scenario():
        repo = await _repo_with_agent("urn:agent:zeroclaw:contract:hb-future", last_heartbeat=time.time())
        async with repo.connection() as tx:
            with pytest.raises(ValueError):
                await repo.heartbeat_agent(
                    tx, urn="urn:agent:zeroclaw:contract:hb-future", ts=time.time() + 3600, status="online"
                )

    _run(scenario())


def test_register_and_heartbeat_accept_server_clock_timestamps():
    """The sane path still works -- the guard must not reject real clocks."""

    async def scenario():
        repo = await _repo_with_agent("urn:agent:zeroclaw:contract:sane", last_heartbeat=time.time())
        async with repo.connection() as tx:
            await repo.heartbeat_agent(tx, urn="urn:agent:zeroclaw:contract:sane", ts=time.time(), status="idle")
            await tx.commit()

    _run(scenario())


# --------------------------------------------------------------------------- #
# guard 2 -- the server-clock sweep
# --------------------------------------------------------------------------- #
