"""The SWR background refresher serves EVERY cache, not just the first one that spawned it (2026-11-09).

Live: after a bus restart the triage cache spawned the per-loop refresher first; the board-route cache
(/v1/cp/lanes, /v1/cp/lifecycle) then never refreshed, so the dashboard showed every merge lane's heartbeat
frozen at the restart time while the loops themselves were live.
"""

import asyncio
import logging

from hive.bus import swr


def _stale_entry(cache, key, builds, label):
    def build():
        builds.append(label)
        return {"label": label}

    body = {"label": f"{label}-old"}
    swr._attach(body, build)
    cache[key] = swr.Entry(0.0, body, None)  # at=0: stale for any TTL


def test_two_caches_on_one_loop_both_refresh(monkeypatch):
    monkeypatch.setattr(swr, "TICK_SEC", 0.01)
    monkeypatch.setattr(swr, "enabled", lambda: True)
    first, second, builds = {}, {}, []
    _stale_entry(first, "triage", builds, "triage")
    _stale_entry(second, "lanes", builds, "lanes")

    async def scenario():
        swr.spawn_refresher(first)
        swr.spawn_refresher(second)  # the second cache must get a refresher of its own
        await asyncio.sleep(0.1)
        for task in list(swr._TASKS.values()):
            task.cancel()

    asyncio.run(scenario())
    assert "triage" in builds
    assert "lanes" in builds, "the second cache was never refreshed"
    assert second["lanes"].body["label"] == "lanes"


def test_spawn_is_still_idempotent_per_cache(monkeypatch):
    monkeypatch.setattr(swr, "TICK_SEC", 0.01)
    monkeypatch.setattr(swr, "enabled", lambda: True)
    cache = {}

    async def scenario():
        swr.spawn_refresher(cache)
        swr.spawn_refresher(cache)
        mine = [t for k, t in swr._TASKS.items() if k[1] == id(cache) and not t.done()]
        for task in list(swr._TASKS.values()):
            task.cancel()
        return len(mine)

    assert asyncio.run(scenario()) == 1


def test_a_failed_refresh_is_logged_and_keeps_the_old_snapshot(monkeypatch, caplog):
    monkeypatch.setattr(swr, "TICK_SEC", 0.01)
    monkeypatch.setattr(swr, "enabled", lambda: True)
    cache = {}

    def boom():
        raise RuntimeError("store unreachable")

    body = {"label": "old"}
    swr._attach(body, boom)
    cache["lanes"] = swr.Entry(0.0, body, None)

    async def scenario():
        swr.spawn_refresher(cache)
        await asyncio.sleep(0.08)
        for task in list(swr._TASKS.values()):
            task.cancel()

    with caplog.at_level(logging.WARNING, logger="hive.bus.swr"):
        asyncio.run(scenario())
    assert cache["lanes"].body["label"] == "old"
    warnings = [r for r in caplog.records if "refresh" in r.getMessage() and "lanes" in r.getMessage()]
    assert len(warnings) == 1, "one warning per failure streak, not one per tick"
