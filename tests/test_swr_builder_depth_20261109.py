"""The refresher re-attaches the same builder: no call frame per tick (2026-11-09 19:16Z RecursionError)."""

import asyncio
import sys

from hive.bus import swr


def test_thousands_of_refreshes_keep_a_constant_builder_depth(monkeypatch):
    monkeypatch.setattr(swr, "TICK_SEC", 0)
    monkeypatch.setattr(swr, "TTL_SEC", 0)
    monkeypatch.setattr(swr, "enabled", lambda: True)
    builds = {"n": 0}
    depth = {"max": 0}

    async def build():
        builds["n"] += 1
        frame, d = sys._getframe(), 0
        while frame is not None:
            d, frame = d + 1, frame.f_back
        depth["max"] = max(depth["max"], d)
        return {"n": builds["n"]}

    async def scenario():
        cache = swr.new_cache()
        await swr.serve(cache, "k", build, inflight={})
        task = asyncio.ensure_future(swr._refresh_loop(cache))
        for _ in range(20000):  # bounded: a wedged refresher fails the test instead of hanging it
            if builds["n"] >= 1500:
                break
            await asyncio.sleep(0)
        task.cancel()
        return cache

    cache = asyncio.run(scenario())
    assert cache["k"].body["n"] >= 1500
    assert depth["max"] < 100, depth
