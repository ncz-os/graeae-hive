"""DSH-11 follow-up: the pool counts in GET /v1/hosts are the fleet's live worker census.

The original DSH-11 delivery (commit 20147fbe) lets the dashboard read per-host
agent pools from the hosts feed instead of fetching /v1/agents of its own. The
counts are the numbers an operator reads in the Fleet panel ("how many workers
are online right now"), so they must be a complete, consistent online census:

- the pool ``count`` values agree with what /v1/agents?status=online reports in
  the same read window, and with the ``instances`` the panel renders;
- an agent the bus no longer reports as online (status stale/offline) must not
  be counted -- the pool counts exactly what /v1/agents?status=online would
  have told the page before the fetch was dropped;
- a worker that registers between two reads must be visible in the next census
  (nothing dropped between register and the hosts snapshot).

The two feeds are compared against EACH OTHER in the same read window: an
environment where a live fleet is also present cannot skew the assertion,
because whatever agents are online, the pool counts must equal the census
counts for the hosts they both name.
"""

from __future__ import annotations

import os
import sqlite3
import time
from unittest import mock

import pytest

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402


def _run(coro):
    import asyncio

    return asyncio.run(coro)


@pytest.fixture()
def bus(tmp_path):
    import agent_bus
    from hive.bus import deps as _deps

    env = {"AGENT_BUS_DB": str(tmp_path / "bus.db"), "HIVE_BACKEND": "sqlite", "HIVE_BUS_ADMIN_TOKEN": "adm"}
    with mock.patch.dict(os.environ, env):
        for var in ("MNEMOS_URL", "MNEMOS_TOKEN", "HIVE_SHARED_SECRET", "HIVE_HOSTS_POOLS"):
            os.environ.pop(var, None)
        with mock.patch.object(_deps, "_HIVE_REPO", None):
            _run(_deps.hive_repo().init())
            yield agent_bus, str(tmp_path / "bus.db")


def _call(agent_bus, method, path, body=None, params=None):
    async def go():
        transport = httpx.ASGITransport(app=agent_bus.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            return await c.request(method, path, json=body, params=params)

    return _run(go())


def _clean_db(db_path):
    """Start from an empty agents table: the per-test sqlite file is a fresh tmp
    path, but the app connection was re-bound by the fixture's env swap, so any
    row already visible (however it got there) is dropped before we register."""
    conn = sqlite3.connect(db_path)
    conn.execute("DELETE FROM agents")
    conn.commit()
    conn.close()


def _register(agent_bus, kind="zeroclaw", host="m1", **extra):
    payload = {
        "kind": kind,
        "host": host,
        "runtime": kind,
        "capabilities": ["code"],
        **extra,
    }
    r = _call(agent_bus, "POST", "/v1/agents/register", payload)
    assert r.status_code == 200, r.text
    return r.json()["urn"]


def _pools_by_host(body: dict) -> dict[str, list]:
    """Every pool in the hosts feed, keyed by the host it belongs to (lowercased)."""
    by_host: dict[str, list] = {}
    for p in body["agent_pools"]:
        by_host.setdefault(str(p["host"]).strip().lower(), []).append(p)
    for h in body["hosts"]:
        for p in h["pools"]:
            by_host.setdefault(str(h["host"]).strip().lower(), []).append(p)
    return by_host


def _pool_counts(by_host: dict[str, list]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for host, pools in by_host.items():
        for p in pools:
            counts[host] = counts.get(host, 0) + p["count"]
    return counts


def _census_of(agents: dict) -> dict[str, int]:
    """host (lowercased) -> online agent count, from a /v1/agents?status=online body."""
    census: dict[str, int] = {}
    for a in agents["agents"]:
        host = str(a.get("host") or "").strip().lower()
        census[host] = census.get(host, 0) + 1
    return census


def _read_both(agent_bus):
    """One consistent window: the hosts feed and the agents census, same instant."""
    hosts = _call(agent_bus, "GET", "/v1/hosts", params={"include_stale": "true"}).json()
    agents = _call(agent_bus, "GET", "/v1/agents", params={"status": "online"}).json()
    return hosts, agents


def test_pool_counts_are_the_fleet_wide_online_census(bus):
    """Pool counts must equal the /v1/agents census, and exclude non-online agents.

    A host that carries two online workers, one stale worker and one offline
    worker shows 2 in its pool, and the hosts feed's total online count equals
    what /v1/agents?status=online reports. Stale/offline rows are what
    /v1/agents?status=online hides, and the hosts feed's pools feed the same
    panel, so the two feeds must agree on the same read. (The stale row here is
    status-stale, the same exclusion the census route applies: the pinned
    contract is that the pool never reports more workers than the census.)
    """
    agent_bus, db_path = bus
    _clean_db(db_path)
    now = time.time()
    online_a = _register(agent_bus, kind="zeroclaw", host="ultra", model="m1")
    online_b = _register(agent_bus, kind="zeroclaw", host="ultra", model="m1")
    stale_c = _register(agent_bus, kind="zeroclaw", host="ultra", model="m1")
    offline_d = _register(agent_bus, kind="zeroclaw", host="ultra", model="m1")
    _register(agent_bus, kind="opencode", host="studio", model="m3")

    # push one agent stale and one offline
    conn = sqlite3.connect(db_path)
    conn.execute("UPDATE agents SET last_heartbeat=?, status='stale' WHERE urn=?", (now - 3600, stale_c))
    conn.execute("UPDATE agents SET last_heartbeat=?, status='offline' WHERE urn=?", (now - 3600, offline_d))
    conn.commit()
    conn.close()

    hosts, agents = _read_both(agent_bus)
    by_host = _pools_by_host(hosts)
    census = _census_of(agents)

    # the census: /v1/agents?status=online reports exactly the two online workers + the other agent
    assert agents["count"] == 3
    assert census.get("ultra") == 2, f"expected 2 online agents on ultra, got {census.get('ultra')}"

    # no system watcher on these hosts: the pools sit at the top level
    ultra_pools = by_host.get("ultra", [])
    assert ultra_pools, "no pool for host 'ultra' in the hosts feed"
    # the pool count must agree with the census (2), not count stale/offline rows (4)
    assert ultra_pools[0]["count"] == 2, (
        f"pool count must be the online census (2), got {ultra_pools[0]['count']} "
        "(stale/offline agents leaked into the pool)"
    )
    # and the pool instances list shows the same two workers
    assert len(ultra_pools[0]["instances"]) == 2
    assert {i["urn"] for i in ultra_pools[0]["instances"]} == {online_a, online_b}

    # no system watcher on these hosts, so every pool sits at the top level:
    # the pools' per-host counts must equal the census' per-host counts exactly
    assert _pool_counts(by_host) == census, f"hosts feed pools {_pool_counts(by_host)} != agents census {census}"
    # agents_online: the whole online fleet (both workers + the opencode agent)
    assert hosts["agents_online"] == agents["count"] == 3


def test_new_worker_is_visible_in_the_next_census(bus):
    """A worker that registers between two reads must not be dropped by the read path.

    The dashboard polls the hosts feed every cycle and trusts it to be the whole
    online fleet (it no longer fetches /v1/agents of its own). A brand-new
    worker on a host with no system watcher must appear in the pool on the very
    next read -- and the /v1/agents census must show the same, in the same
    window.
    """
    agent_bus, db_path = bus
    _clean_db(db_path)
    fresh = _register(agent_bus, kind="zeroclaw", host="nova", model="m1")

    hosts, agents = _read_both(agent_bus)
    nova = _pools_by_host(hosts).get("nova", [])
    assert nova, "the freshly registered worker is missing from the hosts feed census"
    assert nova[0]["count"] == 1
    assert [i["urn"] for i in nova[0]["instances"]] == [fresh]

    # the count and the top-level census agree on the same read
    assert hosts["agents_online"] == 1
    assert _census_of(agents) == {"nova": 1}
