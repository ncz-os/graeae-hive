"""The verifier reads the host roster itself (found by the tick-twice harness, 2026-11-12).

``decide_verifier`` takes its build hosts from ``bus.host_rows`` only when ``bus.hosts_ok``,
and ``BusReads`` fetches ``/v1/hosts`` lazily -- only the placer and the pool manager asked for
it. A tick where neither of them runs (both ``off``, or the per-loop scheduler of
LOOP-ARCHITECTURE 2.2, where each loop is its own task) left the verifier with no hosts, so every
delivered head waited ``no_build_hosts`` forever. The verifier now asks for the roster itself.
"""

from __future__ import annotations

import json
import sqlite3

from hive.cp import runner

HEAD = "a" * 40


def _host(name):
    return {
        "host": name,
        "status": "online",
        "last_heartbeat": 0,
        "stale": False,
        "arch": "x86_64",
        "cpu_threads": 16,
        "ram_gb": 64,
        "load_1min": 0.2,
    }


def test_the_verifier_alone_still_sees_the_build_hosts(tmp_path, monkeypatch):
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    monkeypatch.setenv("HIVE_CP_VERIFY_POLICY", "off")
    store = tmp_path / "cp.db"
    row = {
        "id": "v-1",
        "kind": "author",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/v-1",
        "base_branch": "main",
        "head_sha": HEAD,
        "result": {"head_sha": HEAD, "commits": [HEAD], "pushed": True},
    }
    asked = []

    def hosts(base_url, **_kw):
        asked.append(base_url)
        return {"hosts": [_host("host-a")]}

    conn = sqlite3.connect(store)
    conn.close()

    async def seed():
        async with runner.sqlite_connection(str(store)) as aconn:
            await runner.ensure_schema(aconn)
            await aconn.execute(
                "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
                "VALUES ('verifier', 'dry_run', 10, 0, 0)"
            )
            await aconn.commit()

    import asyncio

    asyncio.run(seed())
    runner.tick(
        connection=runner.sqlite_connection(str(store)),
        bus_url="http://bus.invalid",
        fetcher=lambda: {"jobs": [row]},
        hosts_fetcher=hosts,
        now=1_800_000_000.0,
    )
    conn = sqlite3.connect(store)
    try:
        found = conn.execute(
            "SELECT rule, action, inputs_json FROM decisions WHERE loop = 'verifier' AND job_id = 'v-1'"
        ).fetchall()
    finally:
        conn.close()
    assert asked, "the verifier never asked for the host roster"
    assert [(rule, action) for rule, action, _ in found] == [("verification_unsubmitted", "submit_verification")]
    assert json.loads(found[0][2])["build_hosts"] == ["host-a"]
