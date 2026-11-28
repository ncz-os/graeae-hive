"""INBOX 36: the loop report must show the hosts the decider ACTUALLY read.

Live evidence (PYTHIA, 20:59–21:09Z): `placer` logged
`hosts {"ok": false, "skipped": true}` on every tick while the pool manager — the
next loop on the same BusReads — logged `hosts {"ok": true}`. The placer reads
its hosts first thing; the entry captured `_hosts_report(bus)` BEFORE the
decider ran, so the report described the pre-read state and made a working
placer look inert (no offers).

Also from the same journal (INBOX 31's note): `live_refusals {}` with
`live_refused: 1` — a refusal whose reason is not "stateful" is counted but not
itemised, so the log cannot say why the placer offered nothing.
"""

from __future__ import annotations

import asyncio

from hive.cp import live_executor, runner

NOW = 1_800_000_000.0
HOST = "hydra"


def _tick_decider_order():
    """KNOWN_LOOPS order: the placer runs before the pool manager."""
    loops = list(runner.KNOWN_LOOPS)
    return loops.index("placer"), loops.index("pool_manager")


def test_the_placer_runs_before_the_pool_manager():
    placer, pool = _tick_decider_order()
    assert placer < pool, "the evidence only makes sense if the placer reads first"


def test_the_hosts_report_is_captured_after_the_decider():
    """Source pin: the entry's hosts/jobs are read AFTER the decider returns."""
    import inspect

    source = inspect.getsource(runner.tick_async)
    decider_call = source.index("await decider(conn, rows, now=stamp")
    hosts_capture = source.index('entry["hosts"] = _hosts_report(bus)')
    assert hosts_capture > decider_call, "the report must describe what the decider saw"


class _Bus:
    hosts_ok = True

    def host_rows(self, *, now=0.0):
        return [{"host": HOST, "load": {"load_1min": 1.0}}]


def test_a_non_stateful_refusal_is_itemised(monkeypatch):
    """`live_refused` and `live_refusals` must tell the same story."""

    class Client:
        def merge(self, *a, **k):
            return {"ok": True}

    async def work(conn):
        return await live_executor.execute(
            conn,
            [
                {
                    "job_id": "j1",
                    "rule": "placed:hydra",
                    "action": "offer",
                    "tier": "automatic",
                    "inputs": {"host": HOST},
                    "outcome": {},
                }
            ],
            loop="placer",
            client=Client(),
            rows={"j1": {}},
            budget=10,
            used=0,
            window_start=NOW - 60,
            now=NOW,
            cooldown_s=1800.0,
            record_decisions=runner.record_decisions,
            fail_cooldown_s_value=600.0,
        )

    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_PLACER", raising=False)
    out = asyncio.run(work_in_new_db(work))
    total = sum(out["live_refusals"].values())
    assert out["live_refused"] == 1
    assert total == 1, "every refusal is itemised, stateful or not"


def work_in_new_db(work):
    import tempfile

    async def run():
        with tempfile.TemporaryDirectory() as tmp:
            async with runner.sqlite_connection(f"{tmp}/cp.db") as conn:
                await runner.ensure_schema(conn)
                await conn.commit()
                return await work(conn)

    return run()
