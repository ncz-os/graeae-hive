"""Bounded recovery of transient asks, undated holders and checking rows."""

import asyncio

import aiosqlite
import pytest

from hive.cp import branch_items, live_executor, remedy_tick, review_timers
from hive.persistence.oracle import OracleHiveRepository
from hive.persistence.sqlite import SqliteHiveRepository

NOW = 1_800_000_000.0


@pytest.mark.parametrize("backend", [SqliteHiveRepository, OracleHiveRepository])
def test_transient_budget_survives_restart_and_is_per_job_rule(tmp_path, backend):
    async def run():
        path = tmp_path / "cp.db"
        ask = {
            "job_id": "j",
            "rule": "unknown:detail",
            "action": "ask_human",
            "tier": "needs_approval",
            "outcome": {"human": "operator", "question": "Resolve outage?"},
        }
        rows = [{"job_id": "j", "failure_reason": "review_busy", "entered_at": NOW}]
        env = {"HIVE_CP_TRANSIENT_RETRY_MAX": "2", "HIVE_CP_REMEDY_BACKOFF_S": "1"}
        for tick in range(4):
            async with aiosqlite.connect(path) as conn:
                repo = backend.__new__(backend)
                out, _ = await remedy_tick.defer_transient_asks_durable(
                    conn, [ask], rows, now=NOW + tick * 20000, environ=env, repository=repo
                )
                await conn.commit()
                assert out[0]["action"] == ("wait" if tick < 2 else "ask_human")
                if tick >= 2:
                    assert out[0]["outcome"]["human"] == "operator"
                    assert out[0]["outcome"]["transient_retry_exhausted"] is True
                other = {**ask, "rule": "another_rule"}
                result, _ = await remedy_tick.defer_transient_asks_durable(
                    conn, [other], rows, now=NOW, environ=env, repository=repo
                )
                assert result[0]["action"] == "wait"
                await conn.commit()

    asyncio.run(run())


@pytest.mark.parametrize("state", ["review_changes_requested", "queued"])
@pytest.mark.parametrize("backend", [SqliteHiveRepository, OracleHiveRepository])
def test_first_seen_holder_expires_after_restart_but_progressing_child_holds(tmp_path, backend, state):
    async def run():
        rows = [dict(job_id="old", state="merge_ready", entered_at=NOW - 1000), dict(job_id="legacy", state=state)]
        rows = [dict(r, kind="build:python", repo="hive", head_branch="hv/work") for r in rows]
        async with aiosqlite.connect(tmp_path / "cp.db") as conn:
            await branch_items.observe_first_seen(conn, rows, now=NOW, repository=backend.__new__(backend))
            await conn.commit()
        assert branch_items.holders(rows, now=NOW)["old"].job_id == "legacy"
        rows[1].pop("first_seen_at")
        async with aiosqlite.connect(tmp_path / "cp.db") as conn:
            await branch_items.observe_first_seen(conn, rows, now=NOW + 100000, repository=backend.__new__(backend))
        assert "old" not in branch_items.holders(rows, now=NOW + 100000)
        child = dict(job_id="child", parent_job_id="legacy", state="authoring")
        assert branch_items.holders(rows + [child], now=NOW + 100000)["old"].job_id == "legacy"

    asyncio.run(run())


def test_review_caps_default_to_owned_handoff():
    cfg = review_timers.config({})
    assert cfg.head_attempts == 12
    assert review_timers.refused_stalled(NOW - 86401, NOW, cfg)


def test_checking_exact_head_can_execute_without_open_child(monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", "requeue_elsewhere")
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_DISPOSITION", raising=False)
    row = dict(job_id="j", state="checking", repo="hive", head_sha="a" * 40, verification_open=False)
    entry = dict(
        job_id="j",
        rule="checking: re-verify the delivered head",
        action="submit_verification",
        tier="automatic",
        inputs=dict(state="checking", repo="hive", head_sha="a" * 40),
    )
    args = dict(loop="disposition", calls=set(), executed=set(), budget=10, used=0)
    assert live_executor.blocking_reason(entry, row=row, **args) == ""
    assert live_executor.blocking_reason(entry, row={**row, "verification_open": True}, **args)
    assert live_executor.blocking_reason(entry, row={**row, "state": "merge_ready"}, **args)
    assert live_executor.blocking_reason(entry, row={**row, "head_sha": "b" * 40}, **args)


def test_disposition_reverification_reaches_fake_port_and_keeps_sibling_guard(tmp_path, monkeypatch):
    from hive.cp import live_registry, runner

    monkeypatch.setenv("HIVE_VERIFY_ONCE", "0")
    monkeypatch.setenv("HIVE_CP_VERIFY_POLICY", "off")
    row = dict(
        job_id="checking-job",
        state="checking",
        triage_class="unknown",
        repo="graeae-hive",
        kind="build:python",
        head_sha="a" * 40,
        target_branch="main",
        entered_at=NOW - 10000,
        verification_open=False,
    )

    class Bus:
        hosts_ok = True
        bus_job_rows = []

        def host_rows(self, **kwargs):
            return [{"host": "builder"}]

    class Port:
        actor_urn = "urn:test:cp"

        def __init__(self):
            self.calls = []

        def submit_job(self, spec):
            self.calls.append(spec)
            return {"id": "verification"}

    async def run():
        async with runner.sqlite_connection(str(tmp_path / "checking.db")) as conn:
            await runner.ensure_schema(conn)
            entries, _ = await runner.decide_disposition(conn, [row], now=NOW, bus=Bus())
            entry = next(e for e in entries if e["job_id"] == row["job_id"])
            assert entry["action"] == "submit_verification"
            assert entry["inputs"]["build_hosts"] == ["builder"]
            assert entry["inputs"]["head_sha"] == row["head_sha"]
            port = Port()
            handler = live_registry.handler_for("disposition", "submit_verification")
            await handler(port, entry, row)
            assert len(port.calls) == 1
            assert port.calls[0]["parent_job_id"] == row["job_id"]
            sibling = {**row, "job_id": "sibling", "state": "awaiting_review", "verification_open": True}
            entries, _ = await runner.decide_disposition(conn, [row, sibling], now=NOW, bus=Bus())
            assert not any(e["job_id"] == row["job_id"] and e["action"] == "submit_verification" for e in entries)

    asyncio.run(run())


def test_retry_clock_does_not_spend_budget_on_every_tick(tmp_path):
    async def run():
        repo = SqliteHiveRepository.__new__(SqliteHiveRepository)
        ask = dict(job_id="j", rule="unknown", action="ask_human", tier="needs_approval")
        row = dict(job_id="j", failure_reason="review_busy")
        async with aiosqlite.connect(tmp_path / "budget.db") as conn:
            for now in [NOW, NOW + 1, NOW + 2, NOW + 299]:
                out, _ = await remedy_tick.defer_transient_asks_durable(conn, [ask], [row], now=now, repository=repo)
                assert out[0]["outcome"]["retry_attempts"] == 1
                assert out[0]["outcome"]["retry_at"] == NOW + 300
            # A stale writer cannot spend a second retry, even at the deadline.
            state = await repo.cp_blocker_retry(
                conn, "j", "transient:unknown", now=NOW + 300, retry_at=NOW + 600, expected_attempts=0
            )
            assert state[1] == 1

    asyncio.run(run())
