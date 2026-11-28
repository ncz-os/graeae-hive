"""The decision log + replay harness (LOOP-ARCHITECTURE-20261110 step 2).

Every decision a tick makes is logged with its inputs and the candidate row it
answered, kept 48 h. A deterministic replay of the same candidate set is the
equivalence test for every later refactor (the sweep kit of step 3, the engines
after it): this pins TODAY's per-row effects of the dead-letter sweep and
proves the replay reproduces them exactly, so a refactored sweep can be held
to the same effects row by row.
"""

from __future__ import annotations

import asyncio

from hive.cp import decision_log, dlq_sweep, runner

NOW = 1_794_000_000.0


def _dl(jid, kind="build:x", **result):
    return {
        "id": jid,
        "kind": kind,
        "status": "dead-letter",
        "project": None,
        "result": {"dead_letter": True, **result},
    }


def _queue():
    # the dlq sweep loop's own fixtures: a transient failure with attempts
    # left, an unschedulable decline, and an unclassified oddity
    j1 = _dl("j1", error="connection refused by daemon.sock")
    j1.update(max_retries=2, retry_count=0)
    return [j1, _dl("j2", last_decline_reason="no_repo_mapping"), _dl("j3", error="something odd")]


class _FakeConn:
    """The dlq decide's already-decided probe: nothing has been decided yet."""

    async def execute(self, sql, params=()):
        class _Cursor:
            def fetchall(self):
                return []

        return _Cursor()


async def _decide(rows):
    entries, _reason = await dlq_sweep.decide(_FakeConn(), list(rows), now=NOW)
    return entries


def test_every_decision_is_logged_with_its_inputs_and_candidate_row(tmp_path):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            rows = _queue()
            entries = await _decide(rows)
            tick_id = await decision_log.record_tick(conn, "dlq_sweep", rows, entries, now=NOW)
            return await decision_log.load_tick(conn, tick_id)

    tick = asyncio.run(scenario())
    assert tick["loop"] == "dlq_sweep"
    assert [e.get("job_id") for e in tick["entries"]] == ["j1", "j2", "j3", None]
    # the inputs travel with the record
    assert tick["entries"][0]["inputs"]["evidence"]["original_job_id"] == "j1"
    # the candidate rows the decide answered are snapshotted beside it
    assert {r["id"] for r in tick["rows"]} == {"j1", "j2", "j3"}


def test_the_log_keeps_48_hours_and_purges_the_rest(tmp_path):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            rows = _queue()
            entries = await _decide(rows)
            await decision_log.record_tick(conn, "dlq_sweep", rows, entries, now=NOW - 50 * 3600.0, tick_id="old")
            await decision_log.record_tick(conn, "dlq_sweep", rows, entries, now=NOW, tick_id="fresh")
            dropped = await decision_log.purge(conn, NOW)
            return dropped, await decision_log.load_tick(conn, "old"), await decision_log.load_tick(conn, "fresh")

    dropped, gone, kept = asyncio.run(scenario())
    assert dropped == 4  # the expired tick's four entries
    assert gone["entries"] == []
    assert len(kept["entries"]) == 4


def test_the_dead_letter_sweep_effects_are_pinned_per_row():
    """The characterisation: what the sweep answers for each row TODAY."""
    assert decision_log.effects(asyncio.run(_decide(_queue()))) == [
        ("j1", "dead_letter_remediation", "resubmit_dead_letter"),
        ("j2", "dead_letter_remediation", "remove_dead_letter"),
        ("j3", "dead_letter_remediation", "dlq_needs_review"),
    ]


def test_a_replay_of_the_same_candidate_set_reproduces_the_effects(tmp_path):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            rows = _queue()
            entries = await _decide(rows)
            tick_id = await decision_log.record_tick(conn, "dlq_sweep", rows, entries, now=NOW)
            tick = await decision_log.load_tick(conn, tick_id)
            replayed = await decision_log.replay(lambda rs, now: dlq_sweep.decide(_FakeConn(), rs, now=now), tick)
            return decision_log.same_effects(tick["entries"], replayed)

    ok, detail = asyncio.run(scenario())
    assert ok, detail


def test_a_changed_effect_fails_the_equivalence():
    logged = asyncio.run(_decide(_queue()))
    changed = [dict(e) for e in logged]
    changed[0]["action"] = "remove_dead_letter"  # j1's resubmit silently changed
    ok, detail = decision_log.same_effects(logged, changed)
    assert not ok
    assert "j1" in detail


def test_a_broken_log_write_is_fail_safe():
    class _Broken:
        async def execute(self, *args, **kwargs):
            raise RuntimeError("log store down")

    entries = asyncio.run(_decide(_queue()))
    logged = asyncio.run(decision_log.record_tick(_Broken(), "dlq_sweep", _queue(), entries, now=NOW))
    assert logged is None  # the tick continues without the log


def test_the_tick_hook_logs_the_effects_it_records(tmp_path):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            rows = _queue()
            entries = await _decide(rows)
            await runner._log_tick(conn, "dlq_sweep", rows, entries, NOW)
            cursor = await conn.execute("SELECT COUNT(*) FROM decision_log")
            row = await cursor.fetchone()
            return row[0]

    assert asyncio.run(scenario()) == 4


def test_the_tick_logs_the_effects_it_decided(tmp_path):
    """The call site: every loop's decided effects land in the log each tick."""
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).parent))
    from test_runner import FakeBus, _query, _set_mode, bus_rows  # noqa: E402
    from test_runner import db as _runner_db  # noqa: E402

    db = _runner_db.__wrapped__(tmp_path)
    _set_mode(str(db), "disposition", "dry_run")
    with FakeBus(bus_rows()) as bus:
        runner.tick(connection=runner.sqlite_connection(str(db)), bus_url=bus.url, now=NOW)
    logged = _query(str(db), "SELECT loop, job_id FROM decision_log")
    assert logged, "the tick logged nothing"
    assert any(job_id for _loop, job_id in logged), logged
