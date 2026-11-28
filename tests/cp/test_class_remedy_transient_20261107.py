"""HCP-04: transient failure classes are retried with backoff and never reach a question or a person.

A reviewer that could not answer (``reviewer_unavailable``, ``review_busy``,
...) or a rate-limited provider clears on its own. Before this, the class
ladder for ``reviewer_unavailable`` ended in ``ask_one_question`` and then an
``escalate`` row, and the disposition engine asked the operator after the
state timeout. Every clock here is injected.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3

import pytest

from hive.cp import class_remedy as cr
from hive.cp import remedy_tick
from hive.cp.lifecycle import DDL

NOW = 1_800_000_000.0
HOUR = 3600.0
AGE = (cr.STATE_TIMEOUT_MIN["awaiting_review"] + 10) * 60.0


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for name in (cr.TRANSIENT_ENV, cr.BACKOFF_ENV, cr.MODE_ENV):
        monkeypatch.delenv(name, raising=False)


def _conn(triage="reviewer_unavailable", n=3, state="awaiting_review", repo="graeae-hive"):
    conn = sqlite3.connect(":memory:")
    conn.executescript(DDL)
    conn.execute("CREATE TABLE jobs (id TEXT PRIMARY KEY, repo TEXT)")
    for i in range(n):
        job = f"j{i}"
        conn.execute("INSERT INTO jobs VALUES (?, ?)", (job, repo))
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, triage_class, entered_at, updated_at) VALUES (?, ?, ?, ?, ?)",
            (job, state, triage, NOW - AGE, NOW),
        )
    conn.commit()
    return conn


def _remedies(conn):
    return conn.execute("SELECT remedy, outcome, attempt, applied_at FROM class_remedy ORDER BY applied_at").fetchall()


def test_a_transient_class_retries_with_backoff_then_hands_off_at_default_budget():
    conn = _conn()
    clock = NOW
    first = cr.sweep(conn, now=clock, mode="dry_run")
    assert [a["remedy"] for a in first["applied"]] == [cr.TRANSIENT_REMEDY]
    assert first["applied"][0]["transient"] is True and first["escalated"] == []
    # inside the first backoff (5 min) nothing new is applied: the retry is in flight
    assert cr.sweep(conn, now=clock + 120, mode="dry_run")["applied"] == []
    # A persistent outage exhausts twelve retries and hands off exactly once.
    escalated = []
    for _ in range(48 * 12):
        clock += 300
        report = cr.sweep(conn, now=clock, mode="dry_run")
        escalated.extend(report["escalated"])
        assert all(a["remedy"] == cr.TRANSIENT_REMEDY for a in report["applied"])
    assert len(escalated) == 1
    assert escalated[0]["question"]
    rows = [r for r in _remedies(conn) if r[0] == cr.TRANSIENT_REMEDY]
    assert len(rows) == 12
    gaps = [b[3] - a[3] for a, b in zip(rows, rows[1:], strict=False)]
    # each retry waits at least the delay its attempt earned: 5 min, 15 min, 1 h, then every 4 h
    assert gaps[:3] == [300.0, 900.0, 3600.0]
    assert all(gap >= 4 * HOUR for gap in gaps[3:]) and len(gaps) > 3
    assert (
        conn.execute("SELECT COUNT(*) FROM decisions WHERE action IN ('ask_one_question', 'escalate')").fetchone()[0]
        == 1
    )


@pytest.mark.parametrize("kind", sorted(cr.TRANSIENT_CLASSES))
def test_every_transient_kind_takes_the_retry_path(kind):
    conn = _conn(triage=kind)
    report = cr.sweep(conn, now=NOW, mode="dry_run")
    assert [a["remedy"] for a in report["applied"]] == [cr.TRANSIENT_REMEDY]


def test_the_kill_switch_puts_the_old_ladder_back(monkeypatch):
    monkeypatch.setenv(cr.TRANSIENT_ENV, "off")
    conn = _conn()
    report = cr.sweep(conn, now=NOW, mode="dry_run")
    assert [a["remedy"] for a in report["applied"]] == ["switch_route_family"]


def test_a_non_transient_class_still_climbs_its_ladder_to_a_question():
    conn = _conn(triage="fix_exhausted")
    first = cr.sweep(conn, now=NOW, mode="dry_run")
    assert [a["remedy"] for a in first["applied"]] == ["switch_route_family"]
    second = cr.sweep(conn, now=NOW + AGE + 60, mode="dry_run")
    assert [a["remedy"] for a in second["applied"]] == ["ask_one_question"]


def test_backoff_schedule_reads_the_env_and_keeps_the_default_on_garbage(monkeypatch):
    assert cr.backoff_schedule() == cr.DEFAULT_BACKOFF_S
    monkeypatch.setenv(cr.BACKOFF_ENV, "60,120")
    assert cr.backoff_schedule() == (60.0, 120.0)
    assert cr.backoff_delay(1, (60.0, 120.0)) == 60.0 and cr.backoff_delay(9, (60.0, 120.0)) == 120.0
    monkeypatch.setenv(cr.BACKOFF_ENV, "soon")
    assert cr.backoff_schedule() == cr.DEFAULT_BACKOFF_S
    monkeypatch.setenv(cr.BACKOFF_ENV, "0,-5")
    assert cr.backoff_schedule() == cr.DEFAULT_BACKOFF_S


def test_failure_class_reads_the_row_facts_only_when_the_triage_is_uninformative():
    assert cr.failure_class({"triage_class": "unknown", "final_verdict": "review_busy"}) == "review_busy"
    assert cr.failure_class({"triage_class": None, "failure_reason": "rate_limited"}) == "rate_limited"
    assert cr.failure_class({"triage_class": "stale_base", "final_verdict": "review_busy"}) == "stale_base"
    assert cr.failure_class({"triage_class": "", "final_verdict": "approve"}) == "unknown"


def test_the_async_sweep_matches_the_sync_one_on_the_runner_rows():
    import aiosqlite

    async def go():
        async with aiosqlite.connect(":memory:") as conn:
            await conn.executescript(DDL)
            rows = [
                {
                    "job_id": f"a{i}",
                    "state": "awaiting_review",
                    "triage_class": "unknown",
                    "entered_at": NOW - AGE,
                    "repo": "graeae-hive",
                    "final_verdict": "review_busy",
                }
                for i in range(3)
            ]
            report = await cr.sweep_async(conn, rows, now=NOW, mode="live")
            await conn.commit()
            cursor = await conn.execute("SELECT triage_class, remedy FROM class_remedy")
            stored = await cursor.fetchall()
            return report, stored

    report, stored = asyncio.run(go())
    assert stored == [("review_busy", cr.TRANSIENT_REMEDY)]
    assert [a["row_action"] for a in report["applied"]] == ["retry_after_backoff"]
    assert {r["job_id"] for r in report["applied"][0]["row_actions"]} == {"a0", "a1", "a2"}


def test_off_mode_async_writes_nothing():
    import aiosqlite

    async def go():
        async with aiosqlite.connect(":memory:") as conn:
            report = await cr.sweep_async(conn, [], now=NOW, mode="off")
            cursor = await conn.execute("SELECT name FROM sqlite_master WHERE name = 'class_remedy'")
            return report, await cursor.fetchall()

    report, tables = asyncio.run(go())
    assert report["mode"] == "off" and tables == []


# ---- the runner side: transient asks become waits, live remedies become disposition entries ----------------


def test_a_transient_ask_becomes_a_wait_with_the_next_retry_time():
    rows = [{"job_id": "r1", "triage_class": "reviewer_unavailable", "entered_at": NOW - 1000}]
    decisions = [
        {
            "job_id": "r1",
            "rule": "reviewer_unavailable",
            "action": "ask_human",
            "tier": "needs_approval",
            "outcome": {"human": "operator", "question": "enable a route?"},
        },
        {"job_id": "r2", "rule": "fix_exhausted", "action": "ask_human", "outcome": {"human": "operator"}},
    ]
    out, deferred = remedy_tick.defer_transient_asks(decisions, rows, now=NOW)
    assert deferred == 1
    assert out[0]["action"] == "wait" and out[0]["tier"] == "automatic"
    assert out[0]["rule"] == "transient_retry:reviewer_unavailable"
    assert "human" not in out[0]["outcome"] and "question" not in out[0]["outcome"]
    # entered 1000 s ago: 300 + 900 = 1200 s is the next point on the schedule
    assert out[0]["outcome"]["retry_at"] == NOW - 1000 + 1200
    assert out[1] == decisions[1]


def test_transient_asks_are_left_alone_when_the_switch_is_off(monkeypatch):
    monkeypatch.setenv(cr.TRANSIENT_ENV, "0")
    rows = [{"job_id": "r1", "triage_class": "review_busy"}]
    decisions = [{"job_id": "r1", "rule": "x", "action": "ask_human", "outcome": {}}]
    assert remedy_tick.defer_transient_asks(decisions, rows, now=NOW) == (decisions, 0)


def test_live_row_entries_requeue_only_finished_rows_and_never_lane_b():
    report = {
        "applied": [
            {
                "id": "cr1",
                "class": "authoring/empty_delivery/graeae-hive",
                "remedy": "reoffer_elsewhere",
                "tier": "automatic",
                "attempt": 2,
                "reason": "re-offer",
                "row_actions": [
                    {"job_id": "done1", "action": "rerun_on_other_host"},
                    {"job_id": "run1", "action": "rerun_on_other_host"},
                    {"job_id": "lb1", "action": "rerun_on_other_host"},
                    {"job_id": "nr1", "action": "switch_route_family"},
                ],
            }
        ]
    }
    rows = [
        {"job_id": "done1", "status": "needs-review", "repo": "graeae-hive"},
        {"job_id": "run1", "status": "running", "repo": "graeae-hive"},
        {"job_id": "lb1", "status": "failed", "repo": "riskyeats"},
        {"job_id": "nr1", "status": "failed", "repo": "graeae-hive"},
    ]
    entries = remedy_tick.live_row_entries(report, rows)
    assert [(e["job_id"], e["action"]) for e in entries] == [("done1", "requeue_elsewhere")]
    assert entries[0]["rule"] == "class_remedy:reoffer_elsewhere" and entries[0]["tier"] == "automatic"
    assert json.dumps(entries[0])  # serialisable: it becomes a decision row


def test_the_runner_step_sweeps_this_ticks_rows_and_hands_live_entries_to_disposition(monkeypatch):
    import aiosqlite

    from hive.cp import runner

    monkeypatch.setenv(cr.MODE_ENV, "live")
    rows = [
        {
            "job_id": f"e{i}",
            "state": "authoring",
            "triage_class": "actionable",
            "entered_at": NOW - 4 * HOUR,
            "repo": "graeae-hive",
            "status": "failed",
        }
        for i in range(3)
    ]

    async def go():
        async with aiosqlite.connect(":memory:") as conn:
            await runner.ensure_schema(conn)
            report: dict = {}
            entries = await runner.class_remedy_step(conn, rows, now=NOW, report=report)
            merged = runner.transient_and_remedies("disposition", [], rows, entries, now=NOW, entry={})
            other = runner.transient_and_remedies("reviewer", [], rows, entries, now=NOW, entry={})
            return report, entries, merged, other

    report, entries, merged, other = asyncio.run(go())
    assert report["class_remedy"]["mode"] == "live" and report["class_remedy"]["applied"] == 1
    assert {e["job_id"] for e in entries} == {"e0", "e1", "e2"}
    assert {e["action"] for e in entries} == {"requeue_elsewhere"}
    assert merged == entries and other == []


def test_a_failing_sweep_never_stops_the_tick(monkeypatch):
    import aiosqlite

    from hive.cp import runner

    async def boom(*args, **kwargs):
        raise RuntimeError("store gone")

    monkeypatch.setattr(remedy_tick, "run", boom)

    async def go():
        async with aiosqlite.connect(":memory:") as conn:
            await runner.ensure_schema(conn)
            report: dict = {}
            return report, await runner.class_remedy_step(conn, [], now=NOW, report=report)

    report, entries = asyncio.run(go())
    assert entries == [] and "store gone" in report["class_remedy"]["error"]
