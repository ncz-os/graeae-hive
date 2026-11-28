"""P1 step 3 (operator 2026-11-08 17:15Z): failure-class alerts and the class status table.

``GET /v1/cp/alerts`` must fire when a failure class exceeds a rate or age
threshold (carrying the remedy state), and the status table must list
class -> count -> remedy -> outcome. The classes are the closed-failure
taxonomy of :mod:`hive.cp.failure_classes` -- the rows that used to sink into
``closed`` with nothing retrying them.

Every clock is injected and the notifier is a recorder, like the HCP-07/08
tests: nothing goes on the network.
"""

from __future__ import annotations

import asyncio

import aiosqlite
import pytest

from hive.cp import alerts, runner

NOW = 1_800_000_000.0
DAY = 86400.0
HOUR = 3600.0


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for name in (
        alerts.ALERTS_ENV,
        alerts.RENOTIFY_ENV,
        alerts.RENOTIFY_S_ENV,
        alerts.SILENT_ENV,
        alerts.QUESTION_ENV,
        alerts.LANE_FLOORS_ENV,
        alerts.LANE_WINDOW_ENV,
        alerts.NTFY_ENV,
        alerts.CLASS_RATE_ENV,
        alerts.CLASS_WINDOW_ENV,
        alerts.CLASS_AGE_ENV,
    ):
        monkeypatch.delenv(name, raising=False)


class Recorder:
    def __init__(self):
        self.sent: list[dict] = []

    def __call__(self, message):
        self.sent.append(dict(message))


def _run(coro_fn, path=":memory:"):
    async def go():
        async with aiosqlite.connect(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            return await coro_fn(conn)

    return asyncio.run(go())


def _job(job_id, *, status="cancelled", kind="review:build:zeroclaw", repo="graeae-hive", result=None,
         ended=None, started=None, parent=None):
    """One bus row as the runner's job listing carries it (the shape failure_inventory classifies)."""
    return {
        "id": job_id,
        "kind": kind,
        "status": status,
        "repo": repo,
        "description": "",
        "result": {} if result is None else result,
        "started_at": started if started is not None else NOW - HOUR,
        "ended_at": ended if ended is not None else NOW - 60.0,
        "parent_job_id": parent,
        "lane_b_excluded": repo in {"riskyeats", "etlantis", "calliope"},
    }


def _kinds(feed):
    return [(a["kind"], a["key"]) for a in feed["alerts"] if a["kind"] == "failure_class"]


def test_a_hot_failure_class_alerts_with_the_remedy_state():
    jobs = [_job(f"c{i}", result={}, ended=NOW - 120.0) for i in range(5)]  # cancelled, no reason at all

    async def body(conn):
        out = await alerts.tick(conn, {}, [], now=NOW, notifier=Recorder(), bus_rows=jobs)
        return out, await alerts.feed(conn, now=NOW)

    out, feed = _run(body)
    assert _kinds(feed) == [("failure_class", "no_reason")]
    alert = next(a for a in feed["alerts"] if a["kind"] == "failure_class")
    details = alert["details"]
    assert details["class"] == "no_reason" and details["count"] == 5 and details["recent"] == 5
    assert details["remedy"] == {"needs_human": 5}  # the remedy state the class maps to
    assert details["outcome"] == {"cancelled": 5}
    assert "no_reason" in alert["message"] and "5" in alert["message"]
    assert out["failure_classes"]["no_reason"]["count"] == 5


def test_an_old_failure_class_alerts_by_age_even_when_it_is_one_row():
    jobs = [
        _job(
            "f1",
            status="failed",
            result={"error": "unhandled FileExistsError(17, 'File exists')"},
            ended=NOW - 2 * DAY,
        )
    ]

    async def body(conn):
        await alerts.tick(conn, {}, [], now=NOW, notifier=Recorder(), bus_rows=jobs)
        return await alerts.feed(conn, now=NOW)

    feed = _run(body)
    assert _kinds(feed) == [("failure_class", "file_exists")]
    alert = feed["alerts"][0]
    assert alert["severity"] == "high"
    assert alert["details"]["oldest_age_s"] >= 2 * DAY - 1
    assert alert["details"]["remedy"] == {"retry_once": 1}
    assert alert["details"]["outcome"] == {"failed": 1}


def test_classes_below_the_thresholds_stay_quiet():
    jobs = [_job(f"c{i}", result={}, ended=NOW - 120.0) for i in range(4)]  # 4 < the rate of 5
    jobs.append(_job("young", status="failed", result={"failure_reason": "provider_cooldown"}, ended=NOW - 60.0))

    async def body(conn):
        await alerts.tick(conn, {}, [], now=NOW, notifier=Recorder(), bus_rows=jobs)
        return await alerts.feed(conn, now=NOW)

    feed = _run(body)
    assert _kinds(feed) == []


def test_lane_b_failures_never_alert():
    jobs = [_job(f"b{i}", repo="riskyeats", result={}, ended=NOW - 2 * DAY) for i in range(5)]

    async def body(conn):
        await alerts.tick(conn, {}, [], now=NOW, notifier=Recorder(), bus_rows=jobs)
        return await alerts.feed(conn, now=NOW)

    feed = _run(body)
    assert _kinds(feed) == []
    assert feed.get("classes") in ([], None) or all(c["class"] != "no_reason" for c in feed["classes"])


def test_only_terminal_failure_rows_count():
    jobs = [_job(f"d{i}", status="done", result={}, ended=NOW - 2 * DAY) for i in range(5)]
    jobs += [_job(f"n{i}", status="needs-review", result={}, ended=NOW - 2 * DAY) for i in range(5)]

    async def body(conn):
        await alerts.tick(conn, {}, [], now=NOW, notifier=Recorder(), bus_rows=jobs)
        return await alerts.feed(conn, now=NOW)

    feed = _run(body)
    assert _kinds(feed) == []


def test_the_thresholds_are_env_tunable(monkeypatch):
    monkeypatch.setenv(alerts.CLASS_RATE_ENV, "2")
    monkeypatch.setenv(alerts.CLASS_AGE_ENV, "60")
    jobs = [_job(f"c{i}", result={}, ended=NOW - 120.0) for i in range(2)]
    jobs.append(_job("aged", status="failed", result={"failure_reason": "provider_cooldown"}, ended=NOW - 120.0))

    async def body(conn):
        await alerts.tick(conn, {}, [], now=NOW, notifier=Recorder(), bus_rows=jobs)
        return await alerts.feed(conn, now=NOW)

    feed = _run(body)
    keys = {key for _, key in _kinds(feed)}
    assert keys == {"no_reason", "reviewer_cooldown"}


def test_a_failed_bus_read_holds_the_open_failure_class_alerts():
    jobs = [_job(f"c{i}", result={}, ended=NOW - 2 * DAY) for i in range(5)]

    async def body(conn):
        await alerts.tick(conn, {}, [], now=NOW, notifier=Recorder(), bus_rows=jobs)
        # the next tick's /v1/jobs read failed: the alert must hold, not flap closed
        out = await alerts.tick(conn, {}, [], now=NOW + 60, notifier=Recorder(), bus_rows=None)
        return out, await alerts.feed(conn, now=NOW + 60)

    out, feed = _run(body)
    assert _kinds(feed) == [("failure_class", "no_reason")]
    assert out.get("failure_class_held") == 1


def test_the_status_table_lists_class_count_remedy_outcome():
    jobs = [_job(f"c{i}", result={}, ended=NOW - 120.0) for i in range(3)]
    jobs.append(
        _job("r1", result={"failure_reason": "provider_cooldown"}, ended=NOW - 30.0)
    )

    async def body(conn):
        await alerts.tick(conn, {}, [], now=NOW, notifier=Recorder(), bus_rows=jobs)
        return await alerts.feed(conn, now=NOW)

    feed = _run(body)
    classes = {c["class"]: c for c in feed["classes"]}
    assert classes["no_reason"]["count"] == 3
    assert classes["no_reason"]["remedy"] == {"needs_human": 3}
    assert classes["no_reason"]["outcome"] == {"cancelled": 3}
    assert classes["reviewer_cooldown"]["remedy"] == {"resubmit_review": 1}
    for entry in feed["classes"]:
        assert {"class", "count", "remedy", "outcome"} <= set(entry)


def test_the_status_table_drains_with_the_class():
    jobs = [_job(f"c{i}", result={}, ended=NOW - 120.0) for i in range(5)]

    async def body(conn):
        await alerts.tick(conn, {}, [], now=NOW, notifier=Recorder(), bus_rows=jobs)
        await alerts.tick(conn, {}, [], now=NOW + 60, notifier=Recorder(), bus_rows=[])
        return await alerts.feed(conn, now=NOW + 60)

    feed = _run(body)
    assert feed["classes"] == []
    assert _kinds(feed) == []


def test_a_row_with_no_timestamps_reads_as_just_arrived_and_never_fires_the_age_alert():
    """Review finding (2026-11-09): ``_when`` is a 0.0 sentinel, so the age must
    be 0 -- a row without timestamps must never read as age ``now`` (which fired
    every age threshold instantly)."""
    bare = _job("bare", result={})
    for key in ("ended_at", "started_at", "created_at"):
        bare.pop(key, None)

    async def body(conn):
        out = await alerts.tick(conn, {}, [], now=NOW, notifier=Recorder(), bus_rows=[bare])
        return out, await alerts.feed(conn, now=NOW)

    out, feed = _run(body)
    assert out["failure_classes"]["no_reason"]["oldest_age_s"] == 0.0
    assert _kinds(feed) == []  # 1 row is below the rate and age 0 is below the age threshold
