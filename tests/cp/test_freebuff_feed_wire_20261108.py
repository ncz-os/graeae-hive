"""The reviewer loop keeps the freebuff queue full while reviews wait (operator 2026-11-08 18:10Z).

Freebuff is pull-based: it only works what is queued for it, so an empty queue leaves its workers idle
even while ``awaiting_review`` has rows.  The plan (:mod:`hive.cp.freebuff_feed`) and its per-parent
submit handler existed; the LOOP never called them.  This wires the feeder rule into ``decide_reviewer``:
each tick, when freebuff's authoring work is exhausted and its queue is below its online workers, top it
up with ``review:freebuff`` jobs from the oldest eligible ``awaiting_review`` rows -- no fixed N, lane B
and freebuff's own rows never, and a parent with a live review child never.  The measured counts reach
the tick entry (``loops.reviewer.freebuff``) and the SLO alert
``freebuff_idle_with_review_backlog`` fires while freebuff idles with a review backlog.
"""

from __future__ import annotations

import asyncio
from unittest import mock

from hive.cp import alerts as cp_alerts
from hive.cp import freebuff_feed, runner
from hive.cp import routes as cp_routes

NOW = 1_794_071_247.0
REPO = "graeae-hive"
ROSTER = [
    {"id": "r-qwen", "model_id": "qwen38", "family": "alibaba", "location": "local", "concurrency": 4},
    {"id": "r-muse", "model_id": "muse-spark-1.3", "family": "meta", "location": "hosted", "concurrency": 4},
]


class _Bus:
    jobs_ok = True

    def __init__(self, rows):
        self.rows = rows
        self.base_url = "http://bus.invalid"


def _row(job_id, *, state="awaiting_review", entered=NOW - 600, **kw):
    row = {
        "job_id": job_id,
        "state": state,
        "entered_at": entered,
        "updated_at": entered,
        "repo": REPO,
        "kind": "build:zeroclaw",
        "head_branch": f"hv/{job_id}",
        "base_branch": "deploy/integrate-20261017",
        "head_sha": f"head-{job_id}",
        "claimed_model": "deepseek-flash",
    }
    row.update(kw)
    return row


def _review_child(parent, *, status="claimed", kind="review:deepseek"):
    return {
        "id": f"{parent}-child",
        "kind": kind,
        "status": status,
        "parent_job_id": parent,
        "repo": REPO,
        "head_branch": f"hv/{parent}",
        "base_branch": "deploy/integrate-20261017",
    }


def _open_job(job_id, *, kind="review:freebuff", status="queued", eligible=("freebuff",), parent=None):
    job = {
        "id": job_id,
        "kind": kind,
        "status": status,
        "repo": REPO,
        "head_branch": f"hv/{job_id}",
        "base_branch": "deploy/integrate-20261017",
        "eligible_kinds": list(eligible) if eligible is not None else None,
    }
    if parent:
        job["parent_job_id"] = parent
    return job


def _agents(*kinds):
    return {"count": len(kinds), "agents": [{"kind": k} for k in kinds]}


def _decide(tmp_path, rows, jobs, *, agents=None, roster=ROSTER, entry=None):
    from hive.cp.store import cp_connection

    store_env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}

    async def go():
        async with cp_connection(store_env) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            with (
                mock.patch.object(
                    cp_routes,
                    "routes_from_roster",
                    lambda *a, **k: [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in roster],
                ),
                mock.patch.object(runner, "_roster_hosts", lambda: {"r-qwen": "tydeus", "r-muse": ""}),
                mock.patch.object(runner, "FREEBUFF_AGENTS_FETCHER", lambda _base: agents or _agents()),
            ):
                return await runner.decide_reviewer(conn, rows, now=NOW, bus=_Bus(jobs), entry=entry)

    return asyncio.run(go())


def _feeds(decisions):
    return [d for d in decisions if d.get("action") == "feed_freebuff"]


def test_idle_freebuff_gets_review_jobs_oldest_first(tmp_path):
    rows = [
        _row("P3", entered=NOW - 300),
        _row("P1", entered=NOW - 3000),
        _row("P2", entered=NOW - 2000),
    ]
    decisions, reason = _decide(tmp_path, rows, [], agents=_agents("freebuff", "freebuff"))
    feeds = _feeds(decisions)
    assert reason is None
    assert [d["job_id"] for d in feeds] == ["P1", "P2"], "fill the oldest awaiting rows first, up to open slots"
    for d in feeds:
        assert d["rule"] == "freebuff_queue_low"
        assert d["inputs"]["kind"] == freebuff_feed.FEED_KIND
        assert d["inputs"]["parent_job_id"] in {"P1", "P2"}
        assert d["inputs"]["idempotency_key"].startswith("cp-freebuff-feed:")


def test_authoring_first_pauses_new_reviews(tmp_path):
    rows = [_row("P1")]
    jobs = [_open_job("A1", kind="build:zeroclaw", eligible=("freebuff",))]
    decisions, reason = _decide(tmp_path, rows, jobs, agents=_agents("freebuff", "freebuff"))
    assert _feeds(decisions) == []
    assert reason is None or "roster" in str(reason)


def test_feed_parent_is_not_also_routed_in_same_tick(tmp_path):
    rows = [_row("P1"), _row("P2", entered=NOW - 300)]
    decisions, _ = _decide(tmp_path, rows, [], agents=_agents("freebuff"))
    assert [d["job_id"] for d in _feeds(decisions)] == ["P1"]
    assert not any(d["action"] == "submit_review" and d["job_id"] == "P1" for d in decisions)
    assert any(d["action"] == "submit_review" and d["job_id"] == "P2" for d in decisions)


def test_a_full_queue_never_grows(tmp_path):
    rows = [_row("P1")]
    jobs = [_open_job("F1"), _open_job("F2")]
    decisions, _ = _decide(tmp_path, rows, jobs, agents=_agents("freebuff", "freebuff"))
    assert _feeds(decisions) == []


def test_no_freebuff_worker_never_queues_work(tmp_path):
    rows = [_row("P1")]
    decisions, _ = _decide(tmp_path, rows, [], agents=_agents())
    assert _feeds(decisions) == []


def test_a_parent_with_a_live_review_child_is_not_fed(tmp_path):
    rows = [_row("P1")]
    jobs = [_review_child("P1", status="claimed")]
    decisions, _ = _decide(tmp_path, rows, jobs, agents=_agents("freebuff", "freebuff"))
    assert _feeds(decisions) == []


def test_lane_b_and_freebuffs_own_rows_are_not_fed(tmp_path):
    lane_b = [_row("PB", repo="riskyeats")]
    own = [_row("PF", claimed_model="freebuff-cli")]
    both = lane_b + own
    # Together: neither row survives the planner's exclusion rules.
    decisions, _ = _decide(tmp_path, both, [], agents=_agents("freebuff", "freebuff"))
    assert _feeds(decisions) == []
    # Alone: each rule excludes its own row, not just the pair.
    for rows in (lane_b, own):
        decisions, _ = _decide(tmp_path, rows, [], agents=_agents("freebuff", "freebuff"))
        assert _feeds(decisions) == [], f"excluded row was fed: {[r['job_id'] for r in rows]}"


def test_the_lane_b_excluded_flag_stops_the_feed(tmp_path):
    rows = [_row("PE", lane_b_excluded=True)]
    decisions, _ = _decide(tmp_path, rows, [], agents=_agents("freebuff", "freebuff"))
    assert _feeds(decisions) == []


def test_the_counts_reach_the_tick_entry(tmp_path):
    entry: dict = {}
    rows = [_row("P1"), _row("P2")]
    _decide(tmp_path, rows, [], agents=_agents("freebuff"), entry=entry)
    facts = entry.get("freebuff") or {}
    assert facts.get("freebuff_queue_depth") == 0
    assert facts.get("freebuff_open_slots") == 1
    assert facts.get("awaiting_review_before") == 2
    assert facts.get("freebuff_reviews_fed") == 1
    assert facts.get("awaiting_review_after") == 1
    assert facts.get("freebuff_idle_with_review_backlog") is True
    # The tick report nests the loop counts under loops.reviewer.freebuff,
    # exactly where the SLO reader (cp_alerts.freebuff_idle_with_review_backlog) looks.
    report = {"loops": {"reviewer": {"freebuff": entry["freebuff"]}}}
    (alert,) = cp_alerts.freebuff_idle_with_review_backlog(report)
    assert alert["kind"] == "freebuff_idle_with_review_backlog"
    assert entry["freebuff"]["freebuff_reviews_fed"] == 1


def test_the_slo_alert_fires_only_while_freebuff_idles_with_a_backlog():
    idle = {"loops": {"reviewer": {"freebuff": {"freebuff_idle_with_review_backlog": True, "awaiting_review_before": 3}}}}
    (alert,) = cp_alerts.freebuff_idle_with_review_backlog(idle)
    assert alert["kind"] == "freebuff_idle_with_review_backlog"
    assert alert["key"] == "freebuff"
    assert "3" in alert["message"]
    assert cp_alerts.freebuff_idle_with_review_backlog({}) == []
    busy = {"loops": {"reviewer": {"freebuff": {"freebuff_idle_with_review_backlog": False}}}}
    assert cp_alerts.freebuff_idle_with_review_backlog(busy) == []
    assert "freebuff_idle_with_review_backlog" in cp_alerts.KINDS


def test_the_slo_alert_reaches_the_alerts_tick(tmp_path):
    import aiosqlite

    async def go():
        async with aiosqlite.connect(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            report = {"loops": {"reviewer": {"freebuff": {"freebuff_idle_with_review_backlog": True, "awaiting_review_before": 2}}}}
            out = await cp_alerts.tick(conn, report, [], now=NOW, notifier=lambda m: None)
            cursor = await conn.execute(
                "SELECT kind, key FROM cp_alerts WHERE kind = 'freebuff_idle_with_review_backlog'"
            )
            return out, await cursor.fetchall()

    out, stored = asyncio.run(go())
    assert ("freebuff_idle_with_review_backlog", "freebuff") in stored
    assert out.get("new") == 1 and out.get("open") == 1


def test_the_feed_runs_even_when_the_route_roster_is_empty(tmp_path):
    rows = [_row("P1")]
    decisions, reason = _decide(tmp_path, rows, [], agents=_agents("freebuff"), roster=[])
    feeds = _feeds(decisions)
    assert [d["job_id"] for d in feeds] == ["P1"], "feeding freebuff needs no review route"
    assert reason is None


def test_feed_and_changes_requested_both_decided_without_routes(tmp_path):
    from tests.cp.test_changes_requested_unowned_20261115 import _row as changes_row

    rows = [_row("P1"), changes_row(status="done", target_branch="main", claimed_model="qwen38")]
    decisions, reason = _decide(tmp_path, rows, [], agents=_agents("freebuff"), roster=[])
    assert reason is None
    assert [(d["job_id"], d["action"]) for d in decisions] == [
        ("j1", "fix_round_same_branch"),
        ("P1", "feed_freebuff"),
    ]


def test_without_the_fetcher_the_feed_counts_no_open_slots(tmp_path):
    from hive.cp.store import cp_connection

    rows = [_row("P1")]
    store_env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}

    async def go():
        async with cp_connection(store_env) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            with (
                mock.patch.object(
                    cp_routes,
                    "routes_from_roster",
                    lambda *a, **k: [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in ROSTER],
                ),
                mock.patch.object(runner, "_roster_hosts", lambda: {}),
                mock.patch.object(runner, "FREEBUFF_AGENTS_FETCHER", None),
            ):
                return await runner.decide_reviewer(conn, rows, now=NOW, bus=_Bus([]))

    decisions, _ = asyncio.run(go())
    assert _feeds(decisions) == [], "an unreadable heartbeat feed must not invent slots"
