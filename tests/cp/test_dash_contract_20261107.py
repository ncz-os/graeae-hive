"""The data contract between the bus feeds and the dashboard (operator 2026-11-07).

Backlog DSH-01..DSH-14 and the Astra audit: the page read fields the bus never
sent (``q.job``, ``rows[].class``, ``writable``, ``actions_1h``, ``base_suite``)
and counted three different units under one header. Each test pins one side of
the contract: the bus serves the field, in the unit it names, with its scope.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import time
from unittest import mock

import pytest

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

from hive.bus.routers import agents as agents_router  # noqa: E402
from hive.bus.routers import cp_overview  # noqa: E402
from hive.cp import feed_meta, lifecycle_view, overview, work_items  # noqa: E402
from hive.cp.lifecycle import DDL  # noqa: E402
from hive.cp.merge_lanes import DDL as LANES_DDL  # noqa: E402
from hive.cp.merge_train import DDL as SUITE_DDL  # noqa: E402

NOW = 1_794_000_000.0


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture()
def bus(tmp_path):
    import agent_bus
    from hive.bus import deps as _deps

    env = {"AGENT_BUS_DB": str(tmp_path / "bus.db"), "HIVE_BACKEND": "sqlite", "HIVE_BUS_ADMIN_TOKEN": "adm"}
    with mock.patch.dict(os.environ, env):
        for var in (
            "MNEMOS_URL",
            "MNEMOS_TOKEN",
            "HIVE_SHARED_SECRET",
            "HIVE_CP_OVERVIEW",
            "HIVE_HOSTS_POOLS",
            "HIVE_CP_LOOPS_WRITABLE",
        ):
            os.environ.pop(var, None)
        with (
            mock.patch.object(_deps, "_HIVE_REPO", None),
            mock.patch.dict(lifecycle_view.ROUTE_CACHE, {}, clear=True),
            mock.patch.dict(cp_overview._cache, {"at": 0.0, "body": None}),
        ):
            _run(_deps.hive_repo().init())
            yield agent_bus, str(tmp_path / "bus.db")


def _call(agent_bus, method, path, body=None, actor=None, admin=False, params=None):
    headers = {}
    if actor:
        headers["X-Hive-Actor"] = actor
    if admin:
        headers["Authorization"] = "Bearer adm"

    async def go():
        transport = httpx.ASGITransport(app=agent_bus.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            return await c.request(method, path, json=body, headers=headers, params=params)

    return _run(go())


def _store(path):
    conn = sqlite3.connect(path)
    conn.executescript(DDL)
    conn.executescript(LANES_DDL)
    conn.executescript(SUITE_DDL)
    cols = {row[1] for row in conn.execute("PRAGMA table_info(lifecycle)")}
    if "inputs_json" not in cols:
        conn.execute("ALTER TABLE lifecycle ADD COLUMN inputs_json TEXT")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS lifecycle_repo (job_id TEXT PRIMARY KEY, repo TEXT NOT NULL, updated_at REAL)"
    )
    return conn


def _decision(conn, n, loop, action, *, job="j1", rule="r", at, inputs=None, outcome=None, mode="dry_run"):
    conn.execute(
        "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) "
        "VALUES (?, ?, ?, ?, ?, 'automatic', ?, ?, ?, ?)",
        (f"d{n}", job, loop, rule, action, mode, json.dumps(inputs or {}), json.dumps(outcome or {}), at),
    )


def _lane(conn, name, target, *, apply=1):
    conn.execute(
        "INSERT INTO merge_lanes (name, project, repo, target, targets_json, aliases_json, kind, apply, "
        "build_hosts_json, repo_class, repo_owner, updated_at) VALUES (?, ?, ?, ?, ?, '[]', 'py', ?, '[]', "
        "'normal', 'operator', 0)",
        (name, name, name, target, json.dumps([target]), apply),
    )


def _register(agent_bus, kind="opencode", host="m1", **extra):
    payload = {
        "kind": kind,
        "host": host,
        "runtime": kind,
        "status": "online",
        "capabilities": ["code"],
        "cost_tier": "B",
        **extra,
    }
    r = _call(agent_bus, "POST", "/v1/agents/register", payload)
    assert r.status_code == 200, r.text
    return r.json()["urn"]


# ---- DSH-01: questions attach to the card ----


def test_questions_name_the_job_twice_and_the_work_item(bus):
    agent_bus, path = bus
    conn = _store(path)
    _decision(
        conn,
        1,
        "merge_train",
        "ask_human",
        job="child-1",
        at=time.time() - 60,
        inputs={"repo": "mnemos", "head_branch": "hv/x-r2"},
        outcome={
            "question": "Rebase it by hand?",
            "escalation": {"human": "jperlow", "deadline_at": 5.0, "default_action": "abandon"},
        },
    )
    _decision(conn, 2, "verifier", "ask_human", job="j2", at=time.time() - 30)
    conn.commit()
    conn.close()
    body = _call(agent_bus, "GET", "/v1/cp/questions").json()
    first = body["questions"][0]
    # the page reads q.job (and the older q.job_id): both are served
    assert first["job"] == first["job_id"] == "child-1"
    assert (first["repo"], first["head_branch"], first["work_item"]) == ("mnemos", "hv/x-r2", ["mnemos", "hv/x"])
    assert first["asked_at"] == first["created_at"]
    assert first["escalated"] is True and first["human"] == "jperlow"
    assert body["questions"][1]["work_item"] is None  # no repo in its inputs: nothing to key on
    assert body["page"] == {"returned": 2, "limit": 100, "total": 2, "truncated": False, "complete": True}
    assert body["generated_at"] > 0
    page = _call(agent_bus, "GET", "/v1/cp/questions", params={"limit": 1}).json()["page"]
    assert (page["returned"], page["total"], page["complete"]) == (1, 2, False)


# ---- Astra b: decisions say how many there are ----


def test_decisions_page_counts_every_matching_decision(bus):
    agent_bus, path = bus
    conn = _store(path)
    for i in range(5):
        _decision(conn, i, "placer" if i < 3 else "reviewer", "wait", at=1000.0 + i)
    conn.commit()
    conn.close()
    body = _call(agent_bus, "GET", "/v1/cp/decisions", params={"limit": 2}).json()
    assert body["count"] == 2
    assert body["page"] == {"returned": 2, "limit": 2, "total": 5, "truncated": True, "complete": False}
    body = _call(agent_bus, "GET", "/v1/cp/decisions", params={"loop": "placer"}).json()
    assert body["page"]["total"] == 3 and body["page"]["complete"] is True


# ---- DSH-03 / Astra d: the loops feed carries what cpLoopsModel reads ----


def test_loops_feed_carries_activity_phase_current_and_writable(bus):
    agent_bus, path = bus
    now = time.time()
    conn = _store(path)
    conn.execute(
        "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, window_started_at, heartbeat_at, "
        "updated_at, changed_by, changed_at) VALUES ('placer', 'live', 25, 3, ?, ?, ?, 'urn:x', ?)",
        (now - 100, now - 5, now - 5, now - 900),
    )
    conn.execute(
        "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, heartbeat_at, updated_at) "
        "VALUES ('reviewer', 'dry_run', 0, 0, ?, ?)",
        (now - 7200, now - 7200),
    )
    _decision(
        conn,
        1,
        "placer",
        "offer",
        job="job-a",
        rule="placed:hydra",
        at=now - 30,
        inputs={"repo": "zoder", "head_branch": "hv/a"},
    )
    _decision(conn, 2, "placer", "wait", at=now - 20)
    _decision(conn, 3, "placer", "failed", at=now - 10, outcome={"error": "boom"})
    _decision(conn, 4, "placer", "offer", at=now - 7200)  # outside the hour
    conn.commit()
    conn.close()
    body = _call(agent_bus, "GET", "/v1/cp/loops").json()
    assert body["writable"] is True and body["generated_at"] > 0
    # loop mode writes need the admin bearer token HIVE_BUS_ADMIN_TOKEN (PUT /v1/cp/loops/{loop})
    assert body["write_requires"] == (
        "admin bearer token HIVE_BUS_ADMIN_TOKEN and an orchestrator actor (PUT /v1/cp/loops/{loop})"
    )
    loops = {row["loop"]: row for row in body["loops"]}
    placer = loops["placer"]
    assert (placer["decisions_1h"], placer["actions_1h"], placer["errors_1h"]) == (3, 1, 1)
    assert placer["phase"] == "acting"
    assert placer["current"]["job"] == "job-a" and placer["current"]["step"] == "offer: placed:hydra"
    assert placer["since"] == placer["changed_at"]
    assert placer["stale_after_sec"] == 600
    for field in ("host", "why", "heartbeat_at"):
        assert field in placer
    assert loops["reviewer"]["phase"] == "stale"
    assert loops["verifier"]["phase"] == "off" and loops["verifier"]["actions_1h"] == 0
    with mock.patch.dict(os.environ, {"HIVE_CP_LOOPS_WRITABLE": "0"}):
        assert _call(agent_bus, "GET", "/v1/cp/loops").json()["writable"] is False


# ---- DSH-04: PUT accepts actor/reason and refuses live while apply is off ----


def test_put_merge_train_live_is_409_while_no_lane_applies(bus):
    agent_bus, path = bus
    urn = _register(agent_bus)
    conn = _store(path)
    _lane(conn, "zoder", "master", apply=0)
    conn.commit()
    conn.close()
    put = "/v1/cp/loops/merge_train"
    r = _call(agent_bus, "PUT", put, {"mode": "live"}, actor=urn, admin=True)
    assert r.status_code == 409, r.text
    assert "apply" in r.json()["detail"]
    r = _call(agent_bus, "PUT", put, {"mode": "live", "lane": "zoder"}, actor=urn, admin=True)
    assert r.status_code == 409
    # dry_run is never refused, and the reason and the client's own actor are recorded
    r = _call(
        agent_bus, "PUT", put, {"mode": "dry_run", "actor": "urn:dash", "reason": "pause merges"}, actor=urn, admin=True
    )
    assert r.status_code == 200, r.text
    assert r.json()["reason"] == "pause merges"
    conn = sqlite3.connect(path)
    conn.execute("UPDATE merge_lanes SET apply = 1 WHERE name = 'zoder'")
    conn.commit()
    r = _call(agent_bus, "PUT", put, {"mode": "live", "lane": "zoder"}, actor=urn, admin=True)
    assert r.status_code == 200, r.text
    inputs = [
        json.loads(x[0])
        for x in conn.execute("SELECT inputs_json FROM decisions WHERE rule = 'set_mode' ORDER BY created_at")
    ]
    conn.close()
    assert inputs[0]["reason"] == "pause merges" and inputs[0]["requested_by"] == "urn:dash"
    assert inputs[1]["to"] == "live"
    # other loops never consult the lanes
    assert _call(agent_bus, "PUT", "/v1/cp/loops/placer", {"mode": "live"}, actor=urn, admin=True).status_code == 200


# ---- DSH-02: the class table the class board reads ----


def test_lifecycle_rows_are_one_row_per_board_class_in_work_items(bus):
    agent_bus, path = bus
    now = time.time()
    conn = _store(path)
    rows = [
        ("a1", "awaiting_review", "hv/a", "build:zeroclaw", now - 600, None, None, ""),
        ("a2", "awaiting_review", "hv/a-r1", "build:zeroclaw", now - 60, now + 300, now + 900, "jperlow"),
        ("a3", "awaiting_review", "hv/a", "review:build:zeroclaw", now - 30, None, None, ""),  # an attempt
        ("b1", "blocked_infra", "hv/b", "build:zeroclaw", now - 7200, None, None, ""),
        ("c1", "merged", "hv/c", "build:zeroclaw", now - 60, None, None, ""),
    ]
    for job, state, branch, kind, entered, deadline, escalate, human in rows:
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, owner, waiting_for, entered_at, deadline_at, escalate_at, human, "
            "target_branch, inputs_json, updated_at) VALUES (?, ?, 'reviewer', 'a review', ?, ?, ?, ?, 'master', ?, ?)",
            (job, state, entered, deadline, escalate, human, json.dumps({"head_branch": branch, "kind": kind}), now),
        )
        conn.execute("INSERT INTO lifecycle_repo (job_id, repo, updated_at) VALUES (?, 'zoder', 0)", (job,))
    conn.commit()
    conn.close()
    body = _call(agent_bus, "GET", "/v1/cp/lifecycle").json()
    by = {r["class"]: r for r in body["rows"]}
    assert set(by) == {"new", "owner_wait"}
    new = by["new"]
    assert (new["count"], new["jobs"]) == (1, 3)  # one work item (hv/a + its rework), three rows
    assert new["owner_loop"] == "reviewer" and new["human"] == "jperlow"
    assert new["next_at"] == pytest.approx(now + 300) and new["escalate_at"] == pytest.approx(now + 900)
    assert new["oldest_sec"] >= 600 and new["age_basis"] == "entered_at"
    assert by["owner_wait"]["states"] == ["blocked_infra"]
    assert body["unit"]["rows"] == "work items"
    assert body["phases"]  # the phase listing is unchanged


# ---- DSH-05: lanes carry last_pass, current and base_suite ----


def test_lanes_fill_last_pass_current_and_base_suite(bus):
    agent_bus, path = bus
    now = time.time()
    conn = _store(path)
    _lane(conn, "zoder", "master")
    tick = now - 120
    _decision(
        conn,
        1,
        "merge_train",
        "wait",
        job="w1",
        rule="merge_train:branch_in_flight",
        at=tick,
        inputs={"lane": "zoder", "repo": "zoder", "head_branch": "hv/w"},
    )
    _decision(
        conn,
        2,
        "merge_train",
        "merge",
        job="m1",
        rule="base_is_target:merge",
        at=tick,
        inputs={"lane": "zoder", "repo": "zoder", "head_branch": "hv/m"},
        mode="live",
    )
    _decision(
        conn,
        3,
        "merge_train",
        "merge",
        job="old",
        rule="x",
        at=tick - 600,
        inputs={"lane": "zoder", "repo": "zoder", "head_branch": "hv/old"},
    )
    # the lane's target tip is the row's ``target_sha``; the NEWER suite row is a candidate's, not the tip's
    conn.execute(
        "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, inputs_json, updated_at) "
        "VALUES ('t1', 'merge_ready', ?, 'master', ?, ?)",
        (now - 100, json.dumps({"target_sha": "aaaaaaaaaaaaaaaa"}), now - 20),
    )
    conn.execute("INSERT INTO lifecycle_repo (job_id, repo, updated_at) VALUES ('t1', 'zoder', ?)", (now,))
    conn.execute(
        "INSERT INTO base_suite_cache (repo, tip_sha, failures_json, recorded_at) VALUES "
        "('zoder', 'aaaaaaaaaaaaaaaa', '[]', ?), ('zoder', 'bbbbbbbbbbbbbbbb', '[\"regression:+1\"]', ?)",
        (now - 5000, now - 50),
    )
    conn.commit()
    conn.close()
    lanes = {lane["lane"]: lane for lane in _call(agent_bus, "GET", "/v1/cp/lanes").json()["lanes"]}
    zoder = lanes["zoder"]
    assert zoder["last_pass"]["at"] == pytest.approx(tick)
    assert zoder["last_pass"]["candidates"] == 2 and zoder["last_pass"]["actions"] == {"wait": 1, "merge": 1}
    assert zoder["current"] == {
        "job": "m1",
        "branch": "hv/m",
        "step": "merge: base_is_target:merge",
        "since": pytest.approx(tick),
        "mode": "live",
    }
    assert zoder["base_suite"]["sha"] == "aaaaaaaaaaaa" and zoder["base_suite"]["result"] == "green"
    assert zoder["base_suite"]["cached"] is True


# ---- DSH-11: /v1/hosts carries the agent pools ----


def test_attach_pools_groups_agents_by_host_kind_model_tier():
    hosts = [{"host": "HYDRA"}, {"host": "ultra"}]
    agents = [
        {
            "urn": "urn:agent:zeroclaw:hydra:1",
            "kind": "zeroclaw",
            "model": "",
            "cost_tier": "A",
            "metadata": {"build_busy": "bitbake"},
        },
        {"urn": "urn:agent:zeroclaw:hydra:2", "kind": "zeroclaw", "model": "", "cost_tier": "A", "metadata": {}},
        {"urn": "urn:agent:opencode:studio:1", "kind": "opencode", "model": "m3", "cost_tier": "B"},
        {"urn": "urn:agent:system:hydra:9", "kind": "system"},
    ]
    out = agents_router.attach_pools(hosts, agents)
    assert out["agents_online"] == 3
    pool = hosts[0]["pools"][0]
    assert (pool["kind"], pool["count"]) == ("zeroclaw", 2)
    assert pool["instances"][0] == {"urn": "urn:agent:zeroclaw:hydra:1", "build_busy": "bitbake", "disk_full": ""}
    assert hosts[1]["pools"] == []
    assert out["agent_pools"] == [
        {"host": "studio", "kind": "opencode", "model": "m3", "tier": "B", "count": 1, "instances": []}
    ]


def test_hosts_feed_serves_pools_unless_turned_off(bus):
    agent_bus, _ = bus
    _register(agent_bus, kind="zeroclaw", host="m7")
    body = _call(agent_bus, "GET", "/v1/hosts", params={"include_stale": "true"}).json()
    assert body["agents_online"] == 1
    assert body["agent_pools"][0]["host"] == "m7" and body["agent_pools"][0]["kind"] == "zeroclaw"
    with mock.patch.dict(os.environ, {"HIVE_HOSTS_POOLS": "0"}):
        body = _call(agent_bus, "GET", "/v1/hosts").json()
    assert "agent_pools" not in body and "hosts" in body


# ---- Astra c: separate clocks on a work item ----


def test_work_items_carry_created_delivered_and_phase_entered_clocks():
    jobs = [
        {
            "id": "a",
            "kind": "build:zeroclaw",
            "repo": "zoder",
            "head_branch": "hv/x",
            "status": "needs-review",
            "started_at": 100.0,
            "ended_at": 400.0,
        },
        {
            "id": "r",
            "kind": "review:build:zeroclaw",
            "repo": "zoder",
            "head_branch": "hv/x",
            "parent_job_id": "a",
            "status": "running",
            "started_at": 500.0,
        },
    ]
    (item,) = work_items.build_work_items(jobs, {"a": "awaiting_review"}, now=1000.0, entered={"a": 450.0})
    assert item["delivering_job_id"] == "a"
    assert (item["created_at"], item["delivered_at"], item["phase_entered_at"]) == (100.0, 400.0, 450.0)
    assert item["last_activity_at"] == 500.0 and item["age_basis"] == "last_activity_at"
    (item,) = work_items.build_work_items(jobs, {}, now=1000.0)
    assert item["phase_entered_at"] is None


# ---- Astra a: one unit, one set of board numbers ----


def _item(iid, *, phase, outcome="in progress", timeline=(), repo="zoder", entered=None, delivering=None):
    return {
        "id": iid,
        "repo": repo,
        "phase": phase,
        "outcome": outcome,
        "timeline": list(timeline),
        "activity_ids": [iid, *[a["id"] for a in timeline]],
        "phase_entered_at": entered,
        "last_activity_at": entered,
        "delivering_job_id": delivering or iid,
    }


def _triage(jid, category, repo="zoder", branch="hv/t"):
    return {"id": jid, "repo": repo, "head_branch": branch, "triage": {"category": category, "started_at": NOW - 99}}


def _inputs(**flags):
    names = ("jobs", "triage", "questions", "lifecycle")
    return {n: {"complete": flags.get(n, True)} for n in names}


def test_every_item_lands_in_exactly_one_bucket():
    items = [
        _item("m", phase="merged", outcome="merged", entered=NOW - 3600),
        _item("mo", phase="merged", outcome="merged", entered=NOW - 3 * 86400),
        _item("q", phase="awaiting_review"),
        _item("s", phase="awaiting_review"),
        _item("rv", phase="awaiting_review", timeline=[{"id": "rv-c", "activity": "review", "status": "running"}]),
        _item("rq", phase="awaiting_review", timeline=[{"id": "rq-c", "activity": "review", "status": "queued"}]),
        _item("v", phase="verifying"),
        _item("f", phase="review_changes_requested"),
        _item("ok", phase="merge_ready"),
        _item("bi", phase="blocked_infra"),
        _item("au", phase="authoring", timeline=[{"id": "au", "activity": "author", "status": "running"}]),
        _item("cl", phase="closed", outcome="closed"),
    ]
    questions = [{"job_id": "q", "escalated": True, "human": "jperlow"}, {"job_id": "s", "escalated": False}]
    triage = [_triage("s", "owner_wait"), _triage("ok", "merge_ready")]
    body = overview.build_overview(
        items, triage_rows=triage, questions=questions, now=NOW, window={"since_hours": 336}, inputs=_inputs()
    )
    c = body["counts"]
    assert (c["merged_24h"], c["merged_older"], c["needs_you"], c["stuck"]) == (1, 1, 1, 2)
    assert (c["reviewing"], c["waiting_for_review"], c["checking"], c["fixing"]) == (1, 1, 1, 1)
    assert (c["ready_to_merge"], c["authoring"], c["closed"]) == (1, 1, 1)
    assert sum(c.values()) == len(items) == body["items"]
    assert body["reasons"]["stuck"] == {"owner_wait": 1, "blocked_infra": 1}
    assert body["complete"] is True and body["incomplete"] == []
    assert set(body["headline"]) == set(overview.HEADLINE)
    assert body["by_repo"]["zoder"]["stuck"] == 2


def test_incomplete_inputs_make_the_overview_incomplete():
    body = overview.build_overview([], now=NOW, window={}, inputs=_inputs(triage=False, questions=None))
    assert body["complete"] is False and body["incomplete"] == ["questions", "triage"]


def test_flow_state_stuck_wins_over_the_category_rule():
    """Coordinated with the work-states branch: a triage row's ``flow_state`` decides when present."""
    items = [_item("a", phase="awaiting_review"), _item("b", phase="awaiting_review")]
    rows = [
        dict(_triage("a", "owner_wait"), flow_state="moving"),
        {"id": "b", "repo": "zoder", "head_branch": "hv/b", "triage": {"category": "new", "flow_state": "stuck"}},
    ]
    body = overview.build_overview(items, triage_rows=rows, now=NOW, window={}, inputs=_inputs())
    assert body["counts"]["stuck"] == 1 and body["reasons"]["stuck"] == {"new": 1}


def test_triage_rows_outside_the_window_still_count_once_per_item():
    rows = [
        _triage("x1", "failed", branch="hv/old"),
        _triage("x2", "failed", branch="hv/old-r1"),
        _triage("x3", "report", branch="hv/rep"),
    ]
    body = overview.build_overview([], triage_rows=rows, now=NOW, window={}, inputs=_inputs())
    assert body["counts"]["stuck"] == 1 and body["items"] == 1
    assert body["reconcile"]["triage_stuck_items"] == 1


def test_merged_24h_matches_the_lanes_feed_on_the_same_rows():
    """The flow header's merged-in-24h and the lane cards count the same merges: one per work item."""
    now = NOW
    life = [
        {
            "job_id": "a",
            "state": "merged",
            "entered_at": now - 3600,
            "repo": "zoder",
            "head_branch": "hv/a",
            "kind": "build:zeroclaw",
            "target_branch": "master",
            "facts": {},
        },
        {
            "job_id": "a-r1",
            "state": "merged",
            "entered_at": now - 1800,
            "repo": "zoder",
            "head_branch": "hv/a-r1",
            "kind": "build:zeroclaw",
            "target_branch": "master",
            "facts": {},
        },
        {
            "job_id": "a-rev",
            "state": "merged",
            "entered_at": now - 1700,
            "repo": "zoder",
            "head_branch": "hv/a",
            "kind": "review:build:zeroclaw",
            "target_branch": "master",
            "facts": {},
        },
        {
            "job_id": "b",
            "state": "merged",
            "entered_at": now - 2 * 86400,
            "repo": "zoder",
            "head_branch": "hv/b",
            "kind": "build:zeroclaw",
            "target_branch": "master",
            "facts": {},
        },
    ]
    jobs = [
        {
            "id": "a",
            "kind": "build:zeroclaw",
            "repo": "zoder",
            "head_branch": "hv/a",
            "status": "done",
            "started_at": now - 9000,
            "ended_at": now - 8000,
        },
        {
            "id": "a-r1",
            "kind": "build:zeroclaw",
            "repo": "zoder",
            "head_branch": "hv/a-r1",
            "status": "done",
            "started_at": now - 5000,
            "ended_at": now - 4000,
        },
        {
            "id": "a-rev",
            "kind": "review:build:zeroclaw",
            "repo": "zoder",
            "head_branch": "hv/a",
            "parent_job_id": "a-r1",
            "status": "done",
            "started_at": now - 3000,
            "ended_at": now - 2000,
        },
        {
            "id": "b",
            "kind": "build:zeroclaw",
            "repo": "zoder",
            "head_branch": "hv/b",
            "status": "done",
            "started_at": now - 3 * 86400,
            "ended_at": now - 2.5 * 86400,
        },
    ]
    states = {r["job_id"]: r["state"] for r in life}
    entered = {r["job_id"]: r["entered_at"] for r in life}
    items = work_items.build_work_items(jobs, states, now=now, entered=entered)
    body = overview.build_overview(items, lifecycle_rows=life, now=now, window={}, inputs=_inputs())
    lanes = lifecycle_view.lanes_view(life, {}, now=now, store_present=True)["lanes"]
    assert body["counts"]["merged_24h"] == sum(lane["counts"]["merged_24h"] for lane in lanes) == 1


def test_overview_route_reads_its_inputs_and_has_a_kill_switch(bus):
    agent_bus, _ = bus
    items = {
        "items": [_item("q", phase="awaiting_review")],
        "since": NOW - 336 * 3600,
        "jobs_scanned": 1,
        "jobs_in_window": 1,
        "jobs_complete": True,
    }
    triage = {
        "totals": {"failed": 1, "needs-review": 0, "dead-letter": 0},
        "rows": [_triage("z", "failed", branch="hv/z")],
    }
    questions = {"store_present": True, "questions": [], "page": feed_meta.page(0, limit=500, total=0)}

    async def fake_items(hours):
        assert hours == cp_overview.WINDOW_HOURS
        return items

    async def fake_triage(limit):
        assert limit == 100  # the dashboard's own page: the header and the triage chips read the same rows
        return triage

    async def fake_questions(limit):
        return questions

    async def fake_lifecycle():
        return [], {}

    with (
        mock.patch.object(cp_overview.work_items, "_cached", fake_items),
        mock.patch.object(cp_overview.live_status, "hive_triage", fake_triage),
        mock.patch.object(cp_overview.cp_decisions, "list_cp_questions", fake_questions),
        mock.patch.object(cp_overview.work_items, "read_lifecycle", fake_lifecycle),
    ):
        r = _call(agent_bus, "GET", "/v1/cp/overview")
        assert r.status_code == 200, r.text
        body = r.json()
        assert body["unit"] == "work_item" and body["complete"] is True
        assert body["headline"]["waiting_for_review"] == 1 and body["headline"]["stuck"] == 1
        assert body["inputs"]["triage"]["total"] == 1 and body["window"]["since_hours"] == 336
        cp_overview._cache.update(at=0.0, body=None)
        with mock.patch.dict(os.environ, {"HIVE_CP_OVERVIEW": "0"}):
            assert _call(agent_bus, "GET", "/v1/cp/overview").status_code == 404


# ---- Astra b: the feeds say what they cover ----


def test_triage_and_work_item_feeds_report_their_scope(bus):
    agent_bus, _ = bus
    triage = _call(agent_bus, "GET", "/v1/hive/triage").json()
    assert (triage["limit"], triage["returned"], triage["complete"], triage["unit"]) == (100, 0, True, "job")
    wi = _call(agent_bus, "GET", "/v1/work-items").json()
    assert wi["page"]["complete"] is True and wi["scope"]["unit"] == "work_item"
    assert wi["jobs_complete"] is True and wi["scope"]["window_hours"] == 72


def test_feed_meta_page_never_claims_complete_without_a_total():
    assert feed_meta.page(500, limit=500)["complete"] is False
    assert feed_meta.page(3, limit=500)["complete"] is None
    assert feed_meta.page(1000, limit=1000, total=3521) == {
        "returned": 1000,
        "limit": 1000,
        "total": 3521,
        "truncated": True,
        "complete": False,
    }


def test_a_question_with_no_job_never_escalates_an_id_less_item():
    items = [{**_item("x", phase="awaiting_review"), "id": "", "activity_ids": []}]
    questions = [{"escalated": True, "human": "jperlow"}]  # no job_id / job
    rows = [{"id": "", "repo": "zoder", "head_branch": "hv/q", "triage": {"category": "new"}}]
    body = overview.build_overview(items, triage_rows=rows, questions=questions, now=NOW, window={}, inputs=_inputs())
    assert body["counts"]["needs_you"] == 0
