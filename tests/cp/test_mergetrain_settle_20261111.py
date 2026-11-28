"""An already-merged merge_ready row is settled, not refused for ever (2026-11-11).

Live: nine ``merge_ready`` rows (delivered 2026-11-07 .. 11-09, bus status ``done``, branch refs still on the
remote and already ancestors of their lane targets) were refused ``already_merged`` on every merge_train
tick -- 27 of the 400 newest decisions.  The handler's refusal left no record the lifecycle could read, and
the lifecycle's own merged-state check (the port's branch ancestry under ``UNMERGED_CHECKS_PER_TICK`` with a
``UNMERGED_TTL_S`` cache, against a ~230 s tick) never reached those rows, so each kept its prior state.

Now the handler SETTLES the row: an executed decision with ``merged_settled`` (the same record a merge the
train performs leaves, read back by ``runner.merge_settlements``), a ``done`` close with ``closure_evidence``
for a bus row still open, and the decider stops emitting ``merge`` for a done row it can already prove merged.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import sys
from pathlib import Path

import pytest

from hive.cp import live_mergetrain, merge_lanes, runner
from hive.cp.lifecycle import DDL

sys.path.insert(0, str(Path(__file__).parent))
from test_lane_merge_policy_20261107 import AT_HEAD, TARGET  # noqa: E402

NOW = 1_800_000_000.0
TIP = "a" * 40  # the target tip
HEAD = "b" * 40  # the row's delivered head
OTHER = "c" * 40


class _Port:
    """``contained[descendant]`` = the shas that are ancestors of it; a missing branch ref raises."""

    def __init__(self, *, tips, contained):
        self.tips = dict(tips)
        self.contained = {k: set(v) for k, v in contained.items()}
        self.calls = []

    def current(self, repo, ref):
        self.calls.append(("current", ref))
        if ref not in self.tips:
            raise live_mergetrain.MergeConflict(f"unknown ref {ref}")
        return self.tips[ref]

    def is_ancestor(self, repo, ancestor, descendant):
        self.calls.append(("is_ancestor", ancestor, descendant))
        return ancestor in self.contained.get(descendant, set()) or ancestor == descendant

    def suite_green(self, repo, tip):
        return True

    def secrets_clean(self, repo, base, head):
        return True

    def fast_forward(self, repo, target, head, expected_old):  # pragma: no cover - never reached
        raise AssertionError("an already-merged row is never fast-forwarded")


class _Client:
    actor_urn = "urn:agent:test"

    def __init__(self, *, fail=False):
        self.specs = []
        self.reclassified = []
        self.fail = fail

    def submit_job(self, spec):  # pragma: no cover - never reached
        self.specs.append(spec)
        return {"id": "refresh"}

    def reclassify(self, job_ids, status, reason, *, fields=None, expected=None, expected_status=None):
        if self.fail:
            raise RuntimeError("bus down")
        self.reclassified.append(
            {
                "job_ids": list(job_ids),
                "status": status,
                "reason": reason,
                "fields": fields,
                "expected_status": expected_status,
            }
        )
        return {"ok": list(job_ids)}


class _NoReclassifyClient:
    actor_urn = "urn:agent:test"

    def __init__(self):
        self.specs = []

    def submit_job(self, spec):  # pragma: no cover - never reached
        self.specs.append(spec)
        return {"id": "refresh"}


@pytest.fixture(autouse=True)
def _standing_lane(monkeypatch):
    monkeypatch.setenv("HIVE_AUTO_MERGE", "1")
    monkeypatch.setenv("HIVE_CP_LANE_AUTO", "1")
    monkeypatch.setenv("HIVE_CP_AUTO_APPROVE", "1")


def _entry(**inputs):
    entry = {
        "job_id": "j1",
        "rule": "base_is_target:merge",
        "action": "merge",
        "tier": "automatic",
        "inputs": {
            "repo": "graeae-hive",
            "base_branch": TARGET,
            "lane": "graeae-hive",
            "apply": True,
            "approved_by": "policy:non-author-approve",
            "review_approved": True,
            "merge_policy": "auto",
            "lane_merge_cap": 6,
            "lane_merges_1h": 0,
        },
        "outcome": {"target": TARGET},
    }
    entry["inputs"].update(inputs)
    return entry


def _row(**facts):
    return {
        **AT_HEAD,
        "job_id": "j1",
        "repo": "graeae-hive",
        "head_sha": HEAD,
        "verdict_head": HEAD,
        "delivered_head": HEAD,
        "verified_head": HEAD,
        "head_branch": "hv/feature",
        **facts,
    }


def _merged_port(*, branch_ref=True):
    tips = {TARGET: TIP}
    if branch_ref:
        tips["hv/feature"] = HEAD
    # the target moved past the head (so merge() reaches the not-fast-forward path) and already contains it
    return _Port(tips=tips, contained={TIP: {HEAD}, HEAD: set()})


def _run(port, client, entry=None, row=None):
    live_mergetrain.set_port(port)
    try:
        return asyncio.run(live_mergetrain.merge(client, entry or _entry(), row or _row()))
    finally:
        live_mergetrain.set_port(None)


# ---- the handler --------------------------------------------------------------------------------------


def test_an_already_merged_done_row_is_settled_with_no_bus_write():
    client = _Client()
    out = _run(_merged_port(), client, row=_row(status="done"))
    assert out["ok"] is True and out["merged_settled"] is True and out["already_merged"] is True
    assert out["merged_into"] == TARGET and out["expected_old"] == TIP and out["head"] == HEAD
    assert "sha" not in out, "the lane's hourly merge count is for merges the train landed"
    assert out["reclassified"] is False and client.reclassified == [] and client.specs == []


def test_an_already_merged_open_row_is_closed_done_with_the_merge_proof():
    client = _Client()
    out = _run(_merged_port(), client, row=_row(status="needs-review"))
    assert out["merged_settled"] is True and out["reclassified"] is True
    (call,) = client.reclassified
    assert call["job_ids"] == ["j1"] and call["status"] == "done" and call["expected_status"] == "needs-review"
    proof = call["fields"]["closure_evidence"]
    assert proof == {
        "merged_into": TARGET,
        "target_sha": TIP,
        "head_sha": HEAD,
        "head_branch": "hv/feature",
        "by": live_mergetrain.SETTLED_BY,
    }
    assert client.specs == [], "a merged branch never queues a refresh"


def test_a_row_without_a_bus_status_is_settled_by_the_record_alone():
    client = _Client()
    out = _run(_merged_port(), client)
    assert out["merged_settled"] is True and out["reclassified"] is False and client.reclassified == []


def test_a_client_without_reclassify_still_settles_the_record():
    out = _run(_merged_port(), _NoReclassifyClient(), row=_row(status="needs-review"))
    assert out["merged_settled"] is True and out["reclassified"] is False


def test_a_failed_close_is_a_failed_call_not_a_settlement():
    with pytest.raises(RuntimeError, match="bus down"):
        _run(_merged_port(), _Client(fail=True), row=_row(status="needs-review"))


def test_the_jobs_own_head_proves_the_merge_when_the_branch_ref_is_gone():
    """The fleet deletes a branch after its merge; the row's own head is still an ancestor of the target."""
    client = _Client()
    out = _run(_merged_port(branch_ref=False), client, row=_row(status="done"))
    assert out["merged_settled"] is True and client.specs == []


def test_an_unmerged_branch_is_not_settled():
    port = _Port(tips={TARGET: TIP, "hv/feature": HEAD}, contained={TIP: set(), HEAD: set()})
    port.merge_clean = lambda repo, t, h: False  # a conflict: the refresh path
    client = _Client()
    out = _run(port, client, row=_row(status="done"))
    assert out.get("merged_settled") is None and out["refresh_submitted"] is True


def test_the_retarget_handler_settles_an_already_merged_stacked_row():
    client = _Client()
    live_mergetrain.set_port(_merged_port())
    try:
        entry = {
            "job_id": "j1",
            "action": "retarget_to_configured_branch",
            "inputs": {"repo": "graeae-hive", "apply": True},
            "outcome": {"target": TARGET},
        }
        out = asyncio.run(live_mergetrain.retarget(client, entry, _row(status="needs-review")))
    finally:
        live_mergetrain.set_port(None)
    assert out["merged_settled"] is True and client.specs == [] and len(client.reclassified) == 1


# ---- the bookkeeping the lifecycle reads --------------------------------------------------------------


async def _seed(conn, job_id, response, *, created=NOW, action="merge", mode="live", executed=True):
    await conn.execute(
        "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) "
        "VALUES (?, ?, 'merge_train', 'r', ?, 'automatic', ?, ?, ?, ?)",
        (
            f"{job_id}-{created}",
            job_id,
            action,
            mode,
            json.dumps({"lane": "graeae-hive", "repo": "graeae-hive"}),
            json.dumps({"executed": executed, "response": response}),
            created,
        ),
    )


def test_merge_settlements_read_the_trains_merges_and_settlements_only():
    async def work():
        async with runner.sqlite_connection(":memory:") as conn:
            await runner.ensure_schema(conn)
            await _seed(conn, "landed", {"ok": True, "sha": OTHER})
            await _seed(
                conn, "settled", {"ok": True, "merged_settled": True, "already_merged": True, "expected_old": TIP}
            )
            await _seed(conn, "refreshed", {"ok": True, "refresh_submitted": True, "id": "r"})
            await _seed(
                conn, "verifying", {"ok": True, "merged_tree_verification_submitted": True, "candidate_sha": OTHER}
            )
            await _seed(conn, "failed", {"ok": True, "sha": OTHER}, executed=False, mode="dry_run")
            await _seed(conn, "old", {"ok": True, "sha": OTHER}, created=NOW - runner.MERGE_SETTLE_WINDOW_S - 1)
            await conn.commit()
            return await runner.merge_settlements(conn, now=NOW), await runner.lane_merges_last_hour(conn, now=NOW)

    settlements, merges = asyncio.run(work())
    assert settlements == {"landed": OTHER, "settled": TIP}
    assert merges == {"graeae-hive": 1}, "a settlement moved nothing: it is not a lane merge"


def _job(job_id, branch, status="done"):
    return {
        "id": job_id,
        "status": status,
        "kind": "build:zeroclaw",
        "repo": "demo",
        "head_branch": branch,
        "result": {},
    }


class _BranchPort:
    def __init__(self, merged: bool):
        self.merged = merged

    def current(self, repo, ref):
        return "tip"

    def is_ancestor(self, repo, ancestor, descendant):
        return self.merged


async def _states(conn):
    async with await conn.execute("SELECT job_id, state FROM lifecycle ORDER BY job_id") as cur:
        return dict(await cur.fetchall())


def test_the_backfill_settles_a_stuck_delivered_row_from_the_trains_record(tmp_path, monkeypatch):
    """The port did not answer this tick (the per-tick budget): the train's executed record is the proof."""
    runner._UNMERGED_CACHE.clear()
    rows = [_job("s1", "pending")]

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO merge_lanes (name, target, targets_json, apply) VALUES ('demo','main','[\"main\"]',1)"
            )
            await conn.commit()
            live_mergetrain.set_port(_BranchPort(merged=False))
            await runner.backfill_lifecycle(conn, rows, now=NOW)
            await conn.commit()
            before = await _states(conn)
            # the next ticks never reach the row: no budget, cache expired
            runner._UNMERGED_CACHE.clear()
            monkeypatch.setattr(runner, "UNMERGED_CHECKS_PER_TICK", 0)
            await runner.backfill_lifecycle(conn, rows, now=NOW + 300)
            await conn.commit()
            stuck = await _states(conn)
            await _seed(
                conn,
                "s1",
                {"ok": True, "merged_settled": True, "already_merged": True, "expected_old": TIP},
                created=NOW + 400,
            )
            await conn.commit()
            await runner.backfill_lifecycle(conn, rows, now=NOW + 600)
            await conn.commit()
            settled = await _states(conn)
            # the port answers again and says the branch gained commits: its definite answer wins
            monkeypatch.setattr(runner, "UNMERGED_CHECKS_PER_TICK", 40)
            runner._UNMERGED_CACHE.clear()
            await runner.backfill_lifecycle(conn, rows, now=NOW + 900)
            await conn.commit()
            reopened = await _states(conn)
            return before, stuck, settled, reopened

    try:
        before, stuck, settled, reopened = asyncio.run(work())
    finally:
        live_mergetrain.set_port(None)
        runner._UNMERGED_CACHE.clear()
    assert before["s1"] == "awaiting_review"
    assert stuck["s1"] == "awaiting_review", "an unknown check keeps the prior state (the stuck shape)"
    assert settled["s1"] == "merged"
    assert reopened["s1"] == "awaiting_review"


def test_the_backfill_settles_from_a_merge_the_train_landed_too(tmp_path, monkeypatch):
    runner._UNMERGED_CACHE.clear()
    rows = [_job("m1", "pending")]

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO merge_lanes (name, target, targets_json, apply) VALUES ('demo','main','[\"main\"]',1)"
            )
            live_mergetrain.set_port(_BranchPort(merged=False))
            await runner.backfill_lifecycle(conn, rows, now=NOW)
            await _seed(conn, "m1", {"ok": True, "sha": HEAD}, created=NOW + 10)
            runner._UNMERGED_CACHE.clear()
            monkeypatch.setattr(runner, "UNMERGED_CHECKS_PER_TICK", 0)
            await runner.backfill_lifecycle(conn, rows, now=NOW + 300)
            await conn.commit()
            return await _states(conn)

    try:
        states = asyncio.run(work())
    finally:
        live_mergetrain.set_port(None)
        runner._UNMERGED_CACHE.clear()
    assert states["m1"] == "merged"


# ---- the decider --------------------------------------------------------------------------------------


def _prepare(path, rows):
    conn = sqlite3.connect(path)
    try:
        conn.executescript(DDL)
        conn.execute("ALTER TABLE lifecycle ADD COLUMN inputs_json TEXT")
        lane = merge_lanes.Lane("graeae-hive", TARGET, (TARGET,), apply=True, merge_policy="auto")
        merge_lanes.sync_lanes(conn, {"graeae-hive": lane}, mode="live", allow_policy_auto=["graeae-hive"])
        conn.execute(
            "CREATE TABLE IF NOT EXISTS lifecycle_repo (job_id TEXT PRIMARY KEY, repo TEXT NOT NULL, updated_at REAL NOT NULL)"
        )
        for job_id, facts in rows.items():
            conn.execute(
                "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, inputs_json, updated_at) "
                "VALUES (?, 'merge_ready', ?, ?, ?, ?)",
                (job_id, NOW, TARGET, json.dumps({**AT_HEAD, "head_branch": f"hv/{job_id}", **facts}), NOW),
            )
            conn.execute("INSERT INTO lifecycle_repo VALUES (?, ?, ?)", (job_id, "graeae-hive", NOW))
        conn.commit()
    finally:
        conn.close()


def _decide(path, *, seed=()):
    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            for job_id, response in seed:
                await _seed(conn, job_id, response)
            await conn.commit()
            rows = await runner.lifecycle_rows(conn)
            return await runner.decide_merge_lanes(conn, rows, now=NOW)

    return {d["job_id"]: d for d in asyncio.run(work())[0]}


@pytest.fixture(autouse=True)
def _suite(tmp_path, monkeypatch):
    path = tmp_path / "verification.json"
    path.write_text(json.dumps({"repos": {"repo": {"kind": "python", "justification": "test repo"}}}))
    monkeypatch.setenv("HIVE_VERIFICATION_KINDS_FILE", str(path))
    runner._UNMERGED_CACHE.clear()
    yield
    runner._UNMERGED_CACHE.clear()
    live_mergetrain.set_port(None)


def test_the_decider_does_not_emit_merge_for_a_done_row_the_train_already_settled(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, {"d1": {"status": "done"}, "d2": {"status": "done"}, "o1": {"status": "needs-review"}})
    settled = {"ok": True, "merged_settled": True, "already_merged": True, "expected_old": TIP}
    got = _decide(path, seed=[("d1", settled), ("o1", settled)])
    assert (got["d1"]["rule"], got["d1"]["action"], got["d1"]["tier"]) == (
        runner.RULE_ALREADY_MERGED,
        "wait",
        "automatic",
    )
    assert got["d1"]["inputs"]["head_branch"] == "hv/d1" and got["d1"]["outcome"]["target"] == TARGET
    assert got["d2"]["action"] == "merge", "no proof: decided as before"
    assert got["o1"]["action"] == "merge", "an open bus row is closed by its merge: never skipped"


def test_the_decider_reads_the_ports_fresh_branch_ancestry_as_proof(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, {"d1": {"status": "done"}, "d2": {"status": "done"}})
    runner._UNMERGED_CACHE[("graeae-hive", "hv/d1", TARGET)] = (NOW - 1.0, False, "")
    runner._UNMERGED_CACHE[("graeae-hive", "hv/d2", TARGET)] = (NOW - runner.UNMERGED_TTL_S - 1.0, False, "")
    got = _decide(path)
    assert got["d1"]["action"] == "wait" and got["d1"]["rule"] == runner.RULE_ALREADY_MERGED
    assert got["d2"]["action"] == "merge", "an expired check is unknown, never proof"
    assert runner.proven_merged("graeae-hive", "hv/d1", TARGET, now=NOW) is True
    assert runner.proven_merged("graeae-hive", "hv/d2", TARGET, now=NOW) is False
    assert runner.proven_merged("", "hv/d1", TARGET, now=NOW) is False
