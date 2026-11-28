"""A merge_ready row whose base is not the lane target is classified, not skipped (operator 2026-11-07).

Live: amd64-kernel-t2 job 01a1a534-0fa6 (a doctor fix-in-place round, base ==
its own head branch) sat as ``target_mismatch`` for hours; the merge train
re-asked the same ``unknown_history`` question every dedup window and nothing
retargeted or held it.  Now:

* a row stacked on another branch that is merged into the lane target is
  RETARGETED: one ``[refresh]`` job merges the lane target into the branch with
  ``base_branch`` = the lane target;
* a row stacked on a branch that is NOT merged yet is HELD with rule
  ``stacked_on_unmerged_<branch>`` and a revisit time;
* otherwise (base is the branch itself, the base is gone, git cannot answer, or
  the hold expired) exactly ONE ``ask_human`` after ``escalate_at``, and a wait
  with the escalation time before it;
* a dry_run lane still records the intended outcome.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3

import pytest

from hive.cp import closure_sweep, live_mergetrain, live_registry, merge_lanes, runner, supersede, target_mismatch
from hive.cp.lifecycle import DDL

NOW = 1_800_000_000.0
TARGET = "feat/amd64-7.4-rc1-20261102"
TIP = "t" * 40
HEAD = "h" * 40
BASE_TIP = "b" * 40
LANE = merge_lanes.Lane("amd64-kernel-t2", TARGET, (TARGET,), repo_class="kernel", apply=False)


class Port:
    """Branch tips and the ancestry pairs that hold; anything else is not an ancestor."""

    def __init__(self, tips, ancestors=(), *, down=False, bases=None):
        self.tips = dict(tips)
        self.ancestors = set(ancestors)
        self.down = down
        self.bases = dict(bases or {})
        self.calls = []

    def current(self, repo, branch):
        self.calls.append(("current", branch))
        if self.down:
            raise live_mergetrain.PortUnavailable("no host")
        if branch not in self.tips:
            raise live_mergetrain.MergeConflict(f"unknown ref {branch}")
        return self.tips[branch]

    def is_ancestor(self, repo, ancestor, descendant):
        return (ancestor, descendant) in self.ancestors

    def merge_clean(self, repo, target_sha, head_sha):
        return False

    def merge_base(self, repo, left, right):
        """A stacked head contains its base: merge-base(base, head) is the base unless a test says otherwise."""
        if self.down:
            raise live_mergetrain.PortUnavailable("no host")
        return self.bases.get((left, right), left)

def _row(**over):
    row = {
        "job_id": "01a1a534-0fa6-7b0f-b939-46b6ef27d56a",
        "repo": "amd64-kernel-t2",
        "state": "merge_ready",
        "kind": "followup:build:zeroclaw",
        "head_branch": "followup/port74-stale-v73rc2-verification-20261103",
        "target_branch": "followup/port74-stale-v73rc2-verification-20261103",
        "head_sha": HEAD,
        "entered_at": NOW - 600,
    }
    row.update(over)
    return row


def _classify(row, port, *, now=NOW, escalate_at=NOW + 3000):
    return target_mismatch.classify(row, LANE, port, now=now, escalate_at=escalate_at)


def test_a_row_stacked_on_a_merged_branch_is_retargeted_by_one_refresh():
    port = Port({TARGET: TIP, "hv/base": BASE_TIP}, {(BASE_TIP, TIP)})
    c = _classify(_row(target_branch="hv/base", head_branch="hv/child"), port)
    assert c["action"] == target_mismatch.ACT_RETARGET
    assert c["tier"] == "automatic"
    assert c["outcome"]["target"] == TARGET
    assert c["rule"] == "target_mismatch:base_merged"


def test_a_row_stacked_on_an_unmerged_branch_is_held_with_a_revisit_time():
    port = Port({TARGET: TIP, "hv/base": BASE_TIP})
    c = _classify(_row(target_branch="hv/base", head_branch="hv/child"), port)
    assert c["action"] == "wait"
    assert c["rule"] == "stacked_on_unmerged_hv/base"
    assert c["outcome"]["revisit_at"] == pytest.approx(NOW + target_mismatch.HOLD_REVISIT_S)


def test_a_head_already_in_the_lane_target_closes_with_the_containment_proof():
    port = Port({TARGET: TIP}, {(HEAD, TIP)})
    c = _classify(_row(target_branch="hv/retired"), port)
    assert c["rule"] == target_mismatch.RULE_HEAD_IN_TARGET
    assert c["action"] == "close_superseded_by_proof"
    assert c["outcome"]["evidence"] == {
        "kind": "already_in_lane_target",
        "head_sha": HEAD,
        "target_tip": TIP,
        "target_branch": TARGET,
        "lane_target": TARGET,
        "own_target": "hv/retired",
        "via": "ancestor",
        "proof_source": "target_mismatch",
        "close_reason": "superseded:already_in_lane_target",
    }


def test_containment_close_refuses_if_the_job_head_moved(monkeypatch):
    monkeypatch.setenv(supersede.MODE_ENV, "on")
    port = Port({TARGET: TIP}, {(HEAD, TIP)})
    decision = _classify(_row(target_branch="hv/retired"), port)
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    entry = {**decision, "inputs": {**decision["inputs"], "status": "needs-review"}}
    row = {"status": "needs-review", "head_sha": "moved-head", "repo": "amd64-kernel-t2"}
    with pytest.raises(live_registry.Refused, match="row_moved"):
        closure_sweep.close_superseded_by_proof(object(), entry, row)


def test_a_hold_past_its_maximum_rebases_only_the_own_commits():
    port = Port({TARGET: TIP, "hv/base": BASE_TIP})
    row = _row(target_branch="hv/base", head_branch="hv/child", entered_at=NOW - target_mismatch.HOLD_MAX_S - 1)
    c = _classify(row, port, escalate_at=NOW - 1)
    assert (c["rule"], c["action"]) == (target_mismatch.RULE_REBASE_ONTO, target_mismatch.ACT_REBASE_ONTO)
    assert c["outcome"]["upstream_sha"] == BASE_TIP and c["outcome"]["rebase_onto"] == TARGET
    assert c["outcome"]["carries_unmerged_line"] is True


def test_a_conflicting_fix_in_place_row_gets_one_refresh_never_a_question():
    # 2026-11-25: a self-based round carries no stacked base, so merging the target in lands nothing unreviewed
    port = Port({TARGET: TIP})
    for escalate in (NOW + 900, NOW - 1):
        c = _classify(_row(), port, escalate_at=escalate)
        assert (c["rule"], c["action"]) == (target_mismatch.RULE_SELF_REFRESH, target_mismatch.ACT_RETARGET)
        assert c["outcome"]["refresh"] is True and c["tier"] == "automatic"


def test_a_head_already_in_the_target_is_reported_superseded():
    port = Port({TARGET: TIP}, {(HEAD, TIP)})
    c = _classify(_row(), port)
    assert c["action"] == "close_superseded_by_proof"
    assert c["rule"] == "target_mismatch:head_in_target"
    assert c["outcome"]["evidence"]["head_sha"] == HEAD
    assert c["outcome"]["evidence"]["target_tip"] == TIP


def test_a_deleted_base_or_a_dead_port_goes_to_the_question_path():
    gone = _classify(_row(target_branch="hv/gone", head_branch="hv/child"), Port({TARGET: TIP}), escalate_at=NOW - 1)
    assert gone["action"] == "ask_human" and "no longer exists" in gone["outcome"]["question"]
    dead = _classify(_row(), Port({}, down=True), escalate_at=NOW - 1)
    assert (dead["rule"], dead["action"]) == (target_mismatch.RULE_UNREADABLE, "wait"), "a dead port is not a question"
    assert dead["outcome"]["revisit_at"] > NOW


def test_a_dry_run_lane_records_the_intended_outcome():
    port = Port({TARGET: TIP, "hv/base": BASE_TIP}, {(BASE_TIP, TIP)})
    c = _classify(_row(target_branch="hv/base", head_branch="hv/child"), port)
    assert c["inputs"]["apply"] is False
    assert "intended" in c["outcome"] and TARGET in c["outcome"]["intended"]


# ---- the runner: classification replaces the silent skip, one question per head ----------------


def _prepare(path, *, inputs, entered=NOW - 7200):
    conn = sqlite3.connect(path)
    try:
        conn.executescript(DDL)
        conn.execute("ALTER TABLE lifecycle ADD COLUMN inputs_json TEXT")
        merge_lanes.sync_lanes(conn, {LANE.name: LANE}, mode="live")
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, inputs_json, updated_at) "
            "VALUES ('j1', 'merge_ready', ?, ?, ?, ?)",
            (entered, inputs.pop("target_branch"), json.dumps(inputs), NOW),
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS lifecycle_repo (job_id TEXT PRIMARY KEY, repo TEXT NOT NULL, updated_at REAL NOT NULL)"
        )
        conn.execute("INSERT INTO lifecycle_repo VALUES ('j1', ?, ?)", (LANE.name, NOW))
        conn.commit()
    finally:
        conn.close()


def _decide(path, *, record=False):
    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            rows = await runner.lifecycle_rows(conn)
            decisions, _ = await runner.decide_merge_lanes(conn, rows, now=NOW)
            if record:
                await conn.execute(
                    "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, heartbeat_at, "
                    "updated_at) VALUES ('merge_train', 'dry_run', 0, 0, ?, ?) ON CONFLICT(loop) DO NOTHING",
                    (NOW, NOW),
                )
                await conn.commit()
                await runner.record_decisions(conn, "merge_train", decisions, now=NOW)
            return decisions

    return asyncio.run(work())


@pytest.fixture()
def port():
    p = Port({TARGET: TIP})
    live_mergetrain.set_port(p)
    target_mismatch.clear_cache()
    yield p
    live_mergetrain.set_port(None)
    target_mismatch.clear_cache()


def _inputs(**over):
    base = {
        "kind": "followup:build:zeroclaw",
        "head_branch": "followup/port74-stale-v73rc2-verification-20261103",
        "target_branch": "followup/port74-stale-v73rc2-verification-20261103",
        "head_sha": HEAD,
        "final_verdict": "approve",
    }
    base.update(over)
    return base


GONE = "hv/gone-base"


def test_the_live_row_asks_once_and_then_stays_quiet(tmp_path, port):
    path = str(tmp_path / "cp.db")
    _prepare(path, inputs=_inputs(target_branch=GONE))
    first = [d for d in _decide(path, record=True) if d["job_id"] == "j1"]
    assert [(d["rule"], d["action"]) for d in first] == [(target_mismatch.RULE_ASK, "ask_human")]
    again = [d for d in _decide(path) if d["job_id"] == "j1"]
    assert again == [], "the recorded question stays the latest decision; no hourly re-ask"


def test_a_new_head_may_ask_again(tmp_path, port):
    path = str(tmp_path / "cp.db")
    _prepare(path, inputs=_inputs(target_branch=GONE))
    _decide(path, record=True)
    conn = sqlite3.connect(path)
    conn.execute(
        "UPDATE lifecycle SET inputs_json = ? WHERE job_id = 'j1'",
        (json.dumps(_inputs(target_branch=GONE, head_sha="9" * 40)),),
    )
    conn.commit()
    conn.close()
    again = [d for d in _decide(path) if d["job_id"] == "j1"]
    assert [d["action"] for d in again] == ["ask_human"]


def test_a_row_before_escalate_at_waits(tmp_path, port):
    path = str(tmp_path / "cp.db")
    _prepare(path, inputs=_inputs(target_branch=GONE), entered=NOW - 60)
    out = [d for d in _decide(path) if d["job_id"] == "j1"]
    assert [(d["rule"], d["action"]) for d in out] == [("target_mismatch:ask_pending", "wait")]


# ---- the live handler: one refresh onto the lane target ----------------------------------------


class Client:
    actor_urn = "urn:test"

    def __init__(self):
        self.jobs = []

    def submit_job(self, spec):
        self.jobs.append(spec)
        return {"id": "new"}


def _entry(apply=True):
    return {
        "job_id": "j1",
        "action": target_mismatch.ACT_RETARGET,
        "inputs": {"repo": "graeae-hive", "apply": apply},
        "outcome": {"target": "deploy/integrate-20261017"},
    }


def test_the_retarget_handler_submits_one_refresh_onto_the_lane_target(port):
    port.tips["deploy/integrate-20261017"] = TIP
    client = Client()
    row = {"head_branch": "hv/child", "head_sha": HEAD}
    out = asyncio.run(live_mergetrain.retarget(client, _entry(), row))
    assert out["refresh_submitted"] is True
    assert len(client.jobs) == 1
    assert client.jobs[0]["base_branch"] == "deploy/integrate-20261017"
    assert client.jobs[0]["head_branch"] == "hv/child"


def test_the_retarget_handler_refuses_a_dry_run_lane(port):
    client = Client()
    with pytest.raises(live_registry.Refused, match="lane_not_applied"):
        asyncio.run(live_mergetrain.retarget(client, _entry(apply=False), {"head_branch": "hv/child"}))
    assert client.jobs == []


def test_the_retarget_handler_is_registered():
    assert live_registry.handler_for("merge_train", target_mismatch.ACT_RETARGET) is live_mergetrain.retarget
