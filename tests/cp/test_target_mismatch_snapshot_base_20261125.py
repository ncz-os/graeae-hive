"""A row based on a SNAPSHOT of the lane target is the lane target (operator 2026-11-25).

Live, ``GET /v1/cp/lanes`` 2026-11-25 16:00Z: 105 of 162 open merge-train rows sat in
``target_mismatch`` on bases such as ``hv/lb-payload-start-20261123`` ("base ... is not
the lane target img/r3-20261120", cix-installer 38, graeae-hive 36, ...).  Those bases
are snapshot branches cut FROM the lane target on purpose (submitters never base a job
on the default or deploy line), not stacked branches: the classifier treated them like a
stacked base and asked a human or queued a ``[refresh]`` per row.

Now ``classify`` answers ``target_mismatch:snapshot_base`` -> the SAME compare-and-set
retarget the clean-rebase rule uses (``rebase_onto_target`` moves the row's
``target_branch`` onto the lane target, no authoring job); the ordinary merge path then
decides.  What must NOT change:

* a snapshot whose tip is NOT in the lane target (cut from another line) keeps the
  stacked path;
* a non-snapshot stacked base keeps the stacked path;
* ``deploy/*`` bases (``deploy/integrate-20261017``) are never snapshots;
* a dry_run lane records the intended decision only.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3

import pytest

from hive.cp import live_mergetrain, live_rebase, live_registry, merge_lanes, runner, target_mismatch
from hive.cp.lifecycle import DDL

NOW = 1_800_000_000.0
TARGET = "img/r3-20261120"
TIP = "t" * 40
HEAD = "h" * 40
SNAPSHOT = "hv/lb-payload-start-20261123"
SNAPSHOT_TIP = "s" * 40
OTHER_TIP = "o" * 40
LANE = merge_lanes.Lane("graeae-hive", TARGET, (TARGET,), repo_class="hive", apply=True)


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
        self.calls.append(("is_ancestor", ancestor, descendant))
        return (ancestor, descendant) in self.ancestors

    def merge_clean(self, repo, target_sha, head_sha):
        raise AssertionError("a snapshot base never needs a merge-tree read")

    def merge_base(self, repo, left, right):
        """A stacked head contains its base: merge-base(base, head) is the base unless a test says otherwise."""
        if self.down:
            raise live_mergetrain.PortUnavailable("no host")
        return self.bases.get((left, right), left)

def _row(**over):
    row = {
        "job_id": "01a2a000-0000-7000-8000-000000000001",
        "repo": "graeae-hive",
        "state": "merge_ready",
        "kind": "followup:build:zeroclaw",
        "head_branch": "hv/lb-payload",
        "target_branch": SNAPSHOT,
        "head_sha": HEAD,
        "entered_at": NOW - 600,
    }
    row.update(over)
    return row


def _classify(row, port, *, lane=LANE, now=NOW, escalate_at=NOW + 3000):
    return target_mismatch.classify(row, lane, port, now=now, escalate_at=escalate_at)


def _snapshot_port(**over):
    tips = {TARGET: TIP, SNAPSHOT: SNAPSHOT_TIP}
    tips.update(over.pop("tips", {}))
    ancestors = {(SNAPSHOT_TIP, TIP)}
    ancestors.update(over.pop("ancestors", ()))
    return Port(tips, ancestors, **over)


# ---- the name rule -------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name, expected",
    [
        ("hv/lb-payload-start-20261123", True),
        ("hv/lb-payload-base-20261120", True),
        ("hv/x-start-20260101", True),
        ("deploy/integrate-20261017", False),
        ("rollout/r3-20261120", False),
        ("deployment/x-start-20260101", False),
        ("hv/lb-payload", False),
        ("hv/lb-payload-start-2026", False),
        ("hv/lb-payload-start-20261301", True),  # the shape is a name contract, not a calendar
        ("hv/base", False),
        ("", False),
    ],
)
def test_is_snapshot_branch_reads_the_name_only(name, expected):
    assert target_mismatch.is_snapshot_branch(name) is expected


def test_snapshot_suffixes_are_configurable_and_a_bad_value_keeps_the_defaults():
    assert target_mismatch.snapshot_suffixes({}) == target_mismatch._DEFAULT_SNAPSHOT_SUFFIXES
    custom = target_mismatch.snapshot_suffixes({target_mismatch.SNAPSHOT_SUFFIXES_ENV: r"-cut-\d{6}"})
    assert custom == (r"-cut-\d{6}",)
    assert target_mismatch.is_snapshot_branch("hv/topic-cut-202611", custom) is True
    assert target_mismatch.is_snapshot_branch("hv/topic-start-20261123", custom) is False
    # an empty configured list falls back to the defaults rather than matching nothing
    assert target_mismatch.snapshot_suffixes({target_mismatch.SNAPSHOT_SUFFIXES_ENV: " , "}) == (
        target_mismatch._DEFAULT_SNAPSHOT_SUFFIXES
    )
    # a pattern that does not compile never matches, and never breaks the others
    assert target_mismatch.is_snapshot_branch("hv/topic-cut-202611", (r"-cut-(\d{6}",)) is False
    assert target_mismatch.is_snapshot_branch("hv/topic-base-20261123", (r"-cut-(\d{6}", r"-base-\d{8}")) is True


def test_a_configured_list_with_no_usable_pattern_keeps_the_defaults():
    """A typo must never silently stop ordinary snapshot branches being recognised."""
    env = target_mismatch.SNAPSHOT_SUFFIXES_ENV
    for bad in (r"-cut-(\d{6}", r"-start-(\d{8},-base-(\d{8}", "*", r"(?P<x>a)(?P<x>b)"):
        assert target_mismatch.snapshot_suffixes({env: bad}) == (target_mismatch._DEFAULT_SNAPSHOT_SUFFIXES), bad
        assert target_mismatch.is_snapshot_branch(SNAPSHOT, target_mismatch.snapshot_suffixes({env: bad})) is True
    # an unreadable (non-text) value is the empty case: the defaults
    assert target_mismatch.snapshot_suffixes({env: None}) == (target_mismatch._DEFAULT_SNAPSHOT_SUFFIXES)
    # a mixed list keeps only what compiles, so the defaults never mask a usable custom pattern
    mixed = target_mismatch.snapshot_suffixes({env: r"-cut-(\d{6},-cut-\d{6}"})
    assert mixed == (r"-cut-\d{6}",)


def test_only_invalid_patterns_configured_still_recognise_a_snapshot(monkeypatch):
    """The classifier keeps the snapshot rule, instead of falling back to the stacked path."""
    monkeypatch.setenv(target_mismatch.SNAPSHOT_SUFFIXES_ENV, r"-cut-(\d{6}")
    c = _classify(_row(), _snapshot_port())
    assert (c["rule"], c["action"]) == (target_mismatch.RULE_SNAPSHOT_BASE, target_mismatch.ACT_REBASE)


def test_snapshot_base_kill_switch(monkeypatch):
    assert target_mismatch.snapshot_base_enabled({}) is True
    for off in ("off", "0", "false", "no", "OFF"):
        assert target_mismatch.snapshot_base_enabled({target_mismatch.SNAPSHOT_BASE_ENV: off}) is False


# ---- the decision --------------------------------------------------------------------------------


def test_a_snapshot_of_the_target_is_retargeted_with_no_refresh_job():
    port = _snapshot_port()
    c = _classify(_row(), port)
    assert c["rule"] == target_mismatch.RULE_SNAPSHOT_BASE == "target_mismatch:snapshot_base"
    assert c["action"] == target_mismatch.ACT_REBASE == "rebase_onto_target"
    assert c["tier"] == "automatic"
    assert c["outcome"]["target"] == TARGET
    assert c["outcome"]["rebase_onto"] == TARGET
    assert c["outcome"]["target_tip"] == TIP
    assert c["outcome"]["previous_base"] == SNAPSHOT
    assert c["outcome"]["snapshot_base"] == SNAPSHOT
    assert "refresh" not in c["outcome"], "a snapshot needs no authoring job"
    assert c["outcome"].get("dry_run_lane") is None, "an applied lane moves the row itself"


def test_the_snapshot_rule_reads_the_base_tip_and_only_ancestry():
    port = _snapshot_port()
    _classify(_row(), port)
    assert port.calls.count(("is_ancestor", SNAPSHOT_TIP, TIP)) == 1
    assert port.calls.count(("current", SNAPSHOT)) == 1


def test_a_snapshot_not_in_the_target_keeps_the_stacked_path():
    # the name looks like a snapshot, but it was cut from another line: today's behaviour
    port = Port({TARGET: TIP, SNAPSHOT: OTHER_TIP})
    held = _classify(_row(), port)
    assert held["rule"] == f"stacked_on_unmerged_{SNAPSHOT}"
    assert held["action"] == "wait"
    expired = _classify(_row(entered_at=NOW - target_mismatch.HOLD_MAX_S - 1), port, escalate_at=NOW - 1)
    assert (expired["rule"], expired["action"]) == (target_mismatch.RULE_REBASE_ONTO, target_mismatch.ACT_REBASE_ONTO)


def test_the_opening_example_is_the_snapshot_rule():
    """The live row: base ``hv/lb-payload-start-20261123`` on ``img/r3-20261120``."""
    c = _classify(_row(repo="cix-installer"), _snapshot_port())
    assert (c["rule"], c["action"]) == (target_mismatch.RULE_SNAPSHOT_BASE, target_mismatch.ACT_REBASE)
    assert SNAPSHOT in c["outcome"]["reason"] and TARGET in c["outcome"]["reason"]


def test_a_non_snapshot_stacked_base_is_unchanged():
    # base merged into the target: the existing one-[refresh] retarget, not the snapshot move
    port = Port({TARGET: TIP, "hv/base": OTHER_TIP}, {(OTHER_TIP, TIP)})
    c = _classify(_row(target_branch="hv/base"), port)
    assert (c["rule"], c["action"]) == (target_mismatch.RULE_BASE_MERGED, target_mismatch.ACT_RETARGET)
    assert c["outcome"]["refresh"] is True
    # base not merged: the hold, then the one question
    unmerged = Port({TARGET: TIP, "hv/base": OTHER_TIP})
    held = _classify(_row(target_branch="hv/base"), unmerged)
    assert held["rule"] == "stacked_on_unmerged_hv/base"


@pytest.mark.parametrize("base", ["deploy/integrate-20261017", "deploy/hive-canary-20261017", "rollout/r3-20261120"])
def test_deploy_and_rollout_bases_are_never_snapshots(base):
    # even when the ref is contained in the target, a deploy/rollout line is never moved by this rule
    port = Port({TARGET: TIP, base: OTHER_TIP}, {(OTHER_TIP, TIP)})
    c = _classify(_row(target_branch=base), port)
    assert c["rule"] != target_mismatch.RULE_SNAPSHOT_BASE
    assert c["rule"] == target_mismatch.RULE_BASE_MERGED


def test_a_snapshot_with_a_configured_suffix_pattern_is_recognised(monkeypatch):
    monkeypatch.setenv(target_mismatch.SNAPSHOT_SUFFIXES_ENV, r"-start-\d{8},-cut-\d{6}")
    port = Port({TARGET: TIP, "hv/topic-cut-202611": OTHER_TIP}, {(OTHER_TIP, TIP)})
    c = _classify(_row(target_branch="hv/topic-cut-202611"), port)
    assert c["rule"] == target_mismatch.RULE_SNAPSHOT_BASE


def test_a_snapshot_base_with_the_rule_off_keeps_the_stacked_path(monkeypatch):
    monkeypatch.setenv(target_mismatch.SNAPSHOT_BASE_ENV, "off")
    port = _snapshot_port()
    c = _classify(_row(), port)
    # the tip is in the target, so the pre-existing base_merged path answers (as before 2026-11-25)
    assert c["rule"] == target_mismatch.RULE_BASE_MERGED
    assert c["outcome"]["refresh"] is True


def test_a_dry_run_lane_records_the_intended_decision_only():
    dry = merge_lanes.Lane(LANE.name, TARGET, (TARGET,), repo_class="hive", apply=False)
    c = _classify(_row(), _snapshot_port(), lane=dry)
    assert c["inputs"]["apply"] is False
    assert (c["rule"], c["action"]) == (target_mismatch.RULE_SNAPSHOT_BASE, target_mismatch.ACT_REBASE)
    assert c["outcome"]["dry_run_lane"] is True
    assert c["outcome"]["intended"] == f"move the row onto {TARGET}; the merge path then merges it"


# ---- the live handler: the same compare-and-set the clean rebase uses ---------------------------


class _Client:
    def __init__(self):
        self.jobs = []

    def submit_job(self, spec):  # pragma: no cover - a snapshot submits nothing
        self.jobs.append(spec)
        return {"id": "new"}


def _entry(*, apply=True, snapshot=True):
    outcome = {"target": TARGET, "rebase_onto": TARGET, "previous_base": SNAPSHOT}
    if snapshot:
        outcome["snapshot_base"] = SNAPSHOT
    return {
        "job_id": "j1",
        "action": target_mismatch.ACT_REBASE,
        "inputs": {"repo": "graeae-hive", "apply": apply, "base_branch": SNAPSHOT, "head_sha": HEAD},
        "outcome": outcome,
    }


def test_the_handler_moves_a_snapshot_row_onto_the_target_without_a_merge_read(monkeypatch):
    port = _snapshot_port()
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    client = _Client()
    row = {"head_branch": "hv/lb-payload", "head_sha": HEAD, "target_branch": SNAPSHOT}
    out = asyncio.run(live_rebase.rebase_onto_target(client, _entry(), row))
    assert out["ok"] is True
    assert out["rebased_onto"] == TARGET
    assert out["previous_base"] == SNAPSHOT
    assert out["snapshot_base"] == SNAPSHOT and out["snapshot_contained"] is True
    assert client.jobs == [], "no authoring job"


def test_the_handler_refuses_a_snapshot_that_left_the_target(monkeypatch):
    port = Port({TARGET: TIP, SNAPSHOT: OTHER_TIP})  # rewritten line: no longer contained
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    with pytest.raises(live_registry.Refused, match="snapshot_not_contained"):
        asyncio.run(live_rebase.rebase_onto_target(_Client(), _entry(), {"head_sha": HEAD, "target_branch": SNAPSHOT}))


def test_the_handler_refuses_a_vanished_snapshot(monkeypatch):
    port = Port({TARGET: TIP})
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    with pytest.raises(live_registry.Refused, match="snapshot_unreadable"):
        asyncio.run(live_rebase.rebase_onto_target(_Client(), _entry(), {"head_sha": HEAD, "target_branch": SNAPSHOT}))


def test_the_handler_refuses_when_the_row_base_moved_off_the_snapshot(monkeypatch):
    """The row's base changed between classification and execution: the CAS must not land an unvalidated base."""
    port = _snapshot_port()
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    other = "deploy/integrate-20261017"
    with pytest.raises(live_registry.Refused, match="snapshot_base_changed"):
        asyncio.run(
            live_rebase.rebase_onto_target(_Client(), _entry(), {"head_sha": HEAD, "target_branch": other})
        )


def test_the_handler_refuses_when_the_decision_base_moved_off_the_snapshot(monkeypatch):
    """The decision's own base input disagreeing with the snapshot it validates is refused, too."""
    port = _snapshot_port()
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    entry = _entry()
    entry["inputs"] = {**entry["inputs"], "base_branch": "hv/some-other-base"}
    with pytest.raises(live_registry.Refused, match="snapshot_base_changed"):
        asyncio.run(live_rebase.rebase_onto_target(_Client(), entry, {"head_sha": HEAD, "target_branch": SNAPSHOT}))


def test_the_handler_refuses_a_dry_run_lane_and_the_kill_switch(monkeypatch):
    port = _snapshot_port()
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    with pytest.raises(live_registry.Refused, match="lane_not_applied"):
        asyncio.run(live_rebase.rebase_onto_target(_Client(), _entry(apply=False), {"head_sha": HEAD}))
    monkeypatch.setenv(target_mismatch.SNAPSHOT_BASE_ENV, "off")
    with pytest.raises(live_registry.Refused, match="snapshot_base_off"):
        asyncio.run(live_rebase.rebase_onto_target(_Client(), _entry(), {"head_sha": HEAD}))


def test_the_snapshot_kill_switch_does_not_ride_the_clean_rebase_switch(monkeypatch):
    """The two rules have independent switches: the clean-rebase one never gates a snapshot."""
    port = _snapshot_port()
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    monkeypatch.setenv(target_mismatch.REBASE_CLEAN_ENV, "off")
    monkeypatch.delenv(target_mismatch.SNAPSHOT_BASE_ENV, raising=False)
    client = _Client()
    answer = asyncio.run(
        live_rebase.rebase_onto_target(client, _entry(), {"head_sha": HEAD, "target_branch": SNAPSHOT})
    )
    assert answer["ok"] is True
    assert answer["rebased_onto"] == TARGET
    assert answer["snapshot_base"] == SNAPSHOT and answer["snapshot_contained"] is True
    assert client.jobs == [], "no authoring job"


def test_a_clean_rebase_entry_still_needs_the_clean_rebase_switch(monkeypatch):
    """Without a snapshot the entry is the clean-rebase rule and its own switch governs it."""
    port = _snapshot_port()
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    monkeypatch.setenv(target_mismatch.REBASE_CLEAN_ENV, "off")
    with pytest.raises(live_registry.Refused, match="rebase_clean_off"):
        asyncio.run(
            live_rebase.rebase_onto_target(
                _Client(), _entry(snapshot=False), {"head_sha": HEAD, "target_branch": SNAPSHOT}
            )
        )


def test_both_switches_off_still_refuses_a_snapshot_on_its_own_switch(monkeypatch):
    port = _snapshot_port()
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    monkeypatch.setenv(target_mismatch.REBASE_CLEAN_ENV, "off")
    monkeypatch.setenv(target_mismatch.SNAPSHOT_BASE_ENV, "off")
    with pytest.raises(live_registry.Refused, match="snapshot_base_off"):
        asyncio.run(live_rebase.rebase_onto_target(_Client(), _entry(), {"head_sha": HEAD}))


def test_the_snapshot_entry_rides_the_same_compare_and_set_as_the_clean_rebase(tmp_path):
    """decide -> live handler -> apply_rebased moves ``target_branch`` onto the target, once."""
    port = _snapshot_port()
    live_mergetrain.set_port(port)
    target_mismatch.clear_cache()
    try:
        decision = _classify(_row(), port)
        answer = asyncio.run(live_rebase.rebase_onto_target(_Client(), decision, _row()))
    finally:
        live_mergetrain.set_port(None)
        target_mismatch.clear_cache()
    assert (decision["rule"], decision["action"]) == (target_mismatch.RULE_SNAPSHOT_BASE, live_rebase.ACT_REBASE)
    entry = {**decision, "outcome": {**decision["outcome"], "executed": True, "response": answer}}

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, updated_at) "
                "VALUES ('j1', 'merge_ready', ?, ?, ?)",
                (NOW, SNAPSHOT, NOW),
            )
            await conn.execute(
                "INSERT INTO decisions (job_id, loop, action, mode, rule, tier, inputs_json, outcome_json, "
                "created_at) VALUES ('j1', 'merge_train', ?, 'live', ?, ?, ?, ?, ?)",
                (decision["action"], decision["rule"], decision["tier"], "{}", json.dumps(entry["outcome"]), NOW),
            )
            await conn.commit()
            first = await live_rebase.apply_rebased(conn, now=NOW)
            second = await live_rebase.apply_rebased(conn, now=NOW + 60)
            cursor = await conn.execute("SELECT target_branch FROM lifecycle WHERE job_id = 'j1'")
            return first, second, (await cursor.fetchone())[0]

    first, second, final = asyncio.run(work())
    assert first == {"moved": ["j1"], "unchanged": 0}
    assert second == {"moved": [], "unchanged": 1}, "the compare-and-set lands once; the old base no longer matches"
    assert final == TARGET


# ---- the runner: the row reaches the train as a snapshot retarget, not a question ----------------


def test_the_runner_classifies_a_snapshot_row_as_a_retarget(tmp_path, monkeypatch):
    port = _snapshot_port()
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    target_mismatch.clear_cache()
    path = tmp_path / "cp.db"
    conn = sqlite3.connect(path)
    try:
        conn.executescript(DDL)
        conn.execute("ALTER TABLE lifecycle ADD COLUMN inputs_json TEXT")
        merge_lanes.sync_lanes(conn, {LANE.name: LANE}, mode="live")
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, inputs_json, updated_at) "
            "VALUES ('j1', 'merge_ready', ?, ?, ?, ?)",
            (NOW - 60, SNAPSHOT, json.dumps({"head_branch": "hv/lb-payload", "head_sha": HEAD}), NOW),
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS lifecycle_repo (job_id TEXT PRIMARY KEY, repo TEXT NOT NULL, "
            "updated_at REAL NOT NULL)"
        )
        conn.execute("INSERT INTO lifecycle_repo VALUES ('j1', ?, ?)", (LANE.name, NOW))
        conn.commit()
    finally:
        conn.close()
    try:

        async def work():
            async with runner.sqlite_connection(str(path)) as conn:
                await runner.ensure_schema(conn)
                rows = await runner.lifecycle_rows(conn)
                decisions, _ = await runner.decide_merge_lanes(conn, rows, now=NOW)
                return decisions

        decisions = asyncio.run(work())
    finally:
        live_mergetrain.set_port(None)
        target_mismatch.clear_cache()
    mine = [d for d in decisions if d["job_id"] == "j1"]
    assert [(d["rule"], d["action"]) for d in mine] == [
        (target_mismatch.RULE_SNAPSHOT_BASE, target_mismatch.ACT_REBASE)
    ], "a snapshot base is decided (moved onto the target), never asked about"
