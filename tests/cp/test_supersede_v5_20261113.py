# ruff: noqa: F811  (the shared fixtures are imported by name and used as arguments)
"""Lane B's re-review of v4 (REVISE: one HIGH of the self-target family, five lows).

HIGH: an owner or sibling peer must have the SAME target as the row, must not be a self-target row and must not be
the row's fix-round child (or parent): otherwise the parent was closed ``on_branch_tip`` for a child that is parked
``supersede_self_target`` and can never merge, and the reviewer's fix-round settlement then cancelled the child for
its parent too -- both rows gone. LOW 1: a target with revision syntax (``hv/x~0``, ``hv/x^{}``) resolves to the
row's own tip. LOW 2: the ghost probe has a wall-clock budget. LOW 3: the pass reads the lanes through the input
journal, so the tick replays. LOW 4: classified rows keep their age limits (but are not refreshed onto a target that
is missing, invalid or their own branch). LOW 5: the no-own-head path honours the undo marker and acts at the own head.
"""

from __future__ import annotations

import asyncio
import dataclasses

import pytest
from test_supersede_20261113 import (  # noqa: F401  (the fixtures are used by name)
    HOUR,
    NOW,
    _clean,
    _ctx,
    _pick,
    _row,
    _superseded_pair,
    _template,
    fx,
    on,
)

from hive.cp import closure_sweep, decision_inputs, ghost_rows, runner, supersede

REAL_LOAD_LANES = runner._load_lanes
REAL_LOAD_LANES_RECORDED = runner._load_lanes_recorded


# ---------------------------------------------------------------------------
# HIGH -- an owner / peer must not be a self-target row or the row's own fix-round child
# ---------------------------------------------------------------------------


def _fix_round_branch(fx):
    """P delivered h1 on hv/fr; its fix round (a child, base == head == hv/fr) pushed the tip on the same branch."""
    fx.branch("hv/fr", fx.base)
    h1 = fx.commit({"a.txt": "2\n"}, "P's delivery")
    tip = fx.commit({"b.txt": "2\n"}, "the fix round's commit")
    fx.push("hv/fr")
    return h1, tip


def _parent_and_child(h1, tip, *, child_target="hv/fr", parent_state="review_changes_requested"):
    parent = _row("P", head=h1, branch="hv/fr", state=parent_state, age=20 * HOUR, delivered=NOW - 20 * HOUR)
    child = _row(
        "C",
        head=tip,
        branch="hv/fr",
        age=HOUR,
        delivered=NOW - HOUR,
        target_branch=child_target,
        parent_job_id="P",
    )
    return parent, child


class TestFixRoundPairStaysOpen:
    @pytest.mark.parametrize("parent_state", ["review_changes_requested", "awaiting_review"])
    def test_the_parent_is_not_closed_for_a_child_parked_as_self_target(self, fx, parent_state):
        h1, tip = _fix_round_branch(fx)
        parent, child = _parent_and_child(h1, tip, parent_state=parent_state)
        ctx = _ctx(fx, lane_targets={"proj": ("main", "hv/*")})
        decisions, summary = supersede.decide([parent, child], ctx)
        assert [d for d in decisions if d.action == supersede.ACT_CLOSE] == []
        assert {d.job_id: d.rule for d in decisions}["C"] == supersede.RULE_SELF_TARGET
        assert summary["closed"] == 0

    def test_a_child_with_another_target_is_still_the_rows_fix_round_child(self, fx):
        h1, tip = _fix_round_branch(fx)
        parent, child = _parent_and_child(h1, tip, child_target="main")
        decisions, _ = supersede.decide([parent, child], _ctx(fx))
        assert [d for d in decisions if d.action == supersede.ACT_CLOSE] == []

    def test_a_grandchild_along_the_parent_chain_is_related_too(self, fx):
        h1, tip = _fix_round_branch(fx)
        parent, child = _parent_and_child(h1, tip, child_target="main")
        child["parent_job_id"] = "mid"
        middle = _row("mid", head="e" * 40, branch="hv/other", state="awaiting_review", parent_job_id="P")
        decisions, _ = supersede.decide([parent, child, middle], _ctx(fx))
        assert [d for d in decisions if d.action == supersede.ACT_CLOSE and d.job_id == "P"] == []

    def test_an_unrelated_second_row_on_the_branch_still_closes_it(self, fx):
        h1, tip = _fix_round_branch(fx)
        parent = _row("P", head=h1, branch="hv/fr", state="review_changes_requested", age=20 * HOUR)
        other = _row("Q", head=tip, branch="hv/fr", age=HOUR, delivered=NOW - HOUR)  # target main, no parent link
        closes = [d for d in supersede.decide([parent, other], _ctx(fx))[0] if d.action == supersede.ACT_CLOSE]
        assert [(d.job_id, d.effect.evidence["kind"], d.effect.evidence["superseded_by"]) for d in closes] == [
            ("P", "on_branch_tip", "Q")
        ]

    def test_an_owner_with_a_different_target_does_not_supersede(self, fx):
        h1, tip = _fix_round_branch(fx)
        fx.branch("release/x", fx.base)
        fx.push("release/x")
        parent = _row("P", head=h1, branch="hv/fr", state="review_changes_requested", age=20 * HOUR)
        other = _row("Q", head=tip, branch="hv/fr", age=HOUR, delivered=NOW - HOUR, target_branch="release/x")
        decisions, _ = supersede.decide([parent, other], _ctx(fx, lane_targets={"proj": ("main", "release/x")}))
        assert [d for d in decisions if d.action == supersede.ACT_CLOSE and d.job_id == "P"] == []

    def test_a_self_target_sibling_is_not_a_peer(self, fx):
        fx.branch("hv/old", fx.base)
        old = fx.commit({"a.txt": "2\n"}, "old")
        fx.push("hv/old")
        fx.branch("hv/new", old)
        new = fx.commit({"b.txt": "2\n"}, "new")
        fx.push("hv/new")
        row = _row("old", head=old, branch="hv/old", delivered=NOW - 10 * HOUR)
        peer = _row("new", head=new, branch="hv/new", age=HOUR, delivered=NOW - HOUR, target_branch="hv/new")
        decisions, _ = supersede.decide([row, peer], _ctx(fx, lane_targets={"proj": ("main", "hv/*")}))
        assert [d for d in decisions if d.action == supersede.ACT_CLOSE] == []

    def test_end_to_end_with_the_lanes_of_a_real_merge_lanes_table(self, fx, on, monkeypatch, tmp_path):
        monkeypatch.setattr(runner, "_load_lanes", REAL_LOAD_LANES)
        monkeypatch.setattr(runner, "_load_lanes_recorded", REAL_LOAD_LANES_RECORDED)
        h1, tip = _fix_round_branch(fx)
        parent, child = _parent_and_child(h1, tip)
        proof = closure_sweep.git_proof_via(fx.port)

        async def work():
            async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
                await runner.ensure_schema(conn)
                await conn.execute(
                    "INSERT INTO merge_lanes (name, target, targets_json) VALUES ('proj', 'main', '[\"main\", \"hv/*\"]')"
                )
                await conn.commit()
                return await closure_sweep.decide(conn, [parent, child], now=NOW, git_proof=proof)

        entries, _ = asyncio.run(work())
        assert not [e for e in entries if e.get("action") in (supersede.ACT_CLOSE, supersede.ACT_CANCEL_CHILD)]
        assert [e["rule"] for e in entries if e.get("job_id") == "C"] == [supersede.RULE_SELF_TARGET]


# ---------------------------------------------------------------------------
# LOW 1 -- a target with revision syntax
# ---------------------------------------------------------------------------


class TestBadTarget:
    @pytest.mark.parametrize("target", ["hv/x~0", "hv/x^{}", "hv/x^", "hv/x@{0}", "hv/x:y", "hv/x..y", "hv/ x", "-x"])
    def test_a_revision_suffix_is_never_a_target(self, fx, target):
        fx.branch("hv/x", fx.base)
        a = fx.commit({"a.txt": "2\n"}, "a")
        tip = fx.commit({"z.txt": "later\n"}, "later")
        fx.push("hv/x")
        row = _row("r", head=tip, branch="hv/x", own_head_sha=a, target_branch=target, age=20 * HOUR)
        ctx = _ctx(fx, lane_targets={"proj": ("main", "hv/*")})  # a wildcard lane covering the head namespace
        decisions, summary = supersede.decide([row], ctx)
        assert [d for d in decisions if d.action == supersede.ACT_CLOSE] == []
        assert supersede.RULE_BAD_TARGET in [d.rule for d in decisions]
        assert summary["bad_target"] == 1 and summary["closed"] == 0 and summary["rederived"] == 0

    def test_git_does_resolve_such_a_target_to_the_rows_own_tip(self, fx):
        fx.branch("hv/x", fx.base)
        tip = fx.commit({"z.txt": "later\n"}, "later")
        fx.push("hv/x")
        assert fx.git().resolve(fx.REPO, "refs/heads/hv/x~0") == tip  # why it must be refused before git

    @pytest.mark.parametrize("name", ["main", "hv/x", "release-img/2026", "kb/sky1-wip", "feat/a.b"])
    def test_ordinary_branch_names_pass(self, name):
        assert supersede.bad_ref_name(name) is False

    @pytest.mark.parametrize("name", ["", "@", "a/", "/a", "a.lock", "a//b", "a/.b", "a/b.lock/c", "a\x01b", "a\\b"])
    def test_malformed_names_are_refused(self, name):
        assert supersede.bad_ref_name(name) is True


# ---------------------------------------------------------------------------
# LOW 2 -- the ghost probe has a wall-clock budget
# ---------------------------------------------------------------------------


class TestGhostProbeBudget:
    def _conn(self, n):
        rows = [(f"j{i}", "awaiting_review", float(i), "{}") for i in range(n)]

        class Conn:
            async def execute(self, sql, params=()):
                class Cursor:
                    def fetchall(self_inner):
                        return rows

                return Cursor()

        return Conn()

    def test_a_slow_bus_costs_the_pass_its_tail_not_the_tick_its_cadence(self):
        clock = {"now": 0.0}

        def probe(job_id):
            clock["now"] += 20.0  # every by-id read takes 20 s
            return 200, {"id": job_id}

        report, fetched = asyncio.run(
            ghost_rows.reconcile_absent_rows(
                self._conn(50),
                [{"id": "unrelated"}],
                now=NOW,
                probe=probe,
                probed={},
                budget_s=30.0,
                clock=lambda: clock["now"],
            )
        )
        assert report["probed"] == 2 and report["stopped"] == "time_budget"
        assert [f["id"] for f in fetched] == ["j0", "j1"], "what was read is kept"

    def test_a_fast_bus_is_unaffected(self):
        def probe(job_id):
            return 200, {"id": job_id}

        report, _ = asyncio.run(
            ghost_rows.reconcile_absent_rows(self._conn(50), [{"id": "u"}], now=NOW, probe=probe, probed={})
        )
        assert report["probed"] > 0
        assert report["stopped"] is None

    def test_the_budget_is_an_env_read_at_call_time(self, monkeypatch):
        clock = {"now": 0.0}

        def probe(job_id):
            clock["now"] += 5.0
            return 200, {"id": job_id}

        monkeypatch.setenv(ghost_rows.PROBE_BUDGET_ENV, "12")
        report, _ = asyncio.run(
            ghost_rows.reconcile_absent_rows(
                self._conn(20), [{"id": "u"}], now=NOW, probe=probe, probed={}, clock=lambda: clock["now"]
            )
        )
        assert report["probed"] == 3 and report["stopped"] == "time_budget"


# ---------------------------------------------------------------------------
# LOW 3 -- the lanes are read through the input journal, so the tick replays
# ---------------------------------------------------------------------------


def test_the_supersession_decision_replays_from_the_recorded_lanes(fx, on, monkeypatch, tmp_path):
    monkeypatch.setattr(runner, "_load_lanes", REAL_LOAD_LANES)
    monkeypatch.setattr(runner, "_load_lanes_recorded", REAL_LOAD_LANES_RECORDED)
    head = _superseded_pair(fx)
    rows = [_row("dup", head=head)]
    proof = closure_sweep.git_proof_via(fx.port)

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "live.db")) as live:
            await runner.ensure_schema(live)
            await live.execute(
                "INSERT INTO merge_lanes (name, target, targets_json) VALUES ('proj', 'main', '[\"main\"]')"
            )
            await live.commit()
            reads = decision_inputs.Reads()
            with decision_inputs.active(reads):
                recorded, _ = await closure_sweep.decide(live, rows, now=NOW, git_proof=proof)
        async with runner.sqlite_connection(str(tmp_path / "replay.db")) as bare:  # a store copy with NO lanes
            await runner.ensure_schema(bare)
            await bare.commit()
            played = decision_inputs.Reads(playback=reads.reads)
            with decision_inputs.active(played):
                replayed, _ = await closure_sweep.decide(bare, rows, now=NOW, git_proof=proof)
        return recorded, replayed, reads

    recorded, replayed, reads = asyncio.run(work())

    def effects(entries):
        return [(e.get("job_id"), e["rule"], e["action"]) for e in entries if e.get("job_id")]

    assert [r for r in reads.reads if r["source"] == decision_inputs.SOURCE_LANES], "the lanes were journalled"
    assert (
        effects(recorded)
        == effects(replayed)
        == [("dup", "closure_sweep:superseded:already_in_target", supersede.ACT_CLOSE)]
    )


# ---------------------------------------------------------------------------
# LOW 4 -- classified rows keep their age limits
# ---------------------------------------------------------------------------


def _classified(fx, kind, *, age, state="awaiting_review"):
    """A row of each classification: ``(row, ctx kwargs)``."""
    fx.branch("hv/real", fx.base)
    head = fx.commit({"z.txt": "unique\n"}, "real work")
    fx.push("hv/real")
    fx.branch("release/x", fx.base)
    fx.push("release/x")
    row = _row("r", head=head, branch="hv/real", age=age, state=state)
    lanes = {"proj": ("main",)}
    if kind == "self_target":
        row["target_branch"] = "hv/real"
    elif kind == "bad_target":
        row["target_branch"] = "hv/real~0"
    elif kind == "stale_target":
        row["target_branch"] = "hv/gone"
    elif kind == "not_lane":
        row["target_branch"] = "release/x"
    return row, {"lane_targets": lanes}


KINDS = ["self_target", "bad_target", "stale_target", "not_lane"]


class TestClassifiedRowsKeepTheirAgeLimits:
    @pytest.mark.parametrize("kind", KINDS)
    def test_review_escalation_still_applies(self, fx, kind):
        row, kw = _classified(fx, kind, age=2.5 * HOUR)
        decisions, summary = supersede.decide([row], _ctx(fx, pick=lambda r: _pick(r), **kw))
        actions = [d.action for d in decisions if d.action != "decided"]
        assert actions == [supersede.ACT_SUBMIT_REVIEW] and summary["review_escalated"] == 1

    @pytest.mark.parametrize("kind", KINDS)
    def test_the_merge_ready_classification_still_applies(self, fx, kind):
        row, kw = _classified(fx, kind, age=2 * HOUR, state="merge_ready")
        decisions, summary = supersede.decide([row], _ctx(fx, **kw))
        assert supersede.RULE_MERGE_BLOCKED in [d.rule for d in decisions] and summary["merge_blocked"]

    def test_a_row_on_a_target_that_is_not_a_lane_is_still_re_derived(self, fx):
        row, kw = _classified(fx, "not_lane", age=7 * HOUR)
        decisions, summary = supersede.decide([row], _ctx(fx, **kw))
        assert supersede.ACT_REFRESH in [d.action for d in decisions] and summary["rederived"] == 1

    @pytest.mark.parametrize("kind", ["self_target", "bad_target", "stale_target"])
    def test_no_refresh_onto_a_target_that_is_missing_invalid_or_its_own_branch(self, fx, kind):
        row, kw = _classified(fx, kind, age=7 * HOUR)
        decisions, summary = supersede.decide([row], _ctx(fx, pick=lambda r: _pick(r), **kw))
        assert supersede.ACT_REFRESH not in [d.action for d in decisions]
        assert summary["rederived"] == 0 and summary["base_stale"] == 0
        assert supersede.ACT_SUBMIT_REVIEW in [d.action for d in decisions], "the review is still asked for"


# ---------------------------------------------------------------------------
# LOW 5 -- the undo marker on the no-own-head path; actions at the own head
# ---------------------------------------------------------------------------


class TestNoOwnHeadPath:
    def _headless(self, fx, **extra):
        fx.branch("hv/real", fx.base)
        head = fx.commit({"z.txt": "unique\n"}, "real work")
        fx.push("hv/real")
        row = _row("r", head=head, branch="hv/real", age=2.5 * HOUR, **extra)
        del row["own_head_sha"]
        return row, head

    def test_an_undone_row_without_an_own_head_is_left_in_the_chain(self, fx):
        row, head = self._headless(fx, undone_at=NOW - 60)
        row["undone_head"] = head
        decisions, summary = supersede.decide([row], _ctx(fx, pick=lambda r: _pick(r)))
        assert supersede.RULE_UNDONE in [d.rule for d in decisions] and summary["undone"] == 1
        assert [d for d in decisions if d.action != "decided"] == []

    def test_an_action_names_the_rows_own_head_not_the_live_tip(self, fx):
        fx.branch("hv/real", fx.base)
        own = fx.commit({"z.txt": "own work\n"}, "own")
        tip = fx.commit({"y.txt": "later commit, maybe another job's\n"}, "tip")
        fx.push("hv/real")
        row = _row("r", head=tip, branch="hv/real", own_head_sha=own, age=7 * HOUR)
        decisions, _ = supersede.decide([row], _ctx(fx))
        [refresh] = [d for d in decisions if d.action == supersede.ACT_REFRESH]
        assert refresh.inputs["head_sha"] == own and refresh.row["own_head_sha"] == own
        review_row = {**row, "entered_at": NOW - 2.5 * HOUR}
        [review] = [
            d for d in supersede.decide([review_row], _ctx(fx, pick=lambda r: _pick(r)))[0] if d.action != "decided"
        ]
        assert review.effect.head == own


# ---------------------------------------------------------------------------
# INFO -- the in-memory follow-up set is bounded
# ---------------------------------------------------------------------------


def test_the_no_open_children_set_is_pruned_and_capped(fx):
    memo = supersede._NO_OPEN_CHILDREN
    memo.clear()
    memo["ancient"] = NOW - 2 * 86400
    for i in range(supersede.NO_CHILDREN_MAX + 500):
        memo[f"p{i}"] = NOW - 100 + i * 0.01
    ctx = dataclasses.replace(_ctx(fx), closed_by_supersession={"x": "already_in_target"}, children_of=lambda p: [])
    supersede.decide([], ctx)
    assert "ancient" not in memo and len(memo) <= supersede.NO_CHILDREN_MAX
    assert f"p{supersede.NO_CHILDREN_MAX + 499}" in memo, "the newest entries are the ones kept"
