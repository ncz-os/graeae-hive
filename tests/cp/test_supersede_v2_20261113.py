"""The supersession pass after the Opus attack review (REVISE, 2026-11-13): every finding gets its own failing test.

Real throwaway git repositories (the same fixtures as ``test_supersede_20261113``), a real sqlite bus for the
dependency findings, no network. HIGH: the proof cache replaying a dry run into ``on`` (H1), an unranked branch-tip
owner (H2), a close that cascades a cancel onto dependents of work that is proven in the target (H3). MEDIUM: the bus
trusting the caller's evidence (M4), proofs at the live branch tip instead of the row's own delivered head (M5), an
unranked sibling state set (M6), a close racing the merge train (M7). LOW: a hard time budget, the audit trail, the
surviving mutants, an explicit zero proof budget, and one lane-B predicate for the client and the bus.
"""

# ruff: noqa: F811  (the shared fixtures are imported by name and used as arguments)

from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest
from test_supersede_20261113 import (  # noqa: F401  (the fixtures are used by name)
    HOUR,
    NOW,
    Fx,
    LocalPort,
    _clean,
    _ctx,
    _FakeConn,
    _land_same_content,
    _pick,
    _row,
    _superseded_pair,
    _sweep,
    _template,
    _unique,
    fx,
    on,
)

from hive.cp import closure_sweep, supersede
from hive.cp.live_registry import Refused

os.environ.setdefault("HIVE_BACKEND", "sqlite")


def _pair_for_sibling(fx):
    """``old`` (head OLD) is covered by ``new`` (head NEW contains OLD); returns (old head, new head)."""
    fx.branch("hv/old", fx.base)
    old = fx.commit({"a.txt": "2\n"}, "old")
    fx.push("hv/old")
    fx.branch("hv/new", old)
    new = fx.commit({"b.txt": "2\n"}, "new")
    fx.push("hv/new")
    return old, new


# ---------------------------------------------------------------------------
# H1 -- the proof cache must not replay a dry run (or another state's verdict) into ``on``
# ---------------------------------------------------------------------------


class TestH1CacheKey:
    def test_a_dry_run_verdict_is_not_replayed_when_the_row_has_since_become_merge_ready(self, fx):
        old, new = _pair_for_sibling(fx)
        waiting = _row("old", head=old, branch="hv/old", age=3 * HOUR, delivered=NOW - 10 * HOUR)
        newer = _row("new", head=new, branch="hv/new", age=HOUR, delivered=NOW - HOUR)
        dry, _ = supersede.decide([waiting, newer], _ctx(fx, mode="dry_run"))
        assert [d.effect.evidence["would_action"] for d in dry] == [supersede.ACT_CLOSE]
        # tick 2, ``on``: the old row has meanwhile been approved; its sibling still awaits review
        approved = {**waiting, "state": "merge_ready"}
        on_tick, _ = supersede.decide([approved, newer], _ctx(fx, mode="on"))
        assert [d for d in on_tick if d.action == supersede.ACT_CLOSE] == []

    def test_a_sibling_that_changed_state_is_a_different_question(self, fx):
        old, new = _pair_for_sibling(fx)
        waiting = _row("old", head=old, branch="hv/old", state="merge_ready", age=3 * HOUR, delivered=NOW - 10 * HOUR)
        ready = _row("new", head=new, branch="hv/new", state="merge_ready", age=HOUR, delivered=NOW - HOUR)
        first, _ = supersede.decide([waiting, ready], _ctx(fx))
        assert [d.action for d in first if d.action != "decided"] == [supersede.ACT_CLOSE]
        demoted = {**ready, "state": "awaiting_review"}
        second, _ = supersede.decide([waiting, demoted], _ctx(fx))
        assert [d for d in second if d.action == supersede.ACT_CLOSE] == []

    def test_the_proof_cache_is_cleared_whenever_the_mode_changes(self, fx):
        head = _unique(fx)
        rows = [_row("real", head=head, age=HOUR)]
        _, first = supersede.decide(rows, _ctx(fx, mode="dry_run"))
        _, same = supersede.decide(rows, _ctx(fx, mode="dry_run"))
        assert first["cached"] == 0 and same["cached"] == 1
        _, switched = supersede.decide(rows, _ctx(fx, mode="on"))
        assert switched["cached"] == 0 and switched["proofs"] == 1
        _, back = supersede.decide(rows, _ctx(fx, mode="on"))
        assert back["cached"] == 1


# ---------------------------------------------------------------------------
# H2, M6 -- rank and the eligible sibling states
# ---------------------------------------------------------------------------


class TestH2M6Ranks:
    def _branch(self, fx):
        fx.branch("hv/m", fx.base)
        head = fx.commit({"a.txt": "2\n"}, "m1")
        tip = fx.commit({"b.txt": "2\n"}, "m2")
        fx.push("hv/m")
        return head, tip

    def test_an_approved_row_is_not_closed_on_the_branch_tip_of_a_row_still_awaiting_review(self, fx):
        head, tip = self._branch(fx)
        approved = _row("a", head=head, branch="hv/m", state="merge_ready")
        owner = _row("b", head=tip, branch="hv/m", age=HOUR)
        target = fx.sha("main")
        assert supersede.prove_branch_tip(fx.git(), fx.REPO, head, "hv/m", target, [owner], row=approved) is None
        decisions, _ = supersede.decide([approved, owner], _ctx(fx))
        assert [d for d in decisions if d.action == supersede.ACT_CLOSE and d.job_id == "a"] == []

    def test_an_owner_at_least_as_far_along_still_supersedes(self, fx):
        head, tip = self._branch(fx)
        approved = _row("a", head=head, branch="hv/m", state="merge_ready")
        owner = _row("b", head=tip, branch="hv/m", state="merge_ready", age=HOUR)
        proof = supersede.prove_branch_tip(fx.git(), fx.REPO, head, "hv/m", fx.sha("main"), [owner], row=approved)
        assert proof["kind"] == supersede.KIND_ON_BRANCH_TIP

    @pytest.mark.parametrize(
        "state", ["review_changes_requested", "needs_human", "blocked_infra", "checking", "stale_base"]
    )
    def test_a_sibling_in_a_state_outside_the_eligible_set_never_supersedes(self, fx, state):
        old, new = _pair_for_sibling(fx)
        row = _row("old", head=old, branch="hv/old", delivered=NOW - 10 * HOUR)
        sibling = _row("new", head=new, branch="hv/new", state=state, age=HOUR, delivered=NOW - HOUR)
        assert supersede.prove_newer_sibling(fx.git(), fx.REPO, row, [sibling], fx.sha("main")) is None

    @pytest.mark.parametrize("state", ["awaiting_review", "in_review", "stale_approval", "merge_ready"])
    def test_the_eligible_sibling_states_are_exactly_these(self, fx, state):
        assert state in supersede.SIBLING_STATES
        old, new = _pair_for_sibling(fx)
        row = _row("old", head=old, branch="hv/old", delivered=NOW - 10 * HOUR)
        sibling = _row("new", head=new, branch="hv/new", state=state, age=HOUR, delivered=NOW - HOUR)
        assert (
            supersede.prove_newer_sibling(fx.git(), fx.REPO, row, [sibling], fx.sha("main"))["kind"] == "newer_sibling"
        )

    def test_the_ranks_are_explicit(self):
        assert supersede.RANKS == {"awaiting_review": 1, "in_review": 1, "stale_approval": 2, "merge_ready": 3}
        assert set(supersede.SIBLING_STATES) == set(supersede.RANKS)

    def test_a_decide_pass_does_not_close_a_row_for_a_sibling_under_changes_requested(self, fx):
        old, new = _pair_for_sibling(fx)
        row = _row("old", head=old, branch="hv/old", delivered=NOW - 10 * HOUR)
        sibling = _row(
            "new", head=new, branch="hv/new", state="review_changes_requested", age=HOUR, delivered=NOW - HOUR
        )
        decisions, _ = supersede.decide([row, sibling], _ctx(fx))
        assert [d for d in decisions if d.action == supersede.ACT_CLOSE] == []


# ---------------------------------------------------------------------------
# M5 -- proofs are made at the row's own delivered head
# ---------------------------------------------------------------------------


class TestM5DeliveredHead:
    def test_the_lifecycle_row_keeps_the_jobs_own_head_beside_the_branch_tip(self, tmp_path, monkeypatch):
        from test_judged_head_review_20261109 import NOW as BUS_NOW
        from test_judged_head_review_20261109 import STALE, TIP
        from test_judged_head_review_20261109 import _row as bus_row

        from hive.cp import runner
        from hive.cp.merge_lanes import Lane

        async def work():
            async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
                await runner.ensure_schema(conn)
                await conn.commit()

                async def _load_lanes(_c):
                    return {"graeae-hive": Lane(name="graeae-hive", target="main", targets=("main",))}

                monkeypatch.setattr(runner, "_load_lanes", _load_lanes)
                monkeypatch.setattr(
                    runner, "_delivered_unmerged_sync", lambda checks, _now: {k: (True, TIP) for k in checks}
                )
                row = bus_row(
                    status="needs-review",
                    kind="build:zeroclaw",
                    head_sha=STALE,
                    result={"head_sha": STALE, "base_sha": "d" * 40, "commits": [{"sha": "e" * 40}]},
                )
                await runner.backfill_lifecycle(conn, [row], now=BUS_NOW)
                await conn.commit()
                return next(r for r in await runner.lifecycle_rows(conn) if r["job_id"] == "j1")

        facts = asyncio.run(work())
        assert facts["head_sha"] == TIP, "the newest delivered row of an unmerged branch is judged at the live tip"
        assert facts["own_head_sha"] == STALE, "the job's own recorded head is kept"

    def test_a_force_pushed_branch_is_not_proven_at_a_commit_that_is_not_the_rows_own_work(self, fx):
        # the row delivered c1; the branch name was reused and force-pushed to c2, whose content IS in main
        fx.branch("hv/reused", fx.base)
        own = fx.commit({"z.txt": "the row's own work\n"}, "own")
        fx.push("hv/reused")
        fx.branch("hv/reused", fx.base)
        reused = fx.commit({"a.txt": "2\n"}, "somebody else's work, now on the branch")
        fx.push("hv/reused")
        fx.branch("main", fx.base)
        fx.commit({"a.txt": "2\n"}, "main already has the other work")
        fx.push("main")
        row = _row("r", head=reused, branch="hv/reused", own_head_sha=own)
        decisions, summary = supersede.decide([row], _ctx(fx))
        [parked] = decisions
        assert parked.action == "decided" and parked.rule == supersede.RULE_HEAD_MISMATCH
        assert "not an ancestor" in parked.effect.reason and summary["unavailable"] == 1

    def test_the_proof_runs_at_the_own_head_when_it_is_inside_the_judged_tip(self, fx):
        fx.branch("hv/x", fx.base)
        own = fx.commit({"a.txt": "2\n"}, "own work")
        tip = fx.commit({"z.txt": "a later refresh\n"}, "later commit on the branch")
        fx.push("hv/x")
        fx.branch("main", fx.base)
        fx.commit({"a.txt": "2\n"}, "main landed the same change")
        fx.push("main")
        row = _row("r", head=tip, branch="hv/x", own_head_sha=own)
        [close], _ = supersede.decide([row], _ctx(fx))
        assert close.action == supersede.ACT_CLOSE
        assert close.effect.evidence["head_sha"] == own and close.effect.evidence["judged_head"] == tip

    def test_a_row_with_no_recorded_delivered_head_is_parked_not_proven(self, fx):
        head = _superseded_pair(fx)
        row = _row("dup", head=head)
        del row["own_head_sha"]
        decisions, _ = supersede.decide([row], _ctx(fx))
        [parked] = decisions
        assert parked.rule == supersede.RULE_HEAD_MISMATCH and "no recorded delivered head" in parked.effect.reason


# ---------------------------------------------------------------------------
# M7 -- a close never races the merge train
# ---------------------------------------------------------------------------


class TestM7MergeTrain:
    def test_a_row_the_merge_train_acted_on_inside_the_window_is_left_alone(self, fx):
        head = _superseded_pair(fx)
        fx.port.calls.clear()
        ctx = dataclasses.replace(_ctx(fx), merge_activity={"dup": NOW - 60})
        [parked], summary = supersede.decide([_row("dup", head=head, state="merge_ready")], ctx)
        assert parked.action == "decided" and parked.rule == supersede.RULE_MERGE_ACTIVE
        assert summary["merge_active"] == 1 and summary["closed"] == 0
        assert not [c for c in fx.port.calls if c[1] in ("merge-base", "diff", "merge-tree")]

    def test_an_old_merge_train_decision_does_not_hold_the_row(self, fx):
        head = _superseded_pair(fx)
        ctx = dataclasses.replace(_ctx(fx), merge_activity={"dup": NOW - 3 * HOUR})
        [close], _ = supersede.decide([_row("dup", head=head, state="merge_ready")], ctx)
        assert close.action == supersede.ACT_CLOSE

    def test_the_sweep_reads_the_trains_attempts_but_not_its_observations(self, fx, on, monkeypatch):
        from hive.cp import flow_state

        head = _superseded_pair(fx)

        async def decisions_of(conn, ids, *, now):
            return {
                "dup": [
                    {
                        "loop": "merge_train",
                        "action": "wait",
                        "mode": "dry_run",
                        "rule": "merge_train:merge",
                        "created_at": NOW - 10,
                    },
                    {"loop": "closure_sweep", "action": "decided", "mode": "live", "rule": "x", "created_at": NOW - 5},
                ],
                "busy": [
                    {
                        "loop": "merge_train",
                        "action": "merge",
                        "mode": "live",
                        "rule": "merge_train:merge",
                        "created_at": NOW - 30,
                    }
                ],
            }

        monkeypatch.setattr(flow_state, "read_job_decisions", decisions_of)
        rows = [
            _row("dup", head=head, state="merge_ready"),
            _row("busy", head=head, state="merge_ready", branch="hv/busy"),
        ]
        entries = _sweep(rows, fx.port)
        closes = [e["job_id"] for e in entries if e.get("action") == supersede.ACT_CLOSE]
        assert closes == ["dup"]
        busy = [e for e in entries if e.get("job_id") == "busy"]
        assert [e["rule"] for e in busy] == [supersede.RULE_MERGE_ACTIVE]

    def test_the_close_handler_refuses_when_the_target_moved_since_the_proof(self, fx, on, monkeypatch):
        from hive.cp import live_mergetrain

        head = _superseded_pair(fx)
        [close], _ = supersede.decide([_row("dup", head=head)], _ctx(fx))
        entry = close.as_entry()
        row = {"job_id": "dup", "repo": "proj", "status": "done", "head_branch": "hv/dup"}
        client = SimpleNamespace(reclassify=lambda *a, **k: {"ok": ["dup"]})
        tip = close.effect.evidence["target_tip"]
        monkeypatch.setattr(live_mergetrain, "get_port", lambda: SimpleNamespace(current=lambda repo, target: "f" * 40))
        with pytest.raises(Refused) as moved:
            closure_sweep.close_superseded_by_proof(client, entry, row)
        assert str(moved.value) == "target_moved"
        monkeypatch.setattr(live_mergetrain, "get_port", lambda: SimpleNamespace(current=lambda repo, target: tip))
        assert closure_sweep.close_superseded_by_proof(client, entry, row) == {"ok": ["dup"]}

    def test_an_unreadable_target_is_a_refusal_too(self, fx, on, monkeypatch):
        from hive.cp import live_mergetrain

        head = _superseded_pair(fx)
        [close], _ = supersede.decide([_row("dup", head=head)], _ctx(fx))

        def boom():
            raise live_mergetrain.PortUnavailable("no route")

        monkeypatch.setattr(live_mergetrain, "get_port", boom)
        row = {"job_id": "dup", "repo": "proj", "status": "done"}
        with pytest.raises(Refused):
            closure_sweep.close_superseded_by_proof(SimpleNamespace(), close.as_entry(), row)


# ---------------------------------------------------------------------------
# LOW -- the hard time budget, an explicit zero budget, the surviving mutants
# ---------------------------------------------------------------------------


class _SlowPort:
    """Wraps a port; every git call costs ``cost`` seconds on a fake clock."""

    def __init__(self, inner, clock, cost):
        self.inner, self.clock, self.cost = inner, clock, cost
        self.calls = inner.calls

    def run_git(self, repo, *args):
        self.clock.now += self.cost
        return self.inner.run_git(repo, *args)


class _Clock:
    now = 0.0

    def __call__(self):
        return self.now


class TestHardTimeBudget:
    def test_the_deadline_is_checked_between_the_git_calls_of_one_proof(self, fx):
        head = _superseded_pair(fx)
        clock = _Clock()
        ctx = _ctx(fx, time_budget_s=35.0)
        ctx = dataclasses.replace(ctx, git=supersede.GitFacts(_SlowPort(fx.port, clock, 10.0)), clock=clock)
        decisions, summary = supersede.decide([_row("dup", head=head)], ctx)
        [parked] = decisions
        assert parked.rule == supersede.RULE_UNAVAILABLE and "time budget" in parked.effect.reason
        assert summary["closed"] == 0 and summary["abandoned"] == 1
        # the git work done before the deadline was not wasted: the next tick finishes the proof from memory
        clock.now = 0.0
        ctx2 = dataclasses.replace(ctx, cfg=dataclasses.replace(ctx.cfg, time_budget_s=1000.0))
        [close], _ = supersede.decide(
            [_row("dup", head=head)], dataclasses.replace(ctx2, git=supersede.GitFacts(_SlowPort(fx.port, clock, 10.0)))
        )
        assert close.action == supersede.ACT_CLOSE

    def test_a_proof_inside_the_budget_is_unaffected(self, fx):
        head = _superseded_pair(fx)
        clock = _Clock()
        ctx = dataclasses.replace(
            _ctx(fx, time_budget_s=10_000.0), git=supersede.GitFacts(_SlowPort(fx.port, clock, 1.0)), clock=clock
        )
        [close], _ = supersede.decide([_row("dup", head=head)], ctx)
        assert close.action == supersede.ACT_CLOSE


class TestZeroProofBudget:
    def test_zero_is_no_proofs_not_a_silent_off_and_it_is_logged_once(self, fx, caplog):
        head = _superseded_pair(fx)
        fx.port.calls.clear()
        caplog.set_level("INFO", logger="hive.cp.supersede")
        rows = [_row("a", head=head), _row("b", head=head, branch="hv/b")]
        decisions, summary = supersede.decide(rows, _ctx(fx, proofs_per_tick=0))
        assert decisions == [] and fx.port.calls == []
        assert summary["scanned"] == 2 and summary["deferred"] == 2 and summary["proofs_disabled"] is True
        assert len([r for r in caplog.records if "proofs are disabled" in r.getMessage()]) == 1

    def test_the_env_accepts_zero_and_is_read_at_call_time(self, monkeypatch):
        monkeypatch.setenv(supersede.PROOFS_PER_TICK_ENV, "0")
        assert supersede.config().proofs_per_tick == 0
        monkeypatch.setenv(supersede.PROOFS_PER_TICK_ENV, "7")
        assert supersede.config().proofs_per_tick == 7
        monkeypatch.setenv(supersede.PROOFS_PER_TICK_ENV, "junk")
        assert supersede.config().proofs_per_tick == supersede.DEFAULT_PROOFS_PER_TICK

    def test_the_old_module_constant_at_zero_means_the_same(self, fx, on, monkeypatch):
        head = _superseded_pair(fx)
        monkeypatch.setattr(closure_sweep, "SUPERSEDED_PROOFS_PER_TICK", 0)
        fx.port.calls.clear()
        entries = _sweep([_row("dup", head=head)], fx.port)
        assert fx.port.calls == [] and not [e for e in entries if e.get("job_id")]
        summary = next(e for e in entries if e["rule"] == closure_sweep.RULE_SUMMARY)
        assert summary["outcome"]["supersede"]["proofs_disabled"] is True


class _ScriptedGit:
    """A GitFacts stand-in answering exactly what a test scripts (for mutants a real repository cannot reach)."""

    def __init__(self, **answers):
        self.answers = answers

    def is_ancestor(self, repo, a, b):
        return self.answers["is_ancestor"]

    def merge_base(self, repo, a, b):
        return self.answers.get("merge_base", "b" * 40)

    def changed(self, repo, a, b):
        return frozenset(self.answers["changed"][(a, b)] if "changed" in self.answers else ())

    def merge_tree(self, repo, a, b):
        return self.answers.get("merge_tree", (True, "t" * 40))

    def resolve(self, repo, rev):
        return self.answers.get("resolve", {}).get(rev, "t" * 40)


class TestSurvivingMutants:
    def test_a_differing_blob_is_proved_only_by_a_clean_merge_that_is_a_no_op(self):
        """2026-11-15 (supersede observable): the path list no longer refutes on its own. The merge decides.

        Before, a path changed by the row whose blob differs at the tip refuted the proof even when merging the head
        into the tip was clean and left the tip's tree untouched (the tip already carries the change under other
        commits and has edited the file since). Now such a row is ``tree_equivalent``; a merge that is not clean, or
        whose result is not the tip's tree, still refutes.
        """
        head, tip, base = "a" * 40, "c" * 40, "b" * 40
        git = _ScriptedGit(
            is_ancestor=False,
            merge_base=base,
            changed={(base, head): {"a.txt"}, (tip, head): {"a.txt"}},
            merge_tree=(True, "t" * 40),
        )
        proof = supersede.prove_already_in_target(git, "proj", head, tip)
        assert proof["kind"] == "already_in_target" and proof["evidence"]["via"] == "tree_equivalent"
        for refuting in ((False, "t" * 40), (True, "u" * 40)):
            git = _ScriptedGit(
                is_ancestor=False,
                merge_base=base,
                changed={(base, head): {"a.txt"}, (tip, head): {"a.txt"}},
                merge_tree=refuting,
            )
            assert supersede.prove_already_in_target(git, "proj", head, tip) is None
        git = _ScriptedGit(
            is_ancestor=False,
            merge_base=base,
            changed={(base, head): {"a.txt"}, (tip, head): {"other.txt"}},
            merge_tree=(True, "t" * 40),
        )
        assert supersede.prove_already_in_target(git, "proj", head, tip)["kind"] == "already_in_target"

    def test_the_tree_check_refuses_when_the_merge_would_change_the_target(self):
        head, tip, base = "a" * 40, "c" * 40, "b" * 40
        git = _ScriptedGit(
            is_ancestor=False,
            merge_base=base,
            changed={(base, head): {"a.txt"}, (tip, head): set()},
            merge_tree=(True, "u" * 40),
            resolve={f"{tip}^{{tree}}": "t" * 40},
        )
        assert supersede.prove_already_in_target(git, "proj", head, tip) is None

    def test_a_sibling_whose_changed_set_is_not_a_superset_is_refused_even_with_identical_blobs(self, fx):
        # main already holds a.txt=2 (M1); the row changed a.txt AND b.txt; the sibling branched from M1 and only
        # changed b.txt, so its changed-file set {b} is not a superset of the row's {a, b} although every blob matches
        fx.branch("hv/row", fx.base)
        head = fx.commit({"a.txt": "2\n", "b.txt": "2\n"}, "row")
        fx.push("hv/row")
        fx.branch("main", fx.base)
        m1 = fx.commit({"a.txt": "2\n"}, "M1 lands a.txt")
        fx.push("main")
        fx.branch("hv/sib", m1)
        sib = fx.commit({"b.txt": "2\n"}, "sibling")
        fx.push("hv/sib")
        row = _row("row", head=head, branch="hv/row", delivered=NOW - 10 * HOUR)
        sibling = _row("sib", head=sib, branch="hv/sib", age=HOUR, delivered=NOW - HOUR)
        assert supersede.prove_newer_sibling(fx.git(), fx.REPO, row, [sibling], fx.sha("main")) is None

    def test_an_ancestry_error_is_unknown_never_false(self, fx):
        head = _superseded_pair(fx)

        class ErrorOnAncestry(LocalPort):
            def run_git(self, repo, *args):
                if args[:2] == ("merge-base", "--is-ancestor"):
                    return 128, "", "fatal: Not a valid commit name"
                return super().run_git(repo, *args)

        ctx = dataclasses.replace(_ctx(fx), git=supersede.GitFacts(ErrorOnAncestry(fx.port.root)))
        decisions, summary = supersede.decide([_row("dup", head=head)], ctx)
        assert [d.rule for d in decisions] == [supersede.RULE_UNAVAILABLE] and summary["closed"] == 0

    def test_a_head_the_repository_does_not_have_is_named_not_proven(self, fx):
        decisions, _ = supersede.decide([_row("ghost", head="f" * 40)], _ctx(fx))
        [parked] = decisions
        assert parked.rule == supersede.RULE_UNAVAILABLE and "is not in proj" in parked.effect.reason


# ---------------------------------------------------------------------------
# the audit trail
# ---------------------------------------------------------------------------


class TestAudit:
    def test_a_close_records_when_it_was_proved_whether_the_cache_answered_and_the_files(self, fx):
        head = _superseded_pair(fx)
        rows = [_row("dup", head=head)]
        [first], _ = supersede.decide(rows, _ctx(fx))
        evidence = first.effect.evidence
        assert evidence["proved_at"] == NOW and evidence["cache_hit"] is False
        assert evidence["own_state"] == "awaiting_review"
        assert sorted(evidence["files"]) == ["a.txt", "b.txt"] and evidence["tree"] == evidence["target_tree"]
        [second], _ = supersede.decide(rows, _ctx(fx))
        assert second.effect.evidence["cache_hit"] is True and second.effect.evidence["proved_at"] == NOW

    def test_a_sibling_close_records_the_siblings_state_at_decision_time(self, fx):
        old, new = _pair_for_sibling(fx)
        row = _row("old", head=old, branch="hv/old", delivered=NOW - 10 * HOUR)
        sibling = _row("new", head=new, branch="hv/new", state="stale_approval", age=HOUR, delivered=NOW - HOUR)
        [close], _ = supersede.decide([row, sibling], _ctx(fx))
        assert close.effect.evidence["sibling_state"] == "stale_approval"
        assert close.effect.evidence["sibling_rank"] == 2

    def test_the_cancelled_review_children_are_listed_in_the_evidence(self, fx):
        head = _superseded_pair(fx)
        kids = {
            "dup": [
                {"job_id": "k1", "kind": "review:x", "status": "queued", "repo": "proj"},
                {"job_id": "k2", "kind": "review:x", "status": "running", "repo": "proj"},
            ]
        }
        [close, *_], _ = supersede.decide([_row("dup", head=head)], _ctx(fx, children=kids))
        assert close.effect.evidence["review_children"] == [
            {"job_id": "k1", "status": "queued", "kind": "review:x"},
            {"job_id": "k2", "status": "running", "kind": "review:x"},
        ]
        dry, _ = supersede.decide([_row("dup", head=head)], _ctx(fx, mode="dry_run", children=kids))
        assert [c["job_id"] for c in dry[0].effect.evidence["evidence"]["review_children"]] == ["k1", "k2"]

    def test_the_handler_writes_the_audit_fields_into_the_bus_row(self, fx, on, monkeypatch):
        from hive.cp import live_mergetrain

        head = _superseded_pair(fx)
        [close], _ = supersede.decide([_row("dup", head=head)], _ctx(fx))
        monkeypatch.setattr(
            live_mergetrain,
            "get_port",
            lambda: SimpleNamespace(current=lambda repo, target: close.effect.evidence["target_tip"]),
        )
        seen = {}

        def reclassify(ids, status, reason, *, fields=None, expected_status=None):
            seen.update(fields["closure_evidence"])
            return {"ok": ids}

        row = {"job_id": "dup", "repo": "proj", "status": "done"}
        closure_sweep.close_superseded_by_proof(SimpleNamespace(reclassify=reclassify), close.as_entry(), row)
        for key in ("proved_at", "cache_hit", "own_state", "files", "review_children"):
            assert key in seen, key


# ---------------------------------------------------------------------------
# the shared lane-B predicate
# ---------------------------------------------------------------------------


class TestLaneB:
    @pytest.mark.parametrize(
        "row",
        [
            {"repo": "riskyeats-v2"},
            {"repo": "etlantis_core"},
            {"repo": "RiskyEats.git"},
            {"repo": "ncz-os/riskyeats"},
            {"repo": "calliope-engine"},
            {"repo": "x", "head_branch": "hv/riskyeats-hotfix"},
            {"repo": "x", "head_branch": "etlantis_v2/fix"},
            {"repo": "x", "project": "Calliope-site"},
            {"repo": "x", "description": "REPO: riskyeats-fork ssh://..."},
        ],
    )
    def test_any_prefix_hit_is_lane_b(self, row):
        from hive.core import lane_b

        assert lane_b.hit(row) is True

    @pytest.mark.parametrize(
        "row", [{"repo": "graeae-hive"}, {"repo": "riskyeating-notes"}, {"repo": "myriskyeats"}, {"repo": "mnemos"}, {}]
    )
    def test_a_name_that_does_not_start_with_a_lane_b_token_is_not(self, row):
        from hive.core import lane_b

        assert lane_b.hit(row) is False

    def test_the_environment_only_adds_tokens(self):
        from hive.core import lane_b

        assert lane_b.hit({"repo": "secretlane-x"}, {"HIVE_CP_LIVE_EXCLUDE_REPOS": "secretlane"}) is True
        assert lane_b.hit({"repo": "riskyeats"}, {"HIVE_CP_LIVE_EXCLUDE_REPOS": "other"}) is True

    def test_the_client_pass_uses_it(self, fx):
        head = _superseded_pair(fx)
        rows = [_row("p1", head=head, repo="riskyeats-v2"), _row("p2", head=head, repo="etlantis_core")]
        fx.port.calls.clear()
        decisions, summary = supersede.decide(rows, _ctx(fx))
        assert decisions == [] and fx.port.calls == [] and summary["lane_b"] == 2

    def test_the_close_handlers_use_it(self, fx, on):
        head = _superseded_pair(fx)
        [close], _ = supersede.decide([_row("dup", head=head)], _ctx(fx))
        for repo in ("riskyeats-v2", "etlantis_core"):
            with pytest.raises(Refused):
                closure_sweep.close_superseded_by_proof(
                    SimpleNamespace(), close.as_entry(), {"job_id": "dup", "repo": repo, "status": "done"}
                )


# ---------------------------------------------------------------------------
# the bus: H3 dependents, M4 server-side checks
# ---------------------------------------------------------------------------

import agent_bus  # noqa: E402
from hive.bus.routers import admin as admin_router  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

ACTOR = "urn:agent:opencode:operator:1"
HEAD = "a" * 40
TIPSHA = "b" * 40
SIBHEAD = "c" * 40


class BusCloseTests(unittest.IsolatedAsyncioTestCase):
    """A real sqlite bus: the row, a sibling, and queued dependents of the row."""

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "bus.db"))
        await self.repo.init(agent_bus.SCHEMA)
        async with self.repo.connection() as tx:
            await self._job(tx, "row", "done", result={"head_sha": HEAD})
            await self._job(tx, "row-nr", "needs-review", result={"head_sha": HEAD})
            await self._job(tx, "sib", "done", result={"head_sha": SIBHEAD})
            await self._job(tx, "sib-dead", "failed", result={"head_sha": SIBHEAD})
            await self._job(tx, "dep", "queued", depends_on=["row"])
            await self._job(tx, "dep-nr", "queued", depends_on=["row-nr"])
            await self._job(tx, "dep-of-dep", "queued", depends_on=["dep"])
            await self._job(tx, "lane", "done", repo="riskyeats-v2", result={"head_sha": HEAD})
            await tx.commit()

    async def _job(self, tx, jid, status, *, result=None, depends_on=None, repo="graeae-hive", branch="hv/x"):
        await tx.execute(
            "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, ended_at, repo, head_branch, result, depends_on) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                jid,
                "urn:s",
                "build:zeroclaw",
                status,
                time.time(),
                123.0,
                repo,
                branch,
                json.dumps(result) if result is not None else None,
                json.dumps(depends_on) if depends_on else None,
            ),
        )

    def _proof(self, kind, **over):
        proof = {"reason": f"superseded:{kind}", "git_proven": supersede.PROVEN, "kind": kind, "head_sha": HEAD}
        proof.update(
            {
                "already_in_target": {"target_tip": TIPSHA},
                "merged_via_tip": {"target_tip": TIPSHA, "branch_tip": SIBHEAD},
                "newer_sibling": {"superseded_by": "sib", "sibling_head": SIBHEAD},
                "on_branch_tip": {"superseded_by": "sib", "branch_tip": SIBHEAD},
            }[kind]
        )
        proof.update(over)
        return proof

    async def _close(self, jid, proof, *, expected_status="done"):
        fields = {"closure_evidence": proof, "failure_reason": "superseded"}
        if proof.get("superseded_by"):
            fields["superseded_by_job"] = proof["superseded_by"]
        req = agent_bus.ReclassifyRequest(
            job_ids=[jid], status="cancelled", reason="superseded", fields=fields, expected_status=expected_status
        )
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_reclassify_jobs(req, actor=ACTOR)

    async def _one(self, jid):
        async with self.repo.connection() as tx:
            async with tx.execute("SELECT status, result, depends_on FROM jobs WHERE id=?", (jid,)) as cur:
                status, result, deps = await cur.fetchone()
        return status, json.loads(result) if result else {}, json.loads(deps) if deps else None

    # -- H3 ---------------------------------------------------------------

    async def test_a_proven_in_target_close_releases_the_dependents_as_satisfied(self):
        for kind, jid in (("already_in_target", "row"), ("merged_via_tip", "row-nr")):
            out = await self._close(jid, self._proof(kind), expected_status="done" if jid == "row" else "needs-review")
            self.assertEqual(out["ok"], [jid], kind)
        for dep in ("dep", "dep-nr"):
            status, result, deps = await self._one(dep)
            self.assertEqual(status, "queued", f"{dep} must stay runnable, not be cancelled dependency_failed")
            self.assertNotIn("dependency_failed", result)
            self.assertFalse(deps, "the satisfied edge is dropped")
        self.assertEqual((await self._one("dep-of-dep"))[0], "queued", "no cascade")

    async def test_a_sibling_close_repoints_the_dependents_to_the_sibling(self):
        for kind in ("newer_sibling",):
            out = await self._close("row", self._proof(kind))
            self.assertEqual(out["ok"], ["row"])
        status, result, deps = await self._one("dep")
        self.assertEqual(status, "queued")
        self.assertEqual(deps, ["sib"])
        self.assertEqual((await self._one("dep-of-dep"))[0], "queued")

    async def test_the_on_branch_tip_close_repoints_too(self):
        out = await self._close("row-nr", self._proof("on_branch_tip"), expected_status="needs-review")
        self.assertEqual(out["ok"], ["row-nr"])
        self.assertEqual((await self._one("dep-nr"))[2], ["sib"])

    async def test_an_unvalidated_in_target_claim_never_releases_dependents_as_satisfied(self):
        out = await self._close("row", self._proof("already_in_target", head_sha="d" * 40))
        self.assertEqual(out["skipped_done"], ["row"])
        self.assertEqual((await self._one("dep"))[0], "queued")
        self.assertEqual((await self._one("row"))[0], "done")

    # -- M4 ---------------------------------------------------------------

    async def test_the_head_must_be_the_rows_own_recorded_head(self):
        out = await self._close("row", self._proof("already_in_target", head_sha=SIBHEAD))
        self.assertEqual(out["skipped_done"], ["row"])
        self.assertEqual((await self._one("row"))[0], "done")

    async def test_the_tips_must_be_full_object_names(self):
        for over in (
            {"target_tip": "main"},
            {"target_tip": "b" * 12},
            {"target_tip": "G" * 40},
        ):
            out = await self._close("row", self._proof("already_in_target", **over))
            self.assertEqual(out["skipped_done"], ["row"], over)
        out = await self._close("row", self._proof("newer_sibling", sibling_head="abc"))
        self.assertEqual(out["skipped_done"], ["row"])
        out = await self._close("row", self._proof("merged_via_tip", branch_tip="refs/heads/x"))
        self.assertEqual(out["skipped_done"], ["row"])

    async def test_the_superseding_row_must_exist_be_open_and_not_the_row_itself(self):
        for over in ({"superseded_by": "nobody"}, {"superseded_by": "sib-dead"}, {"superseded_by": "row"}):
            out = await self._close("row", self._proof("newer_sibling", **over))
            self.assertEqual(out["skipped_done"], ["row"], over)
        self.assertEqual((await self._one("row"))[0], "done")
        self.assertEqual((await self._one("dep"))[0], "queued", "a refused close cascades nothing")

    async def test_a_lane_b_row_is_refused_by_the_shared_predicate(self):
        proof = self._proof("already_in_target")
        out = await self._close("lane", proof)
        self.assertEqual(out["skipped_done"], ["lane"])
        self.assertEqual((await self._one("lane"))[0], "done")

    async def test_a_needs_review_row_is_validated_the_same_way(self):
        out = await self._close(
            "row-nr", self._proof("already_in_target", head_sha=SIBHEAD), expected_status="needs-review"
        )
        self.assertEqual(out["skipped_conflict"], ["row-nr"])
        self.assertEqual((await self._one("row-nr"))[0], "needs-review")

    async def test_the_old_branch_proof_still_closes_a_done_row(self):
        proof = {
            "reason": "superseded_on_branch",
            "git_proven": "head is ancestor of branch tip",
            "head_sha": HEAD,
            "branch_tip": TIPSHA,
            "superseded_by": "sib",
        }
        out = await self._close("row", proof)
        self.assertEqual(out["ok"], ["row"])


def test_the_lane_b_predicate_is_one_module_for_the_client_and_the_bus():
    from hive.bus.routers import admin
    from hive.core import lane_b

    assert admin.lane_b is lane_b
    assert supersede.lane_b is lane_b
    assert closure_sweep.supersede.lane_b is lane_b


# ---------------------------------------------------------------------------
# the undo helper
# ---------------------------------------------------------------------------


class TestUndoScript:
    def _job(self, **evidence):
        proof = {
            "reason": "superseded:already_in_target",
            "git_proven": supersede.PROVEN,
            "was_status": "done",
            "by": "closure_sweep/close_superseded_by_proof",
            "head_sha": "a" * 40,
            "review_children": [{"job_id": "k1", "status": "queued"}, {"job_id": "k2", "status": "running"}],
            **evidence,
        }
        return {
            "id": "row",
            "status": "cancelled",
            "result": {"closure_evidence": proof, "failure_reason": "superseded"},
        }

    def _module(self):
        scripts = Path(__file__).resolve().parents[2] / "scripts"
        if str(scripts) not in sys.path:
            sys.path.insert(0, str(scripts))
        import supersede_undo

        return supersede_undo

    def test_the_plan_reopens_the_row_and_requeues_its_recorded_children(self):
        undo = self._module()
        plan = undo.plan(self._job())
        assert plan["reopen"] == {"job_id": "row", "to": "needs-review", "was_status": "done"}
        assert [c["job_id"] for c in plan["requeue"]] == ["k1", "k2"]

    def test_it_is_dry_run_by_default_and_applies_only_on_request(self):
        undo = self._module()
        calls = []

        class Client:
            def list_jobs(self, path):
                if path.endswith("/row"):
                    return self_job
                return {
                    "id": path.rsplit("/", 1)[-1],
                    "status": "cancelled",
                    "result": {"failure_reason": "superseded:already_in_target"},
                }

            def reclassify_raw(self, body):
                calls.append(body)
                return {"ok": body["job_ids"]}

        self_job = self._job()
        out = undo.run(Client(), "row", apply=False)
        assert calls == [] and out["applied"] is False
        out = undo.run(Client(), "row", apply=True)
        assert out["applied"] is True
        assert [c["job_ids"] for c in calls] == [["row"], ["k1"], ["k2"]]
        assert calls[0]["status"] == "needs-review" and calls[1]["status"] == "queued"
        assert calls[1]["override_max_retries"] is True and calls[1]["override_reason"]

    def test_a_row_that_was_not_closed_by_a_supersession_is_refused(self):
        undo = self._module()
        job = self._job()
        job["result"]["closure_evidence"]["reason"] = "empty_diff"
        with pytest.raises(SystemExit):
            undo.plan(job)
        job = self._job()
        job["status"] = "done"
        with pytest.raises(SystemExit):
            undo.plan(job)
