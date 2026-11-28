# ruff: noqa: F811  (the shared fixtures are imported by name and used as arguments)
"""Supersession must be provable, observable and reach every row (Lane A W1, 2026-11-15).

Live 2026-11-14 (``GET /v1/cp/decisions?loop=closure_sweep``, ``closure_sweep:summary`` ``outcome.supersede``):
scanned 144, proofs 40, cached 19, deferred 46, merge_active 9, target_not_lane 12, closed 0, would_close 2. What
this file pins, one finding each:

1. ``already_in_target`` proves a head whose merge into the target is a clean no-op (``via: tree_equivalent``)
   although the target edited the same files since: the path list alone refuted it.
2. The lane kind's proof is computed with its gates closed and surfaces as ``closure_sweep:supersede_lane_gated``
   (an observation naming the gates); it is NEVER an action while a gate is closed, in dry_run or on.
3. A merge-train decision the executor REFUSED (``mode=dry_run``, ``live_refused``) is not merge activity: only an
   executed (``mode=live``) attempt keeps a row out of the pass. Eleven rows stayed ``merge_active`` for ever.
4. The proof budget is fair (least recently covered first) and a row deferred past the ceiling (default 24 h) is
   RECORDED with how long and why; every proven row is closed within ceil(rows / per-tick cap) passes.
5. Every pass counts its decisions per rule and its closes per proof ``via``; the summary says which gate keeps
   ``closed`` at 0.
"""

from __future__ import annotations

import dataclasses
import math

import pytest
from test_supersede_20261113 import (  # noqa: F401  (the fixtures are used by name)
    HOUR,
    NOW,
    _clean,
    _ctx,
    _row,
    _superseded_pair,
    _template,
    _unique,
    fx,
    on,
)
from test_supersede_lane_target_20261114 import (  # noqa: F401
    CAPABLE,
    _ctx_lane,
    _delivered,
    _lane_env_clean,
    _lane_holds,
)

from hive.cp import closure_sweep, supersede

# ---------------------------------------------------------------------------------------------
# 1. the proof
# ---------------------------------------------------------------------------------------------

BASE_TEXT = "l1\nl2\nl3\nl4\nl5\n"


def _multi_line_base(fx):
    fx.branch("main", fx.base)
    base = fx.commit({"a.txt": BASE_TEXT}, "multi-line base")
    fx.push("main")
    return base


def _landed_then_edited(fx):
    """The row changes line 1; main lands the same change as another commit and edits the file again later."""
    base = _multi_line_base(fx)
    fx.branch("hv/x", base)
    head = fx.commit({"a.txt": "L1\nl2\nl3\nl4\nl5\n"}, "row: line 1")
    fx.push("hv/x")
    fx.branch("main", base)
    fx.commit({"a.txt": "L1\nl2\nl3\nl4\nl5\n"}, "main: the same change, another commit")
    tip = fx.commit({"a.txt": "L1\nl2\nl3\nl4\nL5\n"}, "main: edits the file again")
    fx.push("main")
    return head, tip


class TestTreeEquivalent:
    def test_a_target_that_edited_the_same_file_since_still_holds_the_change(self, fx):
        head, tip = _landed_then_edited(fx)
        proof = supersede.prove_already_in_target(fx.git(), fx.REPO, head, tip)
        assert proof is not None, "merging the head into the tip is a no-op: the change is already there"
        evidence = proof["evidence"]
        assert evidence["via"] == "tree_equivalent" and evidence["files"] == ["a.txt"]
        assert evidence["tree"] == evidence["target_tree"]

    def test_a_head_with_a_change_the_target_lacks_is_still_refused(self, fx):
        head, tip = _landed_then_edited(fx)
        fx.branch("hv/x", head)
        head2 = fx.commit({"b.txt": "only the row has this\n"}, "row: one more file")
        fx.push("hv/x")
        assert supersede.prove_already_in_target(fx.git(), fx.REPO, head2, tip) is None

    def test_a_conflicting_head_is_refused(self, fx):
        base = _multi_line_base(fx)
        fx.branch("hv/x", base)
        head = fx.commit({"a.txt": "ROW\nl2\nl3\nl4\nl5\n"}, "row")
        fx.push("hv/x")
        fx.branch("main", base)
        tip = fx.commit({"a.txt": "MAIN\nl2\nl3\nl4\nl5\n"}, "main")
        fx.push("main")
        assert supersede.prove_already_in_target(fx.git(), fx.REPO, head, tip) is None

    def test_the_decision_names_the_via_and_the_pass_counts_it(self, fx):
        head, _tip = _landed_then_edited(fx)
        decisions, summary = supersede.decide([_row("dup", head=head)], _ctx(fx, mode="dry_run"))
        [seen] = decisions
        assert seen.rule == "closure_sweep:superseded:already_in_target"
        assert seen.inputs["via"] == "tree_equivalent"
        assert seen.effect.evidence["evidence"]["via"] == "tree_equivalent"
        assert summary["would_close"] == 1 and summary["closed"] == 0
        assert summary["by_via"] == {"already_in_target:tree_equivalent": 1}
        assert summary["rules"] == {"closure_sweep:superseded:already_in_target": 1}


# ---------------------------------------------------------------------------------------------
# 2. the lane kind is observable while its gates are closed
# ---------------------------------------------------------------------------------------------


def _gated(fx, **cfg):
    head = _delivered(fx)
    _lane_holds(fx, head)
    return head, _ctx_lane(fx, **cfg)


class TestLaneKindObservable:
    @pytest.mark.parametrize("mode", ["dry_run", "on"])
    def test_a_closed_gate_observes_and_never_closes(self, fx, mode):
        head, ctx = _gated(fx, mode=mode, lane_kind_on=False, lane_kind_repos=frozenset(), bus=False)
        decisions, summary = supersede.decide([_row("cix", head=head, branch="hv/x")], ctx)
        assert not [d for d in decisions if d.action == supersede.ACT_CLOSE]
        [seen] = [d for d in decisions if d.rule == supersede.RULE_LANE_GATED]
        evidence = seen.effect.evidence
        assert evidence["would_action"] == supersede.ACT_CLOSE
        assert evidence["would_kind"] == "already_in_lane_target"
        assert evidence["gated_by"] == ["lane_kind_off", "repo_not_allowed", "bus_lacks_kind"]
        assert evidence["evidence"]["lane_target"] == "ARGONAS"
        assert summary["lane_kind_gated"] == 1 and summary["closed"] == 0 and summary["would_close"] == 0

    @pytest.mark.parametrize("mode", ["dry_run", "on"])
    def test_a_gated_row_gets_one_decision_and_no_refresh_or_review(self, fx, mode):
        """The work is landed; only a gate keeps the row. No age-limit action is spent on it (zoder review)."""
        head, ctx = _gated(fx, mode=mode, lane_kind_on=False, lane_kind_repos=frozenset(), bus=False)
        row = _row("cix", head=head, branch="hv/x", age=40 * HOUR)  # far past every age limit
        decisions, summary = supersede.decide([row], ctx)
        # the classification of the row's own base, then the one observation; nothing is spent on the row
        assert [d.rule for d in decisions] == [supersede.RULE_TARGET_NOT_LANE, supersede.RULE_LANE_GATED]
        assert summary["merge_blocked"] == {} and summary["rederived"] == 0 and summary["review_escalated"] == 0

    def test_one_open_gate_each_is_named_alone(self, fx):
        head, ctx = _gated(fx, lane_kind_on=True, lane_kind_repos=frozenset({"proj"}), bus=False)
        decisions, _ = supersede.decide([_row("cix", head=head, branch="hv/x")], ctx)
        [seen] = [d for d in decisions if d.rule == supersede.RULE_LANE_GATED]
        assert seen.effect.evidence["gated_by"] == ["bus_lacks_kind"]

    def test_with_every_gate_open_the_kind_still_closes_as_before(self, fx):
        head, ctx = _gated(fx)
        decisions, summary = supersede.decide([_row("cix", head=head, branch="hv/x")], ctx)
        [close] = [d for d in decisions if d.action == supersede.ACT_CLOSE]
        assert close.rule == "closure_sweep:superseded:already_in_lane_target"
        assert summary["lane_kind_closed"] == 1 and summary["lane_kind_gated"] == 0

    def test_the_target_not_lane_park_says_which_class_it_is(self, fx):
        head = _unique(fx)
        ctx = _ctx(fx, lane_targets={"proj": ("feat/sky1-*",)})  # a lane whose targets are patterns only
        decisions, summary = supersede.decide([_row("sky", head=head)], ctx)
        [seen] = [d for d in decisions if d.rule == supersede.RULE_TARGET_NOT_LANE]
        assert seen.effect.evidence["target_class"] == "lane_targets_are_patterns"
        assert seen.effect.evidence["lane_patterns"] == ["feat/sky1-*"]
        assert summary["target_not_lane_by_class"] == {"lane_targets_are_patterns": 1}


# ---------------------------------------------------------------------------------------------
# 3. merge activity is what the train EXECUTED
# ---------------------------------------------------------------------------------------------


def _train(action, mode, **outcome):
    return {"loop": "merge_train", "action": action, "mode": mode, "created_at": NOW - 60.0, "outcome": outcome}


class TestMergeActivity:
    def test_a_refused_merge_decision_is_not_activity(self):
        # live 2026-11-14, 01a1ba5c: base_is_target:merge recorded dry_run every tick, live_refused tier:needs_approval
        refused = [
            _train("merge", "dry_run", live_refused="tier:needs_approval"),
            _train("merge", "dry_run", live_refused="suite_red"),
            _train("merge", "dry_run", live_refused="secret_gate_not_clean"),
        ]
        assert closure_sweep.executed_attempts(refused) == []

    def test_an_observation_is_not_activity_even_when_live(self):
        assert closure_sweep.executed_attempts([_train("wait", "live"), _train("decided", "live")]) == []

    def test_an_executed_attempt_is_activity_whatever_its_result(self):
        executed = [_train("merge", "live", dry_run=False), _train("retarget_to_configured_branch", "live")]
        assert closure_sweep.executed_attempts(executed) == [NOW - 60.0, NOW - 60.0]

    def test_a_row_the_train_only_refused_is_proved_and_one_it_executed_is_left_alone(self, fx):
        head = _superseded_pair(fx)
        ctx = _ctx(fx, mode="dry_run")
        ctx = dataclasses.replace(ctx, merge_activity={"dup": NOW - 60.0})
        _, summary = supersede.decide([_row("dup", head=head)], ctx)
        assert summary["merge_active"] == 1 and summary["would_close"] == 0
        ctx = dataclasses.replace(ctx, merge_activity={})
        _, summary = supersede.decide([_row("dup", head=head)], ctx)
        assert summary["merge_active"] == 0 and summary["would_close"] == 1


# ---------------------------------------------------------------------------------------------
# 4. fairness, the deferral ceiling and closing within N passes
# ---------------------------------------------------------------------------------------------


def _many_unique(fx, n):
    heads = []
    for i in range(n):
        fx.branch(f"hv/u{i}", fx.base)
        heads.append(fx.commit({f"u{i}.txt": f"unique {i}\n"}, f"unique {i}"))
    fx.push(*[f"hv/u{i}" for i in range(n)])
    return heads


class TestBudgetReachesEveryRow:
    def test_every_row_is_proved_within_ceil_rows_over_the_budget_passes(self, fx):
        rows_n, per_tick = 14, 3
        heads = _many_unique(fx, rows_n)
        rows = [
            _row(f"r{i}", head=heads[i], branch=f"hv/u{i}", state="review_changes_requested", age=(30 - i) * HOUR)
            for i in range(rows_n)
        ]
        seen: set[str] = set()
        for n in range(math.ceil(rows_n / per_tick)):
            ctx = _ctx(fx, mode="dry_run", proofs_per_tick=per_tick)
            ctx = dataclasses.replace(ctx, now=NOW + n * 60.0)
            supersede.decide(rows, ctx)
            seen = set(supersede._LAST_PROVED)
        assert seen == {f"r{i}" for i in range(rows_n)}

    def test_a_row_behind_the_cached_ones_is_not_starved_after_the_cache_expires(self, fx):
        heads = _many_unique(fx, 6)
        rows = [
            _row(f"r{i}", head=heads[i], branch=f"hv/u{i}", state="review_changes_requested", age=(30 - i) * HOUR)
            for i in range(6)
        ]
        t = NOW
        for _ in range(3):  # 2 proofs per pass: all six covered after three passes
            supersede.decide(rows, dataclasses.replace(_ctx(fx, mode="dry_run", proofs_per_tick=2), now=t))
            t += 60.0
        assert len(supersede._LAST_PROVED) == 6
        # the cache expires: the row covered LEAST recently is proved first, not the oldest row again
        t += supersede.PROOF_TTL_S + 1
        first_covered = min(supersede._LAST_PROVED, key=supersede._LAST_PROVED.get)
        fx.port.calls.clear()
        supersede.decide(rows, dataclasses.replace(_ctx(fx, mode="dry_run", proofs_per_tick=2), now=t))
        assert supersede._LAST_PROVED[first_covered] == t


class TestDeferralIsNeverSilent:
    class _Spent:
        """A clock that is past the budget on every read: every row is deferred."""

        value = 0.0

        def __call__(self):
            self.value += 1000.0
            return self.value

    def test_a_row_deferred_past_the_ceiling_is_recorded_with_how_long(self, fx):
        heads = _many_unique(fx, 3)
        rows = [_row(f"r{i}", head=heads[i], branch=f"hv/u{i}", state="review_changes_requested") for i in range(3)]
        cfg = dataclasses.replace(supersede.Config(mode="dry_run"), time_budget_s=1.0, defer_max_s=24 * HOUR)
        recorded: dict[str, dict] = {}
        for hours in (0, 6, 12, 18, 23, 25, 26):
            ctx = supersede.Context(
                git=fx.git(), now=NOW + hours * HOUR, cfg=cfg, lane_targets={"proj": ("main",)}, clock=self._Spent()
            )
            decisions, summary = supersede.decide(rows, ctx)
            overdue = [d for d in decisions if d.rule == supersede.RULE_DEFERRED_OVERDUE]
            if hours < 24:
                assert overdue == [], f"nothing is overdue at +{hours} h"
            for d in overdue:
                recorded[d.job_id] = d.effect.evidence
            assert summary["deferred"] == 3
        assert set(recorded) == {"r0", "r1", "r2"}, "every row deferred for 24 h+ has a recorded reason"
        assert all(e["deferred_s"] >= 24 * HOUR and e["ceiling_s"] == 24 * HOUR for e in recorded.values())

    def test_the_ceiling_is_configurable_and_the_default_is_a_day(self, monkeypatch):
        assert supersede.config({}).defer_max_s == 86400.0
        assert supersede.config({supersede.DEFER_MAX_ENV: "7200"}).defer_max_s == 7200.0
        assert supersede.config({supersede.DEFER_MAX_ENV: "junk"}).defer_max_s == 86400.0

    def test_a_covered_row_is_no_longer_deferred(self, fx):
        head = _unique(fx)
        row = _row("r", head=head, state="review_changes_requested")
        cfg = dataclasses.replace(supersede.Config(mode="dry_run"), time_budget_s=1.0)
        supersede.decide(
            [row],
            supersede.Context(git=fx.git(), now=NOW, cfg=cfg, lane_targets={"proj": ("main",)}, clock=self._Spent()),
        )
        assert "r" in supersede._DEFERRED_SINCE
        supersede.decide([row], dataclasses.replace(_ctx(fx, mode="dry_run"), now=NOW + 60))
        assert "r" not in supersede._DEFERRED_SINCE


class TestProvenRowsCloseWithinNPasses:
    def test_twelve_proven_rows_close_in_ceil_12_over_the_cap_passes(self, fx):
        # twelve heads that main already holds (ancestors of its tip), closed three per pass
        n, cap = 12, 3
        fx.branch("main", fx.base)
        heads = [fx.commit({f"m{i}.txt": f"{i}\n"}, f"landed {i}") for i in range(n)]
        fx.push("main")
        for i, h in enumerate(heads):
            fx.branch(f"hv/m{i}", h)
        fx.push(*[f"hv/m{i}" for i in range(n)])
        rows = [_row(f"m{i}", head=heads[i], branch=f"hv/m{i}", age=(40 - i) * HOUR) for i in range(n)]
        closed: list[str] = []
        passes = math.ceil(n / cap)
        for p in range(passes):
            ctx = dataclasses.replace(_ctx(fx, mode="on", max_per_tick=cap, proofs_per_tick=40), now=NOW + p * 60.0)
            decisions, summary = supersede.decide(rows, ctx)
            closes = [d for d in decisions if d.action == supersede.ACT_CLOSE]
            assert len(closes) <= cap
            closed += [d.job_id for d in closes]
            rows = [r for r in rows if r["job_id"] not in {d.job_id for d in closes}]  # the bus moves them out
        assert sorted(closed) == sorted(f"m{i}" for i in range(n)) and rows == []


# ---------------------------------------------------------------------------------------------
# 5. the summary says why ``closed`` is 0
# ---------------------------------------------------------------------------------------------


class TestGatesAreInTheSummary:
    def test_the_live_configuration_of_2026_11_14_is_explained(self):
        # HIVE_CP_SUPERSEDE unset (dry_run) and HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP without close_superseded_by_proof
        allowed = {
            "record_closure_state",
            "submit_strong_review",
            "close_empty_diff_parent",
            "close_superseded_on_branch",
            "close_superseded_done_on_branch",
        }
        gates = closure_sweep.supersede_gates(supersede.config({}), allowed)
        assert gates["closes_blocked_by"] == [
            "mode_dry_run:HIVE_CP_SUPERSEDE",
            "action_not_allowed:close_superseded_by_proof",
        ]
        assert gates["close_action_allowed"] is False

    def test_both_gates_open_is_explained_as_open(self):
        gates = closure_sweep.supersede_gates(supersede.config({supersede.MODE_ENV: "on"}), {supersede.ACT_CLOSE})
        assert gates["closes_blocked_by"] == [] and gates["close_action_allowed"] is True

    def test_the_sweep_summary_carries_the_gates(self, fx):
        from test_supersede_20261113 import _sweep

        head = _superseded_pair(fx)
        entries = _sweep([_row("dup", head=head)], fx.port)
        summary = next(e for e in entries if e["rule"] == closure_sweep.RULE_SUMMARY)
        gates = summary["outcome"]["supersede"]["gates"]
        assert gates["mode"] == "dry_run" and "mode_dry_run:HIVE_CP_SUPERSEDE" in gates["closes_blocked_by"]
        assert summary["outcome"]["supersede"]["rules"]
