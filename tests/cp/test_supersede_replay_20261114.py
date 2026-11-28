"""Replay of one supersession pass over the live merge_ready rows (read-only git answers, 2026-11-14/15).

``fixtures/supersede_live_replay_20261114.json`` holds 51 merge_ready rows of the live bus (job id, repo, branches,
the job's own delivered head, status; no job bodies, no tokens), the lane table, and every ``run_git`` answer the
pass got from the real bare repositories on ARGONAS (``record_supersede_replay_20261115.py`` regenerates it). It also
holds an ORACLE computed with direct git commands that do not go through ``hive.cp.supersede``: is the row's head an
ancestor of the target tip, or does a clean ``merge-tree`` of it give the tip's own tree.

The pins: every delivered row whose head is already in the target (own base, or the lane's target for a row whose own
base is not a lane target) is proposed for closing; no row the oracle says is NOT in the target is; the pass makes
no git call the recording did not (nothing "unavailable"); and the same rows close, under ``on`` with the lane kind's
gates open, exactly as the observation said they would.
"""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path

import pytest

from hive.cp import closure_sweep, supersede

FIXTURE = Path(__file__).parent / "fixtures" / "supersede_live_replay_20261114.json"
#: ``HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP`` of hive-cp-runner on 2026-11-14 (zz-all-loops-live-20261111.conf)
LIVE_CLOSURE_SWEEP_ACTIONS = frozenset(
    {
        "record_closure_state",
        "submit_strong_review",
        "close_empty_diff_parent",
        "close_superseded_on_branch",
        "close_superseded_done_on_branch",
    }
)


class ReplayPort:
    """``run_git(repo, *args)`` answered from the recording; an unrecorded call is a transport failure."""

    def __init__(self, answers):
        self.answers = {tuple(key): tuple(value) for key, value in answers}
        self.misses: list[tuple] = []

    def run_git(self, repo, *args):
        key = (repo, *args)
        if key not in self.answers:
            self.misses.append(key)
            raise OSError("not recorded")
        return self.answers[key]


@pytest.fixture(scope="module")
def fixture():
    return json.loads(FIXTURE.read_text())


@pytest.fixture(autouse=True)
def _fresh_state(monkeypatch):
    monkeypatch.setattr(supersede, "_PROOFS", {})
    monkeypatch.setattr(supersede, "_IMMUTABLE", {})
    monkeypatch.setattr(supersede, "_CACHE_MODE", None)
    monkeypatch.setattr(supersede, "_LAST_PROVED", {})
    monkeypatch.setattr(supersede, "_DEFERRED_SINCE", {})


def _pass(fixture, *, mode="dry_run", gates_open=False):
    lanes = fixture["lanes"]
    cfg = dataclasses.replace(
        supersede.Config(mode=mode),
        proofs_per_tick=500,
        time_budget_s=3000.0,
        max_per_tick=500,
        lane_kind_on=gates_open,
        lane_kind_repos=frozenset(lanes) if gates_open else frozenset(),
    )
    port = ReplayPort(fixture["answers"])
    ctx = supersede.Context(
        git=supersede.GitFacts(port),
        now=float(fixture["now"]),
        cfg=cfg,
        lane_targets={repo: (info["target"],) for repo, info in lanes.items()},
        lane_target={repo: info["target"] for repo, info in lanes.items() if not info["target"].endswith("*")},
        bus_lane_kind=gates_open,
    )
    decisions, summary = supersede.decide(fixture["rows"], ctx)
    return decisions, summary, port


def _delivered(fixture):
    return {r["job_id"]: r for r in fixture["rows"] if r["status"] in supersede.DELIVERED_STATUSES}


def _in_target(fixture):
    expected = fixture["expected"]
    return {
        job
        for job in _delivered(fixture)
        if expected[job].get("own_base") is True or expected[job].get("lane_target") is True
    }


PROPOSAL_RULES = ("closure_sweep:superseded:", supersede.RULE_LANE_GATED)


def _proposed(decisions):
    return {d.job_id for d in decisions if d.rule.startswith(PROPOSAL_RULES)}


class TestEveryRowInTheTargetIsProposed:
    def test_the_fixture_is_the_recorded_pass(self, fixture):
        assert len(fixture["rows"]) == 51 and len(fixture["answers"]) >= 300
        assert len(_in_target(fixture)) == 6  # 4 by their own base, 2 only by the lane target (cix-installer)

    def test_every_delivered_row_the_oracle_says_is_in_the_target_is_proposed(self, fixture):
        decisions, summary, port = _pass(fixture)
        assert port.misses == [] and summary["unavailable"] == 0 and summary["abandoned"] == 0
        missing = _in_target(fixture) - _proposed(decisions)
        assert not missing, f"rows already in their target but not proposed for closing: {sorted(missing)}"

    def test_no_row_outside_the_target_is_proposed(self, fixture):
        decisions, _, _ = _pass(fixture)
        extra = _proposed(decisions) - _in_target(fixture)
        assert not extra, f"rows proposed for closing that the oracle says are not in the target: {sorted(extra)}"

    def test_the_pass_counts_every_decision_by_rule_and_every_close_by_proof(self, fixture):
        decisions, summary, _ = _pass(fixture)
        assert sum(summary["rules"].values()) == len(decisions)
        assert summary["rules"]["closure_sweep:superseded:already_in_target"] == 4
        assert summary["rules"][supersede.RULE_LANE_GATED] == 2
        assert summary["would_close"] == 4 and summary["lane_kind_gated"] == 2 and summary["closed"] == 0
        assert sum(summary["by_via"].values()) == 4 and all(
            k.startswith("already_in_target:") for k in summary["by_via"]
        )

    def test_the_mnemos_row_of_the_report_is_proved_by_the_merge_not_by_a_path_list(self, fixture):
        decisions, _, _ = _pass(fixture)
        [seen] = [d for d in decisions if d.job_id.startswith("01a1cc41") and d.rule.startswith(PROPOSAL_RULES)]
        evidence = seen.effect.evidence["evidence"]
        assert seen.rule == "closure_sweep:superseded:already_in_target"
        assert evidence["tree"] == evidence["target_tree"], "merge(target, head) has the target's own tree"
        assert evidence["via"] in ("no_net_change", "tree_equivalent")

    def test_a_cancelled_row_is_never_proposed_even_when_its_work_is_in_the_target(self, fixture):
        cancelled = [r for r in fixture["rows"] if r["status"] == "cancelled"]
        assert cancelled, "the fixture keeps the cancelled FB rows: they must stay out of the pass"
        decisions, _, _ = _pass(fixture)
        assert not {r["job_id"] for r in cancelled} & _proposed(decisions)


class TestTheSameRowsCloseUnderTheGates:
    def test_with_the_lane_kind_open_and_the_switch_on_exactly_those_rows_close(self, fixture):
        decisions, summary, _ = _pass(fixture, mode="on", gates_open=True)
        closes = {d.job_id for d in decisions if d.action == supersede.ACT_CLOSE}
        assert closes == _in_target(fixture)
        assert summary["closed"] == 6 and summary["lane_kind_closed"] == 2 and summary["lane_kind_gated"] == 0

    def test_with_the_lane_gates_closed_the_two_cix_installer_rows_stay_observed_in_dry_run_and_on(self, fixture):
        for mode in ("dry_run", "on"):
            decisions, summary, _ = _pass(fixture, mode=mode, gates_open=False)
            closes = {d.job_id for d in decisions if d.action == supersede.ACT_CLOSE}
            gated = {d.job_id for d in decisions if d.rule == supersede.RULE_LANE_GATED}
            assert len(gated) == 2 and not (closes & gated)
            assert all(
                d.effect.evidence["gated_by"] == ["lane_kind_off", "repo_not_allowed", "bus_lacks_kind"]
                for d in decisions
                if d.rule == supersede.RULE_LANE_GATED
            )


class TestTheLiveConfigurationIsExplained:
    def test_closed_stays_zero_because_of_two_gates_not_because_of_the_proofs(self, fixture):
        _, summary, _ = _pass(fixture)
        gates = closure_sweep.supersede_gates(supersede.config({}), LIVE_CLOSURE_SWEEP_ACTIONS)
        assert summary["would_close"] > 0 and summary["closed"] == 0
        assert gates["closes_blocked_by"] == [
            "mode_dry_run:HIVE_CP_SUPERSEDE",
            "action_not_allowed:close_superseded_by_proof",
        ]

    def test_the_dry_run_flag_on_a_decision_row_is_the_executors_not_the_passs(self):
        # a ``decided`` explanation is never an allowed live action, so every row of the pass reads ``dry_run: true``
        assert supersede.ACT_CLOSE not in LIVE_CLOSURE_SWEEP_ACTIONS
        assert "decided" not in LIVE_CLOSURE_SWEEP_ACTIONS
