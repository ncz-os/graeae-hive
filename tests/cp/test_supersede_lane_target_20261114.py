# ruff: noqa: F811  (the shared fixtures are imported by name and used as arguments)
"""The supersession proof also runs against the LANE's target (fix 3, 2026-11-14 triage).

Live 2026-11-14 03:10Z: 9 cix-installer rows had their whole delivered head inside the lane's target (git-verified on
the repository host), but the supersession pass proved ``contained`` only against the row's OWN base. The bases are
``main`` / ``hv/ncz-rc4-integration-20261107`` / ``hv/ncz-lt-image-line-20261110``: the cix-installer lane merges
into ``ARGONAS``, so ``main`` and the integration lines are not lane targets (``supersede_target_not_lane``), and the
merge train's ``target_mismatch:head_in_target`` only ever emitted a ``wait``. Nothing closed the rows.

The pass now also proves ``already_in_lane_target``: the same test as ``already_in_target``, against
``Context.lane_target[repo]`` (the lane's configured ``target``), for a row whose own base is not a lane target, is
gone, or does not hold the head. Every existing guard stands: self-target and invalid targets, the fix-round
parent/child rule, lane B, the age limits, the proof budget, the compare-and-set close.

Lane B's REVISE (2026-11-14): the lane proof runs ONLY for a row whose own base is not a valid lane target (a
backport row for ``release/x`` that is in ``main`` but not in ``release/x`` has not reached its base); the kind has its
own default-OFF switch, a per-repository allow-list (ARGONAS may lag GitLab), a bus capability probe (an old bus would
cancel plainly, dependents destroyed) and its own per-tick cap.
"""

from __future__ import annotations

import asyncio
import dataclasses
from types import SimpleNamespace

import pytest
from test_supersede_20261113 import (  # noqa: F401  (the fixtures are used by name)
    HOUR,
    NOW,
    _clean,
    _Client,
    _ctx,
    _row,
    _template,
    fx,
    on,
)

from hive.bus.routers import admin
from hive.cp import closure_sweep, live_mergetrain, runner, supersede
from hive.cp.live_registry import Refused

LANE = "ARGONAS"
LANE_ENVS = (supersede.LANE_KIND_ENV, supersede.LANE_KIND_REPOS_ENV, supersede.LANE_KIND_MAX_ENV)


@pytest.fixture(autouse=True)
def _lane_env_clean(monkeypatch):
    for name in LANE_ENVS:
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def lane_env(monkeypatch):
    """The kind's switch on and the repository on its allow-list (what an operator deliberately sets)."""
    monkeypatch.setenv(supersede.LANE_KIND_ENV, "on")
    monkeypatch.setenv(supersede.LANE_KIND_REPOS_ENV, "proj")


CAPABLE = {"api": "v1", "capabilities": {"supersede_kinds": ["already_in_lane_target", "already_in_target"]}}
OLD_BUS = {"api": "v1", "package": "0.0.0", "build": None, "schema": {"expected": 1, "applied": 1}}


def _ctx_lane(fx, *, lane_targets=None, lane_target=None, bus=True, **kw):
    """The cix-installer lane: configured target ``ARGONAS`` (the only branch the lane merges into).

    The kind is fully enabled (switch on, ``proj`` allow-listed, a capable bus) unless a test turns a gate off.
    """
    kw = {"lane_kind_on": True, "lane_kind_repos": frozenset({"proj"}), **kw}
    ctx = _ctx(fx, lane_targets={"proj": (LANE,)} if lane_targets is None else lane_targets, **kw)
    return dataclasses.replace(
        ctx, lane_target={"proj": LANE} if lane_target is None else lane_target, bus_lane_kind=bus
    )


def _delivered(fx, name="hv/x", files=None):
    fx.branch(name, fx.base)
    head = fx.commit(files or {"a.txt": "2\n"}, name)
    fx.push(name)
    return head


def _lane_holds(fx, head):
    """``ARGONAS`` contains ``head`` and has moved on."""
    fx.branch(LANE, head)
    tip = fx.commit({"c.txt": "lane moves on\n"}, "lane moves on")
    fx.push(LANE)
    return tip


def _closes(decisions):
    return [d for d in decisions if d.action == supersede.ACT_CLOSE]


def _kinds(decisions):
    return [d.effect.evidence["kind"] for d in _closes(decisions)]


# ---------------------------------------------------------------------------------------------
# the proof itself
# ---------------------------------------------------------------------------------------------


class TestTheProof:
    def test_a_head_inside_the_lane_target_is_proved_with_the_lane_named(self, fx):
        head = _delivered(fx)
        tip = _lane_holds(fx, head)
        proof = supersede.prove_already_in_lane_target(fx.git(), fx.REPO, head, LANE, tip, "main")
        assert proof["kind"] == supersede.KIND_ALREADY_IN_LANE_TARGET == "already_in_lane_target"
        evidence = proof["evidence"]
        assert evidence["kind"] == "already_in_lane_target"
        assert evidence["head_sha"] == head and evidence["target_tip"] == tip
        assert evidence["target_branch"] == LANE and evidence["lane_target"] == LANE
        assert evidence["own_target"] == "main" and evidence["via"] == "ancestor"

    def test_the_same_content_landed_as_another_commit_is_proved_by_blobs(self, fx):
        head = _delivered(fx, files={"a.txt": "2\n", "b.txt": "2\n"})
        fx.branch(LANE, fx.base)
        fx.commit({"a.txt": "2\n", "b.txt": "2\n"}, "same change, other commit")
        tip = fx.commit({"c.txt": "lane moves on\n"}, "lane moves on")
        fx.push(LANE)
        proof = supersede.prove_already_in_lane_target(fx.git(), fx.REPO, head, LANE, tip, "main")
        assert proof["evidence"]["via"] == "blobs" and proof["evidence"]["files_checked"] == 2

    def test_a_head_the_lane_does_not_hold_is_refuted(self, fx):
        head = _delivered(fx)
        fx.branch(LANE, fx.base)
        tip = fx.commit({"a.txt": "other\n"}, "a different change")
        fx.push(LANE)
        assert supersede.prove_already_in_lane_target(fx.git(), fx.REPO, head, LANE, tip, "main") is None

    def test_the_kind_is_a_close_kind_with_its_own_required_fields(self):
        assert supersede.KIND_ALREADY_IN_LANE_TARGET in supersede.CLOSE_KINDS
        assert supersede.REQUIRED_FIELDS[supersede.KIND_ALREADY_IN_LANE_TARGET] == (
            "head_sha",
            "target_tip",
            "target_branch",
            "lane_target",
        )
        assert "lane_target" in supersede.EVIDENCE_FIELDS and "own_target" in supersede.EVIDENCE_FIELDS


# ---------------------------------------------------------------------------------------------
# the cix shapes: the row's own base is not a lane target
# ---------------------------------------------------------------------------------------------


class TestTheCixShapes:
    def test_a_row_based_on_main_is_closed_against_the_lane_target(self, fx):
        """01a1d0b2-de11: base ``main``, which the cix lane does not merge into; its head is in ARGONAS."""
        head = _delivered(fx)
        tip = _lane_holds(fx, head)
        decisions, summary = supersede.decide([_row("r1", head=head)], _ctx_lane(fx))
        [close] = _closes(decisions)
        assert close.job_id == "r1" and close.rule == "closure_sweep:superseded:already_in_lane_target"
        evidence = close.effect.evidence
        assert evidence["close_reason"] == "superseded:already_in_lane_target"
        assert evidence["target_branch"] == LANE and evidence["target_tip"] == tip
        assert evidence["own_target"] == "main" and evidence["lane_target"] == LANE
        assert evidence["head_sha"] == head
        assert summary["closed"] == 1
        # the row's own, unprovable base is still said out loud (a classification beside the close)
        assert supersede.RULE_TARGET_NOT_LANE in {d.rule for d in decisions}

    def test_a_row_based_on_an_integration_line_no_lane_merges_into(self, fx):
        """01a1ca00-a8c6: base ``hv/ncz-rc4-integration``: the ref exists, no lane merges into it."""
        fx.branch("hv/ncz-rc4-integration", fx.base)
        fx.push("hv/ncz-rc4-integration")
        head = _delivered(fx)
        _lane_holds(fx, head)
        row = _row("r2", head=head, target_branch="hv/ncz-rc4-integration")
        decisions, _ = supersede.decide([row], _ctx_lane(fx))
        assert _kinds(decisions) == ["already_in_lane_target"]

    def test_a_row_whose_base_is_a_retired_branch(self, fx):
        """The base ref is gone (``stale_target``): nothing to prove against it, the lane target still can."""
        head = _delivered(fx)
        _lane_holds(fx, head)
        row = _row("r3", head=head, target_branch="hv/retired-line")
        decisions, _ = supersede.decide([row], _ctx_lane(fx))
        assert _kinds(decisions) == ["already_in_lane_target"]
        assert supersede.RULE_STALE_TARGET in {d.rule for d in decisions}

    def test_a_backport_row_whose_own_base_is_a_lane_target_that_does_not_hold_the_head_is_not_closed(self, fx):
        """HIGH 1: base ``release/x`` IS a lane target and the own-base proof was refuted: the work never reached its
        base, however much ``ARGONAS`` (``main`` of the lane) holds. Closing it would release its dependents."""
        fx.branch("release/x", fx.base)
        fx.push("release/x")
        head = _delivered(fx)
        _lane_holds(fx, head)
        row = _row("r4", head=head, target_branch="release/x")
        decisions, summary = supersede.decide([row], _ctx_lane(fx, lane_targets={"proj": (LANE, "release/*")}))
        assert _closes(decisions) == [] and summary["closed"] == 0
        assert summary["proofs"] == 1  # the own-base proof only: the lane target is not even proved against

    def test_a_cherry_pick_row_for_a_release_branch_stays_in_the_chain(self, fx):
        """The same shape through every lane-target spelling: a glob lane, the lane named in the patterns twice."""
        fx.branch("release/2.1", fx.base)
        fx.push("release/2.1")
        head = _delivered(fx)
        _lane_holds(fx, head)
        for patterns in ((LANE, "release/2.1"), ("release/*",), (LANE, "release/*", "main")):
            row = _row("bp", head=head, target_branch="release/2.1", branch="hv/x")
            decisions, _ = supersede.decide([row], _ctx_lane(fx, lane_targets={"proj": patterns}))
            assert _closes(decisions) == [], patterns
            supersede._PROOFS.clear()

    def test_a_backport_row_whose_head_IS_in_its_own_lane_base_is_the_old_kind(self, fx):
        fx.branch("release/x", fx.base)
        head = _delivered(fx)
        fx.branch("release/x", head)
        fx.commit({"c.txt": "release moves\n"}, "release moves")
        fx.push("release/x")
        _lane_holds(fx, head)
        row = _row("r5", head=head, target_branch="release/x")
        decisions, _ = supersede.decide([row], _ctx_lane(fx, lane_targets={"proj": (LANE, "release/*")}))
        assert _kinds(decisions) == ["already_in_target"]

    def test_a_dry_run_records_the_close_it_would_make(self, fx):
        head = _delivered(fx)
        _lane_holds(fx, head)
        decisions, summary = supersede.decide([_row("r1", head=head)], _ctx_lane(fx, mode="dry_run"))
        seen = [d for d in decisions if d.rule == "closure_sweep:superseded:already_in_lane_target"]
        assert len(seen) == 1 and seen[0].action == "decided"
        assert seen[0].effect.evidence["would_action"] == supersede.ACT_CLOSE
        assert seen[0].effect.evidence["evidence"]["kind"] == "already_in_lane_target"
        assert summary["closed"] == 0 and summary["would_close"] == 1

    def test_off_decides_nothing(self, fx):
        head = _delivered(fx)
        _lane_holds(fx, head)
        assert supersede.decide([_row("r1", head=head)], _ctx_lane(fx, mode="off"))[0] == []


# ---------------------------------------------------------------------------------------------
# what is NOT closed: every existing guard stands
# ---------------------------------------------------------------------------------------------


class TestEveryGuardStands:
    def test_a_head_the_lane_does_not_hold_is_not_closed(self, fx):
        head = _delivered(fx)
        fx.branch(LANE, fx.base)
        fx.commit({"a.txt": "other\n"}, "different")
        fx.push(LANE)
        decisions, _ = supersede.decide([_row("r1", head=head)], _ctx_lane(fx))
        assert _closes(decisions) == []

    def test_no_lane_target_configured_changes_nothing(self, fx):
        head = _delivered(fx)
        _lane_holds(fx, head)
        decisions, _ = supersede.decide([_row("r1", head=head)], _ctx_lane(fx, lane_target={}))
        assert _closes(decisions) == []

    def test_a_lane_target_that_is_the_rows_own_base_is_not_proved_twice(self, fx):
        head = _delivered(fx)
        _lane_holds(fx, head)
        row = _row("r1", head=head, target_branch=LANE)
        decisions, _ = supersede.decide([row], _ctx_lane(fx))
        assert _kinds(decisions) == ["already_in_target"]

    def test_a_refuted_proof_against_the_rows_own_lane_base_is_made_once(self, fx):
        head = _delivered(fx)
        fx.branch(LANE, fx.base)
        fx.commit({"a.txt": "other\n"}, "different")
        fx.push(LANE)
        row = _row("r1", head=head, target_branch=LANE)
        decisions, summary = supersede.decide([row], _ctx_lane(fx))
        assert _closes(decisions) == [] and summary["proofs"] == 1

    def test_a_self_target_row_is_never_closed_by_it(self, fx):
        """A fix-round child (base == its own branch) owns its target: parked, however much the lane holds."""
        head = _delivered(fx, "hv/fr")
        _lane_holds(fx, head)
        row = _row("c1", head=head, branch="hv/fr", target_branch="hv/fr", parent_job_id="p1")
        decisions, summary = supersede.decide([row], _ctx_lane(fx))
        assert _closes(decisions) == []
        assert {d.rule for d in decisions} == {supersede.RULE_SELF_TARGET}
        assert summary["self_target"] == 1

    @pytest.mark.parametrize("bad", ["hv/x~0", "hv/x^{}", "a..b"])
    def test_an_invalid_target_is_never_proved_against_anything(self, fx, bad):
        head = _delivered(fx)
        _lane_holds(fx, head)
        decisions, summary = supersede.decide([_row("r1", head=head, target_branch=bad)], _ctx_lane(fx))
        assert _closes(decisions) == [] and summary["bad_target"] == 1

    def test_an_invalid_lane_target_name_proves_nothing(self, fx):
        head = _delivered(fx)
        _lane_holds(fx, head)
        decisions, _ = supersede.decide([_row("r1", head=head)], _ctx_lane(fx, lane_target={"proj": "ARGONAS~0"}))
        assert _closes(decisions) == []

    def test_a_lane_target_ref_that_does_not_exist_proves_nothing(self, fx):
        head = _delivered(fx)
        decisions, _ = supersede.decide([_row("r1", head=head)], _ctx_lane(fx))  # no ARGONAS branch was pushed
        assert _closes(decisions) == []

    def test_lane_b_rows_are_never_examined(self, fx):
        head = _delivered(fx)
        _lane_holds(fx, head)
        row = _row("r1", head=head, repo="riskyeats-v2")
        ctx = _ctx_lane(fx, lane_targets={"riskyeats-v2": (LANE,)}, lane_target={"riskyeats-v2": LANE})
        decisions, summary = supersede.decide([row], ctx)
        assert decisions == [] and summary["lane_b"] == 1

    def test_a_row_without_its_own_head_is_not_closed(self, fx):
        head = _delivered(fx)
        _lane_holds(fx, head)
        row = _row("r1", head=head, own_head_sha="")
        decisions, _ = supersede.decide([row], _ctx_lane(fx))
        assert _closes(decisions) == []

    def test_a_force_pushed_head_is_a_head_mismatch_not_a_close(self, fx):
        head = _delivered(fx)
        _lane_holds(fx, head)
        fx.branch("unrelated", fx.base)
        stranger = fx.commit({"b.txt": "stranger\n"}, "unrelated")
        fx.push("unrelated")
        row = _row("r1", head=stranger, own_head_sha=head)
        decisions, _ = supersede.decide([row], _ctx_lane(fx))
        assert _closes(decisions) == []
        assert supersede.RULE_HEAD_MISMATCH in {d.rule for d in decisions}

    def test_a_transport_failure_fails_open_parked(self, fx):
        head = _delivered(fx)
        _lane_holds(fx, head)
        fx.port.fail = True
        decisions, summary = supersede.decide([_row("r1", head=head)], _ctx_lane(fx))
        assert _closes(decisions) == [] and summary["unavailable"] >= 1

    def test_the_lane_proof_fails_open_when_only_it_cannot_be_read(self, fx, monkeypatch):
        head = _delivered(fx)
        _lane_holds(fx, head)

        def boom(*args, **kw):
            raise supersede.ProofUnavailable("merge-tree: old git")

        monkeypatch.setattr(supersede.GitFacts, "merge_tree", boom)
        monkeypatch.setattr(supersede.GitFacts, "is_ancestor", lambda self, repo, a, b: False)
        decisions, summary = supersede.decide([_row("r1", head=head)], _ctx_lane(fx))
        assert _closes(decisions) == [] and summary["unavailable"] == 1
        assert any(d.rule == supersede.RULE_UNAVAILABLE for d in decisions)

    def test_the_fix_round_parent_still_closes_only_for_a_real_owner(self, fx):
        """The peer rules are untouched: a parent is not closed on_branch_tip for its own fix-round child."""
        fx.branch("hv/fr", fx.base)
        h1 = fx.commit({"a.txt": "2\n"}, "P's delivery")
        tip = fx.commit({"b.txt": "2\n"}, "the fix round's commit")
        fx.push("hv/fr")
        parent = _row("P", head=h1, branch="hv/fr", state="review_changes_requested", age=20 * HOUR)
        child = _row("C", head=tip, branch="hv/fr", target_branch="hv/fr", parent_job_id="P", age=HOUR)
        decisions, _ = supersede.decide([parent, child], _ctx_lane(fx))
        assert [d for d in decisions if d.action == supersede.ACT_CLOSE and d.job_id == "P"] == []

    def test_a_head_in_its_own_base_is_still_the_old_kind(self, fx):
        head = _delivered(fx)
        fx.branch("main", head)
        fx.commit({"c.txt": "main moves\n"}, "main moves")
        fx.push("main")
        _lane_holds(fx, head)
        ctx = _ctx_lane(fx, lane_targets={"proj": (LANE, "main")})
        decisions, _ = supersede.decide([_row("r1", head=head)], ctx)
        assert _kinds(decisions) == ["already_in_target"]


# ---------------------------------------------------------------------------------------------
# cache, budget, caps
# ---------------------------------------------------------------------------------------------


class TestCacheAndBudget:
    def test_the_second_tick_reuses_the_proof_and_a_moved_lane_target_is_proved_again(self, fx):
        head = _delivered(fx)
        _lane_holds(fx, head)
        # one context per tick, as the sweep builds it (a tick's git seam remembers the refs it resolved)
        first = supersede.decide([_row("r1", head=head)], _ctx_lane(fx))[1]
        assert first["proofs"] == 1
        second = supersede.decide([_row("r1", head=head)], _ctx_lane(fx))[1]
        assert second["proofs"] == 0 and second["cached"] == 1
        fx.branch(LANE, fx.sha(LANE))
        fx.commit({"c.txt": "moves again\n"}, "moves again")
        fx.push(LANE)
        third = supersede.decide([_row("r1", head=head)], _ctx_lane(fx))[1]
        assert third["proofs"] == 1

    def test_a_refuted_lane_proof_is_cached_too(self, fx):
        head = _delivered(fx)
        fx.branch(LANE, fx.base)
        fx.commit({"a.txt": "other\n"}, "different")
        fx.push(LANE)
        supersede.decide([_row("r1", head=head)], _ctx_lane(fx))
        again = supersede.decide([_row("r1", head=head)], _ctx_lane(fx))[1]
        assert again["proofs"] == 0 and again["cached"] == 1

    def test_the_lane_proof_spends_the_per_tick_proof_budget(self, fx):
        head = _delivered(fx)
        _lane_holds(fx, head)
        head2 = _delivered(fx, "hv/y", {"b.txt": "2\n"})
        rows = [_row("r1", head=head, age=9 * HOUR), _row("r2", head=head2, age=8 * HOUR)]
        _, summary = supersede.decide(rows, _ctx_lane(fx, proofs_per_tick=1))
        assert summary["proofs"] == 1 and summary["deferred"] == 1 and summary["closed"] == 1

    def test_one_tick_closes_at_most_max_per_tick(self, fx):
        head = _delivered(fx)
        _lane_holds(fx, head)
        rows = [_row(f"r{i}", head=head, branch="hv/x", age=(9 - i) * HOUR) for i in range(3)]
        _, summary = supersede.decide(rows, _ctx_lane(fx, max_per_tick=1))
        assert summary["closed"] == 1 and summary["capped"] >= 1

    def test_the_cache_is_cleared_by_a_mode_change_as_before(self, fx):
        head = _delivered(fx)
        _lane_holds(fx, head)
        supersede.decide([_row("r1", head=head)], _ctx_lane(fx, mode="dry_run"))
        live = supersede.decide([_row("r1", head=head)], _ctx_lane(fx, mode="on"))[1]
        assert live["proofs"] == 1 and live["closed"] == 1


# ---------------------------------------------------------------------------------------------
# the live close, the bus, and the sweep's wiring
# ---------------------------------------------------------------------------------------------


@pytest.fixture
def lane_tip(monkeypatch):
    """The close handler re-reads the tip of the branch the proof was made against."""
    tips = {}
    monkeypatch.setattr(
        live_mergetrain, "get_port", lambda: SimpleNamespace(current=lambda repo, target: tips.get(target))
    )
    return tips


class _LaneClient(_Client):
    """The bus client: ``list_jobs`` is its one anonymous GET (here ``/v1/version``)."""

    def __init__(self, version=CAPABLE, fail=False):
        super().__init__()
        self.version, self.fail, self.gets = version, fail, []

    def list_jobs(self, path):
        self.gets.append(path)
        if self.fail:
            raise OSError("bus down")
        return self.version


def _entry(fx, status="needs-review"):
    head = _delivered(fx)
    tip = _lane_holds(fx, head)
    [close] = _closes(supersede.decide([_row("r1", head=head, status=status)], _ctx_lane(fx))[0])
    row = {"job_id": "r1", "repo": "proj", "status": status, "head_branch": "hv/x", "state": "x"}
    return close.as_entry(), row, tip


class TestTheCloseAndTheBus:
    @pytest.fixture(autouse=True)
    def _gates_open(self, lane_env):
        pass

    @pytest.mark.parametrize("status", ["needs-review", "done"])
    def test_the_handler_cancels_with_the_lane_evidence(self, fx, on, lane_tip, status):
        entry, row, tip = _entry(fx, status)
        lane_tip[LANE] = tip
        client = _LaneClient()
        closure_sweep.close_superseded_by_proof(client, entry, row)
        [call] = client.calls
        proof = call["fields"]["closure_evidence"]
        assert call["ids"] == ["r1"] and call["status"] == "cancelled" and call["es"] == status
        assert proof["reason"] == "superseded:already_in_lane_target" and proof["kind"] == "already_in_lane_target"
        assert proof["git_proven"] == supersede.PROVEN and proof["target_branch"] == LANE
        assert proof["lane_target"] == LANE and proof["own_target"] == "main" and proof["target_tip"] == tip
        assert "superseded_by_job" not in call["fields"]

    def test_the_handler_refuses_when_the_lane_target_moved(self, fx, on, lane_tip):
        entry, row, _tip = _entry(fx)
        lane_tip[LANE] = "f" * 40
        with pytest.raises(Refused) as why:
            closure_sweep.close_superseded_by_proof(_LaneClient(), entry, row)
        assert "target_moved" in str(why.value)

    def test_the_handler_reads_the_lane_target_not_the_rows_base(self, fx, on, lane_tip):
        entry, row, tip = _entry(fx)
        lane_tip["main"] = "e" * 40  # the row's own base moving is irrelevant: the proof names the lane target
        lane_tip[LANE] = tip
        client = _LaneClient()
        closure_sweep.close_superseded_by_proof(client, entry, row)
        assert len(client.calls) == 1

    @pytest.mark.parametrize("missing", ["target_branch", "lane_target", "target_tip", "head_sha"])
    def test_the_handler_refuses_an_entry_without_a_field_the_proof_names(self, fx, on, lane_tip, missing):
        entry, row, tip = _entry(fx)
        lane_tip[LANE] = tip
        entry["outcome"]["evidence"][missing] = ""
        with pytest.raises(Refused):
            closure_sweep.close_superseded_by_proof(_LaneClient(), entry, row)

    def test_the_handler_refuses_the_switch_and_lane_b(self, fx, monkeypatch, lane_tip):
        entry, row, tip = _entry(fx)
        lane_tip[LANE] = tip
        monkeypatch.setenv(supersede.MODE_ENV, "dry_run")
        with pytest.raises(Refused):
            closure_sweep.close_superseded_by_proof(_LaneClient(), entry, row)
        monkeypatch.setenv(supersede.MODE_ENV, "on")
        with pytest.raises(Refused):
            closure_sweep.close_superseded_by_proof(_LaneClient(), entry, {**row, "repo": "riskyeats"})

    def test_the_bus_table_matches_and_the_kind_releases_dependents_as_satisfied(self):
        assert {f"superseded:{k}": v for k, v in supersede.REQUIRED_FIELDS.items()} == dict(
            admin.SUPERSEDE_REQUIRED_FIELDS
        )
        assert "superseded:already_in_lane_target" in admin.SUPERSEDE_IN_TARGET_REASONS

    def _req(self, **proof):
        return SimpleNamespace(status="cancelled", expected_status="done", fields={"closure_evidence": proof})

    def test_the_bus_closes_a_done_row_on_the_new_proof_with_its_fields(self):
        base = {
            "git_proven": supersede.PROVEN,
            "head_sha": "a" * 40,
            "target_tip": "b" * 40,
            "target_branch": LANE,
            "lane_target": LANE,
        }
        assert admin._superseded_done_close(self._req(reason="superseded:already_in_lane_target", **base))
        for missing in ("target_branch", "lane_target", "target_tip", "head_sha"):
            partial = {k: v for k, v in base.items() if k != missing}
            assert not admin._superseded_done_close(self._req(reason="superseded:already_in_lane_target", **partial))

    def test_the_action_is_still_the_one_allow_listed_close(self):
        assert supersede.ACT_CLOSE == "close_superseded_by_proof"
        assert supersede.RULE_SUPERSEDED + supersede.KIND_ALREADY_IN_LANE_TARGET == (
            "closure_sweep:superseded:already_in_lane_target"
        )


def _bus_get(version, *, raises=False, seen=None):
    """The sweep's anonymous bus GET: the version document, and an empty child listing for everything else."""

    def get(path):
        if path == supersede.BUS_VERSION_PATH:
            if seen is not None:
                seen.append(path)
            if raises:
                raise OSError("bus down")
            return version
        return {"jobs": [], "total": 0}

    return get


class _FakeConn:
    async def execute(self, sql, params=()):
        class _Cursor:
            def fetchall(self_inner):
                return []

        return _Cursor()


class TestInsideTheClosureSweep:
    def test_the_sweep_hands_the_passes_context_the_lanes_configured_target(self, fx, on, monkeypatch):
        """A merge lane ``proj`` merging into ``ARGONAS`` only: the sweep closes a ``main``-based row."""
        from hive.cp.merge_lanes import Lane

        async def lanes(_conn):
            return {"proj": Lane(name="proj", target=LANE, targets=(LANE,))}

        monkeypatch.setattr(runner, "_load_lanes", lanes)
        monkeypatch.setattr(runner, "_load_lanes_recorded", lanes)
        head = _delivered(fx)
        _lane_holds(fx, head)
        proof = closure_sweep.git_proof_via(fx.port)
        monkeypatch.setenv(supersede.LANE_KIND_ENV, "on")
        monkeypatch.setenv(supersede.LANE_KIND_REPOS_ENV, "proj")

        async def work():
            return await closure_sweep.decide(
                _FakeConn(), [_row("r1", head=head)], now=NOW, git_proof=proof, get=_bus_get(CAPABLE)
            )

        entries, _ = asyncio.run(work())
        closes = [e for e in entries if e.get("action") == supersede.ACT_CLOSE]
        assert [e["rule"] for e in closes] == ["closure_sweep:superseded:already_in_lane_target"]

    def test_a_glob_target_is_not_a_lane_branch(self, fx, on, monkeypatch):
        from hive.cp.merge_lanes import Lane

        async def lanes(_conn):
            return {"proj": Lane(name="proj", target="release-img/*", targets=("release-img/*",))}

        monkeypatch.setattr(runner, "_load_lanes", lanes)
        monkeypatch.setattr(runner, "_load_lanes_recorded", lanes)
        head = _delivered(fx)
        _lane_holds(fx, head)
        proof = closure_sweep.git_proof_via(fx.port)
        monkeypatch.setenv(supersede.LANE_KIND_ENV, "on")
        monkeypatch.setenv(supersede.LANE_KIND_REPOS_ENV, "proj")
        entries, _ = asyncio.run(
            closure_sweep.decide(_FakeConn(), [_row("r1", head=head)], now=NOW, git_proof=proof, get=_bus_get(CAPABLE))
        )
        assert [e for e in entries if e.get("action") == supersede.ACT_CLOSE] == []


# ---------------------------------------------------------------------------------------------
# lane B's REVISE: the gates (switch, allow-list, bus capability) and the kind's own cap
# ---------------------------------------------------------------------------------------------


def _lane_scenario(fx):
    head = _delivered(fx)
    _lane_holds(fx, head)
    return [_row("r1", head=head)]


class TestTheGates:
    def test_the_defaults_propose_nothing(self, fx):
        """A fresh config: switch off, no repository, capability unknown: the kind is never proposed."""
        rows = _lane_scenario(fx)
        cfg = supersede.config({})
        assert cfg.lane_kind_on is False and cfg.lane_kind_repos == frozenset() and cfg.lane_kind_max_per_tick == 2
        ctx = dataclasses.replace(_ctx(fx, lane_targets={"proj": (LANE,)}), cfg=cfg, lane_target={"proj": LANE})
        ctx = dataclasses.replace(ctx, cfg=dataclasses.replace(cfg, mode="on"))
        decisions, summary = supersede.decide(rows, ctx)
        assert _closes(decisions) == [] and summary["closed"] == 0

    def test_the_switch_off_proposes_nothing(self, fx):
        decisions, _ = supersede.decide(_lane_scenario(fx), _ctx_lane(fx, lane_kind_on=False))
        assert _closes(decisions) == []

    def test_an_empty_allow_list_proposes_nothing(self, fx):
        decisions, _ = supersede.decide(_lane_scenario(fx), _ctx_lane(fx, lane_kind_repos=frozenset()))
        assert _closes(decisions) == []

    def test_a_repository_not_on_the_allow_list_proposes_nothing(self, fx):
        """GitLab is canonical: ARGONAS may lag it. A repository joins the list only when ARGONAS == canonical."""
        decisions, _ = supersede.decide(_lane_scenario(fx), _ctx_lane(fx, lane_kind_repos=frozenset({"cix-installer"})))
        assert _closes(decisions) == []

    def test_a_bus_that_does_not_advertise_the_kind_proposes_nothing(self, fx):
        decisions, summary = supersede.decide(_lane_scenario(fx), _ctx_lane(fx, bus=False))
        assert _closes(decisions) == [] and summary["closed"] == 0 and summary["would_close"] == 0

    def test_all_three_gates_open_close_it(self, fx):
        assert _kinds(supersede.decide(_lane_scenario(fx), _ctx_lane(fx))[0]) == ["already_in_lane_target"]

    def test_the_gates_do_not_touch_the_old_kinds(self, fx):
        """A head inside its OWN lane base still closes as ``already_in_target`` with every lane gate closed."""
        head = _delivered(fx)
        fx.branch("main", head)
        fx.commit({"c.txt": "main moves\n"}, "main moves")
        fx.push("main")
        ctx = _ctx_lane(
            fx, lane_targets={"proj": ("main",)}, lane_kind_on=False, lane_kind_repos=frozenset(), bus=False
        )
        assert _kinds(supersede.decide([_row("r1", head=head)], ctx)[0]) == ["already_in_target"]

    @pytest.mark.parametrize(
        "raw,want",
        [
            ("on", True),
            ("1", True),
            ("true", True),
            ("Yes", True),
            ("", False),
            ("off", False),
            ("0", False),
            ("dry_run", False),
            ("enabled", False),
        ],
    )
    def test_only_on_one_true_yes_turn_the_switch_on(self, raw, want):
        assert supersede.lane_kind_switch({supersede.LANE_KIND_ENV: raw}) is want

    def test_the_allow_list_is_comma_separated_and_lower_cased(self):
        env = {supersede.LANE_KIND_REPOS_ENV: " Proj , cix-installer,,"}
        assert supersede.lane_kind_repo_set(env) == frozenset({"proj", "cix-installer"})
        assert supersede.lane_kind_repo_set({}) == frozenset()

    def test_the_switch_and_the_list_both_gate_the_helper_the_handler_uses(self):
        both = {supersede.LANE_KIND_ENV: "on", supersede.LANE_KIND_REPOS_ENV: "proj"}
        assert supersede.lane_kind_allowed("proj", both) and supersede.lane_kind_allowed("PROJ", both)
        assert not supersede.lane_kind_allowed("other", both)
        assert not supersede.lane_kind_allowed("proj", {supersede.LANE_KIND_REPOS_ENV: "proj"})
        assert not supersede.lane_kind_allowed("proj", {supersede.LANE_KIND_ENV: "on"})

    def test_the_capability_parser_wants_the_exact_kind(self):
        assert supersede.bus_lane_kind_capable(CAPABLE)
        for bad in (
            OLD_BUS,
            None,
            [],
            "x",
            {},
            {"capabilities": None},
            {"capabilities": {"supersede_kinds": None}},
            {"capabilities": {"supersede_kinds": ["already_in_target"]}},
            {"capabilities": {"supersede_kinds": "already_in_lane_target"}},
        ):
            assert not supersede.bus_lane_kind_capable(bad), bad


class TestTheOrderTrapWithAFakeOldBus:
    """CP deployed and ``HIVE_CP_SUPERSEDE=on`` BEFORE the bus learned the kind: nothing may be proposed or executed."""

    @pytest.fixture(autouse=True)
    def _gates(self, lane_env, monkeypatch):
        from hive.cp.merge_lanes import Lane

        async def lanes(_conn):
            return {"proj": Lane(name="proj", target=LANE, targets=(LANE,))}

        monkeypatch.setattr(runner, "_load_lanes", lanes)
        monkeypatch.setattr(runner, "_load_lanes_recorded", lanes)

    def _sweep(self, fx, get, monkeypatch=None):
        proof = closure_sweep.git_proof_via(fx.port)
        rows = _lane_scenario(fx)
        entries, _ = asyncio.run(closure_sweep.decide(_FakeConn(), rows, now=NOW, git_proof=proof, get=get))
        return [e for e in entries if e.get("action") == supersede.ACT_CLOSE]

    def test_the_capable_bus_gets_the_proposal(self, fx, on):
        seen = []
        assert len(self._sweep(fx, _bus_get(CAPABLE, seen=seen))) == 1
        assert seen == [supersede.BUS_VERSION_PATH]

    def test_an_old_bus_without_the_field_gets_no_proposal(self, fx, on):
        assert self._sweep(fx, _bus_get(OLD_BUS)) == []

    def test_an_old_bus_that_404s_the_version_route_gets_no_proposal(self, fx, on):
        assert (
            self._sweep(fx, lambda path: None if path == supersede.BUS_VERSION_PATH else {"jobs": [], "total": 0}) == []
        )

    def test_a_failed_probe_gets_no_proposal(self, fx, on):
        assert self._sweep(fx, _bus_get(CAPABLE, raises=True)) == []

    def test_no_bus_reader_at_all_gets_no_proposal(self, fx, on):
        assert self._sweep(fx, None) == []

    def test_a_bus_that_lists_other_kinds_only_gets_no_proposal(self, fx, on):
        other = {"capabilities": {"supersede_kinds": ["already_in_target", "newer_sibling"]}}
        assert self._sweep(fx, _bus_get(other)) == []

    def test_the_bus_is_not_asked_when_the_switch_is_off_or_the_list_empty(self, fx, on, monkeypatch):
        seen = []
        monkeypatch.setenv(supersede.LANE_KIND_ENV, "off")
        assert self._sweep(fx, _bus_get(CAPABLE, seen=seen)) == [] and seen == []
        monkeypatch.setenv(supersede.LANE_KIND_ENV, "on")
        monkeypatch.setenv(supersede.LANE_KIND_REPOS_ENV, "")
        assert self._sweep(fx, _bus_get(CAPABLE, seen=seen)) == [] and seen == []

    # the same trap at write time: the bus may have been rolled back between the decision and the close
    def _entry_and_row(self, fx, lane_tip):
        entry, row, tip = _entry(fx)
        lane_tip[LANE] = tip
        return entry, row

    def test_the_handler_refuses_an_old_bus_without_a_call(self, fx, on, lane_tip):
        entry, row = self._entry_and_row(fx, lane_tip)
        client = _LaneClient(version=OLD_BUS)
        with pytest.raises(Refused) as why:
            closure_sweep.close_superseded_by_proof(client, entry, row)
        assert "bus_lacks_lane_kind" in str(why.value) and client.calls == []

    def test_the_handler_refuses_when_the_probe_fails(self, fx, on, lane_tip):
        entry, row = self._entry_and_row(fx, lane_tip)
        client = _LaneClient(fail=True)
        with pytest.raises(Refused) as why:
            closure_sweep.close_superseded_by_proof(client, entry, row)
        assert "bus_capability_unknown" in str(why.value) and client.calls == []

    def test_the_handler_refuses_a_client_that_cannot_probe(self, fx, on, lane_tip):
        entry, row = self._entry_and_row(fx, lane_tip)
        client = _Client()  # no GET at all
        with pytest.raises(Refused):
            closure_sweep.close_superseded_by_proof(client, entry, row)
        assert client.calls == []

    def test_the_handler_refuses_when_the_switch_or_the_list_was_turned_off_meanwhile(
        self, fx, on, lane_tip, monkeypatch
    ):
        entry, row = self._entry_and_row(fx, lane_tip)
        monkeypatch.setenv(supersede.LANE_KIND_ENV, "off")
        with pytest.raises(Refused) as why:
            closure_sweep.close_superseded_by_proof(_LaneClient(), entry, row)
        assert "lane_kind_off" in str(why.value)
        monkeypatch.setenv(supersede.LANE_KIND_ENV, "on")
        monkeypatch.setenv(supersede.LANE_KIND_REPOS_ENV, "other")
        with pytest.raises(Refused) as why:
            closure_sweep.close_superseded_by_proof(_LaneClient(), entry, row)
        assert "lane_kind_repo_not_allowed" in str(why.value)

    def test_the_handler_does_not_probe_for_the_old_kinds(self, fx, on, monkeypatch):
        """The old kinds need none of the lane gates (the bus has known them since 2026-11-13)."""
        from test_supersede_20261113 import _LAST_TIP, _close_entry

        monkeypatch.setattr(
            live_mergetrain, "get_port", lambda: SimpleNamespace(current=lambda repo, target: _LAST_TIP["main"])
        )
        monkeypatch.delenv(supersede.LANE_KIND_ENV)
        entry, row = _close_entry(fx)
        client = _Client()
        closure_sweep.close_superseded_by_proof(client, entry, row)
        assert len(client.calls) == 1


class TestTheBusAdvertisesTheKind:
    def test_supersede_kinds_lists_every_kind_of_the_table_including_the_lane_kind(self):
        kinds = admin.supersede_kinds()
        assert kinds == sorted(k for k in supersede.CLOSE_KINDS)
        assert supersede.KIND_ALREADY_IN_LANE_TARGET in kinds

    def test_the_version_route_carries_it_and_the_cp_parser_reads_it(self, monkeypatch):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient

        from hive.bus.routers import system

        monkeypatch.setenv("HIVE_BACKEND", "sqlite")
        api = FastAPI()
        api.include_router(system.router)
        body = TestClient(api).get(supersede.BUS_VERSION_PATH).json()
        assert body["capabilities"]["supersede_kinds"] == admin.supersede_kinds()
        assert supersede.bus_lane_kind_capable(body)

    def test_a_bus_whose_table_lacks_the_kind_does_not_advertise_it(self, monkeypatch):
        table = {k: v for k, v in admin.SUPERSEDE_REQUIRED_FIELDS.items() if k != "superseded:already_in_lane_target"}
        monkeypatch.setattr(admin, "SUPERSEDE_REQUIRED_FIELDS", table)
        assert "already_in_lane_target" not in admin.supersede_kinds()
        assert not supersede.bus_lane_kind_capable({"capabilities": {"supersede_kinds": admin.supersede_kinds()}})


class TestTheKindsOwnCapAndDryRun:
    def _three(self, fx):
        """Three rows on three branches, each changing its own file; one lane commit holds all three."""
        rows = []
        for i, name in enumerate(("a.txt", "b.txt", "c.txt")):
            fx.branch(f"hv/r{i}", fx.base)
            rows.append(_row(f"r{i}", head=fx.commit({name: "2\n"}, f"r{i}"), branch=f"hv/r{i}", age=(9 - i) * HOUR))
            fx.push(f"hv/r{i}")
        fx.branch(LANE, fx.base)
        fx.commit({"a.txt": "2\n", "b.txt": "2\n", "c.txt": "2\n"}, "lane holds all three")
        fx.commit({"d.txt": "lane moves on\n"}, "lane moves on")
        fx.push(LANE)
        return rows

    def test_the_default_cap_is_two_per_tick(self, fx):
        decisions, summary = supersede.decide(self._three(fx), _ctx_lane(fx))
        assert len(_closes(decisions)) == 2 and summary["closed"] == 2
        assert summary["lane_kind_closed"] == 2 and summary["lane_kind_capped"] == 1

    def test_the_cap_is_separate_from_the_general_cap(self, fx):
        """A general cap of 10 does not lift the kind's cap of 1; and the capped rows do not use up general slots."""
        decisions, summary = supersede.decide(self._three(fx), _ctx_lane(fx, lane_kind_max_per_tick=1, max_per_tick=10))
        assert summary["closed"] == 1 and summary["lane_kind_capped"] == 2 and summary["capped"] == 0

    def test_a_cap_of_zero_closes_none(self, fx):
        decisions, summary = supersede.decide(self._three(fx), _ctx_lane(fx, lane_kind_max_per_tick=0))
        assert _closes(decisions) == [] and summary["lane_kind_capped"] == 3

    def test_the_cap_env_is_read_and_defaults_to_two(self):
        assert supersede.config({}).lane_kind_max_per_tick == 2
        assert supersede.config({supersede.LANE_KIND_MAX_ENV: "5"}).lane_kind_max_per_tick == 5
        assert supersede.config({supersede.LANE_KIND_MAX_ENV: "0"}).lane_kind_max_per_tick == 0
        assert supersede.config({supersede.LANE_KIND_MAX_ENV: "junk"}).lane_kind_max_per_tick == 2

    def test_the_dry_run_records_what_it_would_close_and_is_capped_the_same_way(self, fx):
        decisions, summary = supersede.decide(self._three(fx), _ctx_lane(fx, mode="dry_run"))
        would = [d for d in decisions if d.rule == "closure_sweep:superseded:already_in_lane_target"]
        assert len(would) == 2 and all(d.action == "decided" for d in would)
        assert all(d.effect.evidence["would_action"] == supersede.ACT_CLOSE for d in would)
        assert summary["closed"] == 0 and summary["would_close"] == 2 and summary["lane_kind_would_close"] == 2
        assert summary["lane_kind_capped"] == 1
        assert _closes(decisions) == []

    def test_the_dry_run_with_a_gate_closed_records_nothing_for_the_kind(self, fx):
        decisions, summary = supersede.decide(self._three(fx), _ctx_lane(fx, mode="dry_run", bus=False))
        assert [d for d in decisions if "already_in_lane_target" in d.rule] == [] and summary["would_close"] == 0


# ---------------------------------------------------------------------------------------------
# lane B's follow-ups (2026-11-14): target spelling, config overflow, oldest-first capping
# ---------------------------------------------------------------------------------------------


class TestTargetSpelling:
    """A base spelled ``refs/heads/release/x`` or ``Release/x`` is the lane's ``release/x`` whose work is not in it."""

    def _backport(self, fx):
        fx.branch("release/x", fx.base)
        fx.push("release/x")
        head = _delivered(fx)
        _lane_holds(fx, head)  # ``main`` of the lane holds the change; ``release/x`` does not
        return head

    @pytest.mark.parametrize("spelling", ["Release/x", "RELEASE/X", "release/X"])
    def test_a_case_misspelled_lane_base_is_never_closed_against_the_other_lane_target(self, fx, spelling):
        head = self._backport(fx)
        row = _row("r1", head=head, target_branch=spelling)
        decisions, summary = supersede.decide([row], _ctx_lane(fx, lane_targets={"proj": (LANE, "release/*")}))
        assert _closes(decisions) == [] and summary["closed"] == 0
        assert supersede.RULE_STALE_TARGET in {d.rule for d in decisions}  # classified, and said out loud
        assert summary["proofs"] == 0  # no lane proof was even attempted

    def test_the_exact_pattern_spelling_is_covered_too(self, fx):
        head = self._backport(fx)
        row = _row("r1", head=head, target_branch="Release/x")
        decisions, _ = supersede.decide([row], _ctx_lane(fx, lane_targets={"proj": (LANE, "release/x")}))
        assert _closes(decisions) == []

    def test_a_refs_heads_spelled_lane_base_resolves_as_the_lane_target_and_is_not_closed(self, fx):
        """``refs/heads/release/x`` is ``release/x``: a valid lane target whose own proof is refuted (not stale)."""
        head = self._backport(fx)
        row = _row("r1", head=head, target_branch="refs/heads/release/x")
        decisions, summary = supersede.decide([row], _ctx_lane(fx, lane_targets={"proj": (LANE, "release/*")}))
        assert _closes(decisions) == [] and summary["closed"] == 0
        assert summary["stale_target"] == 0 and summary["proofs"] == 1  # the own-base proof only

    def test_a_refs_heads_spelled_base_whose_head_is_in_it_is_closed_against_it(self, fx):
        fx.branch("release/x", fx.base)
        head = fx.commit({"a.txt": "2\n"}, "in release")
        fx.push("release/x")
        row = _row("r1", head=head, target_branch="refs/heads/release/x", branch="hv/x")
        decisions, _ = supersede.decide([row], _ctx_lane(fx, lane_targets={"proj": (LANE, "release/*")}))
        assert _kinds(decisions) == ["already_in_target"]
        assert _closes(decisions)[0].effect.evidence["target_branch"] == "release/x"

    def test_a_refs_heads_spelled_non_lane_base_still_gets_the_lane_proof(self, fx):
        head = _delivered(fx)
        _lane_holds(fx, head)
        decisions, _ = supersede.decide([_row("r1", head=head, target_branch="refs/heads/main")], _ctx_lane(fx))
        assert _kinds(decisions) == ["already_in_lane_target"]
        assert _closes(decisions)[0].effect.evidence["own_target"] == "main"

    @pytest.mark.parametrize("spelling", ["argonas", "refs/heads/ARGONAS", "Argonas"])
    def test_the_lane_target_under_another_spelling_is_the_rows_own_base(self, fx, spelling):
        """Not proved a second time as a "lane" target; a refuted own-base proof stays refuted."""
        head = _delivered(fx)
        fx.branch(LANE, fx.base)
        fx.commit({"a.txt": "other\n"}, "different")
        fx.push(LANE)
        decisions, _ = supersede.decide([_row("r1", head=head, target_branch=spelling)], _ctx_lane(fx))
        assert _closes(decisions) == []

    def test_a_refs_heads_spelled_lane_target_config_still_proves(self, fx):
        head = _delivered(fx)
        _lane_holds(fx, head)
        decisions, _ = supersede.decide(
            [_row("r1", head=head)], _ctx_lane(fx, lane_target={"proj": "refs/heads/" + LANE})
        )
        assert _kinds(decisions) == ["already_in_lane_target"]
        assert _closes(decisions)[0].effect.evidence["lane_target"] == LANE

    def test_peers_group_by_the_prefix_free_target(self):
        assert supersede._target_of({"target_branch": " refs/heads/release/x "}) == "release/x"
        assert supersede._target_of({"base_branch": "Release/x"}) == "Release/x"  # a ref is case-sensitive
        peer, row = {"target_branch": "refs/heads/main", "head_branch": "hv/p"}, {"base_branch": "main"}
        assert supersede.valid_peer(row, peer, {}) is True  # the same branch under two spellings is one target
        assert supersede.valid_peer({"base_branch": "Release/x"}, peer, {}) is False
        assert supersede._is_lane_target(
            SimpleNamespace(lane_targets={"proj": ("refs/heads/release/*",)}), "proj", "refs/heads/release/x"
        )
        assert not supersede._is_lane_target(
            SimpleNamespace(lane_targets={"proj": ("release/*",)}), "proj", "Release/x"
        )

    def test_a_self_target_under_another_spelling_is_still_a_self_target(self, fx):
        head = _delivered(fx, "hv/fr")
        _lane_holds(fx, head)
        row = _row("c1", head=head, branch="hv/fr", target_branch="refs/heads/HV/fr", parent_job_id="p1")
        decisions, summary = supersede.decide([row], _ctx_lane(fx))
        assert _closes(decisions) == [] and summary["self_target"] == 1

    @pytest.mark.parametrize("own", ["refs/heads/argonas", "ARGONAS", "argonas"])
    def test_the_handler_refuses_a_lane_close_whose_own_base_is_the_lane_target(self, fx, on, lane_tip, lane_env, own):
        entry, row, tip = _entry(fx)
        lane_tip[LANE] = tip
        entry["outcome"]["evidence"]["own_target"] = own
        with pytest.raises(Refused) as why:
            closure_sweep.close_superseded_by_proof(_LaneClient(), entry, row)
        assert "lane_target_is_own_base" in str(why.value)
        entry["outcome"]["evidence"]["own_target"] = "main"
        entry["inputs"]["target_branch"] = own
        with pytest.raises(Refused):
            closure_sweep.close_superseded_by_proof(_LaneClient(), entry, row)

    def test_the_handler_normalises_the_target_it_re_reads(self, fx, on, lane_tip, lane_env):
        entry, row, tip = _entry(fx)
        lane_tip[LANE] = tip
        entry["outcome"]["evidence"]["target_branch"] = "refs/heads/" + LANE
        entry["outcome"]["evidence"]["lane_target"] = "refs/heads/" + LANE
        client = _LaneClient()
        closure_sweep.close_superseded_by_proof(client, entry, row)  # reads the tip of ``ARGONAS``
        assert len(client.calls) == 1


class TestConfigAndOrder:
    @pytest.mark.parametrize("junk", ["inf", "-inf", "nan", "1e999", "-1", "x"])
    def test_a_non_finite_cap_is_the_default_and_never_raises(self, junk):
        assert supersede.config({supersede.LANE_KIND_MAX_ENV: junk}).lane_kind_max_per_tick == 2
        assert (
            supersede.config({supersede.PROOFS_PER_TICK_ENV: junk}).proofs_per_tick == supersede.DEFAULT_PROOFS_PER_TICK
        )
        cfg = supersede.config({supersede.MAX_PER_TICK_ENV: junk, supersede.TIME_BUDGET_ENV: junk})
        assert (
            cfg.max_per_tick == supersede.DEFAULT_MAX_PER_TICK and cfg.time_budget_s == supersede.DEFAULT_TIME_BUDGET_S
        )

    def test_the_oldest_rows_win_the_kinds_cap_whatever_the_order_they_arrive_in(self, fx):
        rows = TestTheKindsOwnCapAndDryRun()._three(fx)  # r0 is the oldest (9 h), r2 the newest (7 h)
        for order in (list(reversed(rows)), [rows[1], rows[2], rows[0]]):
            decisions, summary = supersede.decide(order, _ctx_lane(fx, lane_kind_max_per_tick=1))
            assert [d.job_id for d in _closes(decisions)] == ["r0"]
            assert summary["lane_kind_capped"] == 2
        decisions, _ = supersede.decide(list(reversed(rows)), _ctx_lane(fx))
        assert {d.job_id for d in _closes(decisions)} == {"r0", "r1"}

    def test_equal_ages_fall_back_to_the_id_not_the_arrival_order(self, fx):
        rows = TestTheKindsOwnCapAndDryRun()._three(fx)
        for row in rows:
            row["entered_at"] = NOW - 5 * HOUR
        decisions, _ = supersede.decide(list(reversed(rows)), _ctx_lane(fx, lane_kind_max_per_tick=1))
        assert [d.job_id for d in _closes(decisions)] == ["r0"]
