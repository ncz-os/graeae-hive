"""Deterministic supersession proofs and hard age limits for the review/merge chain (operator 2026-11-13).

"The older the backlog gets the higher the risk of the code being superseded. We need a process that checks for
superseded code so we can remove older code from the review chain." and "We cannot have hours long and days long
gaps on review and merge."

Every proof here runs on a REAL git repository built in ``tmp_path`` (no network); the port is a local
``run_git(repo, *args)`` exactly like :class:`hive.cp.live_mergetrain.SshMergePort`'s, so the commands are the ones
the repository host's forced command accepts. Pinned:

* (a) ``already_in_target`` -- every file the row changed has the same blob at the target tip (one differing blob
  refutes it); (b) ``newer_sibling`` -- a newer non-closed row on the same repo and target covers every changed
  file, by containing the tip or by identical blobs; (c) ``base_stale`` -- merge-tree conflict AND old enough,
  classification only; (d) the existing branch-tip proofs (``merged_via_tip``, ``on_branch_tip``);
* a proof that cannot be computed FAILS OPEN (the row stays, parked with the reason); lane B is never touched;
* ``HIVE_CP_SUPERSEDE=off|dry_run|on`` (default dry_run: decisions recorded, nothing executed); the per-tick cap;
* the hard age limits: review escalation, stale-review re-derivation on the current base, the merge-ready block
  classification (one decision per row per hour; a conflict is ``stale_base``);
* the live handlers refuse unless the switch is ``on`` and the entry carries its proof.
"""

from __future__ import annotations

import asyncio
import dataclasses
import os
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from hive.cp import closure_sweep, live_registry, runner, supersede
from hive.cp.live_registry import Refused

NOW = 1_800_000_000.0
HOUR = 3600.0


# ---------------------------------------------------------------------------
# a real repository and the port the control plane reaches it through
# ---------------------------------------------------------------------------


#: a hermetic git: no user or system configuration (hooks, templates, identity) can reach the fixtures
_HERMETIC = {"GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}


def _git(cwd: Path, *args: str) -> str:
    env = {
        **os.environ,
        **_HERMETIC,
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@example.invalid",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@example.invalid",
    }
    done = subprocess.run(["git", *args], cwd=cwd, env=env, capture_output=True, text=True, check=False)
    assert done.returncode == 0, f"git {' '.join(args)}: {done.stderr}"
    return done.stdout.strip()


class LocalPort:
    """``run_git(repo, *args)`` over a local bare repository: the shape of ``SshMergePort.run_git``."""

    def __init__(self, root: Path, *, fail: bool = False):
        self.root, self.fail, self.calls = root, fail, []

    def run_git(self, repo, *args):
        self.calls.append((repo, *args))
        if self.fail:
            raise OSError("no route to host")
        done = subprocess.run(
            ["git", f"--git-dir={self.root / (repo + '.git')}", *args],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, **_HERMETIC},
        )
        return done.returncode, done.stdout.strip(), done.stderr.strip()


class Fx:
    """``proj.git`` with ``main`` at a base commit holding a.txt, b.txt, c.txt."""

    REPO = "proj"

    def __init__(self, tmp: Path, *, template: Path | None = None):
        self.work = tmp / "work"
        self.bare = tmp / "git" / f"{self.REPO}.git"
        self.port = LocalPort(tmp / "git")
        if template is not None:  # a copy of the shared base: a few file copies instead of a dozen git processes
            shutil.copytree(template / "work", self.work, symlinks=True)
            shutil.copytree(template / "git", tmp / "git", symlinks=True)
            _git(self.work, "remote", "set-url", "origin", str(self.bare))
            self.base = _git(self.work, "rev-parse", "main")
            return
        self.work.mkdir(parents=True)
        self.bare.parent.mkdir(parents=True)
        _git(self.work, "init", "-q", "-b", "main")
        _git(self.work, "init", "-q", "--bare", "-b", "main", str(self.bare))
        _git(self.work, "remote", "add", "origin", str(self.bare))
        self.base = self.commit({"a.txt": "1\n", "b.txt": "1\n", "c.txt": "1\n"}, "base")
        self.push("main")

    def commit(self, files: dict[str, str | None], message: str) -> str:
        for name, text in files.items():
            if text is None:
                _git(self.work, "rm", "-q", name)
            else:
                (self.work / name).write_text(text)
                _git(self.work, "add", name)
        _git(self.work, "commit", "-q", "-m", message)
        return _git(self.work, "rev-parse", "HEAD")

    def branch(self, name: str, start: str) -> None:
        _git(self.work, "checkout", "-q", "-B", name, start)

    def push(self, *names: str) -> None:
        _git(self.work, "push", "-q", "-f", "origin", *[f"refs/heads/{n}:refs/heads/{n}" for n in names])

    def sha(self, ref: str) -> str:
        return _git(self.work, "rev-parse", ref)

    def git(self) -> supersede.GitFacts:
        return supersede.GitFacts(self.port)


@pytest.fixture(scope="module")
def _template(tmp_path_factory):
    root = tmp_path_factory.mktemp("template")
    Fx(root)
    return root


@pytest.fixture
def fx(tmp_path, _template):
    return Fx(tmp_path, template=_template)


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for name in (
        supersede.MODE_ENV,
        supersede.STALE_BASE_AGE_ENV,
        supersede.REVIEW_ESCALATE_ENV,
        supersede.REVIEW_STALE_ENV,
        supersede.MERGE_ESCALATE_ENV,
        supersede.MAX_PER_TICK_ENV,
        supersede.PROOFS_PER_TICK_ENV,
        supersede.TIME_BUDGET_ENV,
        "HIVE_CP_LIVE_EXCLUDE_REPOS",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(supersede, "_PROOFS", {})
    monkeypatch.setattr(supersede, "_IMMUTABLE", {})
    monkeypatch.setattr(supersede, "_CACHE_MODE", None)
    monkeypatch.setattr(supersede, "_NO_OPEN_CHILDREN", {}, raising=False)

    # the sweep reads the merge lanes through the runner; the fixtures' repository has one lane, into ``main``
    from hive.cp import runner
    from hive.cp.merge_lanes import Lane

    async def lanes(_conn):
        return {"proj": Lane(name="proj", target="main", targets=("main",))}

    monkeypatch.setattr(runner, "_load_lanes", lanes)
    monkeypatch.setattr(runner, "_load_lanes_recorded", lanes)
    monkeypatch.setenv("HIVE_REVIEW_POLICY", "off")


def _land_same_content(fx: Fx, files: dict[str, str]) -> str:
    """The row's change lands on main as a DIFFERENT commit with the same blobs, then main moves on."""
    fx.branch("main", fx.base)
    fx.commit(files, "same change, other commit")
    tip = fx.commit({"c.txt": "main moved\n"}, "main moves on")
    fx.push("main")
    return tip


# ---------------------------------------------------------------------------
# (a) already_in_target
# ---------------------------------------------------------------------------


class TestAlreadyInTarget:
    def test_every_changed_file_has_the_same_blob_at_the_target_tip(self, fx):
        fx.branch("hv/x", fx.base)
        head = fx.commit({"a.txt": "2\n", "b.txt": "2\n"}, "x")
        fx.push("hv/x")
        tip = _land_same_content(fx, {"a.txt": "2\n", "b.txt": "2\n"})
        proof = supersede.prove_already_in_target(fx.git(), fx.REPO, head, tip)
        assert proof["kind"] == supersede.KIND_ALREADY_IN_TARGET
        evidence = proof["evidence"]
        assert evidence["head_sha"] == head and evidence["target_tip"] == tip
        assert evidence["files_checked"] == 2 and evidence["merge_base"] == fx.base

    def test_one_differing_blob_refutes_it(self, fx):
        fx.branch("hv/x", fx.base)
        head = fx.commit({"a.txt": "2\n", "b.txt": "2\n"}, "x")
        fx.push("hv/x")
        tip = _land_same_content(fx, {"a.txt": "2\n", "b.txt": "3\n"})
        assert supersede.prove_already_in_target(fx.git(), fx.REPO, head, tip) is None

    def test_a_head_that_is_an_ancestor_of_the_target_is_in_it(self, fx):
        fx.branch("hv/x", fx.base)
        head = fx.commit({"a.txt": "2\n"}, "x")
        fx.push("hv/x")
        fx.branch("main", head)
        tip = fx.commit({"c.txt": "later\n"}, "later")
        fx.push("main")
        proof = supersede.prove_already_in_target(fx.git(), fx.REPO, head, tip)
        assert proof["kind"] == supersede.KIND_ALREADY_IN_TARGET
        assert proof["evidence"]["via"] == "ancestor"

    def test_a_head_that_changes_nothing_net_has_nothing_left_to_land(self, fx):
        fx.branch("hv/x", fx.base)
        fx.commit({"a.txt": "2\n"}, "change")
        head = fx.commit({"a.txt": "1\n"}, "change it back")
        fx.push("hv/x")
        fx.branch("main", fx.base)
        tip = fx.commit({"c.txt": "main moves\n"}, "main moves on")
        fx.push("main")
        proof = supersede.prove_already_in_target(fx.git(), fx.REPO, head, tip)
        assert proof["evidence"]["via"] == "no_net_change" and proof["evidence"]["files_checked"] == 0

    def test_a_file_the_head_deleted_must_be_absent_in_the_target(self, fx):
        fx.branch("hv/x", fx.base)
        head = fx.commit({"b.txt": None}, "drop b")
        fx.push("hv/x")
        fx.branch("main", fx.base)
        tip = fx.commit({"c.txt": "main moves\n"}, "main moves on")  # b.txt still there
        fx.push("main")
        assert supersede.prove_already_in_target(fx.git(), fx.REPO, head, tip) is None
        fx.branch("main", fx.base)
        fx.commit({"b.txt": None}, "drop b too")
        tip = fx.commit({"c.txt": "main moves\n"}, "main moves on")
        fx.push("main")
        assert supersede.prove_already_in_target(fx.git(), fx.REPO, head, tip)["kind"] == "already_in_target"

    def test_a_copy_left_behind_after_a_rename_is_not_in_the_target(self, fx):
        # the head RENAMED b.txt -> d.txt; the target has d.txt AND still has b.txt: the delete is not there
        fx.branch("hv/x", fx.base)
        _git(fx.work, "mv", "b.txt", "d.txt")
        _git(fx.work, "commit", "-q", "-m", "rename")
        head = fx.sha("HEAD")
        fx.push("hv/x")
        fx.branch("main", fx.base)
        (fx.work / "d.txt").write_text("1\n")
        _git(fx.work, "add", "d.txt")
        _git(fx.work, "commit", "-q", "-m", "copy")
        tip = fx.sha("HEAD")
        fx.push("main")
        assert supersede.prove_already_in_target(fx.git(), fx.REPO, head, tip) is None


# ---------------------------------------------------------------------------
# (b) newer_sibling
# ---------------------------------------------------------------------------


def _row(jid, fx=None, *, state="awaiting_review", head="", branch=None, age=3 * HOUR, delivered=None, **extra):
    base = {
        "job_id": jid,
        "state": state,
        "status": "done",
        "kind": "build:zeroclaw",
        "repo": "proj",
        "head_branch": branch or f"hv/{jid}",
        "head_sha": head,
        "target_branch": "main",
        "entered_at": NOW - age,
        "ended_at": delivered if delivered is not None else NOW - age,
        "claimed_model": "gpt-oss-20b",
        # the job's own recorded delivered head (the lifecycle's ``head_sha`` is the live branch tip for the newest row)
        "own_head_sha": head,
    }
    base.update(extra)
    return base


class TestNewerSibling:
    def _old(self, fx):
        fx.branch("hv/old", fx.base)
        head = fx.commit({"a.txt": "2\n"}, "old")
        fx.push("hv/old")
        return head

    def test_a_sibling_whose_tip_contains_the_head_covers_it(self, fx):
        old = self._old(fx)
        fx.branch("hv/new", old)
        new = fx.commit({"b.txt": "2\n"}, "new")
        fx.push("hv/new")
        a, b = _row("old", head=old), _row("new", head=new, age=HOUR)
        proof = supersede.prove_newer_sibling(fx.git(), fx.REPO, a, [b], fx.sha("main"))
        assert proof["kind"] == supersede.KIND_NEWER_SIBLING
        assert proof["evidence"]["superseded_by"] == "new"
        assert proof["evidence"]["sibling_head"] == new
        assert proof["evidence"]["via"] == "tip_contains_head"

    def test_a_sibling_with_identical_blobs_covers_it_without_sharing_history(self, fx):
        old = self._old(fx)
        fx.branch("hv/new", fx.base)
        new = fx.commit({"a.txt": "2\n", "b.txt": "2\n"}, "new, independently")
        fx.push("hv/new")
        a, b = _row("old", head=old), _row("new", head=new, age=HOUR)
        proof = supersede.prove_newer_sibling(fx.git(), fx.REPO, a, [b], fx.sha("main"))
        assert proof["evidence"]["via"] == "same_blobs"

    def test_a_sibling_that_misses_a_file_does_not_cover_it(self, fx):
        old = self._old(fx)
        fx.branch("hv/new", fx.base)
        new = fx.commit({"b.txt": "2\n"}, "other file only")
        fx.push("hv/new")
        a, b = _row("old", head=old), _row("new", head=new, age=HOUR)
        assert supersede.prove_newer_sibling(fx.git(), fx.REPO, a, [b], fx.sha("main")) is None

    def test_a_sibling_with_a_different_blob_does_not_cover_it(self, fx):
        old = self._old(fx)
        fx.branch("hv/new", fx.base)
        new = fx.commit({"a.txt": "3\n", "b.txt": "2\n"}, "a.txt differs")
        fx.push("hv/new")
        a, b = _row("old", head=old), _row("new", head=new, age=HOUR)
        assert supersede.prove_newer_sibling(fx.git(), fx.REPO, a, [b], fx.sha("main")) is None

    def test_an_approved_row_is_not_dropped_for_a_sibling_still_awaiting_review(self, fx):
        old = self._old(fx)
        fx.branch("hv/new", old)
        new = fx.commit({"b.txt": "2\n"}, "new")
        fx.push("hv/new")
        approved = _row("old", head=old, state="merge_ready")
        waiting = _row("new", head=new, age=HOUR)
        assert supersede.prove_newer_sibling(fx.git(), fx.REPO, approved, [waiting], fx.sha("main")) is None
        also_ready = _row("new", head=new, state="merge_ready", age=HOUR)
        proof = supersede.prove_newer_sibling(fx.git(), fx.REPO, approved, [also_ready], fx.sha("main"))
        assert proof["evidence"]["superseded_by"] == "new"

    def test_only_a_newer_row_can_supersede(self, fx):
        old = self._old(fx)
        fx.branch("hv/new", old)
        new = fx.commit({"b.txt": "2\n"}, "new")
        fx.push("hv/new")
        a = _row("old", head=old, delivered=NOW - HOUR)
        b = _row("new", head=new, delivered=NOW - 5 * HOUR)  # delivered BEFORE the row: not newer
        assert supersede.prove_newer_sibling(fx.git(), fx.REPO, a, [b], fx.sha("main")) is None


# ---------------------------------------------------------------------------
# (c) base_stale, (d) the branch-tip proofs
# ---------------------------------------------------------------------------


class TestBaseStaleAndTips:
    def test_a_merge_tree_conflict_is_classified(self, fx):
        fx.branch("hv/c", fx.base)
        head = fx.commit({"a.txt": "branch\n"}, "branch edit")
        fx.push("hv/c")
        fx.branch("main", fx.base)
        tip = fx.commit({"a.txt": "main\n"}, "main edit")
        fx.push("main")
        assert supersede.base_conflict(fx.git(), fx.REPO, head, tip) is True

    def test_a_clean_merge_is_not_a_conflict(self, fx):
        fx.branch("hv/c", fx.base)
        head = fx.commit({"a.txt": "branch\n"}, "branch edit")
        fx.push("hv/c")
        fx.branch("main", fx.base)
        tip = fx.commit({"b.txt": "main\n"}, "main edit elsewhere")
        fx.push("main")
        assert supersede.base_conflict(fx.git(), fx.REPO, head, tip) is False

    def test_a_head_inside_a_merged_branch_tip_is_merged(self, fx):
        fx.branch("hv/m", fx.base)
        head = fx.commit({"a.txt": "2\n"}, "m1")
        tip = fx.commit({"b.txt": "2\n"}, "m2")
        fx.push("hv/m")
        fx.branch("main", tip)
        fx.push("main")
        proof = supersede.prove_branch_tip(fx.git(), fx.REPO, head, "hv/m", fx.sha("main"), owners=())
        assert proof["kind"] == supersede.KIND_MERGED_VIA_TIP
        assert proof["evidence"]["branch_tip"] == tip

    def test_a_head_inside_an_unmerged_tip_needs_the_owner_row(self, fx):
        fx.branch("hv/m", fx.base)
        head = fx.commit({"a.txt": "2\n"}, "m1")
        tip = fx.commit({"b.txt": "2\n"}, "m2")
        fx.push("hv/m")
        target = fx.sha("main")
        assert supersede.prove_branch_tip(fx.git(), fx.REPO, head, "hv/m", target, owners=()) is None
        owner = _row("owner", head=tip, branch="hv/m", age=HOUR)
        proof = supersede.prove_branch_tip(fx.git(), fx.REPO, head, "hv/m", target, owners=[owner])
        assert proof["kind"] == supersede.KIND_ON_BRANCH_TIP
        assert proof["evidence"]["superseded_by"] == "owner"

    def test_an_unreachable_repository_is_unavailable_never_a_negative(self, fx):
        port = LocalPort(fx.port.root, fail=True)
        with pytest.raises(supersede.ProofUnavailable):
            supersede.prove_already_in_target(supersede.GitFacts(port), fx.REPO, "a" * 40, "b" * 40)


# ---------------------------------------------------------------------------
# the decide: switch, evidence, fail-open, lane B, cap
# ---------------------------------------------------------------------------


def _ctx(fx, *, mode="on", children=None, merge_blocks=None, pick=None, refreshes=None, lane_targets=None, **cfg):
    config = dataclasses.replace(supersede.Config(mode=mode), **cfg)
    return supersede.Context(
        git=fx.git(),
        now=NOW,
        cfg=config,
        children=children or {},
        merge_blocks=merge_blocks or {},
        pick_review=pick,
        refreshes_24h=refreshes or {},
        lane_targets={"proj": ("main",)} if lane_targets is None else lane_targets,
    )


def _superseded_pair(fx):
    """``dup`` is covered by what ``main`` already holds; ``fresh`` is a young unrelated row."""
    fx.branch("hv/dup", fx.base)
    head = fx.commit({"a.txt": "2\n", "b.txt": "2\n"}, "dup")
    fx.push("hv/dup")
    _land_same_content(fx, {"a.txt": "2\n", "b.txt": "2\n"})
    return head


class TestDecide:
    def test_on_closes_with_the_proof_as_evidence(self, fx):
        head = _superseded_pair(fx)
        decisions, summary = supersede.decide([_row("dup", head=head)], _ctx(fx))
        [close] = decisions
        assert close.action == supersede.ACT_CLOSE and close.job_id == "dup"
        assert close.rule == "closure_sweep:superseded:already_in_target"
        evidence = close.effect.evidence
        assert evidence["kind"] == "already_in_target" and evidence["head_sha"] == head
        assert evidence["target_tip"] == fx.sha("main") and evidence["target_branch"] == "main"
        assert evidence["close_reason"] == "superseded:already_in_target"
        assert summary["closed"] == 1

    def test_dry_run_records_what_it_would_do_and_does_nothing(self, fx):
        head = _superseded_pair(fx)
        decisions, summary = supersede.decide([_row("dup", head=head)], _ctx(fx, mode="dry_run"))
        [seen] = decisions
        assert seen.action == "decided" and not runner.is_action(seen.action)
        assert seen.rule == "closure_sweep:superseded:already_in_target"
        assert seen.effect.evidence["would_action"] == supersede.ACT_CLOSE
        assert seen.effect.evidence["evidence"]["kind"] == "already_in_target"
        assert summary["closed"] == 0 and summary["would_close"] == 1

    def test_the_default_is_dry_run(self):
        assert supersede.mode({}) == "dry_run"
        assert supersede.mode({"HIVE_CP_SUPERSEDE": "garbage"}) == "dry_run"
        assert supersede.mode({"HIVE_CP_SUPERSEDE": "ON"}) == "on"
        assert supersede.mode({"HIVE_CP_SUPERSEDE": "off"}) == "off"

    def test_off_decides_nothing_and_asks_git_nothing(self, fx):
        head = _superseded_pair(fx)
        fx.port.calls.clear()
        decisions, summary = supersede.decide([_row("dup", head=head)], _ctx(fx, mode="off"))
        assert decisions == [] and fx.port.calls == []

    def test_a_row_nothing_supersedes_gets_no_decision(self, fx):
        head = _unique(fx)
        decisions, _ = supersede.decide([_row("real", head=head, age=HOUR)], _ctx(fx))
        assert decisions == []

    def test_a_transport_failure_fails_open_parked_with_the_reason(self, fx):
        head = _superseded_pair(fx)
        ctx = dataclasses.replace(_ctx(fx), git=supersede.GitFacts(LocalPort(fx.port.root, fail=True)))
        decisions, summary = supersede.decide([_row("dup", head=head)], ctx)
        [parked] = decisions
        assert parked.action == "decided" and parked.rule == supersede.RULE_UNAVAILABLE
        assert "no route to host" in parked.effect.reason
        assert summary["unavailable"] == 1 and summary["closed"] == 0

    def test_a_negative_is_not_asked_again_inside_the_ttl(self, fx):
        head = _unique(fx)
        rows = [_row("real", head=head, age=HOUR)]
        supersede.decide(rows, _ctx(fx))
        before = len(fx.port.calls)
        supersede.decide(rows, _ctx(fx))
        assert len(fx.port.calls) - before <= 2  # the target tip and the head are read again; no proof is

    def test_lane_b_is_never_touched(self, fx):
        head = _superseded_pair(fx)
        fx.port.calls.clear()
        rows = [
            _row("b1", head=head, repo="riskyeats"),
            _row("b2", head=head, branch="riskyeats/hv-x"),
            _row("b3", head=head, lane_b_excluded=True),
            _row("b4", head=head, repo="etlantis"),
            _row("b5", head=head, repo="calliope"),
        ]
        decisions, summary = supersede.decide(rows, _ctx(fx))
        assert decisions == [] and fx.port.calls == []
        assert summary["lane_b"] == 5

    def test_the_per_tick_cap_bounds_the_actions(self, fx):
        head = _superseded_pair(fx)
        rows = [_row(f"dup{i:02d}", head=head, age=3 * HOUR + i) for i in range(15)]
        decisions, summary = supersede.decide(rows, _ctx(fx, max_per_tick=10))
        closes = [d for d in decisions if d.action == supersede.ACT_CLOSE]
        assert len(closes) == 10 and summary["capped"] == 5

    def test_the_oldest_rows_are_decided_first(self, fx):
        head = _superseded_pair(fx)
        rows = [_row(f"r{i}", head=head, age=(i + 1) * HOUR) for i in range(4)]  # r3 is the oldest
        decisions, _ = supersede.decide(rows, _ctx(fx, max_per_tick=2))
        assert [d.job_id for d in decisions] == ["r3", "r2"]

    def test_the_proof_budget_reaches_the_rows_behind_the_oldest(self, fx):
        heads = [_unique(fx, f"hv/real{i}") for i in range(3)]
        dup = _superseded_pair(fx)
        rows = [
            _row(f"real{i}", head=heads[i], state="review_changes_requested", age=(20 - i) * HOUR) for i in range(3)
        ] + [_row("dup", head=dup, age=HOUR)]
        first, s1 = supersede.decide(rows, _ctx(fx, proofs_per_tick=3))
        assert first == [] and s1["deferred"] == 1
        second, _ = supersede.decide(rows, _ctx(fx, proofs_per_tick=3))  # the three negatives are cached now
        assert [d.job_id for d in second] == ["dup"]

    def test_the_time_budget_defers_rows_instead_of_stalling_the_tick(self, fx):
        heads = [_unique(fx, f"hv/real{i}") for i in range(4)]
        rows = [_row(f"real{i}", head=heads[i], age=(20 - i) * HOUR) for i in range(4)]

        class Clock:
            now = 0.0

            def __call__(self):
                return self.now

        clock = Clock()

        class Slow:
            calls = fx.port.calls

            def run_git(self_inner, repo, *args):
                clock.now += 1.0  # every git call costs a second
                return fx.port.run_git(repo, *args)

        ctx = dataclasses.replace(_ctx(fx, time_budget_s=15.0), git=supersede.GitFacts(Slow()), clock=clock)
        decisions, summary = supersede.decide(rows, ctx)
        assert summary["proofs"] >= 1 and summary["deferred"] >= 1
        assert summary["proofs"] + summary["deferred"] == 4
        assert summary["abandoned"] <= 1 and not [d for d in decisions if d.action == supersede.ACT_CLOSE]

    def test_a_closed_row_cancels_its_open_review_children_with_the_same_reason(self, fx):
        head = _superseded_pair(fx)
        kids = {
            "dup": [
                {"job_id": "k1", "kind": "review:build:x", "status": "queued", "repo": "proj", "parent_job_id": "dup"},
                {"job_id": "k2", "kind": "review:build:x", "status": "running", "repo": "proj", "parent_job_id": "dup"},
                {"job_id": "k3", "kind": "review:build:x", "status": "done", "repo": "proj", "parent_job_id": "dup"},
            ]
        }
        decisions, _ = supersede.decide([_row("dup", head=head)], _ctx(fx, children=kids))
        cancels = [d for d in decisions if d.action == supersede.ACT_CANCEL_CHILD]
        assert [d.job_id for d in cancels] == ["k1", "k2"]
        assert {d.rule for d in cancels} == {"superseded:already_in_target"}
        assert cancels[1].inputs["status"] == "running" and cancels[1].inputs["parent_job_id"] == "dup"

    def test_dry_run_names_the_children_it_would_cancel(self, fx):
        head = _superseded_pair(fx)
        kids = {"dup": [{"job_id": "k1", "kind": "review:x", "status": "queued", "repo": "proj"}]}
        decisions, _ = supersede.decide([_row("dup", head=head)], _ctx(fx, mode="dry_run", children=kids))
        [seen] = decisions
        assert seen.effect.evidence["would_cancel_children"] == ["k1"]

    def test_a_row_the_main_pass_already_acted_on_is_skipped(self, fx):
        head = _superseded_pair(fx)
        decisions, _ = supersede.decide([_row("dup", head=head)], _ctx(fx), skip={"dup"})
        assert decisions == []

    def test_needs_review_and_done_rows_both_qualify(self, fx):
        head = _superseded_pair(fx)
        rows = [_row("n", head=head, status="needs-review"), _row("d", head=head, status="done")]
        decisions, _ = supersede.decide(rows, _ctx(fx))
        assert {d.job_id for d in decisions if d.action == supersede.ACT_CLOSE} == {"n", "d"}

    def test_other_phases_and_report_rows_are_not_candidates(self, fx):
        head = _superseded_pair(fx)
        rows = [
            _row("m", head=head, state="merged"),
            _row("a", head=head, state="authoring"),
            _row("rv", head=head, kind="review:build:x"),
            _row("nohead", head=""),
        ]
        decisions, _ = supersede.decide(rows, _ctx(fx))
        assert decisions == []

    @pytest.mark.parametrize(
        "state", ["awaiting_review", "review_changes_requested", "stale_approval", "merge_ready", "stale_base"]
    )
    def test_every_review_chain_phase_is_swept(self, fx, state):
        head = _superseded_pair(fx)
        decisions, _ = supersede.decide([_row("p", head=head, state=state)], _ctx(fx))
        assert [d.action for d in decisions] == [supersede.ACT_CLOSE]


# ---------------------------------------------------------------------------
# the hard age limits
# ---------------------------------------------------------------------------


def _unique(fx, name="hv/real"):
    fx.branch(name, fx.base)
    head = fx.commit({"z.txt": f"unique {name}\n"}, "real work")
    fx.push(name)
    return head


def _pick(row, *, route="local-qwen"):
    return {
        "route": route,
        "route_launch": route,
        "route_family": "qwen",
        "authors": [row.get("claimed_model") or "gpt-oss-20b"],
        "reason": "age escalation",
    }


class TestAgeLimits:
    def test_an_old_awaiting_review_row_with_no_live_child_gets_a_review(self, fx):
        head = _unique(fx)
        row = _row("old", head=head, age=2.5 * HOUR)
        decisions, summary = supersede.decide([row], _ctx(fx, pick=lambda r: _pick(r)))
        [d] = decisions
        assert d.action == supersede.ACT_SUBMIT_REVIEW and d.rule == supersede.RULE_REVIEW_ESCALATE
        assert d.inputs["route"] == "local-qwen" and d.inputs["authors"] == ["gpt-oss-20b"]
        assert summary["review_escalated"] == 1

    def test_a_young_row_is_left_to_its_sla(self, fx):
        head = _unique(fx)
        decisions, _ = supersede.decide([_row("y", head=head, age=1.5 * HOUR)], _ctx(fx, pick=lambda r: _pick(r)))
        assert decisions == []

    def test_a_live_review_child_holds_the_row(self, fx):
        head = _unique(fx)
        row = _row("old", head=head, age=2.5 * HOUR, review_child_status="running")
        decisions, _ = supersede.decide([row], _ctx(fx, pick=lambda r: _pick(r)))
        assert decisions == []

    def test_no_route_is_a_recorded_wait_not_a_bypass(self, fx):
        head = _unique(fx)
        decisions, summary = supersede.decide([_row("old", head=head, age=2.5 * HOUR)], _ctx(fx, pick=lambda r: None))
        [d] = decisions
        assert d.action == "decided" and d.rule == supersede.RULE_REVIEW_ESCALATE
        assert "no non-author route" in d.effect.reason
        assert summary["review_escalated"] == 0

    def test_only_awaiting_review_escalates_to_a_review(self, fx):
        head = _unique(fx)
        row = _row("c", head=head, state="review_changes_requested", age=5 * HOUR)
        decisions, _ = supersede.decide([row], _ctx(fx, pick=lambda r: _pick(r)))
        assert decisions == []

    def test_a_stale_unreviewed_row_is_re_derived_on_the_current_base(self, fx):
        head = _unique(fx)
        row = _row("old", head=head, age=7 * HOUR, branch="hv/real")
        decisions, summary = supersede.decide([row], _ctx(fx, pick=lambda r: _pick(r)))
        [d] = decisions
        assert d.action == supersede.ACT_REFRESH and d.rule == supersede.RULE_REVIEW_REDERIVE
        assert d.inputs["target_tip"] == fx.sha("main") and d.inputs["head_branch"] == "hv/real"
        assert d.inputs["target_branch"] == "main" and summary["rederived"] == 1

    def test_the_proofs_run_before_a_stale_row_is_re_derived(self, fx):
        head = _superseded_pair(fx)
        decisions, _ = supersede.decide([_row("dup", head=head, age=30 * HOUR)], _ctx(fx))
        assert [d.action for d in decisions] == [supersede.ACT_CLOSE]

    def test_the_refresh_cap_is_respected(self, fx):
        head = _unique(fx)
        row = _row("old", head=head, age=7 * HOUR, branch="hv/real")
        ctx = _ctx(fx, refreshes={("proj", "hv/real"): 3})
        [d], _ = supersede.decide([row], ctx)
        assert d.action == "decided" and "refresh cap" in d.effect.reason

    def test_a_conflicting_old_row_is_classified_base_stale_and_refreshed_never_closed(self, fx):
        fx.branch("hv/c", fx.base)
        head = fx.commit({"a.txt": "branch\n"}, "branch edit")
        fx.push("hv/c")
        fx.branch("main", fx.base)
        fx.commit({"a.txt": "main\n"}, "main edit")
        fx.push("main")
        old = _row("o", head=head, state="review_changes_requested", age=7 * HOUR, branch="hv/c")
        decisions, summary = supersede.decide([old], _ctx(fx))
        [d] = decisions
        assert d.job_id == "o" and d.action == supersede.ACT_REFRESH and d.rule == supersede.RULE_BASE_STALE
        assert d.inputs["class"] == supersede.KIND_BASE_STALE and summary["base_stale"] == 1
        assert not any(x.action == supersede.ACT_CLOSE for x in decisions)

    def test_the_stale_base_age_is_configurable(self, fx):
        fx.branch("hv/c", fx.base)
        head = fx.commit({"a.txt": "branch\n"}, "branch edit")
        fx.push("hv/c")
        fx.branch("main", fx.base)
        fx.commit({"a.txt": "main\n"}, "main edit")
        fx.push("main")
        row = _row("o", head=head, state="stale_base", age=2 * HOUR, branch="hv/c")
        assert supersede.decide([row], _ctx(fx))[0] == []
        [d], _ = supersede.decide([row], _ctx(fx, stale_base_age_s=3600.0))
        assert d.rule == supersede.RULE_BASE_STALE

    def _merge_ready(self, fx, age):
        head = _unique(fx)
        return _row("mr", head=head, state="merge_ready", age=age)

    @pytest.mark.parametrize(
        ("latest", "klass"),
        [
            ({"rule": "merge_train:merge", "outcome": {"live_refused": "suite_unknown"}}, "suite_unknown"),
            ({"rule": "merge_train:standing_not_verified_at_head", "inputs": {}}, "suite_unknown"),
            ({"rule": "merge_train:merge", "outcome": {"live_refused": "suite_red"}}, "suite_red"),
            ({"rule": "merge_train:merge", "inputs": {"standing_refused": "verification_not_passed"}}, "suite_red"),
            ({"rule": "merge_train:merge", "outcome": {"live_refused": "no_approval"}}, "needs_approval"),
            ({"rule": "merge_train:policy_never", "inputs": {}}, "needs_approval"),
            ({"rule": "target_mismatch:ask", "inputs": {}}, "target_mismatch"),
            ({"rule": "merge_train:base_not_target", "inputs": {}}, "target_mismatch"),
            ({"rule": "merge_train:merge", "outcome": {"live_refused": "not_fast_forward"}}, "conflict"),
            ({"rule": "merge_train:refresh_cap", "inputs": {}}, "conflict"),
        ],
    )
    def test_a_stuck_merge_ready_row_is_classified(self, fx, latest, klass):
        row = self._merge_ready(fx, 1.5 * HOUR)
        decisions, summary = supersede.decide([row], _ctx(fx, merge_blocks={"mr": latest}))
        [d] = decisions
        assert d.action == "decided" and d.rule == supersede.RULE_MERGE_BLOCKED
        assert d.inputs["class"] == klass and d.inputs["hour"] == int(NOW // 3600)
        assert summary["merge_blocked"] == {klass: 1}

    def test_a_merge_ready_row_inside_its_sla_is_not_classified(self, fx):
        row = self._merge_ready(fx, 0.5 * HOUR)
        assert supersede.decide([row], _ctx(fx))[0] == []

    def test_a_merge_conflict_proven_by_git_is_stale_base(self, fx):
        fx.branch("hv/c", fx.base)
        head = fx.commit({"a.txt": "branch\n"}, "branch edit")
        fx.push("hv/c")
        fx.branch("main", fx.base)
        fx.commit({"a.txt": "main\n"}, "main edit")
        fx.push("main")
        row = _row("mr", head=head, state="merge_ready", age=1.5 * HOUR, branch="hv/c")
        decisions, _ = supersede.decide([row], _ctx(fx))
        classes = [d for d in decisions if d.rule == supersede.RULE_MERGE_BLOCKED]
        assert classes[0].inputs["class"] == "conflict" and classes[0].inputs["phase"] == "stale_base"

    def test_no_known_decision_is_unclassified(self, fx):
        decisions, _ = supersede.decide([self._merge_ready(fx, 2 * HOUR)], _ctx(fx))
        assert decisions[0].inputs["class"] == "unclassified"


# ---------------------------------------------------------------------------
# six synthetic rows in different phases: the exact decisions
# ---------------------------------------------------------------------------


def test_replay_six_rows_in_different_phases(fx):
    dup = _superseded_pair(fx)  # covered by main
    fx.branch("hv/old", fx.base)
    old = fx.commit({"b.txt": "7\n"}, "old")
    fx.branch("hv/new", old)
    new = fx.commit({"c.txt": "7\n"}, "new")
    fx.push("hv/old", "hv/new")
    uniq = _unique(fx, "hv/uniq")
    uniq2 = _unique(fx, "hv/uniq2")
    rows = [
        _row("r1", head=dup, state="merge_ready", age=50 * HOUR),  # already in target
        _row("r2", head=old, state="awaiting_review", age=40 * HOUR, branch="hv/old"),  # a newer sibling covers it
        _row("r3", head=new, state="awaiting_review", age=30 * HOUR, branch="hv/new", delivered=NOW - HOUR),  # newest
        _row("r4", head=uniq, state="awaiting_review", age=2.5 * HOUR, branch="hv/uniq"),  # review escalation
        _row("r5", head=uniq2, state="review_changes_requested", age=3 * HOUR, branch="hv/uniq2"),  # nothing
        _row("r6", head=uniq, state="stale_approval", age=9 * HOUR, repo="riskyeats"),  # lane B
    ]
    decisions, summary = supersede.decide(rows, _ctx(fx, pick=lambda r: _pick(r)))
    got = [(d.job_id, d.rule, d.action) for d in decisions if d.action != supersede.ACT_CANCEL_CHILD]
    assert got == [
        ("r1", "closure_sweep:superseded:already_in_target", supersede.ACT_CLOSE),
        ("r2", "closure_sweep:superseded:newer_sibling", supersede.ACT_CLOSE),
        ("r3", supersede.RULE_BASE_STALE, supersede.ACT_REFRESH),  # conflicts with main, 30 h old
        ("r4", supersede.RULE_REVIEW_ESCALATE, supersede.ACT_SUBMIT_REVIEW),
    ]
    assert summary["closed"] == 2 and summary["lane_b"] == 1 and summary["scanned"] == 6
    assert summary["review_escalated"] == 1 and summary["base_stale"] == 1


# ---------------------------------------------------------------------------
# the live handlers
# ---------------------------------------------------------------------------


class _Client:
    def __init__(self, response=None):
        self.calls, self.response = [], response if response is not None else {"ok": ["x"]}
        self.actor_urn = "urn:agent:test:operator:1"

    def reclassify(self, ids, status, reason, *, fields=None, expected=None, expected_status=None):
        self.calls.append(
            {"ids": list(ids), "status": status, "reason": reason, "fields": dict(fields or {}), "es": expected_status}
        )
        return self.response


_LAST_TIP: dict[str, str] = {}


def _close_entry(fx, *, status="done"):
    head = _superseded_pair(fx)
    [d], _ = supersede.decide([_row("dup", head=head, status=status)], _ctx(fx))
    _LAST_TIP["main"] = fx.sha("main")
    return d.as_entry(), {"job_id": "dup", "repo": "proj", "status": status, "head_branch": "hv/dup", "state": "x"}


@pytest.fixture
def on(monkeypatch):
    monkeypatch.setenv(supersede.MODE_ENV, "on")


class TestHandlers:
    @pytest.fixture(autouse=True)
    def _target_at_the_proven_tip(self, monkeypatch):
        """The close handler re-reads the target tip (M7); here it still sits where the proof was made."""
        from hive.cp import live_mergetrain

        monkeypatch.setattr(
            live_mergetrain, "get_port", lambda: SimpleNamespace(current=lambda repo, target: _LAST_TIP["main"])
        )

    def test_every_action_is_registered_for_the_closure_sweep(self):
        for action in (
            supersede.ACT_CLOSE,
            supersede.ACT_CANCEL_CHILD,
            supersede.ACT_REFRESH,
            supersede.ACT_SUBMIT_REVIEW,
        ):
            assert live_registry.handler_for("closure_sweep", action) is not None, action

    @pytest.mark.parametrize("status", ["done", "needs-review"])
    def test_the_close_cancels_with_the_evidence_and_guards_the_status(self, fx, on, status):
        entry, row = _close_entry(fx, status=status)
        client = _Client()
        closure_sweep.close_superseded_by_proof(client, entry, row)
        [call] = client.calls
        assert call["ids"] == ["dup"] and call["status"] == "cancelled" and call["es"] == status
        proof = call["fields"]["closure_evidence"]
        assert proof["reason"] == "superseded:already_in_target" and proof["kind"] == "already_in_target"
        assert proof["git_proven"] == supersede.PROVEN and proof["was_status"] == status
        assert proof["head_sha"] and proof["target_tip"]
        assert call["fields"]["failure_reason"] == "superseded"
        assert "superseded:already_in_target" in call["reason"]

    def test_the_close_refuses_while_the_switch_is_not_on(self, fx, monkeypatch):
        entry, row = _close_entry(fx)
        for value in ("dry_run", "off", ""):
            monkeypatch.setenv(supersede.MODE_ENV, value)
            with pytest.raises(Refused):
                closure_sweep.close_superseded_by_proof(_Client(), entry, row)

    def test_the_close_refuses_an_entry_without_its_proof(self, fx, on):
        entry, row = _close_entry(fx)
        entry["outcome"]["evidence"]["kind"] = "made_up"
        with pytest.raises(Refused):
            closure_sweep.close_superseded_by_proof(_Client(), entry, row)
        entry, row = _close_entry(fx)
        del entry["outcome"]["evidence"]["target_tip"]
        with pytest.raises(Refused):
            closure_sweep.close_superseded_by_proof(_Client(), entry, row)

    def test_the_close_refuses_lane_b_and_other_statuses(self, fx, on):
        entry, row = _close_entry(fx)
        with pytest.raises(Refused):
            closure_sweep.close_superseded_by_proof(_Client(), entry, {**row, "repo": "riskyeats"})
        with pytest.raises(Refused):
            closure_sweep.close_superseded_by_proof(_Client(), entry, {**row, "status": "failed"})

    def test_a_bus_answer_that_did_not_move_the_row_is_a_refusal(self, fx, on):
        entry, row = _close_entry(fx)
        with pytest.raises(Refused):
            closure_sweep.close_superseded_by_proof(_Client({"skipped_done": ["dup"]}), entry, row)

    def test_the_child_cancel_names_the_reason_and_guards_the_status(self, fx, on):
        head = _superseded_pair(fx)
        kids = {"dup": [{"job_id": "k2", "kind": "review:x", "status": "running", "repo": "proj"}]}
        decisions, _ = supersede.decide([_row("dup", head=head)], _ctx(fx, children=kids))
        child = next(d for d in decisions if d.action == supersede.ACT_CANCEL_CHILD)
        client = _Client()
        # the parent's close is confirmed on the bus (the child's cancel re-reads it)
        confirmed = {
            "id": "dup",
            "status": "cancelled",
            "result": {
                "closure_evidence": {"reason": child.rule, "by": supersede.CLOSE_BY},
                "failure_reason": "superseded",
            },
        }
        client.list_jobs = lambda path: {"job": confirmed}
        closure_sweep.cancel_superseded_review_child(client, child.as_entry(), {"job_id": "k2", "repo": "proj"})
        [call] = client.calls
        assert call["ids"] == ["k2"] and call["status"] == "cancelled" and call["es"] == "running"
        assert call["reason"] == "superseded:already_in_target"
        assert call["fields"]["failure_reason"] == "superseded:already_in_target"

    def test_the_child_cancel_refuses_a_work_row(self, fx, on):
        entry = {
            "job_id": "w",
            "rule": "superseded:newer_sibling",
            "inputs": {"kind": "build:zeroclaw", "status": "queued"},
        }
        with pytest.raises(Refused):
            closure_sweep.cancel_superseded_review_child(_Client(), entry, {"job_id": "w"})

    def test_the_refresh_goes_through_the_merge_trains_own_submit(self, fx, on, monkeypatch):
        from hive.cp import live_mergetrain

        head = _unique(fx)
        [d], _ = supersede.decide([_row("old", head=head, age=7 * HOUR, branch="hv/real")], _ctx(fx))
        seen = {}

        def fake_submit(client, row, **kw):
            seen.update(kw)
            return {"ok": True, "refresh_submitted": True}

        monkeypatch.setattr(live_mergetrain, "_submit_refresh", fake_submit)
        monkeypatch.setattr(
            live_mergetrain, "get_port", lambda: SimpleNamespace(current=lambda repo, target: d.inputs["target_tip"])
        )
        row = {"job_id": "old", "repo": "proj", "head_branch": "hv/real", "head_sha": head, "status": "done"}
        out = asyncio.run(closure_sweep.request_refresh(_Client(), d.as_entry(), row))
        assert out["refresh_submitted"] is True
        assert seen["repo"] == "proj" and seen["target"] == "main" and seen["job_id"] == "old"
        assert seen["target_tip"] == fx.sha("main")

    def test_the_refresh_refuses_a_moved_target_and_the_switch(self, fx, monkeypatch):
        from hive.cp import live_mergetrain

        head = _unique(fx)
        [d], _ = supersede.decide([_row("old", head=head, age=7 * HOUR, branch="hv/real")], _ctx(fx))
        row = {"job_id": "old", "repo": "proj", "head_branch": "hv/real", "head_sha": head, "status": "done"}
        monkeypatch.setenv(supersede.MODE_ENV, "dry_run")
        with pytest.raises(Refused):
            asyncio.run(closure_sweep.request_refresh(_Client(), d.as_entry(), row))
        monkeypatch.setenv(supersede.MODE_ENV, "on")
        monkeypatch.setattr(live_mergetrain, "get_port", lambda: SimpleNamespace(current=lambda repo, target: "f" * 40))
        with pytest.raises(Refused):
            asyncio.run(closure_sweep.request_refresh(_Client(), d.as_entry(), row))

    def test_the_review_goes_through_the_reviewer_handler_and_its_gates(self, fx, on, monkeypatch):
        from hive.cp import live_reviewer

        head = _unique(fx)
        [d], _ = supersede.decide([_row("old", head=head, age=2.5 * HOUR)], _ctx(fx, pick=lambda r: _pick(r)))
        client = SimpleNamespace(submit_review=lambda job, route, reason: {"ok": True, "route": route})
        row = {"job_id": "old", "repo": "proj", "head_branch": "hv/real", "target_branch": "main", "status": "done"}
        out = asyncio.run(closure_sweep.submit_escalated_review(client, d.as_entry(), row))
        assert out["route"] == "local-qwen"
        with pytest.raises(Refused):  # the reviewer handler's own gate: lane B
            asyncio.run(closure_sweep.submit_escalated_review(client, d.as_entry(), {**row, "repo": "riskyeats"}))
        monkeypatch.setenv(supersede.MODE_ENV, "dry_run")
        with pytest.raises(Refused):
            asyncio.run(closure_sweep.submit_escalated_review(client, d.as_entry(), row))
        assert live_reviewer.submit_review is not None


# ---------------------------------------------------------------------------
# inside the closure sweep
# ---------------------------------------------------------------------------


class _FakeConn:
    async def execute(self, sql, params=()):
        class _Cursor:
            def fetchall(self_inner):
                return []

        return _Cursor()


def _sweep(rows, port, **kw):
    proof = closure_sweep.git_proof_via(port) if port is not None else None
    entries, reason = asyncio.run(closure_sweep.decide(_FakeConn(), rows, now=NOW, git_proof=proof, **kw))
    return entries


class TestInsideTheClosureSweep:
    def test_a_superseded_lifecycle_row_closes_through_the_sweep(self, fx, on):
        head = _superseded_pair(fx)
        entries = _sweep([_row("dup", head=head)], fx.port)
        closes = [e for e in entries if e.get("action") == supersede.ACT_CLOSE]
        assert [e["job_id"] for e in closes] == ["dup"]
        assert closes[0]["outcome"]["evidence"]["kind"] == "already_in_target"
        summary = next(e for e in entries if e["rule"] == closure_sweep.RULE_SUMMARY)
        assert summary["outcome"]["supersede"]["closed"] == 1

    def test_the_default_records_and_executes_nothing(self, fx):
        head = _superseded_pair(fx)
        entries = _sweep([_row("dup", head=head)], fx.port)
        assert not [e for e in entries if e.get("action") == supersede.ACT_CLOSE]
        seen = [e for e in entries if e["rule"] == "closure_sweep:superseded:already_in_target"]
        assert seen and seen[0]["action"] == "decided"

    def test_off_and_no_port_leave_the_sweep_exactly_as_it_was(self, fx, monkeypatch):
        head = _superseded_pair(fx)
        rows = [_row("dup", head=head)]
        monkeypatch.setenv(supersede.MODE_ENV, "off")
        off = _sweep(rows, fx.port)
        monkeypatch.setenv(supersede.MODE_ENV, "on")
        no_port = _sweep(rows, None)
        for entries in (off, no_port):
            assert [e["job_id"] for e in entries if e.get("job_id")] == []
            summary = next(e for e in entries if e["rule"] == closure_sweep.RULE_SUMMARY)
            assert "supersede" not in summary["outcome"]

    def test_the_review_pick_seam_feeds_the_escalation(self, fx, on):
        head = _unique(fx)
        entries = _sweep([_row("old", head=head, age=2.5 * HOUR)], fx.port, review_pick=lambda row: _pick(row))
        [review] = [e for e in entries if e.get("action") == supersede.ACT_SUBMIT_REVIEW]
        assert review["inputs"]["route"] == "local-qwen"


# ---------------------------------------------------------------------------
# the bus takes the new proofs for a done row
# ---------------------------------------------------------------------------


class TestBusAcceptsTheProofs:
    def _req(self, **proof):
        return SimpleNamespace(status="cancelled", expected_status="done", fields={"closure_evidence": proof})

    def test_each_kind_with_its_fields_closes_a_done_row(self):
        from hive.bus.routers import admin

        base = {"git_proven": supersede.PROVEN, "head_sha": "a" * 40}
        assert admin._superseded_done_close(
            self._req(reason="superseded:already_in_target", target_tip="b" * 40, **base)
        )
        assert admin._superseded_done_close(
            self._req(reason="superseded:merged_via_tip", target_tip="b" * 40, branch_tip="c" * 40, **base)
        )
        assert admin._superseded_done_close(
            self._req(reason="superseded:newer_sibling", superseded_by="j2", sibling_head="c" * 40, **base)
        )
        assert admin._superseded_done_close(
            self._req(reason="superseded:on_branch_tip", superseded_by="j2", branch_tip="c" * 40, **base)
        )

    def test_a_proof_missing_its_field_or_of_an_unknown_kind_is_refused(self):
        from hive.bus.routers import admin

        base = {"git_proven": supersede.PROVEN, "head_sha": "a" * 40}
        assert not admin._superseded_done_close(self._req(reason="superseded:already_in_target", **base))
        assert not admin._superseded_done_close(
            self._req(reason="superseded:newer_sibling", superseded_by="j2", **base)
        )
        assert not admin._superseded_done_close(self._req(reason="superseded:base_stale", target_tip="b" * 40, **base))
        assert not admin._superseded_done_close(
            self._req(reason="superseded:already_in_target", target_tip="b" * 40, git_proven="x", head_sha="a" * 40)
        )
        assert not admin._superseded_done_close(
            SimpleNamespace(
                status="cancelled",
                expected_status="needs-review",
                fields={"closure_evidence": {"reason": "superseded:already_in_target", "target_tip": "b" * 40, **base}},
            )
        )

    def test_the_old_proof_still_works(self):
        from hive.bus.routers import admin

        proof = {
            "reason": "superseded_on_branch",
            "git_proven": "head is ancestor of branch tip",
            "superseded_by": "j2",
            "branch_tip": "b" * 40,
            "head_sha": "a" * 40,
        }
        assert admin._superseded_done_close(self._req(**proof))


# ---------------------------------------------------------------------------
# the rest of the wiring
# ---------------------------------------------------------------------------


def test_the_real_runner_hands_the_sweep_raw_job_rows_and_the_pass_reads_the_lifecycle(fx, on, monkeypatch):
    """The runner's closure tick passes the newest-500 BUS JOB window (no ``state``); the pass must read the lifecycle.

    2026-11-13: the first deploy recorded nothing for 12 minutes because the pass filtered the job window on
    ``state in PHASES`` (a lifecycle column the raw bus rows do not have); the tests passed lifecycle rows directly.
    """
    from hive.cp import runner

    head = _superseded_pair(fx)
    lifecycle = [_row("dup", head=head)]
    raw = [
        {
            "id": "dup",
            "status": "done",
            "kind": "build:zeroclaw",
            "repo": "proj",
            "head_branch": "hv/dup",
            "head_sha": head,
            "base_branch": "main",
        }
    ]
    assert not any("state" in r for r in raw)

    async def fake_lifecycle_rows(conn):
        return [dict(r) for r in lifecycle]

    monkeypatch.setattr(runner, "lifecycle_rows", fake_lifecycle_rows)
    entries = _sweep(raw, fx.port)
    closes = [e for e in entries if e.get("action") == supersede.ACT_CLOSE]
    assert [e["job_id"] for e in closes] == ["dup"]
    summary = next(e for e in entries if e["rule"] == closure_sweep.RULE_SUMMARY)
    assert summary["outcome"]["supersede"]["scanned"] == 1


def test_a_zero_superseded_proof_budget_proves_nothing(fx, on, monkeypatch):
    head = _superseded_pair(fx)
    monkeypatch.setattr(closure_sweep, "SUPERSEDED_PROOFS_PER_TICK", 0)
    fx.port.calls.clear()
    entries = _sweep([_row("dup", head=head)], fx.port)
    assert fx.port.calls == [] and not [e for e in entries if e.get("job_id")]


def test_the_bus_table_is_the_control_planes_table():
    from hive.bus.routers import admin

    assert {f"superseded:{kind}": fields for kind, fields in supersede.REQUIRED_FIELDS.items()} == dict(
        admin.SUPERSEDE_REQUIRED_FIELDS
    )
    assert admin.SUPERSEDE_PROVEN == supersede.PROVEN


def test_the_default_route_pick_is_the_reviewer_loops_own(tmp_path):
    """The real pick over a cp store: a non-author route with headroom, the author's own family never."""
    from unittest import mock

    from hive.cp import routes as cp_routes
    from hive.cp import runner
    from hive.cp.store import cp_connection

    roster = [
        {
            "id": "r-deepseek",
            "model_id": "deepseek-flash",
            "family": "deepseek",
            "location": "hosted",
            "concurrency": 4,
        },
        {"id": "r-gpt", "model_id": "gpt-oss-120b", "family": "openai", "location": "hosted", "concurrency": 4},
    ]

    async def go():
        env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            with mock.patch.object(
                cp_routes,
                "routes_from_roster",
                lambda *a, **k: [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in roster],
            ):
                pick = await closure_sweep._ledger_review_pick(conn, NOW)
        return pick

    pick = asyncio.run(go())
    assert pick is not None
    row = {"job_id": "j1", "repo": "proj", "head_branch": "hv/x", "head_sha": "a" * 40, "claimed_model": "gpt-oss-20b"}
    chosen = pick(row)
    assert chosen["route"] == "r-deepseek" and chosen["route_family"] == "deepseek"
    assert chosen["authors"] == ["gpt-oss-20b"]
    assert pick({**row, "claimed_model": ""}) is None  # no author, no cross-family guarantee, no review
