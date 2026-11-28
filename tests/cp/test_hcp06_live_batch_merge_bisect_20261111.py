"""HCP-06: batch merge + bisect on the LIVE path, gated by ``merge_lanes.apply``.

Before this change the live merge train (``hive.cp.live_mergetrain``) moved one
head per compare-and-swap, and the batch/bisect engine of ``hive.cp.merge_train``
(:class:`LaneRunner`) was reachable only through ``run_lane`` in ``dry_run`` —
its ``live`` mode was ``pure only``: it computed batches but never published
them behind the lane's ``apply`` flag, and a CAS loss in ``_publish`` escaped
as an unhandled ``MergeConflict`` instead of a recorded refusal.

This pins the live path:

* ``run_lane(lane, Mode.LIVE)`` takes the batch merge + bisect path (publish a
  verified batch with ``forge.push``) when the lane's ``apply`` flag is true;
* it stays inert (``would_merge``, ``needs_approval``) when ``apply`` is false
  — ``merge_lanes.apply`` false everywhere means the train computes but never
  writes;
* a CAS loss (the target moved between read and publish) is a refusal recorded
  on the report, never a silent overwrite or an unhandled crash.

Evidence (2026-11-07): ``hive/cp/merge_train.py:493-521`` (``_verify_and_merge``)
and ``:523-547`` (``_isolate``) run regardless of mode, but ``_publish``
(``:551-568``) had no live handler behind it — ``hive/cp/live_mergetrain.py:817``
merges one head per CAS ``update-ref``.
"""

from __future__ import annotations

import os
import sys

import pytest

from hive.cp import merge_train as mt

os.environ.setdefault("HIVE_MERGE_LANES_MODE", "dry_run")


class FakeForge:
    """A minimal in-memory forge over the candidate queue."""

    def __init__(self, candidates, merged_trees, failures_by_tree, *, push_tip=None, fail_push=False):
        self.candidates = candidates
        self.merged_trees = merged_trees  # tuple(heads) -> merged sha
        self.failures_by_tree = failures_by_tree  # tree sha -> (test_id, kind)
        self.push_tip = push_tip  # expected old tip that ``push`` accepts
        self.fail_push = fail_push
        self.push_calls = []
        self.current_tip = push_tip

    def list_candidates(self, repo, target):
        return list(self.candidates)

    def fetch(self, repo, ref):
        return self.current_tip

    def merge_into_target(self, repo, target_tip, heads):
        key = tuple(heads)
        if key not in self.merged_trees:
            raise mt.MergeConflict("merge conflict", ("f.py",))
        return self.merged_trees[key]

    def unique_commits(self, repo, target_tip, head):
        return [head]

    def cherry_pick(self, repo, onto, commits):
        return commits[-1]

    def push(self, repo, target, sha, expected_tip):
        if self.fail_push or expected_tip != self.push_tip or self.current_tip != expected_tip:
            raise mt.MergeConflict(f"CAS lost: expected {expected_tip[:12]}, target is {self.current_tip[:12]}")
        self.push_calls.append((sha, expected_tip))
        self.current_tip = sha
        return sha


class FakeVerifier:
    def __init__(self, forge):
        self.forge = forge
        self.runs = 0

    def run(self, repo, tree_sha, tests=None):
        self.runs += 1
        return [mt.TestFailure(tid, kind) for tid, kind in self.forge.failures_by_tree.get(tree_sha, ())]


class FixedClock:
    def __init__(self, value=1000.0):
        self.value = value

    def now(self):
        return self.value


def _cand(cid, head, files, submitter="op"):
    return mt.Candidate(
        id=cid,
        repo="graeae-hive",
        branch=f"hv/{cid}",
        head_sha=head,
        base_sha="t0",
        files=frozenset(files),
        submitter=submitter,
        diff_class="code",
    )


def _runner(forge, clock=None):
    clock = clock or FixedClock()
    return mt.LaneRunner(forge, FakeVerifier(forge), clock, cache=mt.BaseSuiteCache(clock))


# ---- pure unit: bisect finds the single culprit -------------------------------


def test_batch_bisect_finds_the_single_culprit():
    """A failing batch of four disjoint candidates bisects to one culprit;
    the survivors are re-verified together and published as one batch."""
    heads = ("h1", "h2", "h3", "h4")
    pairs = {
        ("h1", "h2"): "m12",
        ("h3", "h4"): "m34",
        ("h1",): "m1",
        ("h2",): "m2",
        ("h3",): "m3",
        ("h4",): "m4",
        ("h2", "h3"): "m23",
    }
    pairs[("h1", "h2", "h3", "h4")] = "m1234"
    failures = {
        "m1234": (("t_bad", "fail"),),
        "m12": (("t_bad", "fail"),),
        "m34": (),
        "m1": (("t_bad", "fail"),),
        "m2": (),
        "m3": (),
        "m4": (),
        "m23": (),
    }
    forge = FakeForge(
        [_cand(f"c{i + 1}", h, {f"f{i}.py"}) for i, h in enumerate(heads)], pairs, failures, push_tip="t0"
    )
    runner = _runner(forge)
    report = runner.run_lane(mt.Lane(repo="graeae-hive", target="deploy/x", apply=False), mt.Mode.DRY_RUN)

    # c1 failed alone; c2, c3 and c4 survived together in one run and merged
    assert list(report.failed) == ["c1"]
    assert report.failed["c1"] == ["t_bad"]
    assert report.would_merge == ["c2", "c3", "c4"]
    assert forge.push_calls == []  # apply=False: the live tick would have refused too
    decisions = {(d.job_id, d.action) for d in report.decisions}
    assert ("c1", "review_changes") in decisions
    assert ("c4", "would_merge") in decisions


# ---- live path: apply=True publishes the verified batch ----------------------


def test_live_apply_true_publishes_the_verified_batch():
    """On ``apply = True`` the live tick publishes the green batch with
    ``forge.push`` (the batch merge lands, not one head per manual CAS)."""
    trees = {("h1", "h2"): "m12", ("h1",): "m1", ("h2",): "m2"}
    forge = FakeForge(
        [_cand("c1", "h1", {"a.py"}), _cand("c2", "h2", {"b.py"})],
        trees,
        {"m12": (), "m1": (), "m2": ()},
        push_tip="t0",
    )
    runner = _runner(forge)
    report = runner.run_lane(mt.Lane(repo="graeae-hive", target="deploy/x", apply=True), mt.Mode.LIVE)

    assert report.merged == ["c1", "c2"]
    assert report.would_merge == []
    assert report.tip_after == "m12"
    assert forge.push_calls == [("m12", "t0")]
    assert all(d.action == "merge" for d in report.decisions)


def test_live_apply_false_records_would_merge_and_writes_nothing():
    """``merge_lanes.apply`` false everywhere means the live tick still computes
    the batch but refuses to write: every decision is ``would_merge``."""
    trees = {("h1", "h2"): "m12", ("h1",): "m1", ("h2",): "m2"}
    forge = FakeForge(
        [_cand("c1", "h1", {"a.py"}), _cand("c2", "h2", {"b.py"})],
        trees,
        {"m12": (), "m1": (), "m2": ()},
        push_tip="t0",
    )
    runner = _runner(forge)
    report = runner.run_lane(mt.Lane(repo="graeae-hive", target="deploy/x", apply=False), mt.Mode.LIVE)

    assert report.would_merge == ["c1", "c2"]
    assert report.merged == []
    assert forge.push_calls == []
    assert all(d.action == "would_merge" and d.tier == "needs_approval" for d in report.decisions)


def test_live_cas_conflict_is_never_a_silent_overwrite():
    """The live publish keeps the runner's one-choke-point rule: ``push``
    carries the expected old tip, and a moved target is a refusal recorded on
    the report — the batch never lands, the target is never force-written,
    and the tick never crashes with an unhandled CAS loss."""
    trees = {("h1",): "m1"}
    forge = FakeForge([_cand("c1", "h1", {"a.py"})], trees, {"m1": ()}, push_tip="t0", fail_push=True)
    runner = _runner(forge)
    report = runner.run_lane(mt.Lane(repo="graeae-hive", target="deploy/x", apply=True), mt.Mode.LIVE)

    assert report.merged == []
    assert forge.push_calls == []
    assert forge.current_tip == "t0"  # untouched
    # the refusal is recorded, not swallowed
    assert report.questions.get("c1", "").startswith("c1: the lane target")
    decisions = {(d.job_id, d.action) for d in report.decisions}
    assert ("c1", "ask") in decisions


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-v"]))
