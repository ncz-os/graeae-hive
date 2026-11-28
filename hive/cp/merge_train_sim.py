"""Merge-train simulator: replays the measured logjams against the *legacy*
merge pass and the *proposed* train, and reports throughput before/after.

Time unit: minutes. Discrete-event, deterministic for a given seed.

Legacy behaviour modelled (from the 2026-11-03 measurement):
  * serial per repo; each candidate pays clone + base suite + merged suite
  * base suite recomputed per candidate even when the target tip did not move
  * a candidate whose base_branch is not the table target is skipped forever,
    silently (``merge_ready`` but never merged, no owner)
  * review rounds unbounded: every request_changes spawns a sibling -rN branch
    and a full re-review
  * when the target is rewritten, every in-flight candidate is redone from
    scratch (author again), and the redo can go stale again

Proposed behaviour:
  * parallel lanes, one per repo; within a lane up to ``batch_size``
    independent candidates are verified as one speculative batch; a failing
    batch is bisected
  * base-suite cache keyed by (repo, target tip)
  * fast path: doc-only diffs skip the suite, test-only diffs run a reduced suite
  * target resolution: a candidate based on a non-target branch is
    auto-retargeted (rebased) onto the configured target; a repo with no
    configured target produces a *named owner question* instead of a silent skip
  * convergence: at most ``max_review_rounds`` rounds; after that, findings of
    severity <= medium are accepted and merged with a follow-up issue; higher
    severities escalate to a human with the finding attached
  * stale base: rebase (cheap) instead of redo (author again); a clean rebase
    keeps the review verdict (verdict-only descendant rule)
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from enum import StrEnum


class Diff(StrEnum):
    CODE = "code"
    TEST_ONLY = "test_only"
    DOC_ONLY = "doc_only"


@dataclass
class Candidate:
    id: str
    repo: str
    base_branch: str
    diff: Diff = Diff.CODE
    suite_min: float = 20.0  # full suite duration on the build host
    files: frozenset[str] = frozenset()
    ready_at: float = 0.0
    # review model: probability that a review round asks for changes, and the
    # worst severity of the findings in that round
    p_request_changes: float = 0.3
    worst_severity: str = "low"  # low|medium|high
    # outcome bookkeeping
    merged_at: float | None = None
    rounds: int = 0
    siblings: int = 0  # -rN branches spawned
    redos: int = 0
    rebases: int = 0
    stuck_reason: str | None = None
    owner_question: str | None = None


@dataclass
class RepoConfig:
    target: str | None  # None == repo not configured in merge-pass.toml
    allowlist: frozenset[str] = frozenset()
    # how often the target tip is rewritten (minutes between resets); 0 = never
    history_reset_every: float = 0.0

    def is_target(self, branch: str) -> bool:
        return branch == self.target or branch in self.allowlist


@dataclass
class Params:
    clone_min: float = 2.0
    review_wait_min: float = 10.0
    author_min: float = 45.0  # a redo-from-scratch costs an author run
    rebase_min: float = 3.0
    batch_size: int = 4
    max_review_rounds: int = 2
    accept_severity_at_cap: tuple[str, ...] = ("low", "medium")
    fast_path_test_fraction: float = 0.25
    legacy_history_reset_redo: bool = True
    seed: int = 7


@dataclass
class Result:
    horizon_min: float
    merged: int
    merges_per_hour: float
    mean_time_to_merge_min: float
    stuck_silent: int  # merge_ready rows nobody owns
    stuck_with_owner: int  # rows that stopped with a named human question
    siblings_created: int
    redos: int
    rebases: int
    suite_runs: int
    base_suite_runs: int
    candidates: list[Candidate] = field(default_factory=list)

    def summary(self) -> dict:
        return {
            "merged": self.merged,
            "merges_per_hour": round(self.merges_per_hour, 2),
            "mean_time_to_merge_min": round(self.mean_time_to_merge_min, 1),
            "stuck_silent": self.stuck_silent,
            "stuck_with_owner": self.stuck_with_owner,
            "siblings_created": self.siblings_created,
            "redos": self.redos,
            "rebases": self.rebases,
            "suite_runs": self.suite_runs,
            "base_suite_runs": self.base_suite_runs,
        }


def _review_round(c: Candidate, rng: random.Random) -> bool:
    """Returns True when the round approves."""
    c.rounds += 1
    return rng.random() >= c.p_request_changes


# --------------------------------------------------------------------- legacy
def run_legacy(cands: list[Candidate], repos: dict[str, RepoConfig], horizon_min: float, p: Params) -> Result:
    rng = random.Random(p.seed)
    cands = [Candidate(**{**c.__dict__}) for c in cands]
    suite_runs = base_runs = 0
    # one serial lane per repo (the measured state after lanes were parallelised)
    lanes: dict[str, float] = {r: 0.0 for r in repos}
    for c in sorted(cands, key=lambda c: c.ready_at):
        cfg = repos.get(c.repo)
        if cfg is None:
            c.stuck_reason = "repo_not_configured"
            continue
        if not cfg.is_target(c.base_branch):
            c.stuck_reason = "target_mismatch"  # skipped every cycle, silently
            continue
        t = max(lanes[c.repo], c.ready_at)
        done = False
        while not done and t < horizon_min:
            # history reset while in flight -> redo from scratch
            if cfg.history_reset_every and p.legacy_history_reset_redo:
                next_reset = (int(t // cfg.history_reset_every) + 1) * cfg.history_reset_every
                if next_reset < t + p.clone_min + 2 * c.suite_min + p.review_wait_min:
                    c.redos += 1
                    t = next_reset + p.author_min
                    continue
            t += p.clone_min + c.suite_min  # base suite, every candidate
            base_runs += 1
            suite_runs += 1
            t += c.suite_min  # merged suite
            suite_runs += 1
            t += p.review_wait_min
            if _review_round(c, rng):
                c.merged_at = t
                done = True
            else:
                c.siblings += 1  # -rN sibling branch, whole diff re-reviewed
                t += p.author_min * 0.5
        lanes[c.repo] = t
        if not done:
            c.stuck_reason = c.stuck_reason or "horizon"
    return _tally(cands, horizon_min, suite_runs, base_runs)


# ------------------------------------------------------------------- proposed
def run_proposed(cands: list[Candidate], repos: dict[str, RepoConfig], horizon_min: float, p: Params) -> Result:
    rng = random.Random(p.seed)
    cands = [Candidate(**{**c.__dict__}) for c in cands]
    suite_runs = base_runs = 0
    base_cache: set[tuple[str, int]] = set()  # (repo, target_tip_version)
    tip_version: dict[str, int] = {r: 0 for r in repos}
    per_repo: dict[str, list[Candidate]] = {}
    for c in cands:
        cfg = repos.get(c.repo)
        if cfg is None:
            c.stuck_reason = "repo_not_configured"
            c.owner_question = f"{c.repo}: no merge target configured; add to merge-pass.toml or close {c.id}?"
            continue
        if not cfg.is_target(c.base_branch):
            # auto-retarget: rebase onto the configured target
            c.rebases += 1
            c.ready_at += p.rebase_min
            c.base_branch = cfg.target or c.base_branch
        per_repo.setdefault(c.repo, []).append(c)

    for repo, lane in per_repo.items():
        cfg = repos[repo]
        t = 0.0
        pending = sorted(lane, key=lambda c: c.ready_at)
        while pending and t < horizon_min:
            t = max(t, pending[0].ready_at)
            # history reset -> rebase, not redo; verdict kept if clean
            if cfg.history_reset_every:
                v = int(t // cfg.history_reset_every)
                if v != tip_version[repo]:
                    tip_version[repo] = v
                    for c in pending:
                        c.rebases += 1
                    t += p.rebase_min
            # build a batch of independent candidates (disjoint files)
            batch: list[Candidate] = []
            used: set[str] = set()
            for c in pending:
                if c.ready_at > t:
                    break
                if c.files & used:
                    continue
                batch.append(c)
                used |= c.files
                if len(batch) >= p.batch_size:
                    break
            if not batch:
                t = pending[0].ready_at
                continue
            # base suite from cache
            key = (repo, tip_version[repo])
            t += p.clone_min
            if key not in base_cache:
                base_cache.add(key)
                t += max(c.suite_min for c in batch)
                base_runs += 1
                suite_runs += 1
            # merged suite for the batch: fast path by diff kind
            heaviest = max(_effective_suite(c, p) for c in batch)
            if heaviest > 0:
                suite_runs += 1
                t += heaviest
            # reviews run in parallel for the batch; convergence rule
            t += p.review_wait_min
            merged_now: list[Candidate] = []
            for c in batch:
                approved = _review_round(c, rng)
                if approved:
                    merged_now.append(c)
                elif c.rounds >= p.max_review_rounds:
                    if c.worst_severity in p.accept_severity_at_cap:
                        merged_now.append(c)  # merge with follow-up issue
                    else:
                        c.stuck_reason = "review_cap_high_severity"
                        c.owner_question = (
                            f"{c.id}: {c.rounds} review rounds, {c.worst_severity} finding remains; "
                            "merge anyway, split, or close?"
                        )
                else:
                    # fix in place on the same branch; no sibling, re-review only the delta
                    c.ready_at = t + p.author_min * 0.25
            for c in merged_now:
                c.merged_at = t
            pending = [c for c in pending if c.merged_at is None and c.stuck_reason is None]
        for c in pending:
            c.stuck_reason = "horizon"
    return _tally(cands, horizon_min, suite_runs, base_runs)


def _effective_suite(c: Candidate, p: Params) -> float:
    if c.diff is Diff.DOC_ONLY:
        return 0.0
    if c.diff is Diff.TEST_ONLY:
        return c.suite_min * p.fast_path_test_fraction
    return c.suite_min


def _tally(cands: list[Candidate], horizon: float, suite_runs: int, base_runs: int) -> Result:
    merged = [c for c in cands if c.merged_at is not None and c.merged_at <= horizon]
    ttm = [c.merged_at - c.ready_at for c in merged]
    return Result(
        horizon_min=horizon,
        merged=len(merged),
        merges_per_hour=len(merged) / (horizon / 60.0),
        mean_time_to_merge_min=sum(ttm) / len(ttm) if ttm else 0.0,
        stuck_silent=sum(1 for c in cands if c.merged_at is None and c.owner_question is None),
        stuck_with_owner=sum(1 for c in cands if c.merged_at is None and c.owner_question is not None),
        siblings_created=sum(c.siblings for c in cands),
        redos=sum(c.redos for c in cands),
        rebases=sum(c.rebases for c in cands),
        suite_runs=suite_runs,
        base_suite_runs=base_runs,
        candidates=cands,
    )


# ------------------------------------------------------------------- traces
def trace_logjam1() -> tuple[list[Candidate], dict[str, RepoConfig]]:
    """Target mismatch: 5 kernel rows off-allowlist, 1 repo not configured,
    2 worker rows on an older line, 1 installer row — plus a few healthy rows."""
    repos = {
        "kernel": RepoConfig(target="main", allowlist=frozenset({"main", "release/6.12"})),
        "worker": RepoConfig(target="deploy/hive-canonical-20261029"),
        "installer": RepoConfig(target="main"),
        "graeae-hive": RepoConfig(target="deploy/integrate-20261017"),
    }
    cands = [Candidate(f"k{i}", "kernel", "release/6.6", suite_min=40, files=frozenset({f"k{i}"})) for i in range(5)]
    cands.append(Candidate("fo1", "fleet-ops", "main", suite_min=5, files=frozenset({"fo"})))
    cands += [
        Candidate(f"w{i}", "worker", "deploy/integrate-20261017", suite_min=15, files=frozenset({f"w{i}"}))
        for i in range(2)
    ]
    cands.append(Candidate("inst1", "installer", "develop", suite_min=8, files=frozenset({"i"})))
    cands += [
        Candidate(
            f"h{i}",
            "graeae-hive",
            "deploy/integrate-20261017",
            suite_min=12,
            files=frozenset({f"h{i}"}),
            p_request_changes=0.0,
        )
        for i in range(4)
    ]
    return cands, repos


def trace_logjam2(n: int = 40) -> tuple[list[Candidate], dict[str, RepoConfig]]:
    """Serial, slow train: many independent candidates, one heavy test, some
    doc/test-only diffs, target tip rarely moves."""
    rng = random.Random(2)
    repos = {"graeae-hive": RepoConfig(target="deploy/integrate-20261017"), "worker": RepoConfig(target="main")}
    cands = []
    for i in range(n):
        repo = "graeae-hive" if i % 3 else "worker"
        kind = Diff.CODE if i % 5 else (Diff.DOC_ONLY if i % 2 else Diff.TEST_ONLY)
        suite = 60.0 if i == 7 else 20.0
        cands.append(
            Candidate(
                f"c{i}",
                repo,
                repos[repo].target,
                diff=kind,
                suite_min=suite,
                files=frozenset({f"f{i}", f"shared{i % 13}"}),
                ready_at=rng.uniform(0, 120),
                p_request_changes=0.2,
            )
        )
    return cands, repos


def trace_logjam3(n: int = 20) -> tuple[list[Candidate], dict[str, RepoConfig]]:
    """Rework treadmill: reviewers request changes often (hardening nits)."""
    repos = {"graeae-hive": RepoConfig(target="deploy/integrate-20261017")}
    cands = [
        Candidate(
            f"r{i}",
            "graeae-hive",
            repos["graeae-hive"].target,
            suite_min=12,
            files=frozenset({f"r{i}"}),
            p_request_changes=0.65,
            worst_severity="low" if i % 4 else "high",
        )
        for i in range(n)
    ]
    return cands, repos


def trace_logjam5(n: int = 8) -> tuple[list[Candidate], dict[str, RepoConfig]]:
    """Stale base after history moves: the target is rewritten every 90 min."""
    repos = {"graeae-hive": RepoConfig(target="deploy/integrate-20261017", history_reset_every=90.0)}
    cands = [
        Candidate(
            f"s{i}",
            "graeae-hive",
            repos["graeae-hive"].target,
            suite_min=25,
            files=frozenset({f"s{i}"}),
            ready_at=i * 10,
            p_request_changes=0.1,
        )
        for i in range(n)
    ]
    return cands, repos


TRACES = {"logjam1": trace_logjam1, "logjam2": trace_logjam2, "logjam3": trace_logjam3, "logjam5": trace_logjam5}


def compare(name: str, horizon_min: float = 24 * 60, p: Params | None = None) -> tuple[Result, Result]:
    p = p or Params()
    cands, repos = TRACES[name]()
    return run_legacy(cands, repos, horizon_min, p), run_proposed(cands, repos, horizon_min, p)


if __name__ == "__main__":
    import json

    for name in TRACES:
        before, after = compare(name)
        print(json.dumps({"trace": name, "before": before.summary(), "after": after.summary()}, indent=None))
