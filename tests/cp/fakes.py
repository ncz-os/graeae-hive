"""Test doubles for the merge-train ports. No git, no network.

Shas are readable strings so a test can assert on them:

* a target tip is whatever the test seeds, e.g. ``"T0"``;
* ``merge_into_target`` returns ``"merge:<tip>:<head1>+<head2>"``;
* ``cherry_pick`` returns ``"rebased:<onto>:<commit1>+<commit2>"``;
* ``push`` fast-forwards the seeded tip to the merged sha and returns it.

``FakeVerifier`` derives a tree's failures from the heads named in its sha:
the repo's base failures plus the failures injected for any culprit head.
"""

from __future__ import annotations

import threading
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field, replace

from hive.cp.merge_train import Candidate, MergeConflict, TestFailure


class FakeClock:
    def __init__(self, start: float = 1_700_000_000.0):
        self.t = start

    def now(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


def heads_in(sha: str) -> list[str]:
    """Every head a fake sha contains, including those already in its tip."""
    if sha.startswith("merge:"):
        prefix, heads = sha[len("merge:") :].rsplit(":", 1)
        return heads_in(prefix) + (heads.split("+") if heads else [])
    if sha.startswith("rebased:"):
        onto, commits = sha[len("rebased:") :].rsplit(":", 1)
        return heads_in(onto) + [sha] + [c.split(".", 1)[0] for c in commits.split("+") if c]
    return [sha]


@dataclass
class FakeForge:
    tips: dict[tuple[str, str], str]
    candidates: dict[str, list[Candidate]] = field(default_factory=dict)
    merge_conflicts: dict[str, list[str]] = field(default_factory=dict)  # head -> conflicting files
    cherry_conflicts: dict[str, list[str]] = field(default_factory=dict)  # head -> conflicting files
    unique: dict[str, list[str]] = field(default_factory=dict)  # head -> unique commits (default one)
    calls: list[tuple] = field(default_factory=list)
    pushes: list[tuple[str, str, str, str]] = field(default_factory=list)

    def list_candidates(self, repo: str, target: str) -> list[Candidate]:
        self.calls.append(("list_candidates", repo, target))
        return [replace(c) for c in self.candidates.get(repo, []) if c.repo == repo]

    def fetch(self, repo: str, ref: str) -> str:
        self.calls.append(("fetch", repo, ref))
        return self.tips[(repo, ref)]

    def merge_into_target(self, repo: str, target_tip: str, heads: Sequence[str]) -> str:
        self.calls.append(("merge_into_target", repo, target_tip, tuple(heads)))
        for head in heads:
            if head in self.merge_conflicts:
                raise MergeConflict(f"{head} conflicts", self.merge_conflicts[head])
        return f"merge:{target_tip}:{'+'.join(heads)}"

    def unique_commits(self, repo: str, target_tip: str, head: str) -> list[str]:
        self.calls.append(("unique_commits", repo, target_tip, head))
        return list(self.unique.get(head, [f"{head}.c1"]))

    def cherry_pick(self, repo: str, onto: str, commits: Sequence[str]) -> str:
        self.calls.append(("cherry_pick", repo, onto, tuple(commits)))
        for commit in commits:
            head = commit.split(".", 1)[0]
            if head in self.cherry_conflicts:
                raise MergeConflict(f"{commit} conflicts", self.cherry_conflicts[head])
        return f"rebased:{onto}:{'+'.join(commits)}"

    def push(self, repo: str, target: str, sha: str, expected_tip: str) -> str:
        self.calls.append(("push", repo, target, sha, expected_tip))
        current = self.tips[(repo, target)]
        if current != expected_tip:
            raise RuntimeError(f"not a fast-forward: tip is {current}, expected {expected_tip}")
        self.tips[(repo, target)] = sha
        self.pushes.append((repo, target, sha, expected_tip))
        return sha

    def merges(self) -> list[tuple[str, ...]]:
        return [c[3] for c in self.calls if c[0] == "merge_into_target"]


@dataclass
class FakeVerifier:
    base_failures: dict[str, set[str]] = field(default_factory=dict)  # repo -> ids failing on every tree
    culprits: dict[str, list[TestFailure]] = field(default_factory=dict)  # head -> failures it introduces
    flaky_once: set[str] = field(default_factory=set)  # ids that ERROR the first time a merged tree is run
    runs: list[tuple[str, str, tuple[str, ...] | None]] = field(default_factory=list)
    on_run: object = None  # optional callable(repo, sha, tests) for synchronisation tests
    _seen: set[tuple[str, str]] = field(default_factory=set)
    _lock: threading.Lock = field(default_factory=threading.Lock)
    _active: dict[str, int] = field(default_factory=dict)
    max_active: dict[str, int] = field(default_factory=dict)

    def run(self, repo: str, tree_sha: str, tests: Sequence[str] | None = None) -> list[TestFailure]:
        with self._lock:
            self.runs.append((repo, tree_sha, tuple(tests) if tests is not None else None))
            self._active[repo] = self._active.get(repo, 0) + 1
            self.max_active[repo] = max(self.max_active.get(repo, 0), self._active[repo])
        try:
            if self.on_run is not None:
                self.on_run(repo, tree_sha, tests)
            failures: dict[str, TestFailure] = {}
            for tid in self.base_failures.get(repo, set()):
                failures[tid] = TestFailure(tid, "fail")
            for head in heads_in(tree_sha):
                for f in self.culprits.get(head, []):
                    failures[f.test_id] = f
            with self._lock:
                for tid in self.flaky_once if tree_sha.startswith("merge:") else ():
                    key = (tree_sha, tid)
                    if key not in self._seen and (tests is None or tid in tests):
                        self._seen.add(key)
                        failures[tid] = TestFailure(tid, "error")
            out = list(failures.values())
            if tests is not None:
                wanted = set(tests)
                out = [f for f in out if f.test_id in wanted]
            return sorted(out, key=lambda f: f.test_id)
        finally:
            with self._lock:
                self._active[repo] -= 1

    def full_runs(self) -> list[tuple[str, str, tuple[str, ...] | None]]:
        return [r for r in self.runs if r[2] is None]


def make_candidates(
    repo: str, n: int, base: str = "T0", prefix: str = "c", files: Iterable[Iterable[str]] | None = None
) -> list[Candidate]:
    file_sets = list(files) if files is not None else [[f"{prefix}{i}.py"] for i in range(n)]
    return [
        Candidate(
            id=f"{prefix}{i}",
            repo=repo,
            branch=f"review/{prefix}{i}",
            head_sha=f"h{prefix}{i}",
            base_sha=base,
            files=frozenset(file_sets[i]),
            submitter=f"{prefix}{i}-author",
        )
        for i in range(n)
    ]
