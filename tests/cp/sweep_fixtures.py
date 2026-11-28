"""Shared helpers for the branch sweep tests: throwaway bare git repositories, no network."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

from hive.cp import branch_sweep as bs

DAY = 86400
NOW = 1_800_000_000  # a fixed "now" so ages are deterministic
RECENT = NOW - 2 * DAY
OLD = NOW - 40 * DAY
DATE = "20261104"


def git(cwd: Path, *args: str, date: int = RECENT) -> str:
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "sweep-test",
        "GIT_AUTHOR_EMAIL": "sweep-test@example.invalid",
        "GIT_COMMITTER_NAME": "sweep-test",
        "GIT_COMMITTER_EMAIL": "sweep-test@example.invalid",
        "GIT_AUTHOR_DATE": f"{date} +0000",
        "GIT_COMMITTER_DATE": f"{date} +0000",
    }
    completed = subprocess.run(["git", *args], cwd=cwd, env=env, capture_output=True, text=True, check=False)
    assert completed.returncode == 0, f"git {' '.join(args)}: {completed.stderr}"
    return completed.stdout.strip()


class Repo:
    """A work clone plus the bare remote the sweep operates on."""

    def __init__(self, root: Path) -> None:
        self.work = root / "work"
        self.bare = root / "origin.git"
        self.work.mkdir()
        git(self.work, "init", "-q", "-b", "main")
        git(self.work, "init", "-q", "--bare", "-b", "main", str(self.bare))
        git(self.work, "remote", "add", "origin", str(self.bare))
        self.commit("base.txt", "base", date=OLD)
        self.push("main")

    def commit(self, name: str, content: str, *, date: int = RECENT) -> str:
        (self.work / name).write_text(content + "\n", encoding="utf-8")
        git(self.work, "add", name)
        git(self.work, "commit", "-q", "-m", f"add {name}", date=date)
        return git(self.work, "rev-parse", "HEAD")

    def branch(self, name: str, start: str = "main") -> None:
        git(self.work, "checkout", "-q", "-b", name, start)

    def checkout(self, name: str) -> None:
        git(self.work, "checkout", "-q", name)

    def push(self, *names: str) -> None:
        git(self.work, "push", "-q", "origin", *[f"refs/heads/{n}:refs/heads/{n}" for n in names])

    def heads(self) -> dict[str, str]:
        out = git(self.bare, "for-each-ref", "--format=%(refname:short) %(objectname)", "refs/heads")
        return dict(line.split() for line in out.splitlines())

    def tags(self) -> dict[str, str]:
        out = git(self.bare, "for-each-ref", "--format=%(refname:short) %(objectname)", "refs/tags")
        return dict(line.split() for line in out.splitlines())


def classify(repo: Repo, **kwargs) -> dict[str, bs.Classification]:
    kwargs.setdefault("now", NOW)
    return {c.branch: c for c in bs.classify_branches(str(repo.bare), "main", **kwargs)}


def build_pile(repo: Repo) -> None:
    """One branch of every class plus protected names, all unmerged into main."""
    # redundant: its commit is cherry-picked into main
    repo.branch("review/redundant")
    sha = repo.commit("r.txt", "redundant")
    repo.push("review/redundant")
    repo.checkout("main")
    git(repo.work, "cherry-pick", sha, date=RECENT + 60)  # a new date keeps the hash distinct
    repo.push("main")
    # superseded: hv/short is a strict ancestor of hv/long
    repo.branch("hv/short")
    repo.commit("s1.txt", "one")
    repo.push("hv/short")
    repo.branch("hv/long", "hv/short")
    repo.commit("s2.txt", "two")
    repo.push("hv/long")
    # abandoned: old tip, nobody references it
    repo.branch("fix/abandoned")
    repo.commit("a.txt", "old", date=OLD)
    repo.push("fix/abandoned")
    # live: recent tip
    repo.branch("freebuff/live")
    repo.commit("l.txt", "new")
    repo.push("freebuff/live")
    # live because an open job references it even though it is old
    repo.branch("fix/referenced")
    repo.commit("ref.txt", "ref", date=OLD)
    repo.push("fix/referenced")
    # protected names, old and unreferenced, which would otherwise be abandoned
    for name in ("release/1.0", "deploy/prod", "kb/notes", "master"):
        repo.branch(name)
        repo.commit(f"{name.replace('/', '-')}.txt", name, date=OLD)
        repo.push(name)
    repo.checkout("main")


OPEN_JOBS = ["fix/referenced"]


def build_pile_heads() -> list[str]:
    return [
        "main",
        "master",
        "release/1.0",
        "deploy/prod",
        "kb/notes",
        "review/redundant",
        "hv/short",
        "hv/long",
        "fix/abandoned",
        "freebuff/live",
        "fix/referenced",
    ]
