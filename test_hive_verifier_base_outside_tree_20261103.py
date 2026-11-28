"""The base worktree and its junit report live OUTSIDE the tree under test (2026-11-03).

Live 2026-11-02, merge-pass continuation 01a19f6d (graeae-hive): the base
checkout ``<repo_dir>/.hive-base-<sha>`` sat INSIDE the work tree, so while (or
after an interrupted) base run ``git status`` of that tree showed it as an
untracked ``.hive-base-<sha>/`` entry -- a nested worktree that the worker's
finalizer staged as a gitlink and then refused with
``committed_unexpected_paths``. Its junit report (``worktree.parent``) landed in
the work tree as well, and the merged tree's root ``conftest.py`` was an
ancestor of the base suite's rootdir.

The base worktree is now a SIBLING of ``repo_dir`` (named after it, so two
trees in one directory never share one), and its report sits next to it: the
tree under verification never gains an entry.
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import pytest

from hive.workers import hive_verifier as hv
from test_hive_verifier_20261101 import BASE, REPO, FakeRepo, base_repo, git


@pytest.fixture
def repo(tmp_path):
    return FakeRepo(tmp_path)


def test_the_base_run_adds_nothing_to_the_work_tree(repo, tmp_path, monkeypatch):
    repo = base_repo(repo)
    workdir = Path(repo.work)
    before = git(workdir, "status", "--porcelain", "--untracked-files=all")
    base_sha = git(workdir, "rev-parse", f"origin/{BASE}")
    monkeypatch.setattr(hv, "suite_python", lambda *_a, **_k: sys.executable)
    real = hv.python_suite_run
    seen: dict[str, object] = {}

    def recording(repo_name, tree, **kw):
        result = real(repo_name, tree, **kw)
        # Observed WHILE the base worktree exists (an interrupted run leaves
        # exactly this state behind).
        seen["tree"] = Path(tree)
        seen["status"] = git(workdir, "status", "--porcelain", "--untracked-files=all")
        seen["junit"] = hv.junit_path(Path(tree))
        return result

    monkeypatch.setattr(hv, "python_suite_run", recording)
    ids, ran = hv.base_failing_ids(
        REPO, workdir, base_sha, cache=tmp_path / "base-cache", deadline=time.monotonic() + 120
    )

    assert ran is True
    assert ids == {"test_known.py::test_k1", "test_known.py::test_k2"}
    tree = seen["tree"]
    assert workdir.resolve() not in tree.resolve().parents, tree
    assert workdir.resolve() not in Path(seen["junit"]).resolve().parents, seen["junit"]
    assert seen["status"] == before, seen["status"]
    assert git(workdir, "status", "--porcelain", "--untracked-files=all") == before
    assert not tree.exists()
    assert git(workdir, "worktree", "list", "--porcelain").count("worktree ") == 1


def test_two_trees_in_one_directory_get_distinct_base_worktrees(tmp_path):
    a = hv.base_worktree_path(tmp_path / "graeae-hive", "100234e4e13a760517d5508e5694fda0726a700e")
    b = hv.base_worktree_path(tmp_path / "zoder", "100234e4e13a760517d5508e5694fda0726a700e")
    assert a != b
    assert a.parent == b.parent == tmp_path
    assert hv.junit_path(a) != hv.junit_path(b)
