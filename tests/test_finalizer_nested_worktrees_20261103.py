"""The finalizer never commits a nested git worktree or repo (2026-11-03).

Live 2026-11-02, merge-pass continuation 01a19f6d (graeae-hive,
hv/ty-dialect-20261102): the loop left two git worktrees of its own workspace
INSIDE the work tree -- ``.hive-base-100234e4e13a`` (a detached base checkout,
the verifier's naming) and ``.merge-probe`` (a probe merge on ``mp-probe``).
``git status`` lists each as one untracked ``<dir>/`` entry; ``git add --
<dir>/`` stages it as a gitlink (an embedded repository, mode 160000) that the
diff then names ``<dir>`` without the slash, so the commit's paths never matched
the filtered set and the finalizer failed with ``committed_unexpected_paths:
.hive-base-100234e4e13a, .merge-probe`` -- after committing a WIP commit of two
gitlinks pointing at commits that exist nowhere but that workspace.

A nested repository is never deliverable work: its content is not committed,
only a pointer to a commit no remote has. The finalizer now skips an untracked
entry that is the root of a git work tree (``.git`` file or directory inside),
recording ``nested_git_repo``; every real untracked file and directory is still
committed and the unexpected-paths guard is unchanged.
"""

import os
import subprocess
from pathlib import Path

from test_codex_per_job_model_20261101 import worker

BRANCH = "hv/task-20261103"


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(cwd), *args],
        check=True,
        capture_output=True,
        text=True,
        env=_env(),
    ).stdout


def _env() -> dict:
    env = dict(os.environ)
    env.update(
        GIT_AUTHOR_NAME="Test",
        GIT_AUTHOR_EMAIL="test@example.invalid",
        GIT_COMMITTER_NAME="Test",
        GIT_COMMITTER_EMAIL="test@example.invalid",
        GIT_CONFIG_GLOBAL=os.devnull,
        GIT_CONFIG_NOSYSTEM="1",
    )
    return env


def workspace(tmp_path: Path) -> Path:
    """A clone on a task branch, with origin/HEAD resolvable (not the default)."""
    origin = tmp_path / "origin.git"
    seed = tmp_path / "seed"
    subprocess.run(["git", "init", "-q", "--bare", "-b", "main", str(origin)], check=True, env=_env())
    subprocess.run(["git", "init", "-q", "-b", "main", str(seed)], check=True, env=_env())
    (seed / "README.md").write_text("seed\n")
    git(seed, "add", "README.md")
    git(seed, "commit", "-q", "-m", "seed")
    git(seed, "push", "-q", str(origin), "main")
    work = tmp_path / "ws"
    subprocess.run(["git", "clone", "-q", str(origin), str(work)], check=True, env=_env())
    git(work, "checkout", "-q", "-b", BRANCH)
    return work


def finalize(work: Path) -> dict:
    return worker.finalize_uncommitted_work(str(work), {"id": "job-1"}, _env())


def committed_paths(work: Path) -> list[str]:
    return git(work, "diff", "--name-only", "HEAD~1", "HEAD").split()


def test_nested_worktrees_are_skipped_and_real_work_is_committed(tmp_path):
    work = workspace(tmp_path)
    git(work, "worktree", "add", "-q", "--detach", str(work / ".hive-base-100234e4e13a"), "HEAD")
    git(work, "worktree", "add", "-q", "-b", "mp-probe", str(work / ".merge-probe"), "HEAD")
    (work / "fix.py").write_text("x = 1\n")

    report = finalize(work)

    assert report.get("finalizer_error") is None, report
    assert report["committed"] is True, report
    assert committed_paths(work) == ["fix.py"]
    skipped = {s["path"]: s["reason"] for s in report["skipped"]}
    assert skipped == {
        ".hive-base-100234e4e13a/": "nested_git_repo",
        ".merge-probe/": "nested_git_repo",
    }
    # Left in place in the preserved workspace, still registered: the
    # finalizer commits nothing of them and deletes nothing.
    assert "mp-probe" in git(work, "worktree", "list")


def test_only_nested_repos_commits_nothing(tmp_path):
    work = workspace(tmp_path)
    git(work, "worktree", "add", "-q", "--detach", str(work / ".hive-base-abc"), "HEAD")
    subprocess.run(["git", "init", "-q", str(work / "vendor-clone")], check=True, env=_env())
    head = git(work, "rev-parse", "HEAD")

    report = finalize(work)

    assert report["status"] == "skipped_only", report
    assert report["committed"] is False
    assert git(work, "rev-parse", "HEAD") == head
    assert {s["reason"] for s in report["skipped"]} == {"nested_git_repo"}


def test_real_untracked_directory_is_still_committed(tmp_path):
    """The skip is for repository roots only: a plain new directory (even a
    dot-named one, even one holding a file called .gitkeep) is work."""
    work = workspace(tmp_path)
    (work / ".merge-notes").mkdir()
    (work / ".merge-notes" / "plan.md").write_text("plan\n")
    (work / "pkg").mkdir()
    (work / "pkg" / ".gitkeep").write_text("")
    (work / "pkg" / "mod.py").write_text("y = 2\n")

    report = finalize(work)

    assert report.get("finalizer_error") is None, report
    assert report["committed"] is True, report
    assert sorted(committed_paths(work)) == [".merge-notes/plan.md", "pkg/.gitkeep", "pkg/mod.py"]
    assert report["skipped"] == []


def test_is_nested_git_repo_unit(tmp_path):
    (tmp_path / "wt").mkdir()
    (tmp_path / "wt" / ".git").write_text("gitdir: /elsewhere\n")
    (tmp_path / "clone" / ".git").mkdir(parents=True)
    (tmp_path / "plain").mkdir()
    (tmp_path / "file.txt").write_text("")
    assert worker._finalizer_nested_repo(str(tmp_path), "wt/")
    assert worker._finalizer_nested_repo(str(tmp_path), "clone/")
    assert not worker._finalizer_nested_repo(str(tmp_path), "plain/")
    assert not worker._finalizer_nested_repo(str(tmp_path), "file.txt")
    assert not worker._finalizer_nested_repo(str(tmp_path), "missing/")


def test_a_staged_submodule_is_still_the_jobs_work(tmp_path):
    """Only UNTRACKED (``??``) repository roots are skipped. A submodule the
    loop added on purpose (``git submodule add`` stages the gitlink and
    ``.gitmodules``) shows as ``A`` and is committed as before."""
    work = workspace(tmp_path)
    sub = work / "vendor" / "lib"
    subprocess.run(["git", "init", "-q", "-b", "main", str(sub)], check=True, env=_env())
    (sub / "lib.c").write_text("int x;\n")
    git(sub, "add", "lib.c")
    git(sub, "commit", "-q", "-m", "lib")
    (work / ".gitmodules").write_text('[submodule "vendor/lib"]\n\tpath = vendor/lib\n\turl = ../lib.git\n')
    git(work, "add", ".gitmodules", "vendor/lib")

    report = finalize(work)

    assert report.get("finalizer_error") is None, report
    assert report["committed"] is True, report
    assert sorted(committed_paths(work)) == [".gitmodules", "vendor/lib"]
    assert report["skipped"] == []
