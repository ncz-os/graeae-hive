"""A branch that merged the base in must not attribute the base's commits.

Live 2026-11-07 and again 2026-11-08: `build:zeroclaw` jobs on branches that had
merged the integrate tip failed `ai_attribution_trailer` on
`0abc9b6c1965` — the tip's OWN "Verifier: say why delivery-less rows get no
decision", authored `JasonPerlow <jasonperlow@users.noreply.github.com>`.

The job's recorded base sha is where the branch was cut, so `<base>..HEAD`
legitimately contains every commit the branch merged in from the base branch.
Those are not the job's work. The range now excludes the base branch's tip when
the clone has `origin/<base_branch>`, which leaves exactly what the job added.
"""

from __future__ import annotations

import importlib.util
import os
import subprocess
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
WORKER_PATH = ROOT / "deploy" / "hive_worker.py"


@pytest.fixture(scope="module")
def worker():
    budget = types.ModuleType("hive_budget")
    budget.FAILURE_REASON = "budget_exceeded"
    provenance = types.ModuleType("provenance")
    provenance.STATIC_AGENT_MODELS = {}
    provenance.KNOWN_COST_TIERS = set()
    originals = {n: sys.modules.get(n) for n in ("hive_budget", "provenance")}
    sys.modules["hive_budget"] = budget
    sys.modules["provenance"] = provenance
    for name in ("codex_delivery", "llm_roles", "push_policy", "review_evidence"):
        module = types.ModuleType("hive." + name)
        if name == "codex_delivery":
            module.fleet_git_env = lambda *a, **kw: {}
        if name == "push_policy":
            module.argonas_url_for_slug = lambda slug: slug
            module.resolve_private_clone_url = lambda *a, **kw: None
        originals["hive." + name] = sys.modules.get("hive." + name)
        sys.modules["hive." + name] = module
    spec = importlib.util.spec_from_file_location("hive_worker_base_ref", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


def _git(repo, *args, **kw):
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "Jason Perlow",
        "GIT_AUTHOR_EMAIL": "jperlow@gmail.com",
        "GIT_COMMITTER_NAME": "Jason Perlow",
        "GIT_COMMITTER_EMAIL": "jperlow@gmail.com",
    }
    return subprocess.check_output(
        ["git", "-C", str(repo), *args], text=True, stderr=subprocess.STDOUT, env=env
    ).strip()


def _branch_that_merged_the_base(tmp_path):
    """main: A-B-C · branch off A, one commit, then merge main (bringing B and C)."""
    remote = tmp_path / "remote.git"
    work = tmp_path / "work"
    subprocess.check_call(["git", "init", "-q", "--bare", str(remote)])
    subprocess.check_call(["git", "init", "-q", "-b", "main", str(work)])
    _git(work, "remote", "add", "origin", str(remote))
    for name in ("a", "b", "c"):
        (work / f"{name}.txt").write_text(name)
        _git(work, "add", f"{name}.txt")
        _git(work, "commit", "-q", "-m", name)
    base_sha = _git(work, "rev-parse", "HEAD~2")  # A
    _git(work, "push", "-q", "origin", "main")
    _git(work, "checkout", "-q", "-b", "feature", base_sha)
    (work / "job.txt").write_text("job")
    _git(work, "add", "job.txt")
    _git(work, "commit", "-q", "-m", "the job's own commit")
    job_sha = _git(work, "rev-parse", "HEAD")
    _git(work, "merge", "-q", "--no-ff", "-m", "merge main", "origin/main")
    _git(work, "checkout", "-q", "main")
    return work, base_sha, job_sha


def test_the_merged_in_base_commits_are_not_the_jobs(worker, tmp_path):
    work, base_sha, job_sha = _branch_that_merged_the_base(tmp_path)
    _git(work, "checkout", "-q", "feature")
    env = os.environ.copy()
    naive = worker._commits_on_range(str(work), base_sha, env)
    assert job_sha in naive and len(naive) == 3, naive  # B, C and the job's
    excluded = worker._commits_on_range(
        str(work), base_sha, env, exclude=worker._base_ref(str(work), "main", env)
    )
    assert excluded == [job_sha], excluded


def test_the_exclusion_degrades_to_the_plain_range(worker, tmp_path):
    work, base_sha, _job_sha = _branch_that_merged_the_base(tmp_path)
    _git(work, "checkout", "-q", "feature")
    env = os.environ.copy()
    assert worker._base_ref(str(work), "no-such-branch", env) is None
    assert worker._base_ref(str(work), "", env) is None
    assert len(worker._commits_on_range(str(work), base_sha, env, exclude=None)) == 3


def test_the_finalizer_asks_for_the_base_branch(worker):
    src = Path(worker.__file__).read_text()
    assert "_base_ref(workdir, str(job.get(\"base_branch\") or \"\"), env)" in src


def test_an_unresolvable_exclude_fails_loudly_and_names_git(worker, tmp_path):
    """A missing exclude ref is a failure, not a silent widening of the range.

    ``rev-list`` with an unknown revision exits 128. Before, that stderr was
    sent to DEVNULL and the row only saw ``CalledProcessError`` -- no ref, no
    reason -- while a future refactor that swallowed the error would have
    returned the base branch's commits as the job's own (the attribution
    failure this module exists to prevent).
    """
    work, base_sha, _job_sha = _branch_that_merged_the_base(tmp_path)
    _git(work, "checkout", "-q", "feature")
    with pytest.raises(RuntimeError) as excinfo:
        worker._commits_on_range(
            str(work), base_sha, os.environ.copy(), exclude="origin/does-not-exist"
        )
    message = str(excinfo.value)
    assert "rev-list exited 128" in message, message
    assert "does-not-exist" in message, message


def test_the_not_flag_stays_after_the_range(worker):
    """``--not`` negates everything after it, so the range must precede it.

    Putting ``--not <exclude>`` BEFORE ``<baseline>..HEAD`` negates the range
    too and returns no commits at all -- every row would read as "delivered
    nothing". The working form the tests above exercise depends on the range
    being the positive side, which only holds if ``--not`` comes last.
    """
    src = Path(worker.__file__).read_text()
    range_at = src.index('f"{baseline}..HEAD"')
    not_at = src.index('*(["--not", exclude] if exclude else [])')
    assert not_at > range_at, (
        "--not must follow the revision range; before it negates the range too"
    )


def test_a_broken_clone_is_not_a_missing_base_branch(worker, tmp_path):
    """Only an answered "no such ref" may mean "no exclusion".

    ``rev-parse --verify -q`` answers 1 for a ref the clone does not have, but
    on some paths it also answers 1 with empty stderr for a directory that is
    not a repository at all -- collapsing "cannot answer" into "no such ref"
    (live 2026-11-11: this host's /tmp/.git made every tmpdir probe inherit
    the ambient repository). The `--show-toplevel == workdir` answerability
    gate runs first so an unanswerable workdir raises loudly instead of
    degrading into the quiet None. Treating both as None would silently drop
    the exclusion and widen the range to the base branch's own commits, which
    the attribution guard then fails on somebody else's commit: the exact
    mis-attribution _base_ref exists to prevent. The unanswerable case stays a
    check failure and quotes git.
    """
    with pytest.raises(RuntimeError) as excinfo:
        worker._base_ref(str(tmp_path), "main", os.environ.copy())
    message = str(excinfo.value)
    assert "base ref check failed" in message, message
    assert "top level" in message, message


def test_a_missing_branch_is_still_the_quiet_answer(worker, tmp_path):
    """The degradation the finalizer depends on is unchanged: exit 1 -> None."""
    work, _base_sha, _job_sha = _branch_that_merged_the_base(tmp_path)
    env = os.environ.copy()
    assert worker._base_ref(str(work), "no-such-branch", env) is None
    assert worker._base_ref(str(work), "", env) is None
