"""An unrelated baseline must not attribute somebody else's commits to a job.

Live 2026-11-07, twice inside an hour (jobs `01a1b3ec-3012` and `01a1b38f-50cb`,
both `build:zeroclaw` on graeae-hive): the job's recorded base sha was **not an
ancestor** of the checked-out head, so ``git rev-list <base>..HEAD`` walked the
whole branch history — 106 commits on one row — and the attribution check then
failed the job on a commit that was never the job's: `0abc9b6c`, the integrate
tip's own "Verifier: say why delivery-less rows get no decision" commit, authored
`JasonPerlow <jasonperlow@users.noreply.github.com>`.

Two things are wrong with that, and both are the worker's:

* the range is not the job's range — when the recorded base is unrelated to the
  head (a rebuilt or re-cut branch), the commits between them are history the job
  inherited, not work it did;
* the finalizer compounded it: one of those rows reported
  ``nothing_to_commit`` while carrying 106 commits, which is the same range seen
  from the other side.

The range helper therefore establishes ancestry first and answers "no commits of
this job's" when it cannot. That is the safe answer: nothing is attributed, so
nothing can be failed for someone else's commit, and the delivery gate treats the
row as having delivered nothing rather than as having violated attribution.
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
    spec = importlib.util.spec_from_file_location("hive_worker_attr_baseline", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


def _git(repo: Path, *args: str) -> str:
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "Jason Perlow",
        "GIT_AUTHOR_EMAIL": "jperlow@gmail.com",
        "GIT_COMMITTER_NAME": "Jason Perlow",
        "GIT_COMMITTER_EMAIL": "jperlow@gmail.com",
    }
    return subprocess.check_output(
        ["git", "-C", str(repo), *args],
        text=True,
        stderr=subprocess.STDOUT,
        env=env,
    ).strip()


def _repo(tmp_path: Path) -> Path:
    """A repo with an unrelated orphan commit and a three-commit branch on main."""
    repo = tmp_path / "r"
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    (repo / "a.txt").write_text("a\n")
    _git(repo, "add", "a.txt")
    _git(repo, "commit", "-q", "-m", "one")
    (repo / "b.txt").write_text("b\n")
    _git(repo, "add", "b.txt")
    _git(repo, "commit", "-q", "-m", "two")
    _git(repo, "checkout", "-q", "--orphan", "unrelated")
    (repo / "c.txt").write_text("c\n")
    _git(repo, "add", "c.txt")
    _git(repo, "commit", "-q", "-m", "orphan")
    _git(repo, "checkout", "-q", "main")
    return repo


def test_an_ancestor_baseline_returns_the_jobs_commits(worker, tmp_path):
    repo = _repo(tmp_path)
    first = _git(repo, "rev-list", "--max-parents=0", "HEAD")
    commits = worker._commits_on_range(str(repo), first, os.environ.copy())
    assert len(commits) == 1, commits  # only "two" is on top of the root


def test_an_unrelated_baseline_attributes_nothing(worker, tmp_path):
    """The live bug: `rev-list <orphan>..HEAD` is the whole branch history."""
    repo = _repo(tmp_path)
    orphan = _git(repo, "rev-parse", "unrelated")
    raw = _git(repo, "rev-list", "--no-merges", f"{orphan}..HEAD")
    assert len(raw.splitlines()) == 2, "the raw range really does contain history"
    assert worker._commits_on_range(str(repo), orphan, os.environ.copy()) == []


def test_an_unanswerable_baseline_is_still_a_check_failure(worker, tmp_path):
    """An unknown sha or a non-repository must fail loud, not read as "no work".

    Only git's answer "this real commit is not behind HEAD" means unrelated; a
    question git cannot answer at all was a check failure before this change and
    stays one (tests/test_hive_worker_delivery_integrity.py pins that end to end).
    """
    repo = _repo(tmp_path)
    with pytest.raises(RuntimeError):
        worker._commits_on_range(str(repo), "0" * 40, os.environ.copy())
    with pytest.raises(RuntimeError):
        worker._commits_on_range(str(tmp_path), "main", os.environ.copy())


def test_attribution_then_sees_no_foreign_commit(worker, tmp_path, monkeypatch):
    """End to end on the helper the delivery path calls: no false violation."""
    repo = _repo(tmp_path)
    orphan = _git(repo, "rev-parse", "unrelated")
    commits = worker._commits_on_range(str(repo), orphan, os.environ.copy())
    report = worker.enforce_attribution_for_shas(str(repo), commits, os.environ.copy())
    assert report["status"] == "nothing_delivered", report
    assert report["violations"] == []


def test_a_job_that_committed_nothing_attributes_nothing(worker):
    """The reviewed branch's commits are not the review's to answer for.

    Live 2026-11-07: three review children failed `ai_attribution_trailer` on
    commits their author had written — the finalizer says `nothing_to_commit` and
    still lists the range, which for a read-only review is the REVIEWED branch.
    """
    foreign = ["a" * 40, "b" * 40]
    assert worker.attribution_shas({"status": "nothing_to_commit", "commits": foreign}) == []
    # a job that did commit keeps its commits
    assert worker.attribution_shas({"status": "committed_pushed", "commits": foreign}) == foreign
    # and a real codex delivery keeps its commit even when the finalizer is idle
    codex = {"commit": {"commit": "c" * 40}}
    assert worker.attribution_shas({"status": "nothing_to_commit", "commits": []}, codex) == ["c" * 40]
    # ...but with an idle finalizer the foreign range must still be dropped: only
    # the codex commit is this job's own (nemotron review, cycle 229 high).
    assert worker.attribution_shas({"status": "nothing_to_commit", "commits": foreign}, codex) == [
        "c" * 40
    ]


def test_an_unanswerable_baseline_names_git(worker, tmp_path):
    """The check failure quotes git, not just its exit code.

    "exited 128" does not say whether the sha is unknown, the clone is gone, or
    the directory is not a repository -- and those want different responses
    (re-fetch, cool the host down, fail the job). The message must carry git's
    own words so the row is diagnosable from the failure text alone.
    """
    with pytest.raises(RuntimeError) as excinfo:
        worker._commits_on_range(str(tmp_path), "main", os.environ.copy())
    message = str(excinfo.value)
    assert "is-ancestor exited 128" in message, message
    # The diagnostic, not one git version's phrasing: an empty tmp_path says
    # "Not a valid object name", a non-repo probed with a full sha says "not a
    # git repository" -- either way git's own words must be in the message.
    assert message.split("exited 128: ", 1)[1].strip(), message
