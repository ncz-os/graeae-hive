"""A refresh job attributes only its own commits, never the target's (2026-11-07).

Live 2026-11-07: four ``[refresh]`` jobs (01a1b4cc-93fe/-9fa5/-a535/-8270) merged
``origin/deploy/integrate-20261017`` into their old branches and pushed. The
attribution range was ``<baseline>..HEAD`` with no exclusion, so it carried the
~1000 integrate commits the merge brought in. 32 of them carry old
``Co-Authored-By`` trailers (the bus's own initial commit among them) and are
already on the remote, so ``strip_ai_attribution`` reported them ``unfixable``
and every refresh failed ``ai_attribution_trailer: could not strip 4eee2c4279``.
In the preserved workspace, ``8f4cab23..HEAD`` held 1001 non-merge commits and
``8f4cab23..HEAD --not origin/deploy/integrate-20261017`` held none: the job's
only work was its merge commit.

Fixed here: the attribution range excludes ``origin/<base_branch>`` (as the
finalizer's already did), includes the job's own merge commits and checks them
against the configured identity, and the fallback rewrite never touches the
target's history. An idle (``nothing_to_commit``) finalizer on a BUILD job lists
the commits its agent made and pushed itself, so they are attributed; only a
read-only review's reviewed-branch commits are not.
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
    old_kind = os.environ.get("WORKER_KIND")
    os.environ["WORKER_KIND"] = "zeroclaw"
    try:
        spec = importlib.util.spec_from_file_location("hive_worker_attr_range", WORKER_PATH)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        if old_kind is None:
            os.environ.pop("WORKER_KIND", None)
        else:
            os.environ["WORKER_KIND"] = old_kind
    yield module
    for name, original in originals.items():
        if original is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = original


ME = {
    "GIT_AUTHOR_NAME": "Jason Perlow",
    "GIT_AUTHOR_EMAIL": "jperlow@gmail.com",
    "GIT_COMMITTER_NAME": "Jason Perlow",
    "GIT_COMMITTER_EMAIL": "jperlow@gmail.com",
}
OTHER = {
    **ME,
    "GIT_AUTHOR_NAME": "Someone Else",
    "GIT_AUTHOR_EMAIL": "other@example.com",
}
TRAILER = "\n\nCo-Authored-By: MiniMax-M3 <noreply@minimax.io>"


def _git(repo, *args, env=None):
    return subprocess.check_output(
        ["git", "-C", str(repo), *args],
        text=True,
        stderr=subprocess.STDOUT,
        env={**os.environ, **(env or ME)},
    ).strip()


def _commit(repo, name, message, env=None):
    (repo / name).write_text(name)
    _git(repo, "add", name, env=env)
    _git(repo, "commit", "-q", "-m", message, env=env)
    return _git(repo, "rev-parse", "HEAD")


@pytest.fixture
def refreshed(tmp_path):
    """feature cut from main@A; main gains B (model trailer) and C (other author),
    both pushed; the job then merges origin/main into feature and pushes it."""
    remote = tmp_path / "remote.git"
    work = tmp_path / "work"
    subprocess.check_call(["git", "init", "-q", "--bare", str(remote)])
    subprocess.check_call(["git", "init", "-q", "-b", "main", str(work)])
    _git(work, "remote", "add", "origin", str(remote))
    _git(work, "config", "user.name", "Jason Perlow")
    _git(work, "config", "user.email", "jperlow@gmail.com")
    _commit(work, "a", "a")
    _git(work, "checkout", "-q", "-b", "feature")
    _commit(work, "f", "feature: the reviewed change")
    _git(work, "checkout", "-q", "main")
    target_trailer = _commit(work, "b", "b" + TRAILER)
    target_foreign = _commit(work, "c", "c", env=OTHER)
    _git(work, "push", "-q", "origin", "main", "feature")
    _git(work, "checkout", "-q", "feature")
    _git(work, "branch", "-q", "-u", "origin/feature")
    baseline = _git(work, "rev-parse", "HEAD")
    env = {
        **os.environ,
        "HIVE_GIT_AUTHOR_NAME": "Jason Perlow",
        "HIVE_GIT_AUTHOR_EMAIL": "jperlow@gmail.com",
    }
    return {
        "work": work,
        "baseline": baseline,
        "env": env,
        "target": (target_trailer, target_foreign),
    }


def _merge(work, env=None):
    _git(
        work,
        "merge",
        "-q",
        "--no-ff",
        "-m",
        "merge: refresh feature onto main",
        "origin/main",
        env=env,
    )
    return _git(work, "rev-parse", "HEAD")


def _base(worker, r):
    return worker._base_ref(str(r["work"]), "main", r["env"])


def test_refresh_merge_attributes_only_the_jobs_merge_commit(worker, refreshed):
    r = refreshed
    merge = _merge(r["work"])
    _git(r["work"], "push", "-q", "origin", "feature")
    report = worker.enforce_attribution(str(r["work"]), r["baseline"], r["env"], exclude=_base(worker, r))
    assert report["status"] == "clean", report
    assert report["checked_commits"] == [merge]
    assert not report.get("unfixable")


def test_without_the_exclusion_the_targets_trailer_is_unfixable(worker, refreshed):
    # The live failure, reproduced: the plain range holds the target's pushed
    # trailer commit, which the job can neither strip nor own.
    r = refreshed
    _merge(r["work"])
    _git(r["work"], "push", "-q", "origin", "feature")
    report = worker.enforce_attribution(str(r["work"]), r["baseline"], r["env"])
    assert report["status"] == "violation"
    assert report["unfixable"] == [r["target"][0][:12]]


def test_the_jobs_own_pushed_trailer_is_still_a_violation(worker, refreshed):
    r = refreshed
    _merge(r["work"])
    own = _commit(r["work"], "fix", "fix: conflict follow-up" + TRAILER)
    _git(r["work"], "push", "-q", "origin", "feature")
    report = worker.enforce_attribution(str(r["work"]), r["baseline"], r["env"], exclude=_base(worker, r))
    assert report["status"] == "violation"
    assert report["unfixable"] == [own[:12]]


def test_the_jobs_own_unpushed_trailer_is_stripped_and_the_target_is_untouched(worker, refreshed):
    r = refreshed
    _merge(r["work"])
    _commit(r["work"], "fix", "fix: conflict follow-up" + TRAILER)
    report = worker.enforce_attribution(str(r["work"]), r["baseline"], r["env"], exclude=_base(worker, r))
    assert report["status"] == "stripped", report
    assert "Co-Authored-By" not in _git(r["work"], "log", "-1", "--format=%B", "HEAD")
    # The target's commits keep their shas: the rewrite never re-signed them.
    history = _git(r["work"], "rev-list", "HEAD").split()
    for sha in r["target"]:
        assert sha in history
    assert "Co-Authored-By" in _git(r["work"], "log", "-1", "--format=%B", r["target"][0])
    assert len(report["checked_commits"]) == 2


def test_a_merge_the_job_made_under_another_identity_is_a_violation(worker, refreshed):
    r = refreshed
    merge = _merge(r["work"], env={**OTHER, "GIT_COMMITTER_EMAIL": "other@example.com"})
    _git(r["work"], "push", "-q", "origin", "feature")
    report = worker.enforce_attribution(str(r["work"]), r["baseline"], r["env"], exclude=_base(worker, r))
    assert report["status"] == "violation"
    assert report["violations"] == [{"commit": merge[:12], "trailer": False, "author_mismatch": True}]


def test_idle_build_finalizer_attributes_the_commits_its_agent_pushed(worker):
    finalizer = {
        "status": "nothing_to_commit",
        "commits": ["a" * 40],
        "branch": "hv/feature",
        "kind": "build:zeroclaw",
    }
    assert worker.attribution_shas(finalizer) == ["a" * 40]


def test_idle_review_finalizer_on_the_reviewed_branch_attributes_nothing(worker):
    finalizer = {
        "status": "nothing_to_commit",
        "commits": ["a" * 40],
        "branch": "hv/feature",
        "kind": "review:build:zeroclaw",
    }
    assert worker.attribution_shas(finalizer) == []


def _delivery_errors(worker, r):
    """The run_job attribution chain, in order, on a real repository."""
    work, env = str(r["work"]), r["env"]
    job = {"id": "j1", "base_branch": "main", "kind": "build:zeroclaw"}
    finalizer = worker.finalize_uncommitted_work(work, job, env, baseline=r["baseline"])
    attribution = worker.enforce_attribution(work, r["baseline"], env, exclude=worker._base_ref(work, "main", env))
    if attribution.get("checked_commits"):
        finalizer["commits"] = attribution["checked_commits"]
    finalizer["kind"] = job["kind"]
    assert attribution["status"] == "clean", attribution
    attribution = worker.enforce_attribution_for_shas(work, worker.attribution_shas(finalizer), env)
    assert attribution["status"] == "clean", attribution
    evidence = worker.completion_evidence(work, r["baseline"], env)
    return worker.delivery_integrity_errors(attribution, finalizer, evidence)


def test_a_pushed_refresh_merge_passes_the_delivery_gate(worker, refreshed):
    _merge(refreshed["work"])
    _git(refreshed["work"], "push", "-q", "origin", "feature")
    assert _delivery_errors(worker, refreshed) == []


def test_a_build_whose_agent_committed_and_pushed_passes_the_delivery_gate(worker, refreshed):
    _commit(refreshed["work"], "g", "feature: own work")
    _git(refreshed["work"], "push", "-q", "origin", "feature")
    assert _delivery_errors(worker, refreshed) == []


def test_run_job_hands_the_base_branch_to_the_attribution_range(worker):
    src = WORKER_PATH.read_text(encoding="utf-8")
    assert (
        "enforce_attribution(\n            workdir,\n            baseline,\n            clone_env,\n"
        '            exclude=_base_ref(workdir, str(job.get("base_branch") or ""), clone_env),'
    ) in src


def test_strip_ai_attribution_call_binds_every_parameter_to_its_own_name(worker):
    """The ``enforce_attribution`` -> ``strip_ai_attribution`` call binds positionally, in the declared order.

    A review read the call as passing ``env`` into a ``baseline`` slot and ``commits`` into a ``name`` slot.
    Neither is true: ``strip_ai_attribution`` declares ``(workdir, env, revisions, baseline, name, email,
    exclude)``, and the call passes ``(workdir, env, commits, baseline, name, email, exclude=exclude)``, which
    lands each argument on its own parameter -- ``revisions`` is spelled ``commits`` locally, which is what made
    the diff look mismatched. This test binds the real call against the real signature via ``inspect`` so the
    question is settled by the code rather than re-derived from a diff.
    """
    import ast
    import inspect

    sig = inspect.signature(worker.strip_ai_attribution)
    declared = list(sig.parameters)
    assert declared[:7] == ["workdir", "env", "revisions", "baseline", "name", "email", "exclude"], declared
    assert sig.parameters["env"].annotation is dict or "dict" in str(sig.parameters["env"].annotation)
    assert "str" in str(sig.parameters["baseline"].annotation)

    tree = ast.parse(WORKER_PATH.read_text(encoding="utf-8"))
    call = next(
        n
        for n in ast.walk(tree)
        if isinstance(n, ast.Call) and getattr(n.func, "id", "") == "strip_ai_attribution"
    )
    positional = [ast.unparse(arg) for arg in call.args]
    keywords = {kw.arg: ast.unparse(kw.value) for kw in call.keywords}
    # every positional argument occupies the slot whose parameter it is, by name or by local spelling
    assert positional == ["workdir", "env", "commits", "baseline", "name", "email"], positional
    assert keywords == {"exclude": "exclude"}, keywords
    # ...and bound against the real signature, each value lands on the parameter it belongs to
    bound = sig.bind(*[object() for _ in positional + ["exclude"]])
    assert list(bound.arguments) == ["workdir", "env", "revisions", "baseline", "name", "email", "exclude"]

    # the value passed for ``revisions`` is the list ``_commits_on_range`` returns, never ``env``
    enforce_src = inspect.getsource(worker.enforce_attribution)
    assert "commits = _commits_on_range(workdir, baseline, env, exclude, merges=True)" in enforce_src
