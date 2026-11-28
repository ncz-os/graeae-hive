"""The base suite is measured once per (repo, base sha), not once per verification.

Live 2026-11-07: one window holds **453 done verify children, 380 of them
duplicates** -- the same (repo, head) verified up to 17 times, many against an
unchanged base (two runs of `graeae-hive` at base failures=1 sit 5.6 hours
apart). Every one of those re-ran the BASE suite as well as the head, and the
base is the same tree for the same base sha.

The reference verifier already caches this (`base_failures_path`, per
`(repo, base sha)`); the worker had no cache, so the whole base run is repeated
every time. This adds the same idea to the worker, keyed strictly on the
measured base sha: a different base is a miss, a corrupt or version-mismatched
file is a miss, and the cache never decides a verdict -- it only skips a
measurement that is known to have happened on this host.
"""

from __future__ import annotations

import importlib.util
import json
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
    spec = importlib.util.spec_from_file_location("hive_worker_base_cache", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


COUNTS = {"passed": 7, "failed": 2, "suites": {"tests": {"passed": 7, "failed": 2}}}
SHA = "a" * 40
OTHER = "b" * 40


def test_a_measured_base_is_read_back(worker, tmp_path):
    worker._cache_base_counts("graeae-hive", SHA, COUNTS, cache_dir=str(tmp_path))
    assert worker._cached_base_counts("graeae-hive", SHA, cache_dir=str(tmp_path)) == COUNTS


def test_a_different_base_is_a_miss(worker, tmp_path):
    worker._cache_base_counts("graeae-hive", SHA, COUNTS, cache_dir=str(tmp_path))
    assert worker._cached_base_counts("graeae-hive", OTHER, cache_dir=str(tmp_path)) is None


def test_a_different_repo_is_a_miss(worker, tmp_path):
    worker._cache_base_counts("graeae-hive", SHA, COUNTS, cache_dir=str(tmp_path))
    assert worker._cached_base_counts("mnemos", SHA, cache_dir=str(tmp_path)) is None


def test_a_short_or_non_sha_key_is_a_miss(worker, tmp_path):
    for bad in ("", "deadbeef", "-rf", "../../etc/passwd"):
        assert worker._cached_base_counts("graeae-hive", bad, cache_dir=str(tmp_path)) is None


def test_a_corrupt_file_is_a_miss_not_a_crash(worker, tmp_path):
    path = Path(worker._base_cache_path("graeae-hive", SHA, cache_dir=str(tmp_path)))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("{not json", encoding="utf-8")
    assert worker._cached_base_counts("graeae-hive", SHA, cache_dir=str(tmp_path)) is None


def test_a_version_mismatch_is_a_miss(worker, tmp_path):
    path = Path(worker._base_cache_path("graeae-hive", SHA, cache_dir=str(tmp_path)))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"version": worker.BASE_CACHE_VERSION + 1, "counts": COUNTS}), encoding="utf-8")
    assert worker._cached_base_counts("graeae-hive", SHA, cache_dir=str(tmp_path)) is None


def test_counts_that_are_not_counts_are_a_miss(worker, tmp_path):
    path = Path(worker._base_cache_path("graeae-hive", SHA, cache_dir=str(tmp_path)))
    path.parent.mkdir(parents=True, exist_ok=True)
    for bad in ("{}", '{"version": 1, "counts": {"passed": "x"}}', '{"version": 1, "counts": []}'):
        path.write_text(bad, encoding="utf-8")
        assert worker._cached_base_counts("graeae-hive", SHA, cache_dir=str(tmp_path)) is None, bad


def test_the_cache_key_names_the_repo_and_the_sha(worker, tmp_path):
    path = worker._base_cache_path("graeae-hive", SHA, cache_dir=str(tmp_path))
    assert "graeae-hive" in path and SHA in path


def test_a_cached_base_skips_the_base_run_but_still_measures_the_head(worker, monkeypatch):
    """The wiring: a hit on the base means one suite run, not two."""
    calls = []

    class Done:
        returncode = 0
        stdout = ""
        stderr = ""

    state = {"sha": "a" * 40}

    def ws_git(workdir, *args, **kwargs):
        out = Done()
        if args[:2] == ("rev-parse", "--verify") or args[:1] == ("rev-parse",):
            out.stdout = state["sha"] + "\n"
        return out

    monkeypatch.setattr(worker, "_ws_git", ws_git)
    monkeypatch.setattr(worker.subprocess, "run", lambda *a, **k: Done())
    monkeypatch.setattr(worker, "resolve_repo_url", lambda job: "/tmp/repo.git")
    monkeypatch.setattr(worker, "private_remote_failure", lambda job, url: None)
    monkeypatch.setattr(worker.shutil, "which", lambda name, path=None: "/usr/bin/" + name)
    monkeypatch.setattr(worker, "release_job", lambda *a, **k: calls.append(("release",) + a))
    posted = []
    monkeypatch.setattr(worker, "patch_job", lambda job_id, status, result: posted.append((status, result)))
    monkeypatch.setitem(worker._VERIFY_SUITES, "t-repo", [("tests", worker._PYTEST_ROOT + ["tests"])])
    monkeypatch.setattr(worker, "_cached_base_counts", lambda repo, sha, **kw: {"passed": 5, "failed": 0})
    monkeypatch.setattr(worker, "_cached_triple", lambda *a, **k: None)

    def suites(workdir, runs, runner=None):
        calls.append(("suite", workdir))
        return {"passed": 6, "failed": 0, "suites": {"tests": {"passed": 6, "failed": 0}}}

    monkeypatch.setattr(worker, "_verify_run_suites", suites)

    worker._run_verify_job(
        {
            "id": "01a1b300-0000-7000-8000-00000000cafe",
            "kind": "verify:build:zeroclaw",
            "repo": "t-repo",
            "head_branch": "feat",
            "base_branch": "main",
            "description": "",
        }
    )
    suite_calls = [c for c in calls if c[0] == "suite"]
    assert len(suite_calls) == 1, calls
    assert posted and posted[0][0] == "done", posted
    assert posted[0][1]["tests_base"] == {"passed": 5, "failed": 0}, "the cached base is the base reported"
    assert posted[0][1]["tests_head"]["passed"] == 6


def test_the_suite_definition_is_part_of_the_cache_key(worker, tmp_path):
    """Counts are facts about the suites that ran, not about the sha alone.

    A worker that gains a suite (graeae-hive grew `root`, 2026-11-06) measures a
    different tree for the same (repo, sha). The gate compares COUNTS, so an old
    entry must not be readable under the new definition: the fingerprint is in
    the file name, which makes a definition change a miss by construction.
    """
    one = worker._suites_fingerprint({"x": [("tests", ["python3", "-m", "pytest", "tests"])]})
    two = worker._suites_fingerprint(
        {
            "x": [
                ("tests", ["python3", "-m", "pytest", "tests"]),
                ("root", ["python3", "-m", "pytest", "test_a.py"]),
            ]
        }
    )
    assert one != two, "a new suite must change the key"
    assert len(one) == 12 and all(c in "0123456789abcdef" for c in one)
    # and the module-level key is the one the paths carry
    assert worker.SUITES_FINGERPRINT in worker._base_cache_path("x", "a" * 40)
    assert worker.SUITES_FINGERPRINT in worker._head_cache_path("x", "b" * 40, "a" * 40)
