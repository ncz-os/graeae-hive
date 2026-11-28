"""A duplicate verification of the same (repo, head, base) is answered, not re-run.

Live, one window: **455 done verify children, 393 of them extra runs** -- the
same (repo, head) verified up to 17 times. Cycle 188 cached the BASE suite per
`(repo, base sha)`; the head measurement depends on the merge of base into head,
so the same three shas always produce the same counts: `(repo, head, base)` is a
complete key.

With both halves cached a repeat costs nothing: no clone, no suite. The result is
identical because it is the same tree -- and every uncertain shape is a miss
(different sha of any of the three, non-sha key, corrupt file, wrong payload
version, counts that are not two non-negative ints).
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

HEAD = "c" * 40
BASE = "d" * 40
OTHER = "e" * 40
COUNTS = {"passed": 9, "failed": 1, "suites": {"tests": {"passed": 9, "failed": 1}}}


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
    spec = importlib.util.spec_from_file_location("hive_worker_head_cache", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


def test_a_measured_triple_is_read_back(worker, tmp_path):
    worker._cache_triple("graeae-hive", HEAD, BASE, COUNTS, COUNTS, cache_dir=str(tmp_path))
    assert worker._cached_triple("graeae-hive", HEAD, BASE, cache_dir=str(tmp_path)) == {"base": COUNTS, "head": COUNTS}


def test_a_moved_base_is_a_miss(worker, tmp_path):
    """The measurement is the MERGE of base into head: a new base is a new tree."""
    worker._cache_triple("graeae-hive", HEAD, BASE, COUNTS, COUNTS, cache_dir=str(tmp_path))
    assert worker._cached_triple("graeae-hive", HEAD, OTHER, cache_dir=str(tmp_path)) is None


def test_a_different_head_is_a_miss(worker, tmp_path):
    worker._cache_triple("graeae-hive", HEAD, BASE, COUNTS, COUNTS, cache_dir=str(tmp_path))
    assert worker._cached_triple("graeae-hive", OTHER, BASE, cache_dir=str(tmp_path)) is None


def test_a_different_repo_is_a_miss(worker, tmp_path):
    worker._cache_triple("graeae-hive", HEAD, BASE, COUNTS, COUNTS, cache_dir=str(tmp_path))
    assert worker._cached_triple("mnemos", HEAD, BASE, cache_dir=str(tmp_path)) is None


def test_non_sha_keys_are_misses(worker, tmp_path):
    worker._cache_triple("graeae-hive", HEAD, BASE, COUNTS, COUNTS, cache_dir=str(tmp_path))
    for head, base in (("", BASE), (HEAD, ""), ("deadbeef", BASE), (HEAD, "../../x")):
        assert worker._cached_triple("graeae-hive", head, base, cache_dir=str(tmp_path)) is None


def test_a_corrupt_or_foreign_file_is_a_miss(worker, tmp_path):
    path = Path(worker._head_cache_path("graeae-hive", HEAD, BASE, cache_dir=str(tmp_path)))
    path.parent.mkdir(parents=True, exist_ok=True)
    for bad in ("{not json", json.dumps({"version": worker.BASE_CACHE_VERSION + 1, "base": COUNTS, "head": COUNTS}),
                json.dumps({"version": worker.BASE_CACHE_VERSION, "base": COUNTS, "head": "nope"}),
                json.dumps({"version": worker.BASE_CACHE_VERSION, "base": {"passed": 0, "failed": 0}, "head": COUNTS})):
        path.write_text(bad, encoding="utf-8")
        assert worker._cached_triple("graeae-hive", HEAD, BASE, cache_dir=str(tmp_path)) is None, bad


def test_the_key_names_all_three(worker, tmp_path):
    path = worker._head_cache_path("graeae-hive", HEAD, BASE, cache_dir=str(tmp_path))
    assert "graeae-hive" in path and HEAD in path and BASE in path


def test_a_cached_triple_answers_without_running_a_suite(worker, monkeypatch, tmp_path):
    """The clone still happens (the shas are resolved from it); the suites do not."""
    calls = []
    posted = []
    monkeypatch.setattr(worker, "BASE_CACHE_DIR", str(tmp_path))
    monkeypatch.setattr(worker, "_cached_triple", lambda repo, head, base, **kw: {"base": COUNTS, "head": COUNTS})
    monkeypatch.setattr(worker.subprocess, "run", lambda *a, **k: Done())
    monkeypatch.setattr(worker, "_cache_triple", lambda *a, **k: None)
    monkeypatch.setattr(worker, "resolve_repo_url", lambda job: "/tmp/repo.git")
    monkeypatch.setattr(worker, "private_remote_failure", lambda job, url: None)
    monkeypatch.setattr(worker, "patch_job", lambda job_id, status, result: posted.append((status, result)))
    monkeypatch.setattr(worker, "release_job", lambda *a, **k: calls.append(("release",) + a))
    monkeypatch.setattr(worker, "_verify_run_suites", lambda *a, **k: (_ for _ in ()).throw(AssertionError("suite ran")))
    monkeypatch.setitem(worker._VERIFY_SUITES, "t-repo", [("tests", worker._PYTEST_ROOT + ["tests"])])

    # the head/base shas come from the job's own description/hint path: give the
    # worker a ref-resolution shim so it reaches the cache lookup
    class Done:
        returncode = 0
        stdout = HEAD + "\n"
        stderr = ""

    monkeypatch.setattr(worker, "shutil", types.SimpleNamespace(which=lambda name, path=None: "/usr/bin/" + name))

    worker._run_verify_job(
        {
            "id": "01a1d000-0000-7000-8000-000000000001",
            "kind": "verify:build:zeroclaw",
            "repo": "t-repo",
            "head_branch": "feat",
            "base_branch": "main",
            "description": f"[verify] verification of {HEAD[:12]}",
        }
    )
    assert posted, "the job must be answered, not dropped"
    status, result = posted[0]
    assert status == "done", result
    assert result["tests_head"] == COUNTS and result["tests_base"] == COUNTS, result
    assert result["from_cache"] is True
    # the verify ledger (hive.cp.verify_ledger) records which suite definition answered
    assert result["suite_version"] == worker.SUITES_FINGERPRINT
