"""A verify job must find the host's toolchain, or hand the job to a host that has it.

Live 2026-11-06: eight zoder verify children bounced ``queued`` because the
worker released them ``missing_toolchain`` while ``cargo`` existed on all nine
hosts — in ``~/.cargo/bin``, which the *service's* PATH lacks. Before that fix
the same gap showed as ``suite_unmeasurable`` ×6/hour on achilles, tydeus,
cerberus and minos: "ALL zoder cargo not found".

The deployed rollout worker fixed it two ways — the suite runs with
``~/.cargo/bin`` and ``~/.local/bin`` on PATH, and a suite whose toolchain this
host lacks hands the job back instead of burning a failed measurement. This
tree's reference copy (``deploy/hive_worker.py``, the file the characterisation
tests load) had neither.
"""

from __future__ import annotations

import importlib.util
import os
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
    spec = importlib.util.spec_from_file_location("hive_worker_toolchain", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


def test_the_user_toolchain_directories_are_on_path(worker, tmp_path, monkeypatch):
    home = tmp_path / "home"
    (home / ".cargo" / "bin").mkdir(parents=True)
    (home / ".local" / "bin").mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    env = worker._verify_env()
    parts = env["PATH"].split(os.pathsep)
    assert parts[0] == str(home / ".cargo" / "bin"), parts
    assert str(home / ".local" / "bin") in parts, parts
    assert parts[-2:] == ["/usr/bin", "/bin"], "the worker's own PATH is kept"
    assert env is not os.environ, "the worker's environment is copied, never mutated"


def test_a_directory_that_does_not_exist_is_not_added(worker, tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    env = worker._verify_env()
    assert env["PATH"].endswith("/usr/bin:/bin"), env["PATH"]
    assert str(home) not in env["PATH"]


def test_the_suite_runner_receives_that_environment(worker, monkeypatch, tmp_path):
    seen = {}

    class Done:
        returncode = 0
        stdout = "1 passed in 0.1s"
        stderr = ""

    def runner(cmd, **kwargs):
        seen.update(kwargs)
        return Done()

    measured = worker._verify_run_suites(
        str(tmp_path), [("tests", worker._PYTEST_ROOT + ["tests"])], runner=runner
    )
    assert "unmeasured" not in measured, measured
    assert "env" in seen, "the suite must run with the toolchain PATH"
    assert seen["env"]["PATH"] == worker._verify_env()["PATH"]


def test_a_missing_toolchain_hands_the_job_back(worker, monkeypatch):
    """Not a failed measurement: another host has the tool."""
    events = []
    monkeypatch.setitem(worker._VERIFY_SUITES, "t-repo", [("cargo", ["no-such-tool-xyz", "test"])])
    monkeypatch.setattr(worker, "shutil", types.SimpleNamespace(which=lambda name, path=None: None))
    monkeypatch.setattr(worker, "release_job", lambda job_id, reason, **kw: events.append(("release", job_id, reason)))
    monkeypatch.setattr(worker, "patch_job", lambda job_id, status, result: events.append(("patch", job_id, status)))
    worker._run_verify_job({"id": "01a1b200-0000-7000-8000-00000000beef", "kind": "verify:build:zeroclaw",
                            "repo": "t-repo", "head_branch": "feat", "base_branch": "main", "description": ""})
    assert events and events[0][0] == "release", events
    assert events[0][2] == "missing_toolchain:no-such-tool-xyz", events


def test_a_present_toolchain_does_not_release(worker, monkeypatch):
    events = []
    monkeypatch.setitem(worker._VERIFY_SUITES, "t-repo", [("cargo", ["cargo", "test"])])
    monkeypatch.setattr(worker, "shutil", types.SimpleNamespace(which=lambda name, path=None: "/usr/bin/cargo"))
    monkeypatch.setattr(worker, "release_job", lambda job_id, reason, **kw: events.append(("release", reason)))
    monkeypatch.setattr(worker, "patch_job", lambda job_id, status, result: events.append(("patch", status)))
    monkeypatch.setattr(worker, "resolve_repo_url", lambda job: "")
    worker._run_verify_job({"id": "01a1b200-0000-7000-8000-00000000beef", "kind": "verify:build:zeroclaw",
                            "repo": "t-repo", "head_branch": "feat", "base_branch": "main", "description": ""})
    assert events and events[0][0] == "release" and events[0][1] == "no_repo_mapping", events
