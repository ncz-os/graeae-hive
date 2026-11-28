"""Regression coverage for null and absent worker job fields."""

import importlib.util
import os
import subprocess
import sys
import types
from pathlib import Path

import pytest

WORKER_SRC = Path(__file__).resolve().parent.parent / "deploy" / "hive_worker.py"


@pytest.fixture
def worker(monkeypatch, tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    for var in list(os.environ):
        if var.startswith("HIVE_WORKER_") or var in ("KEEP_WORKSPACE", "WORKSPACE_ROOT"):
            monkeypatch.delenv(var, raising=False)
    budget = types.ModuleType("hive_budget")
    budget.FAILURE_REASON = "budget_exceeded"
    provenance = types.ModuleType("provenance")
    provenance.STATIC_AGENT_MODELS = {}
    provenance.KNOWN_COST_TIERS = set()
    monkeypatch.setitem(sys.modules, "hive_budget", budget)
    monkeypatch.setitem(sys.modules, "provenance", provenance)
    for name in ("codex_delivery", "llm_roles", "push_policy", "review_evidence"):
        module = types.ModuleType("hive." + name)
        if name == "codex_delivery":
            module.fleet_git_env = lambda url, env=None, **kw: dict(env or os.environ)
        if name == "push_policy":
            module.argonas_url_for_slug = lambda slug: slug
        monkeypatch.setitem(sys.modules, "hive." + name, module)
    spec = importlib.util.spec_from_file_location("null_fields_worker", WORKER_SRC)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    root = home / "hive-workspaces"
    root.mkdir()
    module.WORKSPACE_ROOT = str(root)
    module.WORKER_KIND = "codex"
    module._terminal_posted.clear()
    return module


@pytest.fixture
def remote(tmp_path):
    bare = tmp_path / "remote.git"
    seed = tmp_path / "seed"
    subprocess.run(["git", "init", "-q", "--bare", "-b", "main", str(bare)], check=True)
    subprocess.run(["git", "init", "-q", "-b", "main", str(seed)], check=True)
    for key, value in (("user.name", "T"), ("user.email", "t@example.invalid")):
        subprocess.run(["git", "-C", str(seed), "config", key, value], check=True)
    (seed / "README").write_text("base\n")
    subprocess.run(["git", "-C", str(seed), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(seed), "commit", "-q", "-m", "base"], check=True)
    subprocess.run(["git", "-C", str(seed), "remote", "add", "origin", str(bare)], check=True)
    subprocess.run(["git", "-C", str(seed), "push", "-q", "origin", "main"], check=True)
    return bare


@pytest.mark.parametrize(
    "fields",
    [
        {"description": None},
        {},
        {"description": "work", "head_branch": None, "base_branch": None},
    ],
    ids=("null-description", "absent-description", "null-branches"),
)
def test_job_start_appends_delivery_brief_with_null_or_absent_fields(
    worker, monkeypatch, remote, fields,
):
    job = {
        "id": "01a1aeaa-0000-7000-8000-000000000001",
        "kind": "build",
        "repo": "t-repo",
        "head_branch": "main",
        "base_branch": "main",
        "description": "work",
    }
    job.update(fields)
    if not fields:
        job.pop("description")
    monkeypatch.setattr(worker, "resolve_repo_url", lambda _job: str(remote))
    monkeypatch.setattr(worker, "private_remote_failure", lambda _job, _url: None)
    monkeypatch.setattr(worker, "workspace_space_error", lambda *a, **k: None)
    monkeypatch.setattr(worker, "_force_workspace_origin", lambda *a, **k: None)
    monkeypatch.setattr(worker, "patch_job", lambda *a, **k: True)
    monkeypatch.setattr(worker, "_job_clone_branches", lambda *a, **k: ["main"])

    class ReachedDescription(Exception):
        pass

    observed = {}

    def stop_after_description(*args, **kwargs):
        observed["description"] = sys._getframe(1).f_locals["description"]
        raise ReachedDescription

    monkeypatch.setattr(worker, "snapshot_protected_repos", stop_after_description)
    with pytest.raises(ReachedDescription):
        worker._run_job_inner(job)

    assert "Delivery policy: commit the task's legitimate changes" in observed["description"]
    assert observed["description"].startswith("work" if job.get("description") else "\n\n")
