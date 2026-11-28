"""The worker's read-only verification mode (``verify:*`` kinds), 2026-11-06.

Live evidence: 15 ``verify:build:zeroclaw`` jobs the control-plane verifier submitted failed with
"no commits on top of base ... exit code 60" because the worker had no path for them and ran the
zoder authoring loop. The mode measures the repo suite on base and head, reports counts in the job
result (the keys ``verification_facts`` in hive/cp/runner.py reads), and never commits or pushes.

Hermetic: HOME in a temp dir, a local bare repository as the remote, suites replaced by ``python -c``.
"""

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
    spec = importlib.util.spec_from_file_location("verify_worker", WORKER_SRC)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    root = tmp_path / "home" / "hive-workspaces"
    root.mkdir()
    module.WORKSPACE_ROOT = str(root)
    module._terminal_posted.clear()
    return module


def _git(cwd, *args):
    return subprocess.run(["git", "-C", str(cwd), *args], capture_output=True, text=True, check=True).stdout.strip()


@pytest.fixture
def remote(tmp_path):
    bare = tmp_path / "remote.git"
    subprocess.run(["git", "init", "-q", "--bare", "-b", "main", str(bare)], check=True)
    seed = tmp_path / "seed"
    subprocess.run(["git", "init", "-q", "-b", "main", str(seed)], check=True)
    for k, v in (("user.name", "T"), ("user.email", "t@example.invalid")):
        _git(seed, "config", k, v)
    (seed / "README").write_text("base\n")
    _git(seed, "add", "-A")
    _git(seed, "commit", "-q", "-m", "base")
    _git(seed, "remote", "add", "origin", str(bare))
    _git(seed, "push", "-q", "origin", "main")
    _git(seed, "checkout", "-q", "-b", "feat")
    (seed / "README").write_text("head\n")
    _git(seed, "commit", "-qam", "head")
    _git(seed, "push", "-q", "origin", "feat")
    return {"bare": bare, "head": _git(seed, "rev-parse", "HEAD")}


def _wire(worker, monkeypatch, remote, posted, suites=None):
    monkeypatch.setattr(worker, "resolve_repo_url", lambda job: str(remote["bare"]))
    monkeypatch.setattr(worker, "private_remote_failure", lambda job, url: None)
    monkeypatch.setattr(worker, "patch_job", lambda job_id, status, result: posted.append((job_id, status, result)) or True)
    monkeypatch.setattr(worker, "release_job", lambda *a, **k: posted.append(("release", a, k)))
    worker._VERIFY_SUITES["t-repo"] = suites or [("s", ["python3", "-c", "print('3 passed, 1 failed in 0.1s')"])]


def _job(remote, **over):
    job = {
        "id": "01a1aeaa-0000-7000-8000-000000000001", "kind": "verify:build:zeroclaw", "repo": "t-repo",
        "head_branch": "feat", "base_branch": "main",
        "description": f"[verify] read-only verification of {remote['head'][:12]}. Run the suite.",
    }
    job.update(over)
    return job


def test_a_verify_job_measures_base_and_head_and_reports_the_keys_the_backfill_reads(worker, monkeypatch, remote):
    posted = []
    _wire(worker, monkeypatch, remote, posted)
    worker._run_job_inner(_job(remote))
    (job_id, status, result), = posted
    assert status == "done" and result["head_sha"] == remote["head"]
    assert result["tests_head"]["passed"] == 3 and result["tests_head"]["failed"] == 1
    assert result["tests_base"]["passed"] == 3
    assert result["verified_at"] > 0 and result["verify"] is True


@pytest.mark.parametrize("symlink_root", [False, True])
def test_a_verify_job_never_pushes_or_leaves_a_workspace(
    worker, monkeypatch, remote, tmp_path, symlink_root,
):
    if symlink_root:
        link = tmp_path / "linked-workspaces"
        link.symlink_to(worker.WORKSPACE_ROOT, target_is_directory=True)
        monkeypatch.setattr(worker, "WORKSPACE_ROOT", str(link))
    posted = []
    _wire(worker, monkeypatch, remote, posted)
    before = _git(remote["bare"], "for-each-ref")
    worker._run_job_inner(_job(remote))
    assert posted[0][1] == "done"
    assert _git(remote["bare"], "for-each-ref") == before
    assert not os.listdir(worker.WORKSPACE_ROOT)


def test_a_verify_job_does_not_reach_the_authoring_preflight(worker, monkeypatch, remote):
    posted = []
    _wire(worker, monkeypatch, remote, posted)
    monkeypatch.setattr(worker, "WORKER_KIND", "zeroclaw")

    def boom(*a, **k):
        raise AssertionError("the zoder daemon preflight / authoring path must not run for verify:*")

    monkeypatch.setattr(worker.socket, "socket", boom)
    worker._run_job_inner(_job(remote))
    assert posted[0][1] == "done"


def test_an_unknown_repo_is_refused_never_passed(worker, monkeypatch, remote):
    posted = []
    _wire(worker, monkeypatch, remote, posted)
    worker._run_job_inner(_job(remote, repo="no-such-repo"))
    assert posted[0][1] == "failed" and posted[0][2]["failure_reason"] == "no_verify_suite"


def test_a_head_that_moved_is_measured_at_the_tip_and_both_shas_are_reported(worker, monkeypatch, remote):
    """The requested sha can lag the branch; the merge needs the TIP verified.

    Live 2026-11-07: seven verify children failed ``head_mismatch`` in one hour
    because the control plane's head fact is refreshed on a budget. The worker
    measures the tip it resolved and reports BOTH shas, so the backfill records
    the verified tip and names the requested one -- the mismatch stays a
    recorded fact, never a silent verification of some other commit.
    """
    posted = []
    _wire(worker, monkeypatch, remote, posted)
    worker._run_job_inner(_job(remote, description="[verify] read-only verification of deadbeefdead."))
    (job_id, status, result), = posted
    assert status == "done", result
    assert result["head_sha"] == remote["head"], "the tip that was measured is the head reported"
    assert result["head_moved"] is True
    assert result["requested_head"] == "deadbeefdead"
    assert result["tests_head"]["passed"] == 3 and result["tests_head"]["failed"] == 1
    assert result["verdict"] == {"verdict": "measured", "partial": False}
    assert "base" in result["deliverable"] and "head" in result["deliverable"]


def test_a_matching_hint_reports_the_head_did_not_move(worker, monkeypatch, remote):
    posted = []
    _wire(worker, monkeypatch, remote, posted)
    worker._run_job_inner(_job(remote))
    (job_id, status, result), = posted
    assert status == "done"
    assert result["head_moved"] is False
    assert result["requested_head"] == remote["head"][:12]


def test_a_suite_with_no_summary_is_unmeasurable_not_a_pass(worker, monkeypatch, remote):
    posted = []
    _wire(worker, monkeypatch, remote, posted, suites=[("s", ["python3", "-c", "import sys; sys.exit(2)"])])
    worker._run_job_inner(_job(remote))
    assert posted[0][1] == "failed" and posted[0][2]["failure_reason"] == "suite_unmeasurable"


def test_count_parsing_covers_pytest_cargo_and_errors(worker):
    assert worker._verify_count_from("1 failed, 4 passed in 2s", 1) == {"passed": 4, "failed": 1}
    assert worker._verify_count_from("2 errors in 0.5s", 2) == {"passed": 0, "failed": 2}
    assert worker._verify_count_from("test result: ok. 7 passed; 0 failed; 0 ignored", 0) == {"passed": 7, "failed": 0}
    assert worker._verify_count_from("Traceback ... ImportError", 2) is None
    assert worker._verify_count_from("", 0) is None
