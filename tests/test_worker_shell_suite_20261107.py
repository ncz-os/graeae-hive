"""The reference verifier's shell suite, ported to the worker (the last gap).

``hive/workers/hive_verifier.SUITES`` names **six** repos and its own comment
states the invariant: *"The two tables must name the same suite."* The worker's
``_VERIFY_SUITES`` names five of them -- ``cix-installer`` is a **shell** repo
(``build/test-*.sh``, one pass/fail per script), and the worker had no shell
runner, so a verify job for that repo could only answer ``no_verify_suite``.

That is the last known-unrunnable suite (cycle 176 named it explicitly), and it
is the same class as the two ``no_verify_suite`` defects already fixed on this
line: the control plane consults ``hive/core/verification.json`` and
``hive_verifier.SUITES``, so it can and will submit for a repo the worker cannot
run.

``@shell_scripts`` is the argv placeholder the worker expands into one bash run
per ``build/test-*.sh``, exactly as the reference runner does, and the counts are
scripts passed / scripts failed.
"""

from __future__ import annotations

import importlib.util
import stat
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
        originals["hive." + name] = sys.modules.get("hive." + name)
        sys.modules["hive." + name] = module
    spec = importlib.util.spec_from_file_location("hive_worker_shell", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


def _script(path: Path, body: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("#!/usr/bin/env bash\n" + body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


def test_the_worker_table_now_covers_every_reference_suite(worker):
    from hive.workers import hive_verifier

    missing = sorted(set(hive_verifier.SUITES) - set(worker._VERIFY_SUITES))
    assert missing == [], f"the worker cannot verify {missing}"


def test_cix_installer_runs_its_shell_scripts(worker):
    runs = worker._VERIFY_SUITES["cix-installer"]
    assert len(runs) == 1
    label, argv = runs[0]
    assert label == "shell"
    assert argv == ["bash", "@shell_scripts"], argv


def test_shell_scripts_are_counted_one_pass_or_fail_each(worker, tmp_path):
    _script(tmp_path / "build" / "test-one.sh", "exit 0\n")
    _script(tmp_path / "build" / "test-two.sh", "exit 1\n")
    _script(tmp_path / "build" / "test-three.sh", "exit 0\n")
    measured = worker._verify_run_suites(str(tmp_path), worker._VERIFY_SUITES["cix-installer"])
    assert "unmeasured" not in measured, measured
    assert measured["passed"] == 2 and measured["failed"] == 1, measured
    assert measured["suites"]["shell"]["failed"] == 1


def test_a_repo_with_no_shell_scripts_is_unmeasured_not_passed(worker, tmp_path):
    (tmp_path / "build").mkdir()
    measured = worker._verify_run_suites(str(tmp_path), worker._VERIFY_SUITES["cix-installer"])
    assert "unmeasured" in measured and "no build/test-*.sh" in measured["unmeasured"], measured


def test_the_shell_scripts_are_run_from_the_worktree_root(worker, tmp_path):
    """A script that only passes when the merge tree is the CWD, like the reference."""
    _script(tmp_path / "build" / "test-cwd.sh", 'test -f marker.txt\n')
    (tmp_path / "marker.txt").write_text("x", encoding="utf-8")
    measured = worker._verify_run_suites(str(tmp_path), worker._VERIFY_SUITES["cix-installer"])
    assert measured.get("failed") == 0 and measured.get("passed") == 1, measured


def test_a_host_without_bash_is_unmeasured_not_a_crash(worker, tmp_path):
    """The verify job ends with a reason, never an unhandled exception."""
    _script(tmp_path / "build" / "test-one.sh", "exit 0\n")

    def no_bash(*args, **kwargs):
        raise FileNotFoundError(2, "No such file or directory", "bash")

    measured = worker._verify_run_suites(
        str(tmp_path), worker._VERIFY_SUITES["cix-installer"], runner=no_bash
    )
    assert "unmeasured" in measured and "could not start" in measured["unmeasured"], measured


def test_a_hanging_script_is_unmeasured_not_a_crash(worker, tmp_path):
    import subprocess as _sp

    _script(tmp_path / "build" / "test-slow.sh", "sleep 60\n")

    def times_out(*args, **kwargs):
        raise _sp.TimeoutExpired(cmd="bash", timeout=1)

    measured = worker._verify_run_suites(
        str(tmp_path), worker._VERIFY_SUITES["cix-installer"], runner=times_out
    )
    assert "unmeasured" in measured and "timed out" in measured["unmeasured"], measured
