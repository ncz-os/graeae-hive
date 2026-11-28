"""Concurrency and optional pytest plugin flags for verify suites."""
import importlib.util
import subprocess
import sys
import threading
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent

@pytest.fixture
def worker(monkeypatch):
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
        if name == "codex_delivery": module.fleet_git_env = lambda *a, **kw: {}
        if name == "push_policy": module.argonas_url_for_slug = lambda slug: slug
        originals["hive." + name] = sys.modules.get("hive." + name)
        sys.modules["hive." + name] = module
    spec = importlib.util.spec_from_file_location("hive_worker_parallel", ROOT / "deploy/hive_worker.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "_cpu_count", lambda: 4)
    monkeypatch.setattr(module, "build_busy", lambda: "")
    yield module
    for name, original in originals.items():
        if original is None: sys.modules.pop(name, None)
        else: sys.modules[name] = original


def test_suites_overlap_and_merge_failures(worker, tmp_path, monkeypatch):
    entered = []
    lock = threading.Lock()
    barrier = threading.Barrier(2)
    def runner(cmd, **kwargs):
        with lock:
            entered.append(cmd[-1])
        barrier.wait(timeout=2)
        return subprocess.CompletedProcess(cmd, 1, "1 failed in 0.1s", "")
    monkeypatch.setattr(worker, "_verify_pytest_options", lambda cmd: cmd)
    def failures(path):
        return ["test_a::bad"] if path.endswith("-a.xml") else ["test_b::bad"]
    monkeypatch.setattr(worker, "_junit_failures", failures)
    monkeypatch.setattr(worker, "_verify_count_from", lambda output, rc: {"passed": 0, "failed": 1})
    result = worker._verify_run_suites(str(tmp_path), [("a", ["python3", "-m", "pytest", "tests"]), ("b", ["python3", "-m", "pytest", "root"])], runner)
    assert result["parallelism"] == 2
    assert result["suite_timeout_seconds"] == worker._VERIFY_SUITE_TIMEOUT
    assert "pytest_timeout_seconds" in result and "pytest_workers" in result
    assert result["failed"] == 2
    assert result["failures"] == ["test_a::bad", "test_b::bad"]


def test_optional_flags_follow_importability(worker, monkeypatch):
    monkeypatch.setattr(worker.importlib.util, "find_spec", lambda name: object() if name in {"xdist", "pytest_timeout"} else None)
    with_x = worker._verify_pytest_options(["python3", "-m", "pytest", "tests"])
    assert with_x[with_x.index("-n") + 1] == "2"
    assert with_x[with_x.index("--dist") + 1] == "loadfile"
    assert "--timeout=300" in with_x and "--timeout-method=signal" in with_x
    monkeypatch.setattr(worker.importlib.util, "find_spec", lambda name: None)
    assert worker._verify_pytest_options(["pytest", "tests"]) == ["pytest", "tests"]


def test_timeout_marks_timed_out_node_failed(worker, tmp_path, monkeypatch):
    test_file = tmp_path / "test_timeout_case.py"
    test_file.write_text("import time\ndef test_hangs():\n    time.sleep(1)\ndef test_after():\n    assert True\n")
    monkeypatch.setenv("HIVE_WORKER_VERIFY_TEST_TIMEOUT", "0.1")
    real_find_spec = worker.importlib.util.find_spec
    monkeypatch.setattr(worker.importlib.util, "find_spec", lambda name: None if name == "xdist" else real_find_spec(name))
    result = worker._verify_run_suites(str(tmp_path), [("timeout", ["python3", "-m", "pytest", str(test_file)])])
    assert result.get("failed") == 1, result
    assert result["passed"] == 1, result
    assert result["pytest_timeout_method"] == "signal"
    assert result["failures"] == ["test_timeout_case::test_hangs"]


def test_crashed_concurrent_suite_cannot_pass(worker, tmp_path, monkeypatch):
    calls = 0
    def runner(cmd, **kwargs):
        nonlocal calls
        calls += 1
        if "crash" in cmd:
            raise RuntimeError("runner crashed")
        return subprocess.CompletedProcess(cmd, 0, "1 passed in 0.1s", "")
    monkeypatch.setattr(worker, "_verify_pytest_options", lambda cmd: cmd)
    monkeypatch.setattr(worker, "_verify_count_from", lambda output, rc: {"passed": 1, "failed": 0})
    result = worker._verify_run_suites(str(tmp_path), [("ok", ["pytest", "ok"]), ("bad", ["pytest", "crash"])], runner)
    assert calls == 2
    assert "unmeasured" in result


def test_build_gate_caps_suite_parallelism(worker, tmp_path, monkeypatch):
    active = 0
    max_active = 0
    lock = threading.Lock()
    def runner(cmd, **kwargs):
        nonlocal active, max_active
        with lock:
            active += 1
            max_active = max(max_active, active)
        threading.Event().wait(0.02)
        with lock:
            active -= 1
        return subprocess.CompletedProcess(cmd, 0, "1 passed in 0.1s", "")
    monkeypatch.setattr(worker, "build_busy", lambda: "active build")
    monkeypatch.setattr(worker, "_verify_pytest_options", lambda cmd: cmd)
    monkeypatch.setattr(worker, "_verify_count_from", lambda output, rc: {"passed": 1, "failed": 0})
    result = worker._verify_run_suites(str(tmp_path), [("a", ["pytest", "a"]), ("b", ["pytest", "b"])], runner)
    assert result["parallelism"] == 1
    assert max_active == 1


def test_no_suites_is_unmeasured(worker, tmp_path):
    assert worker._verify_run_suites(str(tmp_path), []) == {"unmeasured": "no verification suites ran"}


def test_execution_policy_invalidates_old_counts(worker, monkeypatch):
    original = worker._suites_fingerprint()
    monkeypatch.setenv("HIVE_WORKER_VERIFY_TEST_TIMEOUT", "301")
    assert worker._suites_fingerprint() != original


@pytest.mark.parametrize("with_other_suite", [False, True])
def test_empty_root_suite_is_skipped(worker, tmp_path, monkeypatch, with_other_suite):
    calls = []
    def runner(cmd, **kwargs):
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, "1 passed in 0.1s", "")
    monkeypatch.setattr(worker, "_verify_pytest_options", lambda cmd: cmd)
    suites = [("root", ["pytest", "@root_tests"])]
    if with_other_suite:
        suites.append(("tests", ["pytest", "tests"]))
    result = worker._verify_run_suites(str(tmp_path), suites, runner)
    assert "unmeasured" not in result
    assert result["passed"] == int(with_other_suite)
    assert result["failed"] == 0
    assert "root" not in result["suites"]
    assert len(calls) == int(with_other_suite)


@pytest.mark.parametrize("crash", [False, True])
def test_suite_tmpdirs_are_isolated_and_cleaned(worker, tmp_path, monkeypatch, crash):
    barrier = threading.Barrier(2)
    first_cleaned = threading.Event()
    paths = {}
    parent = tmp_path / "scratch"
    parent.mkdir()
    sentinel = parent / "keep"
    sentinel.write_text("keep")
    monkeypatch.setattr(worker, "_verify_tmpdir", lambda workdir: str(parent), raising=False)
    monkeypatch.setattr(worker, "_verify_pytest_options", lambda cmd: cmd)
    original_cleanup = getattr(worker, "_verify_rmtree", None)
    def cleanup(path):
        original_cleanup(path)
        if Path(path) == paths.get("first"):
            first_cleaned.set()
    monkeypatch.setattr(worker, "_verify_rmtree", cleanup, raising=False)
    def runner(cmd, **kwargs):
        name = cmd[1]
        path = Path(kwargs["env"]["TMPDIR"])
        paths[name] = path
        assert path.parent == parent
        assert path.is_dir()
        (path / "owned").write_text(name)
        barrier.wait(timeout=5)
        if name == "second":
            assert first_cleaned.wait(timeout=5)
            assert (path / "owned").read_text() == name
        elif crash:
            raise RuntimeError("runner crashed")
        return subprocess.CompletedProcess(cmd, 0, "1 passed in 0.1s", "")
    result = worker._verify_run_suites(str(tmp_path), [(n, ["pytest", n]) for n in ("first", "second")], runner)
    assert len(paths) == 2, result
    assert paths["first"] != paths["second"]
    assert all(not path.exists() for path in paths.values())
    assert sentinel.read_text() == "keep"
    assert ("unmeasured" in result) == crash
    if not crash:
        assert result["passed"] == 2


def test_timeout_without_summary_synthesizes_junit(worker, tmp_path, monkeypatch):
    monkeypatch.setattr(worker, "_verify_pytest_options", lambda cmd: cmd + ["--timeout-method=signal"])
    def runner(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 1, "test_case.py::test_hangs Timeout (>0.1s) from pytest-timeout.", "")
    result = worker._verify_run_suites(str(tmp_path), [("timeout", ["pytest", "test_case.py"])], runner)
    assert result["failed"] == 1
    assert result["failures"] == ["test_case.py::test_hangs"]


def test_killed_suite_retries_twice_then_reports_kind(worker, tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(worker, "_verify_pytest_options", lambda cmd: cmd)
    def runner(cmd, **kwargs):
        calls.append(kwargs["env"]["TMPDIR"])
        return subprocess.CompletedProcess(cmd, -1, "........ [ 26%]", "")
    result = worker._verify_run_suites(str(tmp_path), [("tests", ["pytest", "tests"])], runner)
    assert len(calls) == 3
    assert len(set(calls)) == 3
    assert result["failure_reason"] == "killed-no-summary"


def test_killed_suite_recovers_on_retry(worker, tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(worker, "_verify_pytest_options", lambda cmd: cmd)
    def runner(cmd, **kwargs):
        calls.append(1)
        output = "......" if len(calls) == 1 else "1 passed in 0.1s"
        return subprocess.CompletedProcess(cmd, -1 if len(calls) == 1 else 0, output, "")
    result = worker._verify_run_suites(str(tmp_path), [("tests", ["pytest", "tests"])], runner)
    assert len(calls) == 2
    assert result["passed"] == 1


def test_suite_timeout_is_not_retried(worker, tmp_path):
    calls = []
    def runner(cmd, **kwargs):
        calls.append(1)
        raise subprocess.TimeoutExpired(cmd, 1)
    result = worker._verify_run_suites(str(tmp_path), [("tests", ["pytest", "tests"])], runner)
    assert len(calls) == 1
    assert "timed out" in result["unmeasured"]


def test_a_crashed_suite_is_reported_not_retried(worker, tmp_path, monkeypatch):
    # SIGSEGV is deterministic: retrying only burns time. Only a stop from outside (HUP/INT/TERM/KILL) is retried.
    calls = []
    monkeypatch.setattr(worker, "_verify_pytest_options", lambda cmd: cmd)

    def runner(cmd, **kwargs):
        calls.append(1)
        return subprocess.CompletedProcess(cmd, -11, "........", "")

    result = worker._verify_run_suites(str(tmp_path), [("tests", ["pytest", "tests"])], runner)
    assert len(calls) == 1
    assert result.get("failure_reason") != "killed-no-summary"


def test_a_no_summary_exit_is_not_labelled_killed(worker, tmp_path, monkeypatch):
    # a collection error (exit 2) leaves no summary; it is unmeasurable, not "killed", and is not retried
    calls = []
    monkeypatch.setattr(worker, "_verify_pytest_options", lambda cmd: cmd)

    def runner(cmd, **kwargs):
        calls.append(1)
        return subprocess.CompletedProcess(cmd, 2, "ERROR collecting test_x.py", "")

    result = worker._verify_run_suites(str(tmp_path), [("tests", ["pytest", "tests"])], runner)
    assert len(calls) == 1
    assert result.get("failure_reason") != "killed-no-summary"


def test_a_stopping_worker_does_not_retry_a_killed_suite(worker, tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(worker, "_verify_pytest_options", lambda cmd: cmd)
    monkeypatch.setattr(worker, "_running", False)

    def runner(cmd, **kwargs):
        calls.append(1)
        return subprocess.CompletedProcess(cmd, -15, "........", "")

    worker._verify_run_suites(str(tmp_path), [("tests", ["pytest", "tests"])], runner)
    assert len(calls) == 1


def test_a_lost_claim_stops_the_retry(worker, tmp_path, monkeypatch):
    # a suite that was stopped from outside is retried, but never once the claim is lost
    calls = []
    monkeypatch.setattr(worker, "_verify_pytest_options", lambda cmd: cmd)

    def runner(cmd, **kwargs):
        calls.append(1)
        return subprocess.CompletedProcess(cmd, -15, "........", "")

    def lost():
        raise worker.ClaimLost()

    monkeypatch.setattr(worker, "_check_claim", lost)
    with pytest.raises(worker.ClaimLost):
        worker._verify_run_suites(str(tmp_path), [("tests", ["pytest", "tests"])], runner)
    assert len(calls) == 1
