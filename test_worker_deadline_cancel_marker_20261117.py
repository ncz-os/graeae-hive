"""Behavior regressions for worker deadlines, lost claims and PID reuse."""

import signal
import subprocess
import threading
from unittest import mock

import pytest

from test_worker_claim_loop_20261029 import hive_worker as worker


def test_review_deadline_scales_with_diff_and_route():
    with (
        mock.patch.object(worker, "JOB_TIMEOUT", 100),
        mock.patch.object(worker, "_base_ref", return_value="origin/main"),
        mock.patch.dict(worker.os.environ, {}, clear=True),
    ):
        with mock.patch.object(worker.subprocess, "check_output", return_value="10\t20\tx\n"):
            small = worker._driver_deadlines({"kind": "review:code"}, "/work", {}, "standard")
        with mock.patch.object(worker.subprocess, "check_output", return_value="5000\t5000\tx\n"):
            large = worker._driver_deadlines({"kind": "review:code"}, "/work", {}, "standard")
            reasoning = worker._driver_deadlines({"kind": "review:code"}, "/work", {}, "gemini-4-argon")
        assert small == (2100, 2400, 2460)
        assert large == (4800, 5100, 5160)
        assert reasoning == (9600, 9900, 9960)


def test_author_outer_deadline_honors_loop_allowance():
    with mock.patch.object(worker, "JOB_TIMEOUT", 1500), mock.patch.dict(worker.os.environ, {}, clear=True):
        assert worker._driver_deadlines({"kind": "fix"}, "/work", {}, "") == (1500, 1800, 1860)


def test_small_review_override_never_truncates_inner_loop():
    with (
        mock.patch.object(worker, "JOB_TIMEOUT", 7200),
        mock.patch.object(worker, "_base_ref", return_value=None),
        mock.patch.dict(
            worker.os.environ, {"HIVE_WORKER_REVIEW_DEADLINE_MAX": "1", "HIVE_WORKER_REVIEW_DEADLINE_GRACE": "9"}
        ),
    ):
        assert worker._driver_deadlines({"kind": "review:code"}, "/work", {}, "") == (7200, 7500, 7509)


def test_reused_pid_does_not_hold_hard_marker(tmp_path):
    marker = tmp_path / "build.hard"
    marker.write_text("123\nstart_time=999\nhard\n")
    real_open = open

    def fake_open(path, *args, **kwargs):
        if str(path) == "/proc/123/stat":
            data = "123 (build (image)) S " + "0 " * 18 + "1000 0"
            return mock.mock_open(read_data=data.encode() if args and "b" in args[0] else data)()
        return real_open(path, *args, **kwargs)

    with (
        mock.patch.object(worker, "BUSY_DIR", str(tmp_path)),
        mock.patch.object(worker, "_build_process_scan", return_value=""),
        mock.patch.object(worker.os, "kill"),
        mock.patch("builtins.open", side_effect=fake_open),
    ):
        assert worker.build_gate_state() == {"reason": "", "hard": False}


def test_marker_producer_records_start_time(tmp_path):
    marker = tmp_path / "build"
    with mock.patch.object(worker, "_proc_start_time", return_value="123456"):
        worker.write_busy_marker(marker, 42, hard=True)
    assert marker.read_text() == "42\nstart_time=123456\nhard\n"


def test_drain_age_warns_without_expiring(tmp_path):
    drain = tmp_path / "drain"
    drain.touch()
    with (
        mock.patch.object(worker, "DRAIN_FILE", str(drain)),
        mock.patch.object(worker.os.path, "getmtime", return_value=10),
    ):
        assert worker.drain_heartbeat_fields(86411) == {"drain_age_seconds": 86401, "drain_age_warning": True}
        assert worker.draining()


@pytest.mark.parametrize("phase", ["preparation", "driver", "finalizer"])
def test_lease_loss_stops_process_and_never_posts_result(phase, tmp_path):
    job_id = "01234567-89ab-cdef-0123-456789abcdef"
    (tmp_path / job_id).mkdir()
    proc = mock.Mock(pid=123, returncode=None, args=["driver"])
    calls = []

    def http(method, path, body=None, **kw):
        calls.append((method, path, body))
        if path == "/v1/agents/heartbeat":
            worker._running = False
            return 200, {}
        if method == "GET":
            # 2026-11-24: a rejected renewal is final only when the bus CONFIRMS the loss; here another
            # agent holds the job. An unconfirmed rejection is tolerated (test_worker_claim_renewal_grace_20261124).
            return 200, {"status": "claimed", "claimed_by": "urn:another-agent"}
        return 403, {}

    def communicate(**kwargs):
        if not worker._claim_renewal_blocked_id:
            worker.heartbeat_loop()
            raise subprocess.TimeoutExpired("driver", 1)
        return "", ""

    proc.communicate.side_effect = communicate

    def inner(job):
        if phase == "driver":
            worker._communicate_job(proc, 9999)
        else:
            worker._job_subprocess_run(["git", phase], timeout=9999)
        worker.patch_job(job_id, "done", {})

    with (
        mock.patch.multiple(
            worker, WORKSPACE_ROOT=str(tmp_path), _running=True, _urn="urn:worker", HEARTBEAT_INTERVAL=0
        ),
        mock.patch.object(worker, "_run_job_inner", side_effect=inner),
        mock.patch.object(worker, "_http", side_effect=http),
        mock.patch.object(worker, "heartbeat_metadata", return_value={}),
        mock.patch.object(worker.subprocess, "Popen", return_value=proc),
        mock.patch.object(worker.os, "killpg") as kill,
        mock.patch.object(worker.time, "sleep"),
        mock.patch.object(worker, "reap_workspace_processes") as reap,
    ):
        worker.run_job({"id": job_id})
        assert kill.call_args_list == [mock.call(123, signal.SIGTERM), mock.call(123, signal.SIGKILL)]
        reap.assert_called_once_with(str(tmp_path / job_id))
    assert not any(body and "result" in body for _, _, body in calls)


def test_lost_claim_blocks_result_patch():
    with mock.patch.object(worker, "_claim_renewal_blocked_id", "lost"), mock.patch.object(worker, "_http") as http:
        assert worker.patch_job("lost", "done", {}) is False
        http.assert_not_called()


def test_late_rejection_does_not_cancel_next_execution():
    old = ("old", threading.Event())
    new = ("new", threading.Event())

    def http(method, path, body=None, **kw):
        if path == "/v1/agents/heartbeat":
            return 200, {}
        worker._execution = new
        worker._current_job_id = "new"
        worker._running = False
        return 403, {}

    with (
        mock.patch.multiple(
            worker,
            _execution=old,
            _current_job_id="old",
            _claim_renewal_blocked_id=None,
            _running=True,
            _urn="urn:w",
            HEARTBEAT_INTERVAL=0,
        ),
        mock.patch.object(worker, "_http", side_effect=http),
        mock.patch.object(worker, "heartbeat_metadata", return_value={}),
    ):
        worker.heartbeat_loop()
        assert not new[1].is_set()
        assert worker._claim_renewal_blocked_id is None


def test_driver_launch_uses_computed_loop_and_outer_deadlines():
    """Execute the actual launch block, including argv and outer timeout wiring."""
    import ast
    import inspect

    body = ast.parse(inspect.getsource(worker._run_job_inner)).body[0].body
    launch = next(
        i
        for i, node in enumerate(body)
        if isinstance(node, ast.Try)
        and any(
            isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "Popen"
            for n in ast.walk(node)
        )
    )
    start = next(
        i
        for i, node in enumerate(body)
        if isinstance(node, ast.Assign)
        and any(isinstance(n, ast.Name) and n.id in {"agent_timeout", "t0"} for n in ast.walk(node.targets[0]))
    )
    cmd = ["zoder", "--agent-timeout", "1500", "--loop-timeout", "1800"]
    proc = mock.Mock(returncode=0)
    scope = dict(
        worker.__dict__,
        job={"id": "job", "kind": "review:code"},
        job_id="job",
        cmd=cmd,
        workdir="/work",
        clone_env={},
        launched_agent="coder",
        codex_model="",
        _current_provenance={"model": "standard"},
        _capture=mock.Mock(),
    )

    def communicate(timeout):
        assert timeout == 2460
        return "", ""

    scope["_communicate_job"] = lambda p, timeout: communicate(timeout)
    proc.communicate.side_effect = communicate
    with (
        mock.patch.object(worker.subprocess, "Popen", return_value=proc),
        mock.patch.object(worker, "JOB_TIMEOUT", 1500),
        mock.patch.object(worker, "_base_ref", return_value="main"),
        mock.patch.object(worker.subprocess, "check_output", return_value="10\t20\tx\n"),
        mock.patch.dict(worker.os.environ, {}, clear=True),
    ):
        block = ast.parse("def launch_block():\n    pass\n")
        block.body[0].body = body[start : launch + 1]
        exec(compile(ast.fix_missing_locations(block), "<worker launch>", "exec"), scope)
        scope["launch_block"]()
    assert cmd == ["zoder", "--agent-timeout", "2100", "--loop-timeout", "2400"]


def test_result_retry_stops_when_claim_is_lost():
    def http(*args, **kwargs):
        worker._claim_renewal_blocked_id = "retry"
        return 503, {}

    with (
        mock.patch.object(worker, "_claim_renewal_blocked_id", None),
        mock.patch.object(worker, "_http", side_effect=http) as send,
        mock.patch.object(worker.time, "sleep"),
    ):
        assert worker.patch_job("retry", "done", {}) is False
        assert send.call_count == 1
