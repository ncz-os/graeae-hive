"""Busy marker process identity regressions."""

from unittest import mock

import pytest

from test_worker_claim_loop_20261029 import hive_worker as worker


def test_zero_pid_marker_does_not_hold_worker_slot(tmp_path):
    (tmp_path / "old-build.hard").write_text("0\n")
    with (
        mock.patch.object(worker, "BUSY_DIR", str(tmp_path)),
        mock.patch.object(worker, "_build_process_scan", return_value=""),
    ):
        assert worker.build_gate_state() == {"reason": "", "hard": False}


def test_zombie_pid_does_not_hold_worker_slot():
    with (
        mock.patch.object(worker.os, "kill"),
        mock.patch("builtins.open", mock.mock_open(read_data="123 (build (image)) Z 1 2 3")),
    ):
        assert not worker._busy_marker_pid_alive(123)


def test_unreadable_live_pid_remains_busy():
    with mock.patch.object(worker.os, "kill"), mock.patch("builtins.open", side_effect=PermissionError):
        assert worker._busy_marker_pid_alive(123)


@pytest.mark.parametrize("with_plan_lease", [False, True])
def test_timeout_cleanup_cannot_wait_forever_on_detached_stdout(with_plan_lease):
    """Execute the driver's actual timeout handler with a leaked pipe writer."""
    import ast
    import inspect
    import subprocess

    tree = ast.parse(inspect.getsource(worker._run_job_inner))
    handlers = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.ExceptHandler)
        and isinstance(node.type, ast.Attribute)
        and node.type.attr == "TimeoutExpired"
        and any(isinstance(child, ast.Attribute) and child.attr == "killpg" for child in ast.walk(node))
    ]
    assert len(handlers) == 1
    proc = mock.Mock(pid=123)

    def leaked_pipe(*, timeout=None):
        assert timeout is not None and 0 < timeout <= 60, "cleanup must have its own bounded deadline"
        raise subprocess.TimeoutExpired("driver", timeout, output=b"partial output\xff")

    proc.communicate.side_effect = leaked_pipe
    plan = mock.Mock()
    plan_lease = plan.lease if with_plan_lease else None
    scope = dict(
        worker.__dict__, proc=proc, job_id="dead-driver", _capture=mock.Mock(), os=mock.Mock(),
        tail="", stdout="", plan_lease=plan_lease, plan_output=plan.output,
    )
    cleanup, = [
        node.finalbody
        for node in ast.walk(tree)
        if isinstance(node, ast.Try) and node.finalbody and handlers[0] in ast.walk(node)
    ]
    block = ast.Module(
        body=[ast.Try(body=handlers[0].body, handlers=[], orelse=[], finalbody=cleanup)],
        type_ignores=[],
    )
    with mock.patch.object(worker._execution_local, "alibaba_lease", plan_lease, create=True):
        exec(compile(ast.fix_missing_locations(block), "<driver timeout handler>", "exec"), scope)
    if plan_lease is not None:
        assert plan.mock_calls == [
            mock.call.output(scope["stdout"]),
            mock.call.lease.release(),
        ]
    assert scope["timed_out"] is True
    assert scope["exit_code"] == -1
    assert scope["stdout"].startswith("partial output")
    proc.stdout.close.assert_called_once()


def test_running_claim_renews_without_reverting_status():
    calls = []

    def http(method, path, body=None, **kwargs):
        calls.append((method, path, body))
        if path == "/v1/agents/heartbeat":
            worker._running = False
            return 200, {}
        if method == "GET":
            return 200, {"status": "running", "claimed_by": "urn:worker"}
        if body["status"] == "claimed":
            return 409, {"detail": "invalid status transition 'running' -> 'claimed'"}
        assert body == {"status": "running", "claimed_by": "urn:worker", "expected_status": "running"}
        return 200, {}

    with (
        mock.patch.multiple(
            worker,
            _running=True,
            _urn="urn:worker",
            _current_job_id="job",
            _claim_renewal_blocked_id=None,
            HEARTBEAT_INTERVAL=0,
        ),
        mock.patch.object(worker, "heartbeat_metadata", return_value={}),
        mock.patch.object(worker, "_http", side_effect=http),
    ):
        worker.heartbeat_loop()
        assert worker._claim_renewal_blocked_id is None
    assert [body["status"] for method, path, body in calls if method == "PATCH"] == ["claimed", "running"]
