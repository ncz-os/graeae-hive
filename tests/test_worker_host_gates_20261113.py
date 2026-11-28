"""Tests for thin-worker host gates (NG-GH-70, task 20261113).

The thin worker must evaluate host gates BEFORE each claim:
drain file / drain directive, build-busy markers, minimum free disk.
While any gate is true the worker claims nothing. A running job is
never interrupted by a gate tripping mid-execution.

These tests use tmp dirs and a fake adapter; they never touch the bus.
"""

from __future__ import annotations

import os
import time
import unittest
from unittest import mock

from hive.workers import host_gates
from hive.workers.run import HarnessWorker


class FakeAdapter:
    harness_kind = "fake"
    cost_tier = "metered"

    def __init__(self, job=None, heartbeat_answer=None):
        self._job = job
        self.heartbeat_answer = heartbeat_answer or {}
        self.calls = []
        self.heartbeat_payloads = []

    def register(self, reg):
        self.calls.append(("register", reg))
        return "urn:agent:fake:h:s"

    def heartbeat(self, urn, payload):
        self.calls.append(("heartbeat", urn))
        self.heartbeat_payloads.append(dict(payload))
        return dict(self.heartbeat_answer)

    def claim(self, urn, jobs=None):
        self.calls.append(("claim", urn))
        return self._job

    def execute(self, urn, job):
        self.calls.append(("execute", job.get("id")))
        return {"summary": "ok"}

    def complete(self, urn, job_id, result):
        self.calls.append(("complete", job_id, result))

    def fail(self, urn, job_id, error):
        self.calls.append(("fail", job_id, error))

    def publish_message(self, *, from_urn, topic, payload, to_urn=None, in_reply_to=None):
        return {"id": "msg-1"}

    def list_messages(self, *, to_urn=None, topic=None, since=None, limit=50):
        return []


def _clean_env(monkey):
    """Point every gate at tmp dirs so the real home can never gate the test."""
    monkey["HIVE_WORKER_DRAIN_FILE"] = os.path.join(monkey["_tmp"], "drain")
    monkey["HIVE_WORKER_BUSY_DIR"] = os.path.join(monkey["_tmp"], "busy")
    monkey["WORKSPACE_ROOT"] = monkey["_tmp"]
    monkey.pop("HIVE_WORKSPACE_ROOT", None)
    monkey["HIVE_WORKER_MIN_FREE_GB"] = "0"


class _EnvCtx:
    """Minimal monkeypatch replacement usable without pytest."""

    def __init__(self):
        import tempfile

        self._tmpdir = tempfile.mkdtemp(prefix="host-gates-")
        self._saved = {}

    def __enter__(self):
        for key in (
            "HIVE_WORKER_DRAIN_FILE",
            "HIVE_WORKER_BUSY_DIR",
            "WORKSPACE_ROOT",
            "HIVE_WORKSPACE_ROOT",
            "HIVE_WORKER_MIN_FREE_GB",
            "HIVE_WORKER_BUSY_TTL",
        ):
            self._saved[key] = os.environ.get(key)
        env = {
            "_tmp": self._tmpdir,
            "HIVE_WORKER_DRAIN_FILE": os.path.join(self._tmpdir, "drain"),
            "HIVE_WORKER_BUSY_DIR": os.path.join(self._tmpdir, "busy"),
            "WORKSPACE_ROOT": self._tmpdir,
            "HIVE_WORKER_MIN_FREE_GB": "0",
        }
        _clean_env(env)
        for key in (
            "HIVE_WORKER_DRAIN_FILE",
            "HIVE_WORKER_BUSY_DIR",
            "WORKSPACE_ROOT",
            "HIVE_WORKER_MIN_FREE_GB",
        ):
            os.environ[key] = env[key]
        os.environ.pop("HIVE_WORKSPACE_ROOT", None)
        os.environ.pop("HIVE_WORKER_BUSY_TTL", None)
        return self._tmpdir

    def __exit__(self, *exc):
        for key, val in self._saved.items():
            if val is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = val
        import shutil

        shutil.rmtree(self._tmpdir, ignore_errors=True)
        return False


class HostGateUnitTests(unittest.TestCase):
    def test_drain_file_blocks(self):
        with _EnvCtx():
            drain = os.environ["HIVE_WORKER_DRAIN_FILE"]
            self.assertFalse(host_gates.is_draining())
            with open(drain, "w"):
                pass
            self.assertTrue(host_gates.is_draining())

    def test_drain_directive_blocks_without_file(self):
        with _EnvCtx():
            self.assertTrue(host_gates.is_draining(directives=["drain"]))
            self.assertFalse(host_gates.is_draining(directives=["keep-going"]))

    def test_live_pid_marker_blocks(self):
        with _EnvCtx():
            busy = os.environ["HIVE_WORKER_BUSY_DIR"]
            os.makedirs(busy)
            with open(os.path.join(busy, "build-1"), "w") as fh:
                fh.write(f"{os.getpid()}\n")
            self.assertTrue(host_gates.is_build_busy())

    def test_dead_pid_marker_ignored(self):
        with _EnvCtx():
            busy = os.environ["HIVE_WORKER_BUSY_DIR"]
            os.makedirs(busy)
            # A pid that is (almost surely) dead: 2**30 is out of range.
            with open(os.path.join(busy, "build-9"), "w") as fh:
                fh.write("1073741824\n")
            self.assertFalse(host_gates.is_build_busy())

    def test_stale_pidless_marker_ignored(self):
        with _EnvCtx():
            busy = os.environ["HIVE_WORKER_BUSY_DIR"]
            os.makedirs(busy)
            marker = os.path.join(busy, "build-x")
            with open(marker, "w") as fh:
                fh.write("building something\n")
            old = time.time() - 13 * 3600
            os.utime(marker, (old, old))
            self.assertFalse(host_gates.is_build_busy())

    def test_fresh_pidless_marker_blocks(self):
        with _EnvCtx():
            busy = os.environ["HIVE_WORKER_BUSY_DIR"]
            os.makedirs(busy)
            with open(os.path.join(busy, "build-y"), "w") as fh:
                fh.write("building something\n")
            self.assertTrue(host_gates.is_build_busy())

    def test_disk_full_below_threshold(self):
        with _EnvCtx():
            fake = mock.Mock()
            fake.return_value = mock.Mock(f_bavail=1, f_frsize=4096)
            with mock.patch.object(host_gates.os, "statvfs", fake):
                self.assertTrue(host_gates.is_disk_full(threshold_gb=15.0))
                self.assertFalse(host_gates.is_disk_full(threshold_gb=0.0))

    def test_disk_missing_path_reports_full(self):
        # Fail-closed: a filesystem we cannot measure reports full.
        with _EnvCtx():
            with mock.patch.object(host_gates.os, "statvfs", side_effect=OSError("no such dir")):
                os.environ["HIVE_WORKER_MIN_FREE_GB"] = "15"
                self.assertTrue(host_gates.is_disk_full(path="/nonexistent-xyz"))

    def test_disk_gate_disabled_by_zero_threshold(self):
        # An explicit zero threshold disables the gate, even unmeasurable.
        with _EnvCtx():
            with mock.patch.object(host_gates.os, "statvfs", side_effect=OSError("no such dir")):
                self.assertFalse(host_gates.is_disk_full(threshold_gb=0.0))


class WorkerRunOnceGateTests(unittest.TestCase):
    def _worker(self, job, heartbeat_answer=None):
        adapter = FakeAdapter(job=job, heartbeat_answer=heartbeat_answer)
        worker = HarnessWorker(adapter, urn="urn:x", heartbeat_interval=0)
        return worker, adapter

    def test_drain_file_means_no_claim_and_draining_true(self):
        with _EnvCtx():
            with open(os.environ["HIVE_WORKER_DRAIN_FILE"], "w"):
                pass
            worker, adapter = self._worker(job={"id": "job-1"})
            self.assertFalse(worker.run_once())
            kinds = [c[0] for c in adapter.calls]
            self.assertNotIn("claim", kinds)
            self.assertNotIn("execute", kinds)
            self.assertTrue(worker.gates["draining"])

    def test_drain_directive_from_heartbeat_blocks_claim(self):
        with _EnvCtx():
            worker, adapter = self._worker(job={"id": "job-1"})
            # No directive yet: claims.
            self.assertTrue(worker.run_once())
            # Bus answers the next heartbeat with a drain directive...
            adapter.heartbeat_answer = {"directives": ["drain"]}
            adapter._job = {"id": "job-2"}
            adapter.calls.clear()
            # ...and the following claim is gated (heartbeat ran first,
            # recording the directive, then the gate blocked the claim).
            self.assertFalse(worker.run_once())
            kinds = [c[0] for c in adapter.calls]
            self.assertNotIn("claim", kinds)
            self.assertNotIn("execute", kinds)
            self.assertTrue(worker.gates["draining"])

    def test_live_pid_marker_blocks_claim(self):
        with _EnvCtx():
            busy = os.environ["HIVE_WORKER_BUSY_DIR"]
            os.makedirs(busy)
            with open(os.path.join(busy, "m"), "w") as fh:
                fh.write(f"{os.getpid()}\n")
            worker, adapter = self._worker(job={"id": "job-1"})
            self.assertFalse(worker.run_once())
            self.assertNotIn("claim", [c[0] for c in adapter.calls])
            self.assertTrue(worker.gates["build_busy"])

    def test_dead_pid_marker_does_not_block(self):
        with _EnvCtx():
            busy = os.environ["HIVE_WORKER_BUSY_DIR"]
            os.makedirs(busy)
            with open(os.path.join(busy, "m"), "w") as fh:
                fh.write("1073741824\n")
            worker, adapter = self._worker(job={"id": "job-1"})
            self.assertTrue(worker.run_once())
            self.assertIn("complete", [c[0] for c in adapter.calls])

    def test_stale_pidless_marker_does_not_block(self):
        with _EnvCtx():
            busy = os.environ["HIVE_WORKER_BUSY_DIR"]
            os.makedirs(busy)
            marker = os.path.join(busy, "m")
            with open(marker, "w") as fh:
                fh.write("no pid here\n")
            old = time.time() - 13 * 3600
            os.utime(marker, (old, old))
            worker, adapter = self._worker(job={"id": "job-1"})
            self.assertTrue(worker.run_once())
            self.assertIn("complete", [c[0] for c in adapter.calls])

    def test_disk_full_blocks_claim(self):
        with _EnvCtx():
            fake = mock.Mock()
            fake.return_value = mock.Mock(f_bavail=1, f_frsize=4096)
            with mock.patch.object(host_gates.os, "statvfs", fake):
                os.environ["HIVE_WORKER_MIN_FREE_GB"] = "15"
                worker, adapter = self._worker(job={"id": "job-1"})
                self.assertFalse(worker.run_once())
                self.assertNotIn("claim", [c[0] for c in adapter.calls])
                self.assertTrue(worker.gates["disk_full"])

    def test_disk_unmeasurable_blocks_claim(self):
        # Fail-closed at the run_once level: statvfs raising means no claim.
        with _EnvCtx():
            with mock.patch.object(host_gates.os, "statvfs", side_effect=OSError("no such dir")):
                os.environ["HIVE_WORKER_MIN_FREE_GB"] = "15"
                worker, adapter = self._worker(job={"id": "job-1"})
                self.assertFalse(worker.run_once())
                self.assertNotIn("claim", [c[0] for c in adapter.calls])
                self.assertTrue(worker.gates["disk_full"])

    def test_all_clear_claims(self):
        with _EnvCtx():
            worker, adapter = self._worker(job={"id": "job-1"})
            self.assertTrue(worker.run_once())
            kinds = [c[0] for c in adapter.calls]
            self.assertIn("claim", kinds)
            self.assertIn("execute", kinds)
            self.assertIn("complete", kinds)
            self.assertEqual(
                worker.gates,
                {"draining": False, "build_busy": False, "disk_full": False},
            )

    def test_heartbeat_payload_carries_gate_flags(self):
        with _EnvCtx():
            with open(os.environ["HIVE_WORKER_DRAIN_FILE"], "w"):
                pass
            worker, adapter = self._worker(job=None)
            worker._maybe_heartbeat(force=True)
            self.assertTrue(adapter.heartbeat_payloads)
            payload = adapter.heartbeat_payloads[-1]
            self.assertTrue(payload["draining"])
            self.assertFalse(payload["build_busy"])
            self.assertFalse(payload["disk_full"])

    def test_running_job_never_interrupted(self):
        """A gate tripping mid-execution must not stop the running job."""
        with _EnvCtx():
            drain = os.environ["HIVE_WORKER_DRAIN_FILE"]
            worker, adapter = self._worker(job={"id": "job-1"})

            real_execute = adapter.execute

            def execute_and_drain(urn, job):
                with open(drain, "w"):
                    pass
                return real_execute(urn, job)

            adapter.execute = execute_and_drain
            self.assertTrue(worker.run_once())
            kinds = [c[0] for c in adapter.calls]
            self.assertIn("execute", kinds)
            self.assertIn("complete", kinds)
            # The NEXT claim is gated, but the running job completed.
            adapter.calls.clear()
            adapter._job = {"id": "job-2"}
            self.assertFalse(worker.run_once())
            self.assertNotIn("claim", [c[0] for c in adapter.calls])


if __name__ == "__main__":
    unittest.main()
