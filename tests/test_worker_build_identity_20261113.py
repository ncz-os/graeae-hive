"""Worker build identity (NG-GH-66, task 20261113).

The worker must register with its image build (not the literal ``0.1.0``)
and heartbeat which engine image the host would launch:

* version resolution: explicit arg > ``HIVE_WORKER_BUILD`` > ``hive.__version__``
* heartbeat payload carries ``engine_digest``: ``HIVE_ENGINE_DIGEST`` when set,
  else ``<runtime> image inspect`` via ``hive.engine.container.detect_runtime``,
  cached per process, 5 s timeout, any failure -> None (never raises).

Fake adapter + fake runtime only; no bus, no containers.
"""

from __future__ import annotations

import os
import subprocess
import unittest
from unittest import mock

import hive
import hive.workers.run as worker_run
from hive.workers.run import HarnessWorker


class FakeAdapter:
    harness_kind = "fake"
    cost_tier = "metered"

    def __init__(self, job=None):
        self._job = job
        self.registrations = []
        self.heartbeat_payloads = []

    def register(self, reg):
        self.registrations.append(reg)
        return "urn:agent:fake:h:s"

    def heartbeat(self, urn, payload):
        self.heartbeat_payloads.append(dict(payload))
        return {}

    def claim(self, urn, jobs=None):
        return self._job

    def execute(self, urn, job):
        return {"summary": "ok"}

    def complete(self, urn, job_id, result):
        return None

    def fail(self, urn, job_id, error):
        return None

    def publish_message(self, *, from_urn, topic, payload, to_urn=None, in_reply_to=None):
        return {"id": "msg-1"}

    def list_messages(self, *, to_urn=None, topic=None, since=None, limit=50):
        return []


class _ClearEnv:
    """Remove the named env vars for the duration (restoring afterwards)."""

    def __init__(self, names):
        self.names = names
        self.saved = {}

    def __enter__(self):
        for name in self.names:
            self.saved[name] = os.environ.pop(name, None)
        return self

    def __exit__(self, *exc):
        for name in self.names:
            if self.saved[name] is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = self.saved[name]
        return False


class WorkerBuildIdentityTests(unittest.TestCase):
    def setUp(self):
        reset = getattr(worker_run, "_reset_engine_digest_cache", None)
        if reset is not None:
            reset()

    def tearDown(self):
        reset = getattr(worker_run, "_reset_engine_digest_cache", None)
        if reset is not None:
            reset()

    def test_worker_build_env_reaches_registration(self):
        with mock.patch.dict(os.environ, {"HIVE_WORKER_BUILD": "sha256:abc123"}):
            worker = HarnessWorker(FakeAdapter())
            worker.register()
        self.assertEqual(worker.adapter.registrations[0].harness_version, "sha256:abc123")

    def test_explicit_version_arg_beats_env(self):
        with mock.patch.dict(os.environ, {"HIVE_WORKER_BUILD": "sha256:abc123"}):
            worker = HarnessWorker(FakeAdapter(), version="9.9.9")
            worker.register()
        self.assertEqual(worker.adapter.registrations[0].harness_version, "9.9.9")

    def test_default_version_falls_back_to_package(self):
        with _ClearEnv(("HIVE_WORKER_BUILD",)):
            worker = HarnessWorker(FakeAdapter())
            worker.register()
        self.assertEqual(worker.adapter.registrations[0].harness_version, hive.__version__)
        self.assertNotEqual(worker.adapter.registrations[0].harness_version, "0.1.0")

    def test_heartbeat_carries_engine_digest_from_env(self):
        with mock.patch.dict(os.environ, {"HIVE_ENGINE_DIGEST": "sha256:eee456"}):
            worker = HarnessWorker(FakeAdapter(), urn="urn:x", heartbeat_interval=0)
            worker._maybe_heartbeat(force=True)
        self.assertEqual(worker.adapter.heartbeat_payloads[-1]["engine_digest"], "sha256:eee456")

    def test_failed_inspect_yields_null_and_loop_continues(self):
        with _ClearEnv(("HIVE_ENGINE_DIGEST",)):
            bad = subprocess.CompletedProcess(args=["x"], returncode=1, stdout="", stderr="nope")
            with (
                mock.patch("hive.engine.container.detect_runtime", return_value="fakeruntime"),
                mock.patch("hive.workers.run.subprocess.run", return_value=bad) as run_mock,
            ):
                worker = HarnessWorker(FakeAdapter(), urn="urn:x", heartbeat_interval=0)
                worker._maybe_heartbeat(force=True)  # must not raise
                self.assertIn("engine_digest", worker.adapter.heartbeat_payloads[-1])
                self.assertIsNone(worker.adapter.heartbeat_payloads[-1]["engine_digest"])
                self.assertFalse(worker.run_once())  # nothing claimable; loop continues
                self.assertGreaterEqual(run_mock.call_count, 1)

    def test_inspect_timeout_yields_null_and_uses_5s_cap(self):
        with _ClearEnv(("HIVE_ENGINE_DIGEST",)):
            with (
                mock.patch("hive.engine.container.detect_runtime", return_value="fakeruntime"),
                mock.patch(
                    "hive.workers.run.subprocess.run", side_effect=subprocess.TimeoutExpired("x", 5)
                ) as run_mock,
            ):
                worker = HarnessWorker(FakeAdapter(), urn="urn:x", heartbeat_interval=0)
                worker._maybe_heartbeat(force=True)  # must not raise
                self.assertIsNone(worker.adapter.heartbeat_payloads[-1]["engine_digest"])
                _, kwargs = run_mock.call_args
                self.assertEqual(kwargs.get("timeout"), 5)
                self.assertEqual(kwargs.get("check"), False)


if __name__ == "__main__":
    unittest.main()
