"""FB23: worker claim-loop unit tests (tests only, no worker behavior change).

Fake bus (patched ``hive_worker._http``), fake clock (poll/heartbeat intervals
pinned to 0, sleeps counted, never real waiting), no network, no real processes
(the ``/proc`` scan is faked), no clones or builds. Covers: claim, the 409/404
re-register paths, the gates that stop a claim (drain file, build busy, engine
hold, disk gate, ARGONAS auth), SIGTERM during the loop, heartbeat + lease
renewal (including the 403 reassignment latch and the 404 re-register), the
build/pipeline busy gate, the drain file, and the loop-result parsers.

The worker was moved to ``deploy/hive_worker.py`` (commit 9fcd71f, "deploy:
track the worker that actually runs"); this module is loaded from that path the
same way ``tests/test_worker_build_busy.py`` loads it, because a bare
``import hive_worker`` no longer resolves in this tree.

Every worker symbol these tests patch is checked for existence at import time:
a rename upstream fails this module loudly instead of silently dropping a
patch target (``mock.patch.object`` on a missing name raises, but only when the
individual test runs -- the guard below makes the reason obvious).
"""

from __future__ import annotations

import importlib.util
import io
import os
import signal
import sys
import tempfile
import time
import types
import unittest
from pathlib import Path
from typing import ClassVar
from unittest import mock

_TMP = tempfile.mkdtemp(prefix="fb23-worker-")

WORKER_SRC = Path(__file__).resolve().parent / "deploy" / "hive_worker.py"


def _load_worker():
    """Load ``deploy/hive_worker.py`` hermetically.

    The module resolves ``~`` and reads a handful of deployed sidecars at import
    time. ``HOME``/``XDG_STATE_HOME`` point at the scratch dir, and the sidecars
    the checkout does not ship are stubbed (``tests/test_worker_build_busy.py``
    does the same). Nothing here reaches the network or a real bus.

    The stubs live in ``sys.modules`` for the duration of THIS import only. The
    worker's import binds them as module attributes, so nothing later needs
    them, and leaving them behind poisons every module imported afterwards:
    ``tests/test_codex_per_job_model_20261101.py`` stubs the same sidecars with
    ``setdefault``, so an emptied ``hive.review_evidence`` left here made its
    real ``review_evidence.models_record`` call vanish and took that whole
    module (and the finalizer tests that borrow its worker) red.

    The process env is restored for the same reason. ``POLL_INTERVAL=0`` is set
    here only so the loaded worker never really sleeps; left behind, the SAME
    variable is read by ``hive/workers/doctor.py`` at its import time whenever
    the doctor module has not been loaded yet, and a doctor that ticks every
    0 s made ``test_doctor_throughput_20261102``'s adaptive-tick assertion red
    (``idle_sleep`` clamped to 1.0 where the test expects 10.0).
    """
    env_saved = dict(os.environ)
    try:
        os.environ.setdefault("HIVE_URL", "http://127.0.0.1:1")
        os.environ.setdefault("WORKER_KIND", "zeroclaw")
        os.environ.setdefault("HIVE_WORKER_BUSY_DIR", os.path.join(_TMP, "busy.d"))
        os.environ.setdefault("HIVE_WORKER_DRAIN_FILE", os.path.join(_TMP, "drain"))
        os.environ.setdefault("POLL_INTERVAL", "0")
        os.environ.setdefault("HEARTBEAT_INTERVAL", "0")
        os.environ.setdefault("HOME", _TMP)
        os.environ.setdefault("XDG_STATE_HOME", os.path.join(_TMP, "state"))

        budget = types.ModuleType("hive_budget")
        budget.FAILURE_REASON = "budget_exceeded"
        provenance = types.ModuleType("provenance")
        provenance.STATIC_AGENT_MODELS = {}
        provenance.KNOWN_COST_TIERS = set()
        stubs: dict[str, types.ModuleType] = {
            "hive_budget": budget,
            "provenance": provenance,
        }
        for name in ("codex_delivery", "llm_roles", "push_policy", "review_evidence"):
            module = types.ModuleType("hive." + name)
            if name == "codex_delivery":
                module.fleet_git_env = lambda url, env=None, **kw: dict(env or os.environ)
                module.argonas_login_check = lambda *a, **kw: (True, "")
            if name == "push_policy":
                module.argonas_url_for_slug = lambda slug: slug
            stubs["hive." + name] = module

        # Only the names that were NOT already imported are stubbed -- and only
        # those are removed again, so a real module another test module imported
        # first is never displaced or dropped.
        added = [key for key in stubs if key not in sys.modules]
        for key in added:
            sys.modules[key] = stubs[key]
        try:
            spec = importlib.util.spec_from_file_location("fb23_claim_loop_worker", WORKER_SRC)
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
        finally:
            for key in added:
                sys.modules.pop(key, None)
    finally:
        os.environ.clear()
        os.environ.update(env_saved)
    return module


hive_worker = _load_worker()


#: Every worker symbol the tests below patch or call by name. A rename in
#: ``deploy/hive_worker.py`` must break this file at collection time with a
#: clear message rather than produce a skip or a confusing AttributeError deep
#: inside ``mock.patch.object``'s entry stack.
_REQUIRED = (
    "_http",
    "_signal",
    "main",
    "run_job",
    "register",
    "heartbeat_loop",
    "build_busy",
    "draining",
    "engine_hold",
    "disk_gate",
    "argonas_auth_ok",
    "argonas_auth_state",
    "sweep_workspace_cleanup",
    "post_job_cleanup",
    "restart_after_source_update",
    "parse_zoder_loop_result",
    "parse_loop_record",
    "BUSY_DIR",
    "BUSY_MARKER_TTL",
    "BUSY_PROCS",
    "PIPELINE_PROCS",
    "PIPELINE_USERS",
    "DRAIN_FILE",
    "POLL_INTERVAL",
    "HEARTBEAT_INTERVAL",
    "_running",
    "_urn",
    "_current_job_id",
    "_claim_renewal_blocked_id",
)
_missing = [name for name in _REQUIRED if not hasattr(hive_worker, name)]
if _missing:
    raise ImportError(
        f"{WORKER_SRC} no longer defines {', '.join(_missing)}: the claim-loop "
        "tests were written against a worker that had these names"
    )


def _reset_state():
    hive_worker._running = True
    hive_worker._current_job_id = None
    hive_worker._claim_renewal_blocked_id = None
    hive_worker._urn = "urn:agent:zeroclaw:fb23:test"


class _FakeThread:
    started: ClassVar[list] = []

    def __init__(self, target=None, daemon=None):
        self._target = target
        _FakeThread.started.append(self)

    def start(self):
        return None


def _gate_patchers():
    """Pin every claim gate that would otherwise consult the real host.

    ``main()`` refuses to claim for four reasons that all read live machine
    state (a build process, an engine cooldown marker, free disk, the ARGONAS
    login). None of them belong in a unit test of the loop's control flow, and
    leaving them real makes the result depend on what else runs on the box.
    Each has its own test below via the ``fake_*`` parameters.
    """
    return [
        mock.patch.object(hive_worker, "engine_hold", lambda *a, **kw: ""),
        mock.patch.object(hive_worker, "disk_gate", lambda *a, **kw: ""),
        mock.patch.object(hive_worker, "sweep_workspace_cleanup", lambda *a, **kw: 0),
        mock.patch.object(hive_worker, "post_job_cleanup", lambda *a, **kw: None),
    ]


class ClaimLoopTests(unittest.TestCase):
    def setUp(self):
        _reset_state()
        _FakeThread.started.clear()
        self._patchers = [
            mock.patch.object(hive_worker, "_http"),
            mock.patch.object(hive_worker, "register"),
            mock.patch.object(hive_worker.threading, "Thread", _FakeThread),
            mock.patch.object(hive_worker, "POLL_INTERVAL", 0),
            mock.patch.object(hive_worker, "HEARTBEAT_INTERVAL", 0),
            mock.patch.object(hive_worker, "restart_after_source_update", lambda: None),
            mock.patch.object(hive_worker, "argonas_auth_ok", lambda *a, **kw: True),
        ]
        self._patchers.extend(_gate_patchers())
        for p in self._patchers:
            p.start()
            self.addCleanup(p.stop)

    def _run_main_until(self, http_side_effect):
        hive_worker._http.side_effect = http_side_effect
        with mock.patch.object(hive_worker, "run_job") as run_job:
            hive_worker.main()
        return run_job

    def test_claim_next_runs_job(self):
        job = {"id": "job-1", "kind": "loop"}
        calls = []

        def fake_http(method, path, body=None, timeout=15):
            calls.append((method, path, body))
            if len(calls) >= 2:
                hive_worker._running = False
                return 204, None
            if path.startswith("/v1/jobs/next"):
                return 200, job
            return 204, None

        run_job = self._run_main_until(fake_http)
        run_job.assert_called_once_with(job)
        method, path, _ = calls[0]
        self.assertEqual(method, "POST")
        self.assertIn("/v1/jobs/next?agent_urn=", path)

    def test_capacity_backoff_delays_polls_and_host_release_covers_other_routes(self):
        from hive import placement_backoff

        now = 100.0
        polls = []
        sleeps = []
        backoff = placement_backoff.PlacementBackoff()

        def sleep(seconds):
            nonlocal now
            self.assertGreater(seconds, 0)
            sleeps.append(seconds)
            now += seconds

        def fake_http(method, path, body=None, timeout=15):
            polls.append(now)
            if len(polls) < 8:
                return 204, {"claim_result": "role_pool_saturated"}
            hive_worker._running = False
            return 204, {"claim_result": "role_pool_saturated"}

        with (
            mock.patch.object(hive_worker, "_placement_backoff", backoff),
            mock.patch.object(hive_worker, "claim_gate", return_value={"mode": "all", "reason": ""}),
            mock.patch.object(hive_worker, "reviewer_load_gate_apply", side_effect=lambda gate: gate),
            mock.patch.object(hive_worker, "draining", return_value=False),
            mock.patch.object(hive_worker.time, "sleep", side_effect=sleep),
            mock.patch.object(placement_backoff, "time", types.SimpleNamespace(monotonic=lambda: now)),
            mock.patch.object(placement_backoff.random, "uniform", return_value=0.8) as jitter,
            mock.patch.object(hive_worker, "patch_job", return_value=True) as patch,
        ):
            self._run_main_until(fake_http).assert_not_called()
            self.assertEqual(sleeps, [4, 8, 16, 32, 64, 96, 96])
            self.assertEqual([b - a for a, b in zip(polls, polls[1:])], sleeps)
            jitter.assert_called_with(0.8, 1.0)
            host = hive_worker.AGENT_HOST
            self.assertEqual(backoff.remaining(host, "other-route"), 0)
            reason = placement_backoff.ALL_RUNGS_FULL
            self.assertTrue(hive_worker.release_without_retry("job-1", {}, reason))
            patch.assert_called_once_with("job-1", "queued", {"worker_error": reason, "via": "hive_worker"})
            self.assertEqual(backoff.remaining(host, "other-route"), 4)
            self.assertEqual(backoff.remaining("worker-peer", "other-route"), 0)

    def test_claim_409_reregisters_and_claim_404_reregisters(self):
        # ``main()`` calls ``register()`` once before it polls, so a bare
        # "count >= 2" would also hold for a worker that re-registers on EVERY
        # poll regardless of the code -- and would say nothing about 409/404.
        # Pin the sequence instead: the startup register shows up on the first
        # poll, the empty 204 poll adds nobody, and the failing code adds
        # exactly one call.
        for code in (409, 404):
            with self.subTest(code=code):
                _reset_state()
                hive_worker.register.reset_mock()
                calls = []

                def fake_http(method, path, body=None, timeout=15, _calls=calls, _code=code):
                    _calls.append((path, hive_worker.register.call_count))
                    if len(_calls) == 1:
                        return 204, None  # a plain empty poll: no re-register
                    if len(_calls) == 2:
                        return _code, None  # the failing code: exactly one
                    hive_worker._running = False
                    return 204, None

                self._run_main_until(fake_http)
                # main() registers once before the loop, so poll 1 already sees
                # that startup call; the empty 204 poll adds nobody; the
                # failing code then adds exactly one more.
                self.assertEqual(calls[0][1], 1, calls)
                self.assertEqual(calls[1][1], 1, calls)
                self.assertEqual(calls[2][1], 2, calls)
                self.assertEqual(hive_worker.register.call_count, 2)

    def _gate_stops_the_claim(self, name, value):
        """Drive ``main()`` with one gate armed and prove it never polls."""
        polls = []

        def fake_gate(*a, **kw):
            polls.append(1)
            if len(polls) >= 2:
                hive_worker._running = False
            return value

        with (
            mock.patch.object(hive_worker, name, fake_gate),
            mock.patch.object(hive_worker, "run_job") as run_job,
        ):
            hive_worker.main()
        run_job.assert_not_called()
        hive_worker._http.assert_not_called()
        return polls

    def test_drain_file_skips_claim(self):
        self.assertEqual(len(self._gate_stops_the_claim("draining", True)), 2)

    def test_busy_gate_skips_claim(self):
        self.assertEqual(len(self._gate_stops_the_claim("build_busy", "marker x")), 2)

    def test_engine_hold_skips_claim(self):
        self.assertEqual(len(self._gate_stops_the_claim("engine_hold", "engine cooldown")), 2)

    def test_disk_gate_skips_claim(self):
        self.assertEqual(len(self._gate_stops_the_claim("disk_gate", "97% full")), 2)

    def test_argonas_auth_gate_skips_claim(self):
        polls = []

        def no_login(*a, **kw):
            polls.append(1)
            if len(polls) >= 2:
                hive_worker._running = False
            return False

        with (
            mock.patch.object(hive_worker, "argonas_auth_ok", no_login),
            mock.patch.object(hive_worker, "run_job") as run_job,
        ):
            hive_worker.main()
        run_job.assert_not_called()
        hive_worker._http.assert_not_called()

    def test_sigterm_during_poll_stops_loop(self):
        polls = []

        def fake_http(method, path, body=None, timeout=15):
            polls.append(path)
            if len(polls) == 2:
                hive_worker._signal(signal.SIGTERM, None)
            return 204, None

        with mock.patch.object(hive_worker, "run_job") as run_job:
            hive_worker._http.side_effect = fake_http
            hive_worker.main()
        run_job.assert_not_called()
        self.assertFalse(hive_worker._running)
        self.assertEqual(len(polls), 2)

    def test_signal_handler_flips_running(self):
        hive_worker._running = True
        hive_worker._signal(signal.SIGTERM, None)
        self.assertFalse(hive_worker._running)


class HeartbeatRenewalTests(unittest.TestCase):
    def setUp(self):
        _reset_state()
        hive_worker._current_job_id = "job-9"
        self._patchers = [
            mock.patch.object(hive_worker, "HEARTBEAT_INTERVAL", 0),
            mock.patch.object(hive_worker, "argonas_auth_state", return_value="ok"),
            mock.patch.object(hive_worker, "draining", return_value=False),
            mock.patch.object(hive_worker, "build_busy", return_value=""),
            mock.patch.object(hive_worker, "register"),
        ]
        for p in self._patchers:
            p.start()
            self.addCleanup(p.stop)

    def _run_beats(self, http_side_effect, beats=1):
        seen = []

        def fake_http(method, path, body=None, timeout=15):
            seen.append((method, path, body))
            out = http_side_effect(method, path, body)
            if sum(1 for m, p, _ in seen if p == "/v1/agents/heartbeat") >= beats:
                hive_worker._running = False
            return out

        orig_http = hive_worker._http
        hive_worker._http = fake_http
        self.addCleanup(lambda: setattr(hive_worker, "_http", orig_http))
        hive_worker.heartbeat_loop()
        return seen

    def test_heartbeat_posts_status_and_renews_lease(self):
        seen = self._run_beats(lambda m, p, b: (200, {}), beats=1)
        hb = [s for s in seen if s[1] == "/v1/agents/heartbeat"]
        self.assertEqual(len(hb), 1)
        self.assertEqual(hb[0][2]["urn"], hive_worker._urn)
        self.assertEqual(hb[0][2]["metadata"]["current_job"], "job-9")
        renewals = [s for s in seen if s[0] == "PATCH"]
        self.assertEqual(len(renewals), 1)
        self.assertEqual(renewals[0][2], {"status": "claimed", "claimed_by": hive_worker._urn})

    def test_renewal_403_blocks_future_renewals(self):
        # 2026-11-24: a rejection is final only when the bus CONFIRMS it (another holder or a terminal
        # job); test_worker_claim_renewal_grace_20261124 covers the ambiguous cases that must NOT kill the job.
        def behavior(method, path, body):
            if path == "/v1/agents/heartbeat":
                return 200, {}
            if method == "GET":
                return 200, {"status": "claimed", "claimed_by": "urn:another-agent"}
            return 403, {"detail": "reassigned"}

        seen = self._run_beats(behavior, beats=3)
        renewals = [s for s in seen if s[0] == "PATCH"]
        self.assertEqual(len(renewals), 1)
        self.assertEqual(hive_worker._claim_renewal_blocked_id, "job-9")

    def test_renewal_409_blocks_future_renewals(self):
        # 2026-11-24: confirmed by the bus: the job is terminal (see the renewal-grace tests for ambiguity).
        def behavior(method, path, body):
            if path == "/v1/agents/heartbeat":
                return 200, {}
            if method == "GET":
                return 200, {"status": "done", "claimed_by": hive_worker._urn}
            return 409, {"detail": "terminal"}

        seen = self._run_beats(behavior, beats=3)
        self.assertEqual(len([s for s in seen if s[0] == "PATCH"]), 1)
        self.assertEqual(hive_worker._claim_renewal_blocked_id, "job-9")

    def test_heartbeat_404_reregisters(self):
        self._run_beats(lambda m, p, b: (404, None), beats=1)
        hive_worker.register.assert_called()

    def test_no_renewal_without_a_current_job(self):
        hive_worker._current_job_id = None
        seen = self._run_beats(lambda m, p, b: (200, {}), beats=2)
        self.assertEqual(len([s for s in seen if s[0] == "PATCH"]), 0)


class BusyGateTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self._patchers = [
            mock.patch.object(hive_worker, "BUSY_DIR", self._td.name),
            mock.patch.object(hive_worker, "BUSY_MARKER_TTL", 3600.0),
            mock.patch.object(hive_worker, "BUSY_PROCS", ()),
            mock.patch.object(hive_worker, "PIPELINE_PROCS", ()),
            mock.patch.object(hive_worker, "PIPELINE_USERS", ()),
            mock.patch.object(hive_worker, "_pipeline_uids", dict),
        ]
        for p in self._patchers:
            p.start()
            self.addCleanup(p.stop)

    def _marker(self, name, first_line=None, age=0):
        path = os.path.join(self._td.name, name)
        with open(path, "w", encoding="utf-8") as fh:
            if first_line is not None:
                fh.write(f"{first_line}\n")
        if age:
            old = time.time() - age
            os.utime(path, (old, old))
        return path

    def test_no_markers_not_busy(self):
        self.assertEqual(hive_worker.build_busy(now=1000.0), "")

    def test_fresh_marker_without_pid_is_busy(self):
        self._marker("img.build")
        self.assertIn("marker img.build", hive_worker.build_busy(now=1000.0))

    def test_live_pid_marker_is_busy(self):
        self._marker("img.build", first_line=str(os.getpid()))
        self.assertIn(f"pid {os.getpid()}", hive_worker.build_busy(now=1000.0))

    def test_dead_pid_old_marker_expires(self):
        self._marker("stale.build", first_line="999999999", age=7200.0)
        self.assertEqual(hive_worker.build_busy(now=100000.0), "")

    def test_dead_pid_fresh_marker_without_pid_line_counts_as_fresh(self):
        # The mtime TTL applies only to pid-less markers: a marker naming a dead
        # pid is stale whatever its mtime says, and one naming a live pid is
        # busy whatever its mtime says.
        self._marker("stale.build", first_line="999999999", age=10.0)
        self.assertEqual(hive_worker.build_busy(now=100000.0), "")

    def _fake_proc(self, pids, cmdlines, uids):
        real_listdir = os.listdir
        real_open = io.open
        real_stat = os.stat

        def fake_listdir(path):
            if path == "/proc":
                return list(pids)
            return real_listdir(path)

        def fake_open(path, *args, **kwargs):
            if isinstance(path, str) and path.startswith("/proc/") and path.endswith("/cmdline"):
                pid = path.split("/")[2]
                data = cmdlines.get(pid)
                if data is None:
                    raise OSError("gone")

                class _FH:
                    def __enter__(self):
                        return self

                    def __exit__(self, *a):
                        return False

                    def read(self):
                        return data

                return _FH()
            return real_open(path, *args, **kwargs)

        class _St:
            def __init__(self, uid):
                self.st_uid = uid

        def fake_stat(path):
            if isinstance(path, str) and path.startswith("/proc/"):
                pid = path.split("/")[2]
                if pid in uids:
                    return _St(uids[pid])
            return real_stat(path)

        return (
            mock.patch.object(os, "listdir", fake_listdir),
            mock.patch("builtins.open", fake_open),
            mock.patch.object(os, "stat", fake_stat),
        )

    def _with_fake_proc(self, pids, cmdlines, uids):
        for p in self._fake_proc(pids, cmdlines, uids):
            p.start()
            self.addCleanup(p.stop)

    def test_named_build_process_is_busy(self):
        with mock.patch.object(hive_worker, "BUSY_PROCS", ("bitbake",)):
            self._with_fake_proc(["41"], {"41": b"python3\x00-m\x00bitbake\x00"}, {})
            self.assertIn("bitbake", hive_worker.build_busy(now=1000.0))

    def test_pipeline_process_is_busy(self):
        with mock.patch.object(hive_worker, "PIPELINE_PROCS", ("pipeline.py",)):
            self._with_fake_proc(["42"], {"42": b"python3\x00pipeline.py\x00run\x00"}, {})
            got = hive_worker.build_busy(now=1000.0)
            self.assertIn("pipeline", got)

    def test_pipeline_ci_user_process_is_busy(self):
        with mock.patch.object(hive_worker, "_pipeline_uids", lambda: {99: "ci-user"}):
            self._with_fake_proc(["43"], {"43": b"sleep\x0010\x00"}, {"43": 99})
            got = hive_worker.build_busy(now=1000.0)
            self.assertIn("ci-user", got)

    def test_idle_process_table_is_not_busy(self):
        with mock.patch.object(hive_worker, "BUSY_PROCS", ("bitbake",)):
            self._with_fake_proc(["44"], {"44": b"sshd: user@pts/1\x00"}, {})
            self.assertEqual(hive_worker.build_busy(now=1000.0), "")


class DrainTests(unittest.TestCase):
    def test_drain_file_present_means_draining(self):
        with (
            tempfile.NamedTemporaryFile() as fh,
            mock.patch.object(hive_worker, "DRAIN_FILE", fh.name),
        ):
            self.assertTrue(hive_worker.draining())

    def test_drain_file_absent_means_not_draining(self):
        with mock.patch.object(hive_worker, "DRAIN_FILE", os.path.join(_TMP, "no-such-drain")):
            self.assertFalse(hive_worker.draining())


class LoopResultTests(unittest.TestCase):
    def test_last_zoder_loop_result_wins(self):
        out = 'noise\nZODER_LOOP_RESULT {"teardown": {"a": 1}}\nmore noise\nZODER_LOOP_RESULT {"teardown": {"b": 2}}'
        self.assertEqual(hive_worker.parse_zoder_loop_result(out), {"teardown": {"b": 2}})

    def test_malformed_loop_result_ignored(self):
        self.assertIsNone(hive_worker.parse_zoder_loop_result("ZODER_LOOP_RESULT {nope"))
        self.assertIsNone(hive_worker.parse_zoder_loop_result(None))

    def test_loop_result_without_teardown_is_ignored(self):
        # Only a teardown record is a loop result; a same-prefix line carrying
        # something else must not be mistaken for one.
        self.assertIsNone(hive_worker.parse_zoder_loop_result('ZODER_LOOP_RESULT {"x": 1}'))

    def test_loop_record_prefers_loop_shaped_json(self):
        stdout = '{"unrelated": 1}\n{"final_verdict": "ok", "iterations": []}'
        rec = hive_worker.parse_loop_record(stdout)
        self.assertEqual(rec["final_verdict"], "ok")

    def test_loop_record_rejects_non_loop_json(self):
        self.assertIsNone(hive_worker.parse_loop_record('{"unrelated": 1}\n'))
        self.assertIsNone(hive_worker.parse_loop_record(""))


if __name__ == "__main__":
    unittest.main()
