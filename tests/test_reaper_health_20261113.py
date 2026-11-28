"""NG2-HV-005: reaper pass outcomes are recorded and exposed on /health.

A reaper step that fails on every pass is invisible today: ``reaper_pass()``
returns ``{step: ran_without_error}`` but ``reaper_task()`` discards it, and
``/health`` answers 200 as long as the task object is alive and SELECT 1
works. After the fix, per-step ``last_ok_ts`` / ``last_error`` /
``consecutive_failures`` live in ``app.state.reaper_status``, ``/health``
carries a ``reaper`` block, and a stalled reaper (stale pass or 5 consecutive
step failures) is a 503.
"""

from __future__ import annotations

import inspect
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus  # noqa: E402
from hive.bus import app as bus_app  # noqa: E402
from hive.bus.routers import system as sysmod  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402


class _Boom(RuntimeError):
    pass


class _RaisingRepo:
    """Delegates to a real repository; the named method raises every pass."""

    def __init__(self, inner, raising: str):
        self._inner, self._raising = inner, raising

    def __getattr__(self, name):
        attr = getattr(self._inner, name)
        if not inspect.iscoroutinefunction(attr):
            return attr

        async def _wrapped(*a, **kw):
            if name == self._raising:
                raise _Boom(f"{name} down")
            return await attr(*a, **kw)

        return _wrapped


class _FakeCursor:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def fetchone(self):
        return (1,)


class _FakeDB:
    def execute(self, *args, **kwargs):
        return _FakeCursor()


class _FakeConn:
    async def __aenter__(self):
        return _FakeDB()

    async def __aexit__(self, *exc):
        return False


class _Running:
    def done(self):
        return False


def _request(task, status=None):
    import types

    state = types.SimpleNamespace(reaper_task=task, reaper_status=status)
    return types.SimpleNamespace(app=types.SimpleNamespace(state=state))


def _body(resp):
    return json.loads(resp.body.decode())


class ReaperHealthCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "reaper-health.db"))
        await self.repo.init(agent_bus.SCHEMA)
        bus_app._schedule_failures.clear()
        self._mp = mock.patch.dict(os.environ, {}, clear=False)
        self._mp.start()
        self.addCleanup(self._mp.stop)
        os.environ.pop("HIVE_REAPER_STALL_AFTER_S", None)
        os.environ.pop("HIVE_REAPER_MAX_CONSECUTIVE_FAILURES", None)
        os.environ.pop("HIVE_BUS_ROLE", None)
        os.environ.pop("HIVE_BUS_WORKERS", None)

    def _patch_connect(self):
        return mock.patch.object(sysmod, "connect_db", lambda: _FakeConn())

    async def _run_passes(self, repo, status, n):
        for _ in range(n):
            async with self.repo.connection() as db:
                await bus_app.reaper_pass(db, repo, status=status)

    async def test_persistently_failing_orphans_step_is_a_503(self):
        """The acceptance repro: orphans raises on EVERY pass -> 503 naming it."""
        status = bus_app.init_reaper_status()
        repo = _RaisingRepo(self.repo, "select_orphan_claim_candidates")
        await self._run_passes(repo, status, 5)
        entry = status["steps"]["orphans"]
        assert entry["consecutive_failures"] == 5, entry
        assert entry["last_error"], "the error text must be recorded, not just logged"
        with self._patch_connect():
            resp = await sysmod.health(_request(_Running(), status))
        assert not isinstance(resp, dict), f"still 200 with no mention: {resp}"
        assert resp.status_code == 503, _body(resp)
        body = _body(resp)
        assert body["status"] == "unhealthy"
        assert "reaper stalled" in body["detail"], body
        assert "orphans" in body["detail"], body
        assert body["reaper"]["steps"]["orphans"]["consecutive_failures"] == 5
        assert body["reaper"]["last_pass_ts"] is not None
        assert isinstance(body["reaper"]["age_s"], float)

    async def test_single_failure_is_still_200_but_reported(self):
        """One bad pass must not 503, but /health must already mention the step."""
        status = bus_app.init_reaper_status()
        repo = _RaisingRepo(self.repo, "select_orphan_claim_candidates")
        await self._run_passes(repo, status, 1)
        with self._patch_connect():
            out = await sysmod.health(_request(_Running(), status))
        assert isinstance(out, dict), f"one failure must not 503 yet: {out}"
        assert out["status"] == "healthy"
        assert out["reaper"]["steps"]["orphans"]["consecutive_failures"] == 1
        assert "select_orphan_claim_candidates down" in out["reaper"]["steps"]["orphans"]["last_error"]
        # a later good pass clears the streak
        await self._run_passes(self.repo, status, 1)
        assert status["steps"]["orphans"]["consecutive_failures"] == 0
        assert status["steps"]["orphans"]["last_error"] is None
        assert status["steps"]["orphans"]["last_ok_ts"] is not None

    async def test_stale_pass_is_a_503(self):
        """A reaper wedged inside one step stops completing passes -> 503."""
        status = bus_app.init_reaper_status()
        await self._run_passes(self.repo, status, 1)
        status["last_pass_ts"] = time.time() - (bus_app.reaper_stall_after_s() + 60)
        with self._patch_connect():
            resp = await sysmod.health(_request(_Running(), status))
        assert resp.status_code == 503, _body(resp)
        body = _body(resp)
        assert "reaper stalled" in body["detail"], body
        assert isinstance(body["reaper"]["age_s"], float)

    async def test_failure_threshold_is_env_tunable(self):
        os.environ["HIVE_REAPER_MAX_CONSECUTIVE_FAILURES"] = "2"
        status = bus_app.init_reaper_status()
        repo = _RaisingRepo(self.repo, "select_orphan_claim_candidates")
        await self._run_passes(repo, status, 2)
        with self._patch_connect():
            resp = await sysmod.health(_request(_Running(), status))
        assert resp.status_code == 503, _body(resp)
        assert "orphans" in _body(resp)["detail"]

    async def test_healthy_pass_reports_all_steps(self):
        status = bus_app.init_reaper_status()
        await self._run_passes(self.repo, status, 1)
        with self._patch_connect():
            out = await sysmod.health(_request(_Running(), status))
        assert isinstance(out, dict) and out["status"] == "healthy", out
        assert set(out["reaper"]["steps"]) == {n for n, _ in bus_app.REAPER_STEPS}, out
        for name, entry in out["reaper"]["steps"].items():
            assert entry == {
                "last_ok_ts": entry["last_ok_ts"],
                "last_error": None,
                "consecutive_failures": 0,
            }, (name, entry)
            assert isinstance(entry["last_ok_ts"], float)

    async def test_read_worker_without_reaper_stays_healthy(self):
        """Role cover: a read worker never runs the reaper and must stay 200."""
        done = mock.Mock()
        done.done.return_value = True
        with self._patch_connect(), mock.patch.dict(os.environ, {"HIVE_BUS_WORKERS": "4", "HIVE_BUS_ROLE": "read"}):
            out = await sysmod.health(_request(done, None))
        assert isinstance(out, dict) and out["status"] == "healthy", out
        assert out["reaper"] == "not-run (read worker)", out

    async def test_primary_without_reaper_status_shape_is_unchanged(self):
        """No status recorded yet (fresh boot before the first pass) -> 200."""
        with self._patch_connect():
            out = await sysmod.health(_request(_Running(), None))
        assert isinstance(out, dict) and out["status"] == "healthy", out

    async def test_fresh_boot_status_is_not_stalled(self):
        """A primary that just booted (no completed pass yet) must stay 200."""
        status = bus_app.init_reaper_status()
        assert status["last_pass_ts"] is not None
        with self._patch_connect():
            out = await sysmod.health(_request(_Running(), status))
        assert isinstance(out, dict) and out["status"] == "healthy", out
        assert out["reaper"]["last_pass_ts"] == status["last_pass_ts"]
        assert out["reaper"]["age_s"] >= 0

    async def test_primary_dead_task_keeps_old_503_reason(self):
        """A dead task on a primary is 503 for the old reason, not the stall."""
        done = mock.Mock()
        done.done.return_value = True
        status = bus_app.init_reaper_status()
        with self._patch_connect(), mock.patch.dict(os.environ, {"HIVE_BUS_ROLE": "primary"}):
            resp = await sysmod.health(_request(done, status))
        assert resp.status_code == 503, _body(resp)
        assert _body(resp)["detail"] == "reaper task is not running"

    async def test_garbage_env_thresholds_fall_back_safely(self):
        """Unparseable or non-positive thresholds must not 500 or false-503."""
        status = bus_app.init_reaper_status()
        await self._run_passes(self.repo, status, 1)
        for key, bad in (
            ("HIVE_REAPER_STALL_AFTER_S", "bogus"),
            ("HIVE_REAPER_STALL_AFTER_S", "0"),
            ("HIVE_REAPER_STALL_AFTER_S", "-5"),
            ("HIVE_REAPER_MAX_CONSECUTIVE_FAILURES", "bogus"),
            ("HIVE_REAPER_MAX_CONSECUTIVE_FAILURES", "0"),
        ):
            with mock.patch.dict(os.environ, {key: bad}), self._patch_connect():
                out = await sysmod.health(_request(_Running(), status))
            assert isinstance(out, dict) and out["status"] == "healthy", (key, bad, out)
        assert bus_app.reaper_stall_after_s() == 5.0 * bus_app.HEARTBEAT_REAP_INTERVAL
        assert bus_app.reaper_max_consecutive_failures() == 5

    async def test_malformed_last_pass_ts_never_crashes_health(self):
        """A non-numeric last_pass_ts (corrupt state) must 503, never 500."""
        for bad in ("bogus", [1.0], {"ts": 1.0}, float("nan")):
            status = {"last_pass_ts": bad, "steps": {}}
            with self._patch_connect():
                resp = await sysmod.health(_request(_Running(), status))
            assert not isinstance(resp, dict), f"malformed {bad!r} must not read healthy: {resp}"
            assert resp.status_code == 503, (bad, _body(resp))
            body = _body(resp)
            assert body["status"] == "unhealthy", body
            assert "reaper stalled" in body["detail"], body
            # Corrupt timestamps are normalized to None in the block: the
            # probe reports the value it actually judged, not the raw junk.
            assert body["reaper"]["last_pass_ts"] is None, body
            assert body["reaper"]["age_s"] is None, body

    async def test_malformed_step_counts_never_crash_health(self):
        """ENTRY-level corruption: steps IS a dict, but an entry's count is
        non-numeric. Non-numeric consecutive_failures are fail-open (treated
        as 0 for the stall decision, so still 200) while the raw record is
        echoed verbatim in the reaper block — telemetry is reported, not
        rewritten. (Contrast mapping-level corruption below, where steps
        itself is not a dict and normalizes to {}.)"""
        status = bus_app.init_reaper_status()
        status["steps"]["orphans"] = {
            "last_ok_ts": None,
            "last_error": "boom",
            "consecutive_failures": "bogus",
        }
        status["steps"]["ledger"] = {
            "last_ok_ts": None,
            "last_error": None,
            "consecutive_failures": None,
        }
        with self._patch_connect():
            out = await sysmod.health(_request(_Running(), status))
        assert isinstance(out, dict) and out["status"] == "healthy", out
        assert out["reaper"]["steps"]["orphans"]["consecutive_failures"] == "bogus"

    async def test_non_dict_entries_and_steps_never_crash_health(self):
        """ENTRY-VALUE and MAPPING-level corruption: non-dict entry values
        are ignored (streak 0); a non-dict steps mapping normalizes to {}.
        (Contrast the test above, where steps IS a dict and raw entries are
        echoed verbatim — here the mapping itself is unusable, so {}.)"""
        status = bus_app.init_reaper_status()
        status["steps"]["orphans"] = "bogus"
        status["steps"]["ledger"] = 5
        status["steps"]["cache"] = ["x"]
        with self._patch_connect():
            out = await sysmod.health(_request(_Running(), status))
        assert isinstance(out, dict) and out["status"] == "healthy", out
        for bad_steps in (None, "bogus", ["orphans"], 5):
            corrupt = {"last_pass_ts": time.time(), "steps": bad_steps}
            with self._patch_connect():
                out = await sysmod.health(_request(_Running(), corrupt))
            assert isinstance(out, dict) and out["status"] == "healthy", (bad_steps, out)
            assert out["reaper"]["steps"] == {}, (bad_steps, out)
        with self._patch_connect():
            out = await sysmod.health(_request(_Running(), "bogus"))
        assert isinstance(out, dict) and out["status"] == "healthy", out

    async def test_non_string_step_keys_never_crash_health(self):
        """Non-str step keys degrade gracefully: the stall decision reads the
        entry's consecutive_failures count (99 here, so 503 stalled), never
        the key type; the key is str()-coerced only for the detail string."""
        status = bus_app.init_reaper_status()
        status["steps"][5] = {"last_ok_ts": None, "last_error": "x", "consecutive_failures": 99}
        with self._patch_connect():
            resp = await sysmod.health(_request(_Running(), status))
        assert resp.status_code == 503, _body(resp)
        assert "5" in _body(resp)["detail"], _body(resp)

    async def test_infinite_timestamp_is_stalled_not_healthy(self):
        """+inf last_pass_ts is corrupt (never recent) -> 503, never 500."""
        for bad in (float("inf"), float("-inf")):
            status = {"last_pass_ts": bad, "steps": {}}
            with self._patch_connect():
                resp = await sysmod.health(_request(_Running(), status))
            assert resp.status_code == 503, (bad, _body(resp))
            assert "reaper stalled" in _body(resp)["detail"]


if __name__ == "__main__":
    unittest.main()
