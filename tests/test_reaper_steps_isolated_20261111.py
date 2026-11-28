"""The reaper pass isolates its steps; a schedule advances before it fires (2026-11-11 audit M2, M1).

M2: one ``try/except print`` wrapped the whole pass, so a failing agent purge
skipped orphan recovery, schedules, the stale cancel and retention until the
next pass -- and for ever while the failure persisted. Every step now runs on
its own and a raising step is logged with its traceback.

M1: ``create_job`` ran before ``mark_schedule_fired``, so a template that
raised fired again on every pass. The clock is advanced and committed first;
``SCHEDULE_DISABLE_AFTER`` consecutive failures disable the schedule and emit
``schedule.disabled``.
"""

from __future__ import annotations

import inspect
import json
import logging
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus  # noqa: E402
from hive.bus import app as bus_app  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402


class _Boom(RuntimeError):
    pass


class _RaisingRepo:
    """Delegates to a real repository; the named method raises."""

    def __init__(self, inner, raising: str):
        self._inner, self._raising = inner, raising
        self.calls: list[str] = []

    def __getattr__(self, name):
        attr = getattr(self._inner, name)
        if not inspect.iscoroutinefunction(attr):
            return attr

        async def _wrapped(*a, **kw):
            self.calls.append(name)
            if name == self._raising:
                raise _Boom(name)
            return await attr(*a, **kw)

        return _wrapped


class _Case(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = str(Path(self.temp.name) / "reaper.db")
        self.repo = SqliteHiveRepository(self.path)
        await self.repo.init(agent_bus.SCHEMA)
        bus_app._schedule_failures.clear()


class ReaperStepsAreIsolated(_Case):
    async def test_a_raising_step_does_not_stop_the_others(self):
        repo = _RaisingRepo(self.repo, "select_orphan_claim_candidates")
        async with self.repo.connection() as db:
            with self.assertLogs("hive.bus.app", level=logging.ERROR) as logs:
                outcome = await bus_app.reaper_pass(db, repo)
        assert outcome["orphans"] is False, outcome
        assert all(v for k, v in outcome.items() if k != "orphans"), outcome
        # the steps after the failure still ran
        for later in (
            "select_due_schedules",
            "stale_cancel_candidates",
            "purge_events_before",
            "select_sweepable_terminal_job_ids",
        ):
            assert later in repo.calls, (later, repo.calls)
        assert any("reaper step orphans failed" in line for line in logs.output), logs.output
        assert any("_Boom" in line for line in logs.output), "the traceback is logged"

    async def test_an_early_failure_still_reaches_retention(self):
        repo = _RaisingRepo(self.repo, "purge_offline_agents")
        async with self.repo.connection() as db:
            with self.assertLogs("hive.bus.app", level=logging.ERROR):
                outcome = await bus_app.reaper_pass(db, repo)
        assert outcome["agents"] is False
        assert outcome["retention"] is True
        assert "select_sweepable_terminal_job_ids" in repo.calls

    def test_every_step_is_named_in_order(self):
        assert [n for n, _ in bus_app.REAPER_STEPS] == [
            "agents",
            "orphans",
            "schedules",
            "stale_cancel",
            "events",
            "messages",
            "cache",
            "retention",
            "ledger",
        ]


class SchedulesAdvanceBeforeFiring(_Case):
    async def _schedule(self, sched_id="s1", interval=600) -> None:
        now = time.time()
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO scheduled_jobs (id, name, created_by_urn, interval_seconds, job_template, enabled, "
                "next_fire_at, fire_count, created_at) VALUES (?, 'nightly', 'urn:agent:human:x:1', ?, ?, 1, ?, 0, ?)",
                (sched_id, interval, json.dumps({"kind": "fix:test", "description": "d"}), now - 1, now - 100),
            )
            await tx.commit()

    async def _row(self, sched_id="s1") -> tuple:
        async with self.repo.connection() as tx:
            async with tx.execute(
                "SELECT enabled, next_fire_at, fire_count FROM scheduled_jobs WHERE id=?", (sched_id,)
            ) as cur:
                return tuple(await cur.fetchone())

    async def _events(self) -> list[str]:
        async with self.repo.connection() as tx:
            async with tx.execute("SELECT kind FROM events ORDER BY id") as cur:
                return [r[0] async for r in cur]

    async def _fire_once(self):
        async with self.repo.connection() as db:
            await bus_app._step_schedules(db, self.repo)

    async def test_a_failing_template_advances_the_clock_and_is_not_refired(self):
        await self._schedule()
        before = time.time()
        with mock.patch.object(bus_app, "create_job", mock.AsyncMock(side_effect=_Boom("template"))):
            with self.assertLogs("hive.bus.app", level=logging.ERROR):
                await self._fire_once()
        enabled, next_at, count = await self._row()
        assert enabled == 1 and count == 1 and next_at >= before + 600 - 1, (enabled, next_at, count)
        # the next pass finds nothing due: the clock moved although the job failed
        with mock.patch.object(bus_app, "create_job", mock.AsyncMock(side_effect=_Boom("template"))) as cj:
            await self._fire_once()
        assert cj.await_count == 0
        assert (await self._events()) == ["schedule.failed"]

    async def test_repeated_failures_disable_the_schedule_with_an_event(self):
        await self._schedule(interval=1)
        with mock.patch.object(bus_app, "create_job", mock.AsyncMock(side_effect=_Boom("template"))):
            for _ in range(bus_app.SCHEDULE_DISABLE_AFTER):
                async with self.repo.connection() as tx:
                    await tx.execute("UPDATE scheduled_jobs SET next_fire_at=? WHERE id='s1'", (time.time() - 1,))
                    await tx.commit()
                with self.assertLogs("hive.bus.app", level=logging.ERROR):
                    await self._fire_once()
        enabled, _next_at, count = await self._row()
        assert enabled == 0, "disabled after repeated failures"
        assert count == bus_app.SCHEDULE_DISABLE_AFTER
        events = await self._events()
        assert events[-1] == "schedule.disabled", events
        assert "s1" not in bus_app._schedule_failures

    async def test_a_success_fires_and_resets_the_failure_count(self):
        await self._schedule()
        bus_app._schedule_failures["s1"] = 2
        with mock.patch.object(bus_app, "create_job", mock.AsyncMock(return_value={"id": "j"})) as cj:
            await self._fire_once()
        assert cj.await_count == 1
        submitted = cj.await_args.args[0]
        assert submitted.submitter_urn == "urn:agent:human:x:1"
        assert (await self._events()) == ["schedule.fired"]
        assert "s1" not in bus_app._schedule_failures
