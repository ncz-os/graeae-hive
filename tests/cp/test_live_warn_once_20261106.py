"""The "live not enabled" fallback is a STATE, and its log says it once.

Live 2026-11-06: ``journalctl -u hive-cp-runner --since -3h`` held **168**
identical lines — 168 warnings in three hours, one per tick:

    WARNING loop pool_manager: live not enabled; running as dry_run

The fallback is not an event: the loop is live in ``loop_control`` and its
action allow-list is not configured, so every tick runs it as ``dry_run`` and
already says so in the report (``entry["live_not_enabled"] is True``). The log
line belongs to the transition, not to each tick, or it buries the warnings that
are events.
"""

from __future__ import annotations

import logging

import pytest
from test_live_executor_20261105 import FakeBus, _set_mode, _tick, bus_rows
from test_live_executor_20261105 import db as _outer_db

from hive.cp import runner

NOW = 1_800_000_000.0


@pytest.fixture
def db(tmp_path):
    """The same control-plane store the live-executor tests use."""
    return _outer_db.__wrapped__(tmp_path)


@pytest.fixture(autouse=True)
def _clean_once_set(monkeypatch):
    """The once-per-process set is process state: start each test without it."""
    monkeypatch.setattr(runner, "_LIVE_NOT_ENABLED_LOGGED", set(), raising=False)


def _warnings(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records if "live not enabled" in r.getMessage()]


def test_the_fallback_is_logged_once_but_reported_every_tick(db, caplog):
    _set_mode(db, "pool_manager", "live", budget=10)

    with caplog.at_level(logging.WARNING, logger="hive.cp.runner"):
        with FakeBus(bus_rows()) as bus:
            first = _tick(db, bus.url, None)
        with FakeBus(bus_rows()) as bus:
            second = _tick(db, bus.url, None)

    warnings = [line for line in _warnings(caplog) if "pool_manager" in line]
    assert len(warnings) == 1, f"one warning per process, not per tick: {warnings}"
    # the fact stays in the report, every tick
    assert first["loops"]["pool_manager"]["live_not_enabled"] is True
    assert second["loops"]["pool_manager"]["live_not_enabled"] is True
