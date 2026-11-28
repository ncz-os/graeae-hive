"""Fixtures shared by the control-plane tests."""

from __future__ import annotations

import logging
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from sweep_fixtures import Repo


@pytest.fixture(autouse=True)
def preserve_runner_logger_state():
    """Restore the runner logger's process state after every test.

    ``runner.main()`` runs ``configure_logging()``: the ``hive.cp.runner``
    logger's handlers are REPLACED with a StreamHandler bound to the current
    ``sys.stdout`` (a pytest capture buffer, closed at test end), the level is
    forced to INFO and ``propagate`` is turned OFF. Left in place, that residue
    made every later ``caplog`` read of ``hive.cp.runner`` blind and every
    later log call die in ``--- Logging error --- ValueError: I/O operation on
    closed file`` -- the flake-4 family (host_caps_ledger_log,
    live_warn_once, route_breakers_durable, suite_ledger_refresh: red in
    full-suite order, green standalone). Process state is test-owned (the
    2026-11-14 item-27 env-hygiene rule); the contract is pinned by
    tests/cp/test_logger_state_hygiene_20261114.py.
    """
    logger = logging.getLogger("hive.cp.runner")
    handlers = list(logger.handlers)
    level = logger.level
    propagate = logger.propagate
    try:
        yield
    finally:
        logger.handlers[:] = handlers
        logger.setLevel(level)
        logger.propagate = propagate


@pytest.fixture
def repo(tmp_path: Path) -> Repo:
    """A work clone plus the bare remote the branch sweep operates on."""
    return Repo(tmp_path)


@dataclass
class LoopRunnerDouble:
    """Drives one loop object for one tick and keeps what it recorded.

    A tiny stand-in for the loop runner: a loop exposes ``decide`` and ``act``;
    the runner keeps the decisions ``act()`` returns. No budgets or heartbeats.
    """

    loop: Any
    recorded: list[Any] = field(default_factory=list)

    def tick(self, rows, routes, *, now: float) -> list[Any]:
        decisions = []
        for row in rows:
            decision = self.loop.decide(row, routes, now=now)
            outcome = self.loop.act(decision)
            self.recorded.append((decision, outcome))
            decisions.append(decision)
        return decisions


@pytest.fixture
def loop_runner():
    return LoopRunnerDouble


@pytest.fixture
def memory_db():
    connection = sqlite3.connect(":memory:")
    yield connection
    connection.close()


@pytest.fixture(scope="session")
def engine():
    """The disposition engine (prototype stand-in until hive.cp.disposition lands)."""
    from hive.cp.replay import load_engine

    return load_engine()
