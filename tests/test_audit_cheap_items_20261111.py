"""Cheap audit items, 2026-11-11: L1 one retention default, L2 no dead ledger methods, L4 no dead env read."""

from __future__ import annotations

import os
import re
from pathlib import Path
from unittest import mock

from hive.bus import app as bus_app
from hive.bus import capacity
from hive.bus.routers import cp_overview
from hive.core import config

ROOT = Path(__file__).resolve().parents[1]


def test_settings_and_reaper_share_the_retention_defaults():
    with mock.patch.dict(os.environ, {}, clear=False):
        os.environ.pop("RETAIN_DONE_JOBS_DAYS", None)
        os.environ.pop("RETAIN_TEST_JOBS_DAYS", None)
        settings = config.Settings.from_env() if hasattr(config.Settings, "from_env") else config.get_settings()
    assert settings.retain_done_jobs_days == config.DEFAULT_RETAIN_DONE_JOBS_DAYS == 7
    assert settings.retain_test_jobs_days == config.DEFAULT_RETAIN_TEST_JOBS_DAYS == 1
    assert float(config.DEFAULT_RETAIN_DONE_JOBS_DAYS) == bus_app.RETAIN_DONE_JOBS_DAYS
    assert float(config.DEFAULT_RETAIN_TEST_JOBS_DAYS) == bus_app.RETAIN_TEST_JOBS_DAYS


def test_the_ledger_exposes_headroom_and_idempotent_lease_operations():
    ledger = capacity.CapacityLedger()
    for dead in ("record_usage", "mark_limited", "reset_window"):
        assert not hasattr(ledger, dead), dead
    assert callable(ledger.headroom) and callable(ledger.register)
    assert callable(ledger.acquire) and callable(ledger.release)


def test_cp_overview_reads_no_unused_cache_env():
    assert not hasattr(cp_overview, "CACHE_SEC")
    src = (ROOT / "hive" / "bus" / "routers" / "cp_overview.py").read_text()
    assert "HIVE_CP_OVERVIEW_CACHE_S" not in src
    assert re.search(r"hive\.bus\.swr\.TTL_SEC", src)
