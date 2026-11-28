"""The doctor component of ``GET /v1/hive/status`` is retired (2026-11-11 audit H7/M25).

The route still matched ``urn:agent:doctor:*`` agents and derived a badge for a
daemon that no longer runs (docs/control-plane/DOCTOR-RETIREMENT.md). It now
serves ``{"retired": true}``; the dashboard's doctor card code is gone.
"""

from __future__ import annotations

import os
import re
import tempfile
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus  # noqa: E402
from hive.bus.routers import live_status as live_router  # noqa: E402
from hive.core import live_status  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]


class StatusServesRetired(unittest.IsolatedAsyncioTestCase):
    async def test_doctor_and_merge_pass_are_served_as_retired(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        repo = SqliteHiveRepository(str(Path(temp.name) / "s.db"))
        await repo.init(agent_bus.SCHEMA)
        with (
            mock.patch.object(live_router, "hive_repo", lambda: repo),
            mock.patch.object(live_router, "build_lanes", mock.AsyncMock(return_value={})),
        ):
            body = await live_router.build_status(now=1_700_000_000.0)
        assert body["doctor"] == {"retired": True}
        assert body["doctor"] == live_status.DOCTOR_RETIRED
        # the fleet-ops merge pass is retired too (2026-11-25): the merge train merges
        assert body["merge_pass"] == live_status.MERGE_PASS_RETIRED
        assert body["merge_pass"]["retired"] is True

    def test_the_core_has_no_doctor_view(self):
        for name in ("doctor_view", "is_doctor_agent", "doctor_badge_for_phase", "DOCTOR_BADGES"):
            assert not hasattr(live_status, name), name
        assert live_status.DOCTOR_KEY == "doctor_activity", "an old heartbeat may still carry the key"

    def test_dashboard_has_no_doctor_card_code(self):
        js = (ROOT / "static" / "dashboard.js").read_text()
        # the doctor (2026-11-08) and the fleet-ops merge pass (2026-11-25) are both retired
        for dead in ("renderDoctorCard", "doctorSummary", "LS_DOCTOR_BADGES", "doctor-card", "LS_MERGE_BADGES", "st.merge_pass"):
            assert dead not in js, dead
        assert re.search(r"/v1/hive/status serves both as\s*\n//\s*\{\"retired\": true\}", js)

    def test_docs_say_retired(self):
        doc = (ROOT / "docs" / "DOCTOR_STATUS.md").read_text()
        assert '"doctor": {"retired": true}' in doc
        assert "Retired 2026-11-11" in doc
