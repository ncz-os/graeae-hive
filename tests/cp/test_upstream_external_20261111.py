"""External PRs (filed outside the Hive) are recorded in the upstream module (2026-11-11)."""

import asyncio
import os
import tempfile
from unittest import mock

from hive.bus.routers import upstream as up
from hive.bus.schemas import UpstreamRequest
from hive.cp import upstream


def test_an_external_pr_is_recorded_under_its_repo_and_number():
    with (
        tempfile.TemporaryDirectory() as td,
        mock.patch.dict(os.environ, {"HIVE_CP_STORE": "file", "HIVE_CP_DB": os.path.join(td, "cp.db")}),
    ):
        req = UpstreamRequest(
            job_id="",
            url="https://github.com/zeroclaw-labs/zeroclaw/pull/12220",
            repo="zeroclaw-labs/zeroclaw",
            number=12220,
        )
        out = asyncio.run(up.record_external_upstream(req, actor="urn:agent:test:h:1"))
        assert out["job_id"] == "external:zeroclaw-labs/zeroclaw#12220" and out["external"] is True

        async def rows():
            from hive.cp.store import cp_connection

            async with cp_connection() as conn:
                return await upstream.all_rows(conn)

        listed = asyncio.run(rows())
        assert [r["job_id"] for r in listed] == ["external:zeroclaw-labs/zeroclaw#12220"]
