"""Replay the supplied production rows without bus, git, model or network access."""

import asyncio
import json
from pathlib import Path

import pytest

from hive.cp import bus_client, runner
from hive.cp.disposition import OWNERSHIP, Action, RowFacts, State, Triage, decide

EVIDENCE = Path(__file__).resolve().parents[2] / "docs" / "astra" / "evidence"


def test_every_recorded_row_backfills_with_one_owner_and_time(tmp_path):
    recorded = json.loads((EVIDENCE / "TRIAGE-ROWS-NOW.json").read_text())
    assert len(recorded) == 77

    async def replay():
        async with runner.sqlite_connection(str(tmp_path / "replay.db")) as conn:
            await runner.ensure_schema(conn)
            await runner.backfill_lifecycle(conn, recorded, now=1000)
            cursor = await conn.execute("SELECT job_id, owner, waiting_for, deadline_at FROM lifecycle")
            return await cursor.fetchall()

    rows = asyncio.run(replay())
    assert {r[0] for r in rows} == {r["id"] for r in recorded}
    assert len(rows) == len({r[0] for r in rows})
    for job, owner, waiting, deadline in rows:
        assert owner, job
        assert waiting, job
        assert deadline is not None, job


@pytest.mark.parametrize("state", list(State))
def test_no_unknown_row_waits_past_its_owner_deadline(state):
    _, timeout = OWNERSHIP[state]
    result = decide(RowFacts("recorded-job", state, Triage.UNKNOWN, age_min=timeout + 1))
    assert result.owner
    assert result.waiting_for
    if state not in {State.CLOSED, State.DEPLOYED, State.NEEDS_HUMAN}:
        assert result.action is not Action.WAIT


def test_recorded_lane_b_rows_stay_excluded():
    rows = json.loads((EVIDENCE / "TRIAGE-ROWS-NOW.json").read_text())
    excluded = [r for r in rows if r.get("project") in {"riskyeats", "etlantis", "calliope"}]
    assert excluded
    assert all(bus_client.exclusion_reason(r) == bus_client.LANE_B_REASON for r in excluded)
