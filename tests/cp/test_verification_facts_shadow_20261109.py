"""A dead newest verify child must not erase an older measurement at the same head.

INBOX 2026-11-09 15:00Z: verify jobs run and land at the approved head, but the
facts pipeline dropped the measurement -- a newer cancelled/failed child
shadowed the done children that measured the head, and a stale second
``verification_history`` call re-recorded the facts at the row's old result
head -- so the auto-lane gate stayed ``not_verified_at_head`` while the
verifier's ledger said ``verified_once`` and waited.  2026-11-09.
"""

from __future__ import annotations

import asyncio

from hive.cp import runner
from hive.cp.merge_lanes import Lane
from tests.cp.test_live_verifier_20261105 import HEAD, NOW, _child, _row

#: the branch tip the row's head moved to (the head the merge will land)
TIP = "b" * 40
#: the head the row originally delivered, superseded by TIP on the branch
STALE = "c" * 40


def test_dead_newest_child_does_not_hide_measurement():
    children = [
        _child(
            id="v1",
            status="done",
            started_at=5.0,
            result={"head_sha": HEAD, "tests_base": {"passed": 10}, "tests_head": {"passed": 10}},
        ),
        _child(id="v2", status="cancelled", started_at=10.0, result={}),
    ]
    facts = runner.verification_history(_row(), children, None, head=HEAD)
    assert facts.get("verified_head") == HEAD
    assert not facts.get("verification_failed")
    assert facts.get("verification_open") is False
    assert facts.get("verification_child") == "v1"


def test_cancelled_only_child_still_reports_failed():
    facts = runner.verification_history(
        _row(), [_child(id="v1", status="cancelled", started_at=10.0, result={})], None, head=HEAD
    )
    assert facts.get("verified_head") is None
    assert facts.get("verification_failed") is True


def test_running_newest_child_keeps_measurement_and_open():
    children = [
        _child(id="v1", status="done", started_at=5.0, result={"head_sha": HEAD}),
        _child(id="v2", status="running", started_at=10.0, result={}),
    ]
    facts = runner.verification_history(_row(), children, None, head=HEAD)
    assert facts.get("verified_head") == HEAD
    assert facts.get("verification_open") is True


def test_backfill_records_the_tip_measurement_not_the_stale_head(tmp_path, monkeypatch):
    """The row delivered STALE; the branch moved to TIP and the tip was measured.

    The backfill judges the row at the tip (its own "one head for every loop"
    rule) and must record the tip's measurement -- never re-record facts at the
    row's old result head.
    """

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            async def _load_lanes(_c):
                return {"graeae-hive": Lane(name="graeae-hive", target="main", targets=("main",))}

            monkeypatch.setattr(runner, "_load_lanes", _load_lanes)
            monkeypatch.setattr(
                runner,
                "_delivered_unmerged_sync",
                lambda checks, _now: {key: (True, TIP) for key in checks},
            )
            row = _row(
                status="done",
                kind="build:zeroclaw",
                head_sha=STALE,
                result={"head_sha": STALE, "base_sha": "d" * 40, "commits": [{"sha": "e" * 40}]},
            )
            children = [
                _child(
                    id="v1",
                    status="done",
                    started_at=5.0,
                    result={"head_sha": STALE, "tests_base": {"passed": 8}, "tests_head": {"passed": 8}},
                ),
                # dispatched for the delivered head (its brief names STALE) but
                # landed on the moved tip -- the measurement the merge needs
                _child(
                    id="v2",
                    status="done",
                    started_at=10.0,
                    result={"head_sha": TIP, "tests_base": {"passed": 9}, "tests_head": {"passed": 9}},
                ),
            ]
            await runner.backfill_lifecycle(conn, [row, *children], now=NOW)
            await conn.commit()
            rows = await runner.lifecycle_rows(conn)
            return next(r for r in rows if r["job_id"] == "j1")

    facts = asyncio.run(work())
    assert facts.get("delivered_head") == TIP
    assert facts.get("verified_head") == TIP
    assert facts.get("verification_head") == TIP


def test_backfill_keeps_measurement_shadowed_by_dead_child(tmp_path, monkeypatch):
    """The live 01a1bf2b (FB1112) shape: two done children measured the head,
    a newer cancelled child shadowed them out of the facts."""

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            async def _load_lanes(_c):
                return {}

            monkeypatch.setattr(runner, "_load_lanes", _load_lanes)
            row = _row(
                status="done",
                kind="build:zeroclaw",
                head_sha=HEAD,
                result={"head_sha": HEAD, "base_sha": "d" * 40, "commits": [{"sha": "e" * 40}]},
            )
            children = [
                _child(
                    id="v1",
                    status="done",
                    started_at=5.0,
                    result={"head_sha": HEAD, "tests_base": {"passed": 8}, "tests_head": {"passed": 8}},
                ),
                _child(
                    id="v2",
                    status="done",
                    started_at=7.0,
                    result={"head_sha": HEAD, "tests_base": {"passed": 10}, "tests_head": {"passed": 10}},
                ),
                _child(id="v3", status="cancelled", started_at=10.0, result={}),
            ]
            await runner.backfill_lifecycle(conn, [row, *children], now=NOW)
            await conn.commit()
            rows = await runner.lifecycle_rows(conn)
            return next(r for r in rows if r["job_id"] == "j1")

    facts = asyncio.run(work())
    assert facts.get("verified_head") == HEAD
    assert facts.get("verification_child") == "v2"
    assert not facts.get("verification_failed")
