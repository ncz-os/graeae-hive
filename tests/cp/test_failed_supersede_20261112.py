"""Superseded failed attempts are closed with the evidence (2026-11-12).

Live 2026-11-12 15:15Z: 64 failed rows, 48 of them fix-round attempts of 12 parents (11 attempts on one
cix-installer branch, 7 on one graeae-hive branch), parked or asked about one row at a time. The work is on
the branch; an open row of the branch, a newer attempt of the same parent or a cancelled parent says what
happens to it. Pinned here: the three proofs, the exclusions and the tick wiring.
"""

from __future__ import annotations

import asyncio

from hive.cp import failed_supersede as fs
from hive.cp import live_registry, matrix, runner

PARENT = "01a1ca00-a8c6-7f98-aa7a-34fbc8d485db"


def _row(
    job_id, *, status="failed", state="closed", parent=PARENT, branch="hv/kver-guard", kind="build:zeroclaw", **kw
):
    return {
        "job_id": job_id,
        "status": status,
        "state": state,
        "repo": "cix-installer",
        "head_branch": branch,
        "parent_job_id": parent,
        "kind": kind,
        **kw,
    }


def _decide(row, rows, **kw):
    return fs.decision(row, fs.Index(rows), **kw)


def test_older_failed_attempts_of_one_parent_are_superseded_by_the_newest():
    a1, a2, a3 = _row("01a1cc33-0001"), _row("01a1ccb6-0002"), _row("01a1cdb6-0003")
    rows = [_row(PARENT, status="done", state="merged", parent=None), a1, a2, a3]
    for older in (a1, a2):
        out = _decide(older, rows)
        assert out["rule"] == "orphan_failure:superseded:newer_attempt"
        assert out["action"] == "close_with_evidence" and out["tier"] == "automatic"
        assert out["evidence"]["superseded_by"] == "01a1cdb6-0003"
        assert out["evidence"]["close_reason"] == fs.CLOSE_REASON
    # the newest attempt is what is left: it carries the question
    assert _decide(a3, rows) is None


def test_an_open_row_of_the_branch_owns_it_whatever_its_age():
    owner = _row("01a1cbdd-0000", status="done", state="in_review", parent="01a1other")
    failed = _row("01a1cc8b-0001", parent="01a1cbb6-0000")
    out = _decide(failed, [owner, failed])
    assert out["rule"] == "orphan_failure:superseded:open_owner"
    assert out["evidence"]["superseded_by"] == owner["job_id"]
    assert out["evidence"]["superseded_by_state"] == "in_review"


def test_a_merged_or_closed_sibling_is_no_owner():
    merged = _row("01a1cbdd-0000", status="done", state="merged", parent="01a1other")
    closed = _row("01a1cbde-0000", status="cancelled", state="closed", parent="01a1other")
    failed = _row("01a1cc8b-0001", parent="01a1cbb6-0000")
    assert _decide(failed, [merged, closed, failed]) is None


def test_a_cancelled_parent_takes_its_failed_attempts_with_it():
    parent = _row("01a1bf17-b991", status="cancelled", state="closed", parent=None, branch="hv/bk-mn-08")
    failed = _row("01a1cc15-1045", parent="01a1bf17-b991", branch="hv/bk-mn-08")
    out = _decide(failed, [parent, failed])
    assert out["rule"] == "orphan_failure:superseded:parent_closed"
    assert out["evidence"]["superseded_by"] == "01a1bf17-b991"


def test_a_report_row_is_superseded_only_by_a_newer_failed_report_of_the_same_parent():
    r1 = _row("01a1d01c-0001", kind="review:build:zeroclaw")
    r2 = _row("01a1d01f-0002", kind="review:build:zeroclaw")
    build = _row("01a1d020-0003")
    assert _decide(r1, [r1, r2, build])["evidence"]["superseded_by"] == "01a1d01f-0002"
    # a newer BUILD attempt is not a newer report
    assert _decide(r2, [r1, r2, build]) is None


def test_exclusions_lane_b_unpushed_and_non_failed_rows_are_never_closed():
    a1, a2 = _row("01a1cc33-0001"), _row("01a1ccb6-0002")
    assert _decide(a1, [a1, a2], excluded=True) is None
    unpushed = _row("01a1cc33-0001", pushed=False)
    assert _decide(unpushed, [unpushed, a2]) is None
    cancelled = _row("01a1cc33-0001", status="cancelled")
    assert _decide(cancelled, [cancelled, a2]) is None
    nobranch = _row("01a1cc33-0001", branch="")
    assert _decide(nobranch, [nobranch, a2]) is None


def test_the_close_is_a_failed_row_close_the_handler_and_the_matrix_accept():
    assert fs.CLOSE_REASON in live_registry.FAILED_ROW_CLOSE_REASONS
    assert fs.CLOSE_REASON.startswith(live_registry.FAILED_ROW_CLOSE_PREFIX)
    key = matrix.decision_key("disposition", "orphan_failure:superseded:open_owner", "close_with_evidence", "automatic")
    assert matrix.BY_KEY.get(key) is not None


class _Client:
    actor_urn = "urn:agent:test:host:1"

    def __init__(self):
        self.calls = []

    def reclassify(self, job_ids, status, reason, *, fields=None, expected=None, expected_status=None):
        self.calls.append((list(job_ids), status, dict(fields or {})))
        return {"ok": list(job_ids), "not_found": [], "skipped_done": [], "skipped_in_flight": []}


def test_the_handler_cancels_the_superseded_attempt_with_its_evidence():
    a1, a2 = _row("01a1cc33-0001"), _row("01a1ccb6-0002")
    out = _decide(a1, [a1, a2])
    entry = {
        "job_id": a1["job_id"],
        "rule": out["rule"],
        "action": out["action"],
        "outcome": {"evidence": out["evidence"]},
    }
    client = _Client()
    live_registry.handler_for("disposition", "close_with_evidence")(client, entry, a1)
    ((ids, status, fields),) = client.calls
    assert ids == [a1["job_id"]] and status == "cancelled"
    assert fields["failure_reason"] == fs.CLOSE_REASON
    assert fields["closure_evidence"]["superseded_by"] == "01a1ccb6-0002"


def _bus(rows):
    """The tick's bus listing for lifecycle-shaped rows (the failed backlog carries every failed bus row)."""
    return [
        {
            "id": r["job_id"],
            "status": r["status"],
            "repo": r.get("repo"),
            "kind": r.get("kind"),
            "head_branch": r.get("head_branch"),
            "parent_job_id": r.get("parent_job_id"),
            "result": {},
        }
        for r in rows
    ]


def _tick(tmp_path, rows, jobs=None):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            reads = runner.BusReads(_bus(rows) if jobs is None else jobs, default_host_caps_file=False)
            decisions, _reason = await runner.decide_disposition(conn, rows, now=1_800_000_000.0, bus=reads)
            return decisions

    return asyncio.run(scenario())


def test_the_tick_closes_the_superseded_attempts_and_keeps_the_newest(tmp_path, monkeypatch):
    monkeypatch.delenv(runner.FAILED_SUPERSEDE_ENV, raising=False)
    attempts = [_row(f"01a1cc{i:02d}-0000", entered_at=1_799_990_000.0 + i) for i in range(5)]
    rows = [_row(PARENT, status="done", state="merged", parent=None)] + attempts
    decisions = {d["job_id"]: d for d in _tick(tmp_path, rows) if d.get("job_id")}
    closed = sorted(j for j, d in decisions.items() if d["rule"].startswith(fs.RULE_PREFIX))
    assert closed == [a["job_id"] for a in attempts[:-1]]
    for job_id in closed:
        assert decisions[job_id]["outcome"]["evidence"]["superseded_by"] == attempts[-1]["job_id"]
    assert not decisions.get(attempts[-1]["job_id"], {}).get("rule", "").startswith(fs.RULE_PREFIX)


def test_the_tick_stage_has_a_kill_switch_and_a_cap(tmp_path, monkeypatch):
    attempts = [_row(f"01a1cc{i:02d}-0000") for i in range(5)]
    monkeypatch.setenv(runner.FAILED_SUPERSEDE_ENV, "0")
    assert not [d for d in _tick(tmp_path, attempts) if str(d.get("rule") or "").startswith(fs.RULE_PREFIX)]
    monkeypatch.delenv(runner.FAILED_SUPERSEDE_ENV)
    monkeypatch.setenv(runner.FAILED_SUPERSEDE_PER_TICK_ENV, "2")
    assert len([d for d in _tick(tmp_path, attempts) if str(d.get("rule") or "").startswith(fs.RULE_PREFIX)]) == 2


def test_lane_b_rows_are_never_closed_by_the_tick(tmp_path):
    attempts = [{**_row(f"01a1cc{i:02d}-0000"), "repo": "riskyeats"} for i in range(3)]
    assert not [d for d in _tick(tmp_path, attempts) if str(d.get("rule") or "").startswith(fs.RULE_PREFIX)]


def test_the_11_11_backlog_with_the_stage_on_every_row_still_gets_a_disposition(tmp_path, monkeypatch):
    """The recorded 2026-11-11 backlog: the stage closes the older attempts and nothing is left parked silently."""
    import importlib.util
    from pathlib import Path

    spec = importlib.util.spec_from_file_location(
        "failed_backlog_fixture", Path(__file__).parent / "test_failed_backlog_disposition_20261111.py"
    )
    fixture = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fixture)
    monkeypatch.setenv("HIVE_CP_ORPHAN_PER_TICK", "100")
    monkeypatch.setenv("HIVE_CP_REDO_PER_TICK", "100")
    monkeypatch.setenv(runner.FAILED_SUPERSEDE_PER_TICK_ENV, "100")
    rows = [fixture.life_row(j) for j in fixture.JOBS]
    decisions = fixture.by_job(fixture.tick(tmp_path, rows, fixture.JOBS + fixture.parents_of(fixture.JOBS)))
    superseded = [d for d in decisions.values() if d["rule"].startswith(fs.RULE_PREFIX)]
    assert superseded, "the backlog has older attempts of one parent"
    for entry in superseded:
        assert entry["job_id"] not in fixture.LANE_B
        assert entry["outcome"]["evidence"]["superseded_by"]
    silent = [
        j["id"]
        for j in fixture.JOBS
        if j["id"] not in fixture.LANE_B and (j["id"] not in decisions or decisions[j["id"]]["rule"] in fixture.SILENT)
    ]
    assert silent == []


def test_a_bare_report_kind_is_its_own_family():
    assert fs.family("review") == "review"
    assert fs.family("verify:build:zeroclaw") == "verify"
    assert fs.family("build:zeroclaw") == "build"
    owner = _row("01a1cbdd-0000", status="needs-review", state="awaiting_review", parent="01a1other", kind="review")
    failed = _row("01a1cc8b-0001", parent="01a1cbb6-0000")
    assert _decide(failed, [owner, failed]) is None  # a report row never owns a branch


def test_the_tick_closes_only_rows_the_bus_listing_carries_as_failed(tmp_path, monkeypatch):
    """Live 16:00Z (dep-0437): the first tick spent its whole cap on lifecycle copies of purged jobs (not_found)."""
    monkeypatch.delenv(runner.FAILED_SUPERSEDE_ENV, raising=False)
    gone = [_row(f"01a1aa{i:02d}-0000") for i in range(5)]  # old lifecycle copies; the bus purged the jobs
    live = [_row(f"01a1cc{i:02d}-0000") for i in range(3)]
    decisions = _tick(tmp_path, gone + live, jobs=_bus(live))
    closed = sorted(d["job_id"] for d in decisions if str(d.get("rule") or "").startswith(fs.RULE_PREFIX))
    assert closed == [r["job_id"] for r in live[:-1]]
