"""The bus job-row retention planner runs as a control-plane loop (DOCTOR-RETIREMENT.md row 19, 2026-11-11).

The doctor's ``run_retention_sweep`` (cap-based terminal-row purge with a
snapshot and an invariant) ran nowhere once zc-doctor was retired; the bus
reaper's own sweep is age-only, takes no snapshot and checks no invariant.
These tests pin the move to ``hive/cp/bus_retention.py``: the doctor's planner
and protections unchanged, a bounded batch per decision, dry-run evidence in
the decision, the re-read and snapshot before the purge, one purge contract,
and the recount invariant.
"""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

from hive.cp import bus_client, bus_retention, gates, live_registry, loops, runner

NOW = 1_800_000_000.0
DAY = 86400.0


def _row(job_id, status="cancelled", *, age=2 * DAY, kind="build:zeroclaw", **extra):
    return {"id": job_id, "kind": kind, "status": status, "ended_at": NOW - age, "repo": "graeae-hive", **extra}


class Bus:
    """The bus's read seam (``list_jobs``) and the purge route, over an in-memory job table."""

    def __init__(self, rows, *, truncate=(), purge_hook=None):
        self.rows = {r["id"]: dict(r) for r in rows}
        self.truncate = set(truncate)
        self.purges = []
        self.purge_hook = purge_hook

    def list_jobs(self, path):
        parsed = urlparse(path)
        if parsed.path.startswith("/v1/jobs/"):
            job_id = parsed.path.rsplit("/", 1)[-1]
            if job_id not in self.rows:
                raise bus_client.BusCallError(f"HTTP 404 {path}", status=404)
            return dict(self.rows[job_id])
        status = parse_qs(parsed.query)["status"][0]
        jobs = [dict(r) for r in self.rows.values() if r["status"] == status]
        total = len(jobs) + (5 if status in self.truncate else 0)
        return {"jobs": jobs, "total": total, "count": len(jobs)}

    def get(self, path):
        try:
            return self.list_jobs(path)
        except bus_client.BusCallError as exc:
            if exc.status == 404:
                return None
            raise

    def purge_jobs(self, job_ids, reason):
        if self.purge_hook:
            self.purge_hook(job_ids)
        self.purges.append((list(job_ids), reason))
        deleted = [j for j in job_ids if j in self.rows and self.rows[j]["status"] in ("failed", "cancelled", "done")]
        for job_id in deleted:
            del self.rows[job_id]
        return {"deleted": len(deleted), "matched_ids": deleted}


@pytest.fixture(autouse=True)
def _env(monkeypatch, tmp_path):
    for name in (
        bus_retention.MODE_ENV,
        bus_retention.MAX_PER_TICK_ENV,
        "RETENTION_MAX_FAILED",
        "RETENTION_MAX_CANCELLED",
        "RETENTION_MAX_REPORT",
        "RETENTION_DEAD_TTL_SEC",
        "RETENTION_TRIAGE_TTL_SEC",
        "RETENTION_MIN_AGE_S",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HIVE_RETENTION_DIR", str(tmp_path / "retention"))
    # caps the tests can exceed with a handful of rows; the TTL is far away so only the CAP purges
    monkeypatch.setenv("RETENTION_MAX_CANCELLED", "2")
    monkeypatch.setenv("RETENTION_DEAD_TTL_SEC", str(30 * DAY))
    monkeypatch.setattr(bus_retention.time, "time", lambda: NOW)


def _decide(bus):
    return asyncio.run(bus_retention.decide(None, [], now=NOW, get=bus.get))


def _plan_entry(entries):
    found = [e for e in entries if e["action"] == bus_retention.ACT_PURGE]
    return found[0] if found else None


# -- decide: the doctor's planner, bounded, with its evidence ---------------------


def test_the_plan_purges_the_oldest_rows_over_a_class_cap_and_records_why():
    bus = Bus([_row(f"c{i}", age=(2 + i) * DAY) for i in range(5)])
    entries, skip = _decide(bus)
    assert skip is None
    summary = entries[0]
    assert summary["rule"] == bus_retention.RULE_SUMMARY and summary["action"] == "decided"
    assert summary["outcome"]["classes"]["cancelled"]["total"] == 5
    assert summary["outcome"]["planned"] == 3
    plan = _plan_entry(entries)
    # the three OLDEST go, the cap of two stays
    assert plan["inputs"]["purge_ids"] == ["c4", "c3", "c2"]
    assert set(plan["inputs"]["reasons"].values()) == {"cap-cancelled"}
    assert plan["tier"] == "automatic"
    assert plan["job_id"].startswith("bus_retention:")


def test_the_doctor_protections_hold_in_the_plan():
    rows = [_row(f"c{i}", age=(10 + i) * DAY) for i in range(3)]
    rows += [
        _row("laneb", repo="riskyeats", age=40 * DAY),
        _row("dlq", status="dead-letter", age=40 * DAY),
        _row("young", age=0.5 * DAY),
        _row("parent", age=40 * DAY),
        _row("child", status="queued", age=0, parent_job_id="parent"),
        _row("dep", age=40 * DAY),
        _row("waiter", status="needs-review", age=0, depends_on=json.dumps(["dep"])),
    ]
    entries, _ = _decide(Bus(rows))
    plan = _plan_entry(entries)
    ids = set(plan["inputs"]["purge_ids"])
    assert not ids & {"laneb", "dlq", "young", "parent", "dep", "child", "waiter"}
    protected = entries[0]["outcome"]["protected"]
    assert protected["lane-b"] == 1 and protected["dead-letter"] == 1 and protected["min-age"] == 1
    assert protected["open-reference"] == 2


def test_one_decision_carries_at_most_the_per_tick_cap(monkeypatch):
    monkeypatch.setenv(bus_retention.MAX_PER_TICK_ENV, "2")
    entries, _ = _decide(Bus([_row(f"c{i}", age=(2 + i) * DAY) for i in range(8)]))
    plan = _plan_entry(entries)
    assert plan["inputs"]["purge_ids"] == ["c7", "c6"]
    assert plan["inputs"]["planned_total"] == 6
    assert entries[0]["outcome"]["batch"] == 2


def test_a_zero_or_junk_cap_plans_but_purges_nothing(monkeypatch):
    for value in ("0", "lots", "-3"):
        monkeypatch.setenv(bus_retention.MAX_PER_TICK_ENV, value)
        entries, _ = _decide(Bus([_row(f"c{i}") for i in range(5)]))
        assert _plan_entry(entries) is None
        assert entries[0]["outcome"]["planned"] == 3  # the evidence is still recorded


def test_nothing_over_cap_is_a_summary_with_the_invariant_and_no_action():
    entries, _ = _decide(Bus([_row("c1"), _row("c2")]))
    assert [e["action"] for e in entries] == ["decided"]
    assert entries[0]["outcome"]["plan_invariant"] is True


def test_a_truncated_open_listing_never_plans():
    entries, skip = _decide(Bus([_row(f"c{i}") for i in range(5)], truncate={"queued"}))
    assert entries == [] and "incomplete listing" in skip and "queued" in skip


def test_the_kill_switch_and_a_missing_reader_plan_nothing(monkeypatch):
    assert asyncio.run(bus_retention.decide(None, [], now=NOW, get=None))[0] == []
    monkeypatch.setenv(bus_retention.MODE_ENV, "off")
    entries, skip = _decide(Bus([_row(f"c{i}") for i in range(5)]))
    assert entries == [] and "kill switch" in skip


def test_the_batch_key_names_the_batch():
    assert bus_retention._batch_key(["a", "b"]) == bus_retention._batch_key(["b", "a"])
    assert bus_retention._batch_key(["a", "b"]) != bus_retention._batch_key(["a", "c"])


# -- live: re-read, snapshot, purge, recount ----------------------------------------


def _entry_for(bus):
    entries, _ = _decide(bus)
    return _plan_entry(entries)


def test_a_live_purge_snapshots_first_then_purges_by_explicit_id_and_checks_the_invariant(tmp_path):
    seen = {}

    def hook(ids):
        # the snapshot exists BEFORE the purge call
        files = list((tmp_path / "retention").glob("*.jsonl"))
        seen["files"] = files
        seen["lines"] = files[0].read_text().splitlines() if files else []

    bus = Bus([_row(f"c{i}", age=(2 + i) * DAY) for i in range(5)], purge_hook=hook)
    entry = _entry_for(bus)
    out = bus_retention.purge_terminal_rows(bus, entry, {})
    assert out["removed"] == 3
    assert bus.purges == [(["c4", "c3", "c2"], bus_retention.PURGE_REASON)]
    assert len(seen["files"]) == 1
    header, *rows = [json.loads(line) for line in seen["lines"]]
    assert header["count"] == 3 and [r["id"] for r in rows] == ["c4", "c3", "c2"]
    assert rows[0]["reason"] == "cap-cancelled"
    evidence = out["evidence"]
    assert evidence["snapshot_file"] == str(seen["files"][0])
    # the autouse ``_env`` fixture points HIVE_RETENTION_DIR at THIS test's tmp_path (pytest hands
    # every fixture of one test the same tmp_path): the snapshot never leaves it (review 2026-11-11)
    assert os.environ["HIVE_RETENTION_DIR"] == str(tmp_path / "retention")
    assert Path(evidence["snapshot_file"]).parent == tmp_path / "retention"
    assert evidence["invariant_satisfied"] is True and evidence["remaining_over_cap"] == 0
    assert sorted(bus.rows) == ["c0", "c1"]


def test_rows_that_moved_since_the_plan_are_rechecked_and_left_alone():
    bus = Bus([_row(f"c{i}", age=(2 + i) * DAY) for i in range(6)])
    entry = _entry_for(bus)
    assert entry["inputs"]["purge_ids"] == ["c5", "c4", "c3", "c2"]
    del bus.rows["c5"]  # gone
    bus.rows["c4"]["status"] = "dead-letter"  # dead-lettered since
    bus.rows["new-child"] = _row("new-child", status="queued", age=0, parent_job_id="c3")  # referenced since
    out = bus_retention.purge_terminal_rows(bus, entry, {})
    assert bus.purges == [(["c2"], bus_retention.PURGE_REASON)]
    assert out["evidence"]["rechecked_protected"] == {"gone": 1, "dead-letter": 1, "open-reference": 1}
    assert out["removed"] == 1


def test_no_snapshot_no_purge(monkeypatch, tmp_path):
    blocker = tmp_path / "not-a-dir"
    blocker.write_text("x")
    monkeypatch.setenv("HIVE_RETENTION_DIR", str(blocker))
    bus = Bus([_row(f"c{i}", age=(2 + i) * DAY) for i in range(5)])
    entry = _entry_for(bus)
    with pytest.raises(live_registry.Refused, match="retention_snapshot_failed"):
        bus_retention.purge_terminal_rows(bus, entry, {})
    assert bus.purges == [] and len(bus.rows) == 5


def test_a_truncated_open_listing_refuses_the_live_purge():
    bus = Bus([_row(f"c{i}", age=(2 + i) * DAY) for i in range(5)])
    entry = _entry_for(bus)
    bus.truncate = {"running"}
    with pytest.raises(live_registry.Refused, match="retention_incomplete_listing"):
        bus_retention.purge_terminal_rows(bus, entry, {})
    assert bus.purges == []


def test_the_env_only_restricts_the_live_purge(monkeypatch):
    bus = Bus([_row(f"c{i}", age=(2 + i) * DAY) for i in range(5)])
    entry = _entry_for(bus)
    monkeypatch.setenv(bus_retention.MODE_ENV, "dry_run")
    with pytest.raises(live_registry.Refused, match="kill_switch:dry_run"):
        bus_retention.purge_terminal_rows(bus, entry, {})
    monkeypatch.setenv(bus_retention.MAX_PER_TICK_ENV, "0")
    monkeypatch.delenv(bus_retention.MODE_ENV)
    with pytest.raises(live_registry.Refused, match="retention_cap_zero"):
        bus_retention.purge_terminal_rows(bus, entry, {})
    assert bus.purges == []


def test_a_malformed_decision_is_refused():
    for junk in ({}, {"inputs": None}, {"inputs": {"purge_ids": []}}, {"inputs": {"purge_ids": ["", "  "]}}):
        with pytest.raises(live_registry.Refused, match="retention_malformed_decision"):
            bus_retention.purge_terminal_rows(Bus([]), junk, {})


def test_the_live_purge_trims_a_hand_written_batch_to_the_cap(monkeypatch):
    bus = Bus([_row(f"c{i}", age=(2 + i) * DAY) for i in range(5)])
    entry = _entry_for(bus)
    monkeypatch.setenv(bus_retention.MAX_PER_TICK_ENV, "1")
    bus_retention.purge_terminal_rows(bus, entry, {})
    assert bus.purges == [(["c4"], bus_retention.PURGE_REASON)]


# -- the contract and the wiring -------------------------------------------------------


def test_the_retention_purge_contract_is_explicit_ids_and_terminal_statuses_only():
    path, body = gates.purge_request("retention_purge", ["a", "b"], "why")
    assert path == "/v1/jobs/purge"
    assert body == {"ids": ["a", "b"], "statuses": ["failed", "cancelled", "done"], "reason": "why"}
    assert "dead-letter" not in body["statuses"]
    result = gates.purge_result("retention_purge", {"deleted": 1, "matched_ids": ["a"]}, ["a", "b"])
    assert result == {"removed": 1, "skipped": ["b"], "partial": True, "attributed": False}
    # the cancel_failed intent reads the same route shape, unchanged
    assert gates.purge_result("cancel_failed", {"deleted": 2, "matched_ids": ["a", "b"]}, ["a", "b"])["removed"] == 2


def test_the_http_client_sends_the_contract():
    sent = []

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return b'{"deleted": 1, "matched_ids": ["a"]}'

    def opener(request, timeout):
        sent.append((request.full_url, json.loads(request.data)))
        return Response()

    client = bus_client.HttpBusClient("http://bus", "urn:agent:test:actor", opener=opener)
    assert client.purge_jobs(["a"], "cp-bus-retention")["deleted"] == 1
    assert sent == [
        (
            "http://bus/v1/jobs/purge",
            {"ids": ["a"], "statuses": ["failed", "cancelled", "done"], "reason": "cp-bus-retention"},
        )
    ]


def test_the_loop_is_known_decided_and_inert_until_allow_listed():
    assert "bus_retention" in loops.KNOWN_LOOPS
    assert runner.DECIDERS["bus_retention"] is bus_retention.decide
    assert live_registry.handler_for("bus_retention", bus_retention.ACT_PURGE) is not None
    assert not bus_client.loop_allows(bus_retention.ACT_PURGE, {}, loop="bus_retention")
    allowed = {"HIVE_CP_LIVE_ACTIONS_BUS_RETENTION": "purge_terminal_rows"}
    assert bus_client.loop_allows(bus_retention.ACT_PURGE, allowed, loop="bus_retention")
    # the disposition loop's un-suffixed list never enables it
    assert not bus_client.loop_allows(
        bus_retention.ACT_PURGE, {"HIVE_CP_LIVE_ACTIONS": "purge_terminal_rows"}, loop="bus_retention"
    )


def test_the_snapshot_dir_is_the_doctors(monkeypatch, tmp_path):
    monkeypatch.setenv("HIVE_RETENTION_DIR", str(tmp_path / "x"))
    from hive.workers import retention

    assert retention.default_snapshot_dir() == Path(os.environ["HIVE_RETENTION_DIR"])
