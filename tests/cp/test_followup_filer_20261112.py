"""HCP-09 (PARTIAL -> done): a live filer for the review-cap follow-up issue.

The convergence rule (``hive.cp.reviewer.review_convergence``) and the
disposition engine (``hive.cp.disposition.Action.ACCEPT_LOW_FINDINGS``) both
decide ``merge_with_follow_up_issue`` when <=medium findings survive the
review cap -- but no loop had a handler for it, so the decision was recorded
every tick and could never happen (``action_not_allowed``).

This file pins the wiring: the action is visible to the coverage scanner, both
loops own a live handler for it, and the handler files one ``followup:<kind>``
bus job per residual finding (the retired doctor's ``followup:`` row shape),
exactly once per (job, finding, head).
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import action_coverage, bus_client, live_followup, live_registry, reviewer


def _inputs(**over):
    base = {
        "delivered_head": "a" * 40,
        "verdict_head": "a" * 40,
        "follow_up": [{"severity": "low", "location": "x.py", "title": "typo"}],
        "repo": "graeae-hive",
        "head_branch": "hv/feature",
    }
    base.update(over)
    return base


def _entry(action=reviewer.ACT_ACCEPT_LOW_FINDINGS, **over):
    entry = {"job_id": "01a1f00d", "loop": "reviewer", "action": action, "inputs": _inputs()}
    entry.update(over)
    return entry


def _row(**over):
    row = {"job_id": "01a1f00d", "kind": "build:zeroclaw", "repo": "graeae-hive", "head_branch": "hv/feature"}
    row.update(over)
    return row


class _Client:
    actor_urn = "urn:agent:zeroclaw:host:session"

    def __init__(self, *, fail_with=None, children=None):
        self.calls: list[dict] = []
        self.fail_with = fail_with
        self.children = children

    def submit_job(self, spec):
        if self.fail_with is not None:
            raise self.fail_with(spec)
        self.calls.append(spec)
        return {"id": f"child-{len(self.calls)}"}

    def list_jobs(self, path):
        return {"rows": list(self.children or [])}


def _finding(severity, title="t"):
    return {"severity": severity, "location": "x.py", "title": title}


# ---- the gap itself ---------------------------------------------------------


def test_the_coverage_scanner_sees_the_follow_up_action():
    emitted = action_coverage.emitted_actions(["reviewer"])
    assert reviewer.ACT_ACCEPT_LOW_FINDINGS in emitted["reviewer"], (
        "the convergence action passes through a variable, so the scanner must "
        "read it from the dynamic source or the guard stays blind to it"
    )


def test_both_loops_own_a_live_handler_for_the_follow_up_action():
    assert live_registry.handler_for("reviewer", reviewer.ACT_ACCEPT_LOW_FINDINGS) is live_followup.file_follow_up
    assert live_registry.handler_for("disposition", reviewer.ACT_ACCEPT_LOW_FINDINGS) is live_followup.file_follow_up


def test_the_follow_up_action_is_not_an_unlisted_gap():
    assert ("reviewer", reviewer.ACT_ACCEPT_LOW_FINDINGS) not in action_coverage.gaps(action_coverage.emitted_actions())


def test_the_disposition_engine_answer_is_no_longer_handed_off():
    """The engine's MERGE_TRAIN-owned at-cap answer is now executable in place.

    Before the handler existed ``handed_to_another_loop`` suppressed the
    disposition entry every tick; with the disposition registration the entry
    is recorded and the executor runs it.
    """
    from hive.cp import disposition as engine
    from hive.cp import runner

    answer = engine.Disposition(
        "r", engine.Loop.MERGE_TRAIN, engine.Action.ACCEPT_LOW_FINDINGS, engine.Tier.AUTO, "merge lane", 0, "cap"
    )
    assert not runner.handed_to_another_loop(engine, answer)


# ---- the handler -------------------------------------------------------------


def test_the_handler_files_one_follow_up_job_per_finding():
    client = _Client()
    out = asyncio.run(
        live_followup.file_follow_up(
            client,
            _entry(inputs=_inputs(follow_up=[_finding("low", "a"), _finding("medium", "b")])),
            _row(),
        )
    )
    assert len(client.calls) == 2
    assert all(spec["parent_job_id"] == "01a1f00d" for spec in client.calls)
    assert all("followup:" in spec["kind"] for spec in client.calls)
    assert out["follow_up_submitted"] == 2


def test_the_handler_skips_above_medium_and_refuses_when_nothing_is_filable():
    client = _Client()
    out = asyncio.run(
        live_followup.file_follow_up(
            client,
            _entry(inputs=_inputs(follow_up=[_finding("low", "a"), _finding("high", "b")])),
            _row(),
        )
    )
    assert len(client.calls) == 1
    assert out["follow_up_submitted"] == 1 and out["follow_up_skipped"] == 1
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(
            live_followup.file_follow_up(client, _entry(inputs=_inputs(follow_up=[_finding("high", "b")])), _row())
        )
    assert "high" in str(exc.value)


def test_the_handler_skips_a_finding_with_no_severity():
    client = _Client()
    out = asyncio.run(
        live_followup.file_follow_up(
            client,
            _entry(inputs=_inputs(follow_up=[_finding("low", "a"), {"location": "y.py", "title": "bare"}])),
            _row(),
        )
    )
    assert len(client.calls) == 1
    assert out["follow_up_submitted"] == 1 and out["follow_up_skipped"] == 1


def test_the_handler_refuses_lane_b_without_a_call():
    client = _Client()
    with pytest.raises(live_registry.Refused):
        asyncio.run(live_followup.file_follow_up(client, _entry(), _row(repo="riskyeats")))
    assert client.calls == []


def test_the_handler_refuses_without_findings():
    client = _Client()
    with pytest.raises(live_registry.Refused):
        asyncio.run(live_followup.file_follow_up(client, _entry(inputs=_inputs(follow_up=[])), _row()))


def test_the_handler_refuses_a_report_row_and_a_follow_up_row():
    for kind in ("review:child", "verify:build", "triage:play", "followup:build:zeroclaw"):
        with pytest.raises(live_registry.Refused):
            asyncio.run(live_followup.file_follow_up(_Client(), _entry(), _row(kind=kind)))


def test_the_handler_refuses_without_an_id_or_a_repo():
    with pytest.raises(live_registry.Refused):
        asyncio.run(live_followup.file_follow_up(_Client(), {"job_id": "", "inputs": _inputs()}, _row(job_id="")))
    with pytest.raises(live_registry.Refused):
        asyncio.run(
            live_followup.file_follow_up(
                _Client(), {"job_id": "01a1f00d", "inputs": {"follow_up": [_finding("low")]}}, _row(repo="")
            )
        )


def test_the_entry_job_id_may_come_from_the_row():
    client = _Client()
    out = asyncio.run(
        live_followup.file_follow_up(client, {"inputs": _inputs()}, _row()),
    )
    assert out["follow_up_submitted"] == 1
    assert client.calls[0]["parent_job_id"] == "01a1f00d"


def test_the_kill_switch_silences_the_handler(monkeypatch):
    monkeypatch.setenv(live_followup.FOLLOW_UP_ENV, "0")
    with pytest.raises(live_registry.Refused):
        asyncio.run(live_followup.file_follow_up(_Client(), _entry(), _row()))


def test_a_duplicate_submit_is_not_a_failure():
    """A bus idempotency answer means 'already filed', not an error to retry."""

    def _dup(spec):
        raise bus_client.BusCallError("duplicate key", detail="duplicate")

    out = asyncio.run(
        live_followup.file_follow_up(
            _Client(fail_with=_dup),
            _entry(inputs=_inputs(follow_up=[_finding("low", "a")])),
            _row(),
        )
    )
    assert out["follow_up_submitted"] == 0
    assert out["follow_up_skipped"] == 0


def test_a_real_bus_error_still_fails():
    def _boom(spec):
        raise bus_client.BusCallError("connection reset", status=500)

    with pytest.raises(bus_client.BusCallError):
        asyncio.run(
            live_followup.file_follow_up(
                _Client(fail_with=_boom),
                _entry(inputs=_inputs(follow_up=[_finding("low", "a")])),
                _row(),
            )
        )


def test_the_handler_reads_the_review_child_when_the_entry_names_no_findings():
    """The disposition engine's answer carries no finding list; the review child does."""
    child = {
        "id": "r1",
        "kind": "review:child",
        "status": "done",
        "ended_at": "2026-11-12T00:00:00Z",
        "result": {"verdict": "request_changes", "findings": [_finding("low", "a"), _finding("medium", "b")]},
    }
    client = _Client(children=[child])
    entry = {"job_id": "01a1f00d", "loop": "disposition", "action": reviewer.ACT_ACCEPT_LOW_FINDINGS, "inputs": {}}
    out = asyncio.run(live_followup.file_follow_up(client, entry, _row()))
    assert out["follow_up_submitted"] == 2
    assert all(spec["parent_job_id"] == "01a1f00d" for spec in client.calls)


def test_the_handler_prefers_the_entry_list_over_the_child_listing():
    child = {
        "id": "r1",
        "kind": "review:child",
        "status": "done",
        "ended_at": "2026-11-12T00:00:00Z",
        "result": {"findings": [_finding("low", "child")]},
    }
    client = _Client(children=[child])
    out = asyncio.run(
        live_followup.file_follow_up(client, _entry(inputs=_inputs(follow_up=[_finding("low", "entry")])), _row())
    )
    assert out["follow_up_submitted"] == 1
    assert "entry" in client.calls[0]["description"]


def test_a_needs_review_child_counts_as_finished():
    """A commitless read-only review parks request_changes in needs-review."""
    finished = {
        "id": "r-old",
        "kind": "review:child",
        "status": "done",
        "ended_at": "2026-11-11T00:00:00Z",
        "result": {"findings": [_finding("low", "old")]},
    }
    parked = {
        "id": "r-new",
        "kind": "review:child",
        "status": "needs-review",
        "ended_at": "2026-11-12T00:00:00Z",
        "result": {"findings": [_finding("low", "new")]},
    }
    client = _Client(children=[finished, parked])
    entry = {"job_id": "01a1f00d", "loop": "disposition", "action": reviewer.ACT_ACCEPT_LOW_FINDINGS, "inputs": {}}
    out = asyncio.run(live_followup.file_follow_up(client, entry, _row()))
    assert out["follow_up_submitted"] == 1
    assert "new" in client.calls[0]["description"]


def test_the_newest_finished_child_wins_regardless_of_listing_order():
    """The sort is by clock then id; a stale finished child listed last loses."""
    stale = {
        "id": "r-stale",
        "kind": "review:child",
        "status": "done",
        "ended_at": "2026-11-11T00:00:00Z",
        "result": {"findings": [_finding("low", "stale")]},
    }
    fresh = {
        "id": "r-fresh",
        "kind": "review:child",
        "status": "done",
        "ended_at": "2026-11-12T00:00:00Z",
        "result": {"findings": [_finding("low", "fresh")]},
    }
    client = _Client(children=[stale, fresh])
    entry = {"job_id": "01a1f00d", "loop": "disposition", "action": reviewer.ACT_ACCEPT_LOW_FINDINGS, "inputs": {}}
    out = asyncio.run(live_followup.file_follow_up(client, entry, _row()))
    assert out["follow_up_submitted"] == 1
    assert "fresh" in client.calls[0]["description"]


def test_a_running_child_never_outranks_a_finished_one():
    """A running child with a newer clock is in-flight evidence, not a verdict."""
    finished = {
        "id": "r-done",
        "kind": "review:child",
        "status": "done",
        "ended_at": "2026-11-11T00:00:00Z",
        "result": {"findings": [_finding("low", "settled")]},
    }
    running = {
        "id": "r-run",
        "kind": "review:child",
        "status": "running",
        "updated_at": "2026-11-12T00:00:00Z",
        "result": {"findings": [_finding("low", "inflight")]},
    }
    client = _Client(children=[running, finished])
    entry = {"job_id": "01a1f00d", "loop": "disposition", "action": reviewer.ACT_ACCEPT_LOW_FINDINGS, "inputs": {}}
    out = asyncio.run(live_followup.file_follow_up(client, entry, _row()))
    assert out["follow_up_submitted"] == 1
    assert "settled" in client.calls[0]["description"]


def test_a_failed_child_is_never_read():
    """A failed child's findings are a reviewer failure, whatever they claim."""
    failed = {
        "id": "r-fail",
        "kind": "review:child",
        "status": "failed",
        "ended_at": "2026-11-12T00:00:00Z",
        "result": {"findings": [_finding("low", "untrusted")]},
    }
    client = _Client(children=[failed])
    entry = {"job_id": "01a1f00d", "loop": "disposition", "action": reviewer.ACT_ACCEPT_LOW_FINDINGS, "inputs": {}}
    with pytest.raises(live_registry.Refused):
        asyncio.run(live_followup.file_follow_up(client, entry, _row()))
    assert client.calls == []


def test_a_running_child_alone_refuses_instead_of_filing_a_guess():
    """With no finished child the half-written findings of a running child are not an outcome."""
    running = {
        "id": "r-run",
        "kind": "review:child",
        "status": "running",
        "updated_at": "2026-11-12T00:00:00Z",
        "result": {"findings": [_finding("low", "inflight")]},
    }
    client = _Client(children=[running])
    entry = {"job_id": "01a1f00d", "loop": "disposition", "action": reviewer.ACT_ACCEPT_LOW_FINDINGS, "inputs": {}}
    with pytest.raises(live_registry.Refused):
        asyncio.run(live_followup.file_follow_up(client, entry, _row()))
    assert client.calls == []


def test_a_child_without_a_clock_sorts_oldest():
    """A timestampless child never outranks a stamped one (the string-sort trap)."""
    stamped = {
        "id": "r-new",
        "kind": "review:child",
        "status": "done",
        "ended_at": "2026-11-12T00:00:00Z",
        "result": {"findings": [_finding("low", "stamped")]},
    }
    clockless = {
        "id": "r-old",
        "kind": "review:child",
        "status": "done",
        "result": {"findings": [_finding("low", "clockless")]},
    }
    client = _Client(children=[clockless, stamped])
    entry = {"job_id": "01a1f00d", "loop": "disposition", "action": reviewer.ACT_ACCEPT_LOW_FINDINGS, "inputs": {}}
    out = asyncio.run(live_followup.file_follow_up(client, entry, _row()))
    assert out["follow_up_submitted"] == 1
    assert "stamped" in client.calls[0]["description"]


def test_the_handler_is_idempotent_per_job_finding_and_head():
    finding = {"severity": "low", "location": "x.py", "title": "typo"}
    first = live_followup.follow_up_spec(_entry(), _row(), finding)
    second = live_followup.follow_up_spec(_entry(), _row(), finding)
    assert first["idempotency_key"] == second["idempotency_key"]
    other_head = live_followup.follow_up_spec(_entry(inputs=_inputs(delivered_head="b" * 40)), _row(), finding)
    assert other_head["idempotency_key"] != first["idempotency_key"]
