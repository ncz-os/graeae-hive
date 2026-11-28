"""The closure sweep settles report rows nobody owns (fix 1, 2026-11-14 triage).

Live 2026-11-14 03:10Z: 11 of 53 ``WAITING FOR REVIEW`` jobs (the oldest, up to 167 h) were report rows
(``review:*`` / ``triage:*``). The reviewer says ``review_not_eligible``, the closure sweep says "report row
settles with its parent", the parent is done or purged (404) -- or there is none -- and the disposition says
"awaiting_review belongs to the reviewer loop": the loops point at each other and nobody owns the row.
``hive.workers.doctor_closure.settle_reports`` knew the rule; the sweep had not ported it.

The new action ``close_settled_report`` (inert until it joins ``HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP``) is the doctor's
rule ported EXACTLY (lane B's revise): a ``review:`` child of a ``failed`` / ``cancelled`` / ``dead-letter`` parent
(never ``done``) that the doctor's ``superseded_child_reason`` lets go, or of a purged parent, and a PARENTLESS
``triage:`` row whose sampled failure has left ``failed`` / ``dead-letter`` (or was purged); every branch past the
settle age, never with a live child, never on lane B.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import bus_client, closure_sweep, live_registry, sweep_kit
from hive.cp.live_registry import Refused

NOW = 1_762_000_000.0
HOUR = 3600.0


def _v7(ts: float, tail: str = "0000") -> str:
    """A UUIDv7 whose timestamp is ``ts`` (the bus rows carry no created_at: the id is the age)."""
    ms = f"{int(ts * 1000):012x}"
    return f"{ms[:8]}-{ms[8:12]}-7{tail[:3].ljust(3, '0')}-8000-000000000000"


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for name in (
        "HIVE_CP_CLOSURE_SWEEP",
        "HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP",
        "HIVE_CP_CLOSURE_ANNOTATE",
        "HIVE_DOCTOR_TRIAGE_REPORT_SETTLE_HOURS",
        "HIVE_CP_SETTLE_REPORTS_PER_TICK",
        "HIVE_CP_SETTLE_REPORTS_PER_HOUR",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HIVE_REVIEW_POLICY", "off")
    monkeypatch.setattr(closure_sweep, "_TIP_PROOFS", {})
    monkeypatch.setattr(closure_sweep, "_wall_clock", lambda: NOW)
    monkeypatch.setattr(closure_sweep, "_SETTLE_STAMPS", [])
    monkeypatch.setattr(closure_sweep, "_SETTLE_CAP_WARNED", set())


def _review_child(age_h=167.0, *, parent="01a1b49a-a22f-7bb9-b860-eb5e24915837", repo="fleet-ops", **extra):
    """The real shape of 01a1b909-03ee: a finished review of a parent that has since left the chain."""
    row = {
        "id": _v7(NOW - age_h * HOUR, "09"),
        "kind": "review:build:zeroclaw",
        "status": "needs-review",
        "parent_job_id": parent,
        "repo": repo,
        "head_branch": "freebuff/FB89-20261101",
        "base_branch": "main",
        "result": {"failure_reason": "review_unverified", "head_sha": "f" * 40},
    }
    row.update(extra)
    return row


SAMPLE = "01a1b427-711e-7d66-a4c2-7b53f14b0c7d"


def _triage(age_h=167.0, *, kind="triage:build:zeroclaw", **extra):
    """The real shape of 01a1b441-3629: the doctor's auto-triage report, no parent, no repo."""
    row = {
        "id": _v7(NOW - age_h * HOUR, "05"),
        "kind": kind,
        "status": "needs-review",
        "parent_job_id": None,
        "repo": None,
        "description": "HIVE AUTO-TRIAGE - 1 fails of base_kind=build:zeroclaw in last 6h.\n"
        "Sample failed job id: 01a1b427-711e-7d66-a4c2-7b53f14b0c7d\n",
        "result": {"doctor_next": {"action": "auto-triage escalation", "owner": "operator"}},
    }
    row.update(extra)
    return row


def _facts(*, parents=None, kids=None, kids_error=None, parent_error=None, with_parent_seam=True):
    parents = parents or {}
    kids = kids or {}

    def kids_of(jid):
        if kids_error:
            return None, kids_error
        return list(kids.get(jid, ())), ""

    def parent_of(pid):
        if parent_error:
            return None, parent_error
        return parents.get(pid), ""

    return closure_sweep.Facts(
        kids_of=kids_of,
        parent_of=parent_of if with_parent_seam else None,
        pick=lambda _row: [],
        now=NOW,
        cap=3,
    )


def _run(rows, **kw):
    decisions, summary = closure_sweep.decisions_for(list(rows), set(), _facts(**kw))
    return decisions, summary


def _closes(decisions):
    return [d for d in decisions if d.action == closure_sweep.ACT_CLOSE_SETTLED_REPORT]


def _for(decisions, jid):
    """The row's own decisions: the label pass' annotation rides beside a wait and is not this settle's."""
    return [d for d in decisions if d.job_id == jid and d.rule != closure_sweep.RULE_ANNOTATE]


def _parent(status, jid="01a1b49a-a22f-7bb9-b860-eb5e24915837", **extra):
    return {"id": jid, "status": status, "kind": "build:zeroclaw", "repo": "fleet-ops", **extra}


# ----------------------------------------------------------------------------------------------
# the decision
# ----------------------------------------------------------------------------------------------


@pytest.mark.parametrize("status", ["cancelled", "failed", "dead-letter", "failed_completion"])
def test_a_review_child_of_a_terminal_parent_is_closed_with_the_parent_named(status):
    row = _review_child()
    decisions, summary = _run([row], parents={row["parent_job_id"]: _parent(status)})
    closes = _closes(decisions)
    assert [d.job_id for d in closes] == [row["id"]]
    evidence = closes[0].effect.evidence
    assert evidence["close_reason"] == "settled_report:parent_terminal"
    assert evidence["parent_job_id"] == row["parent_job_id"]
    assert evidence["parent_status"] == status
    assert "no longer waiting" in evidence["doctor_reason"]  # the doctor's own reason rides the evidence
    assert closes[0].rule == closure_sweep.RULE_SETTLE_REPORT
    assert summary["report_settled_closed"] == 1


def test_a_review_child_whose_parent_is_purged_is_closed():
    row = _review_child()
    decisions, _ = _run([row], parents={})  # a 404: the bus no longer has the parent
    (close,) = _closes(decisions)
    assert close.effect.evidence["close_reason"] == "settled_report:parent_missing"
    assert close.effect.evidence["parent_job_id"] == row["parent_job_id"]


@pytest.mark.parametrize("status", ["queued", "offered", "claimed", "running", "needs-review", "done"])
def test_a_live_or_delivered_parent_keeps_its_report_row(status):
    row = _review_child()
    decisions, summary = _run([row], parents={row["parent_job_id"]: _parent(status)})
    assert _closes(decisions) == []
    (wait,) = _for(decisions, row["id"])
    assert wait.rule == closure_sweep.RULE_WAIT
    assert summary["report_settled_closed"] == 0


# --- lane B probe P1: a 'done' parent that still waits on its review child --------------------------------------


def _verdict_child(age_h=0.2, verdict="approve", **extra):
    return _review_child(age_h=age_h, result={"verdict": {"verdict": verdict}, "head_sha": "f" * 40}, **extra)


def test_P1_a_done_parent_waiting_on_an_unconsumed_approve_never_loses_its_review_child():
    """The probe: a 0.2 h-old review child holding an unconsumed APPROVE, its ``done`` parent still waits on it."""
    row = _verdict_child(age_h=0.2)
    parent = _parent("done", result={"review_state": {"review_job_id": row["id"]}})
    decisions, _ = _run([row], parents={row["parent_job_id"]: parent})
    assert _closes(decisions) == []
    # and not at any age either: ``done`` is a delivered in-chain status, never a settled parent
    old = _verdict_child(age_h=200.0)
    parent = _parent("done", result={"review_state": {"review_job_id": old["id"]}})
    assert _closes(_run([old], parents={old["parent_job_id"]: parent})[0]) == []


@pytest.mark.parametrize(
    "waits_on",
    [
        lambda cid: {"review_state": {"review_job_id": cid}},  # the parent's current review
        lambda cid: {"review_state": {"strong_review": {"job_id": cid}}},  # its pending strong review
        lambda cid: {"auto_review_job_id": cid},  # the bus's own review, not yet adopted
    ],
)
def test_a_terminal_parent_that_waits_on_the_child_keeps_it(waits_on):
    row = _review_child()
    parent = _parent("failed", result=waits_on(row["id"]))
    decisions, _ = _run([row], parents={row["parent_job_id"]: parent})
    assert _closes(decisions) == []
    assert "doctor's guard" in _for(decisions, row["id"])[0].effect.reason


def test_a_terminal_parents_unconsumed_verdict_child_is_kept_and_a_consumed_one_is_settled():
    row = _verdict_child(age_h=50.0)
    unconsumed = _parent("failed", result={"review_state": {"review_job_id": "someone-else"}})
    assert _closes(_run([row], parents={row["parent_job_id"]: unconsumed})[0]) == []
    consumed = _parent("failed", result={"review_state": {"consumed_auto_review_job_id": row["id"]}})
    (close,) = _closes(_run([row], parents={row["parent_job_id"]: consumed})[0])
    assert "already consumed" in close.effect.evidence["doctor_reason"]
    recorded = _parent("failed", result={"review_state": {"tried": [{"job_id": row["id"]}]}})
    assert len(_closes(_run([row], parents={row["parent_job_id"]: recorded})[0])) == 1


def test_a_report_parent_is_left_to_the_review_of_review_handling():
    row = _review_child()
    parent = _parent("failed", kind="review:build:zeroclaw")
    assert _closes(_run([row], parents={row["parent_job_id"]: parent})[0]) == []


# --- lane B probe P3: no age gate on the parent branches --------------------------------------------------------


@pytest.mark.parametrize("status", ["failed", "cancelled", "dead-letter"])
def test_P3_a_young_review_child_of_a_terminal_parent_waits(status):
    """The probe: a 36 s-old review child of a ``failed`` parent (a transient failure later retried) was closed."""
    row = _review_child(age_h=36.0 / HOUR)
    decisions, _ = _run([row], parents={row["parent_job_id"]: _parent(status)})
    assert _closes(decisions) == []
    (wait,) = _for(decisions, row["id"])
    assert "younger than the settle age" in wait.effect.reason


def test_P3_a_young_review_child_of_a_purged_parent_waits_too():
    row = _review_child(age_h=0.01)
    assert _closes(_run([row], parents={})[0]) == []


def test_the_age_gate_follows_the_doctors_knob_on_the_review_branches(monkeypatch):
    row = _review_child(age_h=2.0)
    monkeypatch.setenv("HIVE_DOCTOR_TRIAGE_REPORT_SETTLE_HOURS", "1")
    assert len(_closes(_run([row], parents={row["parent_job_id"]: _parent("failed")})[0])) == 1
    monkeypatch.setenv("HIVE_DOCTOR_TRIAGE_REPORT_SETTLE_HOURS", "9")
    assert _closes(_run([row], parents={row["parent_job_id"]: _parent("failed")})[0]) == []


# --- lane B probe P2 and the doctor's triage rule ---------------------------------------------------------------


def test_P2_a_triage_whose_sampled_failure_is_still_failing_is_never_closed():
    """The probe: ANY parentless triage row older than 6 h was closed -- a live human escalation."""
    for status in ("failed", "dead-letter"):
        row = _triage(age_h=167.0)
        decisions, _ = _run([row], parents={SAMPLE: {"id": SAMPLE, "status": status}})
        assert _closes(decisions) == [], status
        (wait,) = _for(decisions, row["id"])
        assert "still" in wait.effect.reason


@pytest.mark.parametrize("status", ["done", "needs-review", "cancelled", "queued", "running"])
def test_a_triage_whose_sampled_failure_left_failed_is_closed(status):
    row = _triage(age_h=167.0)
    (close,) = _closes(_run([row], parents={SAMPLE: {"id": SAMPLE, "status": status}})[0])
    evidence = close.effect.evidence
    assert evidence["close_reason"] == "settled_report:triage_sample_left_failed"
    assert evidence["sample_job_id"] == SAMPLE and evidence["sample_status"] == status
    assert close.inputs["sample_job_id"] == SAMPLE
    assert evidence["age_hours"] >= 167.0 and evidence["settle_after_hours"] == 6.0


def test_a_triage_whose_sampled_failure_was_purged_is_closed():
    (close,) = _closes(_run([_triage(age_h=167.0)], parents={})[0])
    assert close.effect.evidence["close_reason"] == "settled_report:triage_sample_purged"


def test_a_triage_with_an_unreadable_sample_or_no_sample_id_or_a_parent_is_never_closed():
    row = _triage(age_h=167.0)
    assert _closes(_run([row], parent_error="parent read failed: URLError")[0]) == []
    assert _closes(_run([row], with_parent_seam=False)[0]) == []
    assert (
        _closes(_run([_triage(age_h=167.0, description="HIVE AUTO-TRIAGE with no sample line")], parents={})[0]) == []
    )
    # the doctor reads parent_job_id as "must be EMPTY": a triage row with a parent is not its settle
    child = _triage(age_h=167.0, parent_job_id="01a1b49a-a22f-7bb9-b860-eb5e24915837")
    assert _closes(_run([child], parents={SAMPLE: {"id": SAMPLE, "status": "done"}})[0]) == []


def test_a_parentless_review_row_is_not_the_doctors_settle():
    row = _review_child(age_h=400.0, parent="")  # 01a1d65e-1027's shape: parent_job_id is the empty string
    decisions, _ = _run([row], parents={})
    assert _closes(decisions) == []
    assert "no parent" in _for(decisions, row["id"])[0].effect.reason


def test_a_young_triage_waits():
    row = _triage(age_h=2.0)
    decisions, _ = _run([row], parents={})
    assert _closes(decisions) == []
    (wait,) = _for(decisions, row["id"])
    assert wait.rule == closure_sweep.RULE_WAIT


def test_the_wait_reason_of_a_young_orphan_is_constant_so_it_is_recorded_once():
    """The decision log dedupes on (rule, action, inputs): the age is evidence, not part of the reason."""
    a = _run([_triage(age_h=1.0)])[0]
    b = _run([_triage(age_h=2.0)])[0]
    wait_a = [d for d in a if d.rule == closure_sweep.RULE_WAIT][0]
    wait_b = [d for d in b if d.rule == closure_sweep.RULE_WAIT][0]
    assert wait_a.inputs == wait_b.inputs
    assert wait_a.effect.evidence["age_hours"] != wait_b.effect.evidence["age_hours"]


def test_the_settle_age_follows_the_doctors_knob(monkeypatch):
    row = _triage(age_h=2.0)
    monkeypatch.setenv("HIVE_DOCTOR_TRIAGE_REPORT_SETTLE_HOURS", "1")
    decisions, _ = _run([row], parents={})
    assert len(_closes(decisions)) == 1
    monkeypatch.setenv("HIVE_DOCTOR_TRIAGE_REPORT_SETTLE_HOURS", "9")
    decisions, _ = _run([row], parents={})
    assert _closes(decisions) == []


@pytest.mark.parametrize("age_h", [1.0, 5.9, 6.1, 167.0])
@pytest.mark.parametrize("sample_status", [None, "failed", "dead-letter", "done", "needs-review", "cancelled"])
@pytest.mark.parametrize("status", ["needs-review", "failed"])
@pytest.mark.parametrize("has_parent", [False, True])
def test_the_triage_rule_agrees_with_the_doctors_stale_triage_reason(
    monkeypatch, age_h, sample_status, status, has_parent
):
    """Parity: the sweep closes a triage row exactly when ``doctor_closure.stale_triage_reason`` settles it."""
    monkeypatch.setattr(closure_sweep.dc, "TRIAGE_REPORT_SETTLE_AGE_SEC", 6.0 * HOUR)
    row = _triage(age_h=age_h, status=status)
    if has_parent:
        row["parent_job_id"] = "01a1b49a-a22f-7bb9-b860-eb5e24915837"
    sample = None if sample_status is None else {"id": SAMPLE, "status": sample_status}
    doctor = closure_sweep.dc.stale_triage_reason(row, sample, found=True, now=NOW)
    parents = {} if sample is None else {SAMPLE: sample}
    # the sweep only ever reads needs-review rows (the bus listing it walks); a failed row is the doctor's alone
    swept = len(_closes(_run([row], parents=parents)[0])) == 1 if status == "needs-review" else None
    if swept is not None:
        assert swept == bool(doctor)


def test_a_row_with_a_live_child_is_never_closed():
    row = _triage(age_h=167.0)
    # ``done`` is a delivered in-chain status: a ``done`` child may still carry a verdict, so it blocks too
    for status in ("queued", "claimed", "running", "needs-review", "done"):
        decisions, _ = _run([row], kids={row["id"]: [{"id": "k1", "status": status, "kind": "review:x"}]})
        assert _closes(decisions) == [], status
        (wait,) = _for(decisions, row["id"])
        assert "live child" in wait.effect.reason
    dead = [{"id": "k1", "status": "failed", "kind": "review:x"}, {"id": "k2", "status": "cancelled"}]
    assert len(_closes(_run([row], kids={row["id"]: dead})[0])) == 1


def test_an_untrusted_children_listing_never_closes():
    decisions, _ = _run([_triage()], kids_error="children listing truncated (1000 of 1200); never advance")
    assert _closes(decisions) == []


def test_an_unreadable_parent_never_closes():
    row = _review_child()
    decisions, _ = _run([row], parent_error="parent read failed: URLError")
    assert _closes(decisions) == []
    # and a sweep wired without the parent seam knows nothing about the parent
    decisions, _ = _run([row], with_parent_seam=False)
    assert _closes(decisions) == []


def test_lane_b_report_rows_are_never_closed():
    row = _review_child(repo="riskyeats")
    decisions, _ = _run([row], parents={})
    assert _closes(decisions) == []
    (park,) = _for(decisions, row["id"])
    assert park.rule == closure_sweep.RULE_LANE_B
    # a lane-B PARENT keeps the child of a repo-less row too
    row = _review_child(repo=None)
    decisions, _ = _run([row], parents={row["parent_job_id"]: _parent("failed", repo="riskyeats")})
    assert _closes(decisions) == []


@pytest.mark.parametrize("repo", ["riskyeats-v2", "etlantis_core", "calliope-engine"])
def test_the_prefix_lane_b_predicate_keeps_a_report_row_too(repo):
    """The whole-token rule misses ``riskyeats-v2``; the shared prefix predicate (hive.core.lane_b) does not."""
    row = _review_child(repo=repo)
    decisions, _ = _run([row], parents={})
    assert _closes(decisions) == []
    assert [d.rule for d in _for(decisions, row["id"])] == [closure_sweep.RULE_LANE_B]


def test_verify_rows_and_work_rows_are_not_settled_here():
    verify = _review_child(kind="verify:build:zeroclaw")
    work = {
        "id": _v7(NOW - 100 * HOUR),
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "parent_job_id": None,
        "repo": "fleet-ops",
        "result": {},
    }
    decisions, _ = _run([verify, work], parents={})
    assert _closes(decisions) == []


def test_a_report_row_without_a_readable_age_waits():
    row = _triage()
    row["id"] = "not-a-uuid-v7"
    decisions, _ = _run([row])
    assert _closes(decisions) == []


def test_one_tick_closes_at_most_the_cap_and_defers_the_rest(monkeypatch):
    monkeypatch.setenv("HIVE_CP_SETTLE_REPORTS_PER_TICK", "2")
    rows = [_triage(age_h=100.0 + i, kind=f"triage:k{i}") for i in range(4)]
    decisions, summary = _run(rows)
    assert len(_closes(decisions)) == 2
    assert summary["report_settled_deferred"] == 2


def test_the_decision_carries_what_the_handler_reads():
    row = _review_child()
    row["result"]["review_state"] = {"x": 1}
    decisions, _ = _run([row], parents={})
    (close,) = _closes(decisions)
    inputs = close.inputs
    assert inputs["report_kind"] == "review:build:zeroclaw"
    assert inputs["parent_job_id"] == row["parent_job_id"]
    assert inputs["sample_job_id"] is None
    assert set(inputs["expected"]) == set(closure_sweep.GUARDED_FIELDS)
    assert inputs["status"] == "needs-review"
    assert isinstance(close.effect, sweep_kit.Close)


def test_a_settled_row_gets_no_annotation_beside_its_close(monkeypatch):
    monkeypatch.setattr(closure_sweep.dc, "ANNOTATE_REPORTS", True)  # the label pass reaches report rows too
    row = _triage(result={})
    assert any(
        d.rule == closure_sweep.RULE_ANNOTATE for d in _run([_triage(result={}, kind="triage:other", age_h=1)])[0]
    )
    decisions, _ = _run([row])
    assert [d.rule for d in decisions if d.job_id == row["id"]] == [closure_sweep.RULE_SETTLE_REPORT]


# ----------------------------------------------------------------------------------------------
# the live handler
# ----------------------------------------------------------------------------------------------


class _Client:
    """A bus client double: records every reclassify, answers reads from ``reads``."""

    def __init__(self, reads=None, *, response=None):
        self.reads = reads or {}
        self.calls = []
        self.response = response if response is not None else {"ok": ["x"]}
        self.actor_urn = "urn:agent:cp:test"

    def list_jobs(self, path):
        value = self.reads.get(path)
        if isinstance(value, Exception):
            raise value
        if value is None:
            raise bus_client.BusCallError(
                f"HTTP 404 {path}", status=404, detail=f"job not found: {path.rsplit('/', 1)[-1]}"
            )
        return value

    def reclassify(self, ids, status, reason, **kw):
        self.calls.append((list(ids), status, reason, kw))
        return self.response


def _entry_for(row, parents=None, **kw):
    decisions, _ = _run([row], parents=parents or {}, **kw)
    (close,) = _closes(decisions)
    return close.as_entry()


def _reads_for(row, *, parent=None, kids=(), sample=None):
    reads = {f"/v1/jobs?parent_job_id={row['id']}&limit=1000": {"jobs": list(kids), "total": len(kids)}}
    reads[f"/v1/jobs/{row['id']}"] = row  # the write-time re-read of the report row itself
    if sample is not None:
        reads[f"/v1/jobs/{SAMPLE}"] = sample
    pid = row.get("parent_job_id")
    if pid and parent is not None:
        reads[f"/v1/jobs/{pid}"] = parent
    return reads


def test_the_handler_is_registered_for_the_sweep():
    assert live_registry.handler_for(closure_sweep.LOOP, closure_sweep.ACT_CLOSE_SETTLED_REPORT) is not None


def test_the_handler_cancels_the_row_compare_and_set_with_the_evidence():
    row = _review_child()
    entry = _entry_for(row, parents={row["parent_job_id"]: _parent("failed")})
    client = _Client(_reads_for(row, parent=_parent("failed")))
    closure_sweep.close_settled_report(client, entry, row)
    ((ids, status, reason, kw),) = client.calls
    assert ids == [row["id"]] and status == "cancelled"
    assert kw["expected_status"] == "needs-review"
    assert set(kw["expected"]) == set(closure_sweep.GUARDED_FIELDS)
    proof = kw["fields"]["closure_evidence"]
    assert proof["reason"] == "settled_report:parent_terminal"
    assert proof["parent_job_id"] == row["parent_job_id"]
    assert proof["parent_status"] == "failed"
    assert "doctor_reason" in proof
    assert proof["by"] == "closure_sweep/close_settled_report"
    assert kw["fields"]["failure_reason"] == "report_settled"
    assert "settled_report" in reason


def test_the_handler_closes_a_purged_parents_report():
    row = _review_child()
    entry = _entry_for(row)
    client = _Client(_reads_for(row))  # the parent read is a 404
    closure_sweep.close_settled_report(client, entry, row)
    assert len(client.calls) == 1


def test_the_handler_refuses_when_the_parent_came_back_to_life():
    row = _review_child()
    entry = _entry_for(row)
    client = _Client(_reads_for(row, parent=_parent("running")))
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, row)
    assert "parent_live" in str(why.value)
    assert client.calls == []


def test_the_handler_refuses_an_unreadable_parent():
    row = _review_child()
    entry = _entry_for(row)
    reads = _reads_for(row)
    reads[f"/v1/jobs/{row['parent_job_id']}"] = bus_client.BusCallError("HTTP 500", status=500)
    client = _Client(reads)
    with pytest.raises(Refused):
        closure_sweep.close_settled_report(client, entry, row)
    assert client.calls == []


def test_the_handler_refuses_a_parent_read_that_raised_something_else():
    row = _review_child()
    entry = _entry_for(row)
    reads = _reads_for(row)
    reads[f"/v1/jobs/{row['parent_job_id']}"] = RuntimeError("socket reset")
    client = _Client(reads)
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, row)
    assert "parent_unreadable" in str(why.value)
    assert client.calls == []


def test_the_handler_refuses_a_bogus_reason_even_with_a_readable_dead_parent():
    row = _review_child()
    entry = _entry_for(row, parents={row["parent_job_id"]: _parent("failed")})
    entry["outcome"]["evidence"]["close_reason"] = "settled_report:because"
    client = _Client(_reads_for(row, parent=_parent("failed")))
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, row)
    assert "no_settle_proof" in str(why.value)
    assert client.calls == []


def test_the_handler_refuses_a_live_child_found_at_write_time():
    row = _triage()
    entry = _entry_for(row)
    live = [{"id": "k1", "status": "running", "kind": "review:x"}]
    client = _Client(_reads_for(row, kids=live))
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, row)
    assert "live_child" in str(why.value)
    assert client.calls == []


def test_the_handler_refuses_an_untrusted_children_listing():
    row = _triage()
    entry = _entry_for(row)
    client = _Client({})  # the children read answers 404
    with pytest.raises(Refused):
        closure_sweep.close_settled_report(client, entry, row)
    assert client.calls == []


def test_the_handler_refuses_a_young_row_even_with_a_forged_entry():
    row = _triage(age_h=2.0)
    old = _triage(age_h=167.0)
    entry = _entry_for(old)
    entry["job_id"] = row["id"]
    client = _Client(_reads_for(row))
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, row)
    assert "too_young" in str(why.value)
    assert client.calls == []


@pytest.mark.parametrize(
    "mutate",
    [
        lambda e: e["outcome"]["evidence"].update(close_reason="settled_report:because"),
        lambda e: e["outcome"]["evidence"].pop("close_reason"),
        lambda e: e["inputs"].pop("expected"),
        lambda e: e["inputs"].update(expected={}),
        lambda e: e["inputs"].update(report_kind="build:zeroclaw"),
        lambda e: e["inputs"].update(report_kind="review:build:zeroclaw"),  # a review row on a triage proof
        lambda e: (e["inputs"].update(sample_job_id=""), e["outcome"]["evidence"].pop("sample_job_id")),
        lambda e: (e["inputs"].update(parent_job_id="p1"), e["outcome"]["evidence"].update(parent_job_id="p1")),
        lambda e: e.update(job_id=""),
    ],
)
def test_the_handler_refuses_a_forged_entry(mutate):
    row = _triage()
    entry = _entry_for(row)
    mutate(entry)
    client = _Client(_reads_for(row))
    with pytest.raises(Refused):
        closure_sweep.close_settled_report(client, entry, row)
    assert client.calls == []


def test_the_handler_refuses_lane_b_and_a_row_that_is_no_longer_needs_review():
    row = _triage()
    entry = _entry_for(row)
    client = _Client(_reads_for(row))
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, {**row, "repo": "riskyeats"})
    assert why.value.args and bus_client.LANE_B_REASON in str(why.value)
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, {**row, "status": "done"})
    assert "not_needs_review" in str(why.value)
    assert client.calls == []


@pytest.mark.parametrize("key,refusal", [("skipped_conflict", "row_moved"), ("not_found", "job_gone")])
def test_a_bus_answer_that_did_not_move_the_row_is_a_refusal(key, refusal):
    row = _triage()
    entry = _entry_for(row)
    client = _Client(_reads_for(row), response={key: [row["id"]]})
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, row)
    assert refusal in str(why.value)


def test_the_kill_switch_refuses_the_handler(monkeypatch):
    monkeypatch.setenv("HIVE_CP_CLOSURE_SWEEP", "dry_run")
    row = _triage()
    entry = _entry_for(row)
    client = _Client(_reads_for(row))
    with pytest.raises(Refused):
        closure_sweep.close_settled_report(client, entry, row)
    assert client.calls == []


def test_the_handler_refuses_a_done_parent_at_write_time():
    row = _review_child()
    entry = _entry_for(row, parents={row["parent_job_id"]: _parent("failed")})
    client = _Client(_reads_for(row, parent=_parent("done")))  # the parent was delivered since the decision
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, row)
    assert "parent_live:done" in str(why.value)
    assert client.calls == []


def test_the_handler_refuses_a_parent_that_now_waits_on_the_child():
    row = _review_child()
    entry = _entry_for(row, parents={row["parent_job_id"]: _parent("failed")})
    waiting = _parent("failed", result={"review_state": {"review_job_id": row["id"]}})
    client = _Client(_reads_for(row, parent=waiting))
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, row)
    assert "parent_may_adopt_child" in str(why.value)
    assert client.calls == []


def test_the_handler_refuses_a_lane_b_parent_found_at_write_time():
    """The handler-side lane-B-PARENT refusal (mutation-checked: removing it must fail this)."""
    row = _review_child(repo=None)
    entry = _entry_for(row, parents={row["parent_job_id"]: _parent("failed")})
    client = _Client(_reads_for(row, parent=_parent("failed", repo="riskyeats")))
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, row)
    assert bus_client.LANE_B_REASON in str(why.value)
    assert client.calls == []


def test_the_handler_refuses_a_parent_state_that_no_longer_matches_the_proof():
    row = _review_child()
    gone = _entry_for(row, parents={})  # decided on "purged"
    client = _Client(_reads_for(row, parent=_parent("failed")))  # ... but the bus has it now
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, gone, row)
    assert "parent_state_changed" in str(why.value)
    dead = _entry_for(row, parents={row["parent_job_id"]: _parent("failed")})
    client = _Client(_reads_for(row))  # decided on "failed" ... and now purged
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, dead, row)
    assert "parent_state_changed" in str(why.value)


def test_a_404_without_the_bus_detail_is_never_a_missing_parent():
    """A proxy or a misrouted URL answers 404 with some other body: that is an unread parent, not a purged one."""
    row = _review_child()
    entry = _entry_for(row)
    reads = _reads_for(row)
    reads[f"/v1/jobs/{row['parent_job_id']}"] = bus_client.BusCallError("HTTP 404", status=404, detail="Not Found")
    client = _Client(reads)
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, row)
    assert "parent_unreadable" in str(why.value)
    assert client.calls == []
    reads[f"/v1/jobs/{row['parent_job_id']}"] = bus_client.BusCallError("HTTP 404", status=404)  # no detail at all
    with pytest.raises(Refused):
        closure_sweep.close_settled_report(_Client(reads), entry, row)


def test_the_handler_closes_a_triage_whose_sample_left_failed_and_records_it():
    row = _triage()
    sample = {"id": SAMPLE, "status": "done"}
    entry = _entry_for(row, parents={SAMPLE: sample})
    client = _Client(_reads_for(row, sample=sample))
    closure_sweep.close_settled_report(client, entry, row)
    ((_, status, _, kw),) = client.calls
    assert status == "cancelled"
    proof = kw["fields"]["closure_evidence"]
    assert proof["sample_job_id"] == SAMPLE and proof["sample_status"] == "done"
    assert proof["reason"] == "settled_report:triage_sample_left_failed"


@pytest.mark.parametrize("status", ["failed", "dead-letter"])
def test_the_handler_refuses_a_triage_whose_sample_is_failing_again(status):
    row = _triage()
    entry = _entry_for(row, parents={SAMPLE: {"id": SAMPLE, "status": "done"}})
    client = _Client(_reads_for(row, sample={"id": SAMPLE, "status": status}))
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, row)
    assert "sample_still_failing" in str(why.value)
    assert client.calls == []


def test_the_handler_refuses_an_unreadable_sample_and_a_sample_that_is_not_the_rows():
    row = _triage()
    entry = _entry_for(row, parents={})
    reads = _reads_for(row)
    reads[f"/v1/jobs/{SAMPLE}"] = bus_client.BusCallError("HTTP 404", status=404, detail="Not Found")
    with pytest.raises(Refused):
        closure_sweep.close_settled_report(_Client(reads), entry, row)
    entry["inputs"]["sample_job_id"] = "01a1b427-0000-7d66-a4c2-7b53f14b0c7d"
    entry["outcome"]["evidence"]["sample_job_id"] = "01a1b427-0000-7d66-a4c2-7b53f14b0c7d"
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(_Client(_reads_for(row)), entry, row)
    assert "sample_mismatch" in str(why.value)


def test_the_handler_refuses_a_young_review_child_even_with_a_forged_entry():
    old = _review_child(age_h=167.0)
    young = _review_child(age_h=0.01)
    entry = _entry_for(old, parents={old["parent_job_id"]: _parent("failed")})
    entry["job_id"] = young["id"]
    client = _Client(_reads_for(young, parent=_parent("failed")))
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, young)
    assert "report_too_young" in str(why.value)
    assert client.calls == []


# --- the loop's own hourly cap -----------------------------------------------------------------------------------


def test_the_hourly_cap_defaults_to_sixty_and_follows_the_env(monkeypatch):
    assert closure_sweep.settle_hourly_cap() == 60
    monkeypatch.setenv("HIVE_CP_SETTLE_REPORTS_PER_HOUR", "7")
    assert closure_sweep.settle_hourly_cap() == 7
    monkeypatch.setenv("HIVE_CP_SETTLE_REPORTS_PER_HOUR", "0")
    assert closure_sweep.settle_hourly_cap() == 0
    # a SET value that cannot be read fails closed (see the follow-up tests below)
    for junk in ("many", "-3", ""):
        monkeypatch.setenv("HIVE_CP_SETTLE_REPORTS_PER_HOUR", junk)
        assert closure_sweep.settle_hourly_cap() == 0


def test_the_handler_refuses_once_the_hourly_cap_is_spent(monkeypatch):
    monkeypatch.setenv("HIVE_CP_SETTLE_REPORTS_PER_HOUR", "2")
    rows = [_triage(age_h=100.0 + i, kind=f"triage:k{i}") for i in range(3)]
    entries = [_entry_for(row) for row in rows]  # decided together, before any of them is closed
    results = []
    for row, entry in zip(rows, entries, strict=True):
        client = _Client(_reads_for(row))
        try:
            closure_sweep.close_settled_report(client, entry, row)
            results.append(("closed", len(client.calls)))
        except Refused as exc:
            results.append((str(exc), len(client.calls)))
    assert results[0] == ("closed", 1) and results[1] == ("closed", 1)
    assert "hourly_cap:2" in results[2][0] and results[2][1] == 0


def test_a_refused_close_spends_no_hourly_budget(monkeypatch):
    monkeypatch.setenv("HIVE_CP_SETTLE_REPORTS_PER_HOUR", "1")
    row = _triage()
    client = _Client(_reads_for(row), response={"skipped_conflict": [row["id"]]})
    with pytest.raises(Refused):
        closure_sweep.close_settled_report(client, _entry_for(row), row)
    assert closure_sweep._SETTLE_STAMPS == []


def test_the_hourly_budget_returns_as_the_hour_passes(monkeypatch):
    monkeypatch.setenv("HIVE_CP_SETTLE_REPORTS_PER_HOUR", "1")
    clock = {"now": NOW}
    monkeypatch.setattr(closure_sweep, "_wall_clock", lambda: clock["now"])
    row = _triage()
    other = _triage(kind="triage:other")
    first, second = _entry_for(row), _entry_for(other)
    closure_sweep.close_settled_report(_Client(_reads_for(row)), first, row)
    with pytest.raises(Refused):
        closure_sweep.close_settled_report(_Client(_reads_for(other)), second, other)
    clock["now"] = NOW + 3601.0
    closure_sweep.close_settled_report(_Client(_reads_for(other)), second, other)


def test_the_decision_defers_what_the_hourly_cap_leaves_no_room_for(monkeypatch):
    monkeypatch.setenv("HIVE_CP_SETTLE_REPORTS_PER_HOUR", "3")
    closure_sweep._SETTLE_STAMPS.extend([NOW - 60.0, NOW - 120.0])  # two settled this hour, one left
    rows = [_triage(age_h=100.0 + i, kind=f"triage:k{i}") for i in range(3)]
    decisions, summary = _run(rows)
    assert len(_closes(decisions)) == 1
    assert summary["report_settled_deferred"] == 2


# ----------------------------------------------------------------------------------------------
# the whole sweep, through ``decide`` and its bus reads
# ----------------------------------------------------------------------------------------------


class _FakeConn:
    async def execute(self, sql, params=()):
        class _Cursor:
            def fetchall(self):
                return []

        return _Cursor()


def _get_for(rows, jobs):
    """A bus GET over a fake bus: the needs-review listing, a row's children, a single job (None = 404)."""

    def get(path):
        path = str(path)
        if path.startswith("/v1/jobs?status=needs-review"):
            return {"jobs": [dict(r) for r in rows], "total": len(rows)}
        if "parent_job_id=" in path:
            return {"jobs": [], "total": 0}
        if path.startswith("/v1/jobs/"):
            job = jobs.get(path.rsplit("/", 1)[1])
            return dict(job) if job is not None else None
        return None

    return get


def test_decide_closes_report_rows_from_the_bus_reads_and_counts_them():
    child = _review_child()
    triage = _triage()
    young = _triage(age_h=1.0, kind="triage:fresh")
    live = _review_child(age_h=50.0, parent="01a1ffff-0000-7000-8000-000000000001")
    live["id"] = _v7(NOW - 50 * HOUR, "77")
    jobs = {
        child["parent_job_id"]: _parent("failed", jid=child["parent_job_id"]),
        live["parent_job_id"]: _parent("running", jid=live["parent_job_id"]),
    }
    rows = [child, triage, young, live]

    async def scenario():
        return await closure_sweep.decide(_FakeConn(), rows, now=NOW, get=_get_for(rows, jobs), pick=lambda r: [])

    entries, reason = asyncio.run(scenario())
    assert reason is None
    closed = {e["job_id"] for e in entries if e["action"] == closure_sweep.ACT_CLOSE_SETTLED_REPORT}
    assert closed == {child["id"], triage["id"]}
    summary = entries[-1]["outcome"]
    assert summary["report_settled_closed"] == 2
    assert entries[-1]["inputs"]["report_settled_closed"] == 2
    assert summary["unexplained"] == []


def test_decide_never_closes_on_a_failed_parent_read():
    child = _review_child()
    rows = [child]

    def get(path):
        if str(path).startswith("/v1/jobs?status=needs-review"):
            return {"jobs": rows, "total": 1}
        if "parent_job_id=" in str(path):
            return {"jobs": [], "total": 0}
        raise RuntimeError("bus down")

    entries, _ = asyncio.run(closure_sweep.decide(_FakeConn(), rows, now=NOW, get=get, pick=lambda r: []))
    assert [e for e in entries if e["action"] == closure_sweep.ACT_CLOSE_SETTLED_REPORT] == []


def test_decide_reads_the_parent_through_the_strict_read_when_it_is_given():
    """A 404 that is not the bus's ``job not found`` raises there: the sweep closes nothing on it."""
    child = _review_child()
    triage = _triage()
    rows = [child, triage]
    seen = []

    def strict(path):
        seen.append(str(path))
        raise ValueError(f"GET {path} answered 404 without a 'job not found' detail")

    def lenient(path):  # a get() that answers None for any 404, as ``bus_get`` does
        return _get_for(rows, {})(path)

    entries, _ = asyncio.run(
        closure_sweep.decide(_FakeConn(), rows, now=NOW, get=lenient, parent_get=strict, pick=lambda r: [])
    )
    assert [e for e in entries if e["action"] == closure_sweep.ACT_CLOSE_SETTLED_REPORT] == []
    assert any(child["parent_job_id"] in path for path in seen) and any(SAMPLE in path for path in seen)
    # without the strict read, the lenient one reads both as purged and closes both (the tick's wiring injects it)
    entries, _ = asyncio.run(closure_sweep.decide(_FakeConn(), rows, now=NOW, get=lenient, pick=lambda r: []))
    assert len([e for e in entries if e["action"] == closure_sweep.ACT_CLOSE_SETTLED_REPORT]) == 2


def test_the_runner_wires_the_strict_read_over_the_real_http_get_only():
    import functools

    from hive.cp import runner

    real = functools.partial(runner.bus_get, "http://bus.test:5005", timeout=7.0)
    kwargs = runner.decider_kwargs(closure_sweep.decide, bus=None, backlog_get=real, git_proof=None)
    assert kwargs["get"] is real
    strict = kwargs["parent_get"]
    assert strict.func is runner.bus_get_job and strict.args == ("http://bus.test:5005",)
    assert strict.keywords["timeout"] == 7.0
    # a test's injected get (or no get at all) keeps answering for itself
    assert "parent_get" not in runner.decider_kwargs(closure_sweep.decide, bus=None, backlog_get=lambda p: None)
    assert "parent_get" not in runner.decider_kwargs(closure_sweep.decide, bus=None, backlog_get=None)


def _http_404(body):
    import io
    import urllib.error

    return urllib.error.HTTPError("http://bus.test/v1/jobs/x", 404, "Not Found", {}, io.BytesIO(body))


@pytest.mark.parametrize(
    "body,gone",
    [
        (b'{"detail": "job not found: 01a1b49a"}', True),
        (b'{"detail": "Job Not Found"}', True),
        (b'{"detail": "Not Found"}', False),  # a framework route miss: a wrong URL
        (b"<html>404 from the proxy</html>", False),
        (b"", False),
    ],
)
def test_bus_get_job_is_gone_only_on_the_bus_detail(monkeypatch, body, gone):
    import urllib.request

    from hive.cp import runner

    def refuse(request, timeout=None):
        raise _http_404(body)

    monkeypatch.setattr(urllib.request, "urlopen", refuse)
    if gone:
        assert runner.bus_get_job("http://bus.test", "/v1/jobs/x") is None
    else:
        with pytest.raises(ValueError):
            runner.bus_get_job("http://bus.test", "/v1/jobs/x")
        # ... while the old read keeps answering None for any 404 (its other callers rely on it)
        assert runner.bus_get("http://bus.test", "/v1/jobs/x") is None


# ----------------------------------------------------------------------------------------------
# lane B's follow-ups (2026-11-14): the handler decides on the BUS row, re-read by id
# ----------------------------------------------------------------------------------------------


def _lifecycle(row):
    """The row the executor hands a handler in production: ``job_id``, no ``id``, no ``result``, no ``description``
    (``runner.lifecycle_rows`` + ``EXTRA_COLUMNS``)."""
    return {
        "job_id": row["id"],
        "state": "needs_review",
        "status": row["status"],
        "kind": row["kind"],
        "repo": row.get("repo"),
        "head_branch": row.get("head_branch"),
        "parent_job_id": row.get("parent_job_id"),
    }


def test_P1f_a_parent_that_names_the_child_at_write_time_refuses_a_lifecycle_shaped_row():
    """The plan was made against a failed parent that waits on nothing; the parent is re-read at write time and now
    names this child as its ``review_job_id``. The guard used to see ``id`` empty on the lifecycle row, so its
    "already consumed" branch settled the child; it must see the bus row (and refuse)."""
    row = _review_child()
    entry = _entry_for(row, parents={row["parent_job_id"]: _parent("failed")})
    waiting = _parent("failed", result={"review_state": {"review_job_id": row["id"]}})
    client = _Client(_reads_for(row, parent=waiting))
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, _lifecycle(row))
    assert "parent_may_adopt_child" in str(why.value)
    assert client.calls == []


def test_a_lifecycle_shaped_row_still_closes_when_the_bus_row_proves_it():
    row = _review_child()
    entry = _entry_for(row, parents={row["parent_job_id"]: _parent("failed")})
    client = _Client(_reads_for(row, parent=_parent("failed")))
    closure_sweep.close_settled_report(client, entry, _lifecycle(row))
    ((ids, status, _reason, kw),) = client.calls
    assert ids == [row["id"]] and status == "cancelled"
    assert kw["fields"]["closure_evidence"]["parent_status"] == "failed"


def test_the_guard_reads_the_re_read_row_not_the_row_the_executor_passed():
    """Both shapes agree: the verdict is the bus row's, whichever copy the executor holds."""
    row = _review_child()
    entry = _entry_for(row, parents={row["parent_job_id"]: _parent("failed")})
    waiting = _parent("failed", result={"review_state": {"review_job_id": row["id"]}})
    for shaped in (row, _lifecycle(row)):
        client = _Client(_reads_for(row, parent=waiting))
        with pytest.raises(Refused):
            closure_sweep.close_settled_report(client, entry, shaped)
        assert client.calls == []


def test_a_child_that_cannot_be_re_read_is_never_settled():
    row = _review_child()
    entry = _entry_for(row, parents={row["parent_job_id"]: _parent("failed")})
    for failure in (
        bus_client.BusCallError("HTTP 500", status=500),
        RuntimeError("socket reset"),
        bus_client.BusCallError("HTTP 404", status=404, detail="Not Found"),  # a proxy's 404 is not "gone"
    ):
        reads = _reads_for(row, parent=_parent("failed"))
        reads[f"/v1/jobs/{row['id']}"] = failure
        client = _Client(reads)
        with pytest.raises(Refused) as why:
            closure_sweep.close_settled_report(client, entry, _lifecycle(row))
        assert "child_unreadable" in str(why.value)
        assert client.calls == []


def test_a_child_the_bus_no_longer_has_is_gone_not_settled():
    row = _review_child()
    entry = _entry_for(row, parents={row["parent_job_id"]: _parent("failed")})
    reads = _reads_for(row, parent=_parent("failed"))
    del reads[f"/v1/jobs/{row['id']}"]  # the stub answers 404 "job not found"
    client = _Client(reads)
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, _lifecycle(row))
    assert "job_gone" in str(why.value)
    assert client.calls == []


def test_a_child_that_moved_or_changed_parent_since_the_decision_is_refused():
    row = _review_child()
    entry = _entry_for(row, parents={row["parent_job_id"]: _parent("failed")})
    moved = {**row, "status": "running"}
    client = _Client(_reads_for(row, parent=_parent("failed")) | {f"/v1/jobs/{row['id']}": moved})
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, _lifecycle(row))
    assert "not_needs_review" in str(why.value)
    reparented = {**row, "parent_job_id": "01a1b49a-0000-7bb9-b860-eb5e24915837"}
    client = _Client(_reads_for(row, parent=_parent("failed")) | {f"/v1/jobs/{row['id']}": reparented})
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, _lifecycle(row))
    assert "parent_state_changed" in str(why.value)
    assert client.calls == []


def test_a_re_read_row_that_became_lane_b_is_refused_whatever_the_executor_passed():
    row = _review_child()
    entry = _entry_for(row, parents={row["parent_job_id"]: _parent("failed")})
    lane_b = {**row, "repo": "riskyeats"}
    client = _Client(_reads_for(row, parent=_parent("failed")) | {f"/v1/jobs/{row['id']}": lane_b})
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, _lifecycle(row))
    assert bus_client.LANE_B_REASON in str(why.value)
    assert client.calls == []


def test_the_triage_sample_check_runs_on_the_re_read_description_for_a_lifecycle_row():
    """The lifecycle row has no ``description``, so the old check (``if row.get("description")``) never ran."""
    row = _triage()
    other = "01a1b427-0000-7d66-a4c2-7b53f14b0c7d"
    entry = _entry_for(row, parents={SAMPLE: {"id": SAMPLE, "status": "done"}})
    swapped = {**row, "description": f"HIVE AUTO-TRIAGE\nSample failed job id: {other}\n"}
    client = _Client(_reads_for(row, sample={"id": SAMPLE, "status": "done"}) | {f"/v1/jobs/{row['id']}": swapped})
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, _lifecycle(row))
    assert "sample_mismatch" in str(why.value)
    assert client.calls == []
    # a re-read row that names no sample at all is unreadable too: refused, not waved through
    blank = {**row, "description": "HIVE AUTO-TRIAGE - nothing sampled"}
    client = _Client(_reads_for(row, sample={"id": SAMPLE, "status": "done"}) | {f"/v1/jobs/{row['id']}": blank})
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, _lifecycle(row))
    assert "sample_mismatch" in str(why.value)


def test_a_lifecycle_shaped_triage_row_closes_when_the_re_read_description_agrees():
    row = _triage()
    entry = _entry_for(row, parents={SAMPLE: {"id": SAMPLE, "status": "done"}})
    client = _Client(_reads_for(row, sample={"id": SAMPLE, "status": "done"}))
    closure_sweep.close_settled_report(client, entry, _lifecycle(row))
    assert len(client.calls) == 1


# --- the hourly cap's env and memory --------------------------------------------------------------------------


@pytest.mark.parametrize("junk", ["-1", "abc", "", "  ", "inf", "-inf", "nan", "1e999"])
def test_an_unreadable_hourly_cap_fails_closed_and_warns_once(monkeypatch, caplog, junk):
    monkeypatch.setenv("HIVE_CP_SETTLE_REPORTS_PER_HOUR", junk)
    with caplog.at_level("WARNING", logger="hive.cp.closure_sweep"):
        assert closure_sweep.settle_hourly_cap() == 0
        assert closure_sweep.settle_hourly_cap() == 0
    warnings = [r for r in caplog.records if "HIVE_CP_SETTLE_REPORTS_PER_HOUR" in r.getMessage()]
    assert len(warnings) == 1


def test_a_huge_hourly_cap_is_capped_and_a_float_is_truncated(monkeypatch):
    for huge in ("1e9", "100000", "601"):
        monkeypatch.setenv("HIVE_CP_SETTLE_REPORTS_PER_HOUR", huge)
        assert closure_sweep.settle_hourly_cap() == closure_sweep.MAX_SETTLE_HOURLY_CAP == 600
    monkeypatch.setenv("HIVE_CP_SETTLE_REPORTS_PER_HOUR", "600")
    assert closure_sweep.settle_hourly_cap() == 600
    monkeypatch.setenv("HIVE_CP_SETTLE_REPORTS_PER_HOUR", "2.9")
    assert closure_sweep.settle_hourly_cap() == 2
    monkeypatch.delenv("HIVE_CP_SETTLE_REPORTS_PER_HOUR")
    assert closure_sweep.settle_hourly_cap() == 60


def test_a_zero_hourly_cap_closes_nothing_at_the_handler(monkeypatch):
    row = _triage()
    entry = _entry_for(row)  # decided before the cap was broken
    monkeypatch.setenv("HIVE_CP_SETTLE_REPORTS_PER_HOUR", "abc")
    client = _Client(_reads_for(row))
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, _lifecycle(row))
    assert "hourly_cap:0" in str(why.value)
    assert client.calls == []


def test_future_stamps_are_kept_and_counted():
    """A replayed or older ``now`` must not erase the memory of settles that already happened."""
    closure_sweep._SETTLE_STAMPS.extend([NOW + 120.0] * 60)
    assert closure_sweep._settled_in_last_hour(NOW) == 60
    assert len(closure_sweep._SETTLE_STAMPS) == 60
    closure_sweep._SETTLE_STAMPS.append(NOW - 3600.0)  # exactly an hour old: dropped
    assert closure_sweep._settled_in_last_hour(NOW) == 60


def test_the_handler_refuses_when_future_stamps_fill_the_cap(monkeypatch):
    row = _triage()
    entry = _entry_for(row)
    monkeypatch.setenv("HIVE_CP_SETTLE_REPORTS_PER_HOUR", "3")
    closure_sweep._SETTLE_STAMPS.extend([NOW + 5.0] * 3)
    client = _Client(_reads_for(row))
    with pytest.raises(Refused) as why:
        closure_sweep.close_settled_report(client, entry, _lifecycle(row))
    assert "hourly_cap:3" in str(why.value)


# --- the sampled failure id: exactly one, or unreadable ---------------------------------------------------------


def test_a_triage_description_naming_two_different_samples_is_unreadable_and_kept():
    other = "01a1b427-0000-7d66-a4c2-7b53f14b0c7d"
    row = _triage(
        description=f"HIVE AUTO-TRIAGE\nSample failed job id: {SAMPLE}\nearlier report:\nSample failed job id: {other}\n"
    )
    assert closure_sweep.dc.triage_sample_id(dict(row)) == ""
    decisions, _ = _run([row], parents={})
    assert _closes(decisions) == []


def test_the_same_sample_named_twice_is_still_that_sample():
    row = _triage(description=f"Sample failed job id: {SAMPLE}\nSample failed job id: {SAMPLE.upper()}\n")
    assert closure_sweep.dc.triage_sample_id(dict(row)).lower() == SAMPLE
