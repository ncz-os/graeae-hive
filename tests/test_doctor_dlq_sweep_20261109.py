"""The dead-letter remediation sweep: one sweep, every row explained (2026-11-09 21:20Z item 4).

"dead letters need to be remediated": each dead-letter gets reclassified /
requeued / purged WITH A REASON within one sweep, and nothing sits in
dead-letter unexplained. The pre-existing per-cycle handler could strand rows
behind its caps with no recorded reason, leave protected rows at a log line,
and -- with ``DLQ_APPLY`` defaulting to 0 -- never act at all. The sweep gives
every scanned row an action or an explicit explanation and reports the proof
(``unexplained == []``) in its summary.
"""

from __future__ import annotations

from hive.workers import doctor


def _dl(jid, kind="build:x", **result):
    return {
        "id": jid,
        "kind": kind,
        "status": "dead-letter",
        "project": None,
        "result": {"dead_letter": True, **result},
    }


#: deterministic classifier inputs: transient -> resubmit, unschedulable ->
#: remove, odd -> needs-review (see classify_dead_letter's vocab)
def _queue():
    return [
        _dl("j1", error="connection refused by daemon.sock"),
        _dl("j2", last_decline_reason="no_repo_mapping"),
        _dl("j3", error="something odd"),
    ]


class _FakeState:
    def __init__(self):
        self.marks = {}
        self.loaded_ok = True
        self.persist_ok = True

    def seen(self, key, ttl=None):
        return key in self.marks

    def mark(self, key, ttl=None, at=None):
        self.marks[key] = at if at is not None else 1.0
        return self.marks[key]


class _FakeApprovals:
    def __init__(self, block: str | None = None):
        self.block = block
        self.calls = []

    def require(self, action, job_ids=None):
        self.calls.append((action, tuple(job_ids or ())))
        return self.block


def _sweep(monkeypatch, jobs, *, dry_run=None, approvals=None, state=None):
    """Drive one sweep over ``jobs`` with the bus/telemetry faked; returns
    ``(summary, remediate_calls, http_calls, broadcasts)``."""
    calls: list[tuple] = []
    http_calls: list[tuple] = []
    broadcasts: list[tuple] = []
    approvals = approvals or _FakeApprovals()

    def _fake_remediate(job, decision, reason, apply=None):
        calls.append((job["id"], decision, reason, apply))
        if approvals.block:
            return f"REFUSED: {approvals.block}"
        if apply is False:
            return f"DLQ_DRY_RUN: would {decision} ({reason})"
        return f"ok:{decision}"

    monkeypatch.setattr(doctor, "STATE", state or _FakeState())
    monkeypatch.setattr(doctor, "DLQ_PROTECT_KIND_PREFIXES", ("p3-",))
    monkeypatch.setattr(doctor, "DLQ_PROTECT_PROJECTS", frozenset())
    monkeypatch.setattr(doctor, "retry_budget_exhausted", lambda job: False)
    monkeypatch.setattr(doctor, "fetch_dead_letter_jobs", lambda limit=200: list(jobs))
    monkeypatch.setattr(doctor, "remediate_dead_letter", _fake_remediate)
    monkeypatch.setattr(doctor, "APPROVALS", approvals)
    monkeypatch.setattr(
        doctor, "broadcast_doctor_message", lambda kind, payload: broadcasts.append((kind, payload))
    )
    monkeypatch.setattr(
        doctor,
        "_http",
        lambda method, path, body=None, timeout=15.0: http_calls.append((method, path, body)) or (200, {}),
    )
    summary = doctor.run_dead_letter_sweep(dry_run=dry_run)
    return summary, calls, http_calls, broadcasts


def test_every_actionable_row_gets_a_verb_with_a_reason(monkeypatch):
    summary, calls, _, _ = _sweep(monkeypatch, _queue(), dry_run=True)
    got = {jid: (d, r) for jid, d, r, _ in calls}
    assert got["j1"][0] == "resubmit"
    assert got["j2"][0] == "remove"
    assert got["j3"][0] == "needs-review"
    for jid, (_decision, reason) in got.items():
        assert reason, f"{jid} remediated without a reason"
    assert summary["acted_or_explained"] == 3
    assert summary["unexplained"] == []


def test_the_guarantee_holds_for_a_mixed_queue(monkeypatch):
    jobs = _queue() + [
        _dl("j4", kind="p3-image-verify"),  # owner-protected
        {"id": "", "kind": "build:x", "result": {}},  # malformed
    ]
    summary, calls, _, broadcasts = _sweep(monkeypatch, jobs, dry_run=True)
    assert summary["unexplained"] == []
    assert summary["acted_or_explained"] == 5
    assert sorted(jid for jid, _, _, _ in calls) == ["j1", "j2", "j3"]
    prot = [p for _, p in broadcasts if p.get("decision") == "protected"]
    assert prot and prot[0]["reason"]
    mal = [p for _, p in broadcasts if p.get("decision") == "malformed"]
    assert mal, "an id-less row still gets its explanation"


def test_protected_rows_carry_an_explanation_not_an_action(monkeypatch):
    jobs = [_dl("job-p3", kind="p3-image-verify")]
    summary, calls, _, broadcasts = _sweep(monkeypatch, jobs, dry_run=True)
    assert calls == []
    assert summary["protected"] == 1
    assert summary["unexplained"] == []
    (kind, payload), = broadcasts
    assert kind == "doctor.dlq"
    assert payload["decision"] == "protected"
    assert "owner" in payload["reason"]


def test_a_refused_purge_is_explained_with_the_refusal(monkeypatch):
    jobs = [_dl("j2", last_decline_reason="no_repo_mapping")]  # -> remove
    approvals = _FakeApprovals(block="dlq_remove needs operator approval")
    summary, calls, _, broadcasts = _sweep(monkeypatch, jobs, approvals=approvals, dry_run=False)
    assert calls and calls[0][1] == "remove"
    assert summary["refused"] == 1
    assert summary["unexplained"] == []
    ref = [p for _, p in broadcasts if p.get("decision") == "remove"]
    assert ref and "approval" in ref[0]["outcome"]


def test_dry_run_explains_without_writing(monkeypatch):
    state = _FakeState()
    summary, calls, http_calls, _ = _sweep(monkeypatch, _queue(), dry_run=True, state=state)
    assert calls and all(apply is False for _, _, _, apply in calls)
    assert http_calls == []
    assert summary["dry_run"] is True
    assert summary["acted"] == 0, "a dry-run disposition is never an action"
    assert summary["explained"] == 3
    assert summary["unexplained"] == []
    # review finding (2026-11-09): a dry-run records NO durable decision --
    # marking rows decided here would hide them from the live sweep for the
    # whole seen window after the switch flips
    assert state.marks == {}


def test_already_decided_rows_are_explained_not_redecided(monkeypatch):
    state = _FakeState()
    summary, calls, _, _ = _sweep(monkeypatch, _queue(), dry_run=False, state=state)
    assert len(calls) == 3
    assert summary["acted"] == 3, "a live sweep records its decisions"
    summary2, calls2, _, _ = _sweep(monkeypatch, _queue(), dry_run=False, state=state)
    assert calls2 == []
    assert summary2["already_decided"] == 3
    assert summary2["unexplained"] == []


def test_remediation_writes_reasons_on_the_wire(monkeypatch):
    """Through the REAL remediate_dead_letter: every admin verb carries a reason."""
    jobs = [_dl("j1", error="connection refused by daemon.sock")]
    monkeypatch.setattr(doctor, "STATE", _FakeState())
    monkeypatch.setattr(doctor, "DLQ_PROTECT_KIND_PREFIXES", ())
    monkeypatch.setattr(doctor, "DLQ_PROTECT_PROJECTS", frozenset())
    monkeypatch.setattr(doctor, "fetch_dead_letter_jobs", lambda limit=200: list(jobs))
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **k: None)
    monkeypatch.setattr(doctor, "retry_budget_exhausted", lambda job: False)
    monkeypatch.setattr(doctor, "APPROVALS", _FakeApprovals())
    http_calls: list[tuple] = []
    monkeypatch.setattr(
        doctor,
        "_http",
        lambda method, path, body=None, timeout=15.0: http_calls.append((method, path, body)) or (200, {}),
    )
    summary = doctor.run_dead_letter_sweep(dry_run=False)
    assert summary["unexplained"] == []
    (method, path, body), = http_calls
    assert method == "POST"
    assert "requeue" in path
    assert "reason" in body and body["reason"]


def test_one_bad_row_does_not_abort_the_sweep(monkeypatch):
    """Review finding (2026-11-09): one exception must not strand the queue."""
    state = _FakeState()
    calls: list[tuple] = []
    monkeypatch.setattr(doctor, "STATE", state)
    monkeypatch.setattr(doctor, "DLQ_PROTECT_KIND_PREFIXES", ("p3-",))
    monkeypatch.setattr(doctor, "DLQ_PROTECT_PROJECTS", frozenset())
    monkeypatch.setattr(doctor, "retry_budget_exhausted", lambda job: False)
    monkeypatch.setattr(doctor, "fetch_dead_letter_jobs", lambda limit=200: _queue())
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **k: None)

    def _flaky(job, decision, reason, apply=None):
        calls.append(job["id"])
        if job["id"] == "j2":
            raise RuntimeError("bus hiccup")
        return f"ok:{decision}"

    monkeypatch.setattr(doctor, "remediate_dead_letter", _flaky)
    summary = doctor.run_dead_letter_sweep(dry_run=False)
    assert calls == ["j1", "j2", "j3"], "the sweep continued past the bad row"
    assert summary["errors"] == 1
    assert summary["acted"] == 2
    assert summary["unexplained"] == []


def test_dry_run_never_touches_protection_violations(monkeypatch):
    """The protection handler purges/cancels/re-dispatches: a dry-run must not
    call it, must record no decision, and must still explain the row."""
    state = _FakeState()
    handled: list[str] = []
    monkeypatch.setattr(doctor, "STATE", state)
    monkeypatch.setattr(doctor, "DLQ_PROTECT_KIND_PREFIXES", ("p3-",))
    monkeypatch.setattr(doctor, "DLQ_PROTECT_PROJECTS", frozenset())
    monkeypatch.setattr(doctor, "fetch_dead_letter_jobs", lambda limit=200: [_dl("jv")])
    monkeypatch.setattr(doctor, "is_protection_violation", lambda job: True)
    monkeypatch.setattr(doctor, "handle_protection_violation", lambda job: handled.append(job["id"]) or "ok")
    monkeypatch.setattr(
        doctor, "broadcast_doctor_message", lambda kind, payload: None
    )
    summary = doctor.run_dead_letter_sweep(dry_run=True)
    assert handled == []
    assert state.marks == {}
    assert summary["unexplained"] == []
    assert summary["explained"] == 1


def test_live_protection_rows_are_handled_but_not_marked_decided(monkeypatch):
    """The per-cycle semantics: the durable protection markers own the dedupe,
    so the sweep never records a DLQ decision for these rows."""
    state = _FakeState()
    handled: list[str] = []
    monkeypatch.setattr(doctor, "STATE", state)
    monkeypatch.setattr(doctor, "DLQ_PROTECT_KIND_PREFIXES", ("p3-",))
    monkeypatch.setattr(doctor, "DLQ_PROTECT_PROJECTS", frozenset())
    monkeypatch.setattr(doctor, "fetch_dead_letter_jobs", lambda limit=200: [_dl("jv")])
    monkeypatch.setattr(doctor, "is_protection_violation", lambda job: True)
    monkeypatch.setattr(doctor, "handle_protection_violation", lambda job: handled.append(job["id"]) or "ok")
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda kind, payload: None)
    summary = doctor.run_dead_letter_sweep(dry_run=False)
    assert handled == ["jv"]
    assert state.marks == {}
    assert summary["acted"] == 1
