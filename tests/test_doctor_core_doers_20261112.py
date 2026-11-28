"""Characterisation pins for the doers cluster (doctor_core move piece 7b, 2026-11-12).

The pattern is the one from pieces 6/7a: one doctor-side ORACLE per behaviour
(green on the base commit -- these exercise the pre-move ``hive.workers.doctor``
functions through their patchable globals) and one ``doctor_core`` TWIN that
drives the moved implementation through its seam parameters (RED on base with
``AttributeError``, green once the move lands).

The oracles deliberately patch ``doctor.*`` globals rather than passing seams:
after the move they run through the doctor's call-time wrappers, so a red here
would mean a patch site was NOT forwarded -- exactly what these pins guard.
"""
import json

import pytest

from hive.core import doctor_core
from hive.workers import doctor


# --------------------------------------------------------------------------
# stubs
# --------------------------------------------------------------------------


class _FakeState:
    """The store surface the doers touch: loaded/persist flags + marks."""

    def __init__(self, loaded_ok=True, persist_ok=True, reason=None):
        self.loaded_ok = loaded_ok
        self.persist_ok = persist_ok
        self.unavailable_reason = reason
        self.marks = []
        self.touches = []
        self.lasts = {}
        self.windows = {}

    def mark(self, key, ttl=None, at=None):
        self.marks.append((key, ttl, at))
        stamp = at if at is not None else 1000.0
        self.lasts[key] = stamp
        return stamp

    def touch(self, key, ttl=None, at=None):
        self.touches.append((key, ttl, at))
        return at if at is not None else 1000.0

    def last_mark(self, key):
        return self.lasts.get(key)

    def timestamps(self, key, ttl=None):
        return self.windows.get(key, [])


class _FakeApprovals:
    def __init__(self, block=""):
        self.block = block
        self.seen = []

    def require(self, intent, **kw):
        self.seen.append((intent, kw))
        return self.block


class _Http:
    """``handler(method, path, body) -> (status, body)`` recorder."""

    def __init__(self, handler=None):
        self.handler = handler or (lambda m, p, b=None: (200, {}))
        self.calls = []

    def __call__(self, method, path, body=None, timeout=15.0):
        self.calls.append((method, path, body))
        return self.handler(method, path, body)


def _recorder():
    seen = []

    def _fn(*a, **k):
        seen.append((a, k))
        return "recorded"

    return seen, _fn


# --------------------------------------------------------------------------
# retry budget
# --------------------------------------------------------------------------


def test_doers_retry_budget_oracle():
    assert doctor.retry_budget_exhausted({"max_retries": 0}) is True
    assert doctor.retry_budget_exhausted({"max_retries": 2, "retry_count": 2}) is True
    assert doctor.retry_budget_exhausted({"max_retries": 2, "retry_count": 1}) is False
    assert doctor.retry_budget_exhausted({}) is True  # unreadable fails closed


def test_doers_retry_budget_core():
    assert doctor_core.retry_budget_exhausted({"max_retries": 0}) is True
    assert doctor_core.retry_budget_exhausted({"max_retries": 2, "retry_count": 2}) is True
    assert doctor_core.retry_budget_exhausted({"max_retries": 2, "retry_count": 1}) is False
    assert doctor_core.retry_budget_exhausted({}) is True


def test_doers_retry_budget_note_oracle():
    assert doctor._retry_budget_note({"max_retries": 2, "retry_count": 1}) == "max_retries=2 retry_count=1"
    assert doctor._retry_budget_note({}) == "max_retries=None retry_count=None"


def test_doers_retry_budget_note_core():
    assert doctor_core.retry_budget_note({"max_retries": 2, "retry_count": 1}) == "max_retries=2 retry_count=1"
    assert doctor_core.retry_budget_note({}) == "max_retries=None retry_count=None"


# --------------------------------------------------------------------------
# children_of (the 2026-11-11 empty-pid fix)
# --------------------------------------------------------------------------


def _children_http():
    def handler(m, p, b=None):
        if m == "GET" and "parent_job_id=p1" in p:
            return 200, {"jobs": [{"id": "c1"}, {"id": "c2"}, {"id": "c1"}]}
        return 200, {"jobs": []}

    return _Http(handler)


def test_doers_children_of_oracle(monkeypatch):
    http = _children_http()
    monkeypatch.setattr(doctor, "_http", http)
    monkeypatch.setattr(doctor, "dlq_protected", lambda j: j.get("id") == "c2")
    found = doctor._children_of(["", "  ", "p1", "p1"])
    assert found == ["c1"]
    # the empty/whitespace parents never reach the bus (2026-11-11); the
    # duplicate parent is walked twice -- the DEDUP is on the child ids
    assert [c[1] for c in http.calls] == [
        "/v1/jobs?parent_job_id=p1&limit=200",
        "/v1/jobs?parent_job_id=p1&limit=200",
    ]


def test_doers_children_of_core():
    http = _children_http()
    found = doctor_core.children_of(
        ["", "  ", "p1", "p1"], http=http, dlq_fn=lambda j: j.get("id") == "c2"
    )
    assert found == ["c1"]
    assert [c[1] for c in http.calls] == [
        "/v1/jobs?parent_job_id=p1&limit=200",
        "/v1/jobs?parent_job_id=p1&limit=200",
    ]


# --------------------------------------------------------------------------
# apply_release / release plumbing
# --------------------------------------------------------------------------


def test_doers_apply_release_triage_wrapper_oracle(monkeypatch):
    seen = []
    monkeypatch.setattr(
        doctor, "action_resubmit_jobs", lambda base: seen.append(base) or f"resubmitted {base}"
    )
    text, released = doctor.apply_release("w1", True, "build:widget", ["zeroclaw"])
    assert (text, released) == ("resubmitted build:widget", False)
    assert seen == ["build:widget"]


def test_doers_apply_release_triage_wrapper_core():
    seen = []
    text, released = doctor_core.apply_release(
        "w1",
        True,
        "build:widget",
        ["zeroclaw"],
        resubmit_fn=lambda base: seen.append(base) or f"resubmitted {base}",
        release_fn=lambda *a, **k: pytest.fail("the wrapper must not release"),
        http=_Http(),
    )
    assert (text, released) == ("resubmitted build:widget", False)
    assert seen == ["build:widget"]


def test_doers_apply_release_direct_claim_oracle(monkeypatch):
    monkeypatch.setattr(doctor, "_release_job", lambda jid, kinds: ("released " + jid, True))
    text, released = doctor.apply_release("w1", False, "build:widget", ["zeroclaw"])
    assert (text, released) == ("released w1", True)


def test_doers_apply_release_direct_claim_core():
    text, released = doctor_core.apply_release(
        "w1",
        False,
        "build:widget",
        ["zeroclaw"],
        resubmit_fn=lambda *a, **k: pytest.fail("a direct claim must not resubmit"),
        release_fn=lambda jid, kinds, **k: ("released " + jid, True),
        http=_Http(),
    )
    assert (text, released) == ("released w1", True)


# --------------------------------------------------------------------------
# execute_sop_decision
# --------------------------------------------------------------------------


def _sop_envelope(action, job_id="parent-1"):
    return {"id": "sop-1", "description": json.dumps({"version": 1, "action": action, "job_id": job_id})}


def test_doers_execute_sop_no_action_oracle():
    out = doctor.execute_sop_decision(_sop_envelope({"action": "no_action"}))
    assert out == {
        "exit_code": 0,
        "stdout": "no action",
        "action": {"action": "no_action"},
    }


def test_doers_execute_sop_no_action_core():
    out = doctor_core.execute_sop_decision(
        _sop_envelope({"action": "no_action"}),
        http=_Http(),
        urn="urn:test",
        state=_FakeState(),
        dry_run=True,
    )
    assert out == {
        "exit_code": 0,
        "stdout": "no action",
        "action": {"action": "no_action"},
    }


def test_doers_execute_sop_invalid_oracle():
    out = doctor.execute_sop_decision({"id": "sop-1", "description": "not json"})
    assert out["exit_code"] == 1
    assert out["stdout"].startswith("REFUSED: invalid SOP decision")


def test_doers_execute_sop_invalid_core():
    out = doctor_core.execute_sop_decision(
        {"id": "sop-1", "description": "not json"},
        http=_Http(),
        urn="urn:test",
        state=_FakeState(),
        dry_run=True,
    )
    assert out["exit_code"] == 1
    assert out["stdout"].startswith("REFUSED: invalid SOP decision")


def test_doers_execute_sop_resubmit_oracle(monkeypatch):
    seen = []
    monkeypatch.setattr(
        doctor, "action_resubmit_jobs", lambda base, mx: seen.append((base, mx)) or f"resubmitted {base}:{mx}"
    )
    out = doctor.execute_sop_decision(
        _sop_envelope({"action": "resubmit_jobs", "base_kind": "build:x", "max": 3})
    )
    assert out == {
        "exit_code": 0,
        "stdout": "resubmitted build:x:3",
        "action": {"action": "resubmit_jobs", "base_kind": "build:x", "max": 3},
    }
    assert seen == [("build:x", 3)]


def test_doers_execute_sop_resubmit_core():
    seen = []
    out = doctor_core.execute_sop_decision(
        _sop_envelope({"action": "resubmit_jobs", "base_kind": "build:x", "max": 3}),
        http=_Http(),
        urn="urn:test",
        state=_FakeState(),
        dry_run=True,
        resubmit_fn=lambda base, mx: seen.append((base, mx)) or f"resubmitted {base}:{mx}",
    )
    assert out["stdout"] == "resubmitted build:x:3"
    assert seen == [("build:x", 3)]


def test_doers_execute_sop_release_budget_spent_oracle(monkeypatch):
    monkeypatch.setattr(
        doctor,
        "_http",
        _Http(lambda m, p, b=None: (200, {"id": "0123456789abcdef", "max_retries": 0, "retry_count": 0})),
    )
    monkeypatch.setattr(doctor, "dlq_protected", lambda j: False)
    monkeypatch.setattr(doctor, "retry_budget_exhausted", lambda j: True)
    out = doctor.execute_sop_decision(
        _sop_envelope(
            {"action": "release_to_queue", "release_eligible_kinds": ["zeroclaw"]}, job_id="0123456789abcdef"
        )
    )
    assert out["exit_code"] == 0
    assert out["stdout"] == (
        "needs-review 0123456789ab: no retry budget (max_retries=0 retry_count=0), not released"
    )


def test_doers_execute_sop_release_budget_spent_core():
    out = doctor_core.execute_sop_decision(
        _sop_envelope(
            {"action": "release_to_queue", "release_eligible_kinds": ["zeroclaw"]}, job_id="0123456789abcdef"
        ),
        http=_Http(lambda m, p, b=None: (200, {"id": "0123456789abcdef", "max_retries": 0, "retry_count": 0})),
        urn="urn:test",
        state=_FakeState(),
        dry_run=False,
        dlq_fn=lambda j: False,
        retry_budget_fn=lambda j: True,
    )
    assert out["stdout"] == (
        "needs-review 0123456789ab: no retry budget (max_retries=0 retry_count=0), not released"
    )


def test_doers_execute_sop_dlq_remove_oracle(monkeypatch):
    monkeypatch.setattr(
        doctor, "_http", _Http(lambda m, p, b=None: (200, {"id": "target1", "status": "dead-letter"}))
    )
    monkeypatch.setattr(doctor, "dlq_protected", lambda j: False)
    monkeypatch.setattr(doctor, "remediate_dead_letter", lambda job, dec, reason: f"removed {job['id']} via {dec}")
    out = doctor.execute_sop_decision(
        _sop_envelope({"action": "dlq_remove", "job_id": "target1"})
    )
    assert out["stdout"] == "removed target1 via remove"


def test_doers_execute_sop_dlq_remove_core():
    out = doctor_core.execute_sop_decision(
        _sop_envelope({"action": "dlq_remove", "job_id": "target1"}),
        http=_Http(lambda m, p, b=None: (200, {"id": "target1", "status": "dead-letter"})),
        urn="urn:test",
        state=_FakeState(),
        dry_run=False,
        dlq_fn=lambda j: False,
        remove_fn=lambda job, dec, reason: f"removed {job['id']} via {dec}",
    )
    assert out["stdout"] == "removed target1 via remove"


# --------------------------------------------------------------------------
# remediate_dead_letter
# --------------------------------------------------------------------------


def _dl_job(jid="j00000000001xx"):
    return {"id": jid, "kind": "build:x", "max_retries": 0, "retry_count": 1}


def test_doers_remediate_protected_oracle(monkeypatch):
    monkeypatch.setattr(doctor, "dlq_protected", lambda j: True)
    assert doctor.remediate_dead_letter(_dl_job(), "remove", "why") == "REFUSED: protected lane"


def test_doers_remediate_protected_core():
    assert (
        doctor_core.remediate_dead_letter(
            _dl_job(), "remove", "why", http=_Http(), dlq_fn=lambda j: True
        )
        == "REFUSED: protected lane"
    )


def test_doers_remediate_state_refusal_oracle(monkeypatch):
    monkeypatch.setattr(doctor, "dlq_protected", lambda j: False)
    monkeypatch.setattr(
        doctor, "STATE", _FakeState(loaded_ok=False, persist_ok=True, reason="store locked")
    )
    assert (
        doctor.remediate_dead_letter(_dl_job(), "resubmit", "why")
        == "REFUSED: safety state unavailable (store locked)"
    )


def test_doers_remediate_state_refusal_core():
    assert (
        doctor_core.remediate_dead_letter(
            _dl_job(),
            "resubmit",
            "why",
            http=_Http(),
            dlq_fn=lambda j: False,
            state=_FakeState(loaded_ok=False, persist_ok=True, reason="store locked"),
        )
        == "REFUSED: safety state unavailable (store locked)"
    )


def test_doers_remediate_budget_spent_resubmit_retags_oracle(monkeypatch):
    http = _Http(lambda m, p, b=None: (200, {}))
    seen = []
    monkeypatch.setattr(doctor, "_http", http)
    monkeypatch.setattr(doctor, "dlq_protected", lambda j: False)
    monkeypatch.setattr(doctor, "retry_budget_exhausted", lambda j: True)
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **k: None)
    monkeypatch.setattr(
        doctor, "ensure_review_followup", lambda row: seen.append(row) or "submitted"
    )
    text = doctor.remediate_dead_letter(_dl_job(), "resubmit", "original-reason", apply=True)
    assert text == "re-tagged j00000000001 -> needs-review"
    # the budget guard re-decides BEFORE acting, and the note names the budget
    code, path, body = http.calls[0]
    assert (code, path) == ("POST", "/v1/admin/jobs/reclassify")
    assert body["reason"] == "doctor-dlq-needs-review:retry-budget-exhausted (max_retries=0 retry_count=1)"
    assert seen == [{**_dl_job(), "status": "needs-review"}]


def test_doers_remediate_budget_spent_resubmit_retags_core():
    http = _Http(lambda m, p, b=None: (200, {}))
    seen = []
    text = doctor_core.remediate_dead_letter(
        _dl_job(),
        "resubmit",
        "original-reason",
        apply=True,
        http=http,
        dlq_fn=lambda j: False,
        state=_FakeState(),
        retry_budget_fn=lambda j: True,
        broadcast_fn=lambda *a, **k: None,
        followup_fn=lambda row: seen.append(row) or "submitted",
    )
    assert text == "re-tagged j00000000001 -> needs-review"
    code, path, body = http.calls[0]
    assert (code, path) == ("POST", "/v1/admin/jobs/reclassify")
    assert body["reason"] == "doctor-dlq-needs-review:retry-budget-exhausted (max_retries=0 retry_count=1)"
    assert seen == [{**_dl_job(), "status": "needs-review"}]


def test_doers_remediate_dry_run_oracle(monkeypatch):
    monkeypatch.setattr(doctor, "dlq_protected", lambda j: False)
    # a job WITH budget: the dry-run names the decision as taken
    assert (
        doctor.remediate_dead_letter(
            {"id": "j00000000001xx", "max_retries": 2, "retry_count": 0}, "resubmit", "why", apply=False
        )
        == "DLQ_DRY_RUN: would resubmit j00000000001 (why)"
    )
    # a budget-spent job is re-decided to needs-review even in dry-run
    assert (
        doctor.remediate_dead_letter(_dl_job(), "resubmit", "why", apply=False)
        == "DLQ_DRY_RUN: would needs-review j00000000001 (retry-budget-exhausted (max_retries=0 retry_count=1))"
    )


def test_doers_remediate_dry_run_core():
    assert (
        doctor_core.remediate_dead_letter(
            {"id": "j00000000001xx", "max_retries": 2, "retry_count": 0},
            "resubmit",
            "why",
            apply=False,
            http=_Http(),
            dlq_fn=lambda j: False,
        )
        == "DLQ_DRY_RUN: would resubmit j00000000001 (why)"
    )
    assert (
        doctor_core.remediate_dead_letter(
            _dl_job(), "resubmit", "why", apply=False, http=_Http(), dlq_fn=lambda j: False
        )
        == "DLQ_DRY_RUN: would needs-review j00000000001 (retry-budget-exhausted (max_retries=0 retry_count=1))"
    )


# --------------------------------------------------------------------------
# SSH budget (durable rate limiter)
# --------------------------------------------------------------------------


def test_doers_record_ssh_action_oracle(monkeypatch):
    state = _FakeState()
    monkeypatch.setattr(doctor, "STATE", state)
    doctor.record_ssh_action("h1", at=1000.0)
    assert ("ssh:h1", doctor.SSH_RATE_WINDOW_SEC, 1000.0) in state.marks
    assert ("ssh:all", doctor.SSH_RATE_WINDOW_SEC, 1000.0) in state.touches
    assert ("host_cooldown:h1", doctor.MIN_HOST_COOLDOWN, 1000.0) in state.marks
    # the write-only mirrors ride along (reset_safety_state clears these)
    assert list(doctor._ssh_actions_log) == [1000.0]
    assert doctor._host_last_action == {"h1": 1000.0}


def test_doers_record_ssh_action_core():
    state = _FakeState()
    doctor_core.record_ssh_action("h1", at=1000.0, state=state)
    assert ("ssh:h1", doctor_core.SSH_RATE_WINDOW_SEC, 1000.0) in state.marks
    assert ("ssh:all", doctor_core.SSH_RATE_WINDOW_SEC, 1000.0) in state.touches
    assert ("host_cooldown:h1", doctor_core.MIN_HOST_COOLDOWN, 1000.0) in state.marks
    assert list(doctor_core._ssh_actions_log) == [1000.0]
    assert doctor_core._host_last_action == {"h1": 1000.0}


def test_doers_ssh_rate_helpers_oracle(monkeypatch):
    state = _FakeState()
    monkeypatch.setattr(doctor, "STATE", state)
    state.windows["ssh:all"] = [1.0, 2.0]
    assert doctor.ssh_actions_total(3600.0) == 2
    assert doctor.host_in_cooldown("never") == float("inf")
    assert doctor.host_in_cooldown("h9", now=2000.0) == float("inf")
    state.lasts["host_cooldown:h9"] = 1500.0
    assert doctor.host_in_cooldown("h9", now=2000.0) == 500.0


def test_doers_ssh_rate_helpers_core():
    state = _FakeState()
    state.windows["ssh:all"] = [1.0, 2.0]
    assert doctor_core.ssh_actions_total(3600.0, state=state) == 2
    assert doctor_core.host_in_cooldown("never", state=state) == float("inf")
    state.lasts["host_cooldown:h9"] = 1500.0
    assert doctor_core.host_in_cooldown("h9", 2000.0, state=state) == 500.0


# --------------------------------------------------------------------------
# action_restart_service / action_dispatch_codex_fix / action_cancel_jobs
# --------------------------------------------------------------------------


def test_doers_restart_refusals_oracle():
    assert (
        doctor.action_restart_service(None, "zeroclaw-worker.service")
        == "restart_service missing target_host or service"
    )
    assert doctor.action_restart_service("h1", "evil.service") == "service 'evil.service' not in allowlist"


def test_doers_restart_refusals_core():
    assert (
        doctor_core.action_restart_service(
            None, "zeroclaw-worker.service", state=_FakeState(), dry_run=True
        )
        == "restart_service missing target_host or service"
    )
    assert (
        doctor_core.action_restart_service("h1", "evil.service", state=_FakeState(), dry_run=True)
        == "service 'evil.service' not in allowlist"
    )


def test_doers_dispatch_codex_fix_body_shape_oracle(monkeypatch):
    http = _Http(lambda m, p, b=None: (200, {"id": "newfix"}))
    monkeypatch.setattr(doctor, "_http", http)
    monkeypatch.setattr(doctor, "APPROVALS", _FakeApprovals())
    monkeypatch.setattr(doctor, "_urn", "urn:doctor:test")
    text = doctor.action_dispatch_codex_fix("fix it", "parent-9")
    assert text == "codex sub-job submitted id=newfix"
    code, path, body = http.calls[0]
    assert (code, path) == ("POST", "/v1/jobs")
    # F2 idempotency (2026-10-29): kind and key derive from the parent id only
    assert body["kind"] == "doctor:codex-fix:parent-9"
    assert body["idempotency_key"] == "doctor-codex-fix:parent-9"
    assert body["submitter_urn"] == "urn:doctor:test"
    assert body["parent_job_id"] == "parent-9"


def test_doers_dispatch_codex_fix_body_shape_core():
    http = _Http(lambda m, p, b=None: (200, {"id": "newfix"}))
    text = doctor_core.action_dispatch_codex_fix(
        "fix it",
        "parent-9",
        http=http,
        urn="urn:doctor:test",
        dry_run=False,
        approvals=_FakeApprovals(),
    )
    assert text == "codex sub-job submitted id=newfix"
    body = http.calls[0][2]
    assert body["kind"] == "doctor:codex-fix:parent-9"
    assert body["idempotency_key"] == "doctor-codex-fix:parent-9"
    assert body["submitter_urn"] == "urn:doctor:test"


def test_doers_dispatch_codex_fix_missing_task_oracle():
    assert doctor.action_dispatch_codex_fix(None, "parent-9") == "dispatch_codex_fix missing codex_task"


def test_doers_dispatch_codex_fix_missing_task_core():
    assert (
        doctor_core.action_dispatch_codex_fix(None, "parent-9", http=_Http(), urn="")
        == "dispatch_codex_fix missing codex_task"
    )


def test_doers_cancel_jobs_dry_run_oracle(monkeypatch):
    http = _Http(
        lambda m, p, b=None: (
            200,
            {
                "jobs": [
                    {"id": "a1", "kind": "build:x [jkl]"},
                    {"id": "a2", "kind": "build:x"},
                    {"id": "a3", "kind": "other:z"},
                    {"id": "a4", "kind": "build:x"},
                ]
            },
        )
    )
    monkeypatch.setattr(doctor, "_http", http)
    monkeypatch.setattr(doctor, "dlq_protected", lambda j: j.get("id") == "a4")
    monkeypatch.setattr(doctor, "DRY_RUN", True)
    # the [tag] suffix is stripped before the base-kind compare
    assert doctor.action_cancel_jobs("build:x") == "DRY_RUN: would cancel 2 jobs of build:x"


def test_doers_cancel_jobs_dry_run_core():
    http = _Http(
        lambda m, p, b=None: (
            200,
            {
                "jobs": [
                    {"id": "a1", "kind": "build:x [jkl]"},
                    {"id": "a2", "kind": "build:x"},
                    {"id": "a3", "kind": "other:z"},
                    {"id": "a4", "kind": "build:x"},
                ]
            },
        )
    )
    assert (
        doctor_core.action_cancel_jobs(
            "build:x",
            http=http,
            dry_run=True,
            dlq_fn=lambda j: j.get("id") == "a4",
        )
        == "DRY_RUN: would cancel 2 jobs of build:x"
    )


# --------------------------------------------------------------------------
# action_resubmit_jobs (chaos covers the deep paths; this is the seam identity)
# --------------------------------------------------------------------------


def test_doers_resubmit_jobs_dry_run_oracle(monkeypatch):
    http = _Http(
        lambda m, p, b=None: (
            200,
            {
                "jobs": [
                    {"id": "aaaaaaaaaaaa1", "kind": "build:x", "max_retries": 2, "retry_count": 0},
                    {"id": "bbbbbbbbbbbb2", "kind": "build:x", "max_retries": 0, "retry_count": 0},
                ]
            },
        )
    )
    broadcasts = []
    monkeypatch.setattr(doctor, "_http", http)
    monkeypatch.setattr(doctor, "dlq_protected", lambda j: False)
    monkeypatch.setattr(doctor, "retry_budget_exhausted", lambda j: j.get("max_retries") == 0)
    monkeypatch.setattr(
        doctor, "broadcast_doctor_message", lambda kind, payload: broadcasts.append((kind, payload))
    )
    monkeypatch.setattr(doctor, "DRY_RUN", True)
    text = doctor.action_resubmit_jobs("build:x")
    assert text == (
        "DRY_RUN: would requeue 1 jobs of build:x"
        "; held 1 with no retry budget (needs-review): bbbbbbbbbbbb (max_retries=0 retry_count=0)"
    )
    assert broadcasts and broadcasts[0][0] == "doctor.needs-review"
    assert broadcasts[0][1]["job_ids"] == ["bbbbbbbbbbbb2"]


def test_doers_resubmit_jobs_dry_run_core():
    http = _Http(
        lambda m, p, b=None: (
            200,
            {
                "jobs": [
                    {"id": "aaaaaaaaaaaa1", "kind": "build:x", "max_retries": 2, "retry_count": 0},
                    {"id": "bbbbbbbbbbbb2", "kind": "build:x", "max_retries": 0, "retry_count": 0},
                ]
            },
        )
    )
    broadcasts = []
    text = doctor_core.action_resubmit_jobs(
        "build:x",
        http=http,
        dry_run=True,
        dlq_fn=lambda j: False,
        retry_budget_fn=lambda j: j.get("max_retries") == 0,
        broadcast_fn=lambda kind, payload: broadcasts.append((kind, payload)),
    )
    assert text == (
        "DRY_RUN: would requeue 1 jobs of build:x"
        "; held 1 with no retry budget (needs-review): bbbbbbbbbbbb (max_retries=0 retry_count=0)"
    )
    assert broadcasts and broadcasts[0][0] == "doctor.needs-review"
    assert broadcasts[0][1]["job_ids"] == ["bbbbbbbbbbbb2"]
