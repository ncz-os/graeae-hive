"""Characterisation pins for the review-followup cluster (doctor_core move piece 7c-i, 2026-11-12).

The pattern is the one from pieces 6/7b: one doctor-side ORACLE per behaviour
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
from hive.workers import doctor_remediation


# --------------------------------------------------------------------------
# stubs
# --------------------------------------------------------------------------


class _FakeState:
    """The store surface the followup path touches: seen/marks."""

    def __init__(self, loaded_ok=True, persist_ok=True, reason=None):
        self.loaded_ok = loaded_ok
        self.persist_ok = persist_ok
        self.unavailable_reason = reason
        self.seen_keys = set()
        self.seen_calls = []
        self.mark_calls = []

    def seen(self, key, ttl=None):
        self.seen_calls.append((key, ttl))
        return key in self.seen_keys

    def mark(self, key, ttl=None, at=None):
        self.mark_calls.append((key, ttl, at))
        self.seen_keys.add(key)
        return at if at is not None else 1000.0

    def last_mark(self, key):
        return 1000.0 if key in self.seen_keys else None


class _Http:
    """``handler(method, path, body) -> (status, body)`` recorder."""

    def __init__(self, handler=None):
        self.handler = handler or (lambda m, p, b=None: (200, {}))
        self.calls = []

    def __call__(self, method, path, body=None, timeout=15.0):
        self.calls.append((method, path, body))
        return self.handler(method, path, body)


def _recorder(ret=None):
    seen = []

    def _fn(*a, **k):
        seen.append((a, k))
        return ret

    return seen, _fn


class _FakeBreakers:
    def __init__(self, open_routes=()):
        self.open_routes = set(open_routes)
        self.asked = []

    def is_open(self, name):
        self.asked.append(name)
        return name in self.open_routes


# --------------------------------------------------------------------------
# patch_job
# --------------------------------------------------------------------------


def test_followup_patch_job_shape_oracle(monkeypatch):
    http = _Http()
    monkeypatch.setattr(doctor, "_http", http)
    monkeypatch.setattr(doctor, "_urn", "urn-1")
    monkeypatch.setattr(
        doctor, "fetch_needs_review_jobs", lambda limit=1000: pytest.fail("must not fetch")
    )
    code, _ = doctor.patch_job("j1", "done", {"x": 1})
    assert code == 200
    # the bus requires claimed_by == the claimant urn (agent_bus.py:1690)
    assert http.calls == [("PATCH", "/v1/jobs/j1", {"status": "done", "claimed_by": "urn-1", "result": {"x": 1}})]


def test_followup_patch_job_shape_core():
    http = _Http()
    code, _ = doctor_core.patch_job(
        "j1", "done", {"x": 1}, http=http, urn="urn-1",
        fetch_fn=lambda limit=1000: pytest.fail("must not fetch"),
    )
    assert code == 200
    assert http.calls == [("PATCH", "/v1/jobs/j1", {"status": "done", "claimed_by": "urn-1", "result": {"x": 1}})]


def test_followup_patch_job_needs_review_dispatches_oracle(monkeypatch):
    http = _Http()
    dispatched = []
    monkeypatch.setattr(doctor, "_http", http)
    monkeypatch.setattr(doctor, "_urn", "urn-1")
    monkeypatch.setattr(
        doctor,
        "fetch_needs_review_jobs",
        lambda limit=1000: [{"id": "other"}, {"id": "j1", "status": "needs-review"}],
    )
    monkeypatch.setattr(doctor, "ensure_review_followup", lambda row: dispatched.append(row))
    doctor.patch_job("j1", "needs-review")
    # the immediate dispatch reads the AUTHORITATIVE row from the listing
    assert dispatched == [{"id": "j1", "status": "needs-review"}]


def test_followup_patch_job_needs_review_dispatches_core():
    http = _Http()
    dispatched = []
    doctor_core.patch_job(
        "j1", "needs-review", None, http=http, urn="urn-1",
        fetch_fn=lambda limit=1000: [{"id": "other"}, {"id": "j1", "status": "needs-review"}],
        ensure_fn=lambda row: dispatched.append(row),
    )
    assert dispatched == [{"id": "j1", "status": "needs-review"}]


def test_followup_patch_job_dispatch_failure_broadcasts_oracle(monkeypatch):
    http = _Http()
    broadcasts = []
    monkeypatch.setattr(doctor, "_http", http)
    monkeypatch.setattr(doctor, "_urn", "urn-1")
    monkeypatch.setattr(
        doctor, "fetch_needs_review_jobs", lambda limit=1000: (_ for _ in ()).throw(RuntimeError("listing down"))
    )
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda topic, payload: broadcasts.append((topic, payload)))
    code, _ = doctor.patch_job("j1", "needs-review")
    assert code == 200  # the PATCH itself succeeded; the dispatch failure is advisory
    assert [b[0] for b in broadcasts] == ["doctor.sweep_error"]
    assert broadcasts[0][1]["sweep"] == "immediate-review"


def test_followup_patch_job_dispatch_failure_broadcasts_core():
    http = _Http()
    broadcasts = []
    doctor_core.patch_job(
        "j1", "needs-review", None, http=http, urn="urn-1",
        fetch_fn=lambda limit=1000: (_ for _ in ()).throw(RuntimeError("listing down")),
        ensure_fn=lambda row: None,
        broadcast_fn=lambda topic, payload: broadcasts.append((topic, payload)),
    )
    assert [b[0] for b in broadcasts] == ["doctor.sweep_error"]
    assert broadcasts[0][1]["sweep"] == "immediate-review"


# --------------------------------------------------------------------------
# _submit_review_followup
# --------------------------------------------------------------------------


def test_followup_submit_spec_oracle(monkeypatch):
    seen, submit = _recorder((201, {"id": "r1"}))
    monkeypatch.setattr(doctor, "submit_job_spec", submit)
    monkeypatch.setattr(doctor, "_review_dispatch_handed_over", lambda: "")
    monkeypatch.setattr(doctor, "_review_child_refusal", lambda job: "")
    monkeypatch.setattr(doctor, "_review_author_branch", lambda job, res: "feature/x")
    job = {
        "id": "j1", "kind": "build:widget", "repo": "mnemos", "project": "mnemos",
        "base_branch": "main", "priority": 7, "result": json.dumps({"head_sha": "abc123"}),
    }
    new_id, spec, note = doctor._submit_review_followup(job)
    assert (new_id, note) == ("r1", f"submitted {spec['kind']}")
    assert spec["kind"].startswith("review:build:widget-")
    assert spec["head_branch"] == "feature/x"
    assert spec["parent_job_id"] == "j1"
    assert spec["idempotency_key"] == "needs-review-followup:j1"
    # priority floor from the row's own priority
    assert spec["priority"] == max(doctor.REVIEW_FOLLOWUP_PRIORITY, 7)
    assert spec["eligible_kinds"] == list(doctor.REVIEW_FOLLOWUP_ELIGIBLE_KINDS)
    assert "READ-ONLY" in spec["description"] and "abc123" in spec["description"]


def test_followup_submit_spec_core():
    seen, submit = _recorder((201, {"id": "r1"}))
    job = {
        "id": "j1", "kind": "build:widget", "repo": "mnemos", "project": "mnemos",
        "base_branch": "main", "priority": 7, "result": json.dumps({"head_sha": "abc123"}),
    }
    new_id, spec, note = doctor_core.submit_review_followup(
        job,
        dispatch_fn=lambda: "",
        child_refusal_fn=lambda j: "",
        author_branch_fn=lambda j, res: "feature/x",
        submit_fn=submit,
    )
    assert (new_id, note) == ("r1", f"submitted {spec['kind']}")
    assert spec["kind"].startswith("review:build:widget-")
    assert spec["head_branch"] == "feature/x"
    assert spec["parent_job_id"] == "j1"
    assert spec["idempotency_key"] == "needs-review-followup:j1"
    assert spec["priority"] == max(doctor_core.REVIEW_FOLLOWUP_PRIORITY, 7)
    assert spec["eligible_kinds"] == list(doctor_core.REVIEW_FOLLOWUP_ELIGIBLE_KINDS)
    assert "READ-ONLY" in spec["description"] and "abc123" in spec["description"]


def test_followup_submit_refusal_oracle(monkeypatch):
    monkeypatch.setattr(doctor, "_review_dispatch_handed_over", lambda: "")
    monkeypatch.setattr(doctor, "_review_child_refusal", lambda job: "chain depth")
    assert doctor._submit_review_followup({"id": "j1"}) == ("", None, "refused review child: chain depth")


def test_followup_submit_refusal_core():
    assert doctor_core.submit_review_followup(
        {"id": "j1"},
        dispatch_fn=lambda: "",
        child_refusal_fn=lambda j: "chain depth",
    ) == ("", None, "refused review child: chain depth")


# --------------------------------------------------------------------------
# ensure_review_followup (the skip ladder + the submit path)
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "job,expected",
    [
        ({"id": "j1", "status": "needs-review", "kind": "triage:build:widget"}, "skipped_triage"),
        ({"id": "j1", "status": "done", "kind": "build:widget"}, "skipped_status"),
    ],
)
def test_followup_ensure_skips_oracle(monkeypatch, job, expected):
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor_remediation, "REMEDIATE_ENABLED", True)
    assert doctor.ensure_review_followup(job) == expected


@pytest.mark.parametrize(
    "job,expected",
    [
        ({"id": "j1", "status": "needs-review", "kind": "triage:build:widget"}, "skipped_triage"),
        ({"id": "j1", "status": "done", "kind": "build:widget"}, "skipped_status"),
    ],
)
def test_followup_ensure_skips_core(monkeypatch, job, expected):
    monkeypatch.setattr(doctor_remediation, "REMEDIATE_ENABLED", True)
    assert doctor_core.ensure_review_followup(job, dry_run=False, state=_FakeState()) == expected


def test_followup_ensure_disabled_oracle(monkeypatch):
    monkeypatch.setattr(doctor, "DRY_RUN", True)
    assert doctor.ensure_review_followup({"id": "j1", "status": "needs-review", "kind": "build:widget"}) == "disabled"


def test_followup_ensure_disabled_core(monkeypatch):
    monkeypatch.setattr(doctor_remediation, "REMEDIATE_ENABLED", True)
    assert doctor_core.ensure_review_followup(
        {"id": "j1", "status": "needs-review", "kind": "build:widget"}, dry_run=True, state=_FakeState(),
    ) == "disabled"


def test_followup_ensure_submits_oracle(monkeypatch):
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor_remediation, "REMEDIATE_ENABLED", True)
    state = _FakeState()
    monkeypatch.setattr(doctor, "STATE", state)
    monkeypatch.setattr(doctor, "_http", _Http())
    monkeypatch.setattr(doctor, "_needs_review_child_review_jobs", lambda job: [])
    monkeypatch.setattr(doctor, "_review_child_refusal", lambda job: "")
    monkeypatch.setattr(doctor, "_review_dispatch_handed_over", lambda: "")
    monkeypatch.setattr(
        doctor,
        "_submit_review_followup",
        lambda job, rereview_reason="": ("r9", {"kind": "review:x"}, "submitted review:x"),
    )
    broadcasts = []
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda t, p: broadcasts.append((t, p)))
    job = {"id": "j1", "status": "needs-review", "kind": "build:widget", "result": {}}
    assert doctor.ensure_review_followup(job) == "submitted"
    assert broadcasts[0][0] == "doctor.needs_review"
    assert broadcasts[0][1]["auto_review_job_id"] == "r9"
    assert broadcasts[0][1]["review_kind"] == "review:x"
    # the row is marked through the one writer (_record_auto_review)
    assert state.mark_calls, "the submit path must mark the row"


def test_followup_ensure_submits_core(monkeypatch):
    monkeypatch.setattr(doctor_remediation, "REMEDIATE_ENABLED", True)
    state = _FakeState()
    broadcasts = []
    job = {"id": "j1", "status": "needs-review", "kind": "build:widget", "result": {}}
    assert doctor_core.ensure_review_followup(
        job,
        dry_run=False,
        state=state,
        http=_Http(),
        needs_review_jobs_fn=lambda j: [],
        child_refusal_fn=lambda j: "",
        dispatch_fn=lambda: "",
        submit_fn=lambda job, rereview_reason="": ("r9", {"kind": "review:x"}, "submitted review:x"),
        broadcast_fn=lambda t, p: broadcasts.append((t, p)),
    ) == "submitted"
    assert broadcasts[0][0] == "doctor.needs_review"
    assert broadcasts[0][1]["auto_review_job_id"] == "r9"
    assert broadcasts[0][1]["review_kind"] == "review:x"
    assert state.mark_calls, "the submit path must mark the row"


# --------------------------------------------------------------------------
# route health
# --------------------------------------------------------------------------


def test_followup_route_health_from_env_oracle(monkeypatch):
    monkeypatch.setenv("HIVE_REVIEW_ROUTE_UNHEALTHY", "MiniMax-M3, qwen38 ,")
    assert doctor._review_route_health_from_env() == {"minimax-m3": False, "qwen38": False}
    monkeypatch.delenv("HIVE_REVIEW_ROUTE_UNHEALTHY")
    assert doctor._review_route_health_from_env() == {}
    # an explicit value wins over the env
    assert doctor._review_route_health_from_env(" Cerberus-Reviewer ") == {"cerberus-reviewer": False}


def test_followup_route_health_from_env_core():
    assert doctor_core.review_route_health_from_env("MiniMax-M3, qwen38 ,") == {"minimax-m3": False, "qwen38": False}
    assert doctor_core.review_route_health_from_env("") == {}
    assert doctor_core.review_route_health_from_env(" Cerberus-Reviewer ") == {"cerberus-reviewer": False}


def test_followup_route_health_closure_oracle(monkeypatch):
    monkeypatch.setattr(doctor, "REVIEW_QUEUE_ROUTE_HEALTH", {"m": False})
    monkeypatch.setattr(doctor, "route_breakers", lambda: _FakeBreakers(open_routes=("hot",)))
    healthy = doctor._review_route_health()
    assert healthy({"id": "m"}) is False  # the operator's list
    assert healthy({"id": "M"}) is False  # matched case-insensitively
    assert healthy({"id": "hot"}) is False  # the breaker is open
    assert healthy({"id": "ok", "model_id": "warm", "roles": ["x"]}) is True
    assert healthy({"id": "ok", "roles": ["hot"]}) is False  # role ids count too


def test_followup_route_health_closure_core():
    healthy = doctor_core.review_route_health(
        queue_route_health={"m": False},
        breakers_fn=lambda: _FakeBreakers(open_routes=("hot",)),
    )
    assert healthy({"id": "m"}) is False
    assert healthy({"id": "M"}) is False
    assert healthy({"id": "hot"}) is False
    assert healthy({"id": "ok", "model_id": "warm", "roles": ["x"]}) is True
    assert healthy({"id": "ok", "roles": ["hot"]}) is False
