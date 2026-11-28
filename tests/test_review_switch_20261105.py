"""INBOX 33: the doctor hands review submission to the live reviewer loop.

Operator decision 2026-11-05: "have review loop replace old path". The switch is
`HIVE_DOCTOR_REVIEW_DISPATCH` (default on). When it is `off` AND the control
plane's `reviewer` loop is `live`, the doctor's needs-review sweep stops
creating review children: the cp reviewer owns submission (same idempotency key
`needs-review-followup:<job>`, so a switch-over cannot double-submit).

The loop mode is read from the bus (`GET /v1/cp/loops`), read-only, cached for a
minute; an unreadable answer keeps the doctor's path (never silently hand over
to a loop that may not be live).
"""

from __future__ import annotations

from hive.workers import doctor

LOOPS_BODY = {"v": 1, "loops": [{"loop": "review", "mode": "off"}, {"loop": "reviewer", "mode": "live"}]}


def test_the_switch_defaults_on(monkeypatch):
    monkeypatch.delenv(doctor.REVIEW_DISPATCH_ENV, raising=False)
    assert doctor.review_dispatch_enabled() is True


def test_the_switch_reads_off(monkeypatch):
    for value in ("off", "0", "false", "no"):
        monkeypatch.setenv(doctor.REVIEW_DISPATCH_ENV, value)
        assert doctor.review_dispatch_enabled() is False, value


def test_an_on_value_keeps_the_doctor_path(monkeypatch):
    monkeypatch.setenv(doctor.REVIEW_DISPATCH_ENV, "on")
    assert doctor.review_dispatch_enabled() is True


def _loop_mode(monkeypatch, mode, *, code=200):
    monkeypatch.setitem(doctor._REVIEWER_MODE_CACHE, "at", 0.0)
    monkeypatch.setitem(doctor._REVIEWER_MODE_CACHE, "mode", "")
    monkeypatch.setattr(doctor, "_http", lambda *a, **k: (code, {"loops": [{"loop": "reviewer", "mode": mode}]}))


def test_a_live_reviewer_loop_hands_over(monkeypatch):
    _loop_mode(monkeypatch, "live")
    assert doctor.reviewer_loop_live() is True


def test_a_dry_run_loop_does_not(monkeypatch):
    _loop_mode(monkeypatch, "dry_run")
    assert doctor.reviewer_loop_live() is False


def test_an_unreadable_loop_list_keeps_the_doctor_path(monkeypatch):
    _loop_mode(monkeypatch, "live", code=500)
    assert doctor.reviewer_loop_live() is False


def test_the_switch_off_plus_a_live_loop_stops_the_submit(monkeypatch):
    monkeypatch.setenv(doctor.REVIEW_DISPATCH_ENV, "off")
    _loop_mode(monkeypatch, "live")
    calls = []
    monkeypatch.setattr(doctor, "submit_job_spec", lambda spec: calls.append(spec) or (201, {"id": "x"}))
    monkeypatch.setattr(doctor, "_review_child_refusal", lambda job: "")
    job = {"id": "01a1aaaa-bbbb-cccc", "kind": "fix:test", "status": "needs-review", "head_branch": "hv/x"}
    job_id, spec, note = doctor._submit_review_followup(job)
    assert (job_id, spec) == ("", None)
    assert "reviewer" in note and "live" in note
    assert calls == []


def test_the_switch_off_with_a_dry_run_loop_submits_as_before(monkeypatch):
    monkeypatch.setenv(doctor.REVIEW_DISPATCH_ENV, "off")
    _loop_mode(monkeypatch, "dry_run")
    calls = []
    monkeypatch.setattr(doctor, "submit_job_spec", lambda spec: calls.append(spec) or (201, {"id": "new-1"}))
    monkeypatch.setattr(doctor, "_review_child_refusal", lambda job: "")
    job = {"id": "01a1aaaa-bbbb-cccc", "kind": "fix:test", "status": "needs-review", "head_branch": "hv/x"}
    job_id, spec, note = doctor._submit_review_followup(job)
    assert job_id == "new-1" and calls
