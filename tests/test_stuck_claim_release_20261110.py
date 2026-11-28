"""Stuck-claim / lease remediation as a control-plane action (06:07Z program port 2).

A claimed job whose host is quarantined or draining is a STUCK CLAIM: the host
keeps heartbeating (the lease renews) while the job can never run there, so
neither lease expiry nor a failure PATCH (there was no attempt) frees the row.
The doctor released such claims by hand -- ``doctor._release_job`` moves the
row ``running -> queued`` at once instead of waiting for the lease to expire.
This pins:

* the doctor's release contract (its kind policy, its two steps, and the
  boolean that is the AUTHORITY for the caller's terminal PATCH);
* the cp seam: the placer decide names the class ``claimed_host_unavailable``
  with the now-EXECUTABLE action ``requeue_elsewhere`` (was the observation
  ``would_requeue_elsewhere``), the release rides the shared
  ``live_registry.requeue_elsewhere`` executor, and because a stuck claim
  never completed an attempt the release may override an exhausted retry
  budget -- only when the decision says so;
* the wire shape: ``bus_client.requeue`` gains keyword-only
  ``override_max_retries``/``override_reason`` and sends them ONLY when set,
  so every existing caller's request is byte-identical.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import live_registry
from hive.workers import doctor

NOW = 1_762_000_000.0


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_PLACER", raising=False)
    monkeypatch.delenv("HIVE_LOOP_PLACER_MODE", raising=False)


def _row(jid="w1", *, host="h-q", **extra):
    row = {
        "id": jid,
        "kind": "build:widget",
        "status": "running",
        "repo": "graeae-hive",
        "claimed_host": host,
        "eligible_kinds": ["zeroclaw"],
        "max_retries": 3,
        "retry_count": 1,
        "result": {},
    }
    row.update(extra)
    return row


# ---------------------------------------------------------------------------
# The doctor's release contract (characterisation: these pin what exists).
# ---------------------------------------------------------------------------


def _http_capture(monkeypatch, answers=None):
    calls = []
    answers = list(answers or [(200, {}), (200, {})])

    def _fake(method, path, body=None, **kw):
        calls.append((method, path, dict(body or {})))
        return answers.pop(0) if answers else (200, {})

    monkeypatch.setattr(doctor, "_http", _fake)
    return calls


def test_the_release_keeps_only_real_worker_kinds(monkeypatch):
    _http_capture(monkeypatch)
    text, released = doctor._release_job("w1", ["zeroclaw", "doctor", "build:widget"])
    assert released is True
    assert "eligible_kinds=['zeroclaw']" in text


def test_the_release_defaults_broad_but_never_to_the_doctor(monkeypatch):
    calls = _http_capture(monkeypatch)
    text, released = doctor._release_job("w1", ["doctor", "build:widget"])
    assert released is True
    assert calls[1][2]["eligible_kinds"] == ["zeroclaw", "opencode"]
    assert "doctor" not in str(calls[1][2]["eligible_kinds"])


def test_the_release_is_two_steps_and_the_boolean_is_the_bus_authority(monkeypatch):
    calls = _http_capture(monkeypatch)
    text, released = doctor._release_job("w1", ["zeroclaw"])
    assert released is True
    # (1) running -> queued clears the claim; (2) the kinds retag rides the
    # now-queued row -- the bus only accepts eligible_kinds on queued/offered.
    assert calls[0] == ("PATCH", "/v1/jobs/w1", {"status": "queued", "claimed_by": doctor._urn})
    assert calls[1][2]["status"] == "queued"
    assert calls[1][2]["eligible_kinds"] == ["zeroclaw"]
    # A rejected step 1 reports False so the caller still terminates the job:
    # leaving it 'running' would park it until its claim lease expires.
    calls2 = _http_capture(monkeypatch, answers=[(404, {"detail": "gone"})])
    text, released = doctor._release_job("w1", ["zeroclaw"])
    assert released is False
    assert "FAILED" in text
    assert len(calls2) == 1


def test_a_release_that_only_fails_the_kind_retag_still_reports_success(monkeypatch):
    # Step 1 succeeded, so the job IS queued: the caller must NOT terminal-PATCH
    # it afterwards (that would overwrite the release).
    calls = _http_capture(monkeypatch, answers=[(200, {}), (500, {})])
    text, released = doctor._release_job("w1", ["zeroclaw"])
    assert released is True
    assert "retag failed" in text
    assert len(calls) == 2


def test_a_dry_run_release_never_touches_the_bus(monkeypatch):
    monkeypatch.setattr(doctor, "DRY_RUN", True)
    calls = _http_capture(monkeypatch)
    text, released = doctor._release_job("w1", ["zeroclaw"])
    assert released is True
    assert text.startswith("DRY_RUN: would release")
    assert calls == []


def test_apply_release_on_a_triage_wrapper_resubmits_the_original_jobs(monkeypatch):
    seen = []
    monkeypatch.setattr(doctor, "action_resubmit_jobs", lambda base: seen.append(base) or f"resubmitted {base}")
    text, released = doctor.apply_release("w1", True, "build:widget", ["zeroclaw"])
    assert seen == ["build:widget"]
    assert released is False  # the wrapper is answered by the triage result, never "released"
    assert "resubmitted" in text


def test_apply_release_on_a_direct_claim_hands_the_job_back(monkeypatch):
    _http_capture(monkeypatch)
    text, released = doctor.apply_release("w1", False, "build:widget", ["zeroclaw"])
    assert released is True
    assert "released" in text


# ---------------------------------------------------------------------------
# The cp seam: the stuck-claim release is decided AND executed (was decide-only).
# ---------------------------------------------------------------------------


class _HostCaps:
    def __init__(self, *, quarantined_until=0.0, draining=False):
        self._state = {"quarantined_until": quarantined_until, "draining": draining}

    def to_host_state(self, record, *, now, in_flight):
        import types

        return types.SimpleNamespace(**self._state)


class _Scheduler:
    """Only ``hosts`` is read before the candidate pick, which is patched."""

    def __init__(self, hosts):
        self.hosts = hosts


def _requeue_entries(monkeypatch, *, host_caps, row):
    from hive.cp import runner

    import types

    monkeypatch.setattr(
        "hive.cp.placer.Scheduler._candidates",
        lambda self, job, now: ([types.SimpleNamespace(caps=types.SimpleNamespace(host="h-idle"))], None, ""),
    )
    idle = types.SimpleNamespace(caps=types.SimpleNamespace(host="h-idle"))
    return runner._claimed_requeues(
        _Scheduler({"h-q": object(), "h-idle": idle}),
        {"h-q": {"host": "h-q"}},
        {},
        host_caps,
        [row],
        now=NOW,
    )


def test_the_stuck_claim_decide_emits_an_executable_requeue(monkeypatch):
    entries = _requeue_entries(monkeypatch, host_caps=_HostCaps(quarantined_until=NOW + 600), row=_row())
    assert len(entries) == 1
    entry = entries[0]
    assert entry["action"] == "requeue_elsewhere"  # executable, no longer "would_"
    assert entry["rule"] == "claimed_host_unavailable:matching_hosts_quarantined"
    assert entry["inputs"]["host"] == "h-q"
    assert entry["inputs"]["candidate_hosts"] == ["h-idle"]
    assert entry["inputs"]["override_max_retries"] is True
    assert "h-q" in entry["inputs"]["override_reason"]
    assert entry["outcome"]["failed_hosts"] == ["h-q"]


def test_a_draining_host_triggers_the_same_release(monkeypatch):
    entries = _requeue_entries(monkeypatch, host_caps=_HostCaps(draining=True), row=_row())
    assert entries[0]["action"] == "requeue_elsewhere"
    assert entries[0]["rule"] == "claimed_host_unavailable:matching_hosts_draining"


def test_a_claimed_job_on_a_healthy_host_is_left_alone(monkeypatch):
    entries = _requeue_entries(monkeypatch, host_caps=_HostCaps(), row=_row())
    assert entries == []


def test_the_placer_loop_executes_the_shared_requeue():
    handler = live_registry.handler_for("placer", "requeue_elsewhere")
    assert handler is live_registry.requeue_elsewhere


class _CaptureClient:
    def __init__(self, response=None):
        self.calls = []
        self._response = response or {"ok": ["w1"]}

    def requeue(self, job_id, reason, **kwargs):
        self.calls.append((job_id, reason, kwargs))
        return self._response


def _submit_entry(**inputs):
    base = {
        "host": "h-q",
        "reason": "matching_hosts_quarantined",
        "candidate_hosts": ["h-idle"],
    }
    base.update(inputs)
    return {
        "job_id": "w1",
        "rule": "claimed_host_unavailable:matching_hosts_quarantined",
        "action": "requeue_elsewhere",
        "tier": "automatic",
        "inputs": base,
        "outcome": {"requeue": True, "failed_hosts": ["h-q"], "exclude_host": "h-q"},
    }


def test_the_stuck_claim_release_overrides_the_retry_budget_with_the_decisions_blessing():
    client = _CaptureClient()
    out = asyncio.run(
        live_registry.requeue_elsewhere(
            client, _submit_entry(override_max_retries=True, override_reason="stuck claim: quarantined"), _row()
        )
    )
    assert out == {"ok": ["w1"]}
    job_id, reason, kwargs = client.calls[0]
    assert job_id == "w1"
    assert kwargs["failed_hosts"] == ["h-q"]
    assert kwargs["override_max_retries"] is True
    assert "stuck claim" in kwargs["override_reason"]


def test_a_decision_without_the_blessing_sends_the_request_it_always_did():
    client = _CaptureClient()
    asyncio.run(live_registry.requeue_elsewhere(client, _submit_entry(), _row()))
    _job_id, _reason, kwargs = client.calls[0]
    # no override keys at all: the request is byte-identical to the old one
    assert "override_max_retries" not in kwargs
    assert "override_reason" not in kwargs


def test_the_stuck_claim_release_inherits_the_lane_b_gate():
    from hive.cp import bus_client

    # The executor refuses a lane-B row BEFORE any handler runs (live_executor
    # consults exclusion_reason), so the shared requeue_elsewhere can never
    # release one. This pins the gate the release inherits, not a second copy
    # of it in the handler.
    assert bus_client.exclusion_reason(_row(repo="riskyeats")) == bus_client.LANE_B_REASON
    assert bus_client.exclusion_reason(_row(repo="graeae-hive")) == ""


# ---------------------------------------------------------------------------
# The wire shape: override fields are optional and only sent when set.
# ---------------------------------------------------------------------------


def test_the_requeue_request_is_byte_identical_without_the_override():
    from hive.cp import bus_client

    seen = {}

    class _Resp:
        def read(self):
            return b'{"ok": ["w1"]}'

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def opener(request, timeout):
        seen["body"] = request.data
        return _Resp()

    client = bus_client.HttpBusClient("http://bus", "urn:test", opener=opener)
    client.requeue("w1", "why", failed_hosts=("h-q",))
    assert b"override" not in seen["body"]
    client.requeue("w1", "why", override_max_retries=True, override_reason="stuck claim")
    assert b"override_max_retries" in seen["body"]
    assert b"stuck claim" in seen["body"]
