"""Review-queue write-back and the stuck-row question (DOCTOR-RETIREMENT rows 5, 27 and 3).

Characterisation first: the retired doctor's ``process_awaiting_review_row`` is
run on rows shaped like the live bus parent ``01a1cb18`` (needs-review,
``review_state`` awaiting_review, review children done / cancelled) with its
HTTP PATCH captured, and the ``review_state`` it wrote is the oracle the
control-plane port (:mod:`hive.cp.review_writeback`) must reproduce byte for
byte (bar the clock). Then the port's own rules: the cp-shaped child (no
``review_route`` on the state, the reviewer named by the child's pin), the
guards the handler refuses on, the stuck-row question and the transient
deferral that used to swallow it.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from hive import review_queue
from hive.core import doctor_core, paid_review
from hive.workers import doctor, doctor_remediation

NOW = 1_794_433_000.0
HEAD = "d3d61ca0e34d45bc19c77cfa36bb5f961124b2e9"
OTHER = "4bf9d02ca739c2e800596168c9b1bdaba203a768"
PARENT = "01a1cb18-9cc2-71b5-83f0-4f774794779a"
CHILD_DONE = "01a1cc94-60eb-7cca-912c-ac347ad503e9"
CHILD_DEAD = "01a1cbfd-74a4-752f-9bbc-0c60379736d8"


def _parent(**overrides) -> dict:
    row = {
        "id": PARENT,
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/adr-d-dsh4-20261107",
        "base_branch": "deploy/integrate-20261017",
        "claimed_model": "qwen38",
        "updated_at": NOW - 7200.0,
        "result": {
            "head_sha": HEAD,
            "remote_sha": HEAD,
            "remote_verified": True,
            "pushed": True,
            "failure_reason": "reviewer_unavailable",
            "models": {"author": "qwen38", "reviewers": ["cerberus-reviewer"]},
            "review_state": {
                "state": "awaiting_review",
                "author": "qwen38",
                "author_family": "alibaba",
                "tried": [
                    {"model_id": "cerberus-reviewer", "family": "openai", "failure": "review_busy", "at": NOW - 9000}
                ],
                "attempt": 1,
                "max_attempts": 3,
                "next_attempt_at": None,
                "last_failure": "review_busy",
                "review_job_id": CHILD_DONE,
                "review_route": "deepseek-direct",
                "review_model": "deepseek-flash",
                "updated_at": NOW - 8000.0,
            },
        },
    }
    row.update(overrides)
    return row


def _child(status: str, *, cid: str = CHILD_DONE, model: str = "deepseek-flash", **result) -> dict:
    return {
        "id": cid,
        "kind": "review:build:zeroclaw",
        "status": status,
        "parent_job_id": PARENT,
        "preferred_models": [model],
        "claimed_model": model,
        "result": dict(result),
    }


def _approve_child(head: str = HEAD) -> dict:
    return _child("done", reviewers=[{"model": "deepseek-flash", "verdict": "approve"}], head_sha=head)


def _changes_child() -> dict:
    return _child(
        "done",
        reviewers=[{"model": "deepseek-flash", "verdict": "request_changes"}],
        head_sha=HEAD,
        findings=[{"severity": "high", "title": "no test"}],
    )


def _dead_child() -> dict:
    return _child("cancelled", failure_reason="review_ttl_expired")


# --- the doctor, as the oracle ----------------------------------------------


@pytest.fixture
def doctor_oracle(monkeypatch):
    """Run the retired doctor's advance with its bus writes captured (no HTTP, no broadcast)."""
    patched: list[dict] = []
    children: list[dict] = []

    def _http(method, path, body=None, **_kw):
        assert method == "PATCH", (method, path)
        patched.append({"path": path, "body": json.loads(json.dumps(body))})
        return 200, {}

    monkeypatch.setattr(doctor, "_http", _http)
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **k: None)
    monkeypatch.setattr(doctor, "_needs_review_child_review_jobs", lambda job: list(children))
    monkeypatch.setattr(doctor, "_review_child_exists", lambda jid: any(c["id"] == jid for c in children))
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor_remediation, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(doctor, "REVIEW_REARM_MAX", 2)
    monkeypatch.setattr(doctor_core, "REVIEW_REARM_MAX", 2)

    def run(parent: dict, kids: list[dict], *, now: float = NOW):
        children[:] = kids
        patched.clear()
        outcome, state, verdict = doctor.process_awaiting_review_row(dict(parent), now=now)
        return outcome, state, verdict, list(patched)

    return run


def _state_of(patch: dict) -> dict:
    return patch["body"]["result"]["review_state"]


def test_doctor_records_an_approve_at_the_head_on_the_parent(doctor_oracle):
    outcome, state, verdict, patched = doctor_oracle(_parent(), [_approve_child()])
    assert outcome == "approved"
    assert len(patched) == 1 and patched[0]["path"] == f"/v1/jobs/{PARENT}"
    body = patched[0]["body"]
    assert body["status"] == "needs-review"  # the queue IS triage: the row never leaves needs-review
    written = _state_of(patched[0])
    assert written["approved"] == {
        "reviewers": ["deepseek-flash"],
        "head_sha": HEAD,
        "review_job_id": CHILD_DONE,
        "at": NOW,
    }
    assert written["review_job_id"] is None
    assert body["result"]["verdict"] == {
        "reviewers": [{"model": "deepseek-flash", "verdict": "approve"}],
        "head_sha": HEAD,
    }
    # the doctor cleared the pointer BEFORE building the evidence, so its evidence names no child
    assert body["result"]["review_evidence"]["review_job_id"] is None
    assert body["result"]["reviewer"]["model"] == "deepseek-flash"  # review_record.apply derived it
    assert review_queue.is_resolved(written)


def test_doctor_records_request_changes_on_the_parent(doctor_oracle):
    outcome, _state, _verdict, patched = doctor_oracle(_parent(), [_changes_child()])
    assert outcome == "request_changes"
    written = _state_of(patched[0])
    assert written["request_changes"]["reviewers"] == ["deepseek-flash"]
    assert written["request_changes"]["head_sha"] == HEAD
    assert patched[0]["body"]["result"]["verdict"]["reviewers"][0]["verdict"] == "request-changes"


@pytest.mark.parametrize("coauthored", [True, False])
def test_credit_writeback_checks_the_parent_authors(doctor_oracle, coauthored):
    parent = _parent()
    credit = paid_review.BY_PIN["openai-credit-o3"]
    if coauthored:
        parent["result"]["models"]["authors"] = [credit.model]
    child = _child(
        "done",
        model=credit.model,
        reviewers=[{"model": credit.model, "verdict": "approve"}],
        head_sha=HEAD,
        review_envelope_check={
            "mode": "enforce",
            "signed": True,
            "valid": True,
            "model": credit.model,
            "expected_head": HEAD,
            "envelope_head": HEAD,
        },
    )
    child.update(claimed_provider=credit.provider, required_capabilities=["hard:" + credit.capability])
    doctor_outcome, _, _, _ = doctor_oracle(parent, [child])
    state = _port().decide(parent, [child], now=NOW)["inputs"]["review_state"]
    if coauthored:
        assert doctor_outcome == "review_failed"
        assert state["last_failure"] == "engine_gate_refused"
    else:
        assert doctor_outcome == "approved"
        assert state["approved"]["reviewers"] == [credit.model]


def test_doctor_schedules_a_retry_when_the_tracked_child_is_cancelled(doctor_oracle):
    outcome, _state, _verdict, patched = doctor_oracle(_parent(), [_dead_child()])
    assert outcome == "review_failed"
    written = _state_of(patched[0])
    # the failed reviewer joins tried[] from the state's own route record, the
    # child pointer is cleared and the next attempt waits the backoff
    assert written["tried"][-1]["model_id"] == "deepseek-flash"
    assert written["tried"][-1]["failure"] == "review_empty"
    assert written["review_job_id"] is None
    assert written["last_failure"] == "review_empty"
    assert written["next_attempt_at"] == NOW + review_queue.backoff_seconds(1)
    assert written["attempt"] == 1  # a failure spends no attempt


def test_doctor_rearms_then_parks_for_the_owner_when_attempts_are_spent(doctor_oracle):
    parent = _parent()
    parent["result"]["review_state"]["attempt"] = 3
    outcome, _state, _verdict, patched = doctor_oracle(parent, [_dead_child()])
    assert outcome == "rearmed"
    written = _state_of(patched[0])
    assert written["attempt"] == 0 and written["rearm_count"] == 1 and written["parked_reason"] is None
    parent["result"]["review_state"].update(rearm_count=2)
    outcome, _state, _verdict, patched = doctor_oracle(parent, [_dead_child()])
    assert outcome == "exhausted"
    written = _state_of(patched[0])
    assert written["parked_reason"] == "attempts_exhausted_owner_wait" and written["next_attempt_at"] is None


def test_doctor_refuses_the_rows_the_port_must_refuse(doctor_oracle):
    assert doctor_oracle(_parent(status="done"), [_approve_child()])[0] == "skipped_status"
    assert doctor_oracle(_parent(kind="review:build:zeroclaw"), [_approve_child()])[0] == "skipped_review_job"
    assert doctor_oracle(_parent(kind="triage:review"), [_approve_child()])[0] == "skipped_triage"
    assert doctor_oracle(_parent(repo="riskyeats"), [_approve_child()])[0] == "skipped_protected"
    resolved = _parent()
    resolved["result"]["review_state"]["approved"] = {"reviewers": ["x"], "head_sha": HEAD}
    assert doctor_oracle(resolved, [_approve_child()])[0] == "resolved"
    assert doctor_oracle(_parent(), [_child("running")])[0] == "awaited"


# --- the port reproduces the oracle -------------------------------------------


def _port():
    from hive.cp import review_writeback

    return review_writeback


def _same(left: dict, right: dict) -> None:
    """Equal bar the clock and the port's idempotency marker on tried[] (``review_job_id``, the doctor wrote none)."""

    def strip(state: dict) -> dict:
        out = {k: v for k, v in state.items() if k != "updated_at"}
        if isinstance(out.get("tried"), list):
            out["tried"] = [{k: v for k, v in t.items() if k != "review_job_id"} for t in out["tried"]]
        return out

    assert strip(left) == strip(right)


@pytest.mark.parametrize(
    "kids, outcome",
    [([_approve_child()], "approved"), ([_changes_child()], "request_changes"), ([_dead_child()], "review_failed")],
)
def test_the_port_writes_the_state_the_doctor_wrote(doctor_oracle, kids, outcome):
    rw = _port()
    parent = _parent()
    got, _state, _verdict, patched = doctor_oracle(parent, kids)
    assert got == outcome
    entry = rw.decide(parent, kids, now=NOW)
    assert entry is not None and entry["action"] == rw.ACT_WRITE_BACK and entry["tier"] == "automatic"
    assert entry["rule"] == f"{rw.RULE_WRITE_BACK}:{outcome}"
    _same(entry["inputs"]["review_state"], _state_of(patched[0]))
    assert entry["inputs"]["verdict"] == patched[0]["body"]["result"].get("verdict")
    assert entry["inputs"]["expected"]["review_state"] == parent["result"]["review_state"]
    assert entry["inputs"]["child_id"] == kids[0]["id"]


def test_the_port_rearms_and_parks_like_the_doctor(doctor_oracle):
    rw = _port()
    parent = _parent()
    parent["result"]["review_state"]["attempt"] = 3
    _o, _s, _v, patched = doctor_oracle(parent, [_dead_child()])
    entry = rw.decide(parent, [_dead_child()], now=NOW)
    assert entry["rule"].endswith(":rearmed")
    _same(entry["inputs"]["review_state"], _state_of(patched[0]))
    parent["result"]["review_state"].update(rearm_count=2)
    _o, _s, _v, patched = doctor_oracle(parent, [_dead_child()])
    entry = rw.decide(parent, [_dead_child()], now=NOW)
    assert entry["rule"].endswith(":exhausted")
    _same(entry["inputs"]["review_state"], _state_of(patched[0]))
    # already parked: the doctor wrote nothing, the port decides nothing
    parent["result"]["review_state"].update(_state_of(patched[0]))
    assert rw.decide(parent, [_dead_child()], now=NOW) is None


def test_the_port_refuses_what_the_doctor_refused():
    rw = _port()
    kids = [_approve_child()]
    assert rw.decide(_parent(status="done"), kids, now=NOW) is None
    assert rw.decide(_parent(kind="review:build:zeroclaw"), kids, now=NOW) is None
    assert rw.decide(_parent(kind="triage:review"), kids, now=NOW) is None
    assert rw.decide(_parent(repo="riskyeats"), kids, now=NOW) is None
    assert rw.decide(_parent(), [_child("running")], now=NOW) is None
    resolved = _parent()
    resolved["result"]["review_state"]["approved"] = {"reviewers": ["x"], "head_sha": HEAD}
    assert rw.decide(resolved, kids, now=NOW) is None
    legacy = _parent()
    del legacy["result"]["review_state"]  # adoption (row 6) owns a row with no state
    assert rw.decide(legacy, kids, now=NOW) is None


def test_an_approve_of_another_head_is_recorded_as_a_mismatch_never_an_approval():
    rw = _port()
    entry = rw.decide(_parent(), [_approve_child(OTHER)], now=NOW)
    state = entry["inputs"]["review_state"]
    assert "approved" not in state and state["last_failure"] == "review_head_mismatch"
    assert state["tried"][-1] == {
        "model_id": "deepseek-flash",
        "family": "deepseek",
        "failure": "review_head_mismatch",
        "at": NOW,
        "review_job_id": CHILD_DONE,
    }


def test_a_cp_dispatched_child_is_tracked_by_the_parent_marker_and_names_its_own_reviewer():
    """The cp dispatch writes ``auto_review_job_id`` only; the dead child's pin is the reviewer that failed."""
    rw = _port()
    parent = _parent()
    state = parent["result"]["review_state"]
    state.update(review_job_id=None, review_route=None, review_model=None)
    parent["result"]["auto_review_job_id"] = CHILD_DEAD
    dead = _child("cancelled", cid=CHILD_DEAD, model="muse-spark-1.3-contributor", failure_reason="review_ttl_expired")
    entry = rw.decide(parent, [dead], now=NOW)
    written = entry["inputs"]["review_state"]
    assert written["tried"][-1]["model_id"] == "muse-spark-1.3-contributor"
    assert written["tried"][-1]["review_job_id"] == CHILD_DEAD
    assert written["consumed_auto_review_job_id"] == CHILD_DEAD
    # idempotent: once consumed, the same dead child decides nothing more
    parent["result"]["review_state"] = written
    assert rw.decide(parent, [dead], now=NOW) is None


def test_decisions_cover_the_backlog_under_the_per_tick_cap(monkeypatch):
    rw = _port()
    monkeypatch.setenv(rw.PER_TICK_ENV, "1")
    second = _parent(id="01a1cb19-0000-7000-8000-000000000002")
    kid2 = _approve_child()
    kid2["parent_job_id"] = second["id"]
    jobs = [_parent(), second, _approve_child(), kid2]
    out = rw.decisions(jobs, now=NOW)
    assert len(out) == 1
    monkeypatch.delenv(rw.PER_TICK_ENV)
    assert {e["job_id"] for e in rw.decisions(jobs, now=NOW)} == {PARENT, second["id"]}


# --- the handler --------------------------------------------------------------


class FakeBus:
    def __init__(self, response=None):
        self.calls: list[dict] = []
        self.response = response or {"ok": True}

    def reclassify(self, job_ids, status, reason, *, fields=None, expected=None, expected_status=None):
        self.calls.append(
            {
                "ids": list(job_ids),
                "status": status,
                "fields": fields,
                "expected": expected,
                "exp_status": expected_status,
            }
        )
        return self.response


def _run(handler, *args):
    return asyncio.run(handler(*args))


def test_the_handler_writes_the_decided_state_with_compare_and_set():
    rw = _port()
    parent = _parent()
    entry = rw.decide(parent, [_approve_child()], now=NOW)
    bus = FakeBus()
    out = _run(rw.write_back_review_state, bus, entry, parent)
    assert out == {"ok": True}
    call = bus.calls[0]
    assert call["ids"] == [PARENT] and call["status"] == "needs-review" and call["exp_status"] == "needs-review"
    from hive.bus.routers.admin import _result_fields_match

    # An unrelated field can still be updated between decision and write-back.
    assert _result_fields_match(json.dumps({**parent["result"], "progress": 1}), call["expected"])
    fields = call["fields"]
    assert fields["review_state"]["approved"]["reviewers"] == ["deepseek-flash"]
    assert fields["verdict"]["head_sha"] == HEAD
    assert fields["review_evidence"]["review_job_id"] == CHILD_DONE  # the port names the child (the doctor wrote None)
    assert fields["reviewer"]["model"] == "deepseek-flash"  # review_record.apply, the doctor's derivation


@pytest.mark.parametrize(
    "key,replacement",
    [
        ("auto_review_job_id", CHILD_DEAD),
        ("head_sha", OTHER),
        ("review_evidence", {"review_job_id": CHILD_DEAD}),
        ("verdict", {"head_sha": OTHER}),
        ("models", {"author": "new-author"}),
        ("reviewer", {"model": "new-reviewer"}),
    ],
)
def test_new_review_observations_fence_off_old_writeback(key, replacement):
    from hive.bus.routers.admin import _result_fields_match

    rw = _port()
    parent = _parent()
    result = parent["result"]
    result["review_state"]["review_job_id"] = None
    result["auto_review_job_id"] = CHILD_DONE
    entry = rw.decide(parent, [_approve_child()], now=NOW)
    bus = FakeBus()
    _run(rw.write_back_review_state, bus, entry, parent)

    # The bus compares these fields inside the transaction, after the decision.
    expected = bus.calls[0]["expected"]
    assert _result_fields_match(json.dumps(result), expected)
    assert not _result_fields_match(json.dumps({**result, key: replacement}), expected)


def test_old_writeback_decision_without_child_or_head_fence_is_refused():
    from hive.cp import live_registry

    rw = _port()
    parent = _parent()
    entry = rw.decide(parent, [_approve_child()], now=NOW)
    entry["inputs"]["expected"] = {"review_state": parent["result"]["review_state"]}
    bus = FakeBus()
    with pytest.raises(live_registry.Refused, match="no_expected"):
        _run(rw.write_back_review_state, bus, entry, parent)
    assert bus.calls == []


def test_failed_child_cannot_schedule_backoff_for_its_replacement():
    from hive.bus.routers.admin import _result_fields_match

    rw = _port()
    parent = _parent()
    result = parent["result"]
    result["review_state"]["review_job_id"] = None
    result["auto_review_job_id"] = CHILD_DEAD
    entry = rw.decide(parent, [_child("cancelled", cid=CHILD_DEAD)], now=NOW)
    assert entry["inputs"]["outcome"] == "review_failed"
    expected = entry["inputs"]["expected"]
    assert _result_fields_match(json.dumps(result), expected)
    assert not _result_fields_match(json.dumps({**result, "auto_review_job_id": CHILD_DONE}), expected)


def test_the_handler_refuses_lane_b_moved_rows_and_the_kill_switch(monkeypatch):
    from hive.cp import live_registry

    rw = _port()
    parent = _parent()
    entry = rw.decide(parent, [_approve_child()], now=NOW)
    with pytest.raises(live_registry.Refused, match="lane_b"):
        _run(rw.write_back_review_state, FakeBus(), entry, {**parent, "repo": "etlantis"})
    with pytest.raises(live_registry.Refused, match="not_needs_review"):
        _run(rw.write_back_review_state, FakeBus(), entry, {**parent, "status": "done"})
    with pytest.raises(live_registry.Refused, match="not_a_work_row"):
        _run(rw.write_back_review_state, FakeBus(), entry, {**parent, "kind": "review:build:zeroclaw"})
    for bucket in ("skipped_conflict", "skipped_done", "skipped_in_flight"):
        with pytest.raises(live_registry.Refused, match="row_moved"):
            _run(rw.write_back_review_state, FakeBus({bucket: [PARENT]}), entry, parent)
    monkeypatch.setenv(rw.WRITEBACK_ENV, "0")
    with pytest.raises(live_registry.Refused, match="disabled"):
        _run(rw.write_back_review_state, FakeBus(), entry, parent)


def test_the_handler_is_registered_and_off_by_default(monkeypatch):
    from hive.cp import bus_client, live_registry

    rw = _port()
    assert live_registry.handler_for("reviewer", rw.ACT_WRITE_BACK) is rw.write_back_review_state
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", raising=False)
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS", raising=False)
    assert not bus_client.loop_allows(rw.ACT_WRITE_BACK, loop="reviewer")
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", rw.ACT_WRITE_BACK)
    assert bus_client.loop_allows(rw.ACT_WRITE_BACK, loop="reviewer")


# --- row 3: the stuck row becomes a question ----------------------------------


def test_an_exhausted_untouched_row_is_one_question_with_the_doctors_blocker():
    rw = _port()
    parent = _parent()
    parent["result"]["review_state"].update(
        attempt=3,
        rearm_count=2,
        review_job_id=None,
        parked_reason="attempts_exhausted_owner_wait",
        last_failure="review_empty",
    )
    out = rw.decisions([parent, _dead_child()], now=NOW)
    assert len(out) == 1
    q = out[0]
    assert q["rule"] == rw.RULE_STUCK and q["action"] == "ask_human" and q["tier"] == "needs_approval"
    assert "cross-family review attempts exhausted (3 tried, last failure review_empty)" in q["outcome"]["question"]
    assert q["outcome"]["evidence"]["idle_seconds"] == 7200
    # the queue still owns it while a review runs, or while it was touched recently
    assert rw.decisions([parent, _child("running")], now=NOW) == []
    assert rw.decisions([{**parent, "updated_at": NOW - 60}, _dead_child()], now=NOW) == []


def test_the_stuck_question_and_s6_are_never_deferred_as_transient():
    """The live loop (2026-11-11): a row whose failure_reason is reviewer_unavailable had every ask
    turned into ``transient_retry:reviewer_unavailable`` forever, S6 included (50 of 500 reviewer decisions)."""
    from hive.cp import remedy_tick

    rw = _port()
    row = {
        "job_id": PARENT,
        "triage_class": "unknown",
        "failure_reason": "reviewer_unavailable",
        "entered_at": NOW - 100,
    }
    asks = [
        {
            "job_id": PARENT,
            "rule": rw.RULE_STUCK,
            "action": "ask_human",
            "tier": "needs_approval",
            "outcome": {"question": "q"},
        },
        {"job_id": PARENT, "rule": "review_overreach", "action": "ask_human", "tier": "needs_approval", "outcome": {}},
        {"job_id": PARENT, "rule": "clobbered_branch", "action": "ask_human", "tier": "needs_approval", "outcome": {}},
        {"job_id": PARENT, "rule": "unknown", "action": "ask_human", "tier": "needs_approval", "outcome": {}},
    ]
    out, deferred = remedy_tick.defer_transient_asks(asks, [row], now=NOW)
    assert deferred == 1
    assert [e["action"] for e in out] == ["ask_human", "ask_human", "ask_human", "wait"]
    assert out[3]["rule"] == "transient_retry:reviewer_unavailable"
