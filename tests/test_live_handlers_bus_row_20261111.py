"""Live handlers decide on the BUS row, not the tick's lifecycle row (2026-11-11).

The runner hands a live handler the row it has for the entry's job id: the
tick's LIFECYCLE row, keyed ``job_id`` and carrying none of the bus fields a
decision reads (``id``, ``status``, ``kind``, ``result``). On the bus host the
author-gap handler re-decided on that row, ``_needs_review_child_jobs`` saw no
id, listed ``/v1/jobs?parent_job_id=`` (the whole table) and every live
``adopt_fix_head`` ended "child listing truncated job= (1000 of 12853)".

Pinned here, for the shared helper and for each of the three loops that
re-decide live (author_gap, continuation_sweep, triage):

* a row that carries the bus fields (an ``id``) is used as given, no read;
* a row without an ``id`` is replaced by the bus's current row for the entry's
  job id (the doctor's by-id read), and the decision is made on THAT row;
* when the bus has no such row the handler refuses cleanly (``no_bus_row``)
  instead of deciding on a shape that cannot be decided;
* the lifecycle row's lane-B flag still refuses, whatever the bus row says.
"""

from __future__ import annotations

import types
from typing import Any

import pytest

from hive.core import doctor_core
from hive.cp import author_gap, continuation_sweep, live_registry, triage
from hive.workers import doctor
from hive.workers import doctor_remediation as dr

JOB = "01aaaaaaaaaa-0000"
SHA_A = "a" * 40
SHA_B = "b" * 40


def lifecycle_row(job_id: str = JOB, **over: Any) -> dict:
    """The shape ``hive.cp.runner.lifecycle_rows`` hands the loops."""
    row = {
        "job_id": job_id,
        "state": "needs_review",
        "entered_at": 1.0,
        "triage_class": None,
        "review_rounds": 0,
        "owner": None,
        "waiting_for": None,
        "target_branch": "main",
        "merged_at": None,
        "repo": "mnemos",
        "submitter": "",
    }
    row.update(over)
    return row


# ---------------------------------------------------------------------------
# The shared helper.
# ---------------------------------------------------------------------------


class TestBusRowFor:
    def test_a_row_with_an_id_is_used_as_given_without_a_read(self):
        calls: list[str] = []
        row = {"id": JOB, "status": "needs-review"}
        out = live_registry.bus_row_for({"job_id": JOB}, row, lambda jid: calls.append(jid))
        assert out == row
        assert calls == []

    def test_a_lifecycle_row_is_replaced_by_the_bus_row(self):
        bus_row = {"id": JOB, "status": "needs-review", "kind": "build:zeroclaw"}
        calls: list[str] = []

        def lookup(jid):
            calls.append(jid)
            return dict(bus_row)

        out = live_registry.bus_row_for({"job_id": JOB}, lifecycle_row(), lookup)
        assert out == bus_row
        assert calls == [JOB]

    def test_no_bus_row_refuses(self):
        with pytest.raises(live_registry.Refused, match="no_bus_row"):
            live_registry.bus_row_for({"job_id": JOB}, lifecycle_row(), lambda jid: None)

    def test_no_job_id_refuses_before_any_read(self):
        calls: list[str] = []
        with pytest.raises(live_registry.Refused, match="no_job_id"):
            live_registry.bus_row_for({"job_id": ""}, lifecycle_row(""), lambda jid: calls.append(jid))
        assert calls == []

    def test_the_lifecycle_lane_b_flag_rides_onto_the_bus_row(self):
        out = live_registry.bus_row_for(
            {"job_id": JOB}, lifecycle_row(lane_b_excluded=True), lambda jid: {"id": JOB, "status": "queued"}
        )
        assert out["lane_b_excluded"] is True

    def test_a_failed_read_raises_not_refuses(self):
        def lookup(jid):
            raise RuntimeError("review chain lookup failed job=x http=503")

        with pytest.raises(RuntimeError, match="http=503"):
            live_registry.bus_row_for({"job_id": JOB}, lifecycle_row(), lookup)

    def test_a_non_mapping_row_is_treated_as_missing(self):
        out = live_registry.bus_row_for({"job_id": JOB}, None, lambda jid: {"id": JOB})
        assert out == {"id": JOB}


# ---------------------------------------------------------------------------
# author_gap: the incident's handler.
# ---------------------------------------------------------------------------


class _State:
    loaded_ok = True
    persist_ok = True

    def __init__(self):
        self.data: dict = {}

    def value(self, key, default=None):
        return self.data.get(key, default)

    def set_value(self, key, value, ttl=None):
        self.data[key] = value


def _work_row(**over):
    row = {
        "id": JOB,
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "head_branch": "hv/topic",
        "base_branch": "main",
        "repo": "mnemos",
        "project": "mnemos",
        "result": {
            "head_sha": SHA_A,
            "commits": [{"sha": SHA_A}],
            "remote_sha": SHA_A,
            "remote_verified": True,
            "pushed": True,
            "branch": "hv/topic",
            "repo": "mnemos",
        },
    }
    row.update(over)
    return row


@pytest.fixture
def gap_env(monkeypatch):
    """The doctor's wiring seam with recorders; ``jobs`` is the bus by id."""
    from hive.workers import doctor_review

    env = types.SimpleNamespace(jobs={}, child_calls=[], patched=[], submitted=[], lookups=[])

    def kids(row):
        env.child_calls.append(dict(row))
        return [
            {
                "id": "01cccccccccc-0000",
                "kind": dr.FIX,
                "status": "done",
                "parent_job_id": JOB,
                "head_branch": "hv/topic",
                "result": {
                    "head_sha": SHA_B,
                    "commits": [{"sha": SHA_B}],
                    "remote_sha": SHA_B,
                    "remote_verified": True,
                    "pushed": True,
                },
            }
        ]

    def chain_job(jid):
        env.lookups.append(jid)
        return env.jobs.get(str(jid or ""))

    monkeypatch.setattr(doctor_core, "STATE", _State())
    monkeypatch.setattr(doctor_core, "needs_review_child_jobs", kids)
    monkeypatch.setattr(doctor_core, "needs_review_child_review_jobs", lambda row: [])
    monkeypatch.setattr(doctor_review, "virtual_children", lambda row: [])
    monkeypatch.setattr(doctor_core, "author_gap_descends", lambda row, old, new: True)
    monkeypatch.setattr(doctor_core, "author_gap_routing", lambda: {"minimax": "usable", "deepseek_peak": False})
    monkeypatch.setattr(doctor_core, "chain_job", chain_job)
    monkeypatch.setattr(
        doctor_core,
        "patch_row_result",
        lambda row, updates: (env.patched.append((row.get("id"), dict(updates))), True)[1],
    )
    monkeypatch.setattr(
        doctor_core, "submit_job_spec", lambda spec: (env.submitted.append(dict(spec)), (200, {"id": "new1"}))[1]
    )
    monkeypatch.setattr(dr, "_marked_within", lambda *a, **k: False)
    monkeypatch.delenv(author_gap.MODE_ENV, raising=False)
    return env


class TestAuthorGapHandler:
    def test_a_lifecycle_row_is_decided_on_the_bus_row(self, gap_env):
        gap_env.jobs[JOB] = _work_row()
        entry = {"job_id": JOB, "action": author_gap.ACT_ADOPT, "inputs": {"allow_submit": False}}
        out = author_gap._apply(None, entry, lifecycle_row())
        assert out["executed"] is True
        assert out["action"] == author_gap.ACT_ADOPT
        # the decision read the BUS row: the child listing was asked for the real id
        assert gap_env.lookups == [JOB]
        assert gap_env.child_calls and all(c.get("id") == JOB for c in gap_env.child_calls)
        assert gap_env.patched and gap_env.patched[0][0] == JOB

    def test_no_bus_row_refuses_without_deciding(self, gap_env):
        entry = {"job_id": JOB, "action": author_gap.ACT_ADOPT, "inputs": {"allow_submit": False}}
        with pytest.raises(live_registry.Refused, match="no_bus_row"):
            author_gap._apply(None, entry, lifecycle_row())
        assert gap_env.child_calls == []
        assert gap_env.patched == []

    def test_a_bus_row_in_hand_is_not_read_again(self, gap_env):
        entry = {"job_id": JOB, "action": author_gap.ACT_ADOPT, "inputs": {"allow_submit": False}}
        out = author_gap._apply(None, entry, _work_row())
        assert out["executed"] is True
        assert gap_env.lookups == []

    def test_the_lifecycle_lane_b_flag_still_refuses(self, gap_env):
        gap_env.jobs[JOB] = _work_row()
        entry = {"job_id": JOB, "action": author_gap.ACT_ADOPT, "inputs": {"allow_submit": False}}
        with pytest.raises(live_registry.Refused):
            author_gap._apply(None, entry, lifecycle_row(lane_b_excluded=True))
        assert gap_env.patched == []


# ---------------------------------------------------------------------------
# continuation_sweep and triage: the same shape, the same fix.
# ---------------------------------------------------------------------------


class TestContinuationHandler:
    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        monkeypatch.setattr(doctor, "STATE", _State())
        monkeypatch.setattr(doctor_core, "STATE", _State())
        monkeypatch.delenv(continuation_sweep.MODE_ENV, raising=False)
        self.calls: list[dict] = []
        self.lookups: list[str] = []
        self.jobs: dict[str, dict] = {}

        def continue_one(row, **kwargs):
            self.calls.append(dict(row))
            return types.SimpleNamespace(status=dr.APPLIED, cause="mark", detail="", attempts=1), None

        def chain_job(jid):
            self.lookups.append(jid)
            return self.jobs.get(str(jid or ""))

        monkeypatch.setattr(dr, "continue_one", continue_one)
        monkeypatch.setattr(doctor, "_chain_job", chain_job)
        monkeypatch.setattr(doctor_core, "chain_job", chain_job)
        monkeypatch.setattr(doctor, "_verify_head_probe_for", lambda job: None)
        monkeypatch.setattr(doctor, "EVAL_SKIP", None)
        monkeypatch.setattr(doctor_core, "verify_head_probe_for", lambda job: None)
        monkeypatch.setattr(doctor_core, "EVAL_SKIP", None)

    def _bus_row(self):
        return {
            "id": JOB,
            "kind": "build:widget",
            "status": "needs-review",
            "repo": "graeae-hive",
            "head_branch": "hv/feature-x",
            "result": {},
        }

    def test_a_lifecycle_row_is_settled_on_the_bus_row(self):
        self.jobs[JOB] = self._bus_row()
        out = continuation_sweep.apply_continuation(
            None, {"job_id": JOB, "inputs": {"allow_submit": True}}, lifecycle_row(repo="graeae-hive")
        )
        assert out["status"] == dr.APPLIED
        assert self.lookups == [JOB]
        assert self.calls == [self._bus_row()]

    def test_no_bus_row_refuses_without_settling(self):
        with pytest.raises(live_registry.Refused, match="no_bus_row"):
            continuation_sweep.apply_continuation(None, {"job_id": JOB}, lifecycle_row(repo="graeae-hive"))
        assert self.calls == []

    def test_a_bus_row_in_hand_is_not_read_again(self):
        continuation_sweep.apply_continuation(None, {"job_id": JOB}, self._bus_row())
        assert self.lookups == []
        assert len(self.calls) == 1


class TestTriageHandler:
    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        monkeypatch.setattr(doctor, "STATE", _State())
        monkeypatch.delenv(triage.MODE_ENV, raising=False)
        self.processed: list[dict] = []
        self.patched: list[tuple] = []
        self.lookups: list[str] = []
        self.jobs: dict[str, dict] = {}

        def process(job):
            self.processed.append(dict(job))
            return {"exit_code": 0, "stdout": "ok", "action": {"action_type": "no_action"}}

        def chain_job(jid):
            self.lookups.append(jid)
            return self.jobs.get(str(jid or ""))

        monkeypatch.setattr(doctor, "process_triage_job", process)
        monkeypatch.setattr(
            doctor, "patch_job", lambda job_id, status, result=None: self.patched.append((job_id, status))
        )
        monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda topic, payload: None)
        monkeypatch.setattr(doctor, "_chain_job", chain_job)
        # pins follow their home (piece 7c-ii-b): triage resolves
        # its lazy seams from doctor_core, not the doctor main module.
        monkeypatch.setattr(doctor_core, "STATE", _State())
        monkeypatch.setattr(doctor_core, "process_triage_job", process)
        monkeypatch.setattr(
            doctor_core, "patch_job", lambda job_id, status, result=None: self.patched.append((job_id, status))
        )
        monkeypatch.setattr(doctor_core, "broadcast_message", lambda topic, payload, **kw: None)
        monkeypatch.setattr(doctor_core, "chain_job", chain_job)

    def _bus_row(self):
        return {
            "id": JOB,
            "kind": "triage:build:zeroclaw",
            "status": "queued",
            "description": "3 fails on build:zeroclaw",
            "repo": "mnemos",
            "project": "mnemos",
            "result": {},
        }

    def test_a_lifecycle_row_is_processed_as_the_bus_row(self):
        self.jobs[JOB] = self._bus_row()
        entry = {"job_id": JOB, "inputs": {"allow_execute": True}}
        out = triage.process_triage(None, entry, lifecycle_row(state="queued"))
        assert out["status"] == "done"
        assert self.lookups == [JOB]
        assert self.processed == [self._bus_row()]
        assert self.patched == [(JOB, "done")]

    def test_no_bus_row_refuses_without_processing(self):
        entry = {"job_id": JOB, "inputs": {"allow_execute": True}}
        with pytest.raises(live_registry.Refused, match="no_bus_row"):
            triage.process_triage(None, entry, lifecycle_row(state="queued"))
        assert self.processed == []
        assert self.patched == []

    def test_a_bus_row_in_hand_is_not_read_again(self):
        entry = {"job_id": JOB, "inputs": {"allow_execute": True}}
        triage.process_triage(None, entry, self._bus_row())
        assert self.lookups == []
        assert len(self.processed) == 1


def test_the_runner_hands_handlers_lifecycle_rows_keyed_job_id():
    """The premise: the executor's ``rows`` map is built from lifecycle rows (``job_id``)."""
    import inspect

    from hive.cp import runner

    source = inspect.getsource(runner.execute_live)
    assert 'by_job = {str(row.get("job_id") or ""): row for row in rows' in source
