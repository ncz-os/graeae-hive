"""Doctor gates come ONLY from the deterministic verifier (operator 2026-11-01).

Live 2026-11-01 the verify job was run by an LLM agent; the only
``returncode`` in its result was the echoed brief inside ``result.tail``, no
gate record was ever written and every sweep logged "gates pending". Now:

* the verify job is claimable only by agent kind ``verifier``, and its first
  description line is ``VERIFY_SPEC {json}``;
* ``read_verify_result`` requires ``runner == "hive-verifier"`` (and the repo)
  on the result itself, refuses a negative returncode (the verifier's "could
  not verify"), and never reads JSON out of ``tail``;
* a verify job that finished with no valid record is marked ``unreadable``,
  re-requested at most twice, then escalated once -- never a loop, never clean.
"""

# ruff: noqa: F811 -- `state` is an imported pytest fixture used as a parameter

from __future__ import annotations

import json
import os

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import pytest

from hive.workers import doctor_remediation as dr
from test_doctor_continuation_rounds_20261101 import (  # noqa: F401 -- table_only is an autouse fixture
    NOW,
    TIP,
    table_only,
    work_row,
)
from test_doctor_gates_provider_20261101 import (  # noqa: F401, F811 -- state is a fixture
    BASE,
    REPO,
    Gated,
    state,
    strong,
    verify_job,
    verify_result,
)


def test_only_the_verifier_may_claim_the_verify_job():
    assert dr.VERIFY_ELIGIBLE_KINDS == ("verifier",)
    assert dr.verify_spec(work_row(), TIP)["eligible_kinds"] == ["verifier"]


def test_the_first_description_line_is_the_machine_readable_spec():
    row = work_row()
    first, brief = dr.verify_spec(row, TIP)["description"].split("\n", 1)
    assert first.startswith("VERIFY_SPEC ")
    assert json.loads(first[len("VERIFY_SPEC ") :]) == {
        "repo": REPO,
        "head_branch": row["head_branch"],
        "base": BASE,
        "tip": TIP,
    }
    assert TIP in brief and "import_preflight" in brief


# ── the reader: only the verifier's own result is evidence ──────────────────


def test_a_result_without_the_verifier_runner_never_becomes_a_gate_record():
    llm = {k: v for k, v in verify_result().items() if k != "runner"}
    assert dr.read_verify_result(verify_job(llm), repo=REPO, base=BASE, tip=TIP) is None
    for runner in ("zeroclaw", "hive_verifier", "", None, "Hive-Verifier"):
        result = {**verify_result(), "runner": runner}
        assert dr.read_verify_result(verify_job(result), repo=REPO, base=BASE, tip=TIP) is None, runner


def test_a_verifier_shaped_json_in_the_tail_is_never_evidence():
    tail = "agent says:\n" + json.dumps(verify_result()) + "\n"
    job = verify_job({"tail": tail, "exit_code": 0})
    assert dr.read_verify_result(job, repo=REPO, base=BASE, tip=TIP) is None


@pytest.mark.parametrize(
    "result",
    [
        {**verify_result(), "repo": "fleet-ops"},
        {k: v for k, v in verify_result().items() if k != "repo"},
    ],
)
def test_a_foreign_repo_or_an_unknown_verdict_is_no_record(result):
    assert dr.read_verify_result(verify_job(result), repo=REPO, base=BASE, tip=TIP) is None


def test_a_tip_mismatch_is_stale_evidence_never_a_gate_record():
    """A "tip mismatch" verdict is about the TIP, and "not run" is not dirty.

    The verifier's stale-tip record carries ``tests_run: False`` and no
    ``returncode``: no suite was run, so it is no gate record (the record's own
    fields say so, never the bus status), and staleness keeps its own handling.
    The provider decides staleness FIRST, so no "dirty suite" finding is
    invented from a preflight that was never run."""
    from hive.workers import hive_verifier as hv

    stale = hv.stale_tip_result({"repo": REPO, "base": BASE, "tip": TIP, "head_branch": "hv/x"}, "hydra", "1" * 40)
    assert "returncode" not in stale and stale["tests_run"] is False
    assert dr.read_verify_result(verify_job(stale), repo=REPO, base=BASE, tip=TIP) is None
    assert dr.verify_tip_stale(tip_mismatch_job()) is True


@pytest.mark.parametrize("kinds", [["zeroclaw"], ["verifier", "zeroclaw"], ["*"], []])
def test_a_job_eligible_for_anyone_but_the_verifier_is_no_record(kinds):
    job = verify_job()
    job["eligible_kinds"] = kinds
    assert dr.read_verify_result(job, repo=REPO, base=BASE, tip=TIP) is None


def test_the_verifier_record_names_its_runner():
    rec = dr.read_verify_result(verify_job(), repo=REPO, base=BASE, tip=TIP)
    assert rec["runner"] == "hive-verifier" and rec["host"] == "hydra"


# ── unreadable: bounded re-requests, then one escalation ────────────────────

LLM_RESULT = {"tail": "READ-ONLY verification ... returncode ...", "exit_code": 0}


def _finish(g: Gated, n: int, result=None, status="needs-review") -> str:
    jid = f"01a1d000-0000-7000-8000-{n:012d}"
    g.jobs[jid] = verify_job(LLM_RESULT if result is None else result, status=status, jid=jid)
    return jid


def test_an_unreadable_verify_is_re_requested_twice_then_escalated_once(state):
    row = work_row()
    g = Gated(state, strong(row))
    g.sweep([row])
    assert len(g.verifies) == 1
    keys = [g.verifies[0]["idempotency_key"]]

    # 1st job finishes with no valid record -> marked unreadable, re-request #1.
    _finish(g, 1)
    summary = g.sweep([row])
    assert summary.get(dr.VERIFY_REQUESTED) == 1, summary
    assert len(g.verifies) == 2
    keys.append(g.verifies[1]["idempotency_key"])

    # Still running: pending, nothing new.
    summary = g.sweep([row])
    assert summary.get(dr.VERIFY_PENDING) == 1 and len(g.verifies) == 2, summary

    # 2nd job unreadable -> re-request #2.
    _finish(g, 2, status="dead-letter")
    g.sweep([row])
    assert len(g.verifies) == 3
    keys.append(g.verifies[2]["idempotency_key"])
    assert len(set(keys)) == 3, keys  # a fresh key each time, or the bus returns the old job

    # 3rd job unreadable -> escalate ONCE, no 4th request.
    _finish(g, 3)
    summary = g.sweep([row])
    assert summary.get(dr.ESCALATED) == 1, summary
    assert len(g.verifies) == 3
    assert len(g.escalated) == 1 and g.escalated[0][0] == row["id"]
    assert "no valid verifier record" in g.escalated[0][1]

    # Never a loop, never clean.
    for _ in range(3):
        summary = g.sweep([row])
        assert summary.get(dr.VERIFY_UNREADABLE) == 1, summary
    assert len(g.verifies) == 3 and len(g.escalated) == 1
    assert g.mergeable == [] and dr.green_marker(state, row["id"]) is None
    assert dr.gate_record(state, repo=REPO, base=BASE, tip=TIP) is None


def test_a_valid_result_after_an_unreadable_one_turns_the_row_green(state):
    row = work_row()
    g = Gated(state, strong(row))
    g.sweep([row])
    _finish(g, 1)
    g.sweep([row])
    assert len(g.verifies) == 2
    _finish(g, 2, result=verify_result())
    summary = g.sweep([row])
    assert summary.get(dr.GREEN) == 1, summary
    assert len(g.mergeable) == 1 and g.escalated == []


def test_an_unsettled_verify_job_is_pending_not_unreadable(state):
    row = work_row()
    g = Gated(state, strong(row))
    g.sweep([row])
    _finish(g, 1, status="claimed")
    for _ in range(4):
        summary = g.sweep([row])
        assert summary.get(dr.VERIFY_PENDING) == 1, summary
    assert len(g.verifies) == 1 and g.escalated == []


def test_dry_run_neither_re_requests_nor_escalates(state):
    row = work_row()
    g = Gated(state, strong(row))
    g.sweep([row])
    _finish(g, 1)
    g.sweep([row], dry_run=True)
    assert len(g.verifies) == 1 and g.escalated == []


# ── tip mismatch: the stale (row, tip) is never re-requested ────────────────
# Live 2026-11-01: the verifier refuses a tip the branch has moved past
# ("tip mismatch", returncode -1, correct), but the doctor re-requested the
# SAME stale tip up to VERIFY_UNREADABLE_RETRIES more times and escalated.
# A stale (row, tip) is a verdict about the TIP, so it must not be re-asked:
# the normal head logic then re-reads the row's current head.


TIP_MISMATCH_RESULT = {
    "returncode": -1,
    "summary": "tip mismatch",
    "detail": "tip mismatch: origin/x is at 111111111111, requested 5d2e8a0c7b41",
    "import_preflight": {"clean": False, "detail": "not run: tip mismatch"},
    "base": BASE,
    "tip": TIP,
    "repo": REPO,
    "runner": dr.VERIFY_RUNNER,
    "host": "hydra",
}


def tip_mismatch_job(**over) -> dict:
    """The verifier's (correct) refusal of a tip the branch has moved past."""
    return verify_job({**TIP_MISMATCH_RESULT, **over})


def _rehead(g: Gated, row: dict, new_tip: str) -> dict:
    """The row as the bus hands it over once its head moved past the stale tip."""
    moved = json.loads(json.dumps(row))
    moved["head_sha"] = new_tip
    moved["result"]["head_sha"] = new_tip
    return moved


NEW_TIP = "6e3f9b1d8c52a0f47b2e1d6c9a8f3b5d0e7c4f21"


def test_a_tip_mismatch_marks_the_tip_stale_and_is_never_re_requested(state):
    row = work_row()
    g = Gated(state, strong(row))
    g.sweep([row])
    assert len(g.verifies) == 1
    _finish(g, 1, result=TIP_MISMATCH_RESULT)
    for _ in range(3):
        g.sweep([row])
        assert len(g.verifies) == 1, "a stale tip must not be re-requested"
    assert g.escalated == []
    marker = state.value(dr.verify_marker_key(row["id"], TIP), None)
    assert marker["stale"] is True and marker["detail"].startswith("tip mismatch")
    assert dr.gate_record(state, repo=REPO, base=BASE, tip=TIP) is None
    assert dr.green_marker(state, row["id"]) is None and g.mergeable == []


def test_the_stale_tip_outcome_names_the_audit_reason(state):
    row = work_row()
    g = Gated(state, strong(row))
    g.sweep([row])
    _finish(g, 1, result=TIP_MISMATCH_RESULT)
    summary = g.sweep([row])
    assert summary.get(dr.VERIFY_STALE) == 1, summary
    assert summary.get(dr.VERIFY_REQUESTED) is None


def test_a_moved_head_is_verified_again_under_its_new_tip(state):
    row = work_row()
    g = Gated(state, strong(row))
    g.sweep([row])
    _finish(g, 1, result=TIP_MISMATCH_RESULT)
    g.sweep([row])
    moved = _rehead(g, row, NEW_TIP)
    g.children_of = strong(moved)
    summary = g.sweep([moved])
    assert summary.get(dr.VERIFY_REQUESTED) == 1, summary
    assert len(g.verifies) == 2
    assert json.loads(g.verifies[1]["description"].split("\n", 1)[0][len("VERIFY_SPEC ") :])["tip"] == NEW_TIP


def test_a_stale_tip_stays_stale_across_a_reload(state):
    """Staleness is durable state, not a per-sweep in-memory set."""
    row = work_row()
    g = Gated(state, strong(row))
    g.sweep([row])
    _finish(g, 1, result=TIP_MISMATCH_RESULT)
    g.sweep([row])
    fresh = Gated(state, strong(row))
    fresh.jobs = dict(g.jobs)
    for _ in range(2):
        assert fresh.sweep([row]).get(dr.VERIFY_STALE) == 1
    assert fresh.verifies == [] and fresh.escalated == []


def test_a_negative_verdict_that_is_not_a_tip_mismatch_is_still_re_requested(state):
    """Only 'tip mismatch' is staleness: a crashed/infra verdict keeps its retries."""
    row = work_row()
    g = Gated(state, strong(row))
    g.sweep([row])
    _finish(g, 1, result={"returncode": -1, "summary": "timeout", "detail": "timeout after 2400s in clone"})
    summary = g.sweep([row])
    assert summary.get(dr.VERIFY_REQUESTED) == 1, summary
    assert len(g.verifies) == 2
    assert (state.value(dr.verify_marker_key(row["id"], TIP), None) or {}).get("stale") is None


def test_a_stale_marker_written_by_an_earlier_sweep_short_circuits_the_retry(state):
    """The marker alone is enough: a fresh provider/sweep asks nothing."""
    row = work_row()
    state.set_value(
        dr.verify_marker_key(row["id"], TIP),
        {"job_id": "j", "at": NOW, "attempt": 1, "stale": True, "detail": "tip mismatch: x is at 1111"},
        ttl=dr.MARK_TTL_SEC,
    )
    g = Gated(state, strong(row))
    summary = g.sweep([row])
    assert summary.get(dr.VERIFY_STALE) == 1, summary
    assert g.verifies == [] and g.escalated == []


@pytest.mark.parametrize(
    "result",
    [
        {"returncode": -1, "summary": "tip mismatch", "detail": "tip mismatch: elsewhere"},
        {"returncode": 0, "summary": "tip mismatch", "detail": "x"},
        {"returncode": -1, "summary": "timeout", "detail": "tip mismatch but a timeout won"},
        {"returncode": -1, "summary": "x", "detail": "tip mismatch"},
    ],
)
def test_only_minus_1_and_a_tip_mismatch_detail_is_stale(result):
    job = {**verify_job(result), "status": "needs-review"}
    stale = (
        result["returncode"] == -1
        and result["summary"] == "tip mismatch"
        and result["detail"].startswith("tip mismatch")
    )
    assert dr.verify_tip_stale(job) is stale


@pytest.mark.parametrize("value", [None, {}, {"result": "x"}, {"result": {"returncode": -1}}, "tip mismatch"])
def test_an_unreadable_result_is_not_stale(value):
    assert dr.verify_tip_stale(value) is False


@pytest.mark.parametrize("status", ["queued", "claimed", "running"])
def test_an_unsettled_job_is_not_stale_yet(status):
    assert dr.verify_tip_stale({**tip_mismatch_job(), "status": status}) is False
