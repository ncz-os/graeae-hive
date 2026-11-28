"""Two rows that look like author failures and are not (2026-11-05).

INBOX item 10 — a DELIVERED run carrying only zoder's cleanup chatter.
Zoder's exit-path bug (its fix is job 01a1aa0e-bf1f) exits 20/50 when it cannot
cancel a session, *after* the run committed and pushed. Live rows:
``01a1a9aa-9b44`` (delivered 6 commits), ``01a1a945-7580``, ``01a1a966-245f``,
``01a1a97b-bcea``. They must be ``delivered_with_cleanup_noise`` -- not a
failure, not a daemon fault -- and follow the review flow. A row whose loop
asked for changes (``01a1a969-4224``) and a row that pushed nothing
(``01a1a87c-8e6c``) stay ordinary rows.

INBOX item 9 — an empty author run after a long wait.
Seven backlog rows ran ~75 min on the saturated qwen38 route
(``elapsed_s`` 4488) and delivered ``files_changed: []``, ``finalizer
nothing_to_commit``, cost 0 (``01a1a973-cb63``, ``-19ed``, ``-ca00``, ``-ce53``,
``-d2ed``, ``-d7f7``, ``-f2c0``). That is the ROUTE, not the author:
``route_unproductive`` -> ``requeue_elsewhere`` on a different route, counted
against the route, with no author attempt spent.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from hive.cp import runner
from hive.cp.disposition import (
    Action,
    Loop,
    RowFacts,
    State,
    Triage,
    cleanup_noise_only,
    decide,
    is_cleanup_noise_delivery,
    is_route_unproductive,
)

sys.path.insert(0, str(Path(__file__).parent))
from test_runner import FakeBus, _query, _set_mode, bus_rows  # noqa: E402
from test_runner import db as _runner_db  # noqa: E402

NOW = 1_800_000_000.0

#: the real tail of 01a1a945-7580 (the lines that decide the verdict, verbatim).
NOISE_TAIL = (
    "[zoder] session 82bae69e-dd85-458c-adb6-b7bd3c684472 cancel not confirmed after 2 attempt(s) "
    "(daemon did not acknowledge session/cancel within 4.99999997s); the daemon never acknowledged it, "
    "but it is still running and this session could not establish that it was the only user of it, so it "
    "was left running and this session was abandoned. Treated as best-effort cleanup: the worktree is "
    "preserved, not discarded, and whatever the agent left running in the workspace is still reaped\n"
    "[zoder] cancelled agent session 82bae69e-dd85-458c-adb6-b7bd3c684472 (blocking, best effort)\n"
    "[zoder] left shared zeroclaw daemon pid=320306 running (the pid recorded for the daemon socket); "
    "it serves every zoder on this host, not just this run\n"
    "zoder: error: loop ended unresolved after 1 iteration(s)\n"
)
#: a real author failure: a failing test run, inside the same exit path.
REAL_FAILURE_TAIL = (
    "[zoder] iter 1: check failed (2 tests failed)\n"
    "FAILED tests/test_x.py::test_y - AssertionError: assert 1 == 2\n"
    "zoder: error: loop ended unresolved after 1 iteration(s)\n"
)


def _facts(**over) -> RowFacts:
    base = dict(job_id="j1", state=State.CLOSED, triage=Triage.UNKNOWN, age_min=40, bus_status="failed")
    base.update(over)
    return RowFacts(**base)


# ── the predicates ─────────────────────────────────────────────────────────


def test_the_real_noise_tail_is_cleanup_only():
    assert cleanup_noise_only(NOISE_TAIL) is True


def test_a_real_failure_in_the_same_exit_path_is_not_cleanup_only():
    assert cleanup_noise_only(REAL_FAILURE_TAIL) is False
    for text in ("", "   ", None):
        assert cleanup_noise_only(text) is False


def test_a_delivered_noise_row_is_the_cleanup_class():
    assert (
        is_cleanup_noise_delivery(delivered_remote_verified=True, final_verdict="comment", output_text=NOISE_TAIL)
        is True
    )


def test_a_missing_or_unrecognised_verdict_is_missing_proof():
    """Review 2026-11-05 (high): an absent verdict is not a clean one."""
    for verdict in (None, "", "   ", "unknown", "reviewer_unavailable"):
        assert (
            is_cleanup_noise_delivery(delivered_remote_verified=True, final_verdict=verdict, output_text=NOISE_TAIL)
            is False
        )


def test_a_rejected_loop_is_never_the_cleanup_class():
    """01a1a969-4224 pushed AND asked for changes: a real failure."""
    for verdict in ("request_changes", "request-changes", "blocked", "BLOCKED"):
        assert (
            is_cleanup_noise_delivery(delivered_remote_verified=True, final_verdict=verdict, output_text=NOISE_TAIL)
            is False
        )


def test_a_run_that_did_not_push_is_never_the_cleanup_class():
    """01a1a87c-8e6c: exit 50 with no commits is a real failure."""
    assert (
        is_cleanup_noise_delivery(delivered_remote_verified=False, final_verdict="comment", output_text=NOISE_TAIL)
        is False
    )
    assert (
        is_cleanup_noise_delivery(delivered_remote_verified=None, final_verdict=None, output_text=NOISE_TAIL) is False
    )


# ── the decisions ──────────────────────────────────────────────────────────


def test_a_delivered_noise_row_follows_the_review_flow():
    d = decide(_facts(delivered_remote_verified=True, final_verdict="comment", output_tail=NOISE_TAIL))
    assert d.action is Action.SUBMIT_REVIEW
    assert d.owner is Loop.REVIEWER
    assert "delivered_with_cleanup_noise" in d.reason
    assert d.evidence["noise"] == "session_cleanup"


def test_a_delivered_noise_row_already_in_review_waits_for_it():
    for state in (State.AWAITING_REVIEW, State.REVIEW_CHANGES, State.MERGE_READY):
        d = decide(
            _facts(
                state=state,
                delivered_remote_verified=True,
                final_verdict="comment",
                output_tail=NOISE_TAIL,
            )
        )
        assert d.action is Action.WAIT, state
        assert "delivered_with_cleanup_noise" in d.reason, state


def test_a_rejected_noise_row_keeps_the_ordinary_rule():
    d = decide(
        _facts(
            state=State.AWAITING_REVIEW,
            triage=Triage.HEAD_MISMATCH,
            delivered_remote_verified=True,
            final_verdict="request_changes",
            output_tail=NOISE_TAIL,
        )
    )
    assert "delivered_with_cleanup_noise" not in d.reason


def test_a_cancelled_or_deployed_row_is_never_re_opened():
    """Review 2026-11-05 (high): these rules must not resurrect a finished row."""
    cleanup = dict(delivered_remote_verified=True, final_verdict="comment", output_tail=NOISE_TAIL)
    for status in ("cancelled", "done", "running", "queued", ""):
        assert decide(_facts(bus_status=status, **cleanup)).action is not Action.SUBMIT_REVIEW
    for state in (State.MERGED, State.DEPLOYED):
        assert "delivered_with_cleanup_noise" not in decide(_facts(state=state, **cleanup)).reason
    unproductive = dict(author_changed_nothing=True, author_elapsed_s=4488.0, claimed_model="qwen38")
    for status in ("cancelled", "done", "running", "queued", "failed", ""):
        assert decide(_facts(bus_status=status, **unproductive)).action is not Action.REQUEUE_ELSEWHERE
    for state in (State.MERGED, State.DEPLOYED):
        assert not decide(_facts(state=state, **unproductive)).reason.startswith("route_unproductive")


def test_a_half_recorded_result_is_not_nothing_changed():
    """Review 2026-11-05 (high): both lists must be recorded to say "nothing"."""
    assert runner.delivered_run_facts({"result": {"commits": []}})["author_changed_nothing"] is None
    assert runner.delivered_run_facts({"result": {"files_changed": []}})["author_changed_nothing"] is None
    assert (
        runner.delivered_run_facts({"result": {"commits": [], "files_changed": []}})["author_changed_nothing"] is True
    )


def test_an_unproductive_long_run_requeues_on_another_route():
    # Item 15: only a stuck row (claimed/needs-review) is re-offered.
    d = decide(
        _facts(
            state=State.AWAITING_REVIEW,
            bus_status="needs-review",
            author_changed_nothing=True,
            author_elapsed_s=4488.0,
            claimed_model="qwen38",
        )
    )
    assert d.action is Action.REQUEUE_ELSEWHERE
    assert d.owner is Loop.WORKER
    assert d.reason.startswith("route_unproductive")
    assert d.evidence["claimed_model"] == "qwen38"
    assert d.evidence["avoid_models"] == ["qwen38"], "the same route must not be offered again"
    assert d.evidence["route_change"] is True
    assert d.evidence["author_attempt_spent"] is False
    assert d.evidence["elapsed_s"] == 4488.0


def test_a_short_empty_run_is_not_route_unproductive():
    """Under half an hour the ordinary empty-delivery/failure ladder applies."""
    for elapsed in (0.0, 60.0, 1799.0):
        assert is_route_unproductive(author_changed_nothing=True, author_elapsed_s=elapsed) is False


def test_a_run_that_changed_something_is_never_route_unproductive():
    assert is_route_unproductive(author_changed_nothing=False, author_elapsed_s=4488.0) is False
    assert is_route_unproductive(author_changed_nothing=None, author_elapsed_s=4488.0) is False


def test_an_unrecorded_elapsed_is_not_proof():
    for elapsed in (None, "4488", True):
        assert is_route_unproductive(author_changed_nothing=True, author_elapsed_s=elapsed) is False


# ── the runner supplies the facts ──────────────────────────────────────────


def _bus_row(job_id: str, result: dict, *, status: str = "failed", model: str = "qwen38") -> dict:
    return {
        "id": job_id,
        "repo": "worker",
        "base_branch": "deploy/integrate-20261017",
        "status": status,
        "head_branch": f"hv/{job_id}",
        "head_sha": "abc123",
        "claimed_model": model,
        "result": result,
    }


def test_delivered_run_facts_reads_the_real_result_shape():
    result = {
        "commits": ["8e4b52813bfc"],
        "files_changed": ["pkg/widget.py"],
        "elapsed_s": 4488,
        "remote_verified": True,
        "loop_result": {"teardown": {"final_verdict": "request_changes"}},
    }
    facts = runner.delivered_run_facts({"result": result})
    assert facts["author_elapsed_s"] == 4488.0
    assert facts["author_changed_nothing"] is False
    assert facts["delivered_remote_verified"] is True
    assert facts["final_verdict"] == "request_changes"
    assert facts["output_tail"] is None, "no tail recorded is None, never an empty success"


def test_the_output_text_includes_the_loops_own_failure_strings():
    """A failure the loop wrote down cannot hide behind a noisy tail."""
    result = {
        "commits": ["8e4b52813bfc"],
        "files_changed": ["pkg/widget.py"],
        "remote_verified": True,
        "tail": NOISE_TAIL,
        "loop_result": {"teardown": {"final_verdict": "comment", "error": "tests failed on the branch"}},
    }
    facts = runner.delivered_run_facts({"result": result})
    assert "tests failed on the branch" in facts["output_tail"]
    assert (
        is_cleanup_noise_delivery(
            delivered_remote_verified=True, final_verdict="comment", output_text=facts["output_tail"]
        )
        is False
    )


def test_delivered_run_facts_refuses_to_call_an_absent_list_empty():
    facts = runner.delivered_run_facts({"result": {"elapsed_s": 4488}})
    assert facts["author_changed_nothing"] is None, "no list is not proof that nothing changed"
    assert facts["delivered_remote_verified"] is False


@pytest.fixture
def db(tmp_path):
    return _runner_db.__wrapped__(tmp_path)


def _decisions(db) -> dict[str, dict]:
    import json

    out = {}
    for job_id, rule, action, inputs, outcome in _query(
        db,
        "SELECT job_id, rule, action, inputs_json, outcome_json FROM decisions WHERE loop = 'disposition'",
    ):
        out[job_id] = {
            "rule": rule,
            "action": action,
            "inputs": json.loads(inputs or "{}"),
            "outcome": json.loads(outcome or "{}"),
        }
    return out


DELIVERED_NOISE = _bus_row(
    "df-noise",
    {
        "commits": ["8e4b52813bfc"],
        "files_changed": ["pkg/widget.py"],
        "remote_verified": True,
        "remote_sha": "8e4b52813bfc",
        "head_sha": "8e4b52813bfc",
        "exit_code": 50,
        "tail": NOISE_TAIL,
        "loop_result": {"teardown": {"final_verdict": "comment"}},
    },
    status="needs-review",
)
REJECTED_NOISE = _bus_row(
    "df-rejected",
    {
        "commits": ["1a2b3c4d5e6f"],
        "files_changed": ["pkg/widget.py"],
        "remote_verified": True,
        "exit_code": 50,
        "tail": NOISE_TAIL,
        "loop_result": {"teardown": {"final_verdict": "request_changes"}},
    },
    status="needs-review",
)
UNPRODUCTIVE = _bus_row(
    "df-empty",
    {"commits": [], "files_changed": [], "elapsed_s": 4488, "exit_code": 0, "cost_usd": 0},
    status="needs-review",  # item 15: only a stuck row is re-offered
)


def test_the_runner_never_labels_a_finished_row_with_those_classes():
    """Review 2026-11-05 (high): the label obeys the same gate as the decision."""
    shaped = {
        "delivered_remote_verified": True,
        "final_verdict": "comment",
        "output_tail": NOISE_TAIL,
        "author_changed_nothing": True,
        "author_elapsed_s": 4488.0,
    }
    for status in ("cancelled", "done", "running", "queued"):
        assert runner.triage_class({**shaped, "status": status}) not in {
            "delivered_with_cleanup_noise",
            "route_unproductive",
        }, status
    for state in ("merged", "deployed"):
        assert runner.triage_class({**shaped, "status": "needs-review", "state": state}) is None, state
    assert (
        runner.triage_class({**shaped, "status": "needs-review", "state": "awaiting_review"})
        == "delivered_with_cleanup_noise"
    )


def test_the_tick_classifies_and_decides_both_shapes(db):
    _set_mode(db, "disposition", "dry_run")
    with FakeBus(bus_rows() + [DELIVERED_NOISE, REJECTED_NOISE, UNPRODUCTIVE]) as bus:
        runner.tick(connection=runner.sqlite_connection(str(db)), bus_url=bus.url, now=NOW)
    recorded = _decisions(db)
    noise = recorded.get("df-noise", {})
    assert noise.get("inputs", {}).get("triage_class") == "delivered_with_cleanup_noise", noise
    assert "delivered_with_cleanup_noise" in noise.get("rule", ""), noise
    assert noise.get("action") != "requeue_elsewhere", noise

    rejected = recorded.get("df-rejected", {})
    assert rejected.get("inputs", {}).get("triage_class") != "delivered_with_cleanup_noise", rejected

    empty = recorded.get("df-empty", {})
    assert empty.get("inputs", {}).get("triage_class") == "route_unproductive", empty
    assert empty.get("action") == "requeue_elsewhere", empty
    assert empty.get("outcome", {}).get("evidence", {}).get("avoid_models") == ["qwen38"], empty
