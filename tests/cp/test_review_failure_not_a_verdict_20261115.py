"""A review no model produced is not a verdict (W2 drain, 2026-11-15).

Live replay (``fixtures/review_children_20261115.json``, 24 h of review children on the bus): zoder records
``request_changes`` for a review child whose evidence says ``failure.class = transient / reviewers_unavailable``
(0 of 1 reviewers completed), ``permanent / diff_truncated`` (diff over 1 MiB) or ``blocked / review_blocked``.
The control plane read that word as a real verdict: the row went to ``review_changes_requested`` (a fix round for
a review nobody gave), the merge gate said ``not_review_approved``, and the route circuit breaker counted the
child as a GOOD outcome because it ended with a verdict word, so a route that answered ``reviewers_unavailable``
for 28 of 250 children was never taken out of the pick.

Also the TYDEUS alias: the vLLM serves ``tydeus-coder arete-27b qwen38`` and answers ``model: tydeus-coder`` for
a request for ``qwen38``; zoder refuses it as ``reviewer provenance mismatch`` (exit 20). That is a ROUTE fault
(deterministic until the alias is configured), not ``reviewer_unavailable``: the circuit opens at once for an
hour and the pick falls through to the next permitted route.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

from hive import review_verdict
from hive.cp import reviewer, runner
from hive.cp import routes as cp_routes

NOW = 1_794_710_000.0
FIXTURE = json.loads((Path(__file__).parent / "fixtures" / "review_children_20261115.json").read_text())
CHILDREN = FIXTURE["children"]
ALIAS = FIXTURE["alias_mismatch"]


def _failure(child):
    return ((child["result"].get("review_evidence") or {}).get("failure") or {}).get("class")


def _by_class(name):
    found = [c for c in CHILDREN if c["status"] == "done" and _failure(c) == name]
    assert found, f"the fixture must carry a live {name} review child"
    return found


@pytest.fixture(autouse=True)
def _switch_default(monkeypatch):
    monkeypatch.delenv(review_verdict.FAILURE_AS_VERDICT_ENV, raising=False)


# ---- the verdict reading ----------------------------------------------------------------------------


def test_the_live_failure_shape_is_a_recorded_failure():
    """``_recorded_failure`` read ``evidence.failure`` as text; the live value is a dict (class, code, detail)."""
    for child in _by_class("transient") + _by_class("permanent"):
        assert review_verdict._recorded_failure(child["result"]) is True


@pytest.mark.parametrize("child", [c for c in CHILDREN if c["status"] == "done" and _failure(c) == "transient"])
def test_a_transient_failure_is_no_verdict_at_all(child):
    assert child["result"]["review_verdict"] == "request_changes", "the live worker word this replays"
    assert review_verdict.cp_child_verdict(copy.deepcopy(child["result"])) is None


@pytest.mark.parametrize("child", [c for c in CHILDREN if c["status"] == "done" and _failure(c) == "permanent"])
def test_a_truncated_diff_is_no_verdict_either(child):
    assert child["result"]["review_evidence"]["failure"]["code"] == "diff_truncated"
    assert review_verdict.cp_child_verdict(copy.deepcopy(child["result"])) is None


@pytest.mark.parametrize("child", [c for c in CHILDREN if c["status"] == "done" and _failure(c) == "blocked"])
def test_a_blocked_review_a_model_answered_is_still_its_verdict(child):
    """``review_blocked`` over ``ok_models`` 1 is a real ``request_changes``: only a review NO model produced is void."""
    assert child["result"]["review_evidence"]["ok_models"] == 1
    verdict = review_verdict.cp_child_verdict(copy.deepcopy(child["result"]))
    assert verdict is not None and verdict["verdict"] == "request_changes"


def test_a_real_verdict_is_untouched():
    approves = [c for c in CHILDREN if c["status"] == "done" and not _failure(c) and c["result"].get("review_verdict")]
    assert approves
    for child in approves:
        verdict = review_verdict.cp_child_verdict(copy.deepcopy(child["result"]))
        assert verdict == review_verdict.child_verdict(copy.deepcopy(child["result"])) and verdict is not None


def test_one_model_answering_makes_it_a_review_even_when_another_failed():
    result = copy.deepcopy(_by_class("transient")[0]["result"])
    result["review_evidence"]["ok_models"] = 1
    assert review_verdict.review_failure(result) is None
    assert review_verdict.cp_child_verdict(result)["verdict"] == "request_changes"


def test_the_kill_switch_restores_the_old_reading(monkeypatch):
    monkeypatch.setenv(review_verdict.FAILURE_AS_VERDICT_ENV, "on")
    child = _by_class("transient")[0]
    assert review_verdict.cp_child_verdict(copy.deepcopy(child["result"]))["verdict"] == "request_changes"


def test_the_lifecycle_marker_and_facts_ignore_a_review_nobody_gave():
    parent = {"id": "p", "result": {"head_sha": _by_class("transient")[0]["result"]["reviewed_head"]}}
    child = copy.deepcopy(_by_class("transient")[0])
    assert runner.child_review_marker(parent, child) is None
    assert "review_verdict" not in runner.child_review_facts(parent, child)


# ---- the route circuit breaker -------------------------------------------------------------------------


def _job(child, route):
    job = copy.deepcopy(child)
    job["preferred_models"] = [route]
    job["ended_at"] = NOW - 30
    return job


def test_a_reviewers_unavailable_child_is_a_failed_outcome_for_its_route():
    job = _job(_by_class("transient")[0], "cerberus-reviewer")
    outcome = cp_routes.review_outcome("cerberus-reviewer", job, NOW)
    assert outcome is not None and outcome.ok is False


def test_a_diff_that_no_route_can_read_says_nothing_about_the_route():
    for child in _by_class("permanent"):
        assert cp_routes.review_outcome("tydeus-reviewer", _job(child, "tydeus-reviewer"), NOW) is None


def test_three_reviewers_unavailable_children_open_the_route_and_the_pick_falls_through():
    transient = _by_class("transient")[0]
    outcomes = [
        cp_routes.review_outcome("cerberus-reviewer", _job(transient, "cerberus-reviewer"), NOW - i) for i in range(3)
    ]
    opened = cp_routes.route_circuit(outcomes, NOW)
    assert opened == {"cerberus-reviewer": NOW + cp_routes.CIRCUIT_OPEN_SEC}
    assert _pick(opened) not in (None, "cerberus-reviewer")
    assert _pick({}) in ("tydeus-qwen38", "cerberus-reviewer")


def _pick(opened):
    routes = [
        cp_routes.Route(id="tydeus-qwen38", model="qwen38", family="alibaba", launch="qwen38", location="local"),
        cp_routes.Route(id="cerberus-reviewer", model="cerberus-reviewer", family="meta", location="local"),
        cp_routes.Route(id="deepseek-flash", model="deepseek-flash", family="deepseek"),
        cp_routes.Route(id="eih-nemotron", model="nvidia/nemotron-3-ultra-550b-a55b", family="nvidia"),
    ]
    import dataclasses

    routes = [dataclasses.replace(r, saturated_until=cp_routes.breaker_until(r, opened)) for r in routes]
    picked = reviewer.pick_route(routes, authors=["claude-sonnet-5-5"], now=NOW)
    return picked.id if picked else None


# ---- the alias mismatch -------------------------------------------------------------------------------


def test_the_alias_mismatch_is_classified_with_the_names_in_it():
    found = [review_verdict.alias_mismatch(c["result"]) for c in ALIAS]
    assert found and all(f == ("qwen38", "tydeus-coder") for f in found)


def test_an_alias_mismatch_is_not_reviewer_unavailable_and_opens_the_route_at_once():
    job = _job(ALIAS[0], "qwen38")
    job["status"] = "cancelled"
    outcome = cp_routes.review_outcome("qwen38", job, NOW)
    assert outcome.ok is False and outcome.signal == cp_routes.SIGNAL_ALIAS_MISMATCH
    opened = cp_routes.route_circuit([outcome], NOW)
    assert opened == {"qwen38": NOW + cp_routes.ALIAS_MISMATCH_OPEN_SEC}
    picked = _pick(opened)
    assert picked not in (None, "tydeus-qwen38"), "the same route is never retried inside the window"


def test_one_alias_mismatch_is_enough_but_a_plain_failure_is_not():
    plain = cp_routes.ReviewOutcome("qwen38", NOW - 5, ok=False)
    assert cp_routes.route_circuit([plain], NOW) == {}


def test_the_failure_class_names_the_signal_for_the_slo():
    job = _job(ALIAS[0], "qwen38")
    assert cp_routes.review_failure_signal(job) == cp_routes.SIGNAL_ALIAS_MISMATCH
    transient = _job(_by_class("transient")[0], "cerberus-reviewer")
    assert cp_routes.review_failure_signal(transient) == "reviewers_unavailable"
    assert (
        cp_routes.review_failure_signal(
            _job([c for c in CHILDREN if not _failure(c) and c["status"] == "done"][0], "x")
        )
        == ""
    )


def test_a_served_name_with_dots_is_kept_whole_and_the_full_stop_is_not_part_of_it():
    child = {
        "error": "review incomplete: reviewer provenance mismatch: requested qwen2.5-coder, response model v1.0-coder."
    }
    assert review_verdict.alias_mismatch(child) == ("qwen2.5-coder", "v1.0-coder")


def test_a_code_only_review_blocked_is_the_blocked_class_not_permanent():
    failure = review_verdict.review_failure({"review_evidence": {"failure": "review_blocked", "ok_models": 0}})
    assert failure["class"] == "blocked" and failure["code"] == "review_blocked"
    assert review_verdict.review_failure({"review_evidence": {"failure": "diff_truncated"}})["class"] == "permanent"
    assert review_verdict.review_failure({"review_evidence": {"failure": "weird"}})["class"] == "transient"


def test_an_alias_outcome_older_than_the_evidence_window_never_reopens_the_route():
    """The one-hour window is written to the durable ledger on the tick that sees the outcome; later ticks read it
    back from there. The outcome itself stops counting after ``CIRCUIT_EVIDENCE_SEC`` (review 2026-11-15 asked)."""
    old = cp_routes.ReviewOutcome(
        "qwen38", NOW - cp_routes.CIRCUIT_EVIDENCE_SEC - 1, ok=False, open_sec=cp_routes.ALIAS_MISMATCH_OPEN_SEC
    )
    assert cp_routes.route_circuit([old], NOW) == {}
    fresh = cp_routes.ReviewOutcome(
        "qwen38", NOW - cp_routes.CIRCUIT_EVIDENCE_SEC + 1, ok=False, open_sec=cp_routes.ALIAS_MISMATCH_OPEN_SEC
    )
    assert cp_routes.route_circuit([fresh], NOW) == {"qwen38": NOW + cp_routes.ALIAS_MISMATCH_OPEN_SEC}
    # a successful outcome never carries a window
    assert cp_routes.route_circuit([cp_routes.ReviewOutcome("qwen38", NOW, ok=True, open_sec=3600.0)], NOW) == {}
