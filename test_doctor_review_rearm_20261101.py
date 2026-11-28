"""Review grind: strong reviewers first, exhausted rows re-armed (operator 2026-11-01).

Live: 10-12 rows sat 'attempts_exhausted_owner_wait' after three weak-reviewer
attempts while strong families (Muse, DeepSeek, Codex) were available and
untried. The policy is grind until green, so an exhausted row is re-armed a
bounded number of times and the picker prefers strong families.
"""

from __future__ import annotations

import time

from hive import review_queue
from hive.workers import doctor


def _job() -> dict:
    return {"id": "01a198b2-54f2-7387-9908-5878958ca9a3", "kind": "build:zeroclaw", "status": "needs-review"}


def _state(**kw) -> dict:
    state = {
        "attempt": 3,
        "max_attempts": 3,
        "author": "deepseek-flash",
        "author_family": "deepseek",
        "last_failure": "review_prose_only",
        "tried": [{"model_id": "gemma4-31b", "failure": "review_failed"}],
        "parked_reason": None,
        "review_job_id": None,
    }
    state.update(kw)
    return state


def _capture(monkeypatch):
    seen = []
    monkeypatch.setattr(doctor, "_patch_review_state", lambda job, state: seen.append(state) or True)
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **k: None)
    return seen


def test_an_exhausted_row_is_rearmed_once_with_a_fresh_attempt_budget(monkeypatch):
    seen = _capture(monkeypatch)
    now = time.time()
    outcome, state, _ = doctor._park_exhausted(_job(), _state(), now)
    assert outcome == "rearmed"
    assert state["attempt"] == 0 and state["rearm_count"] == 1
    assert state.get("parked_reason") is None
    assert state["next_attempt_at"] <= now + 1
    assert review_queue.attempts_remain(state)
    assert seen and seen[0]["rearm_count"] == 1
    # the history of what was tried is kept (the audit trail), never wiped
    assert state["tried"] == _state()["tried"]


def test_the_rearm_budget_is_bounded_then_the_row_parks_for_its_owner(monkeypatch):
    _capture(monkeypatch)
    monkeypatch.setattr(doctor, "REVIEW_REARM_MAX", 2)
    now = time.time()
    outcome, state, _ = doctor._park_exhausted(_job(), _state(rearm_count=2), now)
    assert outcome == "exhausted"
    assert state["parked_reason"] == "attempts_exhausted_owner_wait"


def test_rearming_can_be_switched_off(monkeypatch):
    _capture(monkeypatch)
    monkeypatch.setattr(doctor, "REVIEW_REARM_MAX", 0)
    outcome, state, _ = doctor._park_exhausted(_job(), _state(), time.time())
    assert outcome == "exhausted" and state["parked_reason"] == "attempts_exhausted_owner_wait"


def test_a_row_parked_by_the_older_code_is_rearmed_but_a_spent_budget_stays_parked(monkeypatch):
    seen = _capture(monkeypatch)
    monkeypatch.setattr(doctor, "REVIEW_REARM_MAX", 2)
    # parked before this policy existed: no rearm_count -> it gets the grind
    old = _state(parked_reason="attempts_exhausted_owner_wait")
    outcome, state, _ = doctor._park_exhausted(_job(), old, time.time())
    assert outcome == "rearmed" and state["rearm_count"] == 1 and state.get("parked_reason") is None
    # budget spent AND already parked: left exactly as is (no PATCH per sweep)
    seen.clear()
    spent = _state(parked_reason="attempts_exhausted_owner_wait", rearm_count=2)
    outcome, same, _ = doctor._park_exhausted(_job(), spent, time.time())
    assert outcome == "exhausted" and same is spent and seen == []


def test_a_row_with_a_review_in_flight_is_never_rearmed(monkeypatch):
    seen = _capture(monkeypatch)
    outcome, same, _ = doctor._park_exhausted(_job(), _state(review_job_id="01a1b000-1111"), time.time())
    assert outcome != "rearmed" and seen[0].get("rearm_count") in (None, 0)


def test_strong_reviewer_routes_sort_before_local_ones():
    routes = [
        {"id": "cerberus-reviewer", "model_id": "gpt-oss-20b", "family": "openai-local"},
        {"id": "gemma", "model_id": "gemma4-31b", "family": "google"},
        {"id": "muse", "model_id": "muse-spark-1.3", "family": "meta"},
        {"id": "deepseek", "model_id": "deepseek-flash", "family": "deepseek"},
    ]
    ordered = doctor._strong_first(routes)
    assert [r["id"] for r in ordered[:2]] == ["muse", "deepseek"]
    assert {r["id"] for r in ordered[2:]} == {"cerberus-reviewer", "gemma"}
    # stable: relative order inside each group is preserved
    assert [r["id"] for r in ordered[2:]] == ["cerberus-reviewer", "gemma"]
