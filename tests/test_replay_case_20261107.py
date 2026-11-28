"""Characterisation: `hive.cp.replay.replay_case` (FB931)."""

from __future__ import annotations

import copy
import json
from types import SimpleNamespace

import pytest

from hive.cp import replay

KEYS = {
    "id",
    "logjam",
    "state",
    "triage_class",
    "age_min",
    "owner",
    "action",
    "tier",
    "waiting_for",
    "escalate_at_min",
    "reason",
    "question",
    "human",
    "evidence",
    "expected",
    "matches",
}


@pytest.fixture(scope="module")
def engine():
    return replay.load_engine()


def case(**overrides):
    base = {"id": "job-1", "status": "queued", "review_state": None}
    base.update(overrides)
    return base


def test_the_result_carries_the_documented_keys():
    assert set(replay.replay_case(case())) == KEYS


def test_a_minimal_case_replays_to_the_queued_state():
    out = replay.replay_case(case())
    assert out["id"] == "job-1"
    assert out["state"] == "queued"
    assert out["triage_class"] == "unknown"
    assert out["age_min"] == 0.0
    assert out["logjam"] is None
    assert out["expected"] is None
    assert out["matches"] is None
    assert isinstance(out["owner"], str)
    assert isinstance(out["action"], str)
    assert isinstance(out["tier"], str)
    assert isinstance(out["evidence"], dict)


def test_the_logjam_is_copied_from_the_case():
    assert replay.replay_case(case(logjam="logjam-10"))["logjam"] == "logjam-10"


def test_the_age_comes_from_the_case():
    assert replay.replay_case(case(age_min=42))["age_min"] == 42.0


def test_a_matching_expectation_is_true():
    first = replay.replay_case(case())
    expected = {"owner": first["owner"], "action": first["action"], "tier": first["tier"]}
    out = replay.replay_case(case(expected=expected))
    assert out["matches"] is True
    assert out["expected"] == expected


def test_a_partial_expectation_is_a_subset_check():
    first = replay.replay_case(case())
    assert replay.replay_case(case(expected={"action": first["action"]}))["matches"] is True


def test_a_divergence_is_false_and_echoes_the_expectation():
    expected = {"action": "definitely-not-an-action"}
    out = replay.replay_case(case(expected=expected))
    assert out["matches"] is False
    assert out["expected"] == expected


def test_the_result_reports_no_differing_field():
    out = replay.replay_case(case(expected={"action": "definitely-not-an-action"}))
    assert not [key for key in out if "diff" in key or "field" in key or "mismatch" in key]


def test_an_empty_expectation_means_none():
    assert replay.replay_case(case(expected={}))["matches"] is None
    assert replay.replay_case(case(expected=None))["matches"] is None


def test_an_expectation_on_a_missing_key_passes_when_null():
    assert replay.replay_case(case(expected={"nonexistent": None}))["matches"] is True


def test_a_non_mapping_expectation_fails_late():
    with pytest.raises(AttributeError):
        replay.replay_case(case(expected=[["a", "b"]]))


def test_two_runs_agree():
    assert replay.replay_case(case()) == replay.replay_case(case())


def test_the_case_is_not_mutated():
    value = case(expected={"owner": "worker"}, age_min=5)
    before = copy.deepcopy(value)
    replay.replay_case(value)
    assert value == before


def test_the_result_is_json_serialisable():
    assert json.loads(json.dumps(replay.replay_case(case())))["state"] == "queued"


def test_the_disposition_is_flattened_to_its_values(monkeypatch):
    disposition = SimpleNamespace(
        owner=SimpleNamespace(value="worker"),
        action=SimpleNamespace(value="rerun"),
        tier=SimpleNamespace(value="auto"),
        waiting_for="run",
        escalate_at_min=30.0,
        reason="stale",
        question=None,
        human=None,
        evidence={"k": "v"},
    )
    facts = SimpleNamespace(
        job_id="job-1",
        state=SimpleNamespace(value="queued"),
        triage=SimpleNamespace(value="stale"),
        age_min=7.0,
    )

    class FakeEngine:
        decide = staticmethod(lambda value: disposition)

    monkeypatch.setattr(replay, "load_engine", lambda: FakeEngine)
    monkeypatch.setattr(replay, "facts_from_case", lambda value: facts)
    out = replay.replay_case(case(id="other", expected={"owner": "worker", "tier": "auto"}))
    assert out["id"] == "job-1"
    assert out["state"] == "queued"
    assert out["triage_class"] == "stale"
    assert out["age_min"] == 7.0
    assert out["owner"] == "worker"
    assert out["action"] == "rerun"
    assert out["tier"] == "auto"
    assert out["waiting_for"] == "run"
    assert out["escalate_at_min"] == 30.0
    assert out["reason"] == "stale"
    assert out["question"] is None
    assert out["human"] is None
    assert out["evidence"] == {"k": "v"}
    assert out["matches"] is True


def test_an_engine_error_is_surfaced(monkeypatch):
    class Boom(Exception):
        pass

    class FakeEngine:
        @staticmethod
        def decide(value):
            raise Boom("engine failed")

    monkeypatch.setattr(replay, "load_engine", lambda: FakeEngine)
    monkeypatch.setattr(replay, "facts_from_case", lambda value: object())
    with pytest.raises(Boom):
        replay.replay_case(case())
