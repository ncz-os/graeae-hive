from dataclasses import replace
from types import SimpleNamespace

import pytest

from hive import review_policy, review_queue, review_verdict
from hive.core import paid_review, provider_manifest
from hive.cp import reviewer, routes, runner


def credits():
    return routes.gate_seat_routes(
        [
            routes.route_from_roster(r, price_for=lambda _: None)
            for r in review_queue.load_roster()
            if r.get("flags", {}).get("bounded_credit")
        ],
        paid_review.CAPABILITIES,
    )


def parent():
    return {
        "id": "p",
        "kind": "build:zeroclaw",
        "repo": "fixture",
        "claimed_model": "qwen38",
        "result": {"complexity": "heavy", "files_changed": ["hive/bus/budget.py"]},
    }


@pytest.mark.parametrize("manifest_on", [False, True])
def test_only_an_independent_qualified_credit_worker_can_be_picked(monkeypatch, manifest_on):
    from pathlib import Path

    p = parent()
    monkeypatch.setenv("HIVE_PAID_REVIEW_ADMISSION", "1")
    monkeypatch.setenv("HIVE_CP_REVIEW_POLICY", "off")
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on" if manifest_on else "off")
    monkeypatch.setenv(
        "HIVE_PROVIDER_MANIFEST", str(Path(provider_manifest.__file__).with_name("provider-manifest.toml"))
    )
    for r in credits():
        kwargs = dict(authors=["qwen38"], now=1_795_822_000, job_id="p", jobs=[p], tier="heavy", automatic=True)
        if r.family == "anthropic":
            kwargs["tier"] = "standard"
        assert reviewer.pick_route([r], **kwargs) == r
        assert not reviewer.pick_route([replace(r, bounded_worker=False)], **kwargs)
        assert not reviewer.pick_route([replace(r, base_url="https://fixture.invalid/")], **kwargs)
        assert not reviewer.pick_route([r], **{**kwargs, "automatic": False})
        assert not reviewer.pick_route([r], exclude_families=iter([r.family]), **kwargs)
        assert not reviewer.pick_route([r], **{**kwargs, "jobs": [{**p, "result": {"models": {"authors": [r.model]}}}]})
        if r.family == "openai":
            assert not reviewer.pick_route([r], **{**kwargs, "jobs": [{**p, "kind": "verify:build:zeroclaw"}]})
            tests_only = {**p, "result": {"complexity": "heavy", "files_changed": ["tests/test_budget.py"]}}
            assert not reviewer.pick_route([r], **{**kwargs, "jobs": [tests_only]})
    ordinary = provider_manifest.manifest_selector(
        provider_manifest.load_manifest(),
        lane="review",
        now=100,
        routes=None,
        jobs=[],
        host="studio",
        state={},
        ledger=[],
    )
    assert all(r.unavailable_reason for r in ordinary.routes if r.provider in paid_review.CREDIT_PROVIDERS)


def test_parked_credit_moves_using_the_actual_parent_and_skips_recently_unfunded_routes(monkeypatch):
    monkeypatch.setenv("HIVE_PAID_REVIEW_ADMISSION", "1")
    now = 1_800_000_000.0
    ms = f"{int(now * 1000):012x}"
    p = parent()
    child = {
        "id": f"{ms[:8]}-{ms[8:]}-7000-8000-000000000001",
        "kind": "review:build:zeroclaw",
        "repo": "fixture",
        "status": "queued",
        "parent_job_id": "p",
        "last_update_at": now,
        "preferred_models": ["deepseek-flash"],
        "description": review_policy.AUTO_REVIEW_BRIEF,
        "result": {
            "worker_error": "infra_release:awaiting budget reservation",
            "parked_review_route": "deepseek-flash",
            "budget_review_parks": {"deepseek-flash": now, "claude-sonnet-5-5": now},
        },
    }
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "off")
    monkeypatch.setenv("HIVE_CP_REVIEW_POLICY", "off")

    def pick():
        return runner.reroute_stuck_reviews(
            SimpleNamespace(jobs_ok=True, rows=[p, child]), [{"job_id": "p"}], credits(), now=now, automatic=True
        )

    assert [d["inputs"]["route"] for d in pick()] == ["openai-credit-o3"]
    child["result"]["budget_review_parks"]["o3"] = now
    assert not pick()
    child["result"]["budget_review_parks"]["o3"] = now - paid_review.BUDGET_RECHECK_SECONDS
    assert len(pick()) == 1


@pytest.mark.parametrize("r", paid_review.ROUTES[1:])
def test_credit_quorum_uses_verified_head_and_model_even_with_general_gate_off(r, monkeypatch):
    monkeypatch.setenv("HIVE_ENGINE_GATE", "off")
    head = "a" * 40
    p = {**parent(), "result": {"head_sha": head}}
    check = {
        "signed": True,
        "valid": True,
        "enforced": True,
        "mode": "enforce",
        "class": "ok",
        "expected_head": head,
        "envelope_head": head,
        "model": r.model,
    }
    child = {
        "status": "done",
        "kind": "review:fixture",
        "claimed_model": r.model,
        "claimed_provider": r.provider,
        "required_capabilities": ["hard:" + r.capability],
        "result": {
            "review_envelope_check": check,
            "verdict": {"verdict": "approve", "model": "bogus", "head": "b" * 40},
        },
    }
    assert review_verdict.gate_drops_child(child)
    assert review_verdict.gate_drops_child(child, parent="unavailable")
    assert not review_verdict.gate_drops_child(child, parent=p)
    assert runner.approve_models_at_head(p, [child], head=head) == [r.model]
    assert runner.child_review_marker(p, child, delivered=head) == "approved_mergeable"
    assert runner.child_review_marker(p, child, delivered="b" * 40) is None
    assert runner.child_review_marker(p, child, delivered=head[:12]) is None
    assert not runner.approve_models_at_head(p, [child], head=head[:12])
    coauthored = {**p, "result": {"head_sha": head, "models": {"authors": [r.model]}}}
    assert not runner.approve_models_at_head(coauthored, [child], head=head)
    child["result"]["verdict"]["verdict"] = "request_changes"
    assert runner.reject_models_at_head(p, [child], head=head) == [r.model]
    assert runner.child_review_marker(p, child, delivered=head) == "changes_requested"
    assert runner.child_review_marker(p, child, delivered="b" * 40) is None
    assert not runner.reject_models_at_head(p, [child], head=head[:12])
    for key, value in (("valid", False), ("signed", False), ("model", "bogus"), ("expected_head", "b" * 40)):
        altered = {**child, "result": {**child["result"], "review_envelope_check": {**check, key: value}}}
        assert review_verdict.gate_drops_child(altered, parent=p)
        assert not runner.reject_models_at_head(p, [altered], head=head)
    for malformed in (head[:12], "z" * 40, None):
        altered = {**check, "expected_head": malformed, "envelope_head": malformed}
        assert not paid_review.verified_credit({**child, "result": {"review_envelope_check": altered}})
    assert review_verdict.gate_drops_child({**child, "claimed_provider": None}, parent=p)
