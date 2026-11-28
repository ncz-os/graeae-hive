from dataclasses import replace

import pytest

from hive.cp import reviewer, routes


@pytest.mark.parametrize("message", ["HTTP 429 Too Many Requests", "review_prose_only"])
def test_failed_review_opens_route_and_picks_another_family(message):
    now = 1000.0
    job = {"kind": "review:build:zeroclaw", "status": "failed", "ended_at": now,
           "result": {"error": message}}
    outcome = routes.review_outcome("nvidia", job, now)
    opened = routes.route_circuit([outcome], now)
    assert opened["nvidia"] > now
    roster = [
        {"id": "nvidia", "model_id": "nvidia/nemotron-3-ultra-550b-a55b", "family": "nvidia", "concurrency": 1},
        {"id": "deepseek", "model_id": "deepseek-flash", "family": "deepseek", "concurrency": 1},
        {"id": "author", "model_id": "gemma4-31b", "family": "google", "concurrency": 1},
    ]
    candidates = routes.routes_from_roster(roster)
    candidates = [replace(r, saturated_until=opened.get(r.id)) for r in candidates]
    picked = reviewer.candidate_routes(candidates, authors=["gemma4-31b"], now=now, use_band_selector=False)
    assert [r.id for r in picked] == ["deepseek"]


def test_done_transient_failure_is_an_outcome():
    job = {"kind": "review:build", "status": "done", "result": {"review_verdict": "request_changes", "review_evidence": {"ok_models": 0, "failure": {"class": "transient", "code": "reviewers_unavailable"}}}}
    outcome = routes.review_outcome("nvidia", job, 1000)
    assert outcome is not None and not outcome.ok and outcome.signal == "reviewers_unavailable"


def test_verdict_text_and_identifiers_do_not_open_circuit():
    job = {"kind": "review:build", "status": "done", "result": {"review_verdict": "approve", "findings": ["HTTP 429 Too Many Requests"], "id": "abc429def"}}
    outcome = routes.review_outcome("nvidia", job, 1000)
    assert outcome.ok and not outcome.rate_limited
    assert not routes.route_circuit([outcome], 1000)


@pytest.mark.parametrize("error", ["429", "rate limit exceeded", "too many requests", "id-429-xyz"])
def test_unstructured_bare_mentions_do_not_rate_limit(error):
    outcome = routes.review_outcome("nvidia", {"kind": "review:build", "status": "failed", "result": {"error": error}}, 1000)
    assert not outcome.rate_limited


def test_structured_http_status_rate_limits():
    outcome = routes.review_outcome("nvidia", {"kind": "review:build", "status": "failed", "result": {"error": {"status_code": 429}}}, 1000)
    assert outcome.rate_limited


@pytest.mark.parametrize("error", [
    "HTTP Error 429: Too Many Requests",
    "Error code: 429 - provider throttled the request",
    "429 Too Many Requests",
    "(429 Too Many Requests)",
    "status_code: 429",
])
def test_common_provider_rate_limit_text_shapes_cool_route(error):
    outcome = routes.review_outcome(
        "nvidia", {"kind": "review:build", "status": "failed", "result": {"error": error}}, 1000
    )
    assert outcome.rate_limited
    assert routes.route_circuit([outcome], 1000)["nvidia"] > 1000


@pytest.mark.parametrize("error", ["abc429def", "sha-429-xyz", "2026-11-18T12:34:29Z", "14290"])
def test_rate_limit_text_requires_word_bounded_provider_shape(error):
    outcome = routes.review_outcome(
        "nvidia", {"kind": "review:build", "status": "failed", "result": {"error": error}}, 1000
    )
    assert not outcome.rate_limited


def test_rate_limit_text_in_verdict_or_findings_is_ignored():
    for field in ("review_verdict", "findings"):
        result = {field: "HTTP Error 429: Too Many Requests"}
        outcome = routes.review_outcome(
            "nvidia", {"kind": "review:build", "status": "failed", "result": result}, 1000
        )
        assert not outcome.rate_limited
