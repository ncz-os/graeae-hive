"""The ladder skips an unavailable first rung and falls through to the next one.

A host with no Alibaba plan provider configured (no plan key) cannot serve the
plan rungs, and a host with no Muse provider entry cannot serve the Muse
contributor rung. Jobs that prefer (or are pinned to) such a rung must resolve
to the NEXT ladder rung instead of failing, idling, or being left unpinned.
"""

import tomllib

import pytest

from test_worker_claim_loop_20261029 import hive_worker as worker


@pytest.mark.parametrize("job, released", [
    ({"claimed_resources": {"provider": "alibaba-plan"}}, False),
    ({"id": "job", "claimed_resources": "unknown"}, False),
    ({"id": "job", "claimed_resources": {"provider": "alibaba-plan"}}, True),
    ({"id": "job", "claimed_resources": ["unknown"], "claimed_model": "alibaba-plan/qwen4-max"}, True),
    ({"id": "job", "preferred_models": ["alibaba-plan/qwen4-max"]}, True),
])
def test_drop_alibaba_reservation_from_claim_payload(monkeypatch, job, released):
    calls = []
    monkeypatch.setattr(worker.alibaba_plan, "post", lambda path, **kwargs: calls.append(path))
    worker._drop_alibaba_reservation(job)
    assert calls == (["/jobs/job/drop-alibaba-reservation"] if released else [])


@pytest.mark.parametrize("route, expected", [
    ("local, ROUTE:ALIBABA_MAX", True),
    ("local, ROUTE:PLAN_FALLBACK=override", True),
    ("local, ROUTE:OTHER", False),
])
def test_worker_and_standalone_normalize_fallback_routes(monkeypatch, tmp_path, route, expected):
    config = '[agents.plan_fallback]\nmodel_provider = "custom.alibaba_plan_max"\n'
    path = tmp_path / "config.toml"
    path.write_text(config)
    monkeypatch.setattr(worker, "_live_zoder_config", lambda: tomllib.loads(config))
    assert worker._is_alibaba_plan_route(route) is expected
    assert worker.alibaba_plan.configured_plan_route(route, {"HIVE_ZODER_CONFIG": str(path)}) is expected


def _base(monkeypatch, ladder):
    monkeypatch.setattr(worker, "ZODER_LADDER", ladder)
    monkeypatch.setattr(worker, "_band_route_agent", lambda *args: "")
    monkeypatch.setattr(worker, "cooldown_active", lambda *args: None)
    monkeypatch.setattr(worker, "muse_cooldown_active", lambda *args: None)


def test_plan_preferred_with_no_plan_key_falls_through_to_next_rung(monkeypatch):
    """A plan rung the host cannot serve resolves to the next ladder rung (deepseek), never the dead rung or "".

    The host has no live config at all -- no agent entry and no provider entry
    -- so every plan rung is unavailable."""
    _base(monkeypatch, ["coder", "alibaba_max", "deepseek"])
    monkeypatch.setattr(worker, "_live_zoder_config", lambda: None)
    job = {"preferred_models": ["alibaba-plan/qwen4-max"]}
    agent = worker._escalation_agent(job)
    assert agent == "deepseek"
    assert agent not in {"alibaba_flash", "alibaba_max", "alibaba_max_preview"}
    assert agent != ""


def test_plan_pinned_without_provider_entry_falls_through_to_next_rung(monkeypatch):
    """An explicit `route:` pin to an unavailable plan rung is not launched either."""
    _base(monkeypatch, ["coder", "alibaba_max", "deepseek"])
    monkeypatch.setattr(worker, "_live_zoder_config", lambda: {"agents": {}, "providers": {"models": {}}})
    job = {"required_capabilities": ["route:alibaba_max"]}
    assert worker._escalation_agent(job) == "deepseek"


def test_muse_pinned_without_provider_entry_falls_through_to_next_rung(monkeypatch):
    """A Muse contributor rung with no provider entry resolves to the next rung."""
    _base(monkeypatch, ["coder", "muse_contrib", "deepseek"])
    monkeypatch.setattr(worker, "_live_zoder_config", lambda: {"agents": {}, "providers": {"models": {}}})
    job = {"required_capabilities": ["route:muse_contrib"]}
    assert worker._escalation_agent(job) == "deepseek"


def test_muse_preferred_resolves_to_next_rung_when_provider_missing(monkeypatch):
    _base(monkeypatch, ["coder", "muse_contrib", "deepseek"])
    monkeypatch.setattr(worker, "_live_zoder_config", lambda: {"agents": {}, "providers": {"models": {}}})
    # Retry climbs past the local coder to the Muse rung; with no provider entry
    # it falls through instead of idling or failing.
    job = {"retry_count": 1}
    assert worker._escalation_agent(job) == "deepseek"


def test_configured_plan_rung_is_not_skipped(monkeypatch):
    """When the plan key is present the rung is served, not skipped."""
    _base(monkeypatch, ["coder", "alibaba_max", "deepseek"])
    config = {"agents": {"alibaba_max": {"model_provider": "custom.alibaba_plan_qwen4_max"}},
              "providers": {"models": {"custom": {"alibaba_plan_qwen4_max": {
                  "model": "qwen4-max", "api_key": "secret"}}}}}
    monkeypatch.setattr(worker, "_live_zoder_config", lambda: config)
    monkeypatch.setattr(
        worker, "_provider_table",
        lambda cfg, ref: cfg["providers"]["models"]["custom"].get(ref.split(".", 1)[1]),
    )
    job = {"preferred_models": ["alibaba-plan/qwen4-max"]}
    assert worker._escalation_agent(job) == "alibaba_max"


def test_configured_muse_rung_is_not_skipped(monkeypatch):
    """When the Muse provider entry exists the rung is served, not skipped.

    The availability check reads the provider table straight from the parsed
    config -- it must not reach through the module-level ``_provider_table``
    wrapper, because a missing provider entry there is "unavailable rung",
    never an exception that fails the job."""
    _base(monkeypatch, ["coder", "muse_contrib", "deepseek"])
    config = {"agents": {"muse_contrib": {"model_provider": "custom.muse_contrib"}},
              "providers": {"models": {"custom": {"muse_contrib": {
                  "model": "muse-spark-1.3-contributor", "api_key": "secret"}}}}}
    monkeypatch.setattr(worker, "_live_zoder_config", lambda: config)
    assert worker._muse_rung_available("muse_contrib")
    job = {"retry_count": 1}
    assert worker._escalation_agent(job) == "muse_contrib"


def test_other_rungs_are_never_skipped_by_provider_availability(monkeypatch):
    """coder/flash/minimax/deepseek do not depend on these provider entries."""
    _base(monkeypatch, ["coder", "flash", "minimax"])
    monkeypatch.setattr(worker, "_live_zoder_config", lambda: None)
    assert worker._rung_available("coder")
    assert worker._rung_available("flash")
    assert worker._rung_available("minimax")
    assert worker._rung_available("deepseek")


def test_plan_admission_failure_skips_all_plan_rungs_and_reviewer(monkeypatch):
    _base(monkeypatch, ["coder", "alibaba_max_preview", "alibaba_max", "alibaba_flash", "deepseek"])
    monkeypatch.setattr(worker, "_live_zoder_config", lambda: None)
    monkeypatch.setattr(worker, "_skip_dead_route", lambda route, job: route)
    monkeypatch.setattr(worker, "ZODER_REVIEWER_ALT", "qwen38")
    calls = []

    def unavailable(**kwargs):
        calls.append(kwargs)
        return None

    monkeypatch.setattr(worker.alibaba_plan.Lease, "acquire", unavailable)
    job = {"id": "test", "retry_count": 1}
    assert worker._alibaba_launch_routes(job, job, "alibaba_max_preview", "alibaba_max") == (
        "deepseek", "qwen38", None,
    )
    assert len(calls) == 1


def test_plan_provider_error_requires_a_diagnostic():
    assert worker._alibaba_quota_response('{"iterations":[{"author_error":"HTTP 429"}]}')
    assert not worker._alibaba_quota_response('{"description":"test HTTP 429 and quota exceeded"}')
    assert not worker._alibaba_quota_response("the prompt mentions Alibaba and HTTP 429")


def test_lost_plan_heartbeat_stops_worker_process(monkeypatch):
    from types import SimpleNamespace

    monkeypatch.setattr(worker, "_running", True)
    child = object()
    stopped = []
    monkeypatch.setattr(worker, "_stop_job_process", stopped.append)
    lease = SimpleNamespace(renew_if_due=lambda: False)
    with pytest.raises(worker.PlanLeaseLost):
        worker._communicate_job(child, timeout=5, plan_lease=lease)
    assert stopped == [child]
