"""Verify jobs run on dedicated verify workers (operator 2026-11-11)."""

from unittest import mock

from hive.bus.domain import eligibility as el


def _agent(caps, host="hydra", kind="zeroclaw"):
    return {
        "urn": f"urn:agent:{kind}:{host}:1",
        "kind": kind,
        "host": host,
        "capabilities": caps,
        "status": "online",
        "eligible_aliases": sorted(el.agent_kind_aliases(kind, None)),
    }


def _job(kind):
    return {"id": "j", "kind": kind, "eligible_kinds": ["zeroclaw"], "required_capabilities": [], "max_cost_tier": "C"}


def test_a_verify_only_worker_takes_verify_jobs_only():
    agent = _agent(["verify-only", "llm-local", "linux-compile"])
    assert el.job_agent_eligible(_job("verify:build:zeroclaw"), agent)[0]
    ok, why = el.job_agent_eligible(_job("build:zeroclaw"), agent)
    assert not ok and "verify jobs only" in why


def test_ordinary_workers_keep_verify_until_dedicated_is_on():
    agent = _agent(["llm-local", "linux-compile"])
    with mock.patch.dict("os.environ", {el.VERIFY_DEDICATED_ENV: ""}):
        assert el.job_agent_eligible(_job("verify:build:zeroclaw"), agent)[0]
    with mock.patch.dict("os.environ", {el.VERIFY_DEDICATED_ENV: "1"}):
        ok, why = el.job_agent_eligible(_job("verify:build:zeroclaw"), agent)
        assert not ok and "verify-only" in why
        assert el.job_agent_eligible(_job("build:zeroclaw"), agent)[0]
