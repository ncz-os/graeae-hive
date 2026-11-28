"""Pool hosts accept every job once they run the ordinary worker (operator 2026-11-06).

The pool-* name used to mean "old driver worker, light work only". The converted worker
advertises ``pool:full``; such a host (and any host not named pool-*) follows the ordinary rules.
"""

from __future__ import annotations

from hive.bus.domain.eligibility import job_agent_eligible, pool_light_only

OLD_CAPS = ["python", "git", "bash", "zeroclaw", "pool:light", "ncz-test"]
NEW_CAPS = [*OLD_CAPS, "pool:full"]


def _agent(host="pool-pegasus", caps=None):
    return {
        "kind": "zeroclaw",
        "runtime": "zeroclaw",
        "host": host,
        "capabilities": list(OLD_CAPS if caps is None else caps),
        "eligible_aliases": ["zeroclaw"],
        "cost_tier": "C",
    }


def _job(kind="build:zeroclaw", caps=None):
    return {
        "kind": kind,
        "eligible_kinds": ["zeroclaw"],
        "required_capabilities": list(caps or []),
        "eligible_hosts": [],
        "max_cost_tier": "C",
        "repo": "graeae-hive",
    }


def test_old_driver_pool_host_stays_light_only():
    ok, why = job_agent_eligible(_job("review:build:zeroclaw"), _agent())
    assert not ok
    assert "pool host" in why


def test_pool_full_host_takes_a_review_job():
    ok, why = job_agent_eligible(_job("review:build:zeroclaw"), _agent(caps=NEW_CAPS))
    assert ok, why


def test_pool_full_host_takes_a_verify_job():
    ok, why = job_agent_eligible(_job("verify:build:zeroclaw"), _agent(caps=NEW_CAPS))
    assert ok, why


def test_pool_full_host_still_honours_hard_capabilities():
    ok, _why = job_agent_eligible(_job(caps=["hard:gpu"]), _agent(caps=NEW_CAPS))
    assert not ok


def test_light_job_still_goes_to_an_old_pool_host():
    ok, why = job_agent_eligible(_job("build:light"), _agent())
    assert ok, why


def test_plain_named_host_is_unchanged():
    ok, why = job_agent_eligible(_job("review:build:zeroclaw"), _agent(host="chimera", caps=OLD_CAPS))
    assert ok, why


def test_predicate():
    assert pool_light_only("pool-dell", OLD_CAPS)
    assert not pool_light_only("pool-dell", NEW_CAPS)
    assert not pool_light_only("hydra", OLD_CAPS)
    assert pool_light_only("pool-dell", None)  # no caps at all: still light-only
