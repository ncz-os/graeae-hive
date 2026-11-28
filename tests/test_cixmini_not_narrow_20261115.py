"""cixmini is a full worker host: a zeroclaw worker there is eligible for ordinary authoring jobs.

2026-11-15: ``NARROW_HOSTS`` still listed cixmini, so ``job_agent_eligible`` refused every ``build:zeroclaw`` claim
("narrow host cixmini not allowed for kind ...") and the host (12 cores, 62 GB) took no work.
"""

import pytest

from hive.bus.domain import eligibility
from hive.bus.domain.eligibility import NARROW_ALLOWLIST, NARROW_HOSTS, agent_kind_aliases, job_agent_eligible


def _agent(host):
    return {
        "urn": f"urn:agent:zeroclaw:{host}:x",
        "kind": "zeroclaw",
        "host": host,
        "runtime": "zeroclaw",
        "capabilities": ["python", "git", "bash", "zeroclaw", "verified-git-delivery", "linux-compile"],
        "cost_tier": "A",
        "eligible_aliases": sorted(agent_kind_aliases("zeroclaw", "zeroclaw")),
    }


def _job(kind="build:zeroclaw"):
    return {"kind": kind, "eligible_kinds": ["zeroclaw"], "required_capabilities": [], "max_cost_tier": "B"}


def test_cixmini_is_not_a_narrow_host():
    assert "cixmini" not in NARROW_HOSTS


@pytest.mark.parametrize("kind", ["build:zeroclaw", "review:build:zeroclaw", "verify:build:zeroclaw"])
def test_cixmini_zeroclaw_worker_is_eligible_for_ordinary_jobs(kind):
    ok, why = job_agent_eligible(_job(kind), _agent("cixmini"))
    assert ok, why


@pytest.mark.parametrize("host", sorted(NARROW_HOSTS))
def test_the_remaining_narrow_hosts_still_refuse_ordinary_jobs(host):
    ok, why = job_agent_eligible(_job(), _agent(host))
    assert not ok and "narrow host" in why


def test_the_narrow_allowlist_is_unchanged():
    assert NARROW_ALLOWLIST == ("cixmini-os:", "ncz-os-", "fleet-infra:")
    assert {"bigpi", "clawpi", "zeropi"} == eligibility.NARROW_HOSTS
