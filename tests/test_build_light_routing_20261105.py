"""A light build is not a compile-host job (2026-11-05).

The operator's decision (INBOX 2026-11-05T03:10Z, path B): the ncz pool hosts
run the fleet worker with LAN-only routes and a LIGHT capability set, and get a
new ``build:light`` kind that is **not** gated by ``hard:linux-compile`` --
they have no build harness (``zc_oneshot.py`` / ``ZC_BUILD_ONESHOT_PATH``), so
every ``build:*`` job they claimed died before the author ran.

``build:light`` routes to ``pool:light``, the capability the pool onboarding
makes the worker advertise (``HIVE_WORKER_CAPS=pool:light,ncz-test``). Every
other ``build:*`` kind keeps its ``hard:linux-compile`` gate.
"""

from __future__ import annotations

from hive.bus.domain.eligibility import (
    heavy_repo_required_for_kind,
    job_agent_eligible,
    workspace_capability_for_kind,
)


def _agent(caps: list[str], *, host: str = "chimera", tier: str = "B") -> dict:
    return {
        "kind": "zeroclaw",
        "runtime": "zeroclaw",
        "host": host,
        "capabilities": caps,
        "eligible_aliases": ["zeroclaw"],
        "cost_tier": tier,
    }


def _job(kind: str, *, tier: str = "C") -> dict:
    return {
        "kind": kind,
        "eligible_kinds": ["zeroclaw"],
        "required_capabilities": [],
        "eligible_hosts": [],
        "max_cost_tier": tier,
        "repo": "ncz-os",
    }


POOL_CAPS = ["python", "git", "bash", "zeroclaw", "verified-git-delivery", "pool:light", "ncz-test"]
COMPILE_CAPS = ["python", "git", "bash", "zeroclaw", "verified-git-delivery", "linux-compile"]


def test_a_light_build_routes_to_the_pool_capability():
    # HARD, like hard:linux-compile: a bare label is only soft affinity in
    # queue_logic.match and would leave every compile host eligible.
    assert workspace_capability_for_kind("build:light") == "hard:pool:light"


def test_a_light_build_is_not_gated_by_linux_compile():
    """The regression: build:light must not require a compile host."""
    assert workspace_capability_for_kind("build:light") != "hard:linux-compile"


def test_every_other_build_kind_keeps_its_compile_gate():
    for kind in ("build:zeroclaw", "build:mnemos-rust", "compile:mnemos", "zoder:thing", "compile:thing"):
        assert workspace_capability_for_kind(kind) == "hard:linux-compile", kind


def test_a_light_build_is_not_a_heavy_repo_kind():
    assert heavy_repo_required_for_kind("build:light") is False


def test_a_pool_worker_can_claim_a_light_build():
    eligible, reason = job_agent_eligible(_job("build:light"), _agent(POOL_CAPS))
    assert eligible, reason


def test_a_compile_only_worker_does_not_claim_a_light_build():
    """Light work is the pool's: a heavy host has no ``pool:light``."""
    eligible, reason = job_agent_eligible(_job("build:light"), _agent(COMPILE_CAPS))
    assert not eligible
    assert "pool:light" in reason


def test_a_pool_worker_does_not_claim_a_gated_build():
    """The other half: withholding linux-compile keeps gated builds away."""
    eligible, reason = job_agent_eligible(_job("build:zeroclaw"), _agent(POOL_CAPS))
    assert not eligible
    assert "linux-compile" in reason


def test_the_compile_worker_still_claims_a_gated_build():
    eligible, reason = job_agent_eligible(_job("build:zeroclaw"), _agent(COMPILE_CAPS))
    assert eligible, reason
