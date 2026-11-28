"""A Codex worker may claim only work that explicitly asks for Codex (2026-11-06).

Live incident: the Codex worker on CERBERUS
(``urn:agent:codex:cerberus:134e96be-...``) claimed ``review:build:zeroclaw``
jobs e6c2115f-f258 (preferred_models ['tydeus-reviewer']) and abb4ce2c-b58f
(preferred_models ['muse-spark-1.3']). Both had ``eligible_kinds`` unset, which
the kind gate reads as "any kind", so the Codex worker ran them with GPT-6 and
recorded 'blocked' verdicts with no named reviewer.

Operator policy: Codex runs only on explicit request, and never takes work
pinned to another model. The bus claim path enforces it, so no worker-side bug
can bypass it.
"""

from __future__ import annotations

import pytest

from hive.bus.domain.eligibility import agent_kind_aliases, job_agent_eligible

CODEX_CAPS = ["python", "git", "bash", "codex", "verified-git-delivery", "linux-compile"]
ZC_CAPS = ["python", "git", "bash", "zeroclaw", "verified-git-delivery", "linux-compile"]


def _agent(kind: str = "codex", *, runtime: str | None = None, caps=None, model="gpt-6-luna", **over) -> dict:
    runtime = runtime or kind
    agent = {
        "kind": kind,
        "runtime": runtime,
        "host": "cerberus",
        "model": model,
        "capabilities": list(CODEX_CAPS if caps is None else caps),
        "eligible_aliases": agent_kind_aliases(kind, runtime),
        "cost_tier": "C",
    }
    agent.update(over)
    return agent


def _zc_agent() -> dict:
    return _agent("zeroclaw", caps=ZC_CAPS, model="qwen38")


def _review(preferred_models=None, eligible_kinds=None, kind="review:build:zeroclaw") -> dict:
    return {
        "kind": kind,
        "eligible_kinds": eligible_kinds,
        "required_capabilities": None,
        "eligible_hosts": None,
        "max_cost_tier": "C",
        "preferred_models": preferred_models,
        "repo": "graeae-hive",
    }


@pytest.mark.parametrize("model", ["muse-spark-1.3", "tydeus-reviewer", "gpt-oss-20b"])
def test_codex_agent_refused_a_review_pinned_to_another_model(model):
    eligible, reason = job_agent_eligible(_review([model]), _agent())
    assert not eligible
    assert "codex" in reason.lower()


@pytest.mark.parametrize("eligible_kinds", [None, [], ["*"], ["zeroclaw"]])
def test_codex_agent_refused_when_nothing_asks_for_codex(eligible_kinds):
    eligible, reason = job_agent_eligible(_review(None, eligible_kinds), _agent())
    assert not eligible
    assert "codex" in reason.lower()


def test_codex_agent_refused_when_codex_model_is_only_a_fallback():
    eligible, _ = job_agent_eligible(_review(["muse-spark-1.3", "gpt-6-luna"]), _agent())
    assert not eligible


@pytest.mark.parametrize("eligible_kinds", [["codex"], ["codex-cli"], ["zeroclaw", "codex"]])
def test_codex_agent_allowed_when_eligible_kinds_names_codex(eligible_kinds):
    eligible, reason = job_agent_eligible(_review(["muse-spark-1.3"], eligible_kinds), _agent())
    assert eligible, reason


@pytest.mark.parametrize(
    "model",
    [
        "gpt-6-luna",
        "GPT-6-Luna",
        "openai/gpt-6-luna",
        "gpt-6.1-terra",
        "gpt-6.2-sol",
        "gpt-6.2-astra",
        "gpt-6-sol",
        "gpt-6-astra",
    ],
)
def test_codex_agent_allowed_when_first_preferred_model_is_codex(model):
    eligible, reason = job_agent_eligible(_review([model, "muse-spark-1.3"]), _agent())
    assert eligible, reason


def test_codex_agent_allowed_for_its_own_registered_model():
    agent = _agent(model="gpt-7-nova")
    eligible, reason = job_agent_eligible(_review(["gpt-7-nova"]), agent)
    assert eligible, reason


def test_runtime_codex_or_capability_codex_is_gated_too():
    by_runtime = _agent("zeroclaw", runtime="codex-cli", caps=ZC_CAPS)
    assert not job_agent_eligible(_review(["muse-spark-1.3"]), by_runtime)[0]
    by_cap = _agent("zeroclaw", caps=ZC_CAPS + ["codex"], model="qwen38")
    assert not job_agent_eligible(_review(["muse-spark-1.3"]), by_cap)[0]


@pytest.mark.parametrize("model", ["muse-spark-1.3", "tydeus-reviewer", "gpt-oss-20b"])
def test_ordinary_zeroclaw_agent_still_eligible_for_the_pinned_review(model):
    eligible, reason = job_agent_eligible(_review([model]), _zc_agent())
    assert eligible, reason
    eligible, reason = job_agent_eligible(_review([model], ["zeroclaw"]), _zc_agent())
    assert eligible, reason


def test_doctor_dispatch_codex_capability_is_not_a_codex_worker():
    doctor = _agent("doctor", caps=["dispatch-codex"], model="gemma4-31b")
    eligible, reason = job_agent_eligible(_review(None, None, kind="triage:fix:x"), doctor)
    assert eligible, reason
