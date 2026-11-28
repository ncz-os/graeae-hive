"""Operator 2026-11-25: qwen3.8-max and qwen3.8-flash are left out of every ladder and review order.

The Alibaba Pro plan rungs are qwen4-max and glm-5.3 only; the manifest selector treats a
provider with concurrency_cap 0 as disabled, so no lane (authoring or review) is offered qwen3.8.
"""

import pathlib
import tomllib

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_qwen38_plan_providers_are_disabled():
    providers = tomllib.loads((ROOT / "hive/core/provider-manifest.toml").read_text())["provider"]
    for name in ("alibaba-plan-qwen3-8-flash", "alibaba-plan-qwen3-8-max"):
        assert providers[name]["concurrency_cap"] == 0, name


def test_qwen4_max_and_glm_stay_enabled():
    providers = tomllib.loads((ROOT / "hive/core/provider-manifest.toml").read_text())["provider"]
    for name in ("alibaba-plan-qwen4-max", "alibaba-plan-glm-5-3"):
        if name in providers:
            assert providers[name]["concurrency_cap"] > 0, name


def test_no_qwen38_plan_reviewer_route():
    import json

    routes = json.loads((ROOT / "hive/core/reviewer-roster.json").read_text())["routes"]
    assert not [r["id"] for r in routes if r.get("provider_id") == "alibaba-plan" and "3.8" in r.get("model_id", "")]
