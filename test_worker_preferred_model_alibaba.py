"""Alibaba plan preferences select an installed plan agent and report its provenance."""
import pytest

from test_worker_claim_loop_20261029 import hive_worker as worker


@pytest.mark.parametrize("name,rung", [
    ("qwen3.8-flash", "alibaba_flash"),
    ("qwen3.8-max", "alibaba_max"),
    ("qwen4-max", "alibaba_max"),
    ("qwen4-max-preview", "alibaba_max_preview"),
])
def test_plan_model_names(name, rung):
    assert worker.preferred_model_rung({"preferred_models": ["alibaba-plan/" + name]}) == rung


@pytest.mark.parametrize("provider,model,rung", [
    ("custom.alibaba_plan_qwen3_8_flash", "qwen3.8-flash", "alibaba_flash"),
    ("custom.alibaba_plan_qwen3_8_max", "qwen3.8-max", "alibaba_max"),
    ("custom.alibaba_plan_qwen4_max", "qwen4-max", "alibaba_max"),
    ("custom.alibaba_plan_qwen4_max_preview", "qwen4-max-preview", "alibaba_max_preview"),
])
def test_plan_provider_names(provider, model, rung):
    assert worker.preferred_model_rung({"preferred_models": [provider + "/" + model]}) == rung
    assert worker.preferred_model_rung({"preferred_models": [provider + "/minimax"]}) == ""


def test_plan_ladder_availability_and_provenance(monkeypatch):
    config = {"agents": {"alibaba_max": {"model_provider": "custom.alibaba_plan_qwen4_max"}},
              "providers": {"models": {"custom": {"alibaba_plan_qwen4_max": {
                  "model": "qwen4-max", "api_key": "secret"}}}}}
    monkeypatch.setattr(worker, "_live_zoder_config", lambda: config)
    monkeypatch.setattr(worker, "_provider_table", lambda cfg, ref: cfg["providers"]["models"]["custom"].get(ref.split(".", 1)[1]))
    monkeypatch.setattr(worker, "ZODER_LADDER", ["coder", "alibaba_max", "deepseek"])
    monkeypatch.setattr(worker, "_band_route_agent", lambda *args: "")
    monkeypatch.setattr(worker, "cooldown_active", lambda *args: None)
    monkeypatch.setattr(worker, "muse_cooldown_active", lambda *args: None)
    job = {"preferred_models": ["alibaba-plan/qwen4-max"]}
    assert worker._escalation_agent(job) == "alibaba_max"
    record = {"model": "qwen4-max", "provider": "custom.alibaba_plan_qwen4_max", "cost_tier": "B"}
    monkeypatch.setattr(worker, "launch_record", lambda agent: record if agent == "alibaba_max" else None)
    monkeypatch.setattr(worker, "provenance_source", lambda: "live_config")
    assert worker.provenance_patch(worker._escalation_agent(job))["claimed_provider"] == record["provider"]
    config["providers"]["models"]["custom"]["alibaba_plan_qwen4_max"]["api_key"] = ""
    assert worker._escalation_agent(job) == "deepseek"
    config["agents"].clear()
    assert worker._escalation_agent(job) == "deepseek"
