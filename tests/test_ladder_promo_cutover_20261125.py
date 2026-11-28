"""Alibaba Pro go-live (2026-11-25): production qwen4-max replaces the discontinued qwen4-max-preview; plans before DeepSeek."""

import pathlib
import tomllib
from unittest import mock

from hive.core import model_registry, route_manifest

ROOT = pathlib.Path(__file__).resolve().parents[1]


def _ladder():
    # Promo-order assertions should not depend on the current wall clock or
    # temporary provider stop dates in the production registry.
    route_manifest._snapshot.cache_clear()
    with mock.patch.object(model_registry.Registry, "off_until", return_value=None):
        return route_manifest.snapshot().variants["default"]["sections"]["worker_route"]["HIVE_ZODER_LADDER"].split(",")


def _registry():
    return tomllib.loads((ROOT / "hive/core/model-registry.toml").read_text())


def test_no_preview_or_qwen3_8_rung():
    ladder = _ladder()
    assert "alibaba_max_preview" not in ladder
    assert "alibaba_max" in ladder
    assert not [r for r in ladder if "qwen3_8" in r or r == "alibaba_flash"]


def test_every_plan_rung_comes_before_metered_deepseek():
    ladder = _ladder()
    for rung in ("alibaba_glm_5_3", "minimax_flash", "minimax", "alibaba_max"):
        assert ladder.index(rung) < ladder.index("deepseek"), rung
    assert ladder[0] == "coder" and ladder[-1] == "deepseek"


def test_every_host_gets_the_same_ladder():
    snap = route_manifest.snapshot()
    ladders = {host: v["sections"]["worker_route"]["HIVE_ZODER_LADDER"] for host, v in snap.variants.items()}
    assert len(set(ladders.values())) == 1, ladders


def _engine_block(name):
    # The engine provider tables live inside the route manifest's zoder config template, so read them as text.
    text = (ROOT / "hive/core/model-registry.toml").read_text()
    head = f"[providers.models.custom.{name}]\n"
    assert text.count(head) == 1, name
    block = text.split(head, 1)[1].split("\n[", 1)[0]
    return [line.split("#", 1)[0].strip() for line in block.splitlines()]


def test_old_preview_pins_call_the_production_model():
    assert 'model = "qwen4-max"' in _engine_block("alibaba_plan_qwen4_max")
    assert 'model = "qwen4-max"' in _engine_block("alibaba_plan_qwen4_max_preview")


def test_alibaba_plan_endpoints_are_live_not_dead_ported():
    text = (ROOT / "hive/core/model-registry.toml").read_text()
    assert "alibaba-plan-off-until" not in text


def test_alibaba_plan_fleet_cap_is_six():
    slots = tomllib.loads((ROOT / "hive/core/provider-slots.toml").read_text())
    flat = {k: v for section in slots.values() if isinstance(section, dict) for k, v in section.items()}
    flat.update({k: v for k, v in slots.items() if not isinstance(v, dict)})
    assert flat["alibaba-plan"] == 6


def test_coding_lane_order():
    assert _ladder() == [
        "coder",
        "alibaba_glm_5_3",
        "minimax_flash",
        "minimax",
        "alibaba_max",
        "mimo_flash",
        "deepseek",
    ]
