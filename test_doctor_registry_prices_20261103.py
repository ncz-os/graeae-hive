"""The doctor prices calls from the master model registry, not from a per-profile estimate (operator 2026-11-03)."""

from hive.core import model_registry as mr
from hive.workers import doctor_review as rv


def test_the_registry_prices_the_models_the_doctor_calls():
    assert mr.price_for("muse-spark-1.3-contributor") == (0.10, 0.20)  # the only Muse tier the fleet uses
    assert mr.price_for("muse-spark-1.3") is None  # the standard tier is not used and not listed
    assert mr.price_for("deepseek-flash") == (0.14, 0.28)
    assert mr.price_for("MiniMax-M3.1-Flash") == (0.4, 1.2)
    assert mr.price_for("grok-4.20") == (2.0, 6.0)
    assert mr.price_for("claude-opus-5-5") == (4.0, 20.0)
    assert mr.price_for("qwen38") == (0.0, 0.0)
    assert mr.price_for("no-such-model") is None and mr.price_for("") is None


def test_an_exact_entry_beats_a_wildcard_and_the_provider_prefix_matches():
    assert mr.price_for("deepseek-direct/deepseek-flash") == (0.14, 0.28)
    assert mr.price_for("xai/grok-4.3") == (1.25, 2.5)


def test_a_profile_takes_its_prices_from_the_registry_over_profiles_json():
    muse = rv.profile_for({"id": "meta-muse", "model": "muse-spark-1.3-contributor", "family": "meta"})
    assert (muse.price_in_per_mtok, muse.price_out_per_mtok) == (0.10, 0.20)
    assert muse.price_cached_in_per_mtok == 0.002
    deepseek = rv.profile_for({"id": "deepseek-direct", "model": "deepseek-flash", "family": "deepseek"})
    assert (deepseek.price_in_per_mtok, deepseek.price_out_per_mtok) == (0.14, 0.28)  # profiles.json said 0.30 / 1.20


def test_a_model_the_registry_does_not_list_keeps_its_profile_price():
    unknown = rv.profile_for({"id": "deepseek-direct", "model": "deepseek-unlisted-9", "family": "deepseek"})
    assert (unknown.price_in_per_mtok, unknown.price_out_per_mtok) == (0.3, 1.2)


def test_a_call_is_costed_from_the_registry_price():
    flash = rv.profile_for({"id": "deepseek-direct", "model": "deepseek-flash", "family": "deepseek"})
    usage = {"prompt_tokens": 1_000_000, "completion_tokens": 1_000_000}
    assert abs(rv.cost_of(usage, flash) - (0.14 + 0.28)) < 1e-9
