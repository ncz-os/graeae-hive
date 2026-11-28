import pytest

from hive import review_queue
from hive.bus.routers import admin as admin_router


@pytest.mark.parametrize(
    "name",
    [
        "qwen4-max-preview",
        "qwen4-max",
        "qwen38",
        "tydeus-qwen38",
        "coder",
        "coder-qwen38",
        "custom.coder",
        "arete-27b",
        "tydeus-coder",
        "alibaba_max_preview",
        "zoder:alibaba_max_preview",
        "custom.alibaba_plan_qwen4_max_preview",
    ],
)
def test_recorded_alibaba_model_spellings_resolve_to_alibaba(name):
    assert review_queue.family_of(name) == "alibaba"


@pytest.mark.parametrize(
    ("name", "family"),
    [
        ("tydeus-reviewer", "google"),
        ("cerberus-reviewer", "meta"),
        ("MiniMax-M3", "minimax"),
        ("MiniMax-M3.1-Flash", "minimax"),
        ("muse-spark-1.3-contributor", "meta"),
        ("muse-wonder-1.0", "meta"),
        ("muse-ember-1.0", "meta"),
        ("deepseek-flash", "deepseek"),
        ("deepseek-chat", "deepseek"),
        ("gpt-6.2-sol", "openai"),
        ("gpt-6-astra", "openai"),
        ("glm5", "zhipu"),
        ("glm-5", "zhipu"),
    ],
)
def test_existing_model_families_are_preserved(name, family):
    assert review_queue.family_of(name) == family


@pytest.mark.parametrize("reviewer", ["qwen38", "tydeus-qwen38"])
def test_qwen_author_cannot_use_same_family_reviewer(reviewer):
    assert not admin_router._reviewer_family_ok(
        {"family": "alibaba", "model_id": reviewer}, "coder-qwen38"
    )


@pytest.mark.parametrize("reviewer", ["cerberus-reviewer", "tydeus-reviewer"])
def test_qwen_author_can_use_different_family_reviewer(reviewer):
    expected_family = "meta" if reviewer == "cerberus-reviewer" else "google"
    assert admin_router._reviewer_family_ok(
        {"family": expected_family, "model_id": reviewer}, "coder-qwen38"
    )
