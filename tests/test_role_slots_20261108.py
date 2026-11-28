"""Stable role slots from the model registry (operator 2026-11-08 19:55Z)."""

from __future__ import annotations

import textwrap

import pytest

from hive.core import role_slots


def _write(tmp_path, body):
    path = tmp_path / "registry.toml"
    path.write_text(textwrap.dedent(body))
    return path


def test_the_shipped_registry_declares_stable_role_names():
    slots = role_slots.load()
    names = {slot.name for slot in slots}
    assert {
        "author.local-gpu",
        "reviewer.local-gpu",
        "reviewer.free-api",
        "verify.worker",
        "author.api-a",
        "author.api-b",
        "author.hard-api",
        "reviewer.light-api",
        "reviewer.strong-api",
    } <= names
    assert all(" " not in name for name in names)
    assert role_slots.by_capability(slots, "review")


def test_no_role_section_is_no_declared_capacity(tmp_path):
    path = _write(tmp_path, "schema_version = 1\n")
    assert role_slots.load(path) == []


def test_a_role_maps_models_without_changing_its_name(tmp_path):
    path = _write(
        tmp_path,
        """
        [[role_slot]]
        name = "reviewer.free-api"
        capabilities = ["review"]
        cost_class = "free"
        models = ["provider/model-a", "provider/model-b"]
        hosts = ["host-a"]
        """,
    )
    (slot,) = role_slots.load(path)
    assert slot.name == "reviewer.free-api"
    assert slot.models == ("provider/model-a", "provider/model-b")
    assert slot.as_dict()["capabilities"] == ["review"]


@pytest.mark.parametrize(
    "row",
    [
        'name = ""\ncapabilities = ["review"]\ncost_class = "free"',
        'name = "x"\ncapabilities = ["nope"]\ncost_class = "free"',
        'name = "x"\ncapabilities = ["review"]\ncost_class = "expensive"',
        'name = "x"\ncapabilities = ["review"]\ncost_class = "local"\nhard_cap_reason = "cpu"',
    ],
)
def test_invalid_roles_are_rejected(tmp_path, row):
    path = _write(tmp_path, "[[role_slot]]\n" + row + "\n")
    with pytest.raises(ValueError):
        role_slots.load(path)


def test_roles_spill_in_the_declared_cost_order():
    slots = role_slots.load()
    authors = [slot.name for slot in role_slots.by_capability(slots, "author")]
    assert authors.index("author.local-gpu") < authors.index("author.bulk-api")
    assert authors.index("author.bulk-api") < authors.index("author.hard-api")
    reviewers = [slot.name for slot in role_slots.by_capability(slots, "review")]
    assert reviewers[0] == "reviewer.local-gpu"
    assert reviewers.index("reviewer.free-api") < reviewers.index("reviewer.light-api")
    assert reviewers.index("reviewer.light-api") < reviewers.index("reviewer.strong-api")


def test_a_role_maps_providers_without_changing_its_name(tmp_path):
    path = _write(
        tmp_path,
        """
        [[role_slot]]
        name = "author.local-gpu"
        capabilities = ["author"]
        cost_class = "local"
        hard_cap_reason = "gpu_slots"
        models = ["model-a"]
        providers = ["local", "custom.coder"]
        """,
    )
    (slot,) = role_slots.load(path)
    assert slot.providers == ("local", "custom.coder")


@pytest.mark.parametrize(
    "row",
    [
        'name = "x"\ncapabilities = ["author"]\ncost_class = "local"\npool_reserve = "three"',
        'name = "x"\ncapabilities = ["author"]\ncost_class = "local"\npool_author_ceiling = -1',
        'name = "x"\ncapabilities = ["author"]\ncost_class = "local"\npool_hard_ceiling = 1.5',
        'name = "x"\ncapabilities = ["author"]\ncost_class = "local"\npool_reserve_kinds = "review"',
        'name = "x"\ncapabilities = ["author"]\ncost_class = "local"\npool_metrics_url = 7',
    ],
)
def test_invalid_pool_metadata_is_rejected(tmp_path, row):
    path = _write(tmp_path, "[[role_slot]]\n" + row + "\n")
    with pytest.raises(ValueError):
        role_slots.load(path)


def test_pool_metadata_is_read_and_defaults_are_safe(tmp_path):
    path = _write(
        tmp_path,
        """
        [[role_slot]]
        name = "author.local-gpu"
        capabilities = ["author"]
        cost_class = "local"
        hard_cap_reason = "gpu_slots"
        models = ["model-a"]
        pool_default = true
        pool_author_ceiling = 10
        pool_hard_ceiling = 13
        pool_reserve = 3
        pool_reserve_kinds = ["review", "verify"]
        pool_metrics_url = "http://engine.invalid/metrics"
        """,
    )
    (slot,) = role_slots.load(path)
    assert slot.metadata["pool_author_ceiling"] == 10
    assert slot.metadata["pool_hard_ceiling"] == 13
    assert slot.metadata["pool_reserve"] == 3
    assert slot.metadata["pool_reserve_kinds"] == ["review", "verify"]
    assert slot.metadata["pool_default"] is True
    (plain,) = role_slots.load(_write(tmp_path, '[[role_slot]]\nname = "r"\ncapabilities = ["review"]\ncost_class = "free"\n'))
    assert "pool_hard_ceiling" not in plain.metadata


def test_pool_roles_and_model_matching():
    gpu = role_slots.RoleSlot(
        name="author.local-gpu",
        capabilities=frozenset({"author"}),
        cost_class="local",
        hard_cap_reason="gpu_slots",
        models=("model-a",),
        metadata={"pool_default": True},
    )
    other = role_slots.RoleSlot(
        name="reviewer.free-api",
        capabilities=frozenset({"review"}),
        cost_class="free",
    )
    slots = [other, gpu]
    assert role_slots.pool_roles(slots) == [gpu]
    assert role_slots.pool_role_for_model(slots, " MODEL-A ") is gpu
    assert role_slots.pool_role_for_model(slots, "model-b") is None
    assert role_slots.default_pool_role(slots) is gpu
    assert role_slots.default_pool_role([other]) is None


def test_load_default_honours_the_overlay_env(tmp_path, monkeypatch):
    path = _write(
        tmp_path,
        """
        [[role_slot]]
        name = "author.private-gpu"
        capabilities = ["author"]
        cost_class = "local"
        hard_cap_reason = "gpu_slots"
        models = ["model-a"]
        """,
    )
    monkeypatch.setenv("HIVE_ROLE_REGISTRY", str(path))
    slots = role_slots.load_default()
    assert [slot.name for slot in slots] == ["author.private-gpu"]
