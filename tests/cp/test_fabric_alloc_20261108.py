"""The fabric allocator picks by role order, health and non-author family."""

from __future__ import annotations

from hive.core import role_slots
from hive.cp import fabric_alloc


def _unit(uid, *, capabilities, free=1, health="healthy", cost="local", family=None, model=None):
    return {
        "id": uid,
        "capability": capabilities,
        "free": free,
        "health": health,
        "cost_class": cost,
        "family": family,
        "model": model,
    }


def test_local_capacity_is_picked_before_a_paid_api():
    slots = role_slots.load()
    units = [
        _unit("route:paid", capabilities=["review"], cost="paid", family="deepseek"),
        _unit("worker:local", capabilities=["review"], cost="local"),
    ]
    out = fabric_alloc.select(units, slots, capability="review", authors=["qwen38"])
    assert out is not None
    assert out.role == "reviewer.local-gpu"
    assert out.unit == "worker:local"


def test_a_non_author_family_is_required_for_review():
    slots = role_slots.load()
    units = [_unit("route:meta", capabilities=["review"], cost="free", family="meta")]
    assert fabric_alloc.select(units, slots, capability="review", authors=["muse-spark-1.3"]) is None


def test_unhealthy_or_exhausted_units_are_skipped():
    slots = role_slots.load()
    units = [
        _unit("route:burned", capabilities=["review"], health="burned", family="deepseek"),
        _unit("route:full", capabilities=["review"], free=0, family="deepseek"),
        _unit("route:ok", capabilities=["review"], free=2, family="deepseek"),
    ]
    out = fabric_alloc.select(units, slots, capability="review", authors=["qwen38"])
    assert out is not None and out.unit == "route:ok"


def test_no_capable_unit_returns_none():
    slots = role_slots.load()
    assert fabric_alloc.select([], slots, capability="review") is None


def test_a_string_capability_field_is_read_as_a_set():
    slots = role_slots.load()
    unit = {"id": "u", "capability": "review build", "free": 1, "health": "healthy", "cost_class": "free", "family": "deepseek"}
    out = fabric_alloc.select([unit], slots, capability="review", authors=["qwen38"])
    assert out is not None and out.unit == "u"
