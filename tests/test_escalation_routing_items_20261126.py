import os
from datetime import UTC, datetime

import pytest

from hive import review_queue
from hive.bus import capacity, plan_lane
from hive.bus.domain import jobs as jobs_domain
from hive.bus.routers.jobs import _keep_existing_move
from hive.core import model_registry, role_slots, route_manifest
from hive.cp import gpu_slots


def test_hosted_alibaba_plan_pin_does_not_bind_to_local_coder():
    local = role_slots.RoleSlot(
        name="author.local-gpu",
        capabilities=frozenset({"author"}),
        cost_class="local",
        spill_rank=10,
        hard_cap_reason="gpu_slots",
        models=("qwen38",),
        providers=("local",),
        metadata={"pool_default": True},
    )
    assert not gpu_slots.job_wants_role(["alibaba-plan-qwen4-max"], local, "build:zeroclaw")
    assert gpu_slots.job_wants_role(["qwen38"], local, "build:zeroclaw")


def test_off_until_loads_provider_and_model_stops_and_expires_automatically():
    registry = model_registry.load_registry()
    before = datetime(2026, 11, 30, 23, 59, tzinfo=UTC)
    after_muse = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    after_plan = datetime(2026, 12, 17, 16, 0, tzinfo=UTC)
    assert registry.off_until("muse-spark-1.3-contributor", now=before) == "2026-12-01T00:00:00Z"
    assert registry.off_until("alibaba-plan-qwen4-max", now=before) == "2026-12-17T16:00:00Z"
    assert registry.off_until("muse-spark-1.3-contributor", now=after_muse) is None
    assert registry.off_until("alibaba-plan-qwen4-max", now=after_plan) is None
    assert registry.active_off_until(now=after_plan) == {"providers": {}, "models": {}}


def test_off_until_registry_values_require_utc_z_timestamps():
    content = model_registry.DEFAULT_REGISTRY.read_bytes().replace(
        b"2026-12-17T16:00:00Z", b"2026-12-17T16:00:00-05:00"
    )
    with pytest.raises(model_registry.RegistryError, match="off_until"):
        model_registry.load_registry(content=content)


def test_provider_stop_does_not_prefix_match_unrelated_route_names():
    registry = model_registry.load_registry()
    assert registry.off_until("alibaba-vision") is None
    assert registry.off_until("alibaba-plan") == "2026-12-17T16:00:00Z"


def test_off_until_cache_detects_same_stat_registry_content(tmp_path, monkeypatch):
    original = model_registry.DEFAULT_REGISTRY.read_bytes()
    updated = original.replace(b"2026-12-17T16:00:00Z", b"2026-12-18T16:00:00Z", 1)
    assert len(updated) == len(original)
    path = tmp_path / "model-registry.toml"
    path.write_bytes(original)
    monkeypatch.setattr(model_registry, "DEFAULT_REGISTRY", path)
    original_stat = path.stat()

    assert model_registry.off_until_active("alibaba-plan") == "2026-12-17T16:00:00Z"
    path.write_bytes(updated)
    os.utime(path, ns=(original_stat.st_atime_ns, original_stat.st_mtime_ns))
    assert path.stat().st_mtime_ns == original_stat.st_mtime_ns
    assert path.stat().st_size == original_stat.st_size
    assert model_registry.off_until_active("alibaba-plan") == "2026-12-18T16:00:00Z"


def test_invalid_stop_registry_uses_the_manifest_error_boundary(tmp_path, monkeypatch):
    path = tmp_path / "model-registry.toml"
    path.write_bytes(
        model_registry.DEFAULT_REGISTRY.read_bytes().replace(b"2026-12-17T16:00:00Z", b"2026-12-17T16:00:00-05:00")
    )
    monkeypatch.setattr(model_registry, "DEFAULT_REGISTRY", path)
    with pytest.raises(model_registry.RegistryError, match="Invalid route manifest registry"):
        route_manifest.snapshot()


def test_all_stopped_routes_return_a_degraded_manifest(monkeypatch):
    route_manifest._snapshot.cache_clear()
    monkeypatch.setattr(model_registry.Registry, "off_until", lambda self, *names, **kwargs: "2026-12-31T00:00:00Z")
    sections = route_manifest.snapshot().body("default")["sections"]
    assert sections["worker_route"]["HIVE_ZODER_LADDER"] == ""
    assert sections["reviewer_routes"] == []


def test_manifest_and_reviewer_selection_filter_active_stops(monkeypatch):
    monkeypatch.setattr(model_registry, "DEFAULT_REGISTRY", model_registry.DEFAULT_REGISTRY)
    route_manifest._snapshot.cache_clear()
    manifest = route_manifest.snapshot().body("default")["sections"]
    ladder = manifest["worker_route"]["HIVE_ZODER_LADDER"].split(",")
    assert "alibaba_max" not in ladder and "alibaba_glm_5_3" not in ladder
    assert manifest["off_until"]["providers"]["alibaba-plan"] == "2026-12-17T16:00:00Z"
    routes = review_queue.pick_reviewers("test-author")
    names = {route["id"] for route in routes}
    assert "alibaba-plan-qwen4-max" not in names
    assert "muse-spark-1.3-contributor" not in names
    assert "cerberus-reviewer" in names  # local Muse-family service remains available


def test_fallthrough_skips_off_until_and_keeps_default_route_behavior(monkeypatch):
    local = role_slots.RoleSlot(
        name="author.local-gpu",
        capabilities=frozenset({"author"}),
        cost_class="local",
        spill_rank=10,
        hard_cap_reason="gpu_slots",
        models=("qwen38",),
        providers=("local",),
        metadata={"pool_default": True},
    )
    monkeypatch.setattr(
        model_registry,
        "off_until_active",
        lambda *names, **kwargs: "2026-12-01T00:00:00Z" if names and names[0] == "muse-spark-1.3-contributor" else None,
    )
    skipped = []
    assert (
        gpu_slots.fallthrough_model(
            ["muse-spark-1.3-contributor"],
            local,
            "build:zeroclaw",
            queued_at=0,
            now=1000,
            wait_s=900,
            allowed=["muse-spark-1.3-contributor", "deepseek-flash"],
            skip_reasons=skipped,
        )
        == "deepseek-flash"
    )
    assert "off_until 2026-12-01T00:00:00Z" in skipped[0]
    skipped.clear()
    assert (
        gpu_slots.fallthrough_model(
            [],
            local,
            "build:zeroclaw",
            queued_at=0,
            now=1000,
            wait_s=900,
            allowed=["muse-spark-1.3-contributor"],
            skip_reasons=skipped,
        )
        is None
    )
    assert skipped == ["muse-spark-1.3-contributor: off_until 2026-12-01T00:00:00Z"]


def test_plan_lane_skips_a_stopped_first_preference(monkeypatch):
    monkeypatch.delenv("HIVE_PLAN_LANE_LEGACY_HOSTS", raising=False)
    monkeypatch.setattr(
        model_registry,
        "off_until_active",
        lambda *names, **kwargs: "2026-12-17T16:00:00Z" if names and names[0] == "alibaba-plan/qwen4-max" else None,
    )
    assert plan_lane.plan_model(["alibaba-plan/qwen4-max", "xiaomi/mimo-v2.6-flash"]) == "xiaomi/mimo-v2.6-flash"


def test_verify_first_is_stable_and_default_order_is_unchanged():
    candidates = [
        {"id": "build-1", "kind": "build:zeroclaw"},
        {"id": "review-1", "kind": "review:build:zeroclaw"},
        {"id": "verify-1", "kind": "verify:build:zeroclaw"},
        {"id": "verify-2", "kind": "verify"},
    ]
    assert [row["id"] for row in jobs_domain.verify_first(candidates)] == [
        "verify-1",
        "verify-2",
        "build-1",
        "review-1",
    ]
    ordinary = [{"id": "build-1", "kind": "build"}, {"id": "review-1", "kind": "review"}]
    assert jobs_domain.verify_first(ordinary) == ordinary


def test_verify_first_uses_candidate_tuple_kind_column():
    # jobs claim candidates are SELECT rows with id at 0 and kind at 3.
    ordinary = ("build-1", None, None, "build:zeroclaw")
    verify = ("verify-1", None, None, "verify:build:zeroclaw")
    assert jobs_domain.verify_first([ordinary, verify]) == [verify, ordinary]


def test_existing_pool_move_survives_when_second_engine_has_no_move():
    move = object()
    assert _keep_existing_move(move, None) is move
    second = object()
    assert _keep_existing_move(move, second) is second


@pytest.mark.parametrize("value", ['"alibaba-plan/qwen4-max"', "alibaba-plan/qwen4-max"])
def test_plan_preferences_normalize_scalar_strings(value, monkeypatch):
    monkeypatch.delenv("HIVE_PLAN_LANE_LEGACY_HOSTS", raising=False)
    original_preferred_model = plan_lane.preferred_model
    monkeypatch.setattr(plan_lane, "preferred_model", lambda preferences: preferences[0] if preferences else None)
    monkeypatch.setattr(plan_lane, "is_plan", lambda model: model == "alibaba-plan/qwen4-max")
    monkeypatch.setattr(model_registry, "off_until_active", lambda *_args, **_kwargs: None)
    assert plan_lane.plan_model(value) == "alibaba-plan/qwen4-max"
    assert original_preferred_model(value) == "alibaba-plan/qwen4-max"


def test_plan_preferences_reject_json_objects(monkeypatch):
    monkeypatch.delenv("HIVE_PLAN_LANE_LEGACY_HOSTS", raising=False)
    assert plan_lane.plan_model('{"route": "alibaba-plan/qwen4-max"}') is None
    assert plan_lane.preferred_model('{"route": "alibaba-plan/qwen4-max"}') is None


def test_capacity_ledger_replay_of_same_lease_is_a_noop():
    ledger = capacity.CapacityLedger()
    ledger.register(capacity.ServiceCapacity(service="hosted", slots=2))
    assert ledger.acquire("lease-1", "hosted") == (True, "ok")
    assert ledger.acquire("lease-1", "hosted") == (True, "already held")
    assert ledger.in_flight["hosted"] == 1
    assert ledger.acquire("lease-1", "other")[0] is False
    assert ledger.in_flight["hosted"] == 1
    assert ledger.release("lease-1") is True
    assert ledger.release("lease-1") is False
    assert ledger.in_flight["hosted"] == 0
