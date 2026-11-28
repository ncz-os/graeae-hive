"""The Muse Code cap has ONE source (hive/core/provider-slots.toml); every host manifest carries the same value."""

from hive.core import provider_slots, route_manifest


def _caps():
    return provider_slots.read_caps(provider_slots.SLOT_CONFIG.read_bytes())


def test_the_repo_table_caps_muse_code():
    assert _caps()["muse-code"] == 2


def test_every_host_manifest_carries_the_repo_cap():
    want = _caps()["muse-code"]
    for host, variant in route_manifest.snapshot().variants.items():
        assert variant["sections"]["provider_slots"].get("muse-code") == want, host


def test_rendering_twice_is_identical():
    first = route_manifest.snapshot().generation
    route_manifest._snapshot.cache_clear()
    assert route_manifest.snapshot().generation == first
