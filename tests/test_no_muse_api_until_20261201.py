"""No Muse (Meta) API spend until 2026-12-01 (operator 2026-11-25): no ladder rung, endpoints fail closed, every host.

From 2026-12-01 the first test FAILS on purpose: restore muse_contrib in the ladder and the api.meta.ai endpoints in
hive/core/model-registry.toml, then delete this file."""

import datetime
import tomllib

from hive.core import route_manifest

OFF_UNTIL = datetime.date(2026, 12, 1)
MUSE_API_RUNGS = {"muse_contrib", "muse", "muse_ember", "muse_wonder"}


def test_the_stop_is_still_in_force():
    assert datetime.date.today() < OFF_UNTIL, "2026-12-01 reached: restore the Muse API rung and endpoints, drop this test"


def test_no_host_ladder_has_a_muse_api_rung():
    for host, variant in route_manifest.snapshot().variants.items():
        ladder = set(variant["sections"]["worker_route"]["HIVE_ZODER_LADDER"].split(","))
        assert not (ladder & MUSE_API_RUNGS), host


def test_every_muse_api_provider_fails_closed_on_every_host():
    for host, variant in route_manifest.snapshot().variants.items():
        custom = tomllib.loads(variant["sections"]["zoder_toml"])["providers"]["models"]["custom"]
        for name in ("muse_contrib", "muse_ember", "muse_wonder"):
            uri = custom[name]["uri"]
            uri = uri if isinstance(uri, str) else str(uri)
            assert "api.meta.ai" not in uri and "127.0.0.1:9" in uri, (host, name, uri)


def test_the_local_muse_glimmer_reviewer_is_untouched():
    """Operator 2026-11-25: CERBERUS's local Muse Glimmer (cerberus-reviewer) is a Muse path that STAYS; only the metered
    Meta API providers (muse_contrib/ember/wonder) are failed closed."""
    for host, variant in route_manifest.snapshot().variants.items():
        custom = tomllib.loads(variant["sections"]["zoder_toml"])["providers"]["models"]["custom"]
        reviewer = custom["reviewer"]
        assert reviewer["model"] == "cerberus-reviewer", host
        assert "127.0.0.1:9" not in str(reviewer["uri"]) and ":8080" in str(reviewer["uri"]), (host, reviewer["uri"])


def test_the_fleet_overlay_matches_the_dead_endpoint():
    """zoder refuses a profile whose endpoint differs from its fleet provider's base_url, so both layers move together."""
    for host, variant in route_manifest.snapshot().variants.items():
        fleet = tomllib.loads(variant["sections"]["zoder_fleet_toml"])
        for row in fleet.get("providers", []):
            if row.get("id") in ("meta-muse-contrib", "meta-muse-ember", "meta-muse-wonder"):
                assert "127.0.0.1:9" in row["base_url"], (host, row["id"], row["base_url"])
