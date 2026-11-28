"""Meta API spend stop (operator 2026-11-25, until 2026-12-01): the route selector never offers a hosted Muse route.

Live 2026-11-25 ~21:20Z: complexity-tagged jobs on minos/ultra/cerberus/argos were offered
muse-spark-1.3-contributor (cheapest S2 model) by /v1/route/select although its base URL is
dead-ported, so they failed with no commits. A provider is enabled in the manifest selector
while its concurrency_cap is above zero.
"""

import datetime
import pathlib
import tomllib

ROOT = pathlib.Path(__file__).resolve().parents[1]
HOSTED_MUSE = ("meta", "meta-muse-contrib", "muse-contributor", "meta-muse-ember", "meta-muse-wonder")


def test_hosted_muse_providers_are_disabled_until_december():
    if datetime.datetime.now(datetime.UTC) >= datetime.datetime(2026, 12, 1, tzinfo=datetime.UTC):
        return
    providers = tomllib.loads((ROOT / "hive/core/provider-manifest.toml").read_text())["provider"]
    for name in HOSTED_MUSE:
        if name in providers:
            assert providers[name]["concurrency_cap"] == 0, name
