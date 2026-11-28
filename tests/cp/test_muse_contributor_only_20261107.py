"""Muse runs on the contributor tier only (operator 2026-11-03, invoice 2026-11-06).

Operator 2026-11-03: "We are fine with muse being used for training." Every
repo and every review uses ``muse-spark-1.3-contributor`` ($0.10 in / $0.002
cached / $0.20 out per MTok). The Meta invoice paid 2026-11-06 still billed
$18.96 of $20.24 to the standard tier ``muse-spark-1.3`` ($1.25 / $0.15 /
$4.25): about the same traffic at ~15x the price. The reviewer roster carried
a standard-tier row (30 slots after 2026-11-07 14:40Z). This guard fails when
the standard tier appears as any roster route, and pins that the Muse route the
bus pins a review child to is the contributor model.
"""

from __future__ import annotations

import json
import re
import tomllib
from pathlib import Path

from hive import review_queue

ROOT = Path(__file__).resolve().parents[2]
ROSTER = ROOT / "hive" / "core" / "reviewer-roster.json"
REGISTRY = ROOT / "hive" / "core" / "model-registry.toml"
CONTRIBUTOR = "muse-spark-1.3-contributor"
#: A Muse Spark id that is not the contributor tier (the standard tier and any
#: provider-prefixed spelling of it).
STANDARD = re.compile(r"(^|/)muse-spark-[0-9.]+$", re.IGNORECASE)


def _rows() -> list[dict]:
    return json.loads(ROSTER.read_text())["routes"]


def test_no_roster_route_names_the_standard_tier():
    bad = [r["id"] for r in _rows() if STANDARD.search(str(r["model_id"]))]
    assert bad == [], f"standard-tier Muse in the reviewer roster: {bad}"


def test_the_muse_route_is_the_contributor_tier_with_30_slots():
    muse = [r for r in _rows() if str(r["model_id"]).startswith("muse-spark")]
    assert [r["model_id"] for r in muse] == [CONTRIBUTOR]
    row = muse[0]
    assert row["id"] == CONTRIBUTOR
    assert row["family"] == "meta"
    assert row["concurrency"] == 30


def test_the_loaded_roster_carries_no_standard_tier():
    loaded = review_queue.load_roster(ROSTER)
    assert not [r["id"] for r in loaded if STANDARD.search(str(r["model_id"]))]
    assert any(r["model_id"] == CONTRIBUTOR for r in loaded)


def test_the_contributor_model_is_meta_family():
    assert review_queue.family_of(CONTRIBUTOR) == "meta"


def test_the_price_registry_lists_only_the_contributor_tier():
    models = tomllib.loads(REGISTRY.read_text()).get("model", [])
    keys = [str(m.get("key")) for m in models]
    assert "meta/muse-spark-1.3-contributor" in keys
    assert not [k for k in keys if STANDARD.search(k)]


def test_the_bus_pins_a_muse_review_child_to_the_contributor_model(monkeypatch):
    from hive.bus.routers import admin

    monkeypatch.setattr(admin.review_queue, "load_roster", lambda *a, **k: _rows())
    route = admin._roster_route("muse-spark-1.3-contributor")
    assert route["model_id"] == CONTRIBUTOR


def test_no_non_test_config_surface_names_the_standard_tier():
    """Operator 2026-11-07: "Never use non contributor tier" -- on any config surface, not only the roster."""
    import subprocess

    files = subprocess.run(
        ["git", "-C", str(ROOT), "ls-files", "*.toml", "*.json", "*.conf", "*.env", "*.service", "*.yaml", "*.yml"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    skip = re.compile(r"(^|/)(tests?|fixtures|docs)/|^test_")
    hits = []
    for rel in files:
        if skip.search(rel):
            continue
        for number, line in enumerate((ROOT / rel).read_text(encoding="utf-8", errors="replace").splitlines(), 1):
            if not rel.endswith(".json") and line.lstrip().startswith("#"):
                continue
            if re.search(r"muse-spark-1\.3(?!-contributor)", line):
                hits.append(f"{rel}:{number}")
    assert hits == [], hits
