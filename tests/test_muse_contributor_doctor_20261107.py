"""The doctor's Muse paths dial the contributor tier only (operator 2026-11-03).

"We are fine with muse being used for training": every repo, every review and
every doctor call uses ``muse-spark-1.3-contributor``. Before this change the
doctor chose the standard tier (``muse-spark-1.3``, ~15x the price) for any
repo outside a five-repo list, built its fleet chain on the standard tier
only, put the standard id on the author-gap fix ladder and keyed its elastic
cap on it. These guards fail when any doctor path can still pick it.
"""

from __future__ import annotations

import re

from hive.core import fleet_zoder as fz
from hive.workers import doctor_author_gap as gap
from hive.workers import doctor_elastic, doctor_models

CONTRIBUTOR = "muse-spark-1.3-contributor"
STANDARD = re.compile(r"(^|/)muse-spark-[0-9.]+$", re.IGNORECASE)


def test_every_repo_gets_the_contributor_tier():
    for repo in ("graeae-hive", "fleet-ops", "some-other-repo", "riskyeats", "", None):
        assert doctor_models.muse_model_for_repo(repo) == CONTRIBUTOR, repo
        assert fz.muse_model_for_repo(repo) == CONTRIBUTOR, repo


def test_the_author_gap_ladder_never_names_the_standard_tier():
    assert gap.MUSE_MODEL == CONTRIBUTOR
    for routing in (
        {"minimax": "usable", "deepseek_peak": False},
        {"minimax": "exhausted", "deepseek_peak": True},
        {"minimax": "unknown"},
    ):
        for rung in gap.ladder(routing):
            assert not [m for m in rung if STANDARD.search(m)], (routing, rung)


def test_the_elastic_default_caps_key_the_contributor_model():
    caps = dict(pair.split("=", 1) for pair in doctor_elastic._DEFAULT_CAPS.split(","))
    assert CONTRIBUTOR in caps
    assert not [m for m in caps if STANDARD.search(m)]


def _roster_fixture_doc() -> dict:
    """The fleet-config fixture the roster tests use (its Muse role row is the standard tier)."""
    import importlib.util
    from pathlib import Path

    path = Path(__file__).resolve().parents[1] / "test_fleet_config_roster_20261101.py"
    spec = importlib.util.spec_from_file_location("_fleet_roster_fixture", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod._doc()


def test_the_doctor_chain_never_dials_the_standard_tier():
    document = _roster_fixture_doc()
    meta = [rung for rung in fz.doctor_rungs(document) if rung.family == "meta"]
    assert meta, "the fixture must carry a Meta rung, or this guard is vacuous"
    assert all(rung.model == CONTRIBUTOR for rung in meta)
    assert not [rung.model for rung in fz.doctor_rungs(document) if STANDARD.search(rung.model)]
    # A role row that names the contributor tier is a rung too, on the same model.
    for row in document["roles"]:
        if row.get("family") == "meta" or str(row.get("model_id", "")).startswith("muse"):
            row["tier"] = "contributor"
    meta = [rung for rung in fz.doctor_rungs(document) if rung.family == "meta"]
    assert meta and all(rung.model == CONTRIBUTOR for rung in meta)
