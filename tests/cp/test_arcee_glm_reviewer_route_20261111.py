"""The arcee GLM-5.3 reviewer route (operator 2026-11-11 01:25Z).

One new roster route: ``arcee-glm-5.3`` (``zai-org/glm-5.3`` through the
``arcee-direct`` provider the zoder overlay already serves). Its strength 0.669
meets the light and standard review floors (a real reviewer there), and above
them it is an advisory first pass (``flags.first_pass``: its approve is advice;
the strong review it triggers closes the row). The model-family table already
maps ``zai-org/glm*`` to the ``zhipu`` family, so a GLM-authored row never picks
it while qwen/deepseek/meta-authored rows can.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

os.environ.setdefault("HIVE_BACKEND", "sqlite")

from hive import review_policy, review_queue
from hive.core import model_registry

ROSTER_PATH = Path(__file__).resolve().parents[2] / "hive" / "core" / "reviewer-roster.json"

#: the route's strength snapshot row (the fleet snapshot is data outside the repo)
STRENGTH = {
    "schema_version": 1,
    "aliases": {},
    "models": {"zai-org/glm-5.3": {"score": 0.669}, "frontier-x": {"score": 0.92}},
}


def _strength(tmp_path, monkeypatch):
    path = Path(tmp_path) / "model-strength.json"
    path.write_text(json.dumps(STRENGTH))
    monkeypatch.setenv("HIVE_MODEL_STRENGTH", str(path))
    return path


def _arcee_entry() -> dict:
    data = json.loads(ROSTER_PATH.read_text())
    routes = data if isinstance(data, list) else data.get("routes") or data.get("reviewers")
    for route in routes:
        if route.get("id") == "arcee-glm-5.3":
            return route
    raise AssertionError("roster has no arcee-glm-5.3 route")


def test_the_roster_route_is_the_operators_one():
    route = _arcee_entry()
    assert route["model_id"] == "zai-org/glm-5.3"
    assert route["provider_id"] == "arcee-direct"
    assert route["family"] == "zhipu"
    assert route["location"] == "provider"
    assert route["base_url"] == "https://api.arcee.ai/v1"
    assert route["concurrency"] == 4
    assert route["flags"].get("first_pass") == ["heavy", "critical"]


def test_glm_five_three_resolves_to_the_zhipu_family():
    assert review_queue.family_of("zai-org/glm-5.3") == "zhipu"
    assert review_queue.family_of("z-ai/glm-5.3") == "zhipu"


def test_qwen_deepseek_and_meta_rows_can_pick_it_but_a_glm_row_cannot(tmp_path, monkeypatch):
    _strength(tmp_path, monkeypatch)
    monkeypatch.setattr(model_registry, "off_until_active", lambda *names, **kwargs: None)
    monkeypatch.setattr(review_queue, "_reviewable", lambda entry, repo=None, author_routes=None: True)
    roster = [_arcee_entry()]
    for author in ("qwen38", "deepseek-flash", "muse-glimmer-30b"):
        picked = review_queue.pick_reviewers(author, roster, tier="standard")
        assert [p["id"] for p in picked] == ["arcee-glm-5.3"], author
    picked = review_queue.pick_reviewers("glm-5.3", roster, tier="standard")
    assert picked == []


def test_it_is_strong_on_light_and_standard_and_advisory_above(tmp_path, monkeypatch):
    _strength(tmp_path, monkeypatch)
    assert review_policy.advisory("zai-org/glm-5.3", review_policy.LIGHT) is False  # 0.669 >= 0.43
    assert review_policy.advisory("zai-org/glm-5.3", review_policy.STANDARD) is False  # 0.669 >= 0.64
    assert review_policy.advisory("zai-org/glm-5.3", review_policy.HEAVY) is True  # 0.669 < 0.80
    assert review_policy.advisory("zai-org/glm-5.3", review_policy.CRITICAL) is True
    assert review_policy.reviewer_eligible("zai-org/glm-5.3", review_policy.STANDARD) is True


def test_above_its_floors_it_is_picked_only_as_the_flagged_first_pass(tmp_path, monkeypatch):
    _strength(tmp_path, monkeypatch)
    monkeypatch.setattr(model_registry, "off_until_active", lambda *names, **kwargs: None)
    monkeypatch.setattr(review_queue, "_reviewable", lambda entry, repo=None, author_routes=None: True)
    roster = [
        _arcee_entry(),
        {
            "id": "paid-route",
            "model_id": "frontier-x",
            "family": "openai",
            "location": "provider",
            "concurrency": 4,
            "flags": {},
            "roles": ["paid-route"],
        },
    ]
    picked = [p["id"] for p in review_queue.pick_reviewers("qwen38", roster, tier="heavy")]
    assert picked[0] == "arcee-glm-5.3"  # the flagged first pass sorts before the paid ladder
    picked = [p["id"] for p in review_queue.pick_reviewers("qwen38", roster, tier="heavy", strong_only=True)]
    assert picked == ["paid-route"]  # after the advisory approve only the strong review is asked
