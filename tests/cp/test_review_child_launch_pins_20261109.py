"""A review child's preferred_models pins the name the worker zoder config serves.

Live 2026-11-09 06:20Z: 8 review children pinned ``['gpt-oss-20b']`` and died
exit 40 ``reviewer_unavailable`` on every claim. ``gpt-oss-20b`` is the ROSTER
``model_id`` of ``cerberus-reviewer``; the worker zoder config serves the LAUNCH
name (``roles[0]`` = ``cerberus-reviewer``). ``admin_submit_review`` /
``admin_reroute_review`` pin the launch name (de8b74a0), but every doctor-side
builder reduced the roster route to its ``model_id``. These tests pin the
contract: every builder writes the launch name, and no pin escapes the served
set derived from the fleet config route list.
"""

from __future__ import annotations

import os
import time
import unittest
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

from hive.cp import routes as routes_mod  # noqa: E402
from hive.review_queue import load_roster  # noqa: E402
from hive.workers import doctor  # noqa: E402
from hive.workers import doctor_remediation as dr  # noqa: E402

#: The live bug shape: the roster model_id is NOT what any worker serves.
GPT_OSS = {
    "id": "cerberus-reviewer",
    "model_id": "gpt-oss-20b",
    "roles": ["cerberus-reviewer", "cerberus-narrator"],
    "family": "openai",
    "cost_class": "local",
    "flags": {"hard_lane_priority": 1},
}
LAUNCH = "cerberus-reviewer"
WRONG = "gpt-oss-20b"


def _work_row(**extra):
    row = {
        "id": "parent-row",
        "kind": "build:zeroclaw",
        "description": "deliver the thing",
        "repo": "graeae-hive",
        "head_branch": "hv/the-thing",
        "base_branch": "deploy/integrate-20261017",
        "result": {"head_sha": "abc1234", "base_sha": "0000000"},
        "priority": 50,
    }
    row.update(extra)
    return row


class LaunchPinContractTests(unittest.TestCase):
    """Every review-child builder pins the launch name (red on d656c142)."""

    def test_the_fixture_is_the_live_bug_shape(self):
        route = routes_mod.route_from_roster(GPT_OSS)
        self.assertEqual(route.launch, LAUNCH)
        self.assertEqual(GPT_OSS["model_id"], WRONG)

    def test_the_review_queue_submit_pins_the_launch_name(self):
        captured = {}

        def _capture(spec):
            captured.update(spec)
            return 201, {"id": "child-1"}

        with mock.patch.object(doctor, "submit_job_spec", _capture):
            doctor._review_queue_submit(
                _work_row(),
                {"author": "qwen38", "author_family": "qwen"},
                [GPT_OSS],
                now=time.time(),
            )
        self.assertEqual(captured.get("preferred_models"), [LAUNCH])

    def test_a_fix_round_pins_the_launch_name(self):
        pick = {"model": WRONG, "route": GPT_OSS}
        spec = dr.grind_spec(_work_row(), {"blocking": [{"severity": "major", "location": "hive/x.py", "title": "a bug"}], "head": "hv/the-thing"}, 1, pick, kind=dr.FIX)
        self.assertEqual(spec["preferred_models"], [LAUNCH])

    def test_a_review_round_pins_the_launch_name(self):
        pick = {"model": WRONG, "route": GPT_OSS}
        spec = dr.grind_spec(_work_row(), {"blocking": [{"severity": "major", "location": "hive/x.py", "title": "a bug"}], "head": "hv/the-thing"}, 2, pick, kind="review")
        self.assertEqual(spec["preferred_models"], [LAUNCH])

    def test_a_continuation_pins_the_launch_name(self):
        pick = {"model": WRONG, "route": GPT_OSS}
        spec = dr.continuation_spec(_work_row(), {"blocking": [{"severity": "major", "location": "hive/x.py", "title": "a bug"}], "head": "hv/the-thing"}, 1, pick)
        self.assertEqual(spec["preferred_models"], [LAUNCH])

    def test_the_unavailable_model_plan_pins_the_launch_name(self):
        cause = dr.Cause(dr.UNAVAILABLE_MODEL, "route is down", ("preferred_models", "max_cost_tier"))
        plan = dr.plan_for(
            _work_row(preferred_models=[], max_cost_tier=None),
            cause,
            default_branch="deploy/integrate-20261017",
            roster=[GPT_OSS],
            health=lambda _r: True,
            capped=set(),
        )
        self.assertIsNotNone(plan)
        self.assertEqual(plan.changes["preferred_models"]["after"], [LAUNCH])

    def test_an_entry_without_roles_or_model_id_keeps_its_route_id(self):
        bare = {"id": "bare-route", "model_id": "", "roles": []}
        captured = {}

        def _capture(spec):
            captured.update(spec)
            return 201, {"id": "child-1"}

        with mock.patch.object(doctor, "submit_job_spec", _capture):
            doctor._review_queue_submit(
                _work_row(), {"author": "qwen38", "author_family": "qwen"}, [bare], now=time.time()
            )
        self.assertEqual(captured.get("preferred_models"), ["bare-route"])

    def test_no_pin_escapes_the_fleet_config_route_list(self):
        served = {routes_mod.route_from_roster(entry).launch for entry in load_roster()}
        if not served:
            self.skipTest("no fleet config route list on this host")
        self.assertNotIn(WRONG, served)  # the bug shape is not a served name
        self.assertIn(LAUNCH, served)
        pins = []
        captured = {}

        def _capture(spec):
            captured.update(spec)
            return 201, {"id": "child-1"}

        with mock.patch.object(doctor, "submit_job_spec", _capture):
            doctor._review_queue_submit(
                _work_row(), {"author": "qwen38", "author_family": "qwen"}, [GPT_OSS], now=time.time()
            )
        pins += list(captured.get("preferred_models") or [])
        for pick in ({"model": WRONG, "route": GPT_OSS},):
            pins += list(dr.grind_spec(_work_row(), {"blocking": [{"severity": "major", "location": "hive/x.py", "title": "a bug"}], "head": "hv/the-thing"}, 1, pick)["preferred_models"])
            pins += list(dr.continuation_spec(_work_row(), {"blocking": [{"severity": "major", "location": "hive/x.py", "title": "a bug"}], "head": "hv/the-thing"}, 1, pick)["preferred_models"])
        cause = dr.Cause(dr.UNAVAILABLE_MODEL, "route is down", ("preferred_models", "max_cost_tier"))
        plan = dr.plan_for(
            _work_row(preferred_models=[]),
            cause,
            default_branch="deploy/integrate-20261017",
            roster=[GPT_OSS],
            health=lambda _r: True,
            capped=set(),
        )
        pins += list(plan.changes["preferred_models"]["after"])
        for pin in pins:
            self.assertIn(pin, served, f"pin {pin!r} is not served by any worker zoder route")


if __name__ == "__main__":
    unittest.main()
