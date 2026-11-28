"""The review queue's route-health map had no production writer (2026-11-05).

``REVIEW_QUEUE_ROUTE_HEALTH`` is what ``_review_route_health()`` answers
``pick_reviewers`` with, and ``{}`` means "every route is healthy". Nothing in
the fleet wrote it (only tests monkeypatched it), so the cross-family review
queue kept picking routes that had nothing left to give.

Live evidence, 2026-11-05T09:0xZ, 13 ``needs-review`` rows parked in the review
queue with ``last_failure: review_empty`` and 5–9 tries each, e.g.
``01a1a995-a48d`` (tried cerberus-reviewer, muse-spark-1.3 ×2, MiniMax-M3 ×4,
nemotron-3-ultra ×2), ``01a1a9f9-*`` (seven rows, same shape). MiniMax-M3 appears
throughout, and the operator's own rule is that MiniMax is exhausted until
2026-11-06T00:01Z.

``HIVE_REVIEW_ROUTE_UNHEALTHY`` is the operator lever that makes the map live
without a code change per incident: a comma-separated list of route / model /
role ids the queue must not pick, read once at import. The ledger-driven map
(``hive/cp/routes.py`` ``burned_until`` / ``saturated_until``) is the real fix
and is filed as the next INBOX item.
"""

from __future__ import annotations

import os

from hive.workers import doctor


def test_nothing_is_down_by_default(monkeypatch):
    monkeypatch.delenv(doctor.REVIEW_ROUTE_UNHEALTHY_ENV, raising=False)
    assert doctor._review_route_health_from_env() == {}
    assert doctor._review_route_health_from_env("   ,  ,") == {}


def test_the_list_is_read_case_insensitively_and_trimmed():
    assert doctor._review_route_health_from_env(" MiniMax-M3 , nemotron-3-ultra ") == {
        "minimax-m3": False,
        "nemotron-3-ultra": False,
    }


def test_a_listed_route_is_not_healthy_and_an_unlisted_one_still_is(monkeypatch):
    monkeypatch.setattr(
        doctor,
        "REVIEW_QUEUE_ROUTE_HEALTH",
        doctor._review_route_health_from_env("minimax-m3,minimax-reviewer"),
    )
    healthy = doctor._review_route_health()
    assert healthy({"id": "minimax-m3", "model_id": "MiniMax-M3"}) is False
    # matched on the model id too, whatever the route id says
    assert healthy({"id": "some-route", "model_id": "MiniMax-M3"}) is False
    # a role id the route serves counts as well
    assert healthy({"id": "r2", "roles": ["minimax-reviewer"]}) is False
    # and anything else is untouched: an UNLISTED route is unknown, not down
    assert healthy({"id": "cerberus-reviewer", "model_id": "cerberus-reviewer"}) is True


def test_the_import_time_map_comes_from_the_environment(monkeypatch):
    monkeypatch.setenv(doctor.REVIEW_ROUTE_UNHEALTHY_ENV, "minimax-m3")
    assert doctor._review_route_health_from_env(os.environ[doctor.REVIEW_ROUTE_UNHEALTHY_ENV]) == {"minimax-m3": False}
    # the module-level map keeps whatever was set when the module was imported:
    # this pins the ONE reader, not a second code path
    assert isinstance(doctor.REVIEW_QUEUE_ROUTE_HEALTH, dict)
