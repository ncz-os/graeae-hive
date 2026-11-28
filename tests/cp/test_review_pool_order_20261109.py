"""The review pool serves the local routes first, then the API rungs (2026-11-09 18:12Z).

Operator: "fix the local review routes before sending out to API rungs. GPT-OSS,
then gemma, then qwen, THEN APIs" -- the pre-18:12Z ladder (MiniMax/Muse first)
is superseded. A review pins the best pool member with headroom and a queued
child older than 15 min on a saturated route is re-routed
(``runner.reroute_stuck_reviews``, 2026-11-06).

Also 18:00Z item 1: qwen38 is a rung ONLY while its engine has room after
authoring (engine running+waiting below the limit), and a route's in-flight
count must match EVERY spelling a pin may use -- the worker's zoder role name
(``cerberus-reviewer``) or the model id (``gpt-oss-20b``). The runner counted
model spellings only, so launch-aliased routes read 0 in flight and never
looked saturated ("queued but idle slots" all day).
"""

import pytest

from hive.cp import reviewer, runner
from hive.cp.routes import Route, in_flight_for, pin_names

NOW = 1_700_000_000.0

#: A family no rung in the ladder belongs to, so nothing is family-blocked.
AUTHORS = ["solar-17b"]


class _Bus:
    jobs_ok = True

    def __init__(self, jobs):
        self.jobs = jobs


def _uuid7(ts):
    ms = f"{int(ts * 1000):012x}"
    return f"{ms[:8]}-{ms[8:12]}-7000-8000-000000000001"


def _child(age_s, **over):
    job = {
        "id": _uuid7(NOW - age_s),
        "kind": "review:build:zeroclaw",
        "status": "queued",
        "repo": "mnemos",
        "parent_job_id": "p1",
        "preferred_models": ["gpt-oss-20b"],
    }
    job.update(over)
    return job


@pytest.fixture(autouse=True)
def _reviewable(monkeypatch):
    monkeypatch.setattr(reviewer.review_queue, "_reviewable", lambda entry, repo=None, author_routes=None: True)


def _rungs():
    return [
        Route(id="r-oss", model="gpt-oss-20b", family="openai", concurrency=4),
        Route(id="r-gemma", model="gemma4-31b", family="google", concurrency=4),
        Route(id="r-qwen", model="qwen38", family="alibaba", concurrency=4),
        Route(id="r-mm", model="MiniMax-M3", family="minimax", concurrency=4),
        Route(id="r-muse", model="muse-spark-1.3-contributor", family="meta", concurrency=4),
        Route(id="r-mimo", model="mimo-v2.6-pro", family="mimo", concurrency=4),
        Route(id="r-ds", model="deepseek-flash", family="deepseek", concurrency=4),
        Route(id="r-rest", model="stepfun-3.5", family="stepfun", concurrency=4),
    ]


def test_the_pool_ladder_is_local_first_and_the_api_rungs_follow():
    order = [r.id for r in reviewer.candidate_routes(_rungs(), authors=AUTHORS, now=NOW)]
    assert order == ["r-oss", "r-gemma", "r-qwen", "r-mm", "r-muse", "r-mimo", "r-ds", "r-rest"]


def test_a_saturated_rung_yields_to_the_next_pool_member():
    routes = [
        Route(id=r.id, model=r.model, family=r.family, concurrency=r.concurrency, in_flight=r.concurrency)
        if r.id == "r-oss"
        else r
        for r in _rungs()
    ]
    assert reviewer.pick_route(routes, authors=AUTHORS, now=NOW).id == "r-gemma"


def test_qwen_is_a_rung_only_while_its_engine_has_room():
    qwen = [r for r in _rungs() if r.id == "r-qwen"]
    assert reviewer.pick_route(qwen, authors=AUTHORS, now=NOW, engine_ok=True).id == "r-qwen"
    assert reviewer.pick_route(qwen, authors=AUTHORS, now=NOW, engine_ok=False) is None
    first_two = [r for r in _rungs() if r.id in ("r-oss", "r-qwen")]
    assert reviewer.pick_route(first_two, authors=AUTHORS, now=NOW, engine_ok=False).id == "r-oss"


def test_the_in_flight_count_matches_every_pin_spelling():
    # the loop pins the served launch name while the route's model is another id
    assert pin_names("gpt-oss-20b", "cerberus-reviewer") == ("cerberus-reviewer", "gpt-oss-20b")
    assert pin_names("deepseek-flash", None) == ("deepseek-flash",)
    route = Route(id="r-oss", model="gpt-oss-20b", family="openai", launch="cerberus-reviewer", concurrency=12)
    counts = {"cerberus-reviewer": 5, "gpt-oss-20b": 2, "other-route": 9}
    assert in_flight_for(route, counts) == 7


def test_saturation_is_seen_across_the_pin_spellings():
    # child pinned to the launch name; age 240 s is past the soft reroute window
    # (180 s) but under the 15 min hard window, so the route must be RECOGNISED
    # as saturated for the decision to fire
    routes = [
        Route(
            id="r-oss",
            model="gpt-oss-20b",
            family="openai",
            launch="cerberus-reviewer",
            concurrency=8,
            in_flight=8,
        ),
        Route(id="r-mm", model="MiniMax-M3", family="minimax", concurrency=4),
    ]
    (d,) = runner.reroute_stuck_reviews(
        _Bus([_child(240, preferred_models=["cerberus-reviewer"])]),
        [{"job_id": "p1", "claimed_model": "qwen38"}],
        routes,
        now=NOW,
    )
    assert d["action"] == "reroute_review"
    assert d["inputs"]["from_model"] == "cerberus-reviewer"
    assert d["inputs"]["route"] == "r-mm"
