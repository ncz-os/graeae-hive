"""A family that already answered at the CURRENT head is not asked again (2026-11-14).

Live 2026-11-14: rows sat 24 reviews deep with 14-22 DONE children -- deepseek-flash alone answered
request_changes/comment at one head again and again -- because the pick only avoided routes whose review DIED.
A review child that finished with a verdict of its own at the head is that family's answer for the head; asking
the same family again cannot add a distinct verdict.  The route filter still never empties the pool.
"""

from __future__ import annotations

from hive.cp import review_timers as rt
from hive.cp.routes import Route

NOW = 1_794_071_247.0
HEAD = "2c0b4d03fd775eebf5788cb0dea155a514da2fc3"
OLD = "9" * 40
CFG = rt.Config(head_attempts=0, refused_max_s=0.0)


def _done(job_id, model, word, head=HEAD, reviewed=None):
    result = {
        "reviewer": {"model": model, "models": [model], "verdict": word},
        "head_sha": reviewed or head,
        "remote_sha": reviewed or head,
        "remote_verified": True,
    }
    return {
        "id": job_id,
        "kind": "review:build:zeroclaw",
        "status": "done",
        "parent_job_id": "P1",
        "claimed_by": "urn:agent:zeroclaw:achilles:abc",
        "claimed_model": model,
        "description": f"READ-ONLY review. Review branch hv/x at HEAD {head} against base main.",
        "result": result,
    }


def _parent():
    return {
        "id": "P1",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/x",
        "result": {"head_sha": HEAD, "review_state": {"state": "awaiting_review", "tried": [{"at": NOW - 600}]}},
    }


ROUTES = [
    Route(id="deepseek-flash", model="deepseek-flash", family="deepseek"),
    Route(id="tokenlab-deepseek-v41", model="DeepSeek-V4.1-Flash", family="deepseek"),
    Route(id="gemini-4-argon", model="gemini-4-argon", family="google"),
    Route(id="muse-wonder-1.0", model="muse-wonder-1.0", family="meta"),
]


def _kept(children):
    timers = rt.parent_timers(_parent(), children, now=NOW, cfg=CFG)
    return timers, [r.id for r in rt.avoid_answered_families(rt.avoid_routes(ROUTES, timers, {}), timers)]


def test_a_family_with_a_done_verdict_at_the_head_is_avoided_by_family_not_only_by_model():
    timers, kept = _kept([_done("c1", "deepseek-flash", "request_changes")])
    assert timers.avoid_families == frozenset({"deepseek"})
    assert kept == ["gemini-4-argon", "muse-wonder-1.0"]


def test_a_comment_or_approve_is_an_answer_too():
    _timers, kept = _kept([_done("c1", "gemini-4-argon", "comment"), _done("c2", "deepseek-flash", "approve")])
    assert kept == ["muse-wonder-1.0"]


def test_a_verdict_for_an_older_head_is_not_an_answer_for_this_one():
    timers, kept = _kept([_done("c1", "deepseek-flash", "request_changes", head=OLD)])
    assert timers.avoid_families == frozenset()
    assert len(kept) == 4


def test_a_done_child_with_no_verdict_is_not_an_answer():
    child = _done("c1", "deepseek-flash", "request_changes")
    child["result"] = {"head_sha": HEAD}
    timers, kept = _kept([child])
    assert timers.avoid_families == frozenset() and len(kept) == 4


def test_the_pool_is_never_emptied_when_every_family_answered():
    children = [
        _done("c1", "deepseek-flash", "comment"),
        _done("c2", "gemini-4-argon", "comment"),
        _done("c3", "muse-wonder-1.0", "comment"),
    ]
    _timers, kept = _kept(children)
    assert kept == [r.id for r in ROUTES]


def test_the_evidence_names_the_answered_families():
    timers, _kept_ids = _kept([_done("c1", "deepseek-flash", "request_changes")])
    assert timers.evidence()["answered_families"] == ["deepseek"]


def test_the_answered_family_is_kept_in_the_dead_route_filter():
    timers, _ = _kept([_done("c1", "deepseek-flash", "request_changes")])
    assert len(rt.avoid_routes(ROUTES, timers, {})) == 4
