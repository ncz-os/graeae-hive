"""Critical-tier rows must not deadlock between the reviewer quorum and the merge gate (2026-11-11 12:12Z).

prod fab1070b: a CRITICAL row (floors review 0.80, reviews 2, top 0.85; 162-470 files
changed) carrying one deepseek-flash approve (0.864) at the exact delivered head never
merged and never asked for the second review -- the two sides of the gate disagreed:

* the merge gate (``runner._merge_approvals_meet``) fed ONE reviewer model (the newest
  review child's) to ``review_policy.approvals_meet``, which could never see "two
  reviews", so the row stood refused as ``advisory_approve_needs_strong_review`` for ever;
* the reviewer quorum called a single strong approve met and marked the row merge_ready,
  so the loop never asked the second review either.

One rule on both sides now (the 12:12Z spec): the backfill records the exact-head
approving models of ALL review children (``approve_models_at_head``), the merge gate
reads that list, and ``reviewer.quorum`` with a tier decides with ``approvals_meet``.
A quorum short of the tier's reviews falls into the existing weak-approval flow, which
asks a SECOND non-author family at or above the floor (the families that already
approved are excluded).  Unscored approvers, and every quorum without a tier, keep
today's behaviour.

Tests (the spec): a critical row with one strong approve asks for a second family; with
two strong distinct families it merges; a heavy row with one strong approve merges as
today.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from hive import review_policy
from hive.cp import reviewer, runner
from hive.cp import routes as cp_routes

HEAD = "a" * 40
OLD = "b" * 40
NOW = 1_700_000_000.0

#: deepseek-flash (0.864) is the strong approver, nemotron (0.80) the second family at
#: the critical review floor, qwen38 the author's own model (0.763: below the floor and
#: the author's family, so it never counts on either side).
STRENGTH = {
    "schema_version": 1,
    "aliases": {},
    "models": {
        "deepseek-flash": {"score": 0.864},
        "nemotron-3-ultra-550b-a55b": {"score": 0.80},
        "qwen38": {"score": 0.763},
        # 2026-11-12: the reviewer loop asks a held row only a reviewer whose approve can complete its tier, and an
        # unscored route never can (approvals_meet skips it), so the second family here carries a score
        "gemma4-31b": {"score": 0.80},
    },
}

ROSTER = [
    {
        "id": "r-openai",
        "model_id": "gpt-oss-20b",
        "family": "openai",
        "location": "local",
        "provider_id": "local",
        "concurrency": 8,
        "flags": {"priority": 0},
    },
    {
        "id": "r-deepseek",
        "model_id": "deepseek-flash",
        "family": "deepseek",
        "location": "provider",
        "provider_id": "deepseek",
        "concurrency": 2,
        "flags": {"priority": 0},
    },
    {
        "id": "r-google",
        "model_id": "gemma4-31b",
        "family": "google",
        "location": "local",
        "provider_id": "local",
        "concurrency": 2,
        "flags": {"priority": 0},
    },
]


@pytest.fixture
def strength(tmp_path, monkeypatch):
    path = Path(tmp_path) / "model-strength.json"
    path.write_text(json.dumps(STRENGTH))
    monkeypatch.setenv("HIVE_MODEL_STRENGTH", str(path))
    return path


def _prices(model: str):
    return {"gpt-oss-20b": (0.0, 0.0), "deepseek-flash": (0.14, 0.28), "gemma4-31b": (0.0, 0.0)}.get(model)


def _routes():
    return cp_routes.routes_from_roster(ROSTER, price_for=_prices)


def _verdict(family, model="", word="approve", head=HEAD):
    return reviewer.Verdict(family=family, verdict=word, head_sha=head, reviewer=model)


# ── the reviewer side: quorum and head_decision ─────────────────────────────


def test_a_critical_row_with_one_strong_approve_asks_for_a_second_family(strength):
    verdicts = [_verdict("deepseek", model="deepseek-flash")]
    out = reviewer.quorum(verdicts, HEAD, tier=review_policy.CRITICAL)
    assert not out.met and out.weak_approvals == 1
    head = reviewer.head_decision(HEAD, verdicts, tier=review_policy.CRITICAL)
    assert head.action == reviewer.ACT_SUBMIT_REVIEW
    assert head.reason == reviewer.REASON_WEAK_APPROVAL


def test_two_strong_distinct_families_meet_a_critical_row(strength):
    verdicts = [
        _verdict("deepseek", model="deepseek-flash"),
        _verdict("nvidia", model="nemotron-3-ultra-550b-a55b"),
    ]
    assert reviewer.quorum(verdicts, HEAD, tier=review_policy.CRITICAL).met
    head = reviewer.head_decision(HEAD, verdicts, tier=review_policy.CRITICAL)
    assert head.action == reviewer.ACT_MERGE_READY


def test_a_heavy_row_with_one_strong_approve_merges_as_today(strength):
    verdicts = [_verdict("deepseek", model="deepseek-flash")]
    assert reviewer.quorum(verdicts, HEAD, tier=review_policy.HEAVY).met
    head = reviewer.head_decision(HEAD, verdicts, tier=review_policy.HEAVY)
    assert head.action == reviewer.ACT_MERGE_READY


def test_unscored_approvers_keep_todays_completion_behaviour(strength):
    # a model the snapshot has no score for proves no floor: the old rules stand (one
    # strong-family approve is quorum), and the merge gate still defers such a row to
    # its state exactly as before
    assert reviewer.quorum([_verdict("deepseek", model="unscored-local-route")], HEAD, tier=review_policy.CRITICAL).met
    assert runner._merge_approvals_meet({"complexity": "critical", "review_model": "unscored-local-route"})
    assert runner._merge_approvals_meet(
        {"complexity": "critical", "approve_models_at_head": ["unscored-local-route", "unscored-other"]}
    )


def test_a_quorum_without_a_tier_is_unchanged():
    assert reviewer.quorum([_verdict("deepseek")], HEAD).met
    assert reviewer.quorum([_verdict("google"), _verdict("alibaba")], HEAD).basis == reviewer.QUORUM_TWO_INDEPENDENT
    weak = reviewer.quorum([_verdict("google")], HEAD)
    assert not weak.met and weak.weak_approvals == 1


# ── the merge-gate side ─────────────────────────────────────────────────────


def test_the_merge_gate_reads_every_exact_head_approving_model(strength):
    critical = {"complexity": "critical", "author_model": "qwen38"}
    # two families at the floor, one at the top floor: the CRITICAL row completes
    assert runner._merge_approvals_meet(
        {**critical, "approve_models_at_head": ["deepseek-flash", "nemotron-3-ultra-550b-a55b"]}
    )
    # one strong approve alone can never meet "reviews 2" (the 12:12Z deadlock)
    assert not runner._merge_approvals_meet({**critical, "approve_models_at_head": ["deepseek-flash"]})
    # rows predating the fact fall back to the single review_model (the 05:30Z rule unchanged)
    assert not runner._merge_approvals_meet({**critical, "review_model": "deepseek-flash"})
    # a HEAVY row needs one review at or above its floor: merges with one strong approve as today
    assert runner._merge_approvals_meet(
        {"complexity": "heavy", "author_model": "qwen38", "approve_models_at_head": ["deepseek-flash"]}
    )
    # the author's own model never counts: the second family is missing
    assert not runner._merge_approvals_meet({**critical, "approve_models_at_head": ["deepseek-flash", "qwen38"]})


def test_the_backfill_fact_names_every_review_child_that_approved_the_judged_head(strength):
    parent = {"id": "01p", "result": {"head_sha": HEAD}}

    def _child(model, word="approve", head=HEAD):
        return {
            "id": f"01c-{model}-{head[:4]}",
            "kind": "review:build:test",
            "parent_job_id": "01p",
            "result": {"verdict": {"verdict": word, "head": head, "model": model}},
        }

    children = [
        _child("deepseek-flash"),
        _child("nemotron-3-ultra-550b-a55b"),
        _child("gpt-oss-20b", head=OLD),  # approved a stale head: not this one
        _child("qwen38", word="request_changes"),  # a refusal is not an approve
        _child("deepseek-flash"),  # the same model twice is one entry
    ]
    assert runner.approve_models_at_head(parent, children, head=HEAD) == [
        "deepseek-flash",
        "nemotron-3-ultra-550b-a55b",
    ]
    # nothing is proven at a head no one named
    assert runner.approve_models_at_head(parent, children, head="") == []


def test_an_approve_that_names_no_head_is_not_counted(strength):
    """Review 2026-11-11: a child whose verdict names no head must not inflate the quorum."""
    parent = {"id": "01p", "result": {"head_sha": HEAD}}
    headless = {
        "id": "01c-headless",
        "kind": "review:build:test",
        "parent_job_id": "01p",
        "result": {"verdict": {"verdict": "approve", "model": "nemotron-3-ultra-550b-a55b"}},
    }
    named = {
        "id": "01c-named",
        "kind": "review:build:test",
        "parent_job_id": "01p",
        "result": {"verdict": {"verdict": "approve", "head": HEAD, "model": "deepseek-flash"}},
    }
    assert runner.approve_models_at_head(parent, [headless, named], head=HEAD) == ["deepseek-flash"]


# ── the ask: a second non-author family, never the one that approved ────────


def test_the_second_review_is_asked_of_a_family_that_has_not_approved(strength):
    row = reviewer.ReviewRow(
        job_id="01a1c9d9-3556",
        delivered_head=HEAD,
        authors=["qwen38"],
        head_branch="hv/x",
        repo="graeae-hive",
        verdicts=[_verdict("deepseek", model="deepseek-flash")],
        tier=review_policy.CRITICAL,
    )
    decision = reviewer.ReviewerLoop(mode="off").decide(row, _routes(), now=NOW)
    assert decision.action == reviewer.ACT_SUBMIT_REVIEW
    assert decision.inputs["second_family_for"] == ["deepseek"]
    assert decision.inputs["route_family"] != "deepseek"
    assert decision.inputs["route_family"] == "google"
