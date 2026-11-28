"""Reviewer loop (WORK-BREAKDOWN rank 9): route pick, quorum, head match, loop contract."""

from __future__ import annotations

import json
import sqlite3
import subprocess
from dataclasses import replace

import pytest

from hive.cp import reviewer
from hive.cp import routes as cp_routes
from hive.cp.lifecycle import create_schema as create_lifecycle_schema

NOW = 1_700_000_000.0
HEAD = "a" * 40
OLD = "b" * 40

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
    {
        "id": "r-anthropic",
        "model_id": "claude-x",
        "family": "anthropic",
        "location": "provider",
        "provider_id": "anthropic",
        "concurrency": 9,
        "flags": {"priority": 0},
    },
]


def _prices(model: str):
    return {"gpt-oss-20b": (0.0, 0.0), "deepseek-flash": (0.14, 0.28), "gemma4-31b": (0.0, 0.0)}.get(model)


def _routes():
    return cp_routes.routes_from_roster(ROSTER, price_for=_prices)


def _verdict(family, word="approve", head=HEAD, **extra):
    return reviewer.Verdict(family=family, verdict=word, head_sha=head, **extra)


def _row(**kw):
    base = dict(job_id="01a1beef", delivered_head=HEAD, authors=["qwen38"], head_branch="hv/x", repo="graeae-hive")
    base.update(kw)
    return reviewer.ReviewRow(**base)


# ---- family exclusion -------------------------------------------------------


def test_author_family_and_co_authors_are_excluded_from_the_pick():
    routes = _routes()
    picked = reviewer.candidate_routes(routes, authors=["gpt-oss-20b"], now=NOW)
    assert "r-openai" not in {r.id for r in picked}
    picked = reviewer.candidate_routes(routes, authors=["gpt-oss-20b", "deepseek-flash"], now=NOW)
    assert {r.id for r in picked} == {"r-google"}


def test_anthropic_never_reviews_whatever_the_roster_says():
    assert "r-anthropic" not in {r.id for r in reviewer.candidate_routes(_routes(), authors=["qwen38"], now=NOW)}


def test_no_author_means_no_cross_family_guarantee_so_nothing_is_picked():
    assert reviewer.pick_route(_routes(), authors=[], now=NOW) is None


def test_pick_escalates_local_first_then_the_apis():
    routes = _routes()
    picked = reviewer.pick_route(routes, authors=["qwen38"], now=NOW)
    assert picked.id == "r-openai", "gpt-oss first (operator 2026-11-09: local first, then APIs)"
    busy = [cp_routes.with_in_flight(r, 8) if r.id == "r-openai" else r for r in routes]
    picked = reviewer.pick_route(busy, authors=["qwen38"], now=NOW)
    assert picked.id == "r-google", "a saturated gpt-oss yields to gemma4-31b, still local"
    busier = [cp_routes.with_in_flight(r, 2) if r.id == "r-google" else r for r in busy]
    picked = reviewer.pick_route(busier, authors=["qwen38"], now=NOW)
    assert picked.id == "r-deepseek", "only when every local route is full does a review escalate to an API"


# ---- burned and saturated routes --------------------------------------------


def test_a_burned_route_is_never_picked_until_its_window_ends():
    routes = _routes()
    burned = [
        cp_routes.apply_signal(r, 402, "insufficient credit", now=NOW) if r.id == "r-openai" else r for r in routes
    ]
    picked = reviewer.pick_route(burned, authors=["qwen38"], now=NOW)
    assert picked.id != "r-openai"
    later = max(r.burned_until or 0 for r in burned) + 1
    assert reviewer.pick_route(burned, authors=["qwen38"], now=later).id == "r-openai"  # local first again


def test_a_saturated_route_is_skipped_for_the_window():
    routes = _routes()
    saturated = [cp_routes.apply_signal(r, 429, "", now=NOW) if r.id == "r-openai" else r for r in routes]
    assert reviewer.pick_route(saturated, authors=["qwen38"], now=NOW).id != "r-openai"


# ---- reviewer unavailable ---------------------------------------------------


def test_five_rate_limits_move_ten_queued_reviews_off_the_route():
    routes = [cp_routes.route_from_roster(entry) for entry in ROSTER if entry["id"] in ("r-openai", "r-deepseek")]
    outcomes = [cp_routes.ReviewOutcome("gpt-oss-20b", NOW - 60 * i, ok=False, rate_limited=True) for i in range(5)]
    opened = cp_routes.route_circuit(outcomes, NOW)
    guarded = [replace(route, saturated_until=opened.get(route.model, 0.0)) for route in routes]
    picked = [reviewer.pick_route(guarded, authors=["qwen38"], now=NOW) for _ in range(10)]
    assert picked and all(route is not None and route.id == "r-deepseek" for route in picked)


def test_an_opt_in_route_is_never_part_of_the_default_pick():
    routes = [
        cp_routes.Route(id="muse", model="muse-spark-1.3-contributor", family="meta", flags={"opt_in": True}),
        cp_routes.Route(id="deepseek", model="deepseek-flash", family="deepseek"),
    ]
    assert reviewer.pick_route(routes, authors=["qwen38"], now=NOW).id == "deepseek"


def test_a_decision_names_both_the_ledger_id_and_the_served_launch():
    local_full = [cp_routes.with_in_flight(r, r.concurrency) if r.location == "local" else r for r in _routes()]
    decision = reviewer.ReviewerLoop().decide(_row(), local_full, now=NOW)
    assert decision.inputs["route"] == "r-deepseek"
    assert decision.inputs["route_launch"] == "deepseek-flash"


def test_reviewer_unavailable_when_every_non_author_route_is_burned_or_saturated():
    routes = [
        cp_routes.apply_signal(r, 429, "exceeded your current quota", now=NOW) if r.id != "r-openai" else r
        for r in _routes()
    ]
    assert reviewer.pick_route(routes, authors=["gpt-oss-20b"], now=NOW) is None


def test_a_reviewer_that_could_not_answer_never_counts_as_an_approve():
    for failure in sorted(reviewer.REVIEWER_FAILURE_KINDS):
        verdict = _verdict("deepseek", word="approve", failure=failure)
        assert not verdict.is_approve_of(HEAD), failure
        assert not reviewer.quorum([verdict], HEAD).met
    for word in ("review_busy", "", "LGTM", "prose"):
        assert not reviewer.quorum([_verdict("deepseek", word=word)], HEAD).met


def test_verdict_from_worker_evidence_marks_failures_as_unavailable():
    evidence = {"reviewers": [{"model": "deepseek-flash", "verdict": "approve"}], "head_sha": HEAD}
    verdicts = reviewer.verdicts_from_evidence(evidence)
    assert len(verdicts) == 1 and verdicts[0].family == "deepseek" and verdicts[0].is_approve_of(HEAD)
    busy = {
        "reviewers": [{"model": "deepseek-flash", "verdict": "approve"}],
        "head_sha": HEAD,
        "failure": "review_http_503",
    }
    assert not reviewer.verdicts_from_evidence(busy)[0].is_approve_of(HEAD)
    assert reviewer.verdicts_from_evidence({"http_status": 503, "reviewers": [{"model": "x"}]}) == []
    assert reviewer.verdicts_from_evidence({"reviewers": []}) == []


# ---- quorum -----------------------------------------------------------------


def test_one_strong_approve_of_the_exact_head_is_quorum():
    out = reviewer.quorum([_verdict("deepseek")], HEAD)
    assert out.met and out.basis == reviewer.QUORUM_STRONG


def test_two_independent_weak_approves_are_quorum_but_the_same_family_twice_is_not():
    assert reviewer.quorum([_verdict("google"), _verdict("alibaba")], HEAD).basis == reviewer.QUORUM_TWO_INDEPENDENT
    weak = reviewer.quorum([_verdict("google"), _verdict("google", reviewer="other-route")], HEAD)
    assert not weak.met and weak.basis is None
    assert weak.weak_approvals == 1


def test_an_approve_of_another_head_does_not_count_and_a_request_changes_blocks():
    assert not reviewer.quorum([_verdict("deepseek", head=OLD)], HEAD).met
    out = reviewer.quorum([_verdict("deepseek"), _verdict("google", word="request-changes")], HEAD)
    assert not out.met and out.changes_requested


def test_quorum_strong_families_are_the_documented_ones():
    assert {"deepseek", "openai", "meta"} <= reviewer.STRONG_FAMILIES
    assert "anthropic" not in reviewer.STRONG_FAMILIES


# ---- head match: carry vs redo ----------------------------------------------


def test_delta_classes():
    assert reviewer.delta_class([]) == reviewer.DELTA_EXACT
    assert reviewer.delta_class(None) == reviewer.DELTA_UNKNOWN
    assert reviewer.delta_class(["REVIEW_VERDICT_x.json"]) == reviewer.DELTA_VERDICT_ONLY
    assert reviewer.delta_class(["docs/API.md", "README.md"]) == reviewer.DELTA_DOC_ONLY
    assert reviewer.delta_class(["tests/cp/test_x.py", "test_y.py"]) == reviewer.DELTA_TEST_ONLY
    assert reviewer.delta_class(["docs/API.md", "tests/test_x.py"]) == reviewer.DELTA_DOC_AND_TEST
    assert reviewer.delta_class(["docs/API.md", "hive/cp/routes.py"]) == reviewer.DELTA_CODE
    assert reviewer.delta_class(["src/notes.md.py"]) == reviewer.DELTA_CODE
    assert reviewer.delta_class(["tests/fixtures/payload.json"]) == reviewer.DELTA_TEST_ONLY
    assert reviewer.delta_class([".github/workflows/ci.yml"]) == reviewer.DELTA_CODE


def test_stale_head_with_a_doc_only_delta_carries_the_verdict():
    out = reviewer.head_decision(HEAD, [_verdict("deepseek", head=OLD)], delta_files=["docs/x.md"])
    assert out.action == reviewer.ACT_CARRY_VERDICT
    assert out.verdict_head == OLD and out.delta == reviewer.DELTA_DOC_ONLY


def test_stale_head_with_a_test_only_delta_carries_the_verdict():
    out = reviewer.head_decision(
        HEAD, [_verdict("google", head=OLD), _verdict("alibaba", head=OLD)], delta_files=["tests/test_x.py"]
    )
    assert out.action == reviewer.ACT_CARRY_VERDICT


def test_stale_head_with_a_code_delta_is_a_delta_review_never_a_full_redo():
    out = reviewer.head_decision(HEAD, [_verdict("deepseek", head=OLD)], delta_files=["hive/x.py", "docs/x.md"])
    assert out.action == reviewer.ACT_DELTA_REVIEW
    assert out.verdict_head == OLD


def test_stale_head_with_an_unproven_delta_is_a_full_review():
    out = reviewer.head_decision(HEAD, [_verdict("deepseek", head=OLD)], delta_files=None)
    assert out.action == reviewer.ACT_SUBMIT_REVIEW
    assert "not proven" in out.reason


def test_exact_head_quorum_is_merge_ready_and_weak_approval_asks_for_a_second_reviewer():
    assert reviewer.head_decision(HEAD, [_verdict("deepseek")]).action == reviewer.ACT_MERGE_READY
    weak = reviewer.head_decision(HEAD, [_verdict("google")])
    assert weak.action == reviewer.ACT_SUBMIT_REVIEW and weak.reason == reviewer.REASON_WEAK_APPROVAL
    none = reviewer.head_decision(HEAD, [])
    assert none.action == reviewer.ACT_SUBMIT_REVIEW and none.reason == reviewer.REASON_NO_VERDICT


def test_changes_requested_on_the_exact_head_is_reported_as_such():
    out = reviewer.head_decision(HEAD, [_verdict("deepseek", word="request_changes")])
    assert out.action == reviewer.ACT_CHANGES_REQUESTED


def test_delta_from_git_reads_the_changed_files_between_two_commits(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    env = {
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@example.invalid",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@example.invalid",
    }

    def git(*args):
        return subprocess.run(
            ["git", "-C", str(repo), *args],
            check=True,
            capture_output=True,
            text=True,
            env={**env, "PATH": "/usr/bin:/bin"},
        ).stdout.strip()

    git("init", "-q")
    (repo / "code.py").write_text("x = 1\n")
    git("add", "."), git("commit", "-q", "-m", "one")
    first = git("rev-parse", "HEAD")
    (repo / "README.md").write_text("doc\n")
    git("add", "."), git("commit", "-q", "-m", "two")
    second = git("rev-parse", "HEAD")
    assert reviewer.delta_from_git(str(repo), first, second) == ["README.md"]
    assert reviewer.delta_from_git(str(repo), first, "0" * 40) is None


# ---- the loop contract: mode and act() ---------------------------------------


def test_mode_defaults_off_and_only_the_three_spellings_are_accepted():
    assert reviewer.loop_mode(env={}) == "off"
    assert reviewer.loop_mode(env={reviewer.MODE_ENV: "live"}) == "live"
    assert reviewer.loop_mode(env={reviewer.MODE_ENV: "DRY_RUN"}) == "dry_run"
    assert reviewer.loop_mode(env={reviewer.MODE_ENV: "on"}) == "off"
    assert reviewer.ReviewerLoop(env={}).mode == "off"
    with pytest.raises(ValueError):
        reviewer.ReviewerLoop(mode="sometimes")


def test_off_mode_decides_but_acts_on_nothing(loop_runner):
    submitted = []
    recorded = []
    loop = reviewer.ReviewerLoop(mode="off", submit=submitted.append, recorder=recorded.append)
    runner = loop_runner(loop)
    decisions = runner.tick([_row()], _routes(), now=NOW)
    assert decisions[0].action == reviewer.ACT_SUBMIT_REVIEW
    assert submitted == [] and recorded == []
    assert runner.recorded[0][1] == {"skipped": "off"}


def test_dry_run_records_the_decision_and_changes_nothing(loop_runner):
    submitted = []
    recorded = []
    loop = reviewer.ReviewerLoop(mode="dry_run", submit=submitted.append, recorder=recorded.append)
    loop_runner(loop).tick([_row()], _routes(), now=NOW)
    assert submitted == []
    assert len(recorded) == 1
    decision = recorded[0]
    assert decision.mode == "dry_run" and decision.loop == "reviewer"
    assert decision.inputs["route"] == "r-openai"
    assert decision.outcome == {"dry_run": True}


def test_live_mode_submits_through_the_injected_action_and_records_the_outcome(loop_runner):
    submitted = []
    recorded = []
    loop = reviewer.ReviewerLoop(
        mode="live", submit=lambda d: submitted.append(d) or {"review_job": "rv-1"}, recorder=recorded.append
    )
    loop_runner(loop).tick([_row()], _routes(), now=NOW)
    assert len(submitted) == 1 and submitted[0].action == reviewer.ACT_SUBMIT_REVIEW
    assert recorded[0].outcome == {"review_job": "rv-1"}


def test_live_mode_without_a_submit_action_records_a_refusal_instead_of_raising(loop_runner):
    recorded = []
    loop = reviewer.ReviewerLoop(mode="live", recorder=recorded.append)
    loop_runner(loop).tick([_row()], _routes(), now=NOW)
    assert recorded[0].outcome == {"refused": "no submit action configured"}


def test_reviewer_unavailable_is_a_wait_decision_with_the_disposition_timeout(loop_runner):
    recorded = []
    routes = [cp_routes.apply_signal(r, 402, "insufficient credit", now=NOW) for r in _routes()]
    loop = reviewer.ReviewerLoop(mode="dry_run", recorder=recorded.append)
    decisions = loop_runner(loop).tick([_row()], routes, now=NOW)
    decision = decisions[0]
    assert decision.action == reviewer.ACT_WAIT
    assert decision.rule == reviewer.RULE_REVIEWER_UNAVAILABLE
    assert decision.inputs["escalate_after_min"] == reviewer.AWAITING_REVIEW_TIMEOUT_MIN
    assert decision.inputs["route"] is None


def test_carry_verdict_needs_no_route_and_is_automatic(loop_runner):
    recorded = []
    routes = [cp_routes.apply_signal(r, 402, "insufficient credit", now=NOW) for r in _routes()]
    loop = reviewer.ReviewerLoop(mode="dry_run", recorder=recorded.append)
    row = _row(verdicts=[_verdict("deepseek", head=OLD)], delta_files=["docs/x.md"])
    decision = loop_runner(loop).tick([row], routes, now=NOW)[0]
    assert decision.action == reviewer.ACT_CARRY_VERDICT and decision.tier == "automatic"


def test_changes_requested_runs_convergence(loop_runner):
    recorded = []
    loop = reviewer.ReviewerLoop(mode="dry_run", recorder=recorded.append)
    row = _row(
        verdicts=[_verdict("deepseek", word="request_changes")],
        review_rounds=2,
        findings=[{"severity": "high", "title": "unsafe"}],
        repo_owner="hive-owner",
    )
    decision = loop_runner(loop).tick([row], _routes(), now=NOW)[0]
    assert decision.action == reviewer.ACT_ASK_HUMAN
    assert decision.tier == "needs_approval"
    assert decision.inputs["human"] == "hive-owner"
    row = _row(
        verdicts=[_verdict("deepseek", word="request_changes")], review_rounds=1, findings=[{"severity": "high"}]
    )
    decision = loop_runner(loop).tick([row], _routes(), now=NOW)[0]
    assert decision.action == reviewer.ACT_FIX_ROUND and decision.inputs["branch"] == "hv/x"


def test_decisions_are_written_to_the_lifecycle_decisions_table(memory_db):
    create_lifecycle_schema(memory_db)
    loop = reviewer.ReviewerLoop(mode="dry_run", recorder=reviewer.sqlite_recorder(memory_db))
    loop.act(loop.decide(_row(), _routes(), now=NOW))
    rows = memory_db.execute("SELECT job_id, loop, rule, action, tier, mode, inputs_json FROM decisions").fetchall()
    assert len(rows) == 1
    job_id, loop_name, rule, action, tier, mode, inputs = rows[0]
    assert (job_id, loop_name, action, mode) == ("01a1beef", "reviewer", reviewer.ACT_SUBMIT_REVIEW, "dry_run")
    assert json.loads(inputs)["route"] == "r-openai"


def test_decide_is_pure_and_never_touches_the_ledger():
    routes = _routes()
    before = [r.as_dict() for r in routes]
    loop = reviewer.ReviewerLoop(mode="dry_run")
    loop.decide(_row(), routes, now=NOW)
    assert [r.as_dict() for r in routes] == before


def test_review_row_from_a_legacy_bus_job_row():
    job = {
        "id": "01a1cafe",
        "repo": "graeae-hive",
        "head_branch": "hv/legacy",
        "result": json.dumps(
            {
                "head_sha": HEAD,
                "author_model": "qwen38",
                "review_evidence": {"reviewers": [{"model": "deepseek-flash", "verdict": "approve"}], "head_sha": HEAD},
                "review_state": {"state": "awaiting_review", "author": "qwen38", "attempt": 1, "max_attempts": 3},
            }
        ),
    }
    row = reviewer.ReviewRow.from_job(job)
    assert row.job_id == "01a1cafe" and row.delivered_head == HEAD
    assert row.authors == ["qwen38"]
    assert row.verdicts and row.verdicts[0].family == "deepseek"
    assert reviewer.head_decision(row.delivered_head, row.verdicts).action == reviewer.ACT_MERGE_READY


def test_sqlite_recorder_requires_the_decisions_table():
    conn = sqlite3.connect(":memory:")
    with pytest.raises(sqlite3.OperationalError):
        reviewer.sqlite_recorder(conn)(reviewer.ReviewerLoop(mode="dry_run").decide(_row(), _routes(), now=NOW))


def test_a_zero_concurrency_route_is_never_picked_but_a_missing_one_means_one():
    """A route with concurrency 0 is never picked (operator 2026-11-06 used it to keep Codex off; since 2026-11-15 the
    codex-worker row carries 2, see test_codex_cap_20261115.py); a row with no concurrency at all means one."""
    from hive.cp import routes as cp_routes

    zero = cp_routes.route_from_roster(
        {"id": "codex-worker", "model_id": "gpt-6-luna", "family": "openai", "concurrency": 0}
    )
    assert zero.concurrency == 0
    assert zero.headroom(NOW) == 0
    missing = cp_routes.route_from_roster({"id": "x", "model_id": "m", "family": "f"})
    assert missing.concurrency == 1
