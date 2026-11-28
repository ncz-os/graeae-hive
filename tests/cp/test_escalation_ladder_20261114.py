"""The escalation ladder (operator 2026-11-14): an SLA breach triggers the NEXT automatic remedy.

Row shapes are the lifecycle rows ``runner.lifecycle_rows`` hands a decide (the live 2026-11-14 stuck classes:
WAITING FOR REVIEW 42 rows / oldest 167 h, REVIEW AGAIN, FIX IN PROGRESS with 25 of 27 rows holding no fix child
and a ``done`` parent, READY TO MERGE blocked by needs_strong_review / conflict ...).

Pinned here: rung selection per class, the bounds (attempts, refusals, settle, per-tick / per-hour / per-repo
caps, one question per row), dry_run never acts or asks, lane B is never touched, the same row is not acted on
twice inside the cooldown, a restart (history from the decisions table) resumes the ladder, and the dashboard
fields. Mutant checks at the bottom prove the selection and budget tests fail when the code is broken.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
from collections import Counter

import pytest

from hive.cp import board_view, escalation, loops, runner

NOW = 1_800_000_000.0
H = 3600.0
HEAD = "a" * 40
OLD_HEAD = "b" * 40


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for name in (
        "HIVE_CP_ESCALATION",
        "HIVE_CP_ESCALATION_POLICY",
        "HIVE_CP_LIVE_EXCLUDE_REPOS",
        "HIVE_CP_LIVE_ACTIONS_ESCALATION",
        *escalation.CAP_ENVS.values(),
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HIVE_REVIEW_POLICY", "off")
    # the strength snapshot is data the fleet owns: the tests fix two scores
    import hive.review_policy as review_policy

    monkeypatch.setattr(
        review_policy, "strength", lambda model: {"deepseek-flash": 0.86, "gpt-oss-20b": 0.5}.get(str(model))
    )


def row(jid="01a1c000-0001", state="awaiting_review", age_h=4.0, **extra):
    base = {
        "job_id": jid,
        "state": state,
        "entered_at": NOW - age_h * H,
        "repo": "graeae-hive",
        "head_branch": f"hv/{jid[-4:]}",
        "target_branch": "deploy/integrate-20261017",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "claimed_model": "qwen3-coder-27b",
        "head_sha": HEAD,
        "delivered_head": HEAD,
        "review_rounds": 0,
        "review_child": "",
        "review_child_status": "",
        "review_verdict": "",
        "verdict_head": "",
        "review_model": "",
        "approve_models_at_head": [],
    }
    base.update(extra)
    return base


def picker(*routes):
    """A route pick that hands out ``routes`` in order, honouring the exclusions the adapter passes."""
    calls = []

    def pick(
        r, *, exclude_routes=frozenset(), exclude_families=frozenset(), strong_only=False, floor=False, strong_min=0.0
    ):
        calls.append(
            {"exclude_routes": set(exclude_routes), "exclude_families": set(exclude_families), "strong": strong_only}
        )
        for name, family in routes:
            if name not in exclude_routes and family not in exclude_families:
                return {"route": name, "route_launch": name, "route_family": family, "authors": ["qwen3-coder-27b"]}
        return None

    pick.calls = calls
    return pick


ROUTES = (("muse-contrib", "muse"), ("minimax-m3", "minimax"), ("deepseek-flash", "deepseek"))


def ctx_for(*, mode="on", history=None, pick=None, **extra):
    policy, error = escalation.load_policy()
    assert error == ""
    policy = extra.pop("policy", None) or policy
    extra.setdefault("children", {})
    return escalation.Context(
        now=NOW, policy=policy, mode=mode, history=history or {}, pick=pick or picker(*ROUTES), **extra
    )


def _with(**kw):
    return ctx_for(**kw)


def run(rows, **kw):
    return escalation.plan(rows, ctx_for(**kw))


def hist(job, **kw):
    h = escalation.RowHistory()
    for key, value in kw.items():
        setattr(h, key, value)
    return {job: h}


# ---------------------------------------------------------------------------
# the policy table
# ---------------------------------------------------------------------------


def test_the_packaged_policy_is_the_built_in_default():
    on_disk = json.loads(escalation.DEFAULT_POLICY_PATH.read_text(encoding="utf-8"))
    assert on_disk == escalation.DEFAULT_POLICY


def test_policy_slas_equal_the_lifecycle_escalation_times():
    """Rung 1 starts exactly when the dashboard's ``escalate_at`` passes: sla_s == OWNERSHIP minutes * 60."""
    engine = runner._disposition()
    policy, _ = escalation.load_policy()
    for cp in policy.classes.values():
        for state in cp.states:
            assert cp.sla_s == engine.OWNERSHIP[engine.State(state)][1] * 60.0, state


@pytest.mark.parametrize(
    "mutate,fragment",
    [
        (lambda p: p.update(version=2), "version"),
        (
            lambda p: p["classes"]["fix_in_progress"]["rungs"][0]["options"][0].update(action="close_with_evidence"),
            "no adapter",
        ),
        (lambda p: p["classes"]["fix_in_progress"]["rungs"][1].update(after_sla=0.1), "earlier"),
        (lambda p: p["classes"]["review_again"].update(states=["awaiting_review"]), "claimed"),
        (lambda p: p["classes"]["review_again"]["human_rung"].update(after_sla=0.5), "last"),
    ],
)
def test_an_invalid_policy_is_rejected_and_the_loader_falls_back(tmp_path, monkeypatch, mutate, fragment):
    raw = json.loads(json.dumps(escalation.DEFAULT_POLICY))
    mutate(raw)
    with pytest.raises(escalation.PolicyError, match=fragment):
        escalation.parse_policy(raw)
    path = tmp_path / "policy.json"
    path.write_text(json.dumps(raw))
    monkeypatch.setenv("HIVE_CP_ESCALATION_POLICY", str(path))
    policy, error = escalation.load_policy()
    assert error and policy.digest == escalation.parse_policy(escalation.DEFAULT_POLICY).digest


def test_mode_defaults_to_dry_run_and_only_names_off_and_on(monkeypatch):
    assert escalation.mode() == "dry_run"
    for raw, want in (("on", "on"), ("off", "off"), ("ON", "on"), ("live", "dry_run"), ("", "dry_run")):
        monkeypatch.setenv("HIVE_CP_ESCALATION", raw)
        assert escalation.mode() == want


# ---------------------------------------------------------------------------
# rung selection per class
# ---------------------------------------------------------------------------


def test_a_row_inside_its_sla_is_left_alone():
    entries, summary = run([row(age_h=2.9)])
    assert entries == [] and summary["waits"] == {"not_due": 1}


def test_waiting_for_review_rung1_is_a_review_on_the_next_route():
    entries, summary = run([row(age_h=167)])
    (e,) = entries
    assert (e["action"], e["rule"], e["job_id"]) == (
        "submit_review",
        "escalation:waiting_for_review:r1",
        "01a1c000-0001",
    )
    assert e["inputs"]["route"] == "muse-contrib" and e["inputs"]["route_family"] == "muse"
    assert e["tier"] == "automatic" and summary["acted"] == 1
    assert e["outcome"]["ladder"]["rung"] == 1 and e["outcome"]["ladder"]["class"] == "waiting_for_review"


def test_waiting_for_review_rung2_takes_a_different_family_after_the_settle_window():
    h = hist(
        "01a1c000-0001", executed=Counter({1: 1}), last_exec_at=NOW - 2 * H, routes={"muse-contrib"}, families={"muse"}
    )
    (e,), _ = run([row(age_h=7)], history=h)
    assert e["rule"] == "escalation:waiting_for_review:r2"
    assert e["inputs"]["route_family"] == "minimax"


def test_a_rung_waits_for_the_settle_window_after_the_previous_action():
    h = hist("01a1c000-0001", executed=Counter({1: 1}), last_exec_at=NOW - 600, routes={"muse-contrib"})
    entries, summary = run([row(age_h=7)], history=h)
    assert entries == [] and summary["waits"] == {"settling": 1}


def test_a_queued_review_child_is_rerouted_not_resubmitted():
    (e,), _ = run([row(age_h=5, review_child="01a1c999-0abc", review_child_status="queued")])
    assert (e["action"], e["job_id"]) == ("reroute_review", "01a1c999-0abc")
    assert e["outcome"]["ladder"]["row"] == "01a1c000-0001"


def test_a_running_review_child_holds_the_row_and_the_ladder_goes_on_to_the_person():
    r = row(age_h=13, review_child="01a1c999-0abc", review_child_status="running")
    entries, summary = run([r])
    (e,) = entries
    assert e["action"] == "ask_human" and e["rule"] == "escalation:waiting_for_review:person"
    assert {s["reason"] for s in e["outcome"]["evidence"]["skipped"]} == {"review_running:running"}


def test_review_again_asks_a_family_other_than_the_stale_approval_family():
    h = hist("01a1c000-0002", families={"muse"})
    (e,), _ = run([row("01a1c000-0002", "stale_approval", age_h=3)], history=h)
    assert e["rule"] == "escalation:review_again:r1" and e["inputs"]["route_family"] == "minimax"


def test_fix_in_progress_redispatches_a_fix_for_a_DONE_parent_with_a_strong_request_changes_at_head():
    r = row(
        "01a1cf1d-70f1",
        "review_changes_requested",
        age_h=20,
        status="done",
        review_verdict="request_changes",
        verdict_head=HEAD,
        review_model="deepseek-flash",
        review_rounds=1,
    )
    (e,), _ = run([r], strong_min=0.8)
    assert (e["action"], e["inputs"]["next_round"], e["inputs"]["branch"]) == ("fix_round_same_branch", 2, "hv/70f1")
    assert e["inputs"]["delivered_head"] == HEAD


def test_a_purged_fix_child_counts_as_none_and_a_running_one_holds_the_row():
    r = row(
        "01a1cf1d-70f2",
        "review_changes_requested",
        age_h=20,
        status="done",
        review_verdict="request_changes",
        verdict_head=HEAD,
        review_model="deepseek-flash",
    )
    purged = {"01a1cf1d-70f2": []}  # the bus no longer has the child: nothing in the listing
    (e,), _ = escalation.plan([r], _with(children=purged, strong_min=0.8))
    assert e["action"] == "fix_round_same_branch"
    live = {"01a1cf1d-70f2": [{"id": "x", "kind": "build:zeroclaw", "status": "running", "base_branch": "hv/70f2"}]}
    entries, summary = escalation.plan([r], _with(children=live, strong_min=0.8))
    assert entries == [] or all(x["action"] != "fix_round_same_branch" for x in entries)
    assert summary["skips"].get("fix_round_same_branch:fix_child_running") == 1


def test_an_unread_bus_listing_fails_closed_for_the_fix_rung():
    r = row(
        "01a1cf1d-70f3",
        "review_changes_requested",
        age_h=20,
        review_verdict="request_changes",
        verdict_head=HEAD,
        review_model="deepseek-flash",
    )
    entries, summary = escalation.plan([r], _with(children=None, strong_min=0.8))
    assert all(e["action"] != "fix_round_same_branch" for e in entries)
    assert summary["skips"]["fix_round_same_branch:bus_rows_unavailable"] == 1


def test_a_fix_row_with_only_a_weak_request_changes_gets_a_strong_review_instead():
    r = row(
        "01a1cf1d-70f4",
        "review_changes_requested",
        age_h=20,
        review_verdict="request_changes",
        verdict_head=HEAD,
        review_model="gpt-oss-20b",
    )
    (e,), _ = escalation.plan([r], _with(children={}, strong_min=0.8))
    assert e["action"] == "submit_review" and e["rule"] == "escalation:fix_in_progress:r1"


def test_a_fix_round_is_never_dispatched_twice_for_the_same_head_and_round():
    r = row(
        "01a1cf1d-70f5",
        "review_changes_requested",
        age_h=20,
        review_verdict="request_changes",
        verdict_head=HEAD,
        review_model="deepseek-flash",
        review_rounds=0,
    )
    h = hist("01a1cf1d-70f5", executed=Counter({1: 1}), last_exec_at=NOW - 2 * H, fix_rounds={(HEAD[:12], 1)})
    entries, summary = escalation.plan([r], _with(children={}, strong_min=0.8, history=h))
    assert all(e["action"] != "fix_round_same_branch" for e in entries)
    assert summary["skips"]["fix_round_same_branch:fix_round_already_dispatched"] == 1


def test_ready_to_merge_conflict_is_a_refresh_and_needs_approval_a_strong_review():
    conflict = row("01a1c100-0001", "merge_ready", age_h=3, status="done")
    approval = row("01a1c100-0002", "merge_ready", age_h=3, status="done")
    blockers = {"01a1c100-0001": ("conflict", "x"), "01a1c100-0002": ("needs_approval", "needs_strong_review")}
    tips = {("graeae-hive", "deploy/integrate-20261017"): "c" * 40}
    entries, _ = escalation.plan([conflict, approval], _with(blockers=blockers, tips=tips, git_port=True, refreshes={}))
    by_job = {e["job_id"]: e for e in entries}
    assert by_job["01a1c100-0001"]["action"] == "request_refresh"
    assert by_job["01a1c100-0001"]["inputs"]["target_tip"] == "c" * 40
    assert by_job["01a1c100-0002"]["action"] == "submit_review"


def test_ready_to_merge_with_no_wired_remedy_goes_straight_to_the_person_window():
    r = row("01a1c100-0003", "merge_ready", age_h=3, status="done")
    entries, summary = escalation.plan([r], _with(blockers={"01a1c100-0003": ("suite_unknown", "x")}))
    assert entries == [] and summary["waits"] == {"exhausted_before_person_window": 1}
    # a blocker the merge train classifies is a digest member (lane B 2026-11-14), never a question of its own
    (e,), summary = escalation.plan(
        [row("01a1c100-0003", "merge_ready", age_h=5, status="done")],
        _with(blockers={"01a1c100-0003": ("suite_unknown", "x")}, history=hist("01a1c100-0003", first_age_s=5 * H)),
    )
    assert e["rule"] == escalation.RULE_DIGEST and summary["digest_by_blocker"] == {"suite_unknown": 1}
    # an unclassified block is still the person's, asked once and named
    (e,), _ = escalation.plan(
        [row("01a1c100-0003", "merge_ready", age_h=5, status="done")],
        _with(blockers={"01a1c100-0003": ("unclassified", "x")}, history=hist("01a1c100-0003", first_age_s=5 * H)),
    )
    assert (e["action"], e["outcome"]["human"]) == ("ask_human", "orchestrator")
    assert e["outcome"]["evidence"]["blocker"] == "unclassified"
    assert "unclassified" in e["outcome"]["question"]


def test_a_refresh_is_skipped_without_the_git_port_and_at_the_cap():
    r = row("01a1c100-0004", "merge_ready", age_h=3, status="done")
    b = {"01a1c100-0004": ("conflict", "x")}
    _, summary = escalation.plan([r], _with(blockers=b))
    assert summary["skips"]["request_refresh:no_git_port"] == 1
    tips = {("graeae-hive", "deploy/integrate-20261017"): "c" * 40}
    _, summary = escalation.plan(
        [r], _with(blockers=b, tips=tips, git_port=True, refreshes={("graeae-hive", "hv/0004"): 3})
    )
    assert summary["skips"]["request_refresh:refresh_cap"] == 1


# ---------------------------------------------------------------------------
# the person rung: bounded, typed, named, once
# ---------------------------------------------------------------------------


def test_the_question_comes_only_when_the_ladder_is_exhausted_and_names_an_owner():
    spent = hist(
        "01a1c000-0001",
        executed=Counter({1: 1, 2: 1}),
        last_exec_at=NOW - 3 * H,
        routes={"muse-contrib", "minimax-m3"},
        families={"muse", "minimax"},
    )
    (e,), summary = run([row(age_h=13)], history=spent)
    assert e["action"] == "ask_human" and e["tier"] == "needs_approval"
    assert e["outcome"]["human"] == "orchestrator" and "WAITING FOR REVIEW" in e["outcome"]["question"]
    assert e["outcome"]["evidence"]["executed"] == {"1": 1, "2": 1}
    assert summary["asked"] == 1


def test_no_question_while_an_automatic_rung_is_still_possible():
    entries, _ = run([row(age_h=13)])
    assert [e["action"] for e in entries] == ["submit_review"]


def test_a_row_is_asked_once_per_state_entry():
    h = hist("01a1c000-0001", executed=Counter({1: 1, 2: 1}), last_exec_at=NOW - 3 * H, asked=True)
    entries, summary = run([row(age_h=30)], history=h)
    assert entries == [] and summary["waits"] == {"person_asked": 1}


def test_a_burst_of_exhausted_rows_is_capped_per_tick_and_per_hour():
    rows = [row(f"01a1c0{i:02d}-0001", age_h=40) for i in range(10)]
    h = {r["job_id"]: escalation.RowHistory(executed=Counter({1: 1, 2: 1}), last_exec_at=NOW - 3 * H) for r in rows}
    entries, summary = run(rows, history=h)
    assert [e["action"] for e in entries].count("ask_human") == 2  # questions_per_tick
    assert summary["deferred"]["question_cap"] == 8
    entries, summary = run(rows, history=h, hour_questions=5)
    assert [e["action"] for e in entries].count("ask_human") == 1  # 6 per hour, 5 used
    entries, _ = run(rows, history=h, hour_questions=6)
    assert entries == []


def test_a_row_with_an_open_question_is_not_asked_again_or_acted_on():
    entries, summary = run([row(age_h=40)], open_questions=frozenset({"01a1c000-0001"}))
    assert entries == [] and summary["ignored"] == {"open_question": 1}


def test_a_handler_refusal_spends_the_rung_but_a_gate_refusal_does_not():
    two = hist("01a1c000-0001", refused=Counter({1: 2}))
    (e,), _ = run([row(age_h=7)], history=two)
    assert e["rule"] == "escalation:waiting_for_review:r2"
    folded = escalation.fold_history(
        [
            _decision("01a1c000-0001", 1, "submit_review", "dry_run", {"live_refused": "review_exists"}, NOW - 100),
            _decision("01a1c000-0001", 1, "submit_review", "dry_run", {"live_refused": "cooldown"}, NOW - 50),
            _decision("01a1c000-0001", 1, "submit_review", "dry_run", {"live_refused": "budget_exhausted"}, NOW - 40),
            _decision("01a1c000-0001", 1, "submit_review", "dry_run", {"live_refused": "escalation_dry_run"}, NOW - 30),
        ],
        {"01a1c000-0001": NOW - 5 * H},
    )
    assert folded["01a1c000-0001"].refused == Counter({1: 1})


# ---------------------------------------------------------------------------
# bounds: caps, repos, lane B, dry_run
# ---------------------------------------------------------------------------


def test_per_tick_per_hour_and_per_repo_caps():
    rows = [row(f"01a1c0{i:02d}-0001", age_h=20, repo="graeae-hive" if i % 2 else "fleet-ops") for i in range(12)]
    entries, summary = run(rows, per_tick=5, per_repo=2)
    assert len(entries) == 4 and Counter(e["inputs"]["repo"] for e in entries) == {"graeae-hive": 2, "fleet-ops": 2}
    assert summary["deferred"]["repo_cap"] > 0
    entries, _ = run(rows, per_tick=5, per_repo=9, hour_actions=18, per_hour=20)
    assert len(entries) == 2
    entries, summary = run(rows, per_tick=5, per_repo=9, hour_actions=20, per_hour=20)
    assert entries == [] and summary["deferred"]["action_cap"] == 12


def test_classes_take_turns_so_one_long_queue_does_not_starve_the_others():
    waiting = [row(f"01a1c0{i:02d}-0001", age_h=100) for i in range(8)]
    merge = [row("01a1c1ff-0001", "merge_ready", age_h=100, status="done")]
    entries, _ = escalation.plan(
        waiting + merge, _with(per_tick=2, per_repo=9, blockers={"01a1c1ff-0001": ("needs_approval", "x")})
    )
    assert {e["outcome"]["ladder"]["class"] for e in entries} == {"waiting_for_review", "ready_to_merge"}


@pytest.mark.parametrize(
    "extra",
    [
        {"repo": "riskyeats"},
        {"repo": "etlantis"},
        {"repo": "calliope"},
        {"repo": "", "head_branch": "riskyeats/hv-0001"},
        {"lane_b_excluded": True},
    ],
)
def test_lane_b_is_never_acted_on_or_asked(extra):
    old = row(age_h=500, **extra)
    exhausted = {old["job_id"]: escalation.RowHistory(executed=Counter({1: 1, 2: 1}), last_exec_at=NOW - 9 * H)}
    for mode in ("on", "dry_run"):
        entries, summary = run([old], mode=mode, history=exhausted)
        assert entries == [] and summary["ignored"] == {"lane_b": 1}


def test_operator_excluded_repos_are_never_acted_on(monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_EXCLUDE_REPOS", "graeae-hive")
    entries, summary = run([row(age_h=50)])
    assert entries == [] and summary["ignored"] == {"lane_b": 1}


def test_report_rows_held_rows_and_rows_already_in_the_target_are_skipped():
    rows = [
        row("01a1c000-0010", kind="review:zeroclaw", age_h=50),
        row("01a1c000-0011", age_h=50),
        row("01a1c000-0012", "merge_ready", age_h=50, head_merged_into_target=True),
    ]
    entries, summary = escalation.plan(rows, _with(held={"01a1c000-0011": "branch_in_flight"}))
    assert entries == []
    assert summary["ignored"] == {"report_row": 1, "held:branch_in_flight": 1, "already_in_target": 1}


def test_dry_run_records_what_on_would_do_and_never_acts_or_asks():
    exhausted = hist("01a1c000-0002", executed=Counter({1: 1, 2: 1}), last_exec_at=NOW - 9 * H)
    entries, summary = escalation.plan(
        [row(age_h=167), row("01a1c000-0002", age_h=167)], _with(mode="dry_run", history=exhausted)
    )
    assert {e["action"] for e in entries} == {"decided"}
    assert {e["outcome"]["would_action"] for e in entries} == {"submit_review", "ask_human"}
    assert all(e["tier"] == "automatic" and e["outcome"]["ladder"]["would"] for e in entries)
    assert summary["mode"] == "dry_run"


def test_every_entry_carries_the_rung_and_the_reason_for_the_record():
    (e,), _ = run([row(age_h=167)])
    info = e["outcome"]["ladder"]
    assert info["rung"] == 1 and info["age_s"] == 167 * 3600 and info["sla_s"] == 10800
    assert e["outcome"]["evidence"]["policy"]


# ---------------------------------------------------------------------------
# history: restart safety and phase reset
# ---------------------------------------------------------------------------


def _decision(
    job, rung, action, mode, outcome, at, *, inputs=None, row_id=None, klass="waiting_for_review", would=False
):
    return {
        "job_id": job,
        "rule": f"escalation:{klass}:r{rung}",
        "action": action,
        "mode": mode,
        "inputs": inputs or {},
        "outcome": {
            "ladder": {"row": row_id or job, "class": klass, "rung": rung, "action": action, "would": would},
            **outcome,
        },
        "created_at": at,
    }


def test_history_counts_only_executed_live_decisions_since_the_row_entered_its_state():
    entered = {"j": NOW - 10 * H}
    decisions = [
        _decision(
            "j", 1, "submit_review", "live", {"executed": True}, NOW - 20 * H, inputs={"route": "old"}
        ),  # earlier phase
        _decision(
            "j",
            1,
            "submit_review",
            "live",
            {"executed": True},
            NOW - 5 * H,
            inputs={"route": "muse", "route_family": "muse"},
        ),
        _decision("j", 2, "submit_review", "dry_run", {"executed": False, "error": "boom"}, NOW - 4 * H),
        _decision("j", 2, "submit_review", "dry_run", {}, NOW - 3 * H, would=True),
        _decision("c", 1, "reroute_review", "live", {"executed": True}, NOW - 2 * H, row_id="j"),
    ]
    h = escalation.fold_history(decisions, entered)["j"]
    assert h.executed == Counter({1: 2}) and h.routes == {"muse"} and h.families == {"muse"}
    assert h.last_exec_at == NOW - 2 * H
    assert h.refused == Counter({2: 1}), "a failed call is a try of its rung"
    assert h.last["rung"] == 1 and h.last["action"] == "reroute_review"


def test_a_question_recorded_as_decision_pending_marks_the_row_asked():
    decisions = [_decision("j", 3, "decision_pending", "dry_run", {"pending_decision": True}, NOW - H)]
    decisions[0]["outcome"]["ladder"]["action"] = "ask_human"
    assert escalation.fold_history(decisions, {"j": NOW - 9 * H})["j"].asked is True


# ---------------------------------------------------------------------------
# the loop through the store: decide, execute through the real executor, restart, cooldown
# ---------------------------------------------------------------------------


class FakeClient:
    actor_urn = "urn:test"

    def __init__(self):
        self.reviews = []
        self.jobs = []

    def submit_review(self, job_id, route, reason, *, expected_head=None):
        assert expected_head == HEAD
        self.reviews.append((job_id, route, reason))
        return {"ok": True, "review_job_id": "review-child", "review_head_sha": expected_head}

    def reroute_review(self, job_id, route, reason):
        self.reviews.append(("reroute", job_id, route))
        return {"ok": [job_id]}

    def submit_job(self, spec):
        self.jobs.append(spec)
        return {"id": "fix-child"}


def _store(path, rows, *, loop_mode="live", budget=10):
    async def go():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            for r in rows:
                await conn.execute(
                    "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, review_rounds, triage_class, "
                    "inputs_json, updated_at) VALUES (?, ?, ?, ?, ?, 'unknown', ?, ?)",
                    (
                        r["job_id"],
                        r["state"],
                        r["entered_at"],
                        r["target_branch"],
                        r["review_rounds"],
                        json.dumps({k: v for k, v in r.items() if k not in ("job_id", "state", "entered_at")}),
                        NOW,
                    ),
                )
                await conn.execute(
                    "INSERT INTO lifecycle_repo (job_id, repo, updated_at) VALUES (?, ?, ?)",
                    (r["job_id"], r["repo"], NOW),
                )
            await conn.execute(
                "INSERT OR REPLACE INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
                "VALUES ('escalation', ?, ?, 0, 0)",
                (loop_mode, budget),
            )
            await conn.commit()

    asyncio.run(go())


def _tick(path, now, *, client=None, patch=None):
    """One escalation tick the way ``runner.tick_async`` runs it: decide, then the live executor or the recorder."""

    async def go():
        async with runner.sqlite_connection(path) as conn:
            rows = await runner.lifecycle_rows(conn)
            entries, reason = await escalation.decide(conn, rows, now=now, bus=None, git_proof=None)
            await conn.commit()
            mode = await runner.loop_mode(conn, "escalation", now)
            if client is not None and mode == "live":
                out = await runner.execute_live(conn, "escalation", entries, rows, client=client, now=now)
            else:
                out = await runner.record_decisions(conn, "escalation", entries, now=now)
            await conn.commit()
            return entries, out

    return asyncio.run(go())


@pytest.fixture
def live(monkeypatch):
    monkeypatch.setenv("HIVE_CP_ESCALATION", "on")
    monkeypatch.setenv("HIVE_CP_ACTOR_URN", "urn:test")
    monkeypatch.setenv(
        "HIVE_CP_LIVE_ACTIONS_ESCALATION", "submit_review,reroute_review,fix_round_same_branch,request_refresh"
    )
    escalation.register_handlers()

    async def fake_picker(conn, now):
        return picker(*ROUTES)

    monkeypatch.setattr(escalation, "_picker", fake_picker)


def _decisions(path):
    conn = sqlite3.connect(path)
    try:
        return conn.execute(
            "SELECT job_id, rule, action, mode, outcome_json, created_at FROM decisions WHERE loop='escalation' "
            "AND rule != 'escalation:summary' ORDER BY created_at, rowid"
        ).fetchall()
    finally:
        conn.close()


def test_the_loop_has_handlers_for_exactly_the_actions_it_can_emit():
    escalation.register_handlers()
    from hive.cp import live_registry

    assert set(live_registry.HANDLERS["escalation"]) == set(escalation.EXECUTABLE)
    assert "escalation" in loops.KNOWN_LOOPS and runner.DECIDERS["escalation"] is escalation.decide


def test_live_tick_acts_once_then_the_cooldown_and_history_hold_the_row(tmp_path, live):
    path = str(tmp_path / "cp.db")
    _store(path, [row(age_h=167)])
    client = FakeClient()
    entries, out = _tick(path, NOW, client=client)
    assert out["live_executed"] == 1 and client.reviews[0][:2] == ("01a1c000-0001", "muse-contrib")
    # the very next tick: same row, same rung -> the executor's cooldown (and the settle window) hold it
    _, out = _tick(path, NOW + 120, client=client)
    assert out["live_executed"] == 0 and len(client.reviews) == 1
    # after the cooldown the settle window (rung 2 needs 1 h) still holds; at 2 h rung 2 goes to ANOTHER family
    _tick(path, NOW + 1900, client=client)
    assert len(client.reviews) == 1
    _tick(path, NOW + 2 * H + 60, client=client)
    assert [r[1] for r in client.reviews] == ["muse-contrib", "minimax-m3"]
    # rung 1 and rung 2 are spent: the next tick is the question, not another action
    entries, out = _tick(path, NOW + 6 * H, client=client)
    # (the row was 167 h old at the live ladder's first sight: it is backlog, so the person rung is the digest)
    assert [e["rule"] for e in entries if e["rule"] != "escalation:summary"] == ["escalation:digest"]
    assert len(client.reviews) == 2
    modes = [(r[1], r[3]) for r in _decisions(path)]
    assert modes[0] == ("escalation:waiting_for_review:r1", "live")


def test_a_restart_resumes_the_ladder_from_the_decisions_table(tmp_path, live):
    path = str(tmp_path / "cp.db")
    _store(path, [row(age_h=167)])
    c1 = FakeClient()
    _tick(path, NOW, client=c1)
    assert len(c1.reviews) == 1
    # a fresh process (a new client, no in-memory state) one cooldown later: rung 1 must not repeat
    c2 = FakeClient()
    _tick(path, NOW + 1900, client=c2)
    assert c2.reviews == []


def test_a_state_change_restarts_the_ladder(tmp_path, live):
    path = str(tmp_path / "cp.db")
    _store(path, [row(age_h=167)])
    client = FakeClient()
    _tick(path, NOW, client=client)
    conn = sqlite3.connect(path)
    conn.execute("UPDATE lifecycle SET entered_at = ? WHERE job_id = '01a1c000-0001'", (NOW + H,))
    conn.commit()
    conn.close()
    _tick(path, NOW + 5 * H, client=client)  # re-entered the state at +1 h: rung 1 of the OLD phase does not count
    assert len(client.reviews) == 2 and client.reviews[1][1] == "muse-contrib"


def test_the_env_dry_run_never_calls_the_bus_even_with_everything_else_live(tmp_path, live, monkeypatch):
    monkeypatch.setenv("HIVE_CP_ESCALATION", "dry_run")
    path = str(tmp_path / "cp.db")
    _store(path, [row(age_h=167)])
    client = FakeClient()
    entries, out = _tick(path, NOW, client=client)
    assert client.reviews == [] and client.jobs == []
    assert all(e["action"] == "decided" for e in entries)
    assert all(r[3] == "dry_run" for r in _decisions(path))


def test_a_handler_refuses_when_the_switch_is_not_on_even_if_called_directly(monkeypatch):
    from hive.cp import live_registry

    escalation.register_handlers()
    handler = live_registry.handler_for("escalation", "submit_review")
    monkeypatch.setenv("HIVE_CP_ESCALATION", "dry_run")
    with pytest.raises(live_registry.Refused, match="escalation_dry_run"):
        asyncio.run(handler(FakeClient(), {"job_id": "j", "inputs": {}}, {}))


def test_a_fix_round_goes_through_the_reviewer_handler_with_the_idempotent_key(tmp_path, live):
    path = str(tmp_path / "cp.db")
    r = row(
        "01a1cf1d-70f1",
        "review_changes_requested",
        age_h=20,
        status="done",
        review_verdict="request_changes",
        verdict_head=HEAD,
        review_model="deepseek-flash",
        review_rounds=1,
    )
    _store(path, [r])

    async def go():
        async with runner.sqlite_connection(path) as conn:
            rows = await runner.lifecycle_rows(conn)
            bus = type("Bus", (), {"rows": [], "jobs_ok": True, "jobs_error": None})()
            monkey = pytest.MonkeyPatch()
            monkey.setattr(
                escalation, "_picker", lambda *_a, **_k: asyncio.sleep(0, result=picker(*ROUTES)), raising=True
            )
            monkey.setenv("HIVE_REVIEW_POLICY", "off")
            try:
                entries, _ = await escalation.decide(conn, rows, now=NOW, bus=bus)
                await conn.commit()
                client = FakeClient()
                await conn.execute("UPDATE loop_control SET mode='live', actions_per_hour=10 WHERE loop='escalation'")
                await conn.commit()
                await runner.execute_live(conn, "escalation", entries, rows, client=client, now=NOW)
                await conn.commit()
                return client
            finally:
                monkey.undo()

    client = asyncio.run(go())
    (spec,) = client.jobs
    assert spec["head_branch"] == spec["base_branch"] == "hv/70f1" and spec["parent_job_id"] == "01a1cf1d-70f1"
    assert spec["idempotency_key"] == f"cp-fix-round:01a1cf1d-70f1:{HEAD[:12]}:r2"


def test_the_loop_is_silent_when_off_and_always_answers_a_summary_otherwise(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")
    _store(path, [row(age_h=1)])
    monkeypatch.setenv("HIVE_CP_ESCALATION", "off")
    _tick(path, NOW)

    async def go():
        async with runner.sqlite_connection(path) as conn:
            return await escalation.decide(conn, await runner.lifecycle_rows(conn), now=NOW)

    assert asyncio.run(go()) == ([], "kill switch HIVE_CP_ESCALATION=off: the escalation loop is silent")
    monkeypatch.delenv("HIVE_CP_ESCALATION")
    entries, _ = asyncio.run(go())
    assert [e["rule"] for e in entries] == ["escalation:summary"]
    assert entries[0]["inputs"] == {"mode": "dry_run", "policy": entries[0]["outcome"]["policy"]}


# ---------------------------------------------------------------------------
# the dashboard fields
# ---------------------------------------------------------------------------


def test_class_rows_carry_the_rung_the_action_and_what_comes_next():
    rows = [
        {**row("01a1c000-0001", age_h=5), "escalate_at": NOW - 2 * H},
        {**row("01a1c000-0002", age_h=5), "escalate_at": NOW - 2 * H},
        {**row("01a1c000-0003", age_h=1), "escalate_at": NOW + 2 * H},
    ]
    policy, _ = escalation.load_policy()
    cp = policy.class_of_state("awaiting_review")
    views = {
        "01a1c000-0001": escalation.row_view(
            escalation.RowHistory(
                last={
                    "at": NOW - 600,
                    "rung": 1,
                    "action": "submit_review",
                    "class": cp.name,
                    "would": False,
                    "mode": "live",
                }
            ),
            cp,
        ),
        "01a1c000-0002": escalation.row_view(
            escalation.RowHistory(
                last={
                    "at": NOW - 60,
                    "rung": 2,
                    "action": "submit_review",
                    "class": cp.name,
                    "would": False,
                    "mode": "live",
                }
            ),
            cp,
        ),
    }
    (out,) = board_view.class_rows(rows, now=NOW, ladder=views)
    assert out["class"] == "new" and out["count"] == 3
    assert out["escalation_rung"] == 2 and out["escalation_action"] == "submit_review"
    assert out["escalation_at"] == NOW - 60 and out["escalation_next"] == "ask_human"
    assert out["escalation_rungs"] == {"1": 1, "2": 1} and out["escalation_would"] is False
    assert board_view.class_rows(rows, now=NOW)[0].get("escalation_rung") is None  # no ladder read: no fields


def test_the_endpoint_serves_the_ladder_fields(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")
    _store(path, [row(age_h=167)])
    monkeypatch.setenv("HIVE_CP_ESCALATION", "on")
    monkeypatch.setenv("HIVE_CP_ACTOR_URN", "urn:test")

    async def fake_picker(conn, now):
        return picker(*ROUTES)

    monkeypatch.setattr(escalation, "_picker", fake_picker)
    _tick(path, NOW)  # loop mode live but no client: recorded as an observation of what would run
    conn = sqlite3.connect(path)
    conn.execute("UPDATE loop_control SET mode='dry_run' WHERE loop='escalation'")
    conn.commit()
    conn.close()

    async def go():
        async with runner.sqlite_connection(path) as c:
            rows = await runner.lifecycle_rows(c)
            return await escalation.read_views(c, rows, now=NOW + 30)

    views = asyncio.run(go())
    assert views["01a1c000-0001"]["escalation_rung"] == 1
    assert views["01a1c000-0001"]["escalation_action"] == "submit_review"


# ---------------------------------------------------------------------------
# mutants: the rung selection and the budget checks are broken on purpose and the properties must notice
# ---------------------------------------------------------------------------

import importlib.util  # noqa: E402
import shutil  # noqa: E402
from pathlib import Path  # noqa: E402


def properties(mod) -> dict[str, bool]:
    """The behaviours the ladder promises, checked against ``mod`` (the real module or a mutant of it)."""
    policy, _ = mod.load_policy()

    def ctx(**kw):
        kw.setdefault("children", {})
        kw.setdefault("pick", picker(*ROUTES))
        return mod.Context(now=kw.pop("now", NOW), policy=kw.pop("policy", policy), mode=kw.pop("mode", "on"), **kw)

    def h(job, **kw):
        out = mod.RowHistory()
        for key, value in kw.items():
            setattr(out, key, value)
        return {job: out}

    def acts(rows, **kw):
        return mod.plan(rows, ctx(**kw))[0]

    many = [row(f"01a1c0{i:02d}-0001", age_h=20, repo=f"r{i % 3}") for i in range(12)]
    exhausted = {
        r["job_id"]: mod.RowHistory(executed=Counter({1: 1, 2: 1}), last_exec_at=NOW - 9 * H)
        for r in [row(f"01a1c0{i:02d}-0001", age_h=40) for i in range(6)]
    }
    old = [row(f"01a1c0{i:02d}-0001", age_h=40) for i in range(6)]
    return {
        "inside_sla_is_left_alone": acts([row(age_h=1)]) == [],
        "rung1_when_due": [e["rule"] for e in acts([row(age_h=4)])] == ["escalation:waiting_for_review:r1"],
        "rung_waits_for_settle": acts(
            [row(age_h=7)], history=h("01a1c000-0001", executed=Counter({1: 1}), last_exec_at=NOW - 60)
        )
        == [],
        "spent_rung_does_not_repeat": [
            e["rule"]
            for e in acts(
                [row(age_h=7)], history=h("01a1c000-0001", executed=Counter({1: 1}), last_exec_at=NOW - 2 * H)
            )
        ]
        == ["escalation:waiting_for_review:r2"],
        "handler_refusals_spend_a_rung": [
            e["rule"] for e in acts([row(age_h=7)], history=h("01a1c000-0001", refused=Counter({1: 2})))
        ]
        == ["escalation:waiting_for_review:r2"],
        "per_tick_cap": len(acts(many, per_tick=5, per_repo=99)) == 5,
        "per_hour_cap": len(acts(many, per_tick=5, per_repo=99, hour_actions=18, per_hour=20)) == 2,
        "per_repo_cap": max(Counter(e["inputs"]["repo"] for e in acts(many, per_tick=99, per_repo=2)).values()) == 2,
        "question_per_tick_cap": [
            e["action"] for e in acts(old, history=exhausted, questions_per_tick=2, questions_per_hour=9)
        ].count("ask_human")
        == 2,
        "question_per_hour_cap": acts(
            old, history=exhausted, questions_per_tick=9, questions_per_hour=6, hour_questions=6
        )
        == [],
        "asked_once": acts(
            [row(age_h=40)],
            history=h("01a1c000-0001", executed=Counter({1: 1, 2: 1}), last_exec_at=NOW - 9 * H, asked=True),
        )
        == [],
        "lane_b_never": acts([row(age_h=40, repo="riskyeats")]) == [],
        "dry_run_never_acts": {
            e["action"] for e in acts([row(age_h=4), row("01a1c000-0002", age_h=40)], mode="dry_run")
        }
        == {"decided"},
        "open_question_holds": acts([row(age_h=40)], open_questions=frozenset({"01a1c000-0001"})) == [],
        "gate_refusals_do_not_count": mod.fold_history(
            [_decision("j", 1, "submit_review", "dry_run", {"live_refused": "cooldown"}, NOW - 5)], {"j": NOW - H}
        )["j"].refused
        == Counter(),
        "fresh_family": [
            e["inputs"]["route_family"]
            for e in acts(
                [row(age_h=7)],
                history=h(
                    "01a1c000-0001",
                    executed=Counter({1: 1}),
                    last_exec_at=NOW - 2 * H,
                    families={"muse"},
                ),
            )
        ]
        == ["minimax"],
        "phase_reset": mod.fold_history(
            [_decision("j", 1, "submit_review", "live", {"executed": True}, NOW - 20 * H)], {"j": NOW - 10 * H}
        )
        == {},
        **digest_properties(mod, ctx),
        **ledger_properties(mod),
        **review_properties(mod),
    }


def _tick_mod(mod, path, now):
    """One ledger-through-the-store tick with ``mod``'s decide, recorded the way the runner records it."""

    async def go():
        async with runner.sqlite_connection(path) as conn:
            rows = await runner.lifecycle_rows(conn)
            entries, _ = await mod.decide(conn, rows, now=now, bus=None, git_proof=None)
            await conn.commit()
            await runner.record_decisions(conn, "escalation", entries, now=now)
            await conn.commit()
            return [e for e in entries if e["rule"] == "escalation:digest"]

    return asyncio.run(go())


def ledger_properties(mod) -> dict[str, bool]:
    """The digest ledger's promises, through the store: the covered set outlives the prune and a failed write."""
    import os
    import tempfile
    from unittest import mock

    out: dict[str, bool] = {}
    with tempfile.TemporaryDirectory() as tmp, mock.patch.dict(os.environ, {"HIVE_CP_ESCALATION": "on"}):
        path = os.path.join(tmp, "a.db")
        _backlog_store(path, fresh=0)
        first = _tick_mod(mod, path, NOW)
        _tick_mod(mod, path, NOW + 600)
        conn = sqlite3.connect(path)
        conn.execute("DELETE FROM decisions WHERE rule LIKE 'escalation:%'")
        conn.execute("DELETE FROM escalation_ledger WHERE job_id NOT LIKE 'digest-owner:%'")  # the per-row facts too
        conn.commit()
        conn.close()
        out["ledger_covered_set_survives_the_prune"] = len(first) == 1 and _tick_mod(mod, path, NOW + 30 * H) == []
        _store_more(path, row("01a1e999-9999", "merge_ready", age_h=80, status="done"))
        again = _tick_mod(mod, path, NOW + 61 * H)
        out["ledger_number_survives_the_prune"] = [e["job_id"] for e in again] == ["digest:orchestrator:2"]

        failing = os.path.join(tmp, "b.db")
        _backlog_store(failing, fresh=0)

        async def broken(*_a, **_k):
            raise sqlite3.OperationalError("disk I/O error")

        with mock.patch.object(mod, "_write_digest_ledger", broken):
            asked = _tick_mod(mod, failing, NOW)
            later = [_tick_mod(mod, failing, NOW + step) for step in (60, 30 * H)]
        out["failed_ledger_write_makes_no_duplicate"] = len(asked) == 1 and later == [[], []]
        _tick_mod(mod, failing, NOW + 31 * H)
        state = _ledger(failing).get("digest-owner:orchestrator") or {}
        out["marking_is_completed_from_the_question"] = state.get("seq") == 1 and len(state.get("covered") or {}) == 8
    return out


def _folded(mod, key, job):
    """``fold_digests`` over one recorded real digest: (covered + marked right, sequence + last time right)."""
    marked: dict = {}
    record = {
        "rule": "escalation:digest",
        "job_id": key,
        "created_at": NOW - 60,
        "outcome": {
            "ladder": {"would": False},
            "digest": {"key": key, "owner": "orchestrator", "rows": [{"job": job}, {"job": "not-a-candidate"}]},
        },
    }
    facts = mod.fold_digests([record], {job: NOW - 30 * H}, marked)
    return (
        facts.real.covered == {"orchestrator": {job: NOW - 30 * H}} and marked[job].digested == key,
        facts.real.seq == {"orchestrator": 1} and facts.real.last == {"orchestrator": NOW - 60} and not facts.sim.seq,
    )


def digest_properties(mod, ctx) -> dict[str, bool]:
    """The digest rule's promises (lane B 2026-11-14), checked against ``mod``."""
    import os
    from unittest import mock

    def plan_(rows, **kw):
        return mod.plan(rows, ctx(**kw))

    def digests_(entries):
        return [e for e in entries if e["rule"] == "escalation:digest"]

    def persons_(entries):
        return [e for e in entries if e["rule"].endswith(":person")]

    backlog6, history6, _ = backlog(mod, mix=(("fix_in_progress", "", 6),))
    first = digests_(plan_(backlog6, history=history6)[0])
    key = first[0]["job_id"] if first else "digest:none"
    owner_rows = {r["job_id"]: r["entered_at"] for r in backlog6}
    young_rows, young_history, _ = backlog(mod, mix=(("fix_in_progress", "", 3),), first_age_h=lambda i: 9.0)
    ids = list(history6)
    old_key = "digest:orchestrator:1"
    covered4 = {"orchestrator": {k: owner_rows[k] for k in ids[:4]}}
    stale = {"orchestrator": {k: v - 5 * H for k, v in owner_rows.items()}}
    edited = json.loads(json.dumps(mod.DEFAULT_POLICY))
    edited["caps"]["per_tick"] = 4
    edited_ctx = dict(policy=mod.parse_policy(edited))
    merge_rows, merge_history, merge_blockers = backlog(
        mod,
        mix=(("ready_to_merge", "suite_red", 1), ("ready_to_merge", "unclassified", 1)),
        first_age_h=lambda i: 5.0 + i,
    )
    drain = merge_rows[1]["job_id"]
    lane_b = [{**r, "repo": "riskyeats"} for r in backlog6]
    with mock.patch.dict(os.environ, {"HIVE_CP_LIVE_EXCLUDE_REPOS": "graeae-hive"}):
        excluded = plan_(backlog6, history=history6)[0]
    sim_rows = {k: spent(mod, first_age_s=h.first_age_s, sim_asked=True) for k, h in history6.items()}
    dry_entries, dry_summary = plan_(backlog6, history=sim_rows, mode="dry_run")
    sums = plan_(backlog6, history=history6)[1]
    blocked_sum = plan_(merge_rows, history=merge_history, blockers=merge_blockers)[1]
    stamp = mod.RowHistory()
    stamp.stamp_first_sight(NOW, NOW - 30 * H, "dry_run")
    stamp.stamp_first_sight(NOW + 2 * H, NOW - 30 * H, "on")
    record = {
        "rule": "escalation:digest",
        "action": "ask_human",
        "mode": "live",
        "outcome": {},
        "created_at": NOW - 5,
    }
    return {
        "digest_is_one_ask_for_the_backlog": len(first) == 1 and persons_(plan_(backlog6, history=history6)[0]) == [],
        "young_rows_are_asked_not_digested": digests_(plan_(young_rows, history=young_history)[0]) == []
        and len(persons_(plan_(young_rows, history=young_history)[0])) == 2,
        "first_sight_age_threshold": [
            len(
                digests_(
                    plan_(
                        backlog(mod, mix=(("fix_in_progress", "", 1),), first_age_h=lambda i, a=a: 40.0)[0],
                        history={r: spent(mod, first_age_s=a * H) for r in ("01a1e000-0000",)},
                    )[0]
                )
            )
            for a in (11.9, 12.0)
        ]
        == [0, 1],
        "digest_id_is_owner_and_number": key == "digest:orchestrator:1",
        "digest_asked_once": plan_(
            backlog6,
            history=history6,
            digest_seq={"orchestrator": 1},
            digest_last={"orchestrator": NOW - 60},
            digest_covered={"orchestrator": owner_rows},
        )[0]
        == [],
        "unchanged_backlog_never_asks_again": [
            plan_(
                backlog6,
                history=history6,
                now=NOW + 49 * H,
                digest_seq={"orchestrator": 1},
                digest_last={"orchestrator": NOW},
                digest_covered={"orchestrator": owner_rows},
                **kw,
            )[0]
            for kw in ({}, edited_ctx)
        ]
        == [[], []],
        "owner_ledger_set_covers_rows": plan_(
            backlog6,
            history=history6,
            digest_seq={"orchestrator": 1},
            digest_last={"orchestrator": NOW - 30 * H},
            digest_covered={"lane-a": owner_rows},
        )[0]
        == [],
        "reentered_row_is_new": [
            e["job_id"]
            for e in digests_(
                plan_(backlog6, history=history6, digest_seq={"orchestrator": 1}, digest_covered=stale)[0]
            )
        ]
        == ["digest:orchestrator:2"],
        "digest_refresh_after_24h": [
            len(
                digests_(
                    plan_(
                        backlog6,
                        history=history6,
                        digest_seq={"orchestrator": 1},
                        digest_last={"orchestrator": at},
                        digest_covered=covered4,
                    )[0]
                )
            )
            for at in (NOW - 3 * H, NOW - 25 * H)
        ]
        == [0, 1],
        "refresh_takes_the_next_number": [
            e["job_id"]
            for e in digests_(
                plan_(
                    backlog6,
                    history=history6,
                    digest_seq={"orchestrator": 3},
                    digest_last={"orchestrator": NOW - 25 * H},
                    digest_covered=covered4,
                )[0]
            )
        ]
        == ["digest:orchestrator:4"],
        "covered_rows_are_not_asked": plan_(
            backlog6,
            history={k: spent(mod, first_age_s=20 * H, digested=old_key) for k in history6},
            digest_seq={"orchestrator": 1},
            digest_last={"orchestrator": NOW - 25 * H},  # a refresh is due: only a NEW row would cause one
        )[0]
        == [],
        "covered_rows_are_marked_from_the_record": _folded(mod, key, ids[0])[0],
        "the_record_sets_the_sequence_and_the_last_time": _folded(mod, key, ids[0])[1],
        "digest_owner_is_the_current_owner": [
            e["outcome"]["human"] for e in digests_(plan_(backlog6, history=history6)[0])
        ]
        == ["orchestrator"],
        "train_blocked_rows_are_digested_not_asked": [
            e["rule"] for e in plan_(merge_rows, history=merge_history, blockers=merge_blockers)[0]
        ]
        == ["escalation:digest", "escalation:ready_to_merge:person"],
        "blocker_is_counted_in_the_digest": blocked_sum["digest_by_blocker"] == {"suite_red": 1},
        "draining_rows_are_digested": [
            e["rule"] for e in plan_(merge_rows[1:], history=merge_history, merge_active={drain: NOW - 60})[0]
        ]
        == ["escalation:digest"],
        "a_stale_attempt_is_not_draining": [
            e["rule"] for e in plan_(merge_rows[1:], history=merge_history, merge_active={drain: NOW - 3 * H})[0]
        ]
        == ["escalation:ready_to_merge:person"],
        "open_question_rows_are_not_digested": plan_(backlog6, history=history6, open_questions=frozenset(history6))[0]
        == [],
        "lane_b_rows_are_not_digested": plan_(lane_b, history=history6)[0] == [],
        "operator_excluded_repos_are_not_digested": excluded == [],
        "sim_ask_does_not_hide_the_backlog": len(digests_(dry_entries)) == 1,
        "dry_run_digest_is_a_would_record": len(dry_entries) == 1
        and (dry_entries[0]["action"], dry_entries[0]["tier"]) == ("decided", "automatic"),
        "summary_counts_the_digest": sums["digest_rows"] == 6 and sums["digest_by_class"] == {"fix_in_progress": 6},
        "dry_run_summary_names_the_digest": dry_summary["digest"] == "would_ask" and dry_summary["digest_rows"] == 6,
        "first_sight_is_replaced_by_the_flip": (stamp.first_mode, stamp.first_age_s) == ("on", 32 * H),
        "first_sight_is_the_age": mod.RowHistory().first_age_s is None and stamp.first_age_s == 32 * H,
        "digest_does_not_use_the_hourly_cap": mod.hour_counts([record], NOW)["questions"] == 0,
    }


MUTANTS = {
    "ignore the age threshold": ("if ctx.now < due_at:", "if False:"),
    "never spent": ("hist.executed[rung.n] >= rung.max_attempts or", "False and"),
    "refusals never spend": ("or hist.refused[rung.n] >= rung.max_refusals", "or False"),
    "no settle window": ("ctx.now - hist.last_exec_at < settle", "False"),
    "no per-tick/hour budget": (
        "actions_left = max(min(ctx.per_tick, ctx.per_hour - ctx.hour_actions), 0)",
        "actions_left = 10**9",
    ),
    "no per-repo cap": ("if per_repo[repo] >= ctx.per_repo:", "if False:"),
    "no question tick/hour cap": ("if questions_left <= 0:", "if False:"),
    "ask every tick": ("if (live is not None and live.asked) or (hist.asked and not route):", "if False:"),
    "lane B acted on": ('elif row.get("lane_b_excluded") is True or bus_client.exclusion_reason(row):', "elif False:"),
    "dry_run acts": ("real = ctx.mode == MODE_ON", "real = True"),
    "open question ignored": ("elif job_id in ctx.open_questions:", "elif False:"),
    "transient refusal spends a rung": (
        "return bool(text) and not text.startswith(TRANSIENT_REFUSALS)",
        "return bool(text)",
    ),
    "same family again": ('if params.get("fresh_family") else frozenset()', "if False else frozenset()"),
    "history ignores state entry": ("or at < float(entered_at[row])", "or False"),
    # the person rung is a digest (lane B 2026-11-14): two mutants per rule
    "aged rows asked one by one": (
        "if hist.first_age_s is not None and hist.first_age_s >= ctx.policy.person_digest.age_s:",
        "if False:",
    ),
    "age threshold inverted": (
        "hist.first_age_s >= ctx.policy.person_digest.age_s",
        "hist.first_age_s < ctx.policy.person_digest.age_s",
    ),
    "digest ledger never written": (
        "    if state and json.dumps(state, sort_keys=True) == json.dumps(body, sort_keys=True):\n        return\n",
        "    return\n",
    ),
    "digest ledger forgets the sequence": (
        'seq = max(int(state.get("seq") or 0), facts.real.seq.get(owner, 0))',
        "seq = facts.real.seq.get(owner, 0)",
    ),
    "digest ledger forgets the covered rows": ("covered[str(job)] = [at, seen]", "pass"),
    # lane B review 2026-11-14: draining, the question text, NaN, hold, the list cap, a corrupt row, the flip
    "dry_run record counts as draining": (
        'return d.get("mode") == "live" and outcome.get("executed") is True and not outcome.get("live_refused")',
        'return outcome.get("executed") is True and not outcome.get("live_refused")',
    ),
    "refused call counts as draining": (
        'return d.get("mode") == "live" and outcome.get("executed") is True and not outcome.get("live_refused")',
        'return d.get("mode") == "live" and outcome.get("executed") is True',
    ),
    "failed call counts as draining": (
        'return d.get("mode") == "live" and outcome.get("executed") is True and not outcome.get("live_refused")',
        'return d.get("mode") == "live" and not outcome.get("live_refused")',
    ),
    "draining ignores the live filter": ("and _live_attempt(d)", ""),
    "holds never recorded": ("holds.add(job_id)", "pass"),
    "a hold relabels the blocker": (
        "out[job_id] = supersede.classify_merge_block(latest)",
        'out[job_id] = ("hold", "x") if _hold_named(latest) else supersede.classify_merge_block(latest)',
    ),
    "a named hold is not a digest member": (
        'if "hold" in ctx.policy.person_digest.blocker_classes and _text(row.get("job_id")) in ctx.merge_hold:',
        "if False:",
    ),
    "full list after the ten oldest": (
        "{lead}. Full list: {full['path']}. Oldest {len(top)}: {listing}.",
        "{lead}. Oldest {len(top)}: {listing}. Full list: {full['path']}.",
    ),
    "non-finite policy number accepted": ("or not math.isfinite(value)", "or False"),
    "list ids not kept": ('"ids": [m["job"] for m in ranked],', '"ids_unused": [m["job"] for m in ranked],'),
    "coverage read from the capped list": (
        'listed = body.get("ids") if isinstance(body.get("ids"), list) else body.get("rows") or ()',
        'listed = body.get("rows") or ()',
    ),
    "corrupt ledger row aborts the sync": (
        "except (TypeError, ValueError, AttributeError) as exc:",
        "except KeyboardInterrupt as exc:",
    ),
    "saved digested marker ignored": ('self.digested = self.digested or str(saved.get("digested") or "")', "pass"),
    "dry_run would-digest keeps the live one away": (
        "return self.real if mode_ == MODE_ON else self.real.merged(self.sim)",
        "return self.real.merged(self.sim)",
    ),
    "a re-entered row is covered by the digest": (
        "if job in entered and at >= float(entered[job]):",
        "if job in entered:",
    ),
    "the entry boundary excludes the record's own row": (
        "if job in entered and at >= float(entered[job]):",
        "if job in entered and at > float(entered[job]):",
    ),
    "owner covered set ignored": (
        "return any(abs(float(c.get(job_id, -1.0)) - entered) < 1e-6 for c in ctx.digest_covered.values())",
        "return False",
    ),
    "a re-entered row stays covered": (
        "return any(abs(float(c.get(job_id, -1.0)) - entered) < 1e-6 for c in ctx.digest_covered.values())",
        "return any(job_id in c for c in ctx.digest_covered.values())",
    ),
    "digest number never advances": ("digest_seq(ctx, owner) + 1", "digest_seq(ctx, owner)"),
    "digest id follows the date": (
        'return f"digest:{owner}:{int(seq)}"',
        'return f"digest:{owner}:{int(seq)}:{int(__import__("time").time() // 86400)}"',
    ),
    "recorded digests do not set the sequence": (
        "(facts.sim if would else facts.real).note(parsed[0], parsed[1], at, covered)",
        "(facts.sim if would else facts.real).note(parsed[0], 0, 0.0, covered)",
    ),
    "recorded digests are not real": (
        "(facts.sim if would else facts.real).note(parsed[0], parsed[1], at, covered)",
        "facts.sim.note(parsed[0], parsed[1], at, covered)",
    ),
    "digest asked again the same day under a new key": (
        "if last is not None and 0.0 <= ctx.now - last < refresh_s:",
        "if False:",
    ),
    "refresh window zero": ("refresh_s = ctx.policy.person_digest.refresh_s", "refresh_s = 0.0"),
    "covered rows asked again": ("if hist.digested or digest_covers(row, ctx):", "if False:"),
    "covered rows never marked": ("                    hist.digested = key", "                    pass"),
    "digest owner hard-coded to the old owner": ('"human": owner,', '"human": "operator",'),
    "digest owners from an old record": (
        "for owner in sorted({cp.human for _, cp, _ in fresh} | {cp.human for _, cp in covered}):",
        "for owner in sorted({'operator'}):",
    ),
    "blocked rows asked": ("if label in ctx.policy.person_digest.blocker_classes:", "if False:"),
    "blocker not counted": ("blocker = merge_label(row, cp, ctx)\n    return {", 'blocker = ""\n    return {'),
    "draining not recognised": (
        'if "draining" in ctx.policy.person_digest.blocker_classes and train_draining(row, ctx):',
        "if False:",
    ),
    "stale attempt drains": ("0.0 <= ctx.now - float(at) <= ctx.policy.person_digest.merge_active_s", "True"),
    "operator-excluded repos digested": (" or bus_client.exclusion_reason(row):", ":"),
    "dry_run ask hides the backlog": ("(hist.asked and not route)", "hist.asked"),
    "digest counted as a question": ('if d.get("rule") == RULE_DIGEST:', "if False:"),
    "digest rows not counted": ('summary["digest_rows"] = sum(by_class.values())', 'summary["digest_rows"] = 0'),
    "digest classes not counted": (
        'summary["digest_by_class"] = dict(sorted(by_class.items()))',
        'summary["digest_by_class"] = {}',
    ),
    "dry_run flip stamp kept": (
        "if self.first_seen_at and not (mode_ == MODE_ON and self.first_mode != MODE_ON):",
        "if self.first_seen_at:",
    ),
    "first sight age lost": ("self.first_age_s = max(float(now) - float(entered_at), 0.0)", "self.first_age_s = 0.0"),
}


def _load(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    import sys

    sys.modules[name] = module  # dataclasses resolve their module through sys.modules
    spec.loader.exec_module(module)
    return module


def test_the_real_module_keeps_every_property():
    failed = [name for name, ok in properties(escalation).items() if not ok]
    assert failed == []


@pytest.mark.parametrize("name", sorted(MUTANTS))
def test_a_broken_ladder_is_noticed(name, tmp_path):
    old, new = MUTANTS[name]
    source = Path(escalation.__file__).read_text(encoding="utf-8")
    assert old in source, f"the mutation {name!r} no longer applies: update the table"
    mutant = tmp_path / "escalation_mutant.py"
    mutant.write_text(source.replace(old, new), encoding="utf-8")
    shutil.copy(escalation.DEFAULT_POLICY_PATH, tmp_path / escalation.DEFAULT_POLICY_PATH.name)
    broken = [key for key, ok in properties(_load(mutant, f"escalation_mutant_{abs(hash(name))}")).items() if not ok]
    assert broken, f"mutant {name!r} survived: no property noticed it"


# ---------------------------------------------------------------------------
# lane A follow-ups (2026-11-14): the refused-bus error is visible, READY TO MERGE is an orchestrator question
# ---------------------------------------------------------------------------


def _bus(rows=(), error=None):
    return type("Bus", (), {"rows": list(rows), "jobs_ok": error is None, "jobs_error": error})()


def _fix_round_row():
    return row(
        "01a1cf1d-70f1",
        "review_changes_requested",
        age_h=20,
        status="done",
        review_verdict="request_changes",
        verdict_head=HEAD,
        review_model="deepseek-flash",
        review_rounds=1,
    )


def _decide(path, bus, monkeypatch):
    async def go():
        async with runner.sqlite_connection(path) as conn:
            rows = await runner.lifecycle_rows(conn)
            monkeypatch.setattr(
                escalation, "_picker", lambda *_a, **_k: asyncio.sleep(0, result=picker(*ROUTES)), raising=True
            )
            entries, _ = await escalation.decide(conn, rows, now=NOW, bus=bus)
            await conn.commit()
            return entries

    return asyncio.run(go())


def test_a_refused_bus_tick_shows_the_error_text_in_the_summary(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")
    _store(path, [_fix_round_row()])
    err = ConnectionRefusedError("GET /v1/jobs: connection refused")
    entries = _decide(path, _bus(error=err), monkeypatch)
    summary = next(e for e in entries if e["rule"] == escalation.RULE_SUMMARY)
    assert summary["outcome"]["bus_error"] == "ConnectionRefusedError: GET /v1/jobs: connection refused"
    assert summary["inputs"]["bus_error"] == summary["outcome"]["bus_error"]  # a refused tick does not dedupe away
    assert summary["outcome"]["skips"] == {"fix_round_same_branch:bus_rows_unavailable": 1}
    assert not [e for e in entries if e["outcome"].get("would_action") == "fix_round_same_branch"]


def test_a_refused_bus_error_text_is_short_and_secrets_free():
    err = RuntimeError("401 at https://svc:hunter2@bus.local/v1/jobs?api_key=abc123 token=s3cr3t " + "x" * 400)
    text = escalation._bus_error(_bus(error=err))
    assert len(text) <= escalation.BUS_ERROR_MAX and text.startswith("RuntimeError: 401 at ")
    for leaked in ("hunter2", "abc123", "s3cr3t"):
        assert leaked not in text
    assert escalation._bus_error(_bus(error=None)) == "" and escalation._bus_error(None) == ""


def test_a_normal_tick_has_no_bus_error_key(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")
    _store(path, [_fix_round_row()])
    entries = _decide(path, _bus(), monkeypatch)
    summary = next(e for e in entries if e["rule"] == escalation.RULE_SUMMARY)
    assert "bus_error" not in summary["outcome"] and "bus_error" not in summary["inputs"]
    _, plan_summary = escalation.plan([row(age_h=1)], ctx_for())
    assert "bus_error" not in plan_summary


def test_a_refused_bus_tick_is_fail_closed_and_the_next_healthy_tick_recovers(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")
    _store(path, [_fix_round_row()])
    refused = _decide(path, _bus(error=TimeoutError("read timed out")), monkeypatch)
    # fail closed: the fix round is skipped (the ladder may still take its next option, a strong review)
    assert not [e for e in refused if e["outcome"].get("would_action") == "fix_round_same_branch"]
    assert refused[-1]["outcome"]["skips"] == {"fix_round_same_branch:bus_rows_unavailable": 1}
    assert refused[-1]["outcome"]["bus_error"] == "TimeoutError: read timed out"
    healthy = _decide(path, _bus(), monkeypatch)
    (act,) = [e for e in healthy if e["rule"] != escalation.RULE_SUMMARY]
    assert act["outcome"]["would_action"] == "fix_round_same_branch" and act["job_id"] == "01a1cf1d-70f1"
    assert "bus_error" not in healthy[-1]["outcome"]


BLOCKER_TEXTS = {
    "suite_red": ("merge_train merge_train:suite_red suite_red", "base suite is red at the target tip", "fix the base"),
    "target_mismatch": (
        "merge_train merge_train:no_target target_mismatch",
        "lane target differs from the branch target",
        "retarget the lane",
    ),
    "suite_unknown": (
        "merge_train merge_train:not_verified_at_head suite_unknown",
        "no base suite result is cached",
        "re-verify",
    ),
}


def _typed_policy():
    """The packaged policy with no blocker routed to the digest: the single-row typed question is reachable again."""
    raw = json.loads(json.dumps(escalation.DEFAULT_POLICY))
    raw["person_digest"]["blocker_classes"] = []
    return escalation.parse_policy(raw)


def _blocked_ask(blocker, why, jid="01a1c100-0009", **extra):
    (e,), _ = escalation.plan(
        [row(jid, "merge_ready", age_h=5, status="done", **extra)],
        _with(blockers={jid: (blocker, why)}, policy=_typed_policy()),
    )
    return e


@pytest.mark.parametrize("blocker", sorted(BLOCKER_TEXTS))
def test_a_ready_to_merge_question_names_the_blocker_the_reason_and_what_to_do(blocker):
    why, plain, todo = BLOCKER_TEXTS[blocker]
    e = _blocked_ask(blocker, why)
    question = e["outcome"]["question"]
    assert e["action"] == "ask_human" and e["outcome"]["human"] == "orchestrator"
    assert f"blocked by {blocker} ({why}): " in question
    assert plain in question and todo in question
    assert question.count("?") == 0 and len(question) < 600  # one short statement per row


@pytest.mark.parametrize("blocker", sorted(BLOCKER_TEXTS))
def test_the_advice_survives_the_decision_logic_first_sentence_cut(blocker):
    """``escalate_verdict`` keeps only the question's first sentence, cut to 240 chars: that is what a person reads."""
    from hive.cp import decision_logic as dl

    # a long branch and a long merge-train reason must not push the advice out of the first 240 characters
    why = "merge_train merge_train:" + "very_long_rule_name_" * 6 + blocker
    e = _blocked_ask(blocker, why, jid="01a1c100-0011", head_branch="hv/" + "long-branch-name-" * 2)
    q = dl.Question("escalation", e["job_id"], e["rule"], "decision_pending", NOW, outcome=e["outcome"])
    cfg = dl.config({"HIVE_DECISION_LOGIC": "on", "HIVE_DECISION_HUMAN": "jperlow"})
    job = {"id": e["job_id"], "kind": "build:zeroclaw", "status": "done", "repo": "graeae-hive"}
    verdict = dl.escalate_verdict(q, q.job_id, cfg, now=NOW, why="ladder_person", reason=q.text, job=job)
    shown = verdict.reason
    assert len(shown) <= 240 and f"blocked by {blocker} (" in shown
    assert BLOCKER_TEXTS[blocker][2] in shown, shown


def test_unclassified_keeps_the_generic_question():
    (e,), _ = escalation.plan(
        [row("01a1c100-0010", "merge_ready", age_h=5, status="done")],
        _with(blockers={"01a1c100-0010": ("unclassified", "no merge_train decision on record")}),
    )
    assert "Decide: retry with a named route" in e["outcome"]["question"]
    assert "blocker unclassified (no merge_train decision on record)" in e["outcome"]["question"]


def test_ready_to_merge_is_an_orchestrator_class_in_the_default_and_on_disk():
    policy, _ = escalation.load_policy()
    assert policy.classes["ready_to_merge"].human == "orchestrator"
    assert escalation.DEFAULT_POLICY["classes"]["ready_to_merge"]["human"] == "orchestrator"
    on_disk = json.loads(escalation.DEFAULT_POLICY_PATH.read_text(encoding="utf-8"))
    assert on_disk["classes"]["ready_to_merge"]["human"] == "orchestrator"


# ---------------------------------------------------------------------------
# the bus error is redacted by shape, then capped
# ---------------------------------------------------------------------------

_SECRET_SHAPES = {
    "authorization_bearer": ("Authorization: Bearer sk-abcdefghijklmnopqrstuvwx", ("sk-abc", "abcdefghijkl")),
    "authorization_basic": ("authorization: Basic dXNlcjpwYXNzd29yZA==", ("dXNlcjpw",)),
    "authorization_equals": ("authorization=Bearer abc.def.ghi123", ("abc.def",)),
    "json_quoted_key": ('{"token": "ghp_' + "a1B2c3D4e5" * 4 + '"}', ("ghp_a1B2",)),
    "json_quoted_secret": ('{"client_secret":"plainvalue987"}', ("plainvalue987",)),
    "token_space_value": ("bad token Zx9Qm2Lp7Wk4Rt", ("Zx9Qm2Lp7Wk4Rt",)),
    "userinfo_token": ("GET https://ghp_" + "a1B2c3D4e5" * 4 + "@gitlab.com/x refused", ("ghp_a1B2", "a1B2c3D4e5a1B2")),
    "userinfo_empty_user": (
        "GET https://:glpat-" + "q1w2e3r4t5y6u7i8o9p0" + "@gitlab.example/x",
        ("glpat-q1w2", "q1w2e3r4"),
    ),
    "userinfo_password_with_at": ("GET https://svc:p@ssw0rd@bus.local/v1/jobs", ("p@ssw0rd", "ssw0rd", "svc:")),
    "bare_openai": ("upstream said sk-proj-" + "Ab1Cd2Ef3Gh4Ij5Kl6Mn7", ("sk-proj-Ab1C", "Ab1Cd2Ef3")),
    "bare_github": ("hint ghp_" + "Zy9Xw8Vu7Ts6Rq5Po4Nm3Lk2Ji1Hg0Fe9Dc", ("ghp_Zy9X", "Zy9Xw8Vu7")),
    "bare_gitlab": ("hint glpat-" + "Mn7Bv6Cx5Zl4Kj3Hg2Fd", ("glpat-Mn7B", "Mn7Bv6Cx5")),
    "long_hex": ("digest " + "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08", ("9f86d081884c7d65",)),
    "long_base64": ("blob " + "QWxhZGRpbjpvcGVuIHNlc2FtZVF1aWNrQnJvd25Gb3hKdW1wc092ZXI", ("QWxhZGRpbjpvcGVu",)),
    "query_string": ("GET /v1/jobs?api_key=zzz123yyy&x=1 failed", ("zzz123yyy",)),
}


@pytest.mark.parametrize("shape", sorted(_SECRET_SHAPES))
def test_the_bus_error_redacts_every_secret_shape(shape):
    raw, leaks = _SECRET_SHAPES[shape]
    text = escalation._bus_error(_bus(error=RuntimeError(raw)))
    assert text.startswith("RuntimeError: ")
    for leaked in leaks:
        assert leaked not in text, (shape, text)
    assert "redacted" in text.lower()


def test_the_bus_error_keeps_ordinary_text_readable():
    text = escalation._bus_error(_bus(error=ConnectionRefusedError("GET http://bus.local:5005/v1/jobs: refused")))
    assert text == "ConnectionRefusedError: GET http://bus.local:5005/v1/jobs: refused"
    assert escalation._bus_error(_bus(error=TimeoutError("token refresh took too long"))).endswith("too long")


def test_a_secret_straddling_the_cap_is_redacted_before_the_cut():
    token = "ghp_" + "Zy9Xw8Vu7Ts6Rq5Po4Nm3Lk2Ji1Hg0Fe9Dc"
    for pad in range(150, 200, 7):  # the token starts before, at and after char 200 across the sweep
        text = escalation._bus_error(_bus(error=RuntimeError("x" * pad + " " + token + " tail")))
        assert len(text) <= escalation.BUS_ERROR_MAX
        assert "ghp_Zy" not in text and "Zy9Xw8" not in text, (pad, text)
    key = "sk-proj-" + "Ab1Cd2Ef3Gh4Ij5Kl6Mn7"
    text = escalation._bus_error(_bus(error=RuntimeError("y" * 175 + " Authorization: Bearer " + key)))
    assert "sk-proj" not in text and "Ab1Cd2" not in text


# ---------------------------------------------------------------------------
# an ask recorded before the owner/text change is not asked again
# ---------------------------------------------------------------------------


def test_an_ask_recorded_before_the_text_and_owner_change_is_not_asked_again(tmp_path, live):
    path = str(tmp_path / "cp.db")
    jid = "01a1c100-0020"
    r = row(jid, "merge_ready", age_h=5, status="done")
    _store(path, [r])
    # control: without a recorded ask the very same row IS asked at NOW (so the assertion below can fail)
    control_path = str(tmp_path / "control.db")
    _store(control_path, [r])
    control, _ = _tick(control_path, NOW)
    assert [e["action"] for e in control if e["rule"].endswith(":person")] == ["ask_human"]

    # the ask as the OLD code recorded it: owner "operator", the generic text; same dedupe key (repo, branch, class, rung)
    old_ask = {
        "job_id": jid,
        "rule": "escalation:ready_to_merge:person",
        "action": "ask_human",
        "tier": "needs_approval",
        "inputs": {"repo": "graeae-hive", "head_branch": r["head_branch"], "class": "ready_to_merge", "rung": 3},
        "outcome": {
            "ladder": {
                "row": jid,
                "class": "ready_to_merge",
                "rung": 3,
                "action": "ask_human",
                "would": False,
                "simulated": False,
                "human": "operator",
            },
            "question": f"{jid[:13]} graeae-hive/{r['head_branch']}: READY TO MERGE for 5 h (SLA 1 h). Decide: hold.",
            "human": "operator",
            "evidence": {"class": "ready_to_merge", "blocker": "suite_red"},
        },
    }

    async def record():
        async with runner.sqlite_connection(path) as conn:
            await runner.record_decisions(conn, "escalation", [old_ask], now=NOW - 120)
            await conn.commit()

    asyncio.run(record())
    entries, _ = _tick(path, NOW)
    assert not [e for e in entries if e["action"] == "ask_human" or e["rule"].endswith(":person")]
    summary = next(e for e in entries if e["rule"] == escalation.RULE_SUMMARY)
    out = summary["outcome"]
    # held back by the row's ask history (person_asked) or by its still-open question: either way, not asked again
    assert out["asked"] == 0 and out["waits"].get("person_asked", 0) + out["ignored"].get("open_question", 0) == 1
    asks = [d for d in _decisions(path) if d[1] == "escalation:ready_to_merge:person"]
    assert len(asks) == 1  # only the pre-change record; the new text/owner did not make a second one


# ---------------------------------------------------------------------------
# bounded work: one hostile exception message must not stall the control-plane tick
# ---------------------------------------------------------------------------

_ADVERSARIAL = {
    "a": "a" * 10_000,
    "a-": "a-" * 5_000,
    "token_a": "token " + "a" * 10_000,
    "tokentoken_eq": "tokentoken" * 1_000 + "=",
    "tokentoken": "tokentoken" * 1_000,
    "query": "?a" * 5_000,
    "pw_spaces": "pw" + " " * 10_000,
    "auth_spaces": "authorization:" + " " * 10_000,
    "auth_repeat": "authorization: " * 700,
    "bearer_spaces": "bearer" + " " * 10_000,
    "scheme_then_non_ascii": "a-" * 5_000 + "\u0436",
    "schemes": "http://" * 1_500,
    "scheme_no_at": "x://" + "a" * 10_000,
    "open_quote": 'password="' + "a" * 10_000,
    "token_space_repeat": "token " * 1_700,
    "hex_run_then_word": "f" * 9_999 + "\u0436",
}
_PATTERNS = {
    name: getattr(escalation, name)
    for name in ("_USERINFO_RE", "_AUTH_RE", "_KEY_VALUE_RE", "_SPACED_RE", "_BEARER_RE", "_QUERY_RE", "_OPAQUE_RE")
}


def _ms(fn, *args):
    import time

    start = time.perf_counter()
    fn(*args)
    return (time.perf_counter() - start) * 1000.0


@pytest.mark.parametrize("pattern", sorted(_PATTERNS))
@pytest.mark.parametrize("case", sorted(_ADVERSARIAL))
def test_no_scrub_pattern_backtracks_on_10k_adversarial_characters(pattern, case):
    text = _ADVERSARIAL[case]
    assert _ms(_PATTERNS[pattern].sub, "<redacted>", text) < 50, (pattern, case)


@pytest.mark.parametrize("case", sorted(_ADVERSARIAL))
def test_scrub_and_bus_error_stay_fast_on_hostile_text_of_any_length(case):
    for text in (_ADVERSARIAL[case], _ADVERSARIAL[case] * 10):  # 10k and 100k characters
        assert _ms(escalation._scrub, text) < 50, case
        assert _ms(escalation._bus_error, _bus(error=RuntimeError(text))) < 50, case


def test_the_scan_is_cut_before_the_patterns_run_and_the_output_cap_is_unchanged():
    out = escalation._bus_error(_bus(error=RuntimeError("w " * 600_000)))
    assert len(out) == escalation.BUS_ERROR_MAX


def test_an_exception_whose_str_raises_does_not_escape():
    class Broken(Exception):
        def __str__(self):
            raise RuntimeError("no str for you")

    assert escalation._bus_error(_bus(error=Broken())) == "Broken"


# ---------------------------------------------------------------------------
# more leak shapes, and the order of the passes
# ---------------------------------------------------------------------------

_MORE_SHAPES = {
    "quoted_value_with_space": ('password="hunter2 two" tail', ("hunter2", "two")),
    "single_quoted_value_with_space": ("secret='top secret value' tail", ("top secret", "value")),
    "json_value_with_space": ('{"api_key": "abc def ghi"}', ("abc def", "ghi")),
    "unterminated_quote": ('password="abc123def', ("abc123def",)),
    "percent_encoded_key": ("GET /x pass%77ord=abc123def", ("abc123def",)),
    "full_width_key": ("\uff50\uff41\uff53\uff53\uff57\uff4f\uff52\uff44=abc123def", ("abc123def",)),
    "non_issuer_userinfo": ("GET https://opaque123@host.local/v1/jobs refused", ("opaque123",)),
    "token_with_scheme_word": ("x-token: Bearer abc123def456", ("abc123def456",)),
}


@pytest.mark.parametrize("shape", sorted(_MORE_SHAPES))
def test_the_bus_error_redacts_more_shapes(shape):
    raw, leaks = _MORE_SHAPES[shape]
    text = escalation._bus_error(_bus(error=RuntimeError(raw)))
    for leaked in leaks:
        assert leaked not in text, (shape, text)
    assert "redacted" in text.lower()


def test_look_alike_keys_from_another_script_are_a_documented_gap():
    assert "NFKC does not fold them" in " ".join(escalation._scrub.__doc__.split())


def test_the_issuer_filter_runs_first_so_its_typed_placeholder_survives():
    """If the generic passes ran first they would swallow these shapes as ``<redacted>`` and the typed form is lost."""
    gh = escalation._scrub("hint ghp_" + "Zy9Xw8Vu7Ts6Rq5Po4Nm3Lk2Ji1Hg0Fe9Dc")
    assert gh == "hint [REDACTED:github_token]"
    uri = escalation._scrub("GET https://user:pw@host.local/x refused")
    assert (
        uri == "GET [REDACTED:basic_auth_uri] refused"
    )  # the userinfo pass would have left https://<redacted>@host...


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Authorization: Bearer abc123def456", "<redacted>"),
        ("Authorization: Bearer token=abc123def456", "<redacted>"),
        ("authorization: Basic dXNlcjpwYXNzd29yZA==", "<redacted>"),
        ("authorization=Bearer abc.def.ghi123", "<redacted>"),
        ("Authorization: Bearer password=hunter2 rest", "<redacted> rest"),
        ('password="hunter2 two" tail', "<redacted> tail"),
        ("token abc123xyz9 more", "<redacted> more"),
        ("bearer abc123def", "<redacted>"),
        ("GET https://opaque123@host.local/v1", "GET https://<redacted>@host.local/v1"),
        ("plain connection refused", "plain connection refused"),
    ],
)
def test_the_passes_compose_to_exactly_this_text(raw, expected):
    assert escalation._scrub(raw) == expected


def test_authorization_is_matched_before_the_generic_pairs():
    """``Authorization: <scheme> <value>``: the scheme word is part of the header match, the value never survives."""
    for raw in (
        "Authorization: Bearer abc123def456",
        "authorization: token Zx9Qm2Lp7Wk4Rt",
        "Authorization:Basic QQ==",
    ):
        out = escalation._scrub(raw)
        assert out == "<redacted>", (raw, out)
    assert escalation._PASSES[0] is escalation._AUTH_RE


# ---------------------------------------------------------------------------
# the question's first sentence always carries the advice
# ---------------------------------------------------------------------------


def _first_sentence(blocker, why, **extra):
    from hive.cp import decision_logic as dl

    e = _blocked_ask(blocker, why, jid="01a1c100-0012", **extra)
    q = dl.Question("escalation", e["job_id"], e["rule"], "decision_pending", NOW, outcome=e["outcome"])
    cfg = dl.config({"HIVE_DECISION_LOGIC": "on", "HIVE_DECISION_HUMAN": "jperlow"})
    job = {"id": e["job_id"], "kind": "build:zeroclaw", "status": "done", "repo": "graeae-hive"}
    return dl.escalate_verdict(q, q.job_id, cfg, now=NOW, why="ladder_person", reason=q.text, job=job).reason


@pytest.mark.parametrize("blocker", sorted(BLOCKER_TEXTS))
def test_a_very_long_branch_and_repo_cannot_push_the_advice_out(blocker):
    shown = _first_sentence(
        blocker,
        BLOCKER_TEXTS[blocker][0],
        head_branch="hv/" + "very-long-branch-segment-" * 12,
        repo="a-repository-with-a-very-long-name-indeed",
        entered_at=NOW - 9999 * H,
    )
    assert len(shown) <= 240 and BLOCKER_TEXTS[blocker][2] in shown, shown


@pytest.mark.parametrize("blocker", sorted(BLOCKER_TEXTS))
@pytest.mark.parametrize(
    "why", ["merge_train refused. then retried", "live_refused: not ready! really? yes", "a. b. c."]
)
def test_a_reason_with_a_sentence_end_cannot_end_the_first_sentence_early(blocker, why):
    shown = _first_sentence(blocker, why)
    assert BLOCKER_TEXTS[blocker][2] in shown and f"blocked by {blocker} (" in shown, shown


# ---------------------------------------------------------------------------
# the person rung is a DIGEST for a backlog (lane B decision 2026-11-14)
# ---------------------------------------------------------------------------

#: the live dry_run mix of 2026-11-14 (62 would-be questions): class, blocker, count
BACKLOG_MIX = (
    ("ready_to_merge", "suite_red", 13),
    ("ready_to_merge", "target_mismatch", 6),
    ("ready_to_merge", "suite_unknown", 7),
    ("ready_to_merge", "unclassified", 10),
    ("ready_to_merge", "needs_approval", 3),
    ("ready_to_merge", "", 4),
    ("fix_in_progress", "", 16),
    ("waiting_for_review", "", 3),
)
STATES = {
    "ready_to_merge": "merge_ready",
    "fix_in_progress": "review_changes_requested",
    "waiting_for_review": "awaiting_review",
}


def spent(mod=escalation, **kw):
    """A history whose automatic rungs are all spent, so the person rung is next."""
    return mod.RowHistory(executed=Counter({1: 1, 2: 1}), last_exec_at=NOW - 9 * H, **kw)


def backlog(mod=escalation, mix=BACKLOG_MIX, first_age_h=lambda i: 13.0 + i * 0.8, prefix="01a1e"):
    """``rows, history, blockers`` for the mix: every row stuck at the person rung, first seen ``first_age_h(i)`` old."""
    rows, history, blockers = [], {}, {}
    n = 0
    for klass, blocker, count in mix:
        for _ in range(count):
            jid = f"{prefix}{n:03d}-{n:04d}"
            age = first_age_h(n)
            rows.append(row(jid, STATES[klass], age_h=age, status="done"))
            history[jid] = spent(mod, first_age_s=age * H, first_seen_at=NOW - 60, first_mode="on")
            if blocker:
                blockers[jid] = (blocker, f"merge_train {blocker}")
            n += 1
    return rows, history, blockers


def digests(entries):
    return [e for e in entries if e["rule"] == escalation.RULE_DIGEST]


def persons(entries):
    return [e for e in entries if e["rule"].endswith(":person")]


def test_the_backlog_of_62_rows_is_ONE_digest_question_not_62():
    rows, history, blockers = backlog()
    assert len(rows) == 62
    entries, summary = run(rows, history=history, blockers=blockers)
    (d,) = digests(entries)
    assert persons(entries) == [] and len(entries) == 1
    assert d["action"] == "ask_human" and d["tier"] == "needs_approval" and d["outcome"]["human"] == "orchestrator"
    ev = d["outcome"]["evidence"]
    assert ev["rows"] == 62 and ev["by_class"] == {"ready_to_merge": 43, "fix_in_progress": 16, "waiting_for_review": 3}
    assert ev["by_blocker"] == {
        "suite_red": 13,
        "target_mismatch": 6,
        "suite_unknown": 7,
        "unclassified": 10,
        "needs_approval": 3,
        "none": 4,
    }
    assert summary["asked"] == 0 and summary["digest"] == "asked" and summary["digest_rows"] == 62


def test_the_digest_names_the_top_ten_oldest_and_where_the_full_list_lives():
    rows, history, blockers = backlog(first_age_h=lambda i: 13.0 + i)
    (d,) = digests(run(rows, history=history, blockers=blockers)[0])
    ev = d["outcome"]["evidence"]
    top = ev["top"]
    assert len(top) == 10 and [t["age_h"] for t in top] == sorted((t["age_h"] for t in top), reverse=True)
    assert top[0]["job"] == "01a1e061-0061" and top[0]["age_h"] == 74.0  # the oldest row of the fixture
    assert set(top[0]) >= {"job", "class", "age_h", "repo", "branch"}
    full = ev["full_list"]
    assert full["field"] == "outcome.digest.rows" and full["decision_job_id"] == d["job_id"]
    assert full["path"] == "/v1/cp/decisions?loop=escalation&job_id=" + d["job_id"].replace(":", "%3A")
    assert len(d["outcome"]["digest"]["rows"]) == 62  # the full list is on the decision record itself
    assert full["path"] in d["outcome"]["question"]


def test_the_digest_id_is_owner_and_number_and_the_first_sentence_carries_the_counts():
    from hive.cp import decision_logic as dl

    rows, history, blockers = backlog()
    (d,) = digests(run(rows, history=history, blockers=blockers)[0])
    assert d["job_id"] == "digest:orchestrator:1"  # no policy digest, no date: stable across both
    assert d["inputs"]["digest_key"] == d["job_id"] and d["outcome"]["digest"]["key"] == d["job_id"]
    assert d["outcome"]["digest"]["seq"] == 1 and d["outcome"]["digest"]["covered_hash"]
    q = dl.Question("escalation", d["job_id"], d["rule"], "decision_pending", NOW, outcome=d["outcome"])
    cfg = dl.config({"HIVE_DECISION_LOGIC": "on", "HIVE_DECISION_HUMAN": "jperlow"})
    verdict = dl.escalate_verdict(q, q.job_id, cfg, now=NOW, why="ladder_person", reason=q.text, job=None)
    shown = verdict.reason
    assert len(shown) <= 240 and "62 stuck rows" in shown and "ready_to_merge 43" in shown and "suite_red 13" in shown
    assert verdict.evidence["escalation"]["default_action"] == "hold"  # a ladder question is held, never abandoned
    # the synthetic job id reaches the person: no rule of the deterministic pass closes it
    assert dl.deterministic(q, dl.Facts(), now=NOW, cfg=cfg) is None


def test_a_new_row_is_asked_on_its_own_under_the_question_cap_and_never_joins_the_digest():
    rows, history, blockers = backlog(mix=(("fix_in_progress", "", 5),), first_age_h=lambda i: 9.0 + 0.1 * i)
    assert all(h.first_age_s < 12 * H for h in history.values())
    entries, summary = run(rows, history=history, blockers=blockers, questions_per_tick=2, questions_per_hour=2)
    assert digests(entries) == [] and len(persons(entries)) == 2
    assert summary["deferred"]["question_cap"] == 3 and summary["digest"] == "none"
    entries, _ = run(rows, history=history, questions_per_tick=2, questions_per_hour=2, hour_questions=2)
    assert entries == []  # the first live hour: 2 an hour, spent


def test_aged_rows_do_not_use_the_question_cap_and_fresh_rows_beside_them_still_do():
    old, history, blockers = backlog(mix=(("fix_in_progress", "", 20),))
    fresh, fresh_history, _ = backlog(
        mix=(("waiting_for_review", "", 6),), first_age_h=lambda i: 13.0 + i, prefix="01a1f"
    )
    # the waiting_for_review person window is 12 h: these rows are past it but were FIRST SEEN young
    fresh_history = {k: spent(first_age_s=3 * H + i * H) for i, k in enumerate(fresh_history)}
    entries, summary = run(
        old + fresh, history={**history, **fresh_history}, blockers=blockers, questions_per_tick=2, questions_per_hour=2
    )
    assert len(digests(entries)) == 1 and len(persons(entries)) == 2
    assert summary["digest_rows"] == 20 and summary["asked"] == 2


@pytest.mark.parametrize(
    "first_age_h,expected", [(11.9, "person"), (12.0, "digest"), (61.0, "digest"), (0.5, "person")]
)
def test_the_first_sight_age_decides_backlog_or_news(first_age_h, expected):
    r = row("01a1c200-0001", "review_changes_requested", age_h=40)
    entries, _ = run([r], history={r["job_id"]: spent(first_age_s=first_age_h * H)})
    assert [e["rule"].split(":")[-1] for e in entries] == [expected]


def test_an_unstamped_row_is_news_and_a_row_that_has_aged_since_first_sight_stays_news():
    r = row("01a1c200-0002", "review_changes_requested", age_h=60)  # 60 h old NOW, first seen at 2 h
    entries, _ = run([r], history={r["job_id"]: spent(first_age_s=2 * H)})
    assert [e["rule"] for e in entries] == ["escalation:fix_in_progress:person"]
    entries, _ = run([r], history={r["job_id"]: spent()})
    assert [e["rule"] for e in entries] == ["escalation:fix_in_progress:person"]


def _owner_covered(rows, owner="orchestrator"):
    return {owner: {r["job_id"]: r["entered_at"] for r in rows}}


def test_covered_rows_are_not_asked_again_by_marker_or_by_the_owners_ledger_set():
    rows, history, _ = backlog(mix=(("fix_in_progress", "", 6),))
    (d,) = digests(run(rows, history=history)[0])
    key = d["job_id"]
    last = {"orchestrator": NOW - 60}
    # the owner's covered set (the ledger) alone covers the rows: no marker on any row
    entries, summary = run(
        rows, history=history, digest_seq={"orchestrator": 1}, digest_last=last, digest_covered=_owner_covered(rows)
    )
    assert entries == [] and summary["waits"] == {"digested": 6}
    assert summary["digest_rows"] == 6 and summary["digest"] == "standing"  # still counted, not re-asked
    # the per-row marker alone covers them too
    covered = {k: spent(first_age_s=h.first_age_s, digested=key) for k, h in history.items()}
    entries, summary = run(rows, history=covered, digest_seq={"orchestrator": 1}, digest_last=last)
    assert entries == [] and summary["waits"] == {"digested": 6}
    # a day and a policy edit later with a refresh due: rows already covered are not "new", so nothing is asked
    entries, summary = run(
        rows, history=covered, digest_seq={"orchestrator": 1}, digest_last={"orchestrator": NOW - 25 * H}
    )
    assert entries == [] and summary["digest"] == "standing"
    # a would-digest (dry_run) covers rows for a dry_run pass only: a live pass asks the real one
    sim = {k: spent(first_age_s=h.first_age_s, sim_digested=key) for k, h in history.items()}
    entries, _ = run(rows, history=sim, mode="dry_run")
    assert entries == []
    entries, _ = run(rows, history=sim, mode="on")
    assert len(digests(entries)) == 1


def test_a_row_covered_under_another_owner_is_still_covered():
    rows, history, _ = backlog(mix=(("fix_in_progress", "", 3),))
    entries, _ = run(
        rows,
        history=history,
        digest_seq={"lane-a": 4},
        digest_last={"lane-a": NOW - 30 * H},
        digest_covered=_owner_covered(rows, "lane-a"),
    )
    assert (
        entries == []
    )  # "not in ANY previously digested set": the owner of a class can change, the backlog is the same


def test_a_row_that_re_entered_its_state_is_a_new_row_for_the_covered_set():
    rows, history, _ = backlog(mix=(("fix_in_progress", "", 3),))
    stale = {"orchestrator": {r["job_id"]: r["entered_at"] - 5 * H for r in rows}}  # covered in an EARLIER state entry
    entries, _ = run(rows, history=history, digest_seq={"orchestrator": 1}, digest_covered=stale)
    (d,) = digests(entries)
    assert d["job_id"] == "digest:orchestrator:2"


def test_a_digest_is_refreshed_with_new_rows_only_after_24h_under_the_next_number():
    rows, history, _ = backlog(mix=(("fix_in_progress", "", 6),))
    ids = list(history)
    covered = _owner_covered([r for r in rows if r["job_id"] in ids[:4]])
    for last, expect in ((NOW - 3 * H, 0), (NOW - 23.9 * H, 0), (NOW - 24 * H, 1), (NOW - 25 * H, 1)):
        entries, summary = run(
            rows,
            history=history,
            digest_seq={"orchestrator": 1},
            digest_last={"orchestrator": last},
            digest_covered=covered,
        )
        assert len(digests(entries)) == expect, last
    (d,) = digests(entries)
    assert d["outcome"]["evidence"]["rows"] == 6 and d["outcome"]["evidence"]["new_rows"] == 2  # all, 2 of them new
    assert d["job_id"] == "digest:orchestrator:2"
    _, summary = run(
        rows,
        history=history,
        digest_seq={"orchestrator": 1},
        digest_last={"orchestrator": NOW - 3 * H},
        digest_covered=covered,
    )
    assert summary["deferred"]["digest_refresh"] == 2 and summary["digest"] == "refresh_wait"  # queued, not dropped


def test_neither_a_policy_edit_nor_a_date_change_nor_an_identical_set_asks_again():
    rows, history, _ = backlog(mix=(("fix_in_progress", "", 6),))
    covered = _owner_covered(rows)
    edited = json.loads(json.dumps(escalation.DEFAULT_POLICY))
    edited["caps"]["per_tick"] = 4  # any edit changes the policy digest
    edited_policy = escalation.parse_policy(edited)
    assert edited_policy.digest != escalation.load_policy()[0].digest
    for later in (H, 24 * H, 49 * H, 400 * H):  # across UTC dates, past every refresh window
        for policy in (None, edited_policy):
            kw = {"policy": policy} if policy else {}
            entries, summary = escalation.plan(
                rows,
                escalation.Context(
                    **{
                        **vars(ctx_for(**kw)),
                        "now": NOW + later,
                        "history": history,
                        "digest_seq": {"orchestrator": 1},
                        "digest_last": {"orchestrator": NOW},
                        "digest_covered": covered,
                    }
                ),
            )
            assert entries == [] and summary["digest"] == "standing", (later, bool(policy))


def test_dry_run_shows_the_digest_and_its_counts_instead_of_62_ask_human_entries():
    rows, history, blockers = backlog()
    # in dry_run the 62 rows carry the OLD per-row would-asks (owner "operator" for 33 of them)
    sim_asked = {k: spent(first_age_s=h.first_age_s, sim_asked=True) for k, h in history.items()}
    entries, summary = run(rows, history=sim_asked, blockers=blockers, mode="dry_run")
    (d,) = entries
    assert d["rule"] == escalation.RULE_DIGEST and d["action"] == "decided" and d["tier"] == "automatic"
    assert d["outcome"]["would_action"] == "ask_human" and d["outcome"]["ladder"]["would"] is True
    assert not [e for e in entries if e["action"] == "ask_human"]
    assert summary["digest"] == "would_ask" and summary["digest_rows"] == 62
    assert summary["digest_by_class"] == {"fix_in_progress": 16, "ready_to_merge": 43, "waiting_for_review": 3}
    assert summary["digest_by_blocker"]["suite_red"] == 13 and summary["digest_by_blocker"]["none"] == 4
    assert summary["digest_key"] == d["job_id"] and summary["asked"] == 0
    json.dumps(escalation.summary_entry(summary))  # the stored summary is JSON


def test_a_would_ask_of_a_row_that_is_news_still_holds_it_in_dry_run():
    r = row("01a1c200-0003", "review_changes_requested", age_h=10)
    history = {r["job_id"]: spent(first_age_s=10 * H, sim_asked=True)}
    entries, summary = run([r], history=history, mode="dry_run")
    assert entries == [] and summary["waits"] == {"person_asked": 1}


def test_the_owner_is_the_current_policy_owner_never_the_one_in_an_older_record():
    rows, history, blockers = backlog(mix=(("ready_to_merge", "suite_red", 3), ("fix_in_progress", "", 2)))
    (d,) = digests(run(rows, history=history, blockers=blockers)[0])
    assert d["outcome"]["human"] == "orchestrator" and d["outcome"]["evidence"]["owner"] == "orchestrator"
    assert d["job_id"].startswith("digest:orchestrator:") and d["outcome"]["ladder"]["human"] == "orchestrator"
    # a policy that names someone else is followed at ask time
    raw = json.loads(json.dumps(escalation.DEFAULT_POLICY))
    raw["classes"]["ready_to_merge"]["human"] = "lane-a"
    entries, _ = escalation.plan(rows, ctx_for(policy=escalation.parse_policy(raw), history=history, blockers=blockers))
    assert sorted(e["outcome"]["human"] for e in digests(entries)) == ["lane-a", "orchestrator"]


def test_rows_with_an_open_question_and_lane_b_rows_are_never_digested():
    rows, history, blockers = backlog(mix=(("fix_in_progress", "", 4),))
    open_ids = frozenset({rows[0]["job_id"], rows[1]["job_id"]})
    entries, summary = run(rows, history=history, open_questions=open_ids)
    assert summary["ignored"] == {"open_question": 2} and summary["digest_rows"] == 2
    (d,) = digests(entries)
    assert {m["job"] for m in d["outcome"]["digest"]["rows"]}.isdisjoint(open_ids)
    lane_b = [{**r, "repo": "riskyeats"} for r in rows]
    entries, summary = run(lane_b, history=history)
    assert entries == [] and summary["ignored"] == {"lane_b": 4} and summary["digest_rows"] == 0


def test_a_ready_to_merge_row_the_train_blocks_or_drains_is_counted_in_the_digest_not_asked():
    mix = (
        ("ready_to_merge", "suite_red", 1),
        ("ready_to_merge", "conflict", 1),
        ("ready_to_merge", "hold", 1),
        ("ready_to_merge", "unclassified", 2),
    )
    rows, history, blockers = backlog(mix=mix, first_age_h=lambda i: 5.0 + i)  # all NEW (first seen young)
    draining = rows[3]["job_id"]
    held = rows[2]["job_id"]
    blockers.pop(held)  # a hold is not a blocker class of the train: it rides ``merge_hold``
    kw = {"merge_hold": frozenset({held})}
    entries, summary = run(rows, history=history, blockers=blockers, merge_active={draining: NOW - 300}, **kw)
    (d,) = digests(entries)
    assert d["outcome"]["evidence"]["by_blocker"] == {"suite_red": 1, "conflict": 1, "hold": 1, "draining": 1}
    assert [e["outcome"]["ladder"]["row"] for e in persons(entries)] == [rows[4]["job_id"]]  # only the unclassified
    assert summary["asked"] == 1 and summary["digest_by_blocker"]["draining"] == 1
    # an attempt outside the window is not "draining"
    entries, _ = run(rows, history=history, blockers=blockers, merge_active={draining: NOW - 2 * H}, **kw)
    assert len(persons(entries)) == 2 and "draining" not in digests(entries)[0]["outcome"]["evidence"]["by_blocker"]


def test_the_blocker_classes_that_go_to_the_digest_are_policy():
    rows, history, blockers = backlog(mix=(("ready_to_merge", "suite_red", 2),), first_age_h=lambda i: 5.0)
    entries, _ = escalation.plan(rows, ctx_for(policy=_typed_policy(), history=history, blockers=blockers))
    assert digests(entries) == [] and len(persons(entries)) == 2
    for bad in ({"blocker_classes": ["nope"]}, {"age_s": 0}, {"top": 0}, {"unknown": 1}, "x"):
        raw = json.loads(json.dumps(escalation.DEFAULT_POLICY))
        raw["person_digest"] = bad
        with pytest.raises(escalation.PolicyError):
            escalation.parse_policy(raw)


def test_a_digest_does_not_count_against_the_hourly_question_cap():
    rows, history, _ = backlog(mix=(("fix_in_progress", "", 3),))
    (d,) = digests(run(rows, history=history)[0])
    record = {
        "job_id": d["job_id"],
        "rule": d["rule"],
        "action": "ask_human",
        "mode": "dry_run",
        "inputs": d["inputs"],
        "outcome": d["outcome"],
        "created_at": NOW - 60,
    }
    assert escalation.hour_counts([record], NOW) == {"actions": 0, "questions": 0}
    person = {**record, "rule": "escalation:fix_in_progress:person"}
    assert escalation.hour_counts([person], NOW)["questions"] == 1


# --- first sight and the history ------------------------------------------------------------------------------------


def test_first_sight_is_stamped_once_and_the_first_live_tick_replaces_a_dry_run_stamp():
    h = escalation.RowHistory()
    h.stamp_first_sight(NOW, NOW - 30 * H, "dry_run")
    assert (h.first_age_s, h.first_mode) == (30 * H, "dry_run")
    h.stamp_first_sight(NOW + H, NOW - 30 * H, "dry_run")
    assert h.first_seen_at == NOW and h.first_age_s == 30 * H  # a second dry_run tick changes nothing
    h.stamp_first_sight(NOW + 2 * H, NOW - 30 * H, "on")  # the flip: the live ladder's first sight
    assert (h.first_seen_at, h.first_age_s, h.first_mode) == (NOW + 2 * H, 32 * H, "on")
    h.stamp_first_sight(NOW + 9 * H, NOW - 30 * H, "on")
    assert h.first_age_s == 32 * H
    h.stamp_first_sight(NOW + 9 * H, NOW - 30 * H, "dry_run")  # and back to dry_run: the live stamp stands
    assert h.first_mode == "on"


def _ledger(path):
    conn = sqlite3.connect(path)
    try:
        return {j: json.loads(s) for j, s in conn.execute("SELECT job_id, state_json FROM escalation_ledger")}
    finally:
        conn.close()


def test_the_ledger_keeps_the_first_sight_across_ticks_and_the_flip_and_restarts_with_the_state(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")
    jid = "01a1c200-0010"
    _store(path, [row(jid, "review_changes_requested", age_h=30)])
    _tick(path, NOW)  # dry_run: stamped at 30 h
    assert _ledger(path)[jid]["first_age_s"] == 30 * H and _ledger(path)[jid]["first_mode"] == "dry_run"
    _tick(path, NOW + 600)
    assert _ledger(path)[jid]["first_age_s"] == 30 * H  # later ticks do not move it
    monkeypatch.setenv("HIVE_CP_ESCALATION", "on")
    _tick(path, NOW + 1200)
    assert _ledger(path)[jid]["first_mode"] == "on" and _ledger(path)[jid]["first_age_s"] == 30 * H + 1200
    conn = sqlite3.connect(path)
    conn.execute("UPDATE lifecycle SET entered_at = ? WHERE job_id = ?", (NOW + 3 * H, jid))
    conn.commit()
    conn.close()
    _tick(path, NOW + 4 * H)
    assert _ledger(path)[jid]["first_age_s"] == H  # a new state entry starts over


# --- through the store: the flip, the dedupe, the next day ----------------------------------------------------------


def _backlog_store(path, aged=8, fresh=4, loop_mode="dry_run"):
    rows = [row(f"01a1e{i:03d}-{i:04d}", "merge_ready", age_h=30 + i, status="done") for i in range(aged)]
    rows += [row(f"01a1f{i:03d}-{1000 + i:04d}", "merge_ready", age_h=5 + i * 0.1, status="done") for i in range(fresh)]
    _store(path, rows, loop_mode=loop_mode)
    return rows


def _rules(entries):
    return [e["rule"] for e in entries if e["rule"] != escalation.RULE_SUMMARY]


def test_the_flip_asks_one_digest_and_two_new_questions_then_nothing_on_the_next_tick(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_ESCALATION", "on")
    monkeypatch.setenv("HIVE_CP_ESCALATION_QUESTIONS_PER_HOUR", "2")  # the documented first-live value
    path = str(tmp_path / "cp.db")
    _backlog_store(path)
    entries, _ = _tick(path, NOW)
    assert _rules(entries).count(escalation.RULE_DIGEST) == 1
    assert _rules(entries).count("escalation:ready_to_merge:person") == 2  # 4 new rows, 2 an hour
    (d,) = [e for e in entries if e["rule"] == escalation.RULE_DIGEST]
    assert d["outcome"]["evidence"]["rows"] == 8 and d["outcome"]["evidence"]["by_blocker"] == {"unclassified": 8}
    # the next tick, and ten minutes later: no new digest, no more questions (cap 2/h), the covered rows wait
    for step in (120, 600):
        entries, _ = _tick(path, NOW + step)
        assert _rules(entries) == []
        summary = next(e for e in entries if e["rule"] == escalation.RULE_SUMMARY)["outcome"]
        assert summary["digest"] == "standing" and summary["digest_rows"] == 8 and summary["waits"]["digested"] == 8
    stored = [r for r in _decisions(path) if r[1] == escalation.RULE_DIGEST]
    assert len(stored) == 1 and stored[0][2] == "ask_human"


def _store_more(path, r):
    conn = sqlite3.connect(path)
    conn.execute(
        "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, review_rounds, triage_class, inputs_json, "
        "updated_at) VALUES (?, ?, ?, ?, ?, 'unknown', ?, ?)",
        (
            r["job_id"],
            r["state"],
            r["entered_at"],
            r["target_branch"],
            r["review_rounds"],
            json.dumps({k: v for k, v in r.items() if k not in ("job_id", "state", "entered_at")}),
            NOW,
        ),
    )
    conn.execute(
        "INSERT INTO lifecycle_repo (job_id, repo, updated_at) VALUES (?, ?, ?)", (r["job_id"], r["repo"], NOW)
    )
    conn.commit()
    conn.close()


def _digest_rows(path):
    return [r for r in _decisions(path) if r[1] == escalation.RULE_DIGEST]


def test_an_unchanged_backlog_across_days_and_a_policy_edit_asks_nothing_new(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_ESCALATION", "on")
    path = str(tmp_path / "cp.db")
    _backlog_store(path, fresh=0)
    first, _ = _tick(path, NOW)
    assert _rules(first) == [escalation.RULE_DIGEST]
    assert [r[0] for r in _digest_rows(path)] == ["digest:orchestrator:1"]
    edited = json.loads(json.dumps(escalation.DEFAULT_POLICY))
    edited["caps"]["per_tick"] = 4  # a policy edit changes the policy digest
    policy_file = tmp_path / "policy.json"
    policy_file.write_text(json.dumps(edited), encoding="utf-8")
    # NOW is 08:00 UTC: +20 h is the next UTC date, +49 h two dates on, +400 h more; with the edited policy as well
    for step in (H, 20 * H, 25 * H, 49 * H):
        entries, _ = _tick(path, NOW + step)
        assert _rules(entries) == [], step
    monkeypatch.setenv("HIVE_CP_ESCALATION_POLICY", str(policy_file))
    for step in (50 * H, 400 * H):
        entries, _ = _tick(path, NOW + step)
        assert _rules(entries) == [], step
        summary = next(e for e in entries if e["rule"] == escalation.RULE_SUMMARY)["outcome"]
        assert summary["policy"] != first[-1]["outcome"]["policy"] and summary["digest"] == "standing"
    assert len(_digest_rows(path)) == 1


def test_new_rows_inside_24h_queue_and_after_24h_one_refreshed_digest_is_asked(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_ESCALATION", "on")
    path = str(tmp_path / "cp.db")
    _backlog_store(path, fresh=0)
    _tick(path, NOW)
    _store_more(path, row("01a1e999-9999", "merge_ready", age_h=60, status="done"))
    for step in (H, 20 * H, 23 * H):  # inside 24 h of the first digest (and one of them on the next UTC date)
        entries, _ = _tick(path, NOW + step)
        summary = next(e for e in entries if e["rule"] == escalation.RULE_SUMMARY)["outcome"]
        assert _rules(entries) == [] and summary["digest"] == "refresh_wait", step
        assert summary["deferred"]["digest_refresh"] == 1  # the row queues, it is not dropped
    entries, _ = _tick(path, NOW + 25 * H)
    assert _rules(entries) == [escalation.RULE_DIGEST]
    entries, _ = _tick(path, NOW + 26 * H)
    assert _rules(entries) == []
    stored = _digest_rows(path)
    assert [r[0] for r in stored] == ["digest:orchestrator:1", "digest:orchestrator:2"]
    refreshed = json.loads(stored[1][4])
    assert refreshed["evidence"]["rows"] == 9 and refreshed["evidence"]["new_rows"] == 1
    assert refreshed["digest"]["seq"] == 2


def test_the_covered_set_is_in_the_ledger_and_survives_the_decisions_prune(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_ESCALATION", "on")
    path = str(tmp_path / "cp.db")
    rows = _backlog_store(path, fresh=0)
    _tick(path, NOW)
    _tick(path, NOW + 600)  # the next tick writes the ledger from the recorded digest
    state = _ledger(path)["digest-owner:orchestrator"]
    assert state["seq"] == 1 and state["key"] == "digest:orchestrator:1" and state["asked_at"] == NOW
    assert sorted(state["covered"]) == sorted(r["job_id"] for r in rows) and state["covered_hash"]
    conn = sqlite3.connect(path)
    conn.execute("DELETE FROM decisions WHERE rule LIKE 'escalation:%'")  # the decisions prune
    conn.execute("DELETE FROM escalation_ledger WHERE job_id NOT LIKE 'digest-owner:%'")  # and the per-row facts
    conn.commit()
    conn.close()
    for step in (30 * H, 60 * H):
        entries, _ = _tick(path, NOW + step)
        assert _rules(entries) == [], "the ledger alone says these rows were digested"
    _store_more(path, row("01a1e999-9999", "merge_ready", age_h=80, status="done"))
    entries, _ = _tick(path, NOW + 61 * H)
    (d,) = [e for e in entries if e["rule"] == escalation.RULE_DIGEST]
    assert d["job_id"] == "digest:orchestrator:2" and d["outcome"]["evidence"]["new_rows"] == 1


def test_a_ledger_write_failure_after_the_question_never_makes_a_duplicate_digest(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_ESCALATION", "on")
    path = str(tmp_path / "cp.db")
    _backlog_store(path, fresh=0)
    writes = []

    async def failing_write(conn, owner, body, state, now):
        writes.append(owner)
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(escalation, "_write_digest_ledger", failing_write)
    first, _ = _tick(path, NOW)  # the digest question is recorded; marking it in the ledger fails
    assert _rules(first) == [escalation.RULE_DIGEST]
    for step in (60, 3600 + 120, 30 * H):  # next ticks, still failing: re-derived from the question's own record
        entries, _ = _tick(path, NOW + step)
        assert _rules(entries) == [], step
        assert writes and "digest-owner:orchestrator" not in _ledger(path)  # the write was tried and failed
        summary = next(e for e in entries if e["rule"] == escalation.RULE_SUMMARY)["outcome"]
        assert summary["digest"] == "standing" and summary["waits"]["digested"] == 8
    assert len(_digest_rows(path)) == 1
    monkeypatch.undo()
    monkeypatch.setenv("HIVE_CP_ESCALATION", "on")
    _tick(path, NOW + 31 * H)  # the write works again: the marking is completed from the question
    state = _ledger(path)["digest-owner:orchestrator"]
    assert state["seq"] == 1 and len(state["covered"]) == 8
    assert len(_digest_rows(path)) == 1


def test_a_wholly_unwritable_ledger_still_asks_the_digest_once(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_ESCALATION", "on")
    monkeypatch.setattr(escalation, "LEDGER_DDL", "THIS IS NOT SQL")  # neither ledger can be read or written
    path = str(tmp_path / "cp.db")
    _backlog_store(path, fresh=0)
    first, _ = _tick(path, NOW)
    assert _rules(first) == [escalation.RULE_DIGEST]
    for step in (60, 30 * H):
        entries, _ = _tick(path, NOW + step)
        assert _rules(entries) == [], step
    assert len(_digest_rows(path)) == 1


def test_dry_run_records_one_would_digest_and_keeps_summarising_it(tmp_path):
    path = str(tmp_path / "cp.db")
    _backlog_store(path)
    entries, _ = _tick(path, NOW)
    (d,) = [e for e in entries if e["rule"] == escalation.RULE_DIGEST]
    assert d["action"] == "decided" and d["outcome"]["ladder"]["would"] is True
    assert not [e for e in entries if e["action"] == "ask_human"]
    entries, _ = _tick(path, NOW + 3600 + 120)  # an hour on: the record is not repeated
    assert escalation.RULE_DIGEST not in _rules(entries)
    summary = next(e for e in entries if e["rule"] == escalation.RULE_SUMMARY)["outcome"]
    assert summary["digest"] == "standing" and summary["digest_rows"] == 8
    assert summary["digest_by_class"] == {"ready_to_merge": 8}


def test_old_would_asks_with_the_old_owner_do_not_decide_the_owner_or_hide_the_backlog(tmp_path):
    path = str(tmp_path / "cp.db")
    rows = _backlog_store(path, aged=5, fresh=0)
    old = [
        {
            "job_id": r["job_id"],
            "rule": "escalation:ready_to_merge:person",
            "action": "decided",
            "tier": "automatic",
            "inputs": {"repo": r["repo"], "head_branch": r["head_branch"], "class": "ready_to_merge", "rung": 3},
            "outcome": {
                "ladder": {
                    "row": r["job_id"],
                    "class": "ready_to_merge",
                    "rung": 3,
                    "action": "ask_human",
                    "would": True,
                    "simulated": True,
                    "human": "operator",
                },
                "question": f"{r['job_id'][:13]} READY TO MERGE for 30 h",
                "human": "operator",
            },
        }
        for r in rows
    ]

    async def record():
        async with runner.sqlite_connection(path) as conn:
            await runner.record_decisions(conn, "escalation", old, now=NOW - 7200)
            await conn.commit()

    asyncio.run(record())
    entries, _ = _tick(path, NOW)
    (d,) = [e for e in entries if e["rule"] == escalation.RULE_DIGEST]
    assert d["outcome"]["human"] == "orchestrator" and "operator" not in json.dumps(d["outcome"])
    assert d["outcome"]["evidence"]["rows"] == 5


def test_a_live_tick_records_the_digest_as_a_question_and_executes_nothing(tmp_path, live):
    path = str(tmp_path / "cp.db")
    _backlog_store(path, aged=6, fresh=0, loop_mode="live")
    _, out = _tick(path, NOW, client=FakeClient())
    assert out["live_executed"] == 0
    stored = [r for r in _decisions(path) if r[1] == escalation.RULE_DIGEST]
    assert len(stored) == 1 and stored[0][2] == "ask_human"
    _tick(path, NOW + 300, client=FakeClient())
    assert [r for r in _decisions(path) if r[1] == escalation.RULE_DIGEST] == stored


def test_an_open_question_read_from_the_store_keeps_an_aged_row_out_of_the_digest(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_ESCALATION", "on")
    path = str(tmp_path / "cp.db")
    rows = _backlog_store(path, aged=3, fresh=0)

    async def ask():
        async with runner.sqlite_connection(path) as conn:
            await runner._insert_decision(  # noqa: SLF001
                conn,
                job_id=rows[0]["job_id"],
                loop="disposition",
                rule="unknown",
                action="ask_human",
                tier="needs_approval",
                mode="dry_run",
                inputs={},
                outcome={"question": "x y"},
                timestamp=NOW - 60,
            )
            await conn.commit()

    asyncio.run(ask())
    entries, _ = _tick(path, NOW)
    (d,) = [e for e in entries if e["rule"] == escalation.RULE_DIGEST]
    assert d["outcome"]["evidence"]["rows"] == 2
    assert rows[0]["job_id"] not in {m["job"] for m in d["outcome"]["digest"]["rows"]}


# ---------------------------------------------------------------------------
# lane B review of the digest (2026-11-14): draining, the question text, NaN, hold, the list cap, a corrupt row
# ---------------------------------------------------------------------------


def _insert_train(path, job, *, rule, action, mode, outcome, at, inputs=None):
    async def go():
        async with runner.sqlite_connection(path) as conn:
            await runner._insert_decision(  # noqa: SLF001
                conn,
                job_id=job,
                loop="merge_train",
                rule=rule,
                action=action,
                tier="automatic",
                mode=mode,
                inputs=inputs or {},
                outcome=outcome,
                timestamp=at,
            )
            await conn.commit()

    asyncio.run(go())


def scenario_merge_facts(mod, tmp) -> dict[str, bool]:
    """``_merge_facts`` over one store: which rows are draining, and what a named hold does to the blocker."""
    import os

    path = os.path.join(tmp, "merge.db")
    names = ("live", "dry", "dry2", "refused", "refused2", "failed", "hold")
    jobs = {n: f"01a1c4{i:02d}-0000" for i, n in enumerate(names)}
    _store(path, [row(j, "merge_ready", age_h=5, status="done") for j in jobs.values()], loop_mode="dry_run")
    for name, mode, outcome in (
        ("live", "live", {"executed": True}),
        ("dry", "dry_run", {"dry_run": True}),
        ("dry2", "dry_run", {"executed": True}),  # contradictory, but a dry_run record is never an attempt
        ("refused", "live", {"live_refused": "action_not_allowed"}),
        ("refused2", "live", {"executed": True, "live_refused": "budget_exhausted"}),
        ("failed", "live", {"executed": False, "error": "boom"}),
    ):
        _insert_train(
            path, jobs[name], rule="merge_train:merge_lane", action="merge", mode=mode, outcome=outcome, at=NOW - 100
        )
    _insert_train(
        path,
        jobs["hold"],
        rule="merge_train:needs_strong_review:operator_hold",
        action="wait",
        mode="dry_run",
        outcome={},
        at=NOW - 100,
    )

    async def go():
        async with runner.sqlite_connection(path) as conn:
            rows = await runner.lifecycle_rows(conn)
            return await mod._merge_facts(conn, rows, NOW)  # noqa: SLF001

    blockers, active, holds = asyncio.run(go())
    return {
        "only_live_executed_calls_are_draining": set(active) == {jobs["live"]} and active[jobs["live"]] == NOW - 100,
        "a_named_hold_does_not_relabel_the_blocker": blockers[jobs["hold"]][0] == "needs_approval"
        and set(holds) == {jobs["hold"]},
    }


def scenario_text_the_person_sees(mod_dl, entry) -> dict[str, bool]:
    """The digest question as a person gets it: the decision logic's escalation and its 300-char resolution row."""
    q = mod_dl.Question("escalation", entry["job_id"], entry["rule"], "decision_pending", NOW, outcome=entry["outcome"])
    cfg = mod_dl.config({"HIVE_DECISION_LOGIC": "on", "HIVE_DECISION_HUMAN": "jperlow"})
    verdict = mod_dl.escalate_verdict(q, q.job_id, cfg, now=NOW, why="ladder_person", reason=q.text, job=None)
    resolved = mod_dl.resolution_row(q, verdict)["outcome"]
    path = entry["outcome"]["evidence"]["full_list"]["path"]
    return {
        "full_list_path_survives_the_300_cut": path in resolved["source_question"],
        "person_is_shown_the_full_list_path": path in verdict.evidence["escalation"]["question"],
        "resolution_row_keeps_the_ten_oldest": len(resolved["evidence"].get("top") or ()) == 10
        and resolved["evidence"]["full_list"]["path"] == path,
    }


def scenario_list_cap(mod) -> dict[str, bool]:
    """More covered rows than the detailed list holds: every one is still marked covered."""
    from unittest import mock

    rows, history, _ = backlog(mod, mix=(("fix_in_progress", "", 12),))
    policy, _ = mod.load_policy()
    with mock.patch.object(mod, "DIGEST_LIST_MAX", 5):
        entries, _ = mod.plan(rows, mod.Context(now=NOW, policy=policy, mode="on", history=history, children={}))
    (d,) = [e for e in entries if e["rule"] == "escalation:digest"]
    entered = {r["job_id"]: r["entered_at"] for r in rows}
    marked: dict = {}
    facts = mod.fold_digests([{**d, "created_at": NOW, "outcome": d["outcome"]}], entered, marked)
    again, summary = mod.plan(
        rows,
        mod.Context(
            now=NOW + 40 * H,
            policy=policy,
            mode="on",
            history=history,
            children={},
            digest_seq=facts.real.seq,
            digest_last=facts.real.last,
            digest_covered=facts.real.covered,
        ),
    )
    return {
        "the_detailed_list_is_capped_but_the_ids_are_not": len(d["outcome"]["digest"]["rows"]) == 5
        and len(d["outcome"]["digest"]["ids"]) == 12,
        "every_row_beyond_the_cap_is_covered": len(facts.real.covered["orchestrator"]) == 12,
        "no_refresh_is_forced_by_rows_beyond_the_cap": again == [] and summary["digest"] == "standing",
    }


def scenario_nan_policy(mod) -> dict[str, bool]:
    bad = []
    for path, value in (
        (("caps", "per_tick"), float("nan")),
        (("caps", "retry_s"), float("inf")),
        (("person_digest", "age_s"), float("nan")),
        (("person_digest", "refresh_s"), float("inf")),
        (("person_digest", "merge_active_s"), float("nan")),
        (("classes", "fix_in_progress", "sla_s"), float("nan")),
    ):
        raw = json.loads(json.dumps(mod.DEFAULT_POLICY))
        node = raw
        for part in path[:-1]:
            node = node[part]
        node[path[-1]] = value
        try:
            mod.parse_policy(raw)
        except mod.PolicyError:
            continue
        bad.append(path)
    # the JSON spelling a hand edit would use
    text = json.dumps(mod.DEFAULT_POLICY).replace('"age_s": 43200', '"age_s": NaN')
    try:
        mod.parse_policy(json.loads(text))
        bad.append("json NaN")
    except mod.PolicyError:
        pass
    return {"a_non_finite_number_is_not_a_valid_policy": bad == []}


def scenario_ledger_resilience(mod, tmp) -> dict[str, bool]:
    """A corrupt ledger row costs only itself; a pruned digest decision is still known from the rows' markers."""
    import os
    from unittest import mock

    out: dict[str, bool] = {}
    path = os.path.join(tmp, "corrupt.db")
    rows = _backlog_store(path, aged=3, fresh=0)
    with mock.patch.dict(os.environ, {"HIVE_CP_ESCALATION": "on"}):
        _tick_mod(mod, path, NOW)
        _tick_mod(mod, path, NOW + 600)
        bad, good = rows[0]["job_id"], rows[1]["job_id"]
        before = _ledger(path)[good]
        conn = sqlite3.connect(path)
        corrupt = dict(_ledger(path)[bad], first_age_s="garbage", executed={"1": "x"})
        conn.execute("UPDATE escalation_ledger SET state_json = ? WHERE job_id = ?", (json.dumps(corrupt), bad))
        conn.commit()
        conn.close()
        _tick_mod(mod, path, NOW + 1200)
        after = _ledger(path)
        out["a_corrupt_row_does_not_abort_the_ledger_sync"] = (
            isinstance(after[bad]["first_age_s"], float)  # repaired from the fresh sight
            and after[good]["first_seen_at"] == before["first_seen_at"]
            and after[good]["digested"] == before["digested"]
        )

    pruned = os.path.join(tmp, "pruned.db")
    _backlog_store(pruned, aged=3, fresh=0)
    with mock.patch.dict(os.environ, {"HIVE_CP_ESCALATION": "on"}):
        _tick_mod(mod, pruned, NOW)
        _tick_mod(mod, pruned, NOW + 600)
        conn = sqlite3.connect(pruned)
        conn.execute("DELETE FROM decisions WHERE rule LIKE 'escalation:%'")  # the decision is pruned
        conn.execute("DELETE FROM escalation_ledger WHERE job_id LIKE 'digest-owner:%'")  # and the owner's ledger row
        conn.commit()
        conn.close()
        out["per_row_digested_marker_alone_keeps_the_rows_covered"] = _tick_mod(mod, pruned, NOW + 30 * H) == []
    return out


def scenario_flip_same_day(mod, tmp) -> dict[str, bool]:
    """dry_run first, ``on`` an hour later on the same UTC date: the real digest is still asked once.

    Also with an unwritable ledger: then the answer comes from the decisions alone, and the would-digest of the
    dry_run pass must not stand in for the real one there either.
    """
    import os
    from unittest import mock

    def flip(path):
        _backlog_store(path, aged=4, fresh=0)
        with mock.patch.dict(os.environ):
            os.environ.pop("HIVE_CP_ESCALATION", None)  # dry_run
            would = _tick_mod(mod, path, NOW)
        with mock.patch.dict(os.environ, {"HIVE_CP_ESCALATION": "on"}):
            real = _tick_mod(mod, path, NOW + H)
            again = _tick_mod(mod, path, NOW + 2 * H)
        return (
            [e["action"] for e in would] == ["decided"]
            and [e["action"] for e in real] == ["ask_human"]
            and real[0]["job_id"] == "digest:orchestrator:1"
            and again == []
        )

    healthy = flip(os.path.join(tmp, "flip.db"))
    with mock.patch.object(mod, "LEDGER_DDL", "THIS IS NOT SQL"):
        unwritable = flip(os.path.join(tmp, "flip2.db"))
    return {
        "same_day_flip_asks_the_real_digest": healthy,
        "same_day_flip_asks_the_real_digest_with_an_unwritable_ledger": unwritable,
    }


def scenario_fold_boundary(mod) -> dict[str, bool]:
    """A digest covers a row only in the state entry it was in: entered before or at the record, not after."""
    at = NOW - 60
    record = {
        "rule": "escalation:digest",
        "job_id": "digest:orchestrator:1",
        "created_at": at,
        "outcome": {
            "ladder": {"would": False},
            "digest": {"key": "digest:orchestrator:1", "owner": "orchestrator", "ids": ["a", "b", "c"]},
        },
    }
    facts = mod.fold_digests([record], {"a": at, "b": at + 1, "c": at - 1}, {})
    return {
        "fold_covers_exactly_the_rows_entered_at_or_before_the_record": set(facts.real.covered["orchestrator"])
        == {"a", "c"}
    }


def _guarded(label: str, thunk) -> dict[str, bool]:
    """A scenario that crashes under a mutant is a property that failed, not a test error."""
    try:
        return thunk()
    except Exception:  # noqa: BLE001
        return {f"{label}_did_not_crash": False}


def review_properties(mod) -> dict[str, bool]:
    import tempfile

    from hive.cp import decision_logic

    out: dict[str, bool] = {}

    def held_plan():
        held_row = row("01a1c500-0003", "merge_ready", age_h=6, status="done")
        entries, summary = mod.plan(
            [held_row],
            mod.Context(
                now=NOW,
                policy=mod.load_policy()[0],
                mode="on",
                history={held_row["job_id"]: spent(mod, first_age_s=5 * H)},
                merge_hold=frozenset({held_row["job_id"]}),
                children={},
            ),
        )
        return {
            "a_named_hold_is_a_digest_member": [e["rule"] for e in entries] == ["escalation:digest"]
            and summary["digest_by_blocker"] == {"hold": 1}
        }

    def text_the_person_sees():
        rows, history, blockers = backlog(mod, first_age_h=lambda i: 13.0 + i)
        entries, _ = mod.plan(
            rows,
            mod.Context(
                now=NOW, policy=mod.load_policy()[0], mode="on", history=history, blockers=blockers, children={}
            ),
        )
        (entry,) = [e for e in entries if e["rule"] == "escalation:digest"]
        return scenario_text_the_person_sees(decision_logic, entry)

    with tempfile.TemporaryDirectory() as tmp:
        out.update(_guarded("merge_facts", lambda: scenario_merge_facts(mod, tmp)))
        out.update(_guarded("ledger_resilience", lambda: scenario_ledger_resilience(mod, tmp)))
        out.update(_guarded("same_day_flip", lambda: scenario_flip_same_day(mod, tmp)))
    out.update(_guarded("text", text_the_person_sees))
    out.update(_guarded("hold_label", held_plan))
    out.update(_guarded("list_cap", lambda: scenario_list_cap(mod)))
    out.update(_guarded("nan_policy", lambda: scenario_nan_policy(mod)))
    out.update(_guarded("fold_boundary", lambda: scenario_fold_boundary(mod)))
    return out


def test_the_merge_trains_draining_counts_only_live_executed_calls_and_a_hold_only_labels(tmp_path):
    got = scenario_merge_facts(escalation, str(tmp_path))
    assert got == {"only_live_executed_calls_are_draining": True, "a_named_hold_does_not_relabel_the_blocker": True}


def test_a_dry_run_or_refused_merge_leaves_a_needs_approval_row_on_the_age_rule():
    """The row the train only re-proposes hourly is not "draining": it is NEW/BACKLOG by its first sight."""
    r = row("01a1c500-0001", "merge_ready", age_h=40, status="done")
    history = {r["job_id"]: spent(first_age_s=40 * H)}
    entries, _ = run([r], history=history, blockers={r["job_id"]: ("needs_approval", "x")})
    assert [e["rule"] for e in entries] == [escalation.RULE_DIGEST]  # backlog by age, label "none"-class
    young = {r["job_id"]: spent(first_age_s=5 * H)}
    entries, _ = run([r], history=young, blockers={r["job_id"]: ("needs_approval", "x")})
    assert [e["rule"] for e in entries] == ["escalation:ready_to_merge:person"]  # news: asked, not "draining"
    entries, _ = run(
        [r], history=young, blockers={r["job_id"]: ("needs_approval", "x")}, merge_active={r["job_id"]: NOW - 60}
    )
    assert [e["rule"] for e in entries] == [escalation.RULE_DIGEST]  # a live executed attempt IS draining


def test_a_named_hold_labels_the_digest_but_the_needs_approval_rung_still_runs():
    r = row("01a1c500-0002", "merge_ready", age_h=2, status="done", approve_models_at_head=[])
    ctx = {"blockers": {r["job_id"]: ("needs_approval", "x")}, "merge_hold": frozenset({r["job_id"]})}
    entries, _ = run([r], **ctx)
    assert [e["rule"] for e in entries] == ["escalation:ready_to_merge:r1"]  # rung 1: the review is not eaten
    old = {r["job_id"]: spent(first_age_s=5 * H)}
    r = {**r, "entered_at": NOW - 6 * H}
    entries, summary = run([r], history=old, **ctx)
    assert [e["rule"] for e in entries] == [escalation.RULE_DIGEST] and summary["digest_by_blocker"] == {"hold": 1}


def test_the_digest_question_a_person_sees_keeps_the_full_list_and_the_ten_oldest():
    from hive.cp import decision_logic as dl

    rows, history, blockers = backlog(first_age_h=lambda i: 13.0 + i)
    (d,) = digests(run(rows, history=history, blockers=blockers)[0])
    assert d["outcome"]["question"].index("Full list") < 300 and "62 stuck rows" in d["outcome"]["question"][:240]
    assert scenario_text_the_person_sees(dl, d) == {
        "full_list_path_survives_the_300_cut": True,
        "person_is_shown_the_full_list_path": True,
        "resolution_row_keeps_the_ten_oldest": True,
    }


def test_a_non_finite_policy_number_is_rejected():
    assert scenario_nan_policy(escalation) == {"a_non_finite_number_is_not_a_valid_policy": True}


def test_rows_beyond_the_list_cap_are_all_covered_and_force_no_refresh():
    assert all(scenario_list_cap(escalation).values())


def test_a_corrupt_ledger_row_costs_only_itself_and_a_pruned_decision_leaves_the_markers(tmp_path):
    assert all(scenario_ledger_resilience(escalation, str(tmp_path)).values())


def test_a_same_day_dry_run_to_on_flip_asks_the_real_digest(tmp_path):
    assert all(scenario_flip_same_day(escalation, str(tmp_path)).values())


def test_fold_digests_covers_a_row_only_in_the_state_entry_the_digest_saw():
    assert all(scenario_fold_boundary(escalation).values())
