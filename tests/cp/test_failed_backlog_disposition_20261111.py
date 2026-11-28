"""The failed backlog drains (2026-11-11): every ``failed`` row ends ACTED, CLOSED or ASKED, never parked silently.

Characterised against the 64 ``status=failed`` rows of the bus on 2026-11-11
(``tests/cp/fixtures/failed_backlog_20261111.json``: the real rows reduced to the
fields the classifiers read, identities and addresses replaced). What they proved:

* 40 rows were labelled ``reviewer_unavailable`` while their tails said the
  author's model provider failed (or was unreachable, or refused the context),
  the finalizer could not commit, or the review diff was over zoder's limit --
  ``loop_outcome`` read them as ``author_failed`` (parentless, so a stage
  resubmit nothing executes) or ``empty_diff`` (parked for ever);
* 23 of them were CHILDREN (a fix round's ``parent_job_id``) and 10 were
  report rows, both outside the orphan stage's population: nobody owned them;
* six ``delivery_integrity_check_failed`` rows matched the v2 table's R3 park
  first every tick and spent the stage cap of three on parks nothing would
  ever execute, so the stage never ran for the rows behind them;
* the one remedy the stage emits (``resubmit_orphan_failure``) is not on the
  disposition allow-list, so even the eight rows it decided were refused;
* ~8,000 settled rows re-recorded their unchanged ``terminal`` park every hour:
  ~500 "new" decisions a tick, the per-tick cap hit every tick.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from hive.cp import decision_logic, disposition, live_registry, orphan_failures, runner, v2_rules

FIXTURE = Path(__file__).parent / "fixtures" / "failed_backlog_20261111.json"
JOBS: list[dict] = json.loads(FIXTURE.read_text())["jobs"]
BY_ID = {job["id"]: job for job in JOBS}
#: well after the newest failure: every backoff has passed
NOW = max(float(job.get("ended_at") or 0) for job in JOBS) + 2 * 3600.0
LANE_B = {job["id"] for job in JOBS if disposition._lane_b_row(job)}


def job(prefix: str) -> dict:
    hits = [j for j in JOBS if j["id"].startswith(prefix)]
    assert len(hits) == 1, f"{prefix}: {len(hits)} rows"
    return hits[0]


def parents_of(jobs: list[dict], status: str = "needs-review") -> list[dict]:
    """One OPEN parent per child in ``jobs`` (the parents were not failed, so the listing did not carry them)."""
    ids = {str(j.get("parent_job_id") or "") for j in jobs} - {""}
    return [{"id": pid, "kind": "build:zeroclaw", "status": status, "repo": "graeae-hive"} for pid in sorted(ids)]


def life_row(j: dict) -> dict:
    """The lifecycle reconstruction the tick hands the engine (``runner.lifecycle_rows``' columns)."""
    facts = runner.delivered_run_facts(j)
    res = j.get("result") if isinstance(j.get("result"), dict) else {}
    return {
        "job_id": j["id"],
        "state": "closed",
        "status": j["status"],
        "repo": j.get("repo"),
        "kind": j.get("kind"),
        "head_branch": j.get("head_branch"),
        "base_branch": j.get("base_branch"),
        "head_sha": res.get("head_sha"),
        "failure_reason": res.get("failure_reason"),
        "failure_text": runner.failure_text(j),
        "total_cost": runner.total_cost(j),
        "output_tail": facts["output_tail"],
        "has_commits": facts["has_commits"],
        "pushed": facts["pushed"],
        "author_elapsed_s": facts["author_elapsed_s"],
        "author_changed_nothing": facts["author_changed_nothing"],
        "delivered_remote_verified": facts["delivered_remote_verified"],
        "final_verdict": facts["final_verdict"],
        "retry_count": j.get("retry_count"),
        "max_retries": j.get("max_retries"),
        "ended_at": j.get("ended_at"),
        "entered_at": j.get("ended_at"),
        "claimed_host": orphan_failures.failed_host(j),
        "lane_b_excluded": j["id"] in LANE_B,
    }


def tick(tmp_path, rows, jobs, *, now=NOW):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            reads = runner.BusReads(jobs, default_host_caps_file=False)
            decisions, _reason = await runner.decide_disposition(conn, rows, now=now, bus=reads)
            return decisions

    return asyncio.run(scenario())


def by_job(decisions):
    return {d["job_id"]: d for d in decisions if d.get("job_id")}


# ---------------------------------------------------------------------------
# (2) the proven cause beats the label
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# (2) the disposition follows the class
# ---------------------------------------------------------------------------


def _decision(prefix: str, *, parent_status: str | None = "needs-review", now: float = NOW) -> dict:
    row = job(prefix)
    parent = (
        {"id": row["parent_job_id"], "status": parent_status} if row.get("parent_job_id") and parent_status else None
    )
    return orphan_failures.orphan_failure_decision(row, now=now, parent=parent)


def test_a_provider_failure_is_retried_once_on_another_coder_route():
    row = job("01a1cc65-3aba")  # parentless, retry 0/2
    decision = _decision("01a1cc65-3aba")
    assert decision["action"] == orphan_failures.ACT_RESUBMIT
    assert decision["rule"] == "orphan_failure:provider_failed"
    assert decision["evidence"]["avoid_models"] == [row["claimed_model"]]
    assert decision["evidence"]["route_change"] is True
    assert decision["failed_hosts"] == [orphan_failures.failed_host(row)]


def test_a_fix_round_child_is_in_the_population_now():
    row = job("01a1cc7a-0c4b")  # a child (parent_job_id set), provider failed, retry 0/2
    assert row["parent_job_id"]
    assert orphan_failures.in_population(row)
    decision = _decision("01a1cc7a-0c4b")
    assert decision["action"] == orphan_failures.ACT_RESUBMIT
    assert decision["evidence"]["parent_job_id"] == row["parent_job_id"]


def test_a_review_child_that_could_not_push_its_verdict_is_resubmitted_then_closed():
    spent = job("01a1cc48-9401")  # review_push_failed, retry 2/2: the budget is spent
    decision = _decision("01a1cc48-9401")
    assert decision["action"] == orphan_failures.ACT_CLOSE
    assert decision["evidence"]["close_reason"] == orphan_failures.CLOSE_REASON_REPORT
    fresh = {**spent, "retry_count": 0}
    parent = {"id": spent["parent_job_id"], "status": "needs-review"}
    retry = orphan_failures.orphan_failure_decision(fresh, now=NOW, parent=parent)
    assert retry["action"] == orphan_failures.ACT_RESUBMIT
    assert retry["rule"] == "orphan_failure:review_push_failed"


def test_a_report_whose_parent_is_settled_or_unknown_is_left_to_the_review_timers():
    assert _decision("01a1cc48-9401", parent_status="cancelled") is None
    assert _decision("01a1cc48-9401", parent_status=None) is None


def test_an_attribution_trailer_is_a_question_naming_the_commits_never_a_merge():
    row = job("01a1c855-a00f")
    decision = _decision("01a1c855-a00f")
    assert decision["action"] == orphan_failures.ACT_ASK
    assert decision["tier"] == "needs_approval"
    assert decision["rule"] == "orphan_failure:ai_attribution_trailer:needs_human"
    commits = orphan_failures.offending_commits(row)
    assert commits and all(sha[:12] in decision["question"] for sha in commits)
    assert "never merge as is" in decision["question"]


def test_an_empty_diff_review_is_closed_with_evidence():
    decision = _decision("01a1cc75-2abb")
    assert decision["action"] == orphan_failures.ACT_CLOSE
    assert decision["evidence"]["close_reason"] == "failed_row_empty_diff"
    assert decision["evidence"]["close_reason"] in live_registry.FAILED_ROW_CLOSE_REASONS


def test_suite_unmeasurable_and_loop_unresolved_and_clone_errors_get_one_retry_then_a_person():
    # the verify child spent its budget (2/2): its report is closed, the verifier re-submits for the parent
    assert _decision("01a1cc8b-f9b7")["action"] == orphan_failures.ACT_CLOSE
    unresolved = _decision("01a1cb84-c926")  # loop_unresolved build child, retry 0/2
    assert unresolved["action"] == orphan_failures.ACT_RESUBMIT and unresolved["rule"].endswith("loop_unresolved")
    transport = _decision("01a1c8fc-7f47")  # clone_transport_error, retry 0/2
    assert transport["action"] == orphan_failures.ACT_RESUBMIT
    once = {**job("01a1c8fc-7f47"), "retry_count": 1}
    parent = {"id": once["parent_job_id"], "status": "needs-review"}
    asked = orphan_failures.orphan_failure_decision(once, now=NOW, parent=parent)
    assert asked["action"] == orphan_failures.ACT_ASK
    assert "one retry elsewhere is spent" in asked["question"]


def test_a_reviewer_fault_holds_for_its_backoff_then_resubmits():
    row = job("01a1cc67-d46f")
    held = orphan_failures.orphan_failure_decision(row, now=float(row["ended_at"]) + 60)
    assert held["action"] == "wait" and held["rule"] == "orphan_failure:reviewer_unavailable:hold"
    later = orphan_failures.orphan_failure_decision(row, now=NOW)
    assert later["action"] == orphan_failures.ACT_RESUBMIT


def test_review_too_large_and_finalizer_error_are_questions_for_a_person():
    too_large = _decision("01a1cc15-a2d4")
    assert too_large["action"] == orphan_failures.ACT_ASK and "review_too_large" in too_large["rule"]
    finalizer = _decision("01a1cc61-aa68")
    assert finalizer["action"] == orphan_failures.ACT_ASK and "finalizer_error" in finalizer["rule"]


def test_review_overreach_is_a_question_with_the_reason():
    row = {**job("01a1cc48-9401"), "result": {"failure_reason": "review_overreach", "error": "pushed to hv/x"}}
    decision = orphan_failures.orphan_failure_decision(
        row, now=NOW, parent={"id": row["parent_job_id"], "status": "needs-review"}
    )
    assert decision["action"] == orphan_failures.ACT_ASK
    assert "pushed to hv/x" in decision["question"]


def test_delivery_integrity_is_left_to_the_redo_superseded_and_r3_stages():
    decision = _decision("01a1cc3a-fad6")
    assert decision["action"] == "wait"
    assert decision["rule"] == "orphan_failure:delivery_integrity_check_failed:leave"


def test_a_spent_submitter_budget_is_asked_about_not_called_for():
    row = {**job("01a1cc65-3aba"), "retry_count": 2}
    decision = orphan_failures.orphan_failure_decision(row, now=NOW)
    assert decision["action"] == orphan_failures.ACT_ASK
    assert "retry budget spent (2/2" in decision["question"]


def test_lane_b_is_never_decided():
    riskyeats = job("01a1bb0d-465e")
    assert riskyeats["id"] in LANE_B
    assert orphan_failures.orphan_failure_decision(riskyeats, now=NOW) is None


# ---------------------------------------------------------------------------
# (3) the sweep guarantee: the whole backlog ends ACTED, CLOSED or ASKED
# ---------------------------------------------------------------------------

SILENT = {"terminal"}
#: the only leaves the stage may answer: another stage or loop owns the row
OWNED_ELSEWHERE_LEAVES = {
    "orphan_failure:delivery_integrity_check_failed:leave",
    "orphan_failure:approved_unmerged:leave",
    # nothing in the record names a cause (the fixture's review_deadline row; the redo stage owns its
    # unpushed commits in the tick): a named leave with the recorded text
    "orphan_failure:unknown:leave",
}


def test_every_row_of_the_backlog_gets_a_disposition_in_the_stage():
    parents = {p["id"]: p for p in parents_of(JOBS)}
    tally: dict[str, int] = {}
    for j in JOBS:
        decision = orphan_failures.orphan_failure_decision(
            j, now=NOW, parent=parents.get(str(j.get("parent_job_id") or ""))
        )
        if j["id"] in LANE_B:
            assert decision is None, j["id"]
            continue
        assert decision is not None, f"{j['id']} ({j['result'].get('failure_reason')}) is silent"
        assert decision["rule"] not in SILENT
        if decision["action"] == "wait":
            assert decision["rule"] in OWNED_ELSEWHERE_LEAVES or decision["rule"].endswith(":hold"), decision["rule"]
        tally[decision["action"]] = tally.get(decision["action"], 0) + 1
    # the measured backlog: 43 resubmits (route faults within budget), 6 closes (spent report children and
    # empty diffs), 7 questions, 7 leaves that other stages own
    assert tally[orphan_failures.ACT_RESUBMIT] >= 40
    assert tally[orphan_failures.ACT_CLOSE] >= 5
    assert tally[orphan_failures.ACT_ASK] >= 5
    assert sum(tally.values()) == len(JOBS) - len(LANE_B)


def test_the_tick_decides_the_whole_backlog_and_the_r3_parks_no_longer_starve_it(tmp_path, monkeypatch):
    # the superseded-attempt stage runs before the v2 table and would close the older attempts of one parent;
    # this pins the v2 / orphan ordering on its own (the stage: tests/cp/test_failed_supersede_20261112.py)
    monkeypatch.setenv(runner.FAILED_SUPERSEDE_ENV, "0")
    monkeypatch.setenv(orphan_failures.PER_TICK_ENV, "100")
    monkeypatch.setenv("HIVE_CP_REDO_PER_TICK", "100")
    rows = [life_row(j) for j in JOBS]
    decisions = by_job(tick(tmp_path, rows, JOBS + parents_of(JOBS)))
    r3 = [
        j["id"]
        for j in JOBS
        if j["result"].get("failure_reason") == "delivery_integrity_check_failed" and j["id"] not in LANE_B
    ]
    assert len(r3) == 5  # the sixth delivery_integrity row is lane B
    # every R3 row keeps its park (the v2 table owns it) and no longer spends the stage cap
    for job_id in r3:
        assert decisions[job_id]["rule"] == "R3", decisions[job_id]
    silent = [
        j["id"]
        for j in JOBS
        if j["id"] not in LANE_B and (j["id"] not in decisions or decisions[j["id"]]["rule"] in SILENT)
    ]
    assert silent == [], f"rows still parked as terminal: {silent}"
    actions = {}
    for j in JOBS:
        if j["id"] in decisions:
            actions[decisions[j["id"]]["action"]] = actions.get(decisions[j["id"]]["action"], 0) + 1
    assert actions[orphan_failures.ACT_RESUBMIT] >= 35
    assert actions.get("redo_same_branch", 0) >= 1  # the unpushed-head stage still runs first
    lane_b = [d for d in decisions.values() if d["job_id"] in LANE_B]
    assert all(d["action"] == "wait" for d in lane_b)


def test_a_v2_park_does_not_spend_the_stage_cap_but_a_release_does(tmp_path, monkeypatch):
    # the superseded-attempt stage runs before the v2 table and would close the older attempts of one parent;
    # this pins the v2 / orphan ordering on its own (the stage: tests/cp/test_failed_supersede_20261112.py)
    monkeypatch.setenv(runner.FAILED_SUPERSEDE_ENV, "0")
    monkeypatch.setenv("HIVE_CP_V2_RULES_PER_TICK", "1")
    monkeypatch.setenv(orphan_failures.PER_TICK_ENV, "100")
    parks = [
        j
        for j in JOBS
        if j["result"].get("failure_reason") == "delivery_integrity_check_failed" and j["id"] not in LANE_B
    ]
    provider = job("01a1cc65-3aba")
    ordered = parks + [provider]
    decisions = by_job(tick(tmp_path, [life_row(j) for j in ordered], ordered))
    assert all(decisions[j["id"]]["rule"] == "R3" for j in parks)
    assert decisions[provider["id"]]["action"] == orphan_failures.ACT_RESUBMIT
    # a release spends the cap: the second transport failure is not classified by the table this tick
    released = [
        {**provider, "id": f"r{n}", "result": {"failure_reason": "502 bad gateway from provider", "error": "502"}}
        for n in range(2)
    ]
    (tmp_path / "second").mkdir()
    decisions = by_job(tick(tmp_path / "second", [life_row(j) for j in released], released))
    assert [decisions[f"r{n}"]["rule"] for n in range(2)].count("R2") == 1


def test_the_tick_entry_carries_the_question_for_the_decision_logic(tmp_path):
    row = job("01a1c855-a00f")
    decisions = by_job(tick(tmp_path, [life_row(row)], [row]))
    entry = decisions[row["id"]]
    assert entry["action"] == "ask_human" and entry["tier"] == "needs_approval"
    assert entry["outcome"]["question"].startswith(row["id"])
    assert entry["outcome"]["human"] == "repo_owner"
    assert entry["inputs"]["loop_class"] == "ai_attribution_trailer"


def test_an_aged_report_is_the_review_timers_and_a_young_one_the_stages(tmp_path, monkeypatch):
    """One decision per report row: past the review TTL the timers close it; inside it the stage resubmits."""
    monkeypatch.setenv("HIVE_REVIEW_TTL_S", "1800")
    child = {**job("01a1cc48-9401"), "retry_count": 0}  # review_push_failed, budget left
    parent = {"id": child["parent_job_id"], "kind": "build:zeroclaw", "status": "needs-review", "repo": child["repo"]}
    aged = {**child, "claimed_at": NOW - 7200}
    decisions = tick(tmp_path, [life_row(aged)], [aged, parent])
    mine = [d for d in decisions if d.get("job_id") == child["id"]]
    assert [d["rule"] for d in mine] == ["review_ttl_expired"], mine
    (tmp_path / "young").mkdir()
    young = {**child, "claimed_at": NOW - 60}
    decisions = tick(tmp_path / "young", [life_row(young)], [young, parent])
    mine = [d for d in decisions if d.get("job_id") == child["id"]]
    assert [(d["rule"], d["action"]) for d in mine] == [
        ("orphan_failure:review_push_failed", orphan_failures.ACT_RESUBMIT)
    ]


def test_the_v2_table_still_owns_a_row_it_matches_first(tmp_path):
    """R5 (no evidence) matches first on an empty tail: the stage never overrides a v2 decision."""
    row = job("01a1cc65-3aba")
    # no elapsed time either: a 30-minute run that changed nothing is the engine's own route_unproductive wait
    life = {**life_row(row), "output_tail": "", "failure_reason": None, "failure_text": None, "author_elapsed_s": None}
    decisions = by_job(tick(tmp_path, [life], [row]))
    assert decisions[row["id"]]["rule"] == "R5"


# ---------------------------------------------------------------------------
# (3) a question about a failed row is escalated, never closed as "job_closed"
# ---------------------------------------------------------------------------


def _question(row: dict, decision: dict) -> decision_logic.Question:
    return decision_logic.Question(
        "disposition",
        row["id"],
        decision["rule"],
        "ask_human",
        NOW - 60,
        inputs={"repo": row.get("repo")},
        outcome={"question": decision["question"], "human": decision["human"]},
    )


def test_the_failed_row_question_prefix_is_the_stages_rule_prefix():
    assert decision_logic.FAILED_ROW_RULE_PREFIX == orphan_failures.RULE_PREFIX


def test_a_failed_row_question_is_escalated_to_the_named_human_with_a_deadline(monkeypatch):
    monkeypatch.setenv("HIVE_DECISION_HUMAN", "someone")
    cfg = decision_logic.config()
    row = job("01a1c855-a00f")
    decision = _decision("01a1c855-a00f")
    facts = decision_logic.build_facts([row], [life_row(row)])
    verdict = decision_logic.deterministic(_question(row, decision), facts, now=NOW, cfg=cfg)
    assert verdict.decision == "escalate" and verdict.rule == "failed_row_needs_human"
    assert verdict.evidence["escalation"]["human"] == "someone"
    assert verdict.evidence["escalation"]["default_action"] == "abandon"
    assert verdict.evidence["escalation"]["deadline_at"] > NOW
    # a plain question about the same failed job is still closed as job_closed (rule 3 is unchanged)
    plain = decision_logic.Question("disposition", row["id"], "unknown", "ask_human", NOW - 60)
    assert decision_logic.deterministic(plain, facts, now=NOW, cfg=cfg).rule == "job_closed"


def test_without_a_named_human_the_default_action_closes_the_row_with_evidence(monkeypatch):
    monkeypatch.setenv("HIVE_DECISION_HUMAN", "operator")  # a role is not a person
    cfg = decision_logic.config()
    row = job("01a1c855-a00f")
    facts = decision_logic.build_facts([row], [life_row(row)])
    verdict = decision_logic.deterministic(_question(row, _decision("01a1c855-a00f")), facts, now=NOW, cfg=cfg)
    assert verdict.decision == "abandon" and verdict.rule == "no_named_human"
    assert verdict.action["action"] == "close_with_evidence"
    assert verdict.action["job_id"] == row["id"]


# ---------------------------------------------------------------------------
# the live handlers
# ---------------------------------------------------------------------------


class Client:
    def __init__(self, response):
        self.response = response
        self.calls: list[tuple] = []

    def requeue(self, job_id, reason, **kwargs):
        self.calls.append(("requeue", job_id, reason, kwargs))
        return self.response

    def reclassify(self, job_ids, status, reason, **kwargs):
        self.calls.append(("reclassify", list(job_ids), status, reason, kwargs))
        return self.response


def test_the_failed_row_close_cancels_a_failed_row_with_its_evidence_and_refuses_any_other():
    client = Client({"ok": ["e1"]})
    entry = {
        "job_id": "e1",
        "rule": "orphan_failure:empty_diff:close",
        "action": "close_with_evidence",
        "inputs": {"repo": "graeae-hive"},
        "outcome": {"evidence": {"close_reason": "failed_row_empty_diff", "loop_class": "empty_diff"}},
    }
    live_registry.close_with_evidence(client, entry, {"job_id": "e1", "status": "failed", "repo": "graeae-hive"})
    kind, ids, status, _reason, kwargs = client.calls[0]
    assert (kind, ids, status) == ("reclassify", ["e1"], "cancelled")
    assert kwargs["fields"]["failure_reason"] == "failed_row_empty_diff"
    assert kwargs["fields"]["closure_evidence"]["by"] == "disposition/orphan_failure/failed_row_empty_diff"
    with pytest.raises(live_registry.Refused) as exc:
        live_registry.close_with_evidence(Client({}), entry, {"job_id": "e1", "status": "needs-review"})
    assert str(exc.value) == "not_failed:needs-review"


def test_the_resubmit_sends_the_route_to_avoid_only_when_route_change_is_on(monkeypatch):
    row = job("01a1cc65-3aba")
    decision = _decision("01a1cc65-3aba")
    entry = {
        "job_id": row["id"],
        "rule": decision["rule"],
        "action": orphan_failures.ACT_RESUBMIT,
        "inputs": {"repo": row["repo"], "status": "failed"},
        "outcome": {"evidence": decision["evidence"], "failed_hosts": decision["failed_hosts"]},
    }
    life = {"job_id": row["id"], "status": "failed", "repo": row["repo"]}
    monkeypatch.delenv("HIVE_CP_LIVE_ROUTE_CHANGE", raising=False)
    client = Client({"ok": [row["id"]]})
    orphan_failures.resubmit_orphan_failure(client, entry, life)
    assert client.calls[0][3] == {"failed_hosts": decision["failed_hosts"]}
    monkeypatch.setenv("HIVE_CP_LIVE_ROUTE_CHANGE", "1")
    client = Client({"ok": [row["id"]]})
    orphan_failures.resubmit_orphan_failure(client, entry, life)
    assert client.calls[0][3]["avoid_models"] == [row["claimed_model"]]


def test_the_remedy_actions_the_stage_emits_need_these_allow_list_entries(monkeypatch):
    """What the operator must add: resubmit_orphan_failure (close_with_evidence is already listed)."""
    from hive.cp import bus_client

    listed = "close_with_evidence,dlq_needs_review,redo_same_branch,remediate_protection_violation,requeue_elsewhere,resubmit_dead_letter,submit_verification"
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", listed)
    assert not bus_client.loop_allows(orphan_failures.ACT_RESUBMIT, loop="disposition")
    assert bus_client.loop_allows(orphan_failures.ACT_CLOSE, loop="disposition")
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", listed + "," + orphan_failures.ACT_RESUBMIT)
    assert bus_client.loop_allows(orphan_failures.ACT_RESUBMIT, loop="disposition")


# ---------------------------------------------------------------------------
# the engine: a failed row proven in its target is superseded, not "terminal"
# ---------------------------------------------------------------------------


def test_a_failed_row_whose_head_is_proven_merged_closes_with_the_proof():
    facts = disposition.RowFacts(
        job_id="x",
        state=disposition.State.CLOSED,
        triage=disposition.Triage.SUPERSEDED_BY_MERGED,
        age_min=10,
        head_merged_into_target=True,
        bus_status="failed",
    )
    verdict = disposition.decide(facts)
    assert verdict.action is disposition.Action.CLOSE_WITH_EVIDENCE
    assert verdict.evidence == {"head_merged_into_target": True}
    unproven = disposition.RowFacts(
        job_id="x",
        state=disposition.State.CLOSED,
        triage=disposition.Triage.SUPERSEDED_BY_MERGED,
        age_min=10,
        bus_status="failed",
    )
    assert disposition.decide(unproven).action is disposition.Action.WAIT


# ---------------------------------------------------------------------------
# (4) decision volume: a settled row's park is one record a day, a live wait keeps the hour
# ---------------------------------------------------------------------------


def test_the_stage_emits_only_matrix_rows():
    from hive.cp import matrix

    for action, tier in (
        (orphan_failures.ACT_RESUBMIT, "automatic"),
        ("wait", "automatic"),
        (orphan_failures.ACT_CLOSE, "automatic"),
        (orphan_failures.ACT_ASK, "needs_approval"),
    ):
        key = matrix.decision_key("disposition", "orphan_failure:provider_failed:x", action, tier)
        assert matrix.BY_KEY.get(key) is not None, key


def test_the_v2_emissions_are_unchanged():
    assert set(v2_rules.ACTION_MAP.values()) == {"requeue_elsewhere", "wait"}


# ---------------------------------------------------------------------------
# the worker line's structured reasons: the loop record first, the tail as the fallback
# ---------------------------------------------------------------------------


CLEANUP_TAIL = 'session cancel not confirmed; daemon did not acknowledge session/cancel "total_cost_usd": 0.0'


def _worker_row(reason: str, **result) -> dict:
    return {
        "id": "w1",
        "kind": "build:zeroclaw",
        "status": "failed",
        "repo": "graeae-hive",
        "retry_count": 0,
        "max_retries": 2,
        "result": {"failure_reason": reason, "error": f"{reason}; {CLEANUP_TAIL}", "tail": CLEANUP_TAIL, **result},
    }


def test_the_structured_reasons_drive_the_stage():
    assert (
        orphan_failures.orphan_failure_decision(_worker_row("zoder_daemon_fault"), now=NOW)["action"]
        == orphan_failures.ACT_RESUBMIT
    )
    provider = orphan_failures.orphan_failure_decision(
        _worker_row("no_commits_author", author_error_kind="provider_failed", claimed_model="m"), now=NOW
    )
    assert provider["action"] == orphan_failures.ACT_RESUBMIT and provider["rule"] == "orphan_failure:provider_failed"
    assert (
        orphan_failures.orphan_failure_decision(_worker_row("review_diff_too_large"), now=NOW)["action"]
        == orphan_failures.ACT_ASK
    )
    assert (
        orphan_failures.orphan_failure_decision(_worker_row("push_rejected"), now=NOW)["action"]
        == orphan_failures.ACT_ASK
    )
    assert (
        orphan_failures.orphan_failure_decision(_worker_row("finalizer_error"), now=NOW)["action"]
        == orphan_failures.ACT_ASK
    )
