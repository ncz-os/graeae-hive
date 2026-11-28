"""A question the escalation ladder asks is held, never abandoned (lane A decision 2026-11-14).

The decision logic's default at an unanswered escalation's deadline is ``abandon``: close the row with the
evidence. For a row the ladder escalated after hours of automatic attempts (a ``done`` parent holding a strong
request_changes, a merge_ready row blocked by a verifier gap) that default would drop real work on a timeout. So a
ladder question carries its own default, ``hold``: the row stays exactly where it is, the question stays open, and
nothing closes, cancels or requeues it. A proof that the work is finished elsewhere (merged, closed, superseded) is
still a fact the logic may record; a timeout, the LLM judge and a missing named person are not.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from hive.cp import decision_logic as dl
from hive.cp import escalation, runner
from hive.cp.loops import _insert_decision

NOW = 1_800_000_000.0
HEAD = "a" * 40


def _cfg(**over):
    base = {"HIVE_DECISION_LOGIC": "on", "HIVE_DECISION_HUMAN": "jperlow"}
    base.update({k: str(v) for k, v in over.items()})
    return dl.config(base)


def _job(job_id="J1", status="done", **extra):
    return {
        "id": job_id,
        "kind": "build:zeroclaw",
        "status": status,
        "repo": "graeae-hive",
        "head_branch": "hv/x",
        "base_branch": "deploy/integrate-20261017",
        "claimed_model": "qwen3-coder-27b",
        "result": {"head_sha": HEAD},
        **extra,
    }


def _ladder_question(job="J1", action="decision_pending", created=NOW - 100, **outcome):
    """The question as the ladder records it (after the intake turned its ask_human into decision_pending)."""
    body = {
        "question": f"{job} graeae-hive/hv/x: FIX IN PROGRESS for 20 h. Decide: retry, close as stale, or hold.",
        "human": "orchestrator",
        "ladder": {"row": job, "class": "fix_in_progress", "rung": 3, "action": "ask_human", "would": False},
        "pending_decision": True,
        **outcome,
    }
    return dl.Question("escalation", job, "escalation:fix_in_progress:person", action, created, outcome=body)


def _facts(jobs=(), **kw):
    return dl.build_facts(list(jobs), [], **kw)


def test_a_ladder_question_does_not_look_like_an_escalation_to_the_decision_logic():
    """``outcome.ladder`` is the ladder's own record; ``outcome.escalation`` is the decision logic's named-person block."""
    q = _ladder_question()
    assert q.escalation is None
    entry = escalation._entry(
        {"job_id": "J1", "repo": "graeae-hive", "entered_at": NOW - 20 * 3600, "state": "review_changes_requested"},
        escalation.load_policy()[0].classes["fix_in_progress"],
        escalation.Verdict("ask", "ladder_exhausted", 3),
        escalation.Context(now=NOW, policy=escalation.load_policy()[0], mode="on"),
    )
    assert "escalation" not in entry["outcome"] and entry["outcome"]["ladder"]["action"] == "ask_human"


def test_the_escalation_of_a_ladder_question_names_a_person_and_defaults_to_hold():
    verdict = dl.escalate_verdict(
        _ladder_question(), "J1", _cfg(), now=NOW, why="ladder_person", reason="x", job=_job()
    )
    esc = verdict.evidence["escalation"]
    assert verdict.decision == "escalate" and esc["human"] == "jperlow"
    assert esc["default_action"] == "hold"
    assert "abandon" not in esc["question"].lower() and "held" in esc["question"].lower()
    other = dl.escalate_verdict(
        dl.Question("disposition", "J1", "unknown", "ask_human", NOW, outcome={}),
        "J1",
        _cfg(),
        now=NOW,
        why="x",
        reason="r",
        job=_job(),
    )
    assert other.evidence["escalation"]["default_action"] == "abandon"  # every other loop's question is unchanged


@pytest.mark.parametrize("late", [1, 3600, 12 * 3600, 30 * 86400])
def test_an_unanswered_ladder_question_never_leads_to_abandon(late):
    esc = {"human": "jperlow", "deadline_at": NOW + 60, "default_action": "hold", "question": "q"}
    q = _ladder_question(action="ask_human", escalation=esc)
    verdict = dl.deterministic(q, _facts([_job()]), now=NOW + 60 + late, cfg=_cfg())
    assert verdict.decision == "skip" and verdict.rule == "ladder_held"
    assert verdict.action is None, "nothing may close, cancel or requeue the row on a timeout"


def test_a_ladder_question_marked_hold_is_held_even_when_it_is_not_from_the_ladder_loop():
    esc = {"human": "jperlow", "deadline_at": NOW + 60, "default_action": "hold"}
    q = dl.Question("reviewer", "J1", "decision_logic:judge_escalate", "ask_human", NOW, outcome={"escalation": esc})
    verdict = dl.deterministic(q, _facts([_job()]), now=NOW + 10**6, cfg=_cfg())
    assert verdict.decision == "skip" and verdict.action is None


def test_every_other_loops_unanswered_escalation_still_takes_its_default():
    esc = {"human": "jperlow", "deadline_at": NOW + 60, "default_action": "abandon"}
    q = dl.Question("disposition", "J1", "decision_logic:judge_escalate", "ask_human", NOW, outcome={"escalation": esc})
    late = dl.deterministic(q, _facts([_job(status="needs-review")]), now=NOW + 61, cfg=_cfg())
    assert late.decision == "abandon" and late.action is not None


JUDGE_ABANDON = json.dumps({"outcome": "abandon", "reason": "stale", "evidence_refs": ["status"]})
JUDGE_RETRY = json.dumps({"outcome": "retry", "reason": "again", "evidence_refs": ["status"]})


@pytest.mark.parametrize("answer", [JUDGE_ABANDON, JUDGE_RETRY])
def test_the_judge_never_decides_a_ladder_question(answer):
    calls = []

    def judge(record):
        calls.append(record)
        return "some-model", answer

    ((q, verdict, _version),) = dl.classify(
        [_ladder_question()], _facts([_job()]), now=NOW, cfg=_cfg(), judge=judge, llm_budget=5
    )
    assert calls == [], "the ladder already tried every automatic remedy; the judge is not asked"
    assert verdict.decision == "escalate" and verdict.evidence["escalation"]["default_action"] == "hold"
    assert verdict.action is None


def test_with_no_named_person_a_ladder_question_stays_open_instead_of_abandoning():
    ((_, verdict, _),) = dl.classify(
        [_ladder_question()], _facts([_job()]), now=NOW, cfg=_cfg(HIVE_DECISION_HUMAN="operator"), llm_budget=5
    )
    assert verdict.decision == "pending" and verdict.action is None and verdict.rule == "no_named_human_held"
    for model in ("operator", "orchestrator", "extraction"):
        v = dl.escalate_verdict(
            _ladder_question(), "J1", _cfg(HIVE_DECISION_HUMAN=model), now=NOW, why="x", reason="r", job=_job()
        )
        assert v.decision == "pending" and v.action is None


def test_facts_still_close_a_ladder_question_whose_work_is_finished_elsewhere():
    """Held is not stuck: a merged / closed row ends the question with the evidence, as for any question."""
    verdict = dl.deterministic(_ladder_question(), _facts([_job(status="cancelled")]), now=NOW, cfg=_cfg())
    assert verdict.decision == "close" and verdict.rule == "job_closed"


def _store(path, question_age=100):
    async def go():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await _insert_decision(
                conn,
                job_id="J1",
                loop="escalation",
                rule="escalation:fix_in_progress:person",
                action="decision_pending",
                tier="needs_approval",
                mode="dry_run",
                inputs={"repo": "graeae-hive", "head_branch": "hv/x"},
                outcome=_ladder_question().outcome,
                timestamp=NOW - question_age,
            )
            await conn.commit()

    asyncio.run(go())


def _step(path, now):
    async def go():
        async with runner.sqlite_connection(path) as conn:
            judged = []
            out, report = await dl.step(
                conn,
                [],
                [],
                jobs=[_job()],
                now=now,
                cfg=_cfg(),
                judge=lambda record: judged.append(record) or ("m", JUDGE_ABANDON),
            )
            await conn.commit()
            cursor = await conn.execute(
                "SELECT rule, action, outcome_json FROM decisions WHERE rule LIKE 'decision_logic:%' ORDER BY created_at"
            )
            return out, report, [tuple(r) for r in await cursor.fetchall()], judged

    return asyncio.run(go())


def test_through_the_step_an_unanswered_ladder_question_is_escalated_held_and_never_closed(tmp_path):
    path = str(tmp_path / "cp.db")
    _store(path)
    out, report, rows, judged = _step(path, NOW)
    assert judged == []
    assert report["by_decision"] == {"escalate": 1}
    ((rule, action, raw),) = rows
    outcome = json.loads(raw)
    assert (rule, action) == ("decision_logic:ladder_person", "ask_human")
    assert outcome["default_action"] == "hold" and outcome["human"] == "jperlow"
    assert not [d for d in out if d.get("action") == "close_with_evidence"]
    # the deadline passes with nobody answering, tick after tick: nothing is recorded or closed, the question stays open
    for later in (NOW + 13 * 3600, NOW + 3 * 86400, NOW + 40 * 86400):
        out, report, rows_after, _ = _step(path, later)
        assert rows_after == rows, "no new decision: no abandon, no default action"
        assert not [d for d in out if d.get("action") in ("close_with_evidence", "requeue_elsewhere")]
        assert report["by_rule"].get("deadline_default") is None and report["by_decision"].get("abandon") is None
    assert [q.job_id for q in asyncio.run(_open(path))] == ["J1"]


async def _open(path):
    async with runner.sqlite_connection(path) as conn:
        return await dl.open_questions(conn)
