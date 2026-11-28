"""The escalation digest question names no job: nothing may act on a job on its behalf (lane B 2026-11-14).

Its id is ``digest:<owner>:<n>``. Every path that reads ``job_id`` to act must refuse it: the operator's answer
(``abandon`` / ``retry`` would aim a disposition entry at a job that does not exist), the unanswered-deadline default
(``abandon`` for any other loop's question), the judge, and the disposition entries built from earlier answers.
"""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager

import aiosqlite
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from hive.bus import deps
from hive.bus.routers import cp_console
from hive.cp import answers, runner
from hive.cp import decision_logic as dl
from hive.cp.loops import _insert_decision

NOW = 1_800_000_000.0
ACTOR = "urn:agent:claude-code:studio:operator"
KEY = "digest:orchestrator:1"
H = 3600.0


def _cfg(**over):
    base = {"HIVE_DECISION_LOGIC": "on", "HIVE_DECISION_HUMAN": "jperlow"}
    base.update({k: str(v) for k, v in over.items()})
    return dl.config(base)


FULL_LIST = "/v1/cp/decisions?loop=escalation&job_id=digest%3Aorchestrator%3A1"


def _digest_outcome():
    return {
        "question": "DIGEST for orchestrator: 62 stuck rows (ready_to_merge 43). Full list: "
        + FULL_LIST
        + ". Oldest 10: x",
        "evidence": {
            "kind": "digest",
            "rows": 62,
            "top": [{"job": f"j{i}", "class": "ready_to_merge", "age_h": 60.0 - i} for i in range(10)],
            "full_list": {"decision_job_id": KEY, "path": FULL_LIST},
        },
        "human": "orchestrator",
        "ladder": {"digest": KEY, "class": "digest", "rung": 3, "action": "ask_human", "would": False},
        "digest": {"key": KEY, "owner": "orchestrator", "rows": []},
        "pending_decision": True,
    }


def _question(loop="escalation", action="decision_pending", **outcome):
    return dl.Question(loop, KEY, "escalation:digest", action, NOW - 100, outcome={**_digest_outcome(), **outcome})


def _facts():
    return dl.build_facts([], [])


# --- the deadline path -----------------------------------------------------------------------------------------------


def test_a_digest_key_is_recognised_by_its_prefix():
    assert dl.is_digest_key("digest:orchestrator:7") and not dl.is_digest_key("01a1c000-0001")
    assert _question().is_digest and _question().is_held
    assert not dl.Question("escalation", "J1", "r", "ask_human", NOW).is_digest


def test_the_digest_escalation_names_a_person_and_defaults_to_hold():
    verdict = dl.escalate_verdict(_question(), KEY, _cfg(), now=NOW, why="ladder_person", reason="x y", job=None)
    esc = verdict.evidence["escalation"]
    assert verdict.decision == "escalate" and esc["human"] == "jperlow" and esc["default_action"] == "hold"
    assert verdict.action is None
    # even a digest asked through another loop is held, never given the abandon default
    other = dl.escalate_verdict(_question(loop="disposition"), KEY, _cfg(), now=NOW, why="x", reason="r y", job=None)
    assert other.evidence["escalation"]["default_action"] == "hold"


@pytest.mark.parametrize("loop", ["escalation", "disposition", "reviewer"])
@pytest.mark.parametrize("default", ["hold", "abandon", ""])
@pytest.mark.parametrize("late", [1, 12 * 3600, 40 * 86400])
def test_an_unanswered_digest_is_held_at_its_deadline_whatever_its_record_says(loop, default, late):
    esc = {"human": "jperlow", "deadline_at": NOW + 60, "default_action": default, "question": "q"}
    q = _question(loop=loop, action="ask_human", escalation=esc)
    verdict = dl.deterministic(q, _facts(), now=NOW + 60 + late, cfg=_cfg())
    assert verdict.decision == "skip" and verdict.rule == "ladder_held" and verdict.action is None


def test_the_default_action_and_the_close_helper_refuse_a_digest_even_when_called_directly():
    verdict = dl._default_action(_question(loop="disposition"), KEY, None, _cfg(), why="deadline_default")
    assert verdict.decision == "skip" and verdict.rule == "digest_held" and verdict.action is None
    job = {"id": KEY, "status": "needs-review", "repo": "graeae-hive", "head_branch": "hv/x"}
    assert dl._close_job_action(KEY, job, "x", dl.CLOSE_ABANDON, {}) is None
    other = dl._default_action(dl.Question("disposition", "J1", "r", "ask_human", NOW), "J1", None, _cfg(), why="x")
    assert other.decision == "abandon"  # every other question keeps its default


@pytest.mark.parametrize("outcome", ["abandon", "retry", "merge_ready_hint", "escalate"])
def test_the_judge_cannot_act_on_a_digest(outcome):
    verdict = {"outcome": outcome, "reason": "stale", "evidence_refs": ["status"]}
    got = dl.from_judge(_question(loop="disposition"), _facts(), verdict, model="m", now=NOW, cfg=_cfg())
    assert got.decision == "escalate" and got.action is None
    assert got.evidence["escalation"]["default_action"] == "hold"


def test_with_no_named_person_a_digest_stays_open():
    verdict = dl.escalate_verdict(
        _question(loop="disposition"), KEY, _cfg(HIVE_DECISION_HUMAN="operator"), now=NOW, why="x", reason="r", job=None
    )
    assert verdict.decision == "pending" and verdict.action is None


def _store(path, *, loop="escalation"):
    async def go():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await _insert_decision(
                conn,
                job_id=KEY,
                loop=loop,
                rule="escalation:digest",
                action="decision_pending",
                tier="needs_approval",
                mode="live",
                inputs={"digest_key": KEY, "owner": "orchestrator", "class": "digest"},
                outcome=_digest_outcome(),
                timestamp=NOW - 100,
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
                jobs=[],
                now=now,
                cfg=_cfg(),
                judge=lambda record: judged.append(record) or ("m", json.dumps({"outcome": "abandon"})),
            )
            await conn.commit()
            cursor = await conn.execute(
                "SELECT rule, action, outcome_json FROM decisions WHERE rule LIKE 'decision_logic:%' ORDER BY created_at"
            )
            return out, report, [tuple(r) for r in await cursor.fetchall()], judged

    return asyncio.run(go())


@pytest.mark.parametrize("loop", ["escalation", "disposition"])
def test_through_the_step_a_digest_is_escalated_held_and_no_deadline_ever_closes_or_requeues(tmp_path, loop):
    """The decision logic's own step, tick after tick past the deadline (the deadline path, not the answer route)."""
    path = str(tmp_path / "cp.db")
    _store(path, loop=loop)
    out, report, rows, judged = _step(path, NOW)
    assert judged == [] and report["by_decision"] == {"escalate": 1}
    ((rule, action, raw),) = rows
    outcome = json.loads(raw)
    assert action == "ask_human" and outcome["default_action"] == "hold" and outcome["human"] == "jperlow"
    assert not [d for d in out if d.get("action") in ("close_with_evidence", "requeue_elsewhere")]
    for later in (NOW + 13 * H, NOW + 3 * 86400, NOW + 40 * 86400):
        out, report, rows_after, _ = _step(path, later)
        assert rows_after == rows, "no new decision: no abandon, no default action"
        assert not [d for d in out if d.get("action") in ("close_with_evidence", "requeue_elsewhere", "cancel")]
        assert report["by_rule"].get("deadline_default") is None and report["by_decision"].get("abandon") is None
        assert report.get("bus_actions", 0) == 0


def test_a_stored_escalation_that_says_abandon_is_still_held_through_the_step(tmp_path):
    """A record written with the wrong default (an older bug, a hand edit) must not become a timeout abandon."""
    path = str(tmp_path / "cp.db")
    _store(path)

    async def poison():
        async with runner.sqlite_connection(path) as conn:
            await _insert_decision(
                conn,
                job_id=KEY,
                loop="escalation",
                rule="decision_logic:ladder_person",
                action="ask_human",
                tier="automatic",
                mode="live",
                inputs={},
                outcome={
                    "escalation": {"human": "jperlow", "deadline_at": NOW + 60, "default_action": "abandon"},
                    "question": "q",
                },
                timestamp=NOW,
            )
            await conn.commit()

    asyncio.run(poison())
    out, report, rows, _ = _step(path, NOW + 40 * 86400)
    assert report["by_decision"].get("abandon") is None and report["by_rule"].get("deadline_default") is None
    assert not [d for d in out if d.get("action") in ("close_with_evidence", "requeue_elsewhere")]


# --- the answer path -------------------------------------------------------------------------------------------------


def _seed(path, fn):
    async def go():
        async with aiosqlite.connect(path) as conn:
            await runner.ensure_schema(conn)
            out = await fn(conn)
            await conn.commit()
            return out

    return asyncio.run(go())


async def _digest_question(conn, at=NOW - 60):
    return await _insert_decision(
        conn,
        job_id=KEY,
        loop="escalation",
        rule="escalation:digest",
        action="decision_pending",
        tier="needs_approval",
        mode="live",
        inputs={"digest_key": KEY},
        outcome=_digest_outcome(),
        timestamp=at,
    )


def _answer(path, qid, decision, now=NOW):
    async def go(conn):
        return await answers.answer(conn, qid, text="noted", decision=decision, actor=ACTOR, now=now)

    return _seed(path, go)


@pytest.mark.parametrize("decision", ["abandon", "retry", "merge_ready_hint"])
def test_a_digest_answer_other_than_keep_or_note_is_refused_with_422(tmp_path, decision):
    path = str(tmp_path / "cp.db")
    qid = _seed(path, _digest_question)
    with pytest.raises(answers.AnswerError) as err:
        _answer(path, qid, decision)
    assert err.value.status == 422 and err.value.detail == "digest questions take keep/note only"

    async def count(conn):
        cursor = await conn.execute("SELECT COUNT(*) FROM decisions WHERE rule = ?", (answers.ANSWER_RULE,))
        return (await cursor.fetchone())[0]

    assert _seed(path, count) == 0, "a refused answer records nothing"


@pytest.mark.parametrize("decision", ["keep", "note"])
def test_a_digest_answer_keep_or_note_is_recorded_and_aims_at_no_job(tmp_path, decision):
    path = str(tmp_path / "cp.db")
    qid = _seed(path, _digest_question)
    out = _answer(path, qid, decision)
    assert out["ok"] and out["bus_action"] is None and out["released"] is False and out["job_id"] == KEY

    async def entries(conn):
        return await answers.disposition_entries(conn, [], now=NOW + 60)

    assert _seed(path, entries) == []


def test_disposition_entries_never_build_an_action_for_a_digest_key_even_from_an_old_answer(tmp_path):
    path = str(tmp_path / "cp.db")

    async def old_answer(conn):
        await _insert_decision(
            conn,
            job_id=KEY,
            loop="escalation",
            rule=answers.ANSWER_RULE,
            action="decided",
            tier="automatic",
            mode="live",
            inputs={"question_id": "q"},
            outcome={"decision": "abandon", "answer": "x", "bus_action": "close_with_evidence", "bus_action_job": KEY},
            timestamp=NOW - 10,
        )
        await _insert_decision(
            conn,
            job_id="J-real",
            loop="verifier",
            rule=answers.ANSWER_RULE,
            action="decided",
            tier="automatic",
            mode="live",
            inputs={"question_id": "q2", "repo": "graeae-hive"},
            outcome={"decision": "abandon", "answer": "x", "bus_action": "close_with_evidence"},
            timestamp=NOW - 10,
        )

    _seed(path, old_answer)

    async def entries(conn):
        return await answers.disposition_entries(conn, [{"job_id": "J-real", "status": "needs-review"}], now=NOW + 60)

    assert [e["job_id"] for e in _seed(path, entries)] == ["J-real"]  # a real job still is acted on (control)


@pytest.fixture
def app(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")

    @asynccontextmanager
    async def connection():
        async with aiosqlite.connect(path) as conn:
            yield conn

    monkeypatch.setattr(cp_console, "cp_connection", connection)
    api = FastAPI()
    api.include_router(cp_console.router)
    api.dependency_overrides[deps.require_orchestrator_actor] = lambda: ACTOR
    api.state.path = path
    return api


def test_the_answer_route_answers_422_for_a_digest_abandon_and_200_for_note(app):
    qid = _seed(app.state.path, lambda conn: _digest_question(conn, at=__import__("time").time() - 60))
    client = TestClient(app)
    refused = client.post(f"/v1/cp/questions/{qid}/answer", json={"answer": "drop them", "decision": "abandon"})
    assert refused.status_code == 422 and refused.json()["detail"] == "digest questions take keep/note only"
    refused = client.post(f"/v1/cp/questions/{qid}/answer", json={"answer": "again", "decision": "retry"})
    assert refused.status_code == 422
    ok = client.post(f"/v1/cp/questions/{qid}/answer", json={"answer": "seen", "decision": "note"})
    assert ok.status_code == 200 and ok.json()["bus_action"] is None


# --- mutants: each guard is broken on purpose and a property must notice -----------------------------------------------

import importlib.util  # noqa: E402
import sys  # noqa: E402
from pathlib import Path  # noqa: E402


def _load(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module  # dataclasses resolve their module through sys.modules
    spec.loader.exec_module(module)
    return module


def text_properties(dl_mod, cfg, q) -> dict[str, bool]:
    """What a person is shown of a digest, and what its resolution row keeps (the 300-character cut)."""
    question = q()
    verdict = dl_mod.escalate_verdict(question, KEY, cfg, now=NOW, why="ladder_person", reason=question.text, job=None)
    resolved = dl_mod.resolution_row(question, verdict)["outcome"]
    return {
        "person_is_shown_the_full_list_path": FULL_LIST in verdict.evidence["escalation"]["question"],
        "resolution_row_keeps_the_path_in_300_chars": FULL_LIST in resolved["source_question"],
        "resolution_row_carries_the_evidence": len(resolved["evidence"].get("top") or ()) == 10
        and resolved["evidence"]["full_list"]["path"] == FULL_LIST,
        "a_non_digest_question_is_unchanged": dl_mod.escalate_verdict(
            dl_mod.Question("disposition", "J1", "r", "ask_human", NOW, outcome={"evidence": {"top": [1]}}),
            "J1",
            cfg,
            now=NOW,
            why="x",
            reason="r y",
            job=None,
        ).evidence.get("top")
        is None,
    }


def digest_properties(dl_mod, ans_mod, tmp: Path) -> dict[str, bool]:
    """What must hold of a digest question, against ``dl_mod`` (decision_logic) and ``ans_mod`` (answers)."""
    cfg = dl_mod.config({"HIVE_DECISION_LOGIC": "on", "HIVE_DECISION_HUMAN": "jperlow"})

    def q(loop="escalation", action="decision_pending", **outcome):
        return dl_mod.Question(
            loop, KEY, "escalation:digest", action, NOW - 100, outcome={**_digest_outcome(), **outcome}
        )

    facts = dl_mod.build_facts([], [])
    late = {"human": "jperlow", "deadline_at": NOW + 60, "default_action": "abandon", "question": "q"}
    deadline = dl_mod.deterministic(q("disposition", "ask_human", escalation=late), facts, now=NOW + 10**6, cfg=cfg)
    deadline_ladder = dl_mod.deterministic(q(action="ask_human", escalation=late), facts, now=NOW + 10**6, cfg=cfg)
    default = dl_mod._default_action(q("disposition"), KEY, None, cfg, why="deadline_default")
    judged = dl_mod.from_judge(
        q("disposition"),
        facts,
        {"outcome": "abandon", "reason": "stale", "evidence_refs": ["x"]},
        model="m",
        now=NOW,
        cfg=cfg,
    )
    escalated = dl_mod.escalate_verdict(q("disposition"), KEY, cfg, now=NOW, why="x", reason="r y", job=None)
    closable = {"id": KEY, "status": "needs-review", "repo": "graeae-hive", "head_branch": "hv/x"}
    path = str(tmp / "cp.db")
    qid = _seed(path, _digest_question)
    status = {}
    for decision in ("abandon", "retry", "merge_ready_hint", "keep", "note"):
        try:
            _seed(
                path,
                lambda conn, d=decision, q_=qid: ans_mod.answer(conn, q_, text="x", decision=d, actor=ACTOR, now=NOW),
            )
            status[decision] = 200
        except ans_mod.AnswerError as exc:
            status[decision] = (exc.status, exc.detail)
        if status[decision] == 200:  # a recorded answer supersedes the question: ask it again for the next decision
            qid = _seed(path, lambda conn: _digest_question(conn, at=NOW + 1 + len(status)))

    async def old_answer(conn):
        await _insert_decision(
            conn,
            job_id=KEY,
            loop="escalation",
            rule=ans_mod.ANSWER_RULE,
            action="decided",
            tier="automatic",
            mode="live",
            inputs={"question_id": "q"},
            outcome={"decision": "abandon", "answer": "x", "bus_action": "close_with_evidence"},
            timestamp=NOW + 100,
        )

    _seed(path, old_answer)
    entries = _seed(path, lambda conn: ans_mod.disposition_entries(conn, [], now=NOW + 200))
    refusal = (422, "digest questions take keep/note only")
    return {
        "deadline_holds_a_digest_of_any_loop": deadline.decision == "skip" and deadline.action is None,
        "deadline_hold_is_the_hold_rule": deadline.rule == "ladder_held" and deadline_ladder.rule == "ladder_held",
        "deadline_holds_a_ladder_digest": deadline_ladder.decision == "skip",
        "default_action_holds_a_digest": default.decision == "skip" and default.action is None,
        "judge_cannot_abandon_a_digest": judged.decision == "escalate" and judged.action is None,
        "escalation_default_is_hold": escalated.evidence["escalation"]["default_action"] == "hold",
        "close_helper_refuses_a_digest": dl_mod._close_job_action(KEY, closable, "x", "abandoned", {}) is None,
        "answer_abandon_is_422": status["abandon"] == refusal,
        "answer_retry_is_422": status["retry"] == refusal,
        "answer_hint_is_422": status["merge_ready_hint"] == refusal,
        "answer_keep_and_note_are_recorded": status["keep"] == 200 and status["note"] == 200,
        "old_answers_build_no_digest_action": entries == [],
        **text_properties(dl_mod, cfg, q),
    }


DIGEST_MUTANTS = {
    "the person is not shown the full list": (
        "hive/cp/decision_logic.py",
        '+ (f"Full list: {path} " if path else "")',
        '+ ""',
    ),
    "the resolution row loses the digest evidence": (
        "hive/cp/decision_logic.py",
        "**digest_evidence,  # the digest's counts, its ten oldest and the full-list pointer ride the resolution row",
        "**{},",
    ),
    "every question carries digest evidence": (
        "hive/cp/decision_logic.py",
        '    if not q.is_digest:\n        return {}\n    found = q.outcome.get("evidence")',
        '    found = q.outcome.get("evidence")',
    ),
    "deadline default abandons a digest of another loop": (
        "hive/cp/decision_logic.py",
        'if q.is_held or escalation.get("default_action") == DEFAULT_HOLD:',
        'if q.is_ladder or escalation.get("default_action") == DEFAULT_HOLD:',
    ),
    "digest escalation defaults to abandon": (
        "hive/cp/decision_logic.py",
        "    held = q.is_held\n",
        "    held = q.is_ladder\n",
    ),
    "default action takes the abandon path": (
        "hive/cp/decision_logic.py",
        "if is_digest_key(job_id) or q.is_digest:",
        "if False:",
    ),
    "close helper builds an action for a digest": (
        "hive/cp/decision_logic.py",
        'if is_digest_key(job_id) or _text((job or {}).get("status")) not in CLOSABLE_STATUSES:',
        'if _text((job or {}).get("status")) not in CLOSABLE_STATUSES:',
    ),
    "judge may abandon a digest": (
        "hive/cp/decision_logic.py",
        'if outcome == "escalate" or q.is_digest:',
        'if outcome == "escalate":',
    ),
    "a digest answer may abandon": (
        "hive/cp/answers.py",
        "if digest and decision not in DIGEST_DECISIONS:",
        "if False:",
    ),
    "a digest answer may retry": (
        "hive/cp/answers.py",
        'DIGEST_DECISIONS = frozenset({"keep", "note"})',
        'DIGEST_DECISIONS = frozenset({"keep", "note", "retry", "abandon", "merge_ready_hint"})',
    ),
    "an old digest answer becomes a disposition entry": (
        "hive/cp/answers.py",
        "or str(job_id).startswith(DIGEST_PREFIX)",
        "",
    ),
}


def test_the_digest_question_a_person_gets_keeps_the_path_and_the_evidence():
    cfg = _cfg()
    got = text_properties(dl, cfg, lambda: _question())
    assert all(got.values()), got
    question = _question()
    verdict = dl.escalate_verdict(question, KEY, cfg, now=NOW, why="ladder_person", reason=question.text, job=None)
    shown = verdict.evidence["escalation"]["question"]
    assert shown.startswith(KEY) and "keep or note only" in shown and "held" in shown


def test_the_real_modules_keep_every_digest_path_property(tmp_path):
    failed = [k for k, ok in digest_properties(dl, answers, tmp_path).items() if not ok]
    assert failed == []


@pytest.mark.parametrize("name", sorted(DIGEST_MUTANTS))
def test_a_broken_digest_guard_is_noticed(name, tmp_path):
    rel, old, new = DIGEST_MUTANTS[name]
    real = Path(dl.__file__).parent.parent.parent / rel
    source = real.read_text(encoding="utf-8")
    assert old in source, f"the mutation {name!r} no longer applies: update the table"
    mutant = tmp_path / "mutant.py"
    mutant.write_text(source.replace(old, new), encoding="utf-8")
    module = _load(mutant, f"digest_mutant_{abs(hash(name))}")
    dl_mod, ans_mod = (module, answers) if rel.endswith("decision_logic.py") else (dl, module)
    broken = [k for k, ok in digest_properties(dl_mod, ans_mod, tmp_path).items() if not ok]
    assert broken, f"mutant {name!r} survived: no property noticed it"
