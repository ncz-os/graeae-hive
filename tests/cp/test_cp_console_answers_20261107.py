"""HCP-14 (answer a question, release the row) and HCP-16 (console data: questions, hosts, routes).

The routes run on a bare FastAPI app with the orchestrator gate overridden to a
fixed actor and the control-plane store pointed at a temporary file.
"""

from __future__ import annotations

import asyncio
import json
import time
from contextlib import asynccontextmanager

import aiosqlite
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from hive.bus import deps
from hive.bus.routers import cp_console
from hive.cp import answers, decision_logic, runner
from hive.cp.loops import _insert_decision

NOW = 1_800_000_000.0
ACTOR = "urn:agent:claude-code:studio:operator"


def _seed(path, fn):
    async def go():
        async with aiosqlite.connect(path) as conn:
            await runner.ensure_schema(conn)
            out = await fn(conn)
            await conn.commit()
            return out

    return asyncio.run(go())


async def _question(conn, job="j1", *, loop="verifier", at=NOW, repo="graeae-hive", action="ask_human"):
    return await _insert_decision(
        conn,
        job_id=job,
        loop=loop,
        rule="decision_logic:retry_cap",
        action=action,
        tier="automatic",
        mode="live",
        inputs={"repo": repo},
        outcome={
            "escalation": {
                "human": "jperlow",
                "question": f"{job}: abandon this head?",
                "deadline_at": at + 3600,
                "default_action": "abandon",
            },
        },
        timestamp=at,
    )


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


def _rows(path, sql, params=()):
    async def go():
        async with aiosqlite.connect(path) as conn:
            cursor = await conn.execute(sql, params)
            return await cursor.fetchall()

    return asyncio.run(go())


def test_an_answer_supersedes_the_question_and_records_who_answered(app):
    path = app.state.path
    # the routes stamp with the wall clock, so the question is asked in the real past
    qid = _seed(path, lambda conn: _question(conn, at=time.time() - 60))
    _seed(
        path,
        lambda conn: conn.execute(
            "INSERT INTO lifecycle (job_id, state, human, question_id, updated_at) VALUES ('j1', 'needs_human', "
            "'jperlow', ?, 0)",
            (qid,),
        ),
    )
    client = TestClient(app)
    response = client.post(f"/v1/cp/questions/{qid}/answer", json={"answer": "abandon it", "decision": "abandon"})
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["decision"] == "abandon" and body["bus_action"] == "close_with_evidence" and body["released"]
    latest = _rows(
        path,
        "SELECT rule, action, outcome_json FROM decisions WHERE loop = 'verifier' AND job_id = 'j1' "
        "ORDER BY created_at DESC, rowid DESC LIMIT 1",
    )[0]
    assert latest[0] == answers.ANSWER_RULE and latest[1] == "decided"
    outcome = json.loads(latest[2])
    assert outcome["answered_by"] == ACTOR and outcome["answer"] == "abandon it"
    assert _rows(path, "SELECT human, question_id FROM lifecycle WHERE job_id = 'j1'") == [(None, None)]

    async def still_open(conn):
        return [q.job_id for q in await decision_logic.open_questions(conn)]

    assert _seed(path, still_open) == []  # the decision logic sees no open question any more
    # answering twice is a conflict: the question is no longer open
    again = client.post(f"/v1/cp/questions/{qid}/answer", json={"answer": "again"})
    assert again.status_code == 409 and again.json()["detail"] == "not_open"


def test_answer_refusals(app):
    path = app.state.path
    lane_b = _seed(path, lambda conn: _question(conn, "lb1", repo="riskyeats", at=time.time() - 60))
    plain = _seed(
        path,
        lambda conn: _insert_decision(
            conn,
            job_id="w1",
            loop="reviewer",
            rule="r",
            action="wait",
            tier="automatic",
            mode="dry_run",
            inputs={},
            outcome={},
            timestamp=NOW,
        ),
    )
    client = TestClient(app)
    assert client.post("/v1/cp/questions/nope/answer", json={"answer": "x"}).status_code == 404
    assert client.post(f"/v1/cp/questions/{plain}/answer", json={"answer": "x"}).json()["detail"] == "not_a_question"
    refused = client.post(f"/v1/cp/questions/{lane_b}/answer", json={"answer": "x"})
    assert refused.status_code == 409 and refused.json()["detail"] == "lane_b_excluded"
    bad = client.post(f"/v1/cp/questions/{lane_b}/answer", json={"answer": "x", "decision": "merge_now"})
    assert bad.status_code == 400
    assert client.post(f"/v1/cp/questions/{lane_b}/answer", json={"answer": ""}).status_code == 422


def test_the_answer_route_carries_the_orchestrator_gate():
    route = next(
        r for r in cp_console.router.routes if getattr(r, "path", "") == "/v1/cp/questions/{question_id}/answer"
    )
    calls = [dep.call for dep in route.dependant.dependencies]
    assert deps.require_orchestrator_actor in calls


def test_answers_become_disposition_entries_once():
    async def body(conn):
        await runner.ensure_schema(conn)
        abandon_q = await _question(conn, "a1")
        retry_q = await _question(conn, "r1")
        stuck_q = await _question(conn, "r2")
        for qid, decision in ((abandon_q, "abandon"), (retry_q, "retry"), (stuck_q, "retry")):
            await answers.answer(conn, qid, text="do it", decision=decision, actor=ACTOR, now=NOW + 10)
        rows = [
            {"job_id": "a1", "status": "needs-review", "repo": "graeae-hive"},
            {"job_id": "r1", "status": "failed", "repo": "graeae-hive"},
            {"job_id": "r2", "status": "running", "repo": "graeae-hive"},
        ]
        first = await answers.disposition_entries(conn, rows, now=NOW + 60)
        await _insert_decision(
            conn,
            job_id="a1",
            loop="disposition",
            rule="operator_answer:abandon",
            action="close_with_evidence",
            tier="automatic",
            mode="live",
            inputs={},
            outcome={"executed": True},
            timestamp=NOW + 70,
        )
        second = await answers.disposition_entries(conn, rows, now=NOW + 120)
        return first, second

    async def go():
        async with aiosqlite.connect(":memory:") as conn:
            return await body(conn)

    first, second = asyncio.run(go())
    by_job = {e["job_id"]: e for e in first}
    assert set(by_job) == {"a1", "r1"}  # r2 is running: never requeued
    assert by_job["a1"]["action"] == "close_with_evidence"
    assert by_job["a1"]["outcome"]["evidence"]["close_reason"] == "decided_abandon"
    assert by_job["r1"]["action"] == "requeue_elsewhere"
    assert [e["job_id"] for e in second] == ["r1"]  # a1 was carried out live: not again


def test_the_close_handler_accepts_an_answer_entry():
    from hive.cp import live_registry

    class Client:
        def __init__(self):
            self.calls = []

        def reclassify(self, job_ids, status, reason, *, fields=None):
            self.calls.append((list(job_ids), status, fields))
            return {"ok": list(job_ids)}

    async def go():
        async with aiosqlite.connect(":memory:") as conn:
            await runner.ensure_schema(conn)
            qid = await _question(conn, "a1")
            await answers.answer(conn, qid, text="drop", decision="abandon", actor=ACTOR, now=NOW)
            return await answers.disposition_entries(conn, [{"job_id": "a1", "repo": "graeae-hive"}], now=NOW + 1)

    entry = asyncio.run(go())[0]
    client = Client()
    live_registry.handler_for("disposition", "close_with_evidence")(client, entry, {"repo": "graeae-hive"})
    ((ids, status, fields),) = client.calls
    assert (
        ids == ["a1"] and status == "cancelled" and fields["closure_evidence"]["by"] == "decision_logic/decided_abandon"
    )


def test_console_questions_panel_lists_open_questions_with_age_and_answer_url(app):
    path = app.state.path
    qid = _seed(path, lambda conn: _question(conn, "j9", at=time.time() - 7200))
    body = TestClient(app).get("/v1/cp/console/questions").json()
    assert body["count"] == 1
    item = body["questions"][0]
    assert item["id"] == qid and item["state"] == "escalated" and item["human"] == "jperlow"
    assert item["answer_url"] == f"/v1/cp/questions/{qid}/answer" and item["age_s"] >= 7200
    assert body["by_loop"] == {"verifier": 1}


def test_console_hosts_and_routes_panels_summarise_their_sources(app, monkeypatch):
    from hive.bus.routers import cp_hosts, cp_routes

    async def hosts(refresh=True, include_stale=False):
        return {
            "hosts": [
                {"host": "hydra", "state": "ready"},
                {"host": "ultra", "state": "draining"},
                {"host": "argos", "state": "ready"},
            ]
        }

    async def routes(now=None):
        return {
            "routes": [
                {"route": "muse", "saturated": True, "burned": False},
                {"route": "deepseek", "saturated": False, "burned": True},
            ]
        }

    monkeypatch.setattr(cp_hosts, "list_cp_hosts", hosts)
    monkeypatch.setattr(cp_routes, "build_routes", routes)
    client = TestClient(app)
    hosts_body = client.get("/v1/cp/console/hosts").json()
    assert hosts_body["count"] == 3 and hosts_body["by_state"] == {"draining": 1, "ready": 2}
    routes_body = client.get("/v1/cp/console/routes").json()
    assert (routes_body["count"], routes_body["saturated"], routes_body["burned"]) == (2, 1, 1)
    whole = client.get("/v1/cp/console").json()
    assert set(whole) >= {"questions", "hosts", "routes", "alerts"}


def test_a_broken_panel_reports_its_error_and_the_console_still_answers(app, monkeypatch):
    from hive.bus.routers import cp_hosts

    async def broken(**kwargs):
        raise RuntimeError("roster unreadable")

    monkeypatch.setattr(cp_hosts, "list_cp_hosts", broken)
    body = TestClient(app).get("/v1/cp/console").json()
    assert "roster unreadable" in body["hosts"]["error"]
    assert "questions" in body and "error" not in body["questions"]
