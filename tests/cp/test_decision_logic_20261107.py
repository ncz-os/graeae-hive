"""Decision logic: no question rests; every one is decided by a rule, the judge, or a named person with a deadline.

Operator 2026-11-07: "if we have decision logic it should never say waiting on decision logic, the decision should
simply be made." Fixtures are real questions from PYTHIA's ``GET /v1/cp/questions`` (2026-11-07), trimmed.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from hive.cp import decision_logic as dl
from hive.cp import live_registry, runner
from hive.cp.loops import _insert_decision

NOW = 1_794_090_000.0
FIXTURE = json.loads((Path(__file__).parent / "fixtures" / "decision_logic_questions_20261107.json").read_text())
HEAD = "55f99adf456012fae830ecbb81c3c9fa7a52e903"
NEW_HEAD = "9a9a9a9a" + "0" * 32


def _cfg(**over):
    base = {"HIVE_DECISION_LOGIC": "on", "HIVE_DECISION_HUMAN": "jperlow"}
    base.update({k: str(v) for k, v in over.items()})
    return dl.config(base)


def _q(loop="disposition", job="J1", rule="unknown", action="ask_human", created=NOW - 3600, **outcome):
    return dl.Question(loop, job, rule, action, created, inputs=dict(outcome.pop("inputs", {})), outcome=outcome)


def _job(job_id="J1", status="needs-review", head=HEAD, branch="hv/x", repo="graeae-hive", **extra):
    return {
        "id": job_id,
        "kind": "build:zeroclaw",
        "status": status,
        "repo": repo,
        "head_branch": branch,
        "base_branch": "deploy/integrate-20261017",
        "claimed_model": "deepseek-flash",
        "result": {"head_sha": head},
        **extra,
    }


def _facts(jobs=(), rows=(), **kw):
    return dl.build_facts(list(jobs), list(rows), **kw)


# ---------------------------------------------------------------------------
# Deterministic rules.
# ---------------------------------------------------------------------------


def test_live_fixture_questions_parse_to_their_classes():
    qs = dl.questions_from_listing(FIXTURE["questions"])
    assert {q.rule for q in qs} >= {"verification_exhausted", "unknown", "freebuff_lineage", "merge_train:refresh_cap"}
    verifier = next(q for q in qs if q.rule == "verification_exhausted")
    sha = verifier.text.split(" at ")[1].split()[0]
    assert len(sha) == 40 and verifier.named_head == sha  # the full sha, read from the question sentence


def test_gone_closed_merged_superseded_stale_close_with_evidence():
    cfg = _cfg()
    q = _q()
    assert dl.deterministic(q, _facts([_job()], gone=["J1"]), now=NOW, cfg=cfg).rule == "job_gone"
    assert dl.deterministic(q, _facts([_job(status="cancelled")]), now=NOW, cfg=cfg).rule == "job_closed"
    merged = _job(result={"head_sha": HEAD, "closure_evidence": {"merged_into": "main"}})
    assert dl.deterministic(q, _facts([merged]), now=NOW, cfg=cfg).rule == "merged"
    newer = _job("01a1ffff-0000-7000-8000-000000000001", status="needs-review", head=NEW_HEAD)
    old = _job("01a1a000-0000-7000-8000-000000000001")
    verdict = dl.deterministic(_q(job=old["id"]), _facts([old, newer]), now=NOW, cfg=cfg)
    assert verdict.rule == "superseded" and verdict.evidence["newer_job"] == newer["id"]
    assert verdict.action["action"] == "close_with_evidence"
    assert verdict.action["outcome"]["evidence"]["close_reason"] == dl.CLOSE_SUPERSEDED
    tipped = dl.deterministic(q, _facts([_job()], tips={("graeae-hive", "hv/x"): NEW_HEAD}), now=NOW, cfg=cfg)
    assert tipped.rule == "stale_head" and tipped.action is None


def test_done_alone_is_not_closed_a_delivered_unmerged_head_is_still_open():
    # live 2026-11-07: 210 question rows were ``done`` with no review record and an unmerged head
    q = _q(inputs={"state": "awaiting_review"})
    verdict = dl.deterministic(q, _facts([_job(status="done")]), now=NOW, cfg=_cfg())
    assert verdict is None or verdict.rule != "job_closed"


def test_merge_proof_into_the_jobs_own_branch_is_not_merged():
    life = {
        "job_id": "J1",
        "state": "awaiting_review",
        "target_branch": "hv/x",
        "head_branch": "hv/x",
        "head_merged_into_target": True,
    }
    verdict = dl.deterministic(_q(), _facts([_job()], [life]), now=NOW, cfg=_cfg())
    assert verdict is None or verdict.rule != "merged"


def test_full_sha_is_compared_never_a_prefix_of_a_different_sha():
    assert dl.same_sha(HEAD, HEAD[:12])
    assert not dl.same_sha(HEAD, HEAD[:39] + "0")
    stale = _q(
        loop="verifier", rule="verification_exhausted", human=f"Verification for J1 at {HEAD} exhausted 3 builds. x?"
    )
    verdict = dl.deterministic(stale, _facts([_job(head=NEW_HEAD)]), now=NOW, cfg=_cfg())
    assert verdict.rule == "stale_head"


def test_retargeted_question_is_stale_target():
    q = _q(loop="verifier", rule="verification_exhausted", inputs={"head_sha": HEAD, "base_branch": "main"})
    verdict = dl.deterministic(q, _facts([_job()]), now=NOW, cfg=_cfg())
    assert verdict.rule == "stale_target"


def _verify(i, host, status="failed", head=HEAD, failure="2 failed, 300 passed"):
    return {
        "id": f"01a1b0{i:02d}-0000-7000-8000-0000000000{i:02d}",
        "kind": "verify:build:zeroclaw",
        "status": status,
        "parent_job_id": "J1",
        "repo": "graeae-hive",
        "claimed_by": f"urn:agent:zeroclaw:{host}:x",
        "description": f"[verify] read-only verification of {head[:12]}.",
        "result": {"failure_reason": failure},
    }


def test_verification_exhausted_on_one_host_is_requeued_away_from_it():
    q = _q(loop="verifier", rule="verification_exhausted", inputs={"head_sha": HEAD})
    kids = [_verify(i, "hydra") for i in range(3)]
    verdict = dl.deterministic(q, _facts([_job(), *kids]), now=NOW, cfg=_cfg())
    assert verdict.decision == "requeue" and verdict.rule == "build_route_broken"
    assert verdict.action["action"] == "requeue_elsewhere" and verdict.action["job_id"] == kids[-1]["id"]
    assert verdict.action["outcome"]["failed_hosts"] == ["hydra"]


def test_verification_exhausted_on_many_hosts_with_test_failures_goes_to_the_judge():
    q = _q(loop="verifier", rule="verification_exhausted", inputs={"head_sha": HEAD})
    kids = [_verify(0, "hydra"), _verify(1, "achilles"), _verify(2, "proteus")]
    assert dl.deterministic(q, _facts([_job(), *kids]), now=NOW, cfg=_cfg()) is None


def test_catch_all_question_in_a_live_owner_loop_state_is_handed_to_that_loop():
    life = {"job_id": "J1", "state": "awaiting_review", "target_branch": "deploy/integrate-20261017"}
    facts = _facts([_job()], [life], loop_modes={"reviewer": "live"})
    assert dl.deterministic(_q(), facts, now=NOW, cfg=_cfg()).rule == "owner_loop_acts"
    off = _facts([_job()], [life], loop_modes={"reviewer": "dry_run"})
    assert dl.deterministic(_q(), off, now=NOW, cfg=_cfg()) is None  # a loop that does not act cannot take it


def test_lane_b_is_never_decided():
    verdict = dl.deterministic(_q(), _facts([_job(repo="riskyeats")]), now=NOW, cfg=_cfg())
    assert verdict.decision == "skip" and verdict.rule == "lane_b_excluded"


def test_retry_cap_escalates_to_a_named_person_with_deadline_and_default():
    history = {
        ("disposition", "J1"): [
            {
                "rule": "decision_logic:judge_retry",
                "action": "decided",
                "outcome": {"decision": "retry"},
                "created_at": NOW - 9000,
            }
        ]
        * 2
    }
    verdict = dl.deterministic(_q(), _facts([_job()], history=history), now=NOW, cfg=_cfg())
    assert verdict.decision == "escalate"
    esc = verdict.evidence["escalation"]
    assert esc["human"] == "jperlow" and esc["deadline_at"] == NOW + 12 * 3600 and esc["default_action"] == "abandon"


def test_a_role_is_not_a_person_so_the_default_action_is_taken_at_once():
    for role in ("operator", "verifier", "review-protocol-owner", "extraction"):
        verdict = dl.escalate_verdict(
            _q(), "J1", _cfg(HIVE_DECISION_HUMAN=role), now=NOW, why="x", reason="r", job=_job()
        )
        assert verdict.decision == "abandon" and verdict.rule == "no_named_human"
        assert verdict.action["outcome"]["evidence"]["close_reason"] == dl.CLOSE_ABANDON


def test_escalation_waits_only_until_its_deadline():
    esc = {"human": "jperlow", "deadline_at": NOW + 60, "default_action": "abandon"}
    q = _q(rule="decision_logic:judge_escalate", escalation=esc)
    assert dl.deterministic(q, _facts([_job()]), now=NOW, cfg=_cfg()).decision == "skip"
    late = dl.deterministic(q, _facts([_job()]), now=NOW + 61, cfg=_cfg())
    assert late.decision == "abandon" and late.rule == "deadline_default" and late.action is not None


# ---------------------------------------------------------------------------
# The judge contract.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "text",
    [
        "",
        "retry it",
        '{"outcome": "retry", "reason": "x"}',
        '{"outcome": "merge", "reason": "x", "evidence_refs": ["status"]}',
        '{"outcome": "retry", "reason": "", "evidence_refs": ["status"]}',
        '{"outcome": "retry", "reason": "x", "evidence_refs": []}',
        '{"outcome": "retry", "reason": "x", "evidence_refs": ["status"], "extra": 1}',
        '[{"outcome": "retry"}]',
    ],
)
def test_invalid_judge_output_is_never_an_action(text):
    assert dl.parse_verdict(text) is None
    q = _q(rule="freebuff_lineage")
    ((_, verdict, _),) = dl.classify(
        [q], _facts([_job()]), now=NOW, cfg=_cfg(), judge=lambda r: ("muse-spark-1.3-contributor", text), llm_budget=1
    )
    assert verdict.decision == "pending" and verdict.action is None


def test_valid_judge_verdicts_map_to_existing_actions():
    facts = _facts([_job()])
    ok = '{"outcome": "abandon", "reason": "lineage cannot be fixed", "evidence_refs": ["last_failure"]}'
    ((_, verdict, version),) = dl.classify(
        [_q(rule="freebuff_lineage")],
        facts,
        now=NOW,
        cfg=_cfg(),
        judge=lambda r: ("muse-spark-1.3-contributor", ok),
        llm_budget=1,
    )
    assert verdict.decision == "abandon" and verdict.by == "muse-spark-1.3-contributor" and version
    assert verdict.action["action"] == "close_with_evidence"
    esc = '```json\n{"outcome": "escalate", "reason": "Rebase conflicts need the owner. More text.", "evidence_refs": ["children"]}\n```'
    ((_, verdict, _),) = dl.classify([_q()], facts, now=NOW, cfg=_cfg(), judge=lambda r: ("m", esc), llm_budget=1)
    assert verdict.decision == "escalate" and verdict.evidence["escalation"]["human"] == "jperlow"
    assert verdict.reason == "Rebase conflicts need the owner."  # one sentence


def test_one_classification_per_evidence_version_and_budget():
    calls = []
    judge = lambda r: calls.append(r) or ("m", '{"outcome": "retry", "reason": "x", "evidence_refs": ["status"]}')  # noqa: E731
    facts = _facts([_job()])
    q = _q()
    version = dl.evidence_version(dl.judge_record(q, facts))
    ((_, verdict, _),) = dl.classify(
        [q], facts, now=NOW, cfg=_cfg(), judge=judge, llm_budget=1, judged_versions={version}
    )
    assert calls == [] and verdict.decision == "pending"
    dl.classify(
        [q, _q(job="J2")], _facts([_job(), _job("J2", branch="hv/y")]), now=NOW, cfg=_cfg(), judge=judge, llm_budget=1
    )
    assert len(calls) == 1


def test_llm_off_escalates_instead_of_waiting():
    ((_, verdict, _),) = dl.classify([_q()], _facts([_job()]), now=NOW, cfg=_cfg(HIVE_DECISION_LLM="off"))
    assert verdict.decision == "escalate" and verdict.rule == "llm_off"


def test_judge_record_carries_the_legacy_author_and_no_payloads():
    job = _job(claimed_model=None, result={"head_sha": HEAD, "models": {"author": "qwen38"}, "tail": "x" * 9000})
    record = dl.judge_record(_q(), _facts([job]))
    assert record["author_model"] == "qwen38"
    assert "x" * 400 not in json.dumps(record)


def test_judge_routes_never_mimo_or_minimax_and_muse_is_contributor():
    from hive.cp import routes as cp_routes

    roster = [
        {"id": "r-mimo", "model_id": "mimo-v2.6-flash", "family": "xiaomi", "concurrency": 2},
        {"id": "r-mm", "model_id": "MiniMax-M3.1-Flash", "family": "minimax", "concurrency": 2},
        {"id": "r-muse", "model_id": "muse-spark-1.3", "family": "meta", "concurrency": 2},
    ]
    routes = [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in roster]
    picked = dl.judge_routes(
        routes, author="deepseek-flash", now=NOW, cfg=_cfg(), env={"MUSE_BASE_URL": "https://muse.example/v1"}
    )
    assert [r.model for r in picked] == ["muse-spark-1.3-contributor"]


# ---------------------------------------------------------------------------
# The store: intake, the step, the backfill, the endpoint.
# ---------------------------------------------------------------------------


def _store(tmp_path):
    return runner.sqlite_connection(str(tmp_path / "cp.db"))


async def _seed(conn, rows):
    await runner.ensure_schema(conn)
    for i, (loop, job, rule, action, outcome) in enumerate(rows):
        await _insert_decision(
            conn,
            job_id=job,
            loop=loop,
            rule=rule,
            action=action,
            tier="automatic",
            mode="live",
            inputs={},
            outcome=outcome,
            timestamp=NOW - 7200 + i,
        )
    await conn.commit()


def test_intake_never_records_a_resting_question(tmp_path):
    async def go():
        async with _store(tmp_path) as conn:
            await runner.ensure_schema(conn)
            entries = [
                {
                    "job_id": "J1",
                    "rule": "verification_exhausted",
                    "action": "ask_human",
                    "tier": "automatic",
                    "inputs": {"repo": "graeae-hive"},
                    "outcome": {"human": "Verification ... abandon?"},
                },
                {
                    "job_id": "J2",
                    "rule": "x",
                    "action": "ask_human",
                    "tier": "automatic",
                    "inputs": {"repo": "riskyeats"},
                    "outcome": {},
                },
            ]
            out, counts = await dl.intake(conn, "verifier", entries, now=NOW, cfg=_cfg())
            assert [e["action"] for e in out] == ["decision_pending", "ask_human"]  # lane B left as written
            assert counts == {"pending": 1, "dropped": 0}
            await _insert_decision(
                conn,
                job_id="J1",
                loop="verifier",
                rule="decision_logic:superseded",
                action="decided",
                tier="automatic",
                mode="live",
                inputs={},
                outcome={"decision": "close"},
                timestamp=NOW - 10,
            )
            out, counts = await dl.intake(conn, "verifier", entries[:1], now=NOW, cfg=_cfg())
            assert out == [] and counts["dropped"] == 1  # the decision stands: the re-ask is dropped
            out, _ = await dl.intake(conn, "verifier", entries[:1], now=NOW, cfg=_cfg(HIVE_DECISION_LOGIC="off"))
            assert out[0]["action"] == "ask_human"  # the kill switch keeps the loop's own behaviour

    asyncio.run(go())


def test_backfill_drains_the_live_questions_ten_per_tick_and_records_each(tmp_path):
    listing = FIXTURE["questions"]
    jobs = FIXTURE["jobs"]

    async def go():
        async with _store(tmp_path) as conn:
            seed = []
            for q in dl.questions_from_listing(listing):
                seed.append((q.loop, q.job_id, q.rule, "ask_human", q.outcome))
            for i in range(12 - len(seed)):  # pad the backlog past one tick's cap with gone jobs
                seed.append(("disposition", f"gone-{i}", "unknown", "ask_human", {"question": "x y?"}))
            await _seed(conn, seed)
            gone_rows = [{"job_id": f"gone-{i}", "closure_reason": "gone_from_bus"} for i in range(12)]
            assert len(await dl.open_questions(conn)) == 12
            _, report = await dl.step(conn, [], gone_rows, jobs=jobs, now=NOW, cfg=_cfg(HIVE_DECISION_LLM="off"))
            assert report["decided"] == 10 and report["open"] == 12
            _, report = await dl.step(conn, [], gone_rows, jobs=jobs, now=NOW + 60, cfg=_cfg(HIVE_DECISION_LLM="off"))
            remaining = await dl.open_questions(conn)
            # only escalations (named person, deadline) remain as questions
            assert all(q.escalation and q.escalation["human"] == "jperlow" for q in remaining)
            cursor = await conn.execute(
                "SELECT COUNT(*) FROM decisions WHERE rule LIKE 'decision_logic:%' AND loop != 'decision_logic'"
            )
            assert (await cursor.fetchall())[0][0] == 12

    asyncio.run(go())


def test_step_dry_run_records_nothing_and_off_does_nothing(tmp_path):
    async def go():
        async with _store(tmp_path) as conn:
            await _seed(conn, [("disposition", "J1", "unknown", "ask_human", {"question": "a b?"})])
            for mode in ("dry_run", "off"):
                _, report = await dl.step(
                    conn,
                    [],
                    [{"job_id": "J1", "closure_reason": "gone_from_bus"}],
                    jobs=[],
                    now=NOW,
                    cfg=_cfg(HIVE_DECISION_LOGIC=mode),
                )
                assert len(await dl.open_questions(conn)) == 1
            assert report == {"mode": "off", "llm": True, "decided": 0, "by_decision": {}, "by_rule": {}}

    asyncio.run(go())


def test_step_judge_cap_per_hour_and_failed_judge_retries_next_tick(tmp_path):
    calls = []

    def flaky(record):
        calls.append(record["job"])
        return (
            "muse-spark-1.3-contributor",
            ""
            if len(calls) == 1
            else '{"outcome": "abandon", "reason": "no fix possible", "evidence_refs": ["status"]}',
        )

    async def go():
        async with _store(tmp_path) as conn:
            await _seed(
                conn, [("disposition", "J1", "freebuff_lineage", "ask_human", {"question": "land or abandon?"})]
            )
            jobs = [_job()]
            decisions, report = await dl.step(conn, [], [], jobs=jobs, now=NOW, cfg=_cfg(), judge=flaky)
            assert report["decided"] == 0 and decisions == []
            (q,) = await dl.open_questions(conn)
            assert q.action == "decision_pending"  # no longer a question, not an action either
            decisions, report = await dl.step(conn, [], [], jobs=jobs, now=NOW + 60, cfg=_cfg(), judge=flaky)
            assert report["decided"] == 1 and [d["action"] for d in decisions] == ["close_with_evidence"]
            assert await dl.open_questions(conn) == []
            await _seed(
                conn, [("disposition", "J9", "freebuff_lineage", "ask_human", {"question": "land or abandon?"})]
            )
            _, report = await dl.step(
                conn,
                [],
                [],
                jobs=[_job("J9", branch="hv/z")],
                now=NOW + 120,
                cfg=_cfg(HIVE_DECISION_LLM_PER_HOUR=2),
                judge=flaky,
            )
            assert len(calls) == 2  # the hour's two judge calls were spent: J9 waits for the next hour, no call

    asyncio.run(go())


def test_questions_endpoint_names_the_human_and_deadline(tmp_path, monkeypatch):
    from contextlib import asynccontextmanager

    import httpx
    from fastapi import FastAPI

    from hive.bus.routers import cp_decisions

    async def go():
        async with _store(tmp_path) as conn:
            esc = {"human": "jperlow", "deadline_at": NOW + 60, "default_action": "abandon", "question": "J1: decide?"}
            await _seed(
                conn,
                [
                    (
                        "disposition",
                        "J1",
                        "decision_logic:judge_escalate",
                        "ask_human",
                        {
                            "escalation": esc,
                            "escalated": True,
                            "human": "jperlow",
                            "to": "jperlow",
                            "question": "J1: decide?",
                            "deadline_at": NOW + 60,
                            "default_action": "abandon",
                        },
                    )
                ],
            )

            @asynccontextmanager
            async def connection(**_):
                yield conn

            monkeypatch.setattr(cp_decisions, "cp_connection", connection)
            app = FastAPI()
            app.include_router(cp_decisions.router)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                (q,) = (await client.get("/v1/cp/questions")).json()["questions"]
            assert (q["escalated"], q["human"], q["to"], q["deadline_at"], q["default_action"]) == (
                True,
                "jperlow",
                "jperlow",
                NOW + 60,
                "abandon",
            )

    asyncio.run(go())


def test_close_handler_cancels_a_decided_close_and_refuses_lane_b():
    class Client:
        def __init__(self):
            self.calls = []

        def reclassify(self, ids, status, reason, *, fields=None):
            self.calls.append((ids, status, fields))
            return {"ok": True}

    client = Client()
    entry = {
        "job_id": "J1",
        "rule": "decision_logic:superseded",
        "action": "close_with_evidence",
        "inputs": {"repo": "graeae-hive"},
        "outcome": {"evidence": {"close_reason": dl.CLOSE_SUPERSEDED, "newer_job": "J2"}},
    }
    live_registry.close_with_evidence(client, entry, {"job_id": "J1", "repo": "graeae-hive"})
    ((ids, status, fields),) = client.calls
    assert ids == ["J1"] and status == "cancelled" and fields["closure_evidence"]["newer_job"] == "J2"
    with pytest.raises(live_registry.Refused):
        live_registry.close_with_evidence(client, {**entry, "inputs": {"repo": "etlantis"}}, {})


def test_record_actions_are_not_budgeted_actions():
    assert not runner.is_action("decided") and not runner.is_action("decision_pending")
