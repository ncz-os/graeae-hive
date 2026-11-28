"""Verify-once and the decision logic together (2026-11-07).

The decision logic answers the verifier's ``verification_exhausted`` question by requeueing the latest failed
verify child (``requeue_elsewhere``). Under verify-once that requeue is one more attempt at the ledger key, so it
must be counted the way the verifier counts its own submissions: the earlier failure stays in the ledger (the
child id is reused by the bus requeue), the hosts the ledger saw fail are avoided, a measured or open key is not
requeued, a non-infrastructure failure is never requeued, and the rolling-hour cap holds.
"""

from __future__ import annotations

import asyncio

from hive.cp import decision_logic as dl
from hive.cp import heads, live_verifier, runner, verify_ledger

NOW = 1_794_090_000.0
REPO = "graeae-hive"
HEAD = "55f99adf456012fae830ecbb81c3c9fa7a52e903"
OLD = "52b27e454934d01cce99c28d2f6138a4a4255b8d"
TIP = "e3c946efa0" + "1" * 30


def _cfg(**over):
    base = {"HIVE_DECISION_LOGIC": "on", "HIVE_DECISION_HUMAN": "jperlow"}
    base.update({k: str(v) for k, v in over.items()})
    return dl.config(base)


def _q(head=HEAD):
    return dl.Question(
        "verifier",
        "J1",
        "verification_exhausted",
        "ask_human",
        NOW - 3600,
        inputs={"head_sha": head, "repo": REPO},
        outcome={"human": f"Verification for J1 at {head} exhausted 3 builds. Repair the build route or abandon?"},
    )


def _job(head=HEAD, **extra):
    return {
        "id": "J1",
        "kind": "build:zeroclaw",
        "status": "done",
        "repo": REPO,
        "head_branch": "hv/x",
        "base_branch": "deploy/integrate-20261017",
        "claimed_model": "deepseek-flash",
        "result": {"head_sha": head},
        **extra,
    }


def _life(head=HEAD, **extra):
    return {
        "job_id": "J1",
        "repo": REPO,
        "state": "awaiting_review",
        "head_branch": "hv/x",
        "target_branch": "deploy/integrate-20261017",
        "head_sha": head,
        "delivered_head": head,
        "target_sha": TIP,
        **extra,
    }


def _verify(i, host, status="failed", failure="clone_failed", head=HEAD):
    return {
        "id": f"01a1b0{i:02d}-0000-7000-8000-0000000000{i:02d}",
        "kind": "verify:build:zeroclaw",
        "status": status,
        "parent_job_id": "J1",
        "repo": REPO,
        "claimed_by": f"urn:agent:zeroclaw:{host}:x",
        "description": f"[verify] read-only verification of {head[:12]}. Run the suite on the exact commit {head}",
        "started_at": NOW - 7200 + i,
        "ended_at": NOW - 6600 + i,
        "result": {"failure_reason": failure, "head_sha": head, "base_sha": TIP},
    }


def _entry(child_id, *, status="failed", infra=True, reason="clone_failed", host="hydra", at=NOW - 6000, head=HEAD):
    return verify_ledger.Entry(
        child_id=child_id,
        repo=REPO,
        head_sha=head,
        target_sha=TIP,
        policy="1",
        status=status,
        infra=infra,
        failure_reason=reason,
        host=host,
        submitted_at=at - 600,
        finished_at=at,
    )


def _facts(jobs, ledger, life=None):
    return dl.build_facts(list(jobs), [life or _life()], ledger=ledger)


def _ledger(*entries, now=NOW):
    return verify_ledger.Ledger(entries=list(entries), now=now, policy="1")


# ---- the requeue goes through the ledger ------------------------------------------------------------


def test_a_requeue_avoids_every_host_the_ledger_saw_fail():
    """The bus listing holds only the hydra children; the ledger remembers a purged cerberus failure too."""
    kids = [_verify(i, "hydra") for i in range(3)]
    ledger = _ledger(
        *(_entry(k["id"], host="hydra") for k in kids),
        _entry("purged", host="cerberus", at=NOW - 50_000),
    )
    verdict = dl.deterministic(_q(), _facts([_job(), *kids], ledger), now=NOW, cfg=_cfg())
    assert verdict.decision == "requeue" and verdict.rule == "build_route_broken"
    assert verdict.action["outcome"]["failed_hosts"] == ["cerberus", "hydra"]
    assert verdict.evidence["verify_once"]["attempt"] == 4


def test_a_measured_key_closes_the_question_instead_of_requeueing():
    kids = [_verify(i, "hydra") for i in range(3)]
    ledger = _ledger(*(_entry(k["id"]) for k in kids), _entry("ok", status="measured", infra=False, reason=""))
    verdict = dl.deterministic(_q(), _facts([_job(), *kids], ledger), now=NOW, cfg=_cfg())
    assert verdict.decision == "close" and verdict.rule == "verified"
    assert verdict.action is None and verdict.evidence["reused_child"] == "ok"


def test_an_open_ledger_attempt_closes_the_question_instead_of_requeueing():
    kids = [_verify(i, "hydra") for i in range(3)]
    ledger = _ledger(*(_entry(k["id"]) for k in kids), _entry("run", status="open", infra=False, reason=""))
    verdict = dl.deterministic(_q(), _facts([_job(), *kids], ledger), now=NOW, cfg=_cfg())
    assert verdict.decision == "close" and verdict.rule == "verification_open"
    assert verdict.evidence["verify_job"] == "run"


def test_a_non_infrastructure_failure_is_never_requeued():
    kids = [_verify(i, "hydra", failure="branch_not_found") for i in range(3)]
    ledger = _ledger(*(_entry(k["id"], infra=False, reason="branch_not_found") for k in kids))
    assert dl.deterministic(_q(), _facts([_job(), *kids], ledger), now=NOW, cfg=_cfg()) is None


def test_the_judges_retry_never_requeues_a_final_failure():
    kids = [_verify(i, "hydra", failure="branch_not_found") for i in range(3)]
    ledger = _ledger(*(_entry(k["id"], infra=False, reason="branch_not_found") for k in kids))
    parsed = {"outcome": "retry", "reason": "try again", "evidence_refs": ["x"]}
    verdict = dl.from_judge(_q(), _facts([_job(), *kids], ledger), parsed, model="m", now=NOW, cfg=_cfg())
    assert verdict.decision != "requeue" and verdict.action is None


def test_the_hourly_cap_holds_a_requeue(monkeypatch):
    monkeypatch.setenv(verify_ledger.ENV_CAP, "1")
    kids = [_verify(i, "hydra") for i in range(3)]
    recent = _entry("other", status="measured", infra=False, reason="", head="d" * 40, at=NOW - 60)
    ledger = _ledger(*(_entry(k["id"]) for k in kids), recent)
    verdict = dl.deterministic(_q(), _facts([_job(), *kids], ledger), now=NOW, cfg=_cfg())
    assert verdict.decision == "skip" and verdict.rule == "verify_hourly_cap"


def test_without_a_ledger_the_requeue_is_unchanged():
    """The ``HIVE_VERIFY_ONCE=0`` kill switch: no ledger, the decision logic's own rule."""
    kids = [_verify(i, "hydra") for i in range(3)]
    verdict = dl.deterministic(_q(), _facts([_job(), *kids], None), now=NOW, cfg=_cfg())
    assert verdict.decision == "requeue" and verdict.action["outcome"]["failed_hosts"] == ["hydra"]
    assert "verify_once" not in verdict.evidence


# ---- the ledger keeps a requeued attempt --------------------------------------------------------------


def test_a_requeued_child_keeps_its_failed_attempt_and_counts_as_a_submission(tmp_path):
    failed = _verify(0, "hydra")
    requeued = {**failed, "status": "queued", "claimed_by": None, "result": None, "ended_at": None}

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await verify_ledger.record_children(conn, [failed], now=NOW - 600)
            await verify_ledger.record_children(conn, [requeued], now=NOW)
            # seen again on the next tick: still one archived attempt, not two
            await verify_ledger.record_children(conn, [requeued], now=NOW + 60)
            return await verify_ledger.load(conn, now=NOW + 60)

    ledger = asyncio.run(work())
    assert len(ledger.failures(REPO, HEAD, TIP)) == 1, "the requeue must not erase the failed attempt"
    assert ledger.failures(REPO, HEAD, TIP)[0].host == "hydra"
    assert ledger.open(REPO, HEAD).child_id == failed["id"]
    assert ledger.submitted_since(NOW - 1) == 1, "the requeue is a submission inside the rolling hour"


def test_a_child_that_failed_again_after_a_requeue_is_two_attempts(tmp_path):
    first = _verify(0, "hydra")
    again = {**_verify(0, "cerberus"), "started_at": NOW - 300, "ended_at": NOW - 100}

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await verify_ledger.record_children(conn, [first], now=NOW - 600)
            await verify_ledger.record_children(conn, [again], now=NOW)
            return await verify_ledger.load(conn, now=NOW)

    ledger = asyncio.run(work())
    assert sorted(e.host for e in ledger.failures(REPO, HEAD, TIP)) == ["cerberus", "hydra"]


# ---- one head ---------------------------------------------------------------------------------------


def test_the_decision_logic_judges_the_head_the_verifier_asked_about():
    """The backfill moved a done-but-unmerged row to its branch tip (delivered_head); the job's result still
    names the first push. The verifier asked about the tip, so the question is not stale."""
    life = _life(head=HEAD)
    assert heads.judged_head(life) == live_verifier.delivered_head(life) == HEAD
    assert dl.current_head(_job(head=OLD), life) == HEAD
    verdict = dl.deterministic(_q(HEAD), dl.build_facts([_job(head=OLD)], [life]), now=NOW, cfg=_cfg())
    assert verdict is None or verdict.rule != "stale_head"


def test_the_live_verifier_head_helper_is_the_heads_module():
    row = {"delivered_head": "  ", "head_sha": "b" * 40}
    assert live_verifier.delivered_head(row) == heads.judged_head(row) == "b" * 40


def test_step_reads_the_ledger(tmp_path, monkeypatch):
    """``step`` loads the ledger from the control-plane store, so a stored question about a measured key is
    closed, not requeued."""
    kids = [_verify(i, "hydra") for i in range(3)]
    measured = {
        **_verify(9, "cerberus", status="done", failure=""),
        "result": {
            "head_sha": HEAD,
            "base_sha": TIP,
            "tests_base": {"passed": 5, "failed": 0},
            "tests_head": {"passed": 5, "failed": 0},
            "verified_at": NOW - 100,
        },
    }
    from hive.cp.loops import _insert_decision

    async def go():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await verify_ledger.record_children(conn, [*kids, measured], now=NOW - 60)
            q = _q()
            await _insert_decision(
                conn,
                job_id="J1",
                loop="verifier",
                rule=q.rule,
                action="ask_human",
                tier="automatic",
                mode="live",
                inputs=q.inputs,
                outcome=q.outcome,
                timestamp=NOW - 3600,
            )
            await conn.commit()
            # the bus listing no longer carries the measured child (purged): only the ledger knows
            return await dl.step(conn, [], [_life()], jobs=[_job(), *kids], now=NOW, cfg=_cfg(HIVE_DECISION_LLM="off"))

    out, report = asyncio.run(go())
    assert report["by_rule"].get("verified") == 1, report
    assert not [d for d in out if d.get("action") == "requeue_elsewhere"]
