"""Verify once per (repo, head, target, policy) (lifecycle review item 2, 2026-11-07).

Live 72 h: 2,209 verify children for 233 changes, up to 12 per head, one failure. Root cause of
the repeats (fixture from live rows 01a1af13 / 01a1a68e): the backfill judged a done-but-unmerged
row at the branch tip ARGONAS holds now (``head_sha`` = tip) while ``verification_history`` matched
its children against the head in the row's old ``result`` -- so the finished verification of the
tip never counted, and the verifier resubmitted it every ~30 min (the bus dedup window).
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import heads, live_mergetrain, live_verifier, runner, verify_ledger

OLD = "52b27e454934d01cce99c28d2f6138a4a4255b8d"  # the parent's result head (live 01a1af13)
NEW = "b893d75571c1" + "0" * 28  # the branch tip the verify children measured
TIP = "e3c946efa0" + "1" * 30  # the target tip they measured against
TIP2 = "9b4069e5e3" + "2" * 30
NOW = 1_794_066_000.0


class _Port:
    def __init__(self, target_tip=TIP, branch_tip=NEW):
        self.target_tip, self.branch_tip = target_tip, branch_tip

    def current(self, repo, ref):
        return self.target_tip if ref == "main" else self.branch_tip

    def is_ancestor(self, repo, ancestor, descendant):
        return False


class FakeBus:
    hosts_ok = True

    def host_rows(self, *, now=0.0):
        return [{"host": "hydra"}, {"host": "cerberus"}]


def _parent(job_id="01a1af13-38db-76e5-9898-a7778a364a7d", head=OLD):
    return {
        "id": job_id,
        "status": "done",
        "kind": "build:zeroclaw",
        "repo": "fleet-ops",
        "head_branch": "freebuff/FB164-20261103",
        "base_branch": "main",
        "started_at": NOW - 90_000,
        "result": {"head_sha": head, "remote_sha": head, "commits": [head]},
    }


def _child(child_id, parent_id, *, head=NEW, base=TIP, status="done", started=NOW - 3_600, **result):
    body = {"via": "hive_worker", "verify": True, "repo": "fleet-ops", "head_sha": head, "base_sha": base}
    if status == "done":
        body.update(tests_base={"passed": 10, "failed": 0}, tests_head={"passed": 10, "failed": 0})
        body["verified_at"] = started + 600
    body.update(result)
    return {
        "id": child_id,
        "parent_job_id": parent_id,
        "kind": "verify:build:zeroclaw",
        "status": status,
        "repo": "fleet-ops",
        "description": f"[verify] read-only verification of {head[:12]}. Run the repository suite on the base "
        f"(main) and again on the exact delivered commit {head} in a detached checkout",
        "started_at": started,
        "ended_at": started + 600 if status in ("done", "failed") else None,
        "claimed_by": "urn:agent:zeroclaw:hydra:x" if status != "queued" else None,
        "result": body,
    }


async def _tick_rows(tmp_path, jobs, *, port=None, now=NOW):
    runner._UNMERGED_CACHE.clear()
    runner._TARGET_TIPS.clear()
    live_mergetrain.set_port(port or _Port())
    try:
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT OR IGNORE INTO merge_lanes (name, target, targets_json, apply) "
                "VALUES ('fleet-ops','main','[\"main\"]',1)"
            )
            await conn.commit()
            await runner.backfill_lifecycle(conn, jobs, now=now)
            await verify_ledger.record_children(conn, jobs, now=now)
            await conn.commit()
            rows = await runner.lifecycle_rows(conn)
            ledger = await verify_ledger.load(conn, now=now)
            return rows, ledger
    finally:
        live_mergetrain.set_port(None)


def _by_id(rows):
    return {str(r["job_id"]): r for r in rows}


# ---- (3) one head helper ----------------------------------------------------------------------------


def test_judged_head_prefers_the_delivered_head():
    assert heads.judged_head({"delivered_head": NEW, "head_sha": OLD}) == NEW
    assert heads.judged_head({"head_sha": OLD}) == OLD
    assert heads.judged_head({"delivered_head": " ", "head_sha": OLD}) == OLD
    assert heads.judged_head({}) == ""


def test_backfill_names_one_head_for_the_verifier_and_the_reviewer(tmp_path):
    """The live repeat: the parent's result says OLD, the branch tip is NEW, the child verified NEW."""
    parent = _parent()
    child = _child("01a1b47c-3e7e-7000-8000-000000000001", parent["id"])
    rows, _ = asyncio.run(_tick_rows(tmp_path, [parent, child]))
    row = _by_id(rows)[parent["id"]]
    assert row["head_sha"] == NEW
    assert row["delivered_head"] == NEW, "the reviewer reads delivered_head: it must be the same head"
    assert row["verified_head"] == NEW, "the finished verification of the tip must count"
    assert runner.reviewer_row_facts(row)["delivered_head"] == NEW
    decisions, _ = live_verifier.decide_verifier(rows, now=NOW, bus=FakeBus())
    mine = [d for d in decisions if d["job_id"] == parent["id"]]
    assert mine and mine[0]["action"] == "wait" and mine[0]["rule"] == live_verifier.RULE_VERIFIED


# ---- (1) the ledger ---------------------------------------------------------------------------------


def test_the_ledger_records_measured_failed_and_open_children(tmp_path):
    parent = _parent()
    jobs = [
        parent,
        _child("c-done", parent["id"]),
        _child("c-infra", parent["id"], head="d" * 40, status="failed", failure_reason="clone_failed"),
        _child("c-final", parent["id"], head="e" * 40, status="failed", failure_reason="branch_not_found", base=""),
        _child("c-open", parent["id"], head="f" * 40, status="running", base=""),
    ]
    _, ledger = asyncio.run(_tick_rows(tmp_path, jobs))
    by = {e.child_id: e for e in ledger.entries}
    assert by["c-done"].status == "measured" and by["c-done"].target_sha == TIP and by["c-done"].head_sha == NEW
    assert by["c-infra"].status == "failed" and by["c-infra"].infra and by["c-infra"].host == "hydra"
    assert by["c-final"].status == "failed" and not by["c-final"].infra
    assert by["c-open"].status == "open"
    assert ledger.measured("fleet-ops", NEW, TIP).child_id == "c-done"
    assert ledger.measured("fleet-ops", NEW, TIP2) is None, "another target tip is another key"
    assert ledger.measured("fleet-ops", NEW).child_id == "c-done", "an unknown target reuses the newest"


def test_an_open_child_gone_from_the_listing_is_lost_after_the_ttl(tmp_path):
    parent = _parent()
    running = _child("c-open", parent["id"], status="running", base="")
    other = _child("c-other", parent["id"], head="d" * 40)

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await verify_ledger.record_children(conn, [running], now=NOW)
            # an hour later it is merely unlisted: still open
            await verify_ledger.record_children(conn, [other], now=NOW + 3_600)
            first = {e.child_id: e.status for e in (await verify_ledger.load(conn, now=NOW + 3_600)).entries}
            later = NOW + verify_ledger.OPEN_TTL_S + 1
            await verify_ledger.record_children(conn, [other], now=later)
            ledger = await verify_ledger.load(conn, now=later)
            return first, {e.child_id: e for e in ledger.entries}

    first, after = asyncio.run(work())
    assert first["c-open"] == "open"
    assert after["c-open"].status == "failed" and after["c-open"].failure_reason == "lost" and after["c-open"].infra


def test_an_empty_listing_marks_nothing_lost(tmp_path):
    running = _child("c-open", "p", status="running", base="")

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await verify_ledger.record_children(conn, [running], now=NOW)
            await verify_ledger.record_children(conn, [], now=NOW + 10 * verify_ledger.OPEN_TTL_S)
            return (await verify_ledger.load(conn, now=NOW)).entries[0].status

    assert asyncio.run(work()) == "open"


def test_rows_without_an_id_never_reach_the_ledger_and_an_empty_listing_prunes_nothing(tmp_path):
    nameless = _child("", "p")
    old = _child("c-old", "p")

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            first = await verify_ledger.record_children(conn, [nameless, old], now=NOW)
            later = NOW + verify_ledger.RETENTION_S + 1
            await verify_ledger.record_children(conn, [], now=later)
            kept = [e.child_id for e in (await verify_ledger.load(conn, now=later)).entries]
            await verify_ledger.record_children(conn, [_child("c-new", "p")], now=later)
            pruned = [e.child_id for e in (await verify_ledger.load(conn, now=later)).entries]
            return first, kept, pruned

    first, kept, pruned = asyncio.run(work())
    assert first["recorded"] == 1, "a row with no id is not a keyed child"
    assert kept == ["c-old"], "an empty listing deletes nothing"
    assert pruned == ["c-new"], "a real listing applies retention"


# ---- (1) the decision -------------------------------------------------------------------------------


def _ledger(*entries, now=NOW, policy="1"):
    return verify_ledger.Ledger(entries=list(entries), now=now, policy=policy)


def _entry(child_id, *, status="measured", head=NEW, target=TIP, infra=False, reason="", host="hydra", at=NOW - 600):
    return verify_ledger.Entry(
        child_id=child_id,
        repo="fleet-ops",
        head_sha=head,
        target_sha=target,
        policy="1",
        status=status,
        infra=infra,
        failure_reason=reason,
        host=host,
        submitted_at=at - 600,
        finished_at=at,
    )


def _row(job_id="r1", **facts):
    row = {
        "job_id": job_id,
        "state": "awaiting_review",
        "kind": "build:zeroclaw",
        "repo": "fleet-ops",
        "head_branch": "freebuff/FB164-20261103",
        "target_branch": "main",
        "head_sha": NEW,
        "delivered_head": NEW,
        "target_sha": TIP,
    }
    row.update(facts)
    return row


def _decide(rows, ledger, now=NOW):
    decisions, _ = live_verifier.decide_verifier(rows, now=now, bus=FakeBus(), ledger=ledger)
    return {d["job_id"]: d for d in decisions}


def test_a_measured_key_is_reused_by_every_row():
    out = _decide([_row("r1"), _row("r2"), _row("r3")], _ledger(_entry("c1")))
    assert {d["rule"] for d in out.values()} == {live_verifier.RULE_VERIFIED_ONCE}
    assert all(d["action"] == "wait" for d in out.values())
    assert out["r1"]["outcome"]["reused_child"] == "c1"


def test_the_live_repeat_is_not_resubmitted_without_row_facts():
    """The 12x head: the row carried no verified_head fact, the ledger still remembers the measurement."""
    out = _decide([_row("r1", verified_head=None)], _ledger(_entry("c1")))
    assert out["r1"]["rule"] == live_verifier.RULE_VERIFIED_ONCE


def test_a_new_target_tip_is_a_new_key():
    out = _decide([_row("r1", target_sha=TIP2, verified_head=NEW, verified_base=TIP)], _ledger(_entry("c1")))
    assert out["r1"]["action"] == "submit_verification"
    assert out["r1"]["inputs"]["verify_once"]["attempt"] == 0


def test_an_unknown_target_reuses_the_newest_measurement():
    out = _decide([_row("r1", target_sha=None)], _ledger(_entry("c1", target=TIP2)))
    assert out["r1"]["rule"] == live_verifier.RULE_VERIFIED_ONCE


def test_an_expired_measurement_is_measured_again():
    old = _entry("c1", at=NOW - verify_ledger.REUSE_TTL_S - 60)
    assert _decide([_row("r1")], _ledger(old))["r1"]["action"] == "submit_verification"


def test_an_open_child_of_the_key_waits():
    out = _decide([_row("r1")], _ledger(_entry("c1", status="open", target="")))
    assert out["r1"]["rule"] == live_verifier.RULE_OPEN_LEDGER


def test_a_non_infrastructure_failure_is_final_for_its_key():
    failed = _entry("c1", status="failed", reason="branch_not_found", target="")
    out = _decide([_row("r1")], _ledger(failed))
    assert out["r1"]["rule"] == live_verifier.RULE_FAILED_FINAL and out["r1"]["action"] == "ask_human"


def test_an_infrastructure_failure_backs_off_then_retries_on_another_host():
    failed = _entry("c1", status="failed", infra=True, reason="clone_failed", host="hydra", at=NOW - 10)
    early = _decide([_row("r1")], _ledger(failed))
    assert early["r1"]["rule"] == "verification_backoff"
    later = NOW + verify_ledger.BACKOFF_S + 1
    out = _decide([_row("r1")], _ledger(failed, now=later), now=later)
    decision = out["r1"]
    assert decision["action"] == "submit_verification"
    assert decision["inputs"]["verify_once"] == {"policy": "1", "attempt": 1, "avoid_hosts": ["hydra"]}

    class Client:
        actor_urn = "urn:test"
        calls: list = []

        def submit_job(self, spec):
            self.calls.append(spec)
            return {"id": "v2"}

    client = Client()
    asyncio.run(live_verifier.submit_verification(client, decision, _row("r1")))
    spec = client.calls[0]
    assert spec["eligible_hosts"] == ["cerberus"] and "hydra" in spec["pin_reason"]
    assert spec["idempotency_key"] == verify_ledger.idempotency_key("fleet-ops", NEW, TIP, "1", 1)


def test_infrastructure_attempts_are_bounded():
    fails = [
        _entry(f"c{i}", status="failed", infra=True, reason="lost", at=NOW - 100_000 + i)
        for i in range(verify_ledger.MAX_INFRA_ATTEMPTS)
    ]
    out = _decide([_row("r1")], _ledger(*fails))
    assert out["r1"]["rule"] == "verification_exhausted" and out["r1"]["action"] == "ask_human"


def test_the_hourly_cap_holds_new_submissions(monkeypatch):
    monkeypatch.setenv(verify_ledger.ENV_CAP, "1")
    recent = _entry("c0", head="d" * 40, at=NOW - 60)  # one submission inside the hour
    out = _decide([_row("r1")], _ledger(recent))
    assert out["r1"]["rule"] == live_verifier.RULE_HOURLY_CAP
    monkeypatch.setenv(verify_ledger.ENV_CAP, "2")
    out = _decide([_row("r1"), _row("r2", head_sha="9" * 40, delivered_head="9" * 40)], _ledger(recent))
    assert out["r1"]["action"] == "submit_verification"
    assert out["r2"]["rule"] == live_verifier.RULE_HOURLY_CAP, "a submission this tick counts too"


def test_a_fresh_ledger_keeps_the_row_facts():
    """Deploy day: the children are already purged, the ledger is empty; a verified row stays verified."""
    out = _decide([_row("r1", verified_head=NEW, verified_base=TIP)], _ledger())
    assert out["r1"]["rule"] == live_verifier.RULE_VERIFIED
    out = _decide([_row("r1", verified_head=NEW)], _ledger())
    assert out["r1"]["rule"] == live_verifier.RULE_VERIFIED, "a legacy fact with no base is not a new key"


def test_one_submission_per_key_even_with_an_empty_ledger():
    out = _decide([_row("r1"), _row("r2")], _ledger())
    assert out["r1"]["action"] == "submit_verification"
    assert out["r2"]["rule"] == live_verifier.RULE_OPEN_ELSEWHERE


def test_the_head_scoped_idempotency_key_coalesces_active_children():
    a = verify_ledger.idempotency_key("fleet-ops", NEW, TIP, "1", 0)
    assert a == verify_ledger.idempotency_key("fleet-ops", NEW.upper(), TIP, "1", 0)
    assert a == verify_ledger.idempotency_key("fleet-ops", NEW, TIP2, "1", 0)
    assert a == verify_ledger.idempotency_key("fleet-ops", NEW, TIP, "2", 0)


def test_a_policy_bump_re_verifies():
    out = _decide([_row("r1")], _ledger(_entry("c1"), policy="2"))
    assert out["r1"]["action"] == "submit_verification"


def test_a_measurement_that_found_the_branch_moved_answers_the_old_head(tmp_path):
    """Live faf367dbcc9b: asked for the old head, the worker measured the tip (head_moved). Until the backfill
    reads the tip, a row still naming the old head must not submit the same measurement again."""
    parent = _parent()
    moved = _child("c-moved", parent["id"], head=NEW)
    moved["description"] = moved["description"].replace(NEW, OLD).replace(NEW[:12], OLD[:12])
    moved["result"]["requested_head"] = OLD[:12]
    moved["result"]["head_moved"] = True

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await verify_ledger.record_children(conn, [moved], now=NOW)
            return await verify_ledger.load(conn, now=NOW)

    ledger = asyncio.run(work())
    entry = ledger.entries[0]
    assert entry.head_sha == NEW and entry.requested_head == OLD
    out = _decide([_row("r1", head_sha=OLD, delivered_head=OLD)], ledger)
    assert out["r1"]["rule"] == live_verifier.RULE_HEAD_MOVED and out["r1"]["action"] == "wait"
    assert _decide([_row("r1")], ledger)["r1"]["rule"] == live_verifier.RULE_VERIFIED_ONCE


# ---- (5) kill switch and dry run --------------------------------------------------------------------


def test_the_kill_switch_restores_the_per_row_rule(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_VERIFY_POLICY", "0")  # isolate the ledger from the policy
    parent = _parent()
    child = _child("c1", parent["id"])
    rows, _ = asyncio.run(_tick_rows(tmp_path, [parent, child]))
    for row in rows:
        row.pop("verified_head", None)  # the live failure: no row fact

    async def decide():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            return await runner.decide_verifier_live(conn, rows, now=NOW, bus=FakeBus())

    monkeypatch.setenv(verify_ledger.ENV_ONCE, "1")
    on, _ = asyncio.run(decide())
    monkeypatch.setenv(verify_ledger.ENV_ONCE, "0")
    off, _ = asyncio.run(decide())
    pick = lambda ds: next(d for d in ds if d["job_id"] == parent["id"])  # noqa: E731
    assert pick(on)["rule"] == live_verifier.RULE_VERIFIED_ONCE
    assert pick(off)["action"] == "submit_verification", "HIVE_VERIFY_ONCE=0 is the old behaviour"
    assert "verify_once" not in pick(off)["inputs"]


def test_a_dry_run_tick_submits_nothing_and_still_records_the_ledger(tmp_path, monkeypatch):
    import sqlite3

    monkeypatch.setenv("HIVE_CP_VERIFY_POLICY", "0")  # isolate the ledger from the policy
    monkeypatch.setenv("HIVE_CP_ACTOR_URN", "urn:agent:test:cp")
    db = tmp_path / "cp.db"
    seed = sqlite3.connect(db)
    seed.executescript(runner.LIFECYCLE_DDL)
    seed.executescript(runner.LANES_DDL)
    seed.execute(
        "INSERT INTO merge_lanes (name, target, targets_json, apply) VALUES ('fleet-ops','main','[\"main\"]',1)"
    )
    seed.execute(
        "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
        "VALUES ('verifier', 'dry_run', 10, 0, ?), ('placer', 'dry_run', 0, 0, ?)",
        (NOW, NOW),  # the placer is the loop that reads the host roster the verifier needs
    )
    seed.commit()
    seed.close()

    class Client:
        actor_urn = "urn:agent:test:cp"

        def __init__(self):
            self.calls = []

        def submit_job(self, spec):
            self.calls.append(spec)
            return {"id": "x"}

    client = Client()
    parent = _parent(head=NEW)
    child = _child("c-other", parent["id"], head="d" * 40)  # the ledger learns it; NEW stays unverified
    runner._UNMERGED_CACHE.clear()
    live_mergetrain.set_port(_Port())
    try:
        report = runner.tick(
            connection=runner.sqlite_connection(str(db)),
            bus_url="http://bus.invalid",
            fetcher=lambda: {"jobs": [parent, child]},
            backlog_fetcher=lambda path: {"jobs": []},
            hosts_fetcher=lambda *a, **k: {"hosts": [{"host": "hydra"}]},
            bus_port=client,
            now=NOW,
        )
    finally:
        live_mergetrain.set_port(None)
    assert client.calls == []
    assert report["loops"]["verifier"]["mode"] == "dry_run"
    assert report["verify_ledger"]["recorded"] == 1
    check = sqlite3.connect(db)
    try:
        actions = [tuple(r) for r in check.execute("SELECT action, rule FROM decisions WHERE loop = 'verifier'")]
    finally:
        check.close()
    assert ("submit_verification", "verification_unsubmitted") in actions, (
        "the decision is recorded as an observation, never executed"
    )


@pytest.mark.parametrize("measured_base", [None, TIP[:12], TIP[:12] + "a" * 28, TIP])
def test_full_observed_lane_pair_requires_exact_facts_and_ledger_evidence(measured_base):
    row = _row(verification_target_branch="main", verified_head=NEW, verified_base=measured_base)
    assert (_decide([row], _ledger())["r1"]["rule"] == live_verifier.RULE_VERIFIED) == (measured_base == TIP)
    ledger = _ledger(_entry("prior", target=measured_base or ""))
    assert (ledger.measured("fleet-ops", NEW, TIP) is not None) == (measured_base == TIP)
    for short_head in (NEW[:12], NEW[:12] + "a" * 28):
        assert _ledger(_entry("prior", head=short_head, target=TIP)).measured("fleet-ops", NEW, TIP) is None
        stale = {**row, "verified_head": short_head, "verified_base": TIP}
        assert _decide([stale], _ledger())["r1"]["action"] == "submit_verification"


def test_wrong_pair_from_an_older_bus_never_populates_new_facts_or_success_ledger():
    child = _child("mixed", "parent", base=TIP2)
    child["description"] += f"\nVERIFY_COMMITS_V1 {NEW} {TIP}"
    facts = runner.verification_facts({}, child)
    assert facts["verification_failed"] and "verified_head" not in facts
    entry = verify_ledger._observe(child)
    assert (entry["status"], entry["failure_reason"], entry["target_sha"], entry["infra"]) == (
        "failed", "verify_pin_mismatch", TIP, 1
    )
    assert entry["tests_head"] is None


def test_new_lane_verifier_keeps_the_configured_ref_and_tip_together():
    row = _row(verification_target_branch="integration", target_branch="stacked-base")
    decision = _decide([row], _ledger())["r1"]
    assert decision["inputs"]["base_branch"] == "integration"
    from unittest.mock import Mock

    client = Mock(actor_urn="urn:test")
    client.submit_job.return_value = {"id": "verify-child"}
    asyncio.run(live_verifier.submit_verification(client, decision, row))
    spec = client.submit_job.call_args.args[0]
    assert spec["base_branch"] == "integration"
    assert spec["description"].splitlines()[-1] == f"VERIFY_COMMITS_V1 {NEW} {TIP}"


def test_expired_exact_pair_uses_stable_last_terminal_as_its_operation_generation():
    old = NOW - verify_ledger.REUSE_TTL_S - 60
    entries = [_entry("a", at=old), _entry("b", at=old), _entry("other-tip", target=TIP2, at=old + 1)]
    row = _row(verification_target_branch="main")
    for ledger in (_ledger(*entries), _ledger(*reversed(entries))):
        d = _decide([row], ledger)["r1"]
        assert d["action"] == "submit_verification"
        assert (d["inputs"]["verify_once"]["attempt"], d["inputs"]["verify_once"]["previous_child_id"]) == (0, "b")
