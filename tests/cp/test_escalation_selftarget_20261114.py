"""Lane B re-review of 06f06050: a self-target row is never fixed or reviewed by the ladder, the ledger outlives 30 days
of no change, and the policy alert is raised by the alerts tick.

* a row whose target branch IS its head branch (the lane's own integration branch) must not get a same-branch fix round
  (the fix child would push straight onto the integration branch, bypassing review and the merge train) nor a review
  (the bus refuses ``review_base_is_head`` every time, burning two tries per rung): the ladder goes to the person rung,
  and the fix-round handler refuses it on its own;
* the progress ledger expires a row by the time it stopped being a candidate, not by the time its state last changed;
* ``alerts.tick`` raises ``escalation_policy_invalid`` (a test at the tick, so removing the call is noticed).
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
from collections import Counter

import pytest

from hive.cp import alerts, escalation, live_registry, live_reviewer, runner

NOW = 1_800_000_000.0
H = 3600.0
HEAD = "a" * 40


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for name in (
        "HIVE_CP_ESCALATION",
        "HIVE_CP_ESCALATION_POLICY",
        "HIVE_CP_LIVE_EXCLUDE_REPOS",
        "HIVE_CP_LIVE_FIX_ROUND",
    ):
        monkeypatch.delenv(name, raising=False)
    for name in (alerts.ALERTS_ENV, alerts.RENOTIFY_ENV):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HIVE_REVIEW_POLICY", "off")
    import hive.review_policy as review_policy

    monkeypatch.setattr(review_policy, "strength", lambda model: {"deepseek-flash": 0.86}.get(str(model)))


def row(jid="01a1c000-0001", state="review_changes_requested", age_h=4.0, **extra):
    base = {
        "job_id": jid,
        "state": state,
        "entered_at": NOW - age_h * H,
        "repo": "graeae-hive",
        "head_branch": f"hv/{jid[-4:]}",
        "target_branch": "deploy/integrate-20261017",
        "kind": "build:zeroclaw",
        "status": "done",
        "claimed_model": "qwen3-coder-27b",
        "head_sha": HEAD,
        "delivered_head": HEAD,
        "review_rounds": 0,
        "review_child": "",
        "review_child_status": "",
        "review_verdict": "request_changes",
        "verdict_head": HEAD,
        "review_model": "deepseek-flash",
        "approve_models_at_head": [],
    }
    base.update(extra)
    return base


def pick(
    r, *, exclude_routes=frozenset(), exclude_families=frozenset(), strong_only=False, floor=False, strong_min=0.0
):
    return {
        "route": "muse-contrib",
        "route_launch": "muse-contrib",
        "route_family": "muse",
        "authors": ["qwen3-coder-27b"],
    }


def ctx(**kw):
    policy, _ = escalation.load_policy()
    kw.setdefault("children", {})
    kw.setdefault("pick", pick)
    return escalation.Context(now=NOW, policy=policy, mode=kw.pop("mode", "on"), strong_min=0.8, **kw)


def selftarget(**extra):
    r = row(**extra)
    r["target_branch"] = r["head_branch"]
    return r


# ---------------------------------------------------------------------------
# the ladder
# ---------------------------------------------------------------------------


def test_a_self_target_row_gets_no_fix_round_and_no_review_from_the_ladder():
    probe = escalation.Verdict  # the probe the review ran: ('fix_round_same_branch', branch hv/0001, target hv/0001)
    assert probe
    entries, summary = escalation.plan([selftarget(age_h=3)], ctx())
    assert entries == [], "nothing is emitted for it: not a fix round, not a review"
    assert summary["skips"] == {"fix_round_same_branch:self_target": 1, "submit_review:self_target": 1}


def test_a_self_target_row_goes_straight_to_the_person_rung_without_burning_tries():
    r = selftarget(age_h=9)  # past the 4 x SLA person window of a 2 h class
    entries, summary = escalation.plan([r], ctx())
    (entry,) = entries
    assert (entry["action"], entry["rule"]) == ("ask_human", "escalation:fix_in_progress:person")
    skipped = {(s["action"], s["reason"]) for s in entry["outcome"]["evidence"]["skipped"]}
    assert ("fix_round_same_branch", "self_target") in skipped and ("submit_review", "self_target") in skipped
    assert "failed" not in entry["outcome"]["question"], "no try was spent on it"


def test_the_same_holds_for_a_waiting_review_and_a_refresh_of_a_self_target_row():
    waiting = selftarget(state="awaiting_review", status="needs-review", age_h=13)
    (entry,), _ = escalation.plan([waiting], ctx())
    assert entry["action"] == "ask_human"
    merge = selftarget(jid="01a1c100-0001", state="merge_ready", age_h=5)
    (entry,), _ = escalation.plan(
        [merge],
        ctx(
            blockers={"01a1c100-0001": ("conflict", "x")},
            tips={("graeae-hive", merge["target_branch"]): "c" * 40},
            git_port=True,
        ),
    )
    assert entry["action"] == "ask_human"


def test_an_ordinary_row_still_takes_its_fix_round():
    entries, _ = escalation.plan([row(age_h=3)], ctx())
    assert [e["action"] for e in entries] == ["fix_round_same_branch"]


# ---------------------------------------------------------------------------
# the handler
# ---------------------------------------------------------------------------


def _entry(branch="hv/0001"):
    return {
        "job_id": "01a1c000-0001",
        "inputs": {"repo": "graeae-hive", "branch": branch, "delivered_head": HEAD, "next_round": 1, "max_rounds": 2},
    }


@pytest.mark.parametrize("field", ["target_branch", "base_branch"])
def test_the_fix_round_spec_refuses_a_branch_that_is_the_target(field):
    r = {"job_id": "01a1c000-0001", "repo": "graeae-hive", "head_branch": "hv/0001", "head_sha": HEAD, field: "hv/0001"}
    with pytest.raises(live_registry.Refused, match="branch_is_target"):
        live_reviewer.fix_round_spec(_entry(), r)
    other = {**r, field: "deploy/integrate-20261017"}
    assert live_reviewer.fix_round_spec(_entry(), other)["head_branch"] == "hv/0001"


def test_the_fix_round_spec_refuses_a_target_the_decision_names():
    entry = _entry()
    entry["inputs"]["target_branch"] = "hv/0001"
    r = {"job_id": "01a1c000-0001", "repo": "graeae-hive", "head_branch": "hv/0001", "head_sha": HEAD}
    with pytest.raises(live_registry.Refused, match="branch_is_target"):
        live_reviewer.fix_round_spec(entry, r)


def test_the_handler_never_submits_a_fix_job_for_a_self_target_row():
    class Client:
        actor_urn = "urn:test"

        def __init__(self):
            self.jobs = []

        def submit_job(self, spec):
            self.jobs.append(spec)
            return {"id": "x"}

    client = Client()
    r = {
        "job_id": "01a1c000-0001",
        "repo": "graeae-hive",
        "head_branch": "hv/0001",
        "target_branch": "hv/0001",
        "head_sha": HEAD,
    }
    with pytest.raises(live_registry.Refused, match="branch_is_target"):
        asyncio.run(live_reviewer.fix_round(client, _entry(), r))
    assert client.jobs == []


# ---------------------------------------------------------------------------
# the ledger
# ---------------------------------------------------------------------------


def _ledger(path):
    async def go():
        async with runner.sqlite_connection(path) as conn:
            await conn.execute(escalation.LEDGER_DDL)
            await conn.commit()

    asyncio.run(go())


def _sync(path, history, entered, now):
    async def go():
        async with runner.sqlite_connection(path) as conn:
            out = await escalation.sync_ledger(conn, history, entered, now=now)
            await conn.commit()
            return out

    return asyncio.run(go())


def _rows(path):
    conn = sqlite3.connect(path)
    try:
        return {
            r[0]: (r[1], r[2]) for r in conn.execute("SELECT job_id, entered_at, updated_at FROM escalation_ledger")
        }
    finally:
        conn.close()


def test_a_still_stuck_row_keeps_its_ledger_record_past_the_expiry(tmp_path):
    """Day 33, nothing changed since day 0: rung 1 must not fire again and the person must not be asked twice."""
    path = str(tmp_path / "cp.db")
    _ledger(path)
    entered = {"stuck": NOW, "gone": NOW}
    history = {
        "stuck": escalation.RowHistory(executed=Counter({1: 1}), last_exec_at=NOW + 60, asked=True),
        "gone": escalation.RowHistory(executed=Counter({1: 1}), last_exec_at=NOW + 60),
    }
    _sync(path, history, entered, NOW + 120)
    assert set(_rows(path)) == {"stuck", "gone"}
    # day 33: both decisions pruned long ago; only "stuck" is still a candidate
    later = NOW + 33 * 86400.0
    restored = _sync(path, {}, {"stuck": NOW}, later)
    assert restored["stuck"].executed == Counter({1: 1}) and restored["stuck"].asked is True
    rows = _rows(path)
    assert "stuck" in rows and rows["stuck"][1] >= later - 86400.0, "a current candidate is refreshed"
    assert "gone" not in rows, "a row that left is dropped after the keep window"


def test_a_row_that_left_is_kept_until_the_keep_window_passes(tmp_path):
    path = str(tmp_path / "cp.db")
    _ledger(path)
    _sync(
        path, {"left": escalation.RowHistory(executed=Counter({1: 1}), last_exec_at=NOW + 60)}, {"left": NOW}, NOW + 120
    )
    _sync(path, {}, {}, NOW + 20 * 86400.0)
    assert "left" in _rows(path)
    _sync(path, {}, {}, NOW + 31 * 86400.0)
    assert "left" not in _rows(path)


# ---------------------------------------------------------------------------
# the alerts tick
# ---------------------------------------------------------------------------


def _open_alerts(path):
    conn = sqlite3.connect(path)
    try:
        return conn.execute("SELECT kind, key, severity FROM cp_alerts WHERE cleared_at IS NULL").fetchall()
    finally:
        conn.close()


def test_the_alerts_tick_raises_and_clears_the_policy_alert(tmp_path):
    path = str(tmp_path / "cp.db")

    async def go(error):
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT OR REPLACE INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
                "VALUES ('escalation', 'dry_run', 10, 0, 0)"
            )
            await conn.commit()
            entry = escalation.summary_entry({"mode": "dry_run", "policy": "x"}, policy_error=error)
            await runner.record_decisions(conn, "escalation", [entry], now=NOW)
            await conn.commit()
            sent = []
            await alerts.tick(conn, {}, [], now=NOW + 60, notifier=sent.append)
            return sent

    sent = asyncio.run(go("bad.json: PolicyError: class x: unknown state ['awaiting_reviw']"))
    assert ("escalation_policy_invalid", "policy", "high") in _open_alerts(path)
    assert any(m.get("kind") == "escalation_policy_invalid" for m in sent), "the operator is told, not only the table"

    # a valid file is read at the next summary: the alert clears
    async def clear():
        async with runner.sqlite_connection(path) as conn:
            entry = escalation.summary_entry({"mode": "dry_run", "policy": "y"})
            await runner.record_decisions(conn, "escalation", [entry], now=NOW + 1800)
            await conn.commit()
            await alerts.tick(conn, {}, [], now=NOW + 1860, notifier=lambda m: None)

    asyncio.run(clear())
    assert not [a for a in _open_alerts(path) if a[0] == "escalation_policy_invalid"]


def test_the_tick_computes_the_policy_alert_through_its_own_producer(monkeypatch, tmp_path):
    """Remove the producer from the tick and no alert exists: the tick, not the producer, is what is pinned."""
    called = []

    async def producer(conn, *, now):
        called.append(now)
        return []

    monkeypatch.setattr(alerts, "escalation_policy_alerts", producer)
    path = str(tmp_path / "cp.db")

    async def go():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await alerts.tick(conn, {}, [], now=NOW, notifier=lambda m: None)

    asyncio.run(go())
    assert called == [NOW]
    assert json.dumps(called)
