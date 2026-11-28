"""Doctor <-> merge pass contracts measured live on PYTHIA (2026-11-02).

1. The watchdog said ``merge_pass_heartbeat=none`` / ``slo=merge_pass_silent``
   while the merge pass heartbeated the bus every two minutes. The merge pass
   registers as ``kind=human`` (runtime ``human``) with the ``merge-pass``
   capability, ``version: merge-pass/2`` and ``metadata.daemon: merge-pass``
   (fleet-ops ``merge_pass/bus.py`` ``register``); the doctor matched only
   ``urn``/``kind``/``runtime``, so it never found it. The agent rows below are
   the live ``GET /v1/agents?include_offline=true`` shape.
2. Rows sat in ``review_state.state = approved_mergeable`` on a WEAK approval
   (``cerberus-reviewer`` / ``tydeus-reviewer``) or a stale head while the merge
   pass said ``not mergeable: needs strong reviewer``. The closure now demotes
   such a row to ``awaiting_review`` with the approval kept in ``tried[]`` and a
   ``strong_review_handoff`` marker for the head, so doctor-owned strong review
   picks it up and the review queue does not re-record the weak approval.
   Fixtures: the three live rows (01a1988f-4c65, 01a19c7e-3da4, 01a19a28-8cc4),
   free text redacted.

Fakes only: no bus, no host, no network.
"""

from __future__ import annotations

import copy
import json
import sys
from pathlib import Path

import pytest

from hive import review_queue as rq
from hive.workers import doctor_closure as dc
from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

HERE = Path(__file__).parent
FIXTURES = HERE / "tests" / "fixtures" / "doctor_contracts_20261102"
CONTRACT = HERE / "tests" / "fixtures" / "merge_pass_contract"
NOW = 1793652700.0
LIVE_ROWS = ("01a1988f-4c65", "01a19c7e-3da4", "01a19a28-8cc4")


@pytest.fixture(autouse=True)
def table_only(monkeypatch):
    monkeypatch.setitem(sys.modules, "provenance", None)
    monkeypatch.setitem(sys.modules, "hive.llm_roles", None)
    rq._family_of_cached.cache_clear()
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(dr, "DRY_RUN", False)
    yield
    rq._family_of_cached.cache_clear()


@pytest.fixture
def state():
    return DurableStateStore(MemoryBackend(), refresh_secs=0.0)


def live(name: str) -> dict:
    return json.loads((FIXTURES / f"{name}.json").read_text())


# ── 1. the merge-pass heartbeat the watchdog reads ──────────────────────────

MERGE_PASS_AGENT = {
    "urn": "urn:agent:human:pythia:cdb3bfb3-f610-45dc-a9d5-070efdf49cf5",
    "kind": "human",
    "host": "pythia",
    "status": "online",
    "last_heartbeat": NOW - 66.0,
    "capabilities": ["orchestrator", "merge-pass", "bus-http-write"],
    "version": "merge-pass/2",
    "metadata": {"daemon": "merge-pass", "pid": 2164621},
    "pid": None,
    "runtime": "human",
    "model": "none",
    "provider": "none",
    "cost_tier": "C",
    "autonomy_level": "autonomous",
    "display": "human@pythia",
}
DOCTOR_AGENT = {
    "urn": "urn:agent:doctor:pythia:480adb0b-275e-4fa1-8521-3419a6e9e630",
    "kind": "doctor",
    "host": "pythia",
    "status": "online",
    "last_heartbeat": NOW - 5.0,
    "capabilities": ["triage", "diagnose", "fix-agents", "bus-http-read", "bus-http-write"],
    "version": "zeroclaw-doctor/1.0",
    "metadata": {"agent_alias": "hive_doctor", "daemon": "zeroclaw_doctor.py"},
    "runtime": "doctor",
}
SYSTEM_AGENT = {
    "urn": "urn:agent:system:pythia:59b5d9d4-c150-4a21-a13a-0dd03567c373",
    "kind": "system",
    "host": "pythia",
    "status": "online",
    "last_heartbeat": NOW - 1.0,
    "capabilities": ["system", "host", "docker", "podman"],
    "version": "Linux-7.0.0-38-generic-x86_64-with-glibc2.43",
    "metadata": {"specs": {"hostname": "pythia"}},
}


def test_the_live_merge_pass_agent_row_is_found():
    agents = [SYSTEM_AGENT, DOCTOR_AGENT, MERGE_PASS_AGENT]
    assert dc.merge_pass_heartbeat_age(agents, now=NOW) == pytest.approx(66.0)


def test_other_agents_on_the_same_host_are_never_the_merge_pass():
    assert dc.merge_pass_heartbeat_age([SYSTEM_AGENT, DOCTOR_AGENT], now=NOW) is None
    assert dc.merge_pass_heartbeat_age([], now=NOW) is None
    assert dc.merge_pass_heartbeat_age(None, now=NOW) is None


def test_the_heartbeat_threshold_defaults_to_ten_minutes():
    assert dc.MERGE_PASS_HEARTBEAT_MAX_AGE_SEC == 600.0


def test_an_iso_or_text_heartbeat_is_read_too():
    iso = {**MERGE_PASS_AGENT, "last_heartbeat": "2026-11-02T20:00:00Z"}
    at = 1793649600.0  # 2026-11-02T20:00:00Z
    assert dc.merge_pass_heartbeat_age([iso], now=at + 30) == pytest.approx(30.0)
    text = {**MERGE_PASS_AGENT, "last_heartbeat": str(NOW - 12)}
    assert dc.merge_pass_heartbeat_age([text], now=NOW) == pytest.approx(12.0)
    junk = {**MERGE_PASS_AGENT, "last_heartbeat": "yesterday"}
    assert dc.merge_pass_heartbeat_age([junk], now=NOW) is None


def test_each_identity_field_alone_finds_the_merge_pass():
    bare = {"urn": "urn:agent:human:pythia:x", "kind": "human", "last_heartbeat": NOW - 1}
    assert dc.merge_pass_heartbeat_age([bare], now=NOW) is None
    assert dc.merge_pass_heartbeat_age([{**bare, "capabilities": ["merge-pass"]}], now=NOW) is not None
    assert dc.merge_pass_heartbeat_age([{**bare, "metadata": {"daemon": "merge-pass"}}], now=NOW) is not None
    assert dc.merge_pass_heartbeat_age([{**bare, "version": "merge-pass/2"}], now=NOW) is not None
    # a version that merely mentions it is not the daemon
    assert dc.merge_pass_heartbeat_age([{**bare, "version": "not-merge-pass-x"}], now=NOW) is None


def _sweep(rows, state, agents, **kw):
    published = []
    summary = dc.closure_sweep(
        rows,
        state=state,
        children=lambda row: [],
        pick=lambda row: [],
        submit=lambda *a: "x",
        patch_result=lambda row, updates: True,
        publish=lambda topic, payload: published.append((topic, payload)),
        agents=lambda: agents,
        now=NOW,
        **kw,
    )
    return summary, published


def test_the_stats_line_reads_the_live_heartbeat_and_no_alarm_fires(state):
    summary, published = _sweep([], state, [SYSTEM_AGENT, DOCTOR_AGENT, MERGE_PASS_AGENT])
    assert "merge_pass_heartbeat=66s" in summary["stats_line"]
    assert "merge_pass_silent" not in summary["slo"]["breaches"]
    assert published == []


def test_a_stale_live_heartbeat_alarms_after_the_threshold(state):
    stale = {**MERGE_PASS_AGENT, "last_heartbeat": NOW - 601.0}
    summary, published = _sweep([], state, [stale])
    assert summary["slo"]["breaches"] == ["merge_pass_silent"]
    assert published and published[0][1]["merge_pass_heartbeat_age_sec"] == pytest.approx(601.0)


def test_a_missing_merge_pass_still_reads_none(state):
    summary, _ = _sweep([], state, [SYSTEM_AGENT, DOCTOR_AGENT])
    assert "merge_pass_heartbeat=none" in summary["stats_line"]
    assert summary["slo"]["breaches"] == ["merge_pass_silent"]


def test_the_threshold_is_configurable(monkeypatch, state):
    monkeypatch.setattr(dc, "MERGE_PASS_HEARTBEAT_MAX_AGE_SEC", 30.0)
    summary, _ = _sweep([], state, [MERGE_PASS_AGENT])
    assert summary["slo"]["breaches"] == ["merge_pass_silent"]


# ── 2. weak / stale approvals are demoted to the strong review ──────────────


class Bus:
    def __init__(self, kids=None):
        self.kids = kids or {}
        self.submitted = []
        self.patches = []

    def sweep(self, rows, state, **kw):
        kw.setdefault("now", NOW)

        def submit(row, route, attempt):
            self.submitted.append((row["id"], route["model_id"], attempt))
            return f"01a19f00-0000-7000-8000-{len(self.submitted):012d}"

        def patch(row, updates):
            self.patches.append((row["id"], copy.deepcopy(updates)))
            return True

        return dc.closure_sweep(
            rows,
            state=state,
            children=lambda row: list(self.kids.get(row["id"], [])),
            pick=lambda row: [
                r
                for r in (
                    {"id": "meta-muse", "model_id": "muse-spark-1.3", "family": "meta"},
                    {"id": "cerberus-reviewer", "model_id": "cerberus-reviewer", "family": "openai"},
                )
                if r["family"] != rq.family_of(dc.author_of(row))
            ],
            submit=submit,
            patch_result=patch,
            publish=lambda topic, payload: None,
            agents=lambda: [MERGE_PASS_AGENT],
            **kw,
        )

    def last(self, jid, key):
        for pid, updates in reversed(self.patches):
            if pid == jid and key in updates:
                return updates[key]
        return None


def _fresh(row):
    """The live row with its legacy strong-review record out of backoff."""
    sr = row["result"]["review_state"].get("strong_review") or {}
    sr.update({"state": dc.SR_FAILED, "job_id": None, "next_attempt_at": None, "attempt": 0})
    return row


@pytest.mark.parametrize("name", LIVE_ROWS)
def test_a_live_weak_approval_is_demoted_and_its_evidence_kept(name, state):
    row = _fresh(live(name))
    before = row["result"]["review_state"]
    approval = before["approved_mergeable"]
    bus = Bus()
    summary = bus.sweep([row], state)
    jid = row["id"]
    assert summary["demoted"] == {jid: "weak_only"}
    rs = bus.last(jid, "review_state")
    assert rs["state"] == "awaiting_review"
    assert rs["approved_mergeable"] is None and rs["approved"] is None
    assert rs.get("reviewer_model") is None
    entry = rs["tried"][-1]
    assert entry["failure"] == dc.DEMOTED_FAILURE and entry["reason"] == "weak_only"
    assert entry["approval"] == approval  # the evidence, verbatim
    assert entry["model_id"] == "cerberus-reviewer"
    assert rs["tried"][: len(before["tried"])] == before["tried"]  # nothing older dropped
    assert rs["strong_review_handoff"]["head"] == dr.delivered_head(row)
    # the strong review the handoff is for, in the same sweep
    assert [s[1] for s in bus.submitted] == ["muse-spark-1.3"]
    assert rs["strong_review"]["state"] == dc.SR_REQUESTED
    assert bus.last(jid, "merge_ready") is None


@pytest.mark.parametrize("name", LIVE_ROWS)
def test_the_demoted_row_no_longer_reads_approved_to_the_merge_pass(name, state, monkeypatch):
    monkeypatch.syspath_prepend(str(CONTRACT))
    for mod in [m for m in sys.modules if m == "merge_pass" or m.startswith("merge_pass.")]:
        monkeypatch.delitem(sys.modules, mod)
    from merge_pass import bus as mp_bus

    row = _fresh(live(name))
    assert row["result"]["review_state"]["state"] in mp_bus.APPROVED_STATES  # the live mismatch
    bus = Bus()
    bus.sweep([row], state)
    after = {**row, "result": {**row["result"], "review_state": bus.last(row["id"], "review_state")}}
    assert after["result"]["review_state"]["state"] not in mp_bus.APPROVED_STATES


def test_the_demotion_is_idempotent(state):
    row = _fresh(live("01a1988f-4c65"))
    bus = Bus()
    bus.sweep([row], state)
    row["result"]["review_state"] = bus.last(row["id"], "review_state")
    tried = list(row["result"]["review_state"]["tried"])
    bus.patches.clear()
    summary = bus.sweep([row], state, now=NOW + 60)
    assert summary.get("demoted", {}) == {}
    rs = bus.last(row["id"], "review_state")
    assert rs is None or rs["tried"] == tried


def test_a_dry_run_reports_the_demotion_and_writes_nothing(state):
    row = _fresh(live("01a19c7e-3da4"))
    bus = Bus()
    summary = bus.sweep([row], state, dry_run=True)
    assert summary["demoted"] == {row["id"]: "weak_only"}
    assert bus.patches == [] and bus.submitted == []


def _row_with(approval_reviewers, *, head=None, author="deepseek-flash", state_word="approved_mergeable"):
    row = _fresh(live("01a19a28-8cc4"))
    rs = row["result"]["review_state"]
    tip = dr.delivered_head(row)
    block = {**rs["approved_mergeable"], "reviewers": approval_reviewers, "head_sha": head or tip}
    rs.update({"state": state_word, "approved": block, "approved_mergeable": block, "author": author})
    return row


def test_a_strong_approval_on_the_head_is_never_demoted(state):
    for reviewer in ("muse-spark-1.3", "MiniMax-M3", "nvidia/nemotron-3-ultra-550b-a55b"):
        row = _row_with([reviewer, "cerberus-reviewer"])
        assert dc.demotion_reason(row, row["result"]["review_state"]) == ""


def test_a_strong_approval_on_a_stale_head_is_demoted(state):
    row = _row_with(["muse-spark-1.3"], head="f" * 40)
    assert dc.demotion_reason(row, row["result"]["review_state"]) == "stale_head"


def test_an_author_family_approval_is_demoted(state):
    row = _row_with(["deepseek-flash"])
    assert dc.demotion_reason(row, row["result"]["review_state"]) == "author_family"


def test_an_approval_with_no_reviewer_is_demoted(state):
    row = _row_with([])
    assert dc.demotion_reason(row, row["result"]["review_state"]) == "no_reviewer"
    row["result"]["review_state"]["approved"] = None
    row["result"]["review_state"]["approved_mergeable"] = None
    assert dc.demotion_reason(row, row["result"]["review_state"]) == "no_reviewer"


def test_a_weak_legacy_approved_block_alone_is_demoted_too(state):
    row = _row_with(["tydeus-reviewer"], state_word="awaiting_review")
    row["result"]["review_state"]["approved_mergeable"] = None
    assert dc.demotion_reason(row, row["result"]["review_state"]) == "weak_only"


def test_a_row_with_no_approval_is_left_alone(state):
    row = _fresh(live("01a19a28-8cc4"))
    rs = row["result"]["review_state"]
    rs.update({"state": "awaiting_review", "approved": None, "approved_mergeable": None})
    assert dc.demotion_reason(row, rs) == ""


def test_the_quorum_mirror_agrees_with_the_vendored_merge_pass(monkeypatch):
    monkeypatch.syspath_prepend(str(CONTRACT))
    for mod in [m for m in sys.modules if m == "merge_pass" or m.startswith("merge_pass.")]:
        monkeypatch.delitem(sys.modules, mod)
    from merge_pass import quorum

    policy = quorum.QuorumPolicy()
    names = [
        "cerberus-reviewer",
        "tydeus-reviewer",
        "gpt-oss-20b",
        "qwen38",
        "gemma4-31b",
        "muse-spark-1.3",
        "muse",
        "MiniMax-M3",
        "MiniMax-M3.1-Flash",
        "deepseek-flash",
        "deepseek",
        "nvidia/nemotron-3-ultra-550b-a55b",
        "gpt-6-luna",
        "codex",
        "glm",
        "unknown",
        "",
    ]
    for name in names:
        assert dc.quorum_strong(name) == policy.is_strong(name), name
    for author in ("deepseek-flash", "MiniMax-M3", "muse-spark-1.3", "qwen38"):
        for name in names:
            assert dc.quorum_same_family(author, name) == policy.bans_family(author, name), (author, name)


def test_the_demoted_approval_head_still_counts_for_obsolete_proof():
    row = _row_with(["cerberus-reviewer"], head="e" * 40)
    rs = row["result"]["review_state"]
    demoted = dc.demoted_review_state(row, rs, "stale_head", now=NOW)
    after = {**row, "result": {**row["result"], "review_state": demoted}}
    assert "e" * 40 in dr.obsolete_heads(after)


# ── the review queue stands down on a handed-off head (no demote/approve loop) ─


@pytest.fixture
def doctor_bus(monkeypatch):
    from hive.workers import doctor

    doctor.STATE = DurableStateStore(MemoryBackend(), refresh_secs=0)
    calls = []
    kids: dict[str, dict] = {}
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda topic, body: None)
    monkeypatch.setattr(doctor, "REVIEW_QUEUE_ROUTE_HEALTH", {})
    monkeypatch.setattr(doctor, "REVIEW_QUEUE_ROUTE_LOAD", lambda: 0)

    def http(method, path, body=None, **kwargs):
        calls.append((method, path, body))
        if method == "GET" and "parent_job_id=" in path:
            return 200, {"jobs": list(kids.values())}
        if method == "GET" and path.startswith("/v1/jobs/"):
            return 200, kids.get(path.rsplit("/", 1)[-1], {})
        if method == "POST" and path == "/v1/jobs":
            return 201, {"id": "review-child"}
        return 200, {}

    monkeypatch.setattr(doctor, "_http", http)
    return doctor, calls, kids


def _demoted_live_row():
    row = _fresh(live("01a1988f-4c65"))
    rs = row["result"]["review_state"]
    row["result"]["review_state"] = dc.demoted_review_state(row, rs, "weak_only", now=NOW)
    return row


def test_the_review_queue_does_not_re_record_the_weak_approval(doctor_bus):
    doctor, calls, kids = doctor_bus
    row = _demoted_live_row()
    # The worker's own auto review (cerberus approve) has NOT been consumed.
    auto = "01a199cd-4b39-7be6-b9db-49c4635ceede"
    row["result"]["auto_review_job_id"] = auto
    row["result"]["review_state"].pop("consumed_auto_review_job_id", None)
    kids[auto] = {
        "id": auto,
        "kind": "review:build:zeroclaw-20261102",
        "status": "done",
        "parent_job_id": row["id"],
        "result": {
            "verdict": {
                "reviewers": [{"model": "cerberus-reviewer", "verdict": "approve"}],
                "head_sha": dr.delivered_head(row),
            }
        },
    }
    outcome, new_state, _ = doctor.process_awaiting_review_row(row, now=NOW + 10)
    assert outcome == "strong_review_owned"
    assert new_state == row["result"]["review_state"]
    assert not [c for c in calls if c[0] in ("PATCH", "POST")]


def test_the_review_queue_sweep_counts_the_handoff_and_submits_nothing(doctor_bus):
    doctor, calls, _ = doctor_bus
    row = _demoted_live_row()
    summary = doctor.run_review_queue_sweep(rows=[row], now=NOW + 10)
    assert summary.get("strong_review_owned") == 1
    assert not [c for c in calls if c[:2] == ("POST", "/v1/jobs")]


def test_a_new_head_ends_the_handoff(doctor_bus):
    row = _demoted_live_row()
    state = row["result"]["review_state"]
    assert dc.strong_review_handoff(state, dr.delivered_head(row))
    assert not dc.strong_review_handoff(state, "b" * 40)


def test_the_closure_does_not_wait_on_the_review_queue_for_a_handed_off_row(state):
    row = _demoted_live_row()
    assert not dc.review_queue_owns(row)


def test_a_stale_base_row_routed_to_autonomy_is_demoted_too(state):
    row = _fresh(live("01a19a28-8cc4"))
    bus = Bus()
    nxt = {"reason": "stale_base", "action": "rebase", "owner": "doctor", "since": NOW - 60}
    summary = bus.sweep([row], state, autonomy=lambda r: {"closure": "stale_base", "next": nxt, "settled": False})
    assert summary["demoted"] == {row["id"]: "weak_only"}
    rs = bus.last(row["id"], "review_state")
    assert rs["state"] == "awaiting_review" and rs["tried"][-1]["failure"] == dc.DEMOTED_FAILURE
    assert bus.submitted == []  # autonomy owns the head: no review this sweep


def test_an_upstream_pr_repo_row_is_never_demoted(state):
    row = _fresh(live("01a19a28-8cc4"))
    row["repo"] = row["project"] = "zeroclaw"
    bus = Bus()
    summary = bus.sweep([row], state)
    assert "demoted" not in summary
    assert bus.last(row["id"], "review_state") is None


def test_the_closure_never_records_an_approval_its_demotion_would_refuse(state, monkeypatch):
    """No demote/approve oscillation: a strong approve the quorum's family ban refuses is not recorded."""
    row = _fresh(live("01a19a28-8cc4"))
    tip = dr.delivered_head(row)
    child = {
        "id": "01a19e00-0000-7000-8000-000000000009",
        "kind": "review:build:zeroclaw-20261102",
        "status": "done",
        "parent_job_id": row["id"],
        "claimed_model": "muse-spark-1.3",
        "ended_at": NOW - 60,
        "result": {
            "head_sha": tip,
            "reviewer": {"model": "muse-spark-1.3", "models": ["muse-spark-1.3"], "verdict": "approve"},
            "verdict": {"verdict": "approve", "head": tip},
        },
    }
    bus = Bus({row["id"]: [child]})
    assert bus.sweep([dict(copy.deepcopy(row))], state)["outcomes"] == {"strong_approved": 1}
    monkeypatch.setattr(dc, "quorum_same_family", lambda a, b: True)
    bus = Bus({row["id"]: [child]})
    summary = bus.sweep([row], state)
    assert "strong_approved" not in summary["outcomes"]
    rs = bus.last(row["id"], "review_state")
    assert rs["state"] == "awaiting_review" and rs["approved_mergeable"] is None
    row["result"]["review_state"] = rs
    again = bus.sweep([row], state, now=NOW + 60)
    assert again.get("demoted", {}) == {}


def test_a_doctor_only_strong_approval_the_quorum_refuses_is_demoted(monkeypatch):
    """Codex round 2: a name strong to the doctor but not to the merge-pass quorum is demoted.

    Since fleet-ops 9eab45e the quorum counts ``anthropic`` too, so the case is
    pinned on a quorum table WITHOUT it (the rule, not today's table)."""
    monkeypatch.setattr(dc, "_QUORUM_STRONG_FAMILIES", tuple(f for f in dc._QUORUM_STRONG_FAMILIES if f != "anthropic"))
    assert dr.is_strong_reviewer("claude-opus-5") and not dc.quorum_strong("claude-opus-5")
    row = _row_with(["claude-opus-5"])
    assert dc.demotion_reason(row, row["result"]["review_state"]) == "weak_only"
