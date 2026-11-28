"""Doctor closure: the triage queue drains with no orchestrator session (operator 2026-11-02).

Live 2026-11-02, 43 rows sat in triage. Eight carried ``approved_mergeable``
from ``cerberus-reviewer`` alone (a weak local reviewer that never counts),
three non-lane-B rows were parked ``attempts_exhausted_owner_wait`` with no
owner acting, finished review children and auto-triage reports nobody read
kept the count up, and no row said why it was not moving. These tests pin the
closure that replaces the orchestrator:

* a delivered row with no STRONG non-author approve on its exact head gets ONE
  strong cross-family review job, recorded on the row (job, model, family,
  head); a failed reviewer is never an approval and the next family is tried
  after a backoff;
* a strong approve is written in the shape the fleet-ops merge-pass quorum
  reads -- asserted with the merge pass's own functions (vendored contract);
* ``result.merge_ready`` is set on a strong approve of the exact head and
  cleared when the head moves;
* every non-moving row carries ``result.doctor_next``;
* the backlog SLO alarm is deduplicated and rate limited, recovers once, and
  alarms when the merge pass stops heartbeating;
* finished review children and stale auto-triage reports are settled;
* lane-B rows (RiskyEats, the two owner-wait chains) are never touched.

Fakes only: no bus, no host, no network.
"""

from __future__ import annotations

import copy
import sys
from pathlib import Path

import pytest

from hive import review_queue as rq
from hive.workers import doctor_closure as dc
from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

NOW = 1793640000.0
TIP = "86749ca0" + "1" * 32
NEW_TIP = "9a" * 20
PARENT = "01a19960-5829-7000-8000-000000000001"
CONTRACT = Path(__file__).parent / "tests" / "fixtures" / "merge_pass_contract"


@pytest.fixture(autouse=True)
def table_only(monkeypatch):
    """Family answers from the data files only (no deployed resolver modules)."""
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


def work_row(**over):
    row = {
        "id": PARENT,
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "project": "graeae-hive",
        "repo": "graeae-hive",
        "head_branch": "hv/gh-codex-per-job-model-20261031",
        "base_branch": "sonnet/opghw3-20261101",
        "claimed_model": "deepseek-flash",
        "result": {
            "head_sha": TIP,
            "base_sha": "0" * 40,
            "commits": [{"sha": TIP, "message": "work"}],
            "files_changed": ["hive/x.py"],
            "remote_verified": True,
        },
    }
    result = over.pop("result", None)
    row.update(over)
    if result is not None:
        row["result"] = {**row["result"], **result}
    return row


def weak_approved(row):
    approved = {"reviewers": ["cerberus-reviewer"], "head_sha": TIP, "approved_sha": TIP, "at": NOW - 9000}
    row["result"]["review_state"] = {
        "state": "approved_mergeable",
        "author": "deepseek-flash",
        "author_family": "deepseek",
        "approved": approved,
        "approved_mergeable": approved,
    }
    return row


def review(model, verdict="approve", *, head=TIP, status="done", jid="01a19e00-0000-7000-8000-000000000001", **res):
    result = {
        "head_sha": head,
        "reviewer": {"model": model, "models": [model], "verdict": verdict},
        "verdict": {"verdict": verdict, "head": head},
        **res,
    }
    if verdict == "request_changes":
        result["verdict"]["findings"] = [{"severity": "high", "location": "hive/x.py:10", "title": "bug", "body": "b"}]
    return {
        "id": jid,
        "kind": "review:build:zeroclaw-20261102",
        "status": status,
        "parent_job_id": PARENT,
        "claimed_model": model,
        "ended_at": NOW - 60,
        "result": result,
    }


ROUTES = [
    {"id": "cerberus-reviewer", "model_id": "gpt-oss-20b", "family": "openai"},
    {"id": "deepseek-flash", "model_id": "deepseek-flash", "family": "deepseek"},
    {"id": "muse-spark-1.3", "model_id": "muse-spark-1.3", "family": "meta"},
    {"id": "codex-worker", "model_id": "gpt-6-luna", "family": "openai"},
    {"id": "minimax-m3", "model_id": "MiniMax-M3", "family": "minimax"},
]


def pick_cross_family(row):
    """The existing pick's contract: never the author's family."""
    author = rq.family_of(dc.author_of(row))
    return [r for r in ROUTES if r["family"] != author]


class Bus:
    def __init__(self, kids=None):
        self.kids = kids or {}
        self.submitted = []
        self.patches = []
        self.published = []
        self.moves = []
        self.agents = []

    def children(self, row):
        return list(self.kids.get(row["id"], []))

    def submit(self, row, route, attempt):
        self.submitted.append((row["id"], route["model_id"], route["family"], attempt))
        return f"01a19f00-0000-7000-8000-{len(self.submitted):012d}"

    def patch(self, row, updates):
        self.patches.append((row["id"], updates))
        return True

    def publish(self, topic, payload):
        self.published.append((topic, payload))

    def reclassify(self, jid, status, reason, override, override_reason):
        self.moves.append((jid, status, reason))
        return 200, {"ok": [jid]}

    def sweep(self, rows, state, **kw):
        kw.setdefault("now", NOW)
        return dc.closure_sweep(
            rows,
            state=state,
            children=self.children,
            pick=pick_cross_family,
            submit=self.submit,
            patch_result=self.patch,
            publish=self.publish,
            agents=lambda: self.agents,
            **kw,
        )


def last_update(bus, key):
    for _jid, updates in reversed(bus.patches):
        if key in updates:
            return updates[key]
    return None


# ── strong review closure ───────────────────────────────────────────────────


def test_a_weak_only_approval_gets_one_strong_cross_family_review(state):
    bus = Bus()
    bus.sweep([weak_approved(work_row())], state)
    assert len(bus.submitted) == 1
    jid, model, family, attempt = bus.submitted[0]
    assert family != "deepseek"  # never the author's family
    assert dr.is_strong_reviewer(model)  # never a weak local reviewer
    assert (model, family) == ("muse-spark-1.3", "meta")
    sr = last_update(bus, "review_state")["strong_review"]
    assert sr["state"] == dc.SR_REQUESTED and sr["head"] == TIP
    assert sr["model"] == "muse-spark-1.3" and sr["family"] == "meta" and sr["job_id"].startswith("01a19f00")


def test_an_in_flight_strong_review_is_not_submitted_again(state):
    bus = Bus()
    row = weak_approved(work_row())
    bus.sweep([row], state)
    row["result"]["review_state"] = last_update(bus, "review_state")
    sr = row["result"]["review_state"]["strong_review"]
    bus.kids[PARENT] = [review("muse-spark-1.3", status="claimed", jid=sr["job_id"])]
    bus.sweep([row], state, now=NOW + 300)
    assert len(bus.submitted) == 1


def test_a_failed_strong_reviewer_is_never_an_approval_and_the_next_family_is_tried(state):
    bus = Bus()
    row = weak_approved(work_row())
    bus.sweep([row], state)
    row["result"]["review_state"] = last_update(bus, "review_state")
    sr = row["result"]["review_state"]["strong_review"]
    # the reviewer returned prose: no structured verdict, status needs-review
    prose = review("muse-spark-1.3", status="needs-review", jid=sr["job_id"])
    prose["result"] = {"head_sha": TIP, "tail": "looks fine to me", "failure_reason": "review_prose_only"}
    bus.kids[PARENT] = [prose]
    summary = bus.sweep([row], state, now=NOW + 600)
    assert summary["outcomes"].get("strong_review_failed") == 1
    failed = last_update(bus, "review_state")
    # the weak approve was demoted on the first sweep (merge-pass quorum), kept in tried[]
    assert failed["state"] == "awaiting_review" and failed["approved_mergeable"] is None
    assert [t["approval"]["reviewers"] for t in failed["tried"] if t.get("failure") == dc.DEMOTED_FAILURE] == [
        ["cerberus-reviewer"]
    ]
    assert failed["strong_review"]["last_failure"] == "review_prose_only"
    assert last_update(bus, "merge_ready") is None
    row["result"]["review_state"] = failed
    # inside the backoff: nothing new
    bus.sweep([row], state, now=NOW + 700)
    assert len(bus.submitted) == 1
    # after the backoff: the NEXT strong family, not the one that failed
    bus.sweep([row], state, now=NOW + 600 + dc.backoff(1) + 1)
    assert len(bus.submitted) == 2
    assert bus.submitted[1][2] != "meta" and dr.is_strong_reviewer(bus.submitted[1][1])


def test_a_strong_approve_is_recorded_in_the_shape_the_merge_pass_reads(state):
    bus = Bus({PARENT: [review("muse-spark-1.3")]})
    bus.sweep([weak_approved(work_row())], state)
    rs = last_update(bus, "review_state")
    assert rs["state"] == "approved_mergeable"
    assert rs["reviewer_model"] == "muse-spark-1.3" and rs["reviewed_sha"] == TIP
    assert rs["author_model"] == "deepseek-flash"
    assert rs["approved_mergeable"]["head_sha"] == TIP
    assert rs["strong_review"]["state"] == dc.SR_APPROVED
    assert bus.submitted == []


def test_the_recorded_shape_clears_the_vendored_merge_pass_quorum(state, monkeypatch):
    """Contract: read the row back with the merge pass's OWN functions."""
    monkeypatch.syspath_prepend(str(CONTRACT))
    for name in [m for m in sys.modules if m == "merge_pass" or m.startswith("merge_pass.")]:
        monkeypatch.delitem(sys.modules, name)
    from merge_pass import bus as mp_bus
    from merge_pass import quorum as mp_quorum

    bus = Bus({PARENT: [review("muse-spark-1.3")]})
    row = weak_approved(work_row())
    bus.sweep([row], state)
    recorded = {**row, "result": {**row["result"], "review_state": last_update(bus, "review_state")}}
    assert mp_bus.reviewer_of(recorded) == "muse-spark-1.3"
    assert mp_bus.reviewed_sha(recorded) == TIP
    assert mp_bus.author_of(recorded) == "deepseek-flash"
    assert mp_bus._genuine_approval(recorded)
    assert mp_quorum.QuorumPolicy().is_strong(mp_bus.reviewer_of(recorded))
    assert not mp_quorum.same_family(mp_bus.author_of(recorded), mp_bus.reviewer_of(recorded))
    # the review_state approval word the merge pass keys on
    assert (recorded["result"]["review_state"]["state"]) in mp_bus.APPROVED_STATES
    # and the WEAK record it replaced did not clear the quorum on its own
    weak = weak_approved(work_row())
    assert not mp_quorum.QuorumPolicy().is_strong(mp_bus.reviewer_of(weak) or "cerberus-reviewer")


def test_a_strong_request_changes_is_recorded_and_left_to_the_grind(state):
    bus = Bus({PARENT: [review("muse-spark-1.3", "request_changes")]})
    summary = bus.sweep([weak_approved(work_row())], state)
    assert summary["outcomes"] == {"strong_request_changes": 1}
    sr = last_update(bus, "review_state")["strong_review"]
    assert sr["state"] == dc.SR_REQUEST_CHANGES and sr["head"] == TIP
    assert bus.submitted == []
    assert last_update(bus, "doctor_next")["reason"] == "request_changes"


def test_an_exhausted_owner_wait_row_outside_lane_b_is_closed_too(state):
    row = work_row()
    row["result"]["review_state"] = {
        **rq.make_review_state("deepseek-flash", [], attempt=3, now=NOW - 90000),
        "parked_reason": "attempts_exhausted_owner_wait",
    }
    bus = Bus()
    bus.sweep([row], state)
    assert len(bus.submitted) == 1


def test_closure_attempts_are_capped_then_the_operator_owns_the_row(state, monkeypatch):
    monkeypatch.setattr(dc, "CLOSURE_MAX_ATTEMPTS", 1)
    row = weak_approved(work_row())
    row["result"]["review_state"]["strong_review"] = {
        "state": dc.SR_FAILED,
        "head": TIP,
        "attempt": 1,
        "tried": [{"model_id": "muse-spark-1.3", "family": "meta", "failure": "review_failed"}],
        "next_attempt_at": NOW - 1,
    }
    bus = Bus()
    bus.sweep([row], state)
    assert bus.submitted == []
    nxt = last_update(bus, "doctor_next")
    assert nxt["reason"] == "strong_review_exhausted" and nxt["owner"] == dc.OWNER_OPERATOR


def test_no_strong_reviewer_is_retried_never_self_reviewed(state):
    row = weak_approved(work_row())
    bus = Bus()
    summary = dc.closure_sweep(
        [row],
        state=state,
        children=bus.children,
        pick=lambda _r: [{"id": "cerberus-reviewer", "model_id": "gpt-oss-20b", "family": "openai"}],
        submit=bus.submit,
        patch_result=bus.patch,
        publish=bus.publish,
        now=NOW,
    )
    assert summary["outcomes"] == {"no_strong_reviewer": 1} and bus.submitted == []


def test_a_new_head_restarts_the_closure(state):
    row = weak_approved(work_row())
    row["result"]["review_state"]["strong_review"] = {
        "state": dc.SR_FAILED,
        "head": "0" * 40,
        "attempt": 6,
        "next_attempt_at": NOW + 9999,
    }
    bus = Bus()
    bus.sweep([row], state)
    assert len(bus.submitted) == 1 and bus.submitted[0][3] == 1


def test_the_per_sweep_cap_bounds_submissions(state):
    rows = [weak_approved(work_row(id=f"01a19960-5829-7000-8000-00000000000{i}")) for i in range(5)]
    bus = Bus()
    bus.sweep(rows, state, max_per_sweep=2)
    assert len(bus.submitted) == 2


def test_a_dry_run_submits_and_patches_nothing(state):
    bus = Bus()
    bus.sweep([weak_approved(work_row())], state, dry_run=True)
    assert bus.submitted == [] and bus.patches == [] and bus.published == []


@pytest.mark.parametrize(
    "over",
    [
        {"project": "riskyeats", "repo": "riskyeats"},
        {"id": "01a18ab8-0a4f-7000-8000-000000000001"},
        {"id": "01a18a8d-9ffa-7000-8000-000000000001"},
    ],
)
def test_lane_b_rows_are_never_touched(state, over):
    bus = Bus()
    bus.sweep([weak_approved(work_row(**over))], state)
    assert bus.submitted == [] and bus.patches == []


def test_an_obsolete_row_is_left_to_the_obsolete_settle(state):
    bus = Bus()
    bus.sweep([weak_approved(work_row())], state, obsolete={PARENT: {"status": "deferred", "outcome": "merged"}})
    assert bus.submitted == []


# ── merge_ready ─────────────────────────────────────────────────────────────


def test_merge_ready_is_set_on_a_strong_approve_with_the_real_target(state):
    bus = Bus({PARENT: [review("muse-spark-1.3")]})
    bus.sweep([weak_approved(work_row())], state)
    ready = last_update(bus, "merge_ready")
    assert ready["head"] == TIP and ready["reviewers"] == ["muse-spark-1.3"]
    # the row's base is an intermediate branch: the marker names the real target
    assert ready["target"] == "deploy/integrate-20261017" and ready["retarget"] is True
    assert ready["gates"] == "not_run" and ready["at"] == NOW
    nxt = last_update(bus, "doctor_next")
    assert nxt["owner"] == dc.OWNER_MERGE_PASS and nxt["reason"] == "merge_ready"


def test_merge_ready_is_not_set_for_a_weak_only_approve(state):
    assert dc.merge_ready_for(weak_approved(work_row()), now=NOW) is None


def test_merge_ready_is_not_set_when_the_gates_failed():
    row = weak_approved(work_row())
    rs = row["result"]["review_state"]
    rs["reviewer_model"] = "muse-spark-1.3"
    rs["gates"] = {"suite": {"clean": False}, "import_preflight": {"clean": True}}
    assert dc.merge_ready_for(row, now=NOW) is None
    rs["gates"] = {"suite": {"clean": True}, "import_preflight": {"clean": True}}
    assert dc.merge_ready_for(row, now=NOW)["gates"] == "passed"


def test_merge_ready_is_cleared_when_the_branch_advances(state):
    row = weak_approved(work_row())
    row["result"]["review_state"]["reviewer_model"] = "muse-spark-1.3"
    row["result"]["merge_ready"] = {"head": TIP, "target": "deploy/integrate-20261017", "reviewers": ["muse-spark-1.3"]}
    # the author pushed a new head past the approved one
    row["result"]["head_sha"] = NEW_TIP
    row["result"]["commits"].append({"sha": NEW_TIP})
    bus = Bus()
    bus.sweep([row], state)
    cleared = [u for _j, u in bus.patches if "merge_ready" in u]
    assert cleared and cleared[0]["merge_ready"] is None


def test_an_unchanged_marker_is_not_rewritten(state):
    bus = Bus({PARENT: [review("muse-spark-1.3")]})
    row = weak_approved(work_row())
    bus.sweep([row], state)
    row["result"].update(bus.patches[-1][1])
    before = len(bus.patches)
    bus.sweep([row], state, now=NOW + 60)
    assert len(bus.patches) == before  # nothing changed, nothing written


# ── doctor_next ─────────────────────────────────────────────────────────────


def test_every_non_moving_needs_review_row_gets_a_doctor_next(state, monkeypatch):
    rows = [
        weak_approved(work_row()),
        work_row(
            id="01a19d43-0e2d-7000-8000-000000000001",
            result={"commits": [], "files_changed": [], "head_sha": "1" * 40, "base_sha": "1" * 40},
        ),
        {
            "id": "01a19a9a-c3f3-7000-8000-000000000001",
            "kind": "triage:build:zeroclaw",
            "status": "needs-review",
            "result": {"needs_review": True},
            "description": "HIVE AUTO-TRIAGE -- Sample failed job id: 01a19a82-94be-7f0b-b202-4e77669a155a",
        },
        {
            "id": "01a19bb9-89a9-7000-8000-000000000001",
            "kind": "verify:build:zeroclaw",
            "status": "needs-review",
            "parent_job_id": "01a19b59-c827-7000-8000-000000000001",
            "result": {},
        },
    ]
    pristine = copy.deepcopy(rows)
    bus = Bus()
    summary = bus.sweep(rows, state)
    written = {jid: u["doctor_next"] for jid, u in bus.patches if "doctor_next" in u}
    # 2026-11-03 (orchestrator): every needs-review row, report rows included,
    # carries a doctor_next after its first sweep (HIVE_DOCTOR_ANNOTATE_REPORTS).
    assert set(written) == {r["id"] for r in rows}
    assert summary["failed_next"] == {}
    for nxt in written.values():
        assert set(nxt) == {"reason", "action", "owner", "since"}
        assert nxt["owner"] in dc.OWNERS and nxt["reason"] and nxt["action"]
    # with the switch off, report rows are explained in the sweep summary only (the old rule)
    monkeypatch.setattr(dc, "ANNOTATE_REPORTS", False)
    bus = Bus()
    rows = pristine
    summary = bus.sweep(rows, state)
    written = {jid: u["doctor_next"] for jid, u in bus.patches if "doctor_next" in u}
    assert set(written) == {r["id"] for r in rows[:2]}
    assert set(summary["failed_next"]) == {r["id"] for r in rows[2:]}
    for nxt in [*written.values(), *summary["failed_next"].values()]:
        assert set(nxt) == {"reason", "action", "owner", "since"}
        assert nxt["owner"] in dc.OWNERS and nxt["reason"] and nxt["action"]


def test_doctor_next_keeps_since_while_the_reason_holds(state):
    row = weak_approved(work_row())
    bus = Bus()
    bus.sweep([row], state)
    first = last_update(bus, "doctor_next")
    old = dict(first, since=NOW - 5000)
    assert dc.with_since(dict(first), old, now=NOW + 10)["since"] == NOW - 5000
    assert dc.with_since({**first, "reason": "other"}, old, now=NOW + 10)["since"] == NOW + 10


def test_failed_rows_are_never_patched(state):
    row = work_row(status="failed")
    bus = Bus()
    bus.sweep([row], state)
    assert bus.patches == []


# ── backlog SLO watchdog ────────────────────────────────────────────────────


def _rows(n, age_hours=0.5):
    out = []
    for i in range(n):
        row = work_row(id=f"{i:08x}-0000-4000-8000-{i:012d}", status="failed")
        row["started_at"] = NOW - age_hours * 3600
        out.append(row)
    return out


def test_the_slo_alarm_fires_once_and_is_rate_limited(state):
    bus = Bus()
    bus.agents = [{"urn": "urn:hive:merge-pass:pythia", "last_heartbeat": NOW - 10}]
    rows = _rows(dc.SLO_MAX_ROWS + 1)
    bus.sweep(rows, state)
    bus.sweep(rows, state, now=NOW + 60)
    bus.sweep(rows, state, now=NOW + 120)
    alarms = [p for t, p in bus.published if t == dc.SLO_TOPIC]
    assert len(alarms) == 1 and alarms[0]["state"] == "alarm" and alarms[0]["breaches"] == ["backlog_size"]
    assert alarms[0]["size"] == dc.SLO_MAX_ROWS + 1 and alarms[0]["top_reasons"]
    bus.sweep(rows, state, now=NOW + dc.SLO_ALARM_INTERVAL_SEC + 1)
    assert len([p for t, p in bus.published if t == dc.SLO_TOPIC]) == 2


def test_a_cleared_backlog_publishes_one_recovery(state):
    bus = Bus()
    bus.agents = [{"urn": "urn:hive:merge-pass:pythia", "last_heartbeat": NOW - 10}]
    bus.sweep(_rows(dc.SLO_MAX_ROWS + 1), state)
    bus.agents = [{"urn": "urn:hive:merge-pass:pythia", "last_heartbeat": NOW + 50}]
    bus.sweep(_rows(2), state, now=NOW + 60)
    bus.sweep(_rows(2), state, now=NOW + 120)
    states = [p["state"] for t, p in bus.published if t == dc.SLO_TOPIC]
    assert states == ["alarm", "recovered"]


def test_an_old_row_breaches_the_age_slo(state):
    bus = Bus()
    bus.agents = [{"urn": "urn:hive:merge-pass:pythia", "last_heartbeat": NOW - 10}]
    rows = _rows(1, age_hours=dc.SLO_MAX_AGE_SEC / 3600 + 1)
    summary = bus.sweep(rows, state)
    assert summary["slo"]["breaches"] == ["backlog_age"]
    assert "oldest=" in summary["stats_line"] and "backlog=1" in summary["stats_line"]


def test_owner_wait_rows_do_not_count_toward_the_age_slo():
    row = work_row(started_at=NOW - 10 * 3600)
    row["result"]["doctor_next"] = {"reason": "x", "action": "y", "owner": dc.OWNER_OPERATOR, "since": NOW}
    stats = dc.backlog_stats([row], now=NOW, owner_wait=lambda r: True)
    assert stats["size"] == 1 and stats["oldest_age_sec"] == 0


def test_a_silent_merge_pass_is_alarmed(state):
    bus = Bus()
    bus.agents = [
        {"urn": "urn:hive:merge-pass:pythia", "last_heartbeat": NOW - dc.MERGE_PASS_HEARTBEAT_MAX_AGE_SEC - 5}
    ]
    summary = bus.sweep(_rows(1), state)
    assert summary["slo"]["breaches"] == ["merge_pass_silent"]
    bus2 = Bus()
    summary = bus2.sweep(_rows(1), DurableStateStore(MemoryBackend(), refresh_secs=0.0))
    assert "merge_pass_silent" in summary["slo"]["breaches"]  # never seen is silent too


def test_lane_b_rows_do_not_count_toward_the_backlog():
    stats = dc.backlog_stats([work_row(project="riskyeats", repo="riskyeats")], now=NOW, owner_wait=lambda r: False)
    assert stats["size"] == 0


def test_row_age_comes_from_the_uuid7_id_not_the_last_update():
    # 01a19d18-85ab: the id's first 48 bits are the creation time in ms
    assert dc.row_started_at({"id": "01a19d18-85ab-7b36-aacc-75501fd6970d"}) == int("01a19d1885ab", 16) / 1000.0
    assert dc.row_started_at({"id": "75a2c9cb-abfe-417f-b018-ba2a4847ebc3", "started_at": 5.0}) == 5.0


# ── finished reports nobody waits on ────────────────────────────────────────


def parent_row(**rs):
    row = work_row()
    row["result"]["review_state"] = {**rq.make_review_state("deepseek-flash", [], now=NOW), **rs}
    return row


def test_a_failed_review_child_its_parent_moved_past_is_settled(state):
    parent = parent_row(review_job_id="01a19d42-e02b-7e32-b418-a55ebd9bd01a")
    child = review("gpt-6-luna", status="needs-review", jid="01a19d18-85ab-7b36-aacc-75501fd6970d")
    child["result"] = {"failure_reason": "codex_delivery_failed", "tail": "no verdict"}
    bus = Bus()
    summary = dc.settle_reports([child], state=state, reclassify=bus.reclassify, job_lookup=lambda _j: parent, now=NOW)
    assert summary["settled"] == 1 and bus.moves[0][1] == "cancelled"
    assert "no longer waiting" in bus.moves[0][2]


def test_the_parents_current_review_is_never_settled(state):
    child = review("muse-spark-1.3", status="failed", jid="01a19d42-e02b-7e32-b418-a55ebd9bd01a")
    child["result"] = {"failure_reason": "x"}
    parent = parent_row(review_job_id=child["id"])
    bus = Bus()
    dc.settle_reports([child], state=state, reclassify=bus.reclassify, job_lookup=lambda _j: parent, now=NOW)
    assert bus.moves == []


def test_a_child_with_an_unconsumed_verdict_is_kept(state):
    child = review("muse-spark-1.3", status="needs-review", jid="01a19e11-0000-7000-8000-000000000001")
    parent = parent_row(review_job_id=None)
    bus = Bus()
    dc.settle_reports([child], state=state, reclassify=bus.reclassify, job_lookup=lambda _j: parent, now=NOW)
    assert bus.moves == []


def test_a_consumed_child_is_settled(state):
    child = review("cerberus-reviewer", status="needs-review", jid="75a2c9cb-abfe-417f-b018-ba2a4847ebc3")
    parent = parent_row(consumed_auto_review_job_id=child["id"], review_job_id="01a19d42-e02b-7e32-b418-a55ebd9bd01a")
    bus = Bus()
    dc.settle_reports([child], state=state, reclassify=bus.reclassify, job_lookup=lambda _j: parent, now=NOW)
    assert bus.moves and "consumed" in bus.moves[0][2]


def test_an_unreadable_parent_settles_nothing(state):
    child = review("gpt-6-luna", status="failed")
    child["result"] = {}

    def boom(_j):
        raise RuntimeError("bus down")

    bus = Bus()
    dc.settle_reports([child], state=state, reclassify=bus.reclassify, job_lookup=boom, now=NOW)
    assert bus.moves == []


def triage(**over):
    row = {
        "id": "01a1989c-ad4a-7000-8000-000000000001",
        "kind": "triage:build:zeroclaw",
        "status": "needs-review",
        "started_at": NOW - 30 * 3600,
        "description": "HIVE AUTO-TRIAGE -- 1 fails. Sample failed job id: 01a19873-91cb-722b-8e82-bbfef5c90d80  Doctor: ...",
        "result": {"needs_review": True},
    }
    row.update(over)
    return row


def test_an_old_triage_report_whose_sample_settled_is_settled(state):
    bus = Bus()
    s = dc.settle_reports(
        [triage()], state=state, reclassify=bus.reclassify, job_lookup=lambda _j: {"status": "cancelled"}, now=NOW
    )
    assert s["settled"] == 1 and "now cancelled" in bus.moves[0][2]


def test_a_purged_sample_settles_the_triage_report(state):
    bus = Bus()
    dc.settle_reports([triage()], state=state, reclassify=bus.reclassify, job_lookup=lambda _j: None, now=NOW)
    assert bus.moves and "purged" in bus.moves[0][2]


def test_a_triage_report_whose_sample_still_fails_stays(state):
    bus = Bus()
    dc.settle_reports(
        [triage()], state=state, reclassify=bus.reclassify, job_lookup=lambda _j: {"status": "failed"}, now=NOW
    )
    assert bus.moves == []


def test_a_young_triage_report_stays(state):
    bus = Bus()
    dc.settle_reports(
        [triage(id="01a19ffa-0000-7000-8000-000000000001", started_at=NOW - 60)],
        state=state,
        reclassify=bus.reclassify,
        job_lookup=lambda _j: {"status": "done"},
        now=NOW,
    )
    assert bus.moves == []


def test_report_settlement_is_idempotent(state):
    bus = Bus()
    for _ in range(2):
        dc.settle_reports(
            [triage()], state=state, reclassify=bus.reclassify, job_lookup=lambda _j: {"status": "done"}, now=NOW
        )
    assert len(bus.moves) == 1


def test_report_settlement_refuses_without_durable_state():
    class NotDurable:
        loaded_ok = False
        persist_ok = False

    bus = Bus()
    s = dc.settle_reports(
        [triage()], state=NotDurable(), reclassify=bus.reclassify, job_lookup=lambda _j: None, now=NOW
    )
    assert s["refused"] and bus.moves == []


# ── self-review round (2026-11-02) ──────────────────────────────────────────


def test_a_row_the_review_queue_still_owns_is_not_closed_in_parallel(state):
    row = work_row()
    row["result"]["review_state"] = rq.make_review_state("deepseek-flash", [], attempt=1, now=NOW - 60)
    bus = Bus()
    summary = bus.sweep([row], state)
    assert bus.submitted == [] and summary["outcomes"] == {"review_queue_owns": 1}
    assert last_update(bus, "doctor_next")["reason"] == "review_queue"


def test_an_unconsumed_bus_auto_review_is_never_settled(state):
    child = review("cerberus-reviewer", status="needs-review", jid="034ef22a-9dc6-4a3d-a8be-961ee5bab2cc")
    child["result"] = {"failure_reason": "review_failed"}
    parent = parent_row(review_job_id=None)
    parent["result"]["auto_review_job_id"] = child["id"]
    bus = Bus()
    dc.settle_reports([child], state=state, reclassify=bus.reclassify, job_lookup=lambda _j: parent, now=NOW)
    assert bus.moves == []


def test_a_failed_row_gets_a_doctor_next_in_the_summary_but_is_never_patched(state):
    row = work_row(status="failed")
    bus = Bus()
    summary = bus.sweep([row], state)
    assert bus.patches == []
    assert summary["failed_next"][PARENT]["owner"] in dc.OWNERS
    assert summary["backlog"]["reasons"] != {"unexplained": 1}


def test_an_unpushed_delivery_is_never_reviewed_and_names_the_operator(state):
    """Live 2026-11-02: 01a19ca9 / 01a19c59 / 01a1926d had committed_local_stopped heads."""
    row = weak_approved(
        work_row(result={"remote_verified": False, "pushed": False, "finalizer": {"status": "committed_local_stopped"}})
    )
    row["result"]["review_state"]["reviewer_model"] = "muse-spark-1.3"
    bus = Bus()
    summary = bus.sweep([row], state)
    assert bus.submitted == [] and summary["outcomes"] == {"not_pushed": 1}
    assert last_update(bus, "merge_ready") is None
    nxt = last_update(bus, "doctor_next")
    assert nxt["reason"] == "not_pushed" and nxt["owner"] == dc.OWNER_OPERATOR
    assert "committed_local_stopped" in nxt["action"]


def test_a_real_base_line_is_the_merge_target_not_the_integration_target():
    """A kernel row stacked on kb/amd64-74-... must not be retargeted to the r295 release line."""
    row = weak_approved(work_row(repo="amd64-kernel-t2", project="amd64-kernel-t2", base_branch="kb/amd64-74-20261102"))
    row["result"]["review_state"]["reviewer_model"] = "muse-spark-1.3"
    ready = dc.merge_ready_for(row, now=NOW)
    assert ready["target"] == "kb/amd64-74-20261102" and ready["retarget"] is False


def test_no_strong_review_starts_while_a_fix_or_verify_child_is_in_flight(state):
    """A continuation fixing the head (or a verify of it) makes a review of the current head stale."""
    fix = {
        "id": "01a19f10-0000-7000-8000-000000000001",
        "kind": "build:zeroclaw",
        "status": "queued",
        "parent_job_id": PARENT,
    }
    bus = Bus({PARENT: [fix]})
    summary = bus.sweep([weak_approved(work_row())], state)
    assert bus.submitted == [] and summary["outcomes"] == {"review_in_flight": 1}


def test_a_review_of_a_review_is_left_to_the_review_of_review_handling(state):
    parent = review("cerberus-reviewer", status="needs-review", jid="01a19737-c9c7-7d21-8f3b-4c5d6e7f8a02")
    child = review("gpt-6-luna", status="needs-review", jid="01a19737-c9c7-7d21-8f3b-4c5d6e7f8a03")
    child["parent_job_id"] = parent["id"]
    child["result"] = {"failure_reason": "review_failed"}
    bus = Bus()
    dc.settle_reports([child], state=state, reclassify=bus.reclassify, job_lookup=lambda _j: parent, now=NOW)
    assert bus.moves == []


# ── round-3 review: only a cleanly finished child approves ──────────────────


@pytest.mark.parametrize(
    "status,reason",
    [("failed", None), ("cancelled", None), ("dead-letter", None), ("needs-review", "delivery_integrity_check_failed")],
)
def test_a_strong_approve_from_a_child_that_did_not_finish_cleanly_never_approves(state, status, reason):
    child = review("muse-spark-1.3", status=status)
    if reason:
        child["result"]["failure_reason"] = reason
    bus = Bus({PARENT: [child]})
    bus.sweep([weak_approved(work_row())], state)
    rs = last_update(bus, "review_state")
    assert rs is None or rs.get("reviewer_model") != "muse-spark-1.3"
    assert last_update(bus, "merge_ready") is None


def test_a_bus_stamped_commitless_review_still_approves(state):
    child = review("muse-spark-1.3", status="needs-review", failure_reason="completion_evidence_missing")
    bus = Bus({PARENT: [child]})
    bus.sweep([weak_approved(work_row())], state)
    assert last_update(bus, "review_state")["reviewer_model"] == "muse-spark-1.3"


# ── round-4 review (gpt-6-sol) ──────────────────────────────────────────────


def test_an_approve_after_a_strong_request_for_changes_stands(state):
    """The grind's alternating-reviewer rule: a later approve from another family counts."""
    changes = review("gpt-6-luna", "request_changes", jid="01a19e00-0000-7000-8000-0000000000a2")
    changes["ended_at"] = NOW - 600
    approve = review("muse-spark-1.3", jid="01a19e00-0000-7000-8000-0000000000a1")
    bus = Bus({PARENT: [changes, approve]})
    summary = bus.sweep([weak_approved(work_row())], state)
    assert summary["outcomes"] == {"strong_approved": 1}
    assert last_update(bus, "review_state")["reviewer_model"] == "muse-spark-1.3"


def test_a_newer_strong_objection_withdraws_a_grind_green_record(state):
    row = weak_approved(work_row())
    rs = row["result"]["review_state"]
    rs["approved_mergeable"] = {**rs["approved_mergeable"], "reviewers": ["muse-spark-1.3"], "basis": "green:exact"}
    rs.update({"reviewer_model": "muse-spark-1.3", "reviewed_sha": TIP})
    approve = review("muse-spark-1.3", jid="01a19e00-0000-7000-8000-0000000000a1")
    changes = review("gpt-6-luna", "request_changes", jid="01a19e00-0000-7000-8000-0000000000a2")
    changes["ended_at"] = NOW - 1
    bus = Bus({PARENT: [approve, changes]})
    bus.sweep([row], state)
    # Round-11 review: a NEWER trusted strong objection revokes it as well.
    assert last_update(bus, "review_state")["state"] == "changes_requested"


def test_a_newer_strong_request_changes_blocks_an_older_strong_approve(state):
    approve = review("muse-spark-1.3", jid="01a19e00-0000-7000-8000-0000000000a1")
    approve["ended_at"] = NOW - 600
    changes = review("gpt-6-luna", "request_changes", jid="01a19e00-0000-7000-8000-0000000000a2")
    bus = Bus({PARENT: [approve, changes]})
    summary = bus.sweep([weak_approved(work_row())], state)
    assert summary["outcomes"] == {"strong_request_changes": 1}
    rs = last_update(bus, "review_state")
    assert rs["state"] != "approved_mergeable" and rs["approved_mergeable"] is None
    assert last_update(bus, "merge_ready") is None


def test_a_recorded_approval_is_withdrawn_when_a_strong_reviewer_asks_for_changes(state):
    row = weak_approved(work_row())
    rs = row["result"]["review_state"]
    rs.update({"reviewer_model": "muse-spark-1.3", "reviewed_sha": TIP})
    rs["approved_mergeable"] = {**rs["approved_mergeable"], "reviewers": ["muse-spark-1.3"]}
    row["result"]["merge_ready"] = {"head": TIP, "target": "deploy/integrate-20261017", "reviewers": ["muse-spark-1.3"]}
    approve = review("muse-spark-1.3", jid="01a19e00-0000-7000-8000-0000000000a1")
    approve["ended_at"] = NOW - 600
    changes = review("gpt-6-luna", "request_changes", jid="01a19e00-0000-7000-8000-0000000000a2")
    bus = Bus({PARENT: [approve, changes]})
    bus.sweep([row], state)
    assert last_update(bus, "review_state")["state"] == "changes_requested"
    assert any("merge_ready" in u and u["merge_ready"] is None for _j, u in bus.patches)


def test_a_timed_out_strong_review_does_not_block_its_own_failover(state):
    row = weak_approved(work_row())
    bus = Bus()
    bus.sweep([row], state)
    row["result"]["review_state"] = last_update(bus, "review_state")
    stuck = review("muse-spark-1.3", status="claimed", jid=row["result"]["review_state"]["strong_review"]["job_id"])
    bus.kids[PARENT] = [stuck]
    later = NOW + dc.CLOSURE_REVIEW_TIMEOUT_SEC + 1
    summary = bus.sweep([row], state, now=later)
    assert summary["outcomes"] == {"strong_review_failed": 1}
    row["result"]["review_state"] = last_update(bus, "review_state")
    bus.sweep([row], state, now=later + dc.backoff(1) + 1)
    assert len(bus.submitted) == 2 and bus.submitted[1][2] != "meta"


def test_the_backlog_size_uses_the_bus_total_beyond_one_page(state):
    bus = Bus()
    bus.agents = [{"urn": "urn:hive:merge-pass:pythia", "last_heartbeat": NOW - 10}]
    summary = bus.sweep(_rows(2), state, backlog_total=1400)
    assert summary["backlog"]["size"] == 1400 and "backlog_size" in summary["slo"]["breaches"]


# ── round-7 review: the route that RAN the review decides ───────────────────


def test_a_weak_route_whose_evidence_names_a_strong_model_is_not_a_strong_approve(state):
    child = review("muse-spark-1.3")
    child["claimed_model"] = "cerberus-reviewer"
    bus = Bus({PARENT: [child]})
    summary = bus.sweep([weak_approved(work_row())], state)
    assert "strong_approved" not in summary["outcomes"]
    rs = last_update(bus, "review_state")
    assert rs is None or rs.get("reviewer_model") != "muse-spark-1.3"
    assert last_update(bus, "merge_ready") is None


def test_a_review_with_no_recorded_runner_is_not_a_strong_approve(state):
    child = review("muse-spark-1.3")
    child.pop("claimed_model")
    bus = Bus({PARENT: [child]})
    summary = bus.sweep([weak_approved(work_row())], state)
    assert "strong_approved" not in summary["outcomes"]


# ── round-8 review (gpt-6-sol) ──────────────────────────────────────────────


def test_an_approve_from_a_fixer_family_never_counts(state):
    bus = Bus({PARENT: [review("muse-spark-1.3")]})
    summary = bus.sweep([weak_approved(work_row())], state, fixers=lambda _r: ["muse-spark-1.3"])
    assert "strong_approved" not in summary["outcomes"]
    assert last_update(bus, "merge_ready") is None


def test_a_recorded_strong_block_without_a_runner_backed_review_sets_no_merge_ready(state):
    """An approved_mergeable block naming a strong model, written from evidence a weak route made."""
    row = weak_approved(work_row())
    rs = row["result"]["review_state"]
    rs.update({"reviewer_model": "muse-spark-1.3", "reviewed_sha": TIP})
    rs["approved_mergeable"] = {**rs["approved_mergeable"], "reviewers": ["muse-spark-1.3"]}
    row["result"]["merge_ready"] = {"head": TIP, "target": "deploy/integrate-20261017", "reviewers": ["muse-spark-1.3"]}
    weak_run = review("muse-spark-1.3")
    weak_run["claimed_model"] = "cerberus-reviewer"
    bus = Bus({PARENT: [weak_run]})
    bus.sweep([row], state)
    assert any("merge_ready" in u and u["merge_ready"] is None for _j, u in bus.patches)


def test_a_failing_fixer_lookup_skips_the_row(state):
    def boom(_row):
        raise RuntimeError("state unreadable")

    bus = Bus({PARENT: [review("muse-spark-1.3")]})
    summary = bus.sweep([weak_approved(work_row())], state, fixers=boom)
    assert summary.get("errors") == 1 and bus.patches == [] and bus.submitted == []


# ── round-9 review (gpt-6-sol) ──────────────────────────────────────────────


@pytest.mark.parametrize("variant", ["weak_runner", "failed_child"])
def test_an_untrusted_request_for_changes_does_not_revoke_a_strong_approve(state, variant):
    approve = review("muse-spark-1.3", jid="01a19e00-0000-7000-8000-0000000000a1")
    approve["ended_at"] = NOW - 600
    changes = review("gpt-6-luna", "request_changes", jid="01a19e00-0000-7000-8000-0000000000a2")
    if variant == "weak_runner":
        changes["claimed_model"] = "cerberus-reviewer"
    else:
        changes["status"] = "failed"
    bus = Bus({PARENT: [approve, changes]})
    summary = bus.sweep([weak_approved(work_row())], state)
    assert summary["outcomes"] == {"strong_approved": 1}


# ── accepted risk, pinned (docs/DOCTOR_CLOSURE.md "Not defended") ───────────


def test_the_recorded_runner_is_trusted_as_written(state):
    """Rows are written by trusted fleet components: a strong claimed_model is taken as the runner."""
    child = review("muse-spark-1.3")
    assert child["claimed_model"] == "muse-spark-1.3"
    bus = Bus({PARENT: [child]})
    summary = bus.sweep([weak_approved(work_row())], state)
    assert summary["outcomes"] == {"strong_approved": 1}


def test_the_vendored_merge_pass_reads_needs_review_as_the_review_queue(monkeypatch):
    """The fleet-ops consumer gap (brief B1) is closed upstream: needs-review is the queue, not in flight."""
    monkeypatch.syspath_prepend(str(CONTRACT))
    for name in [m for m in sys.modules if m == "merge_pass" or m.startswith("merge_pass.")]:
        monkeypatch.delitem(sys.modules, name)
    from merge_pass import bus as mp_bus

    assert "needs-review" not in mp_bus.OPEN_STATUSES
    assert "needs-review" in mp_bus.REVIEW_QUEUE_STATUSES


def test_a_withdrawal_clears_the_legacy_approval_and_the_grind_green_marker(state):
    """Round-12 review: nothing may keep treating the row as approved, and the grind must re-evaluate."""
    row = weak_approved(work_row())
    rs = row["result"]["review_state"]
    rs.update({"reviewer_model": "muse-spark-1.3", "reviewed_sha": TIP})
    rs["approved_mergeable"] = {**rs["approved_mergeable"], "reviewers": ["muse-spark-1.3"], "basis": "green:exact"}
    state.set_value(dr.green_marker_key(PARENT, TIP), {"head": TIP, "round": 1, "at": NOW - 900}, ttl=dr.MARK_TTL_SEC)
    approve = review("muse-spark-1.3", jid="01a19e00-0000-7000-8000-0000000000a1")
    approve["ended_at"] = NOW - 600
    changes = review("gpt-6-luna", "request_changes", jid="01a19e00-0000-7000-8000-0000000000a2")
    bus = Bus({PARENT: [approve, changes]})
    bus.sweep([row], state)
    rs_after = last_update(bus, "review_state")
    assert rs_after["state"] == "changes_requested" and rs_after["approved"] is None
    assert rq.is_resolved(rs_after) is False
    assert dr.green_marker(state, PARENT) is None
