"""Gap 2 (doctor autonomy round 2): strong-review failures need a precise, bounded ladder.

Live 2026-11-02, five rows (the oldest 01a194cb-76d4, 40 h) sat in
``strong_review_failed`` with ``last_failure = loop_unresolved``: the doctor
asked for ``muse-spark-1.3`` but the bus let a MiniMax-M3 worker claim the job
and the worker's own pinned reviewer (cerberus-reviewer) ran it, so the
"strong" review was neither strong nor the one requested. The row said only
"loop_unresolved". Wanted:

* every failed attempt records HOW it failed (substituted, prose, empty,
  timeout, 503, branch unresolvable) and which model really ran;
* next family, then after ``CLOSURE_COOLDOWN_AFTER`` failures one long
  cooldown, then park with owner=operator and the precise list;
* never an infinite retry, never a silent wait (no strong reviewer for hours
  parks too);
* zeroclaw rows are merged on ARGONAS only and queued for an upstream PR:
  owner=orchestrator, reason upstream_pr_queue, no review loop.
"""

from __future__ import annotations

import sys

import pytest

from hive import review_queue as rq
from hive.workers import doctor_closure as dc
from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

NOW = 1793640000.0
TIP = "0442512f" + "1" * 32
PARENT = "01a194cb-76d4-7f80-9188-d750b026afcb"

ROUTES = [
    {"id": "meta-muse", "model_id": "muse-spark-1.3", "family": "meta"},
    {"id": "codex-worker", "model_id": "gpt-6-luna", "family": "openai"},
    {"id": "deepseek-flash", "model_id": "deepseek-flash", "family": "deepseek"},
]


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


def work_row(**over):
    row = {
        "id": PARENT,
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "project": "graeae-hive",
        "repo": "graeae-hive",
        "head_branch": "hv/gh-triage-scenarios-20261031",
        "base_branch": "deploy/integrate-20261017",
        "claimed_model": "MiniMax-M3",
        "result": {
            "head_sha": TIP,
            "commits": [{"sha": TIP}],
            "files_changed": ["hive/x.py"],
            "remote_verified": True,
        },
    }
    row.update(over)
    return row


def substituted_child(jid, *, requested="muse-spark-1.3"):
    """The live 01a19d80-8163 shape: asked for Muse, claimed by MiniMax, reviewed by cerberus."""
    return {
        "id": jid,
        "kind": "review:build:zeroclaw-20261102",
        "status": "failed",
        "parent_job_id": PARENT,
        "preferred_models": [requested],
        "claimed_model": "MiniMax-M3",
        "ended_at": NOW - 30,
        "result": {
            "reviewer": {"model": "cerberus-reviewer", "verdict": None, "source": "launched_route"},
            "commits": [],
            "error": "no commits on top of base ab06dc619e61; zoder: error: loop ended unresolved",
            "tail": '"findings": [{"title": "reviewer_unavailable (prose-only output)"}]',
            "review_overreach": "review_unprovable: the author branch could not be resolved",
            "failure_reason": "loop_unresolved",
        },
    }


class Bus:
    def __init__(self):
        self.kids: dict[str, list] = {}
        self.submitted = []
        self.patches = []
        self.published = []

    def children(self, row):
        return list(self.kids.get(row["id"], []))

    def submit(self, row, route, attempt):
        self.submitted.append((route["model_id"], route["family"], attempt))
        return f"01a19f00-0000-7000-8000-{len(self.submitted):012d}"

    def patch(self, row, updates):
        self.patches.append(updates)
        row["result"] = {**row["result"], **updates}
        return True

    def sweep(self, rows, state, now):
        return dc.closure_sweep(
            rows,
            state=state,
            children=self.children,
            pick=lambda row: list(ROUTES),
            submit=self.submit,
            patch_result=self.patch,
            publish=lambda t, p: self.published.append((t, p)),
            agents=lambda: [],
            now=now,
        )


def fail_pending(bus, row, now):
    sr = row["result"]["review_state"]["strong_review"]
    bus.kids[PARENT] = [substituted_child(sr["job_id"], requested=sr["model"])]
    return bus.sweep([row], state=bus.state, now=now)


def test_a_substituted_reviewer_is_recorded_precisely(state):
    bus = Bus()
    bus.state = state
    row = work_row()
    bus.sweep([row], state, now=NOW)
    fail_pending(bus, row, NOW + 600)
    sr = row["result"]["review_state"]["strong_review"]
    tried = sr["tried"][-1]
    assert tried["how"] == "substituted"
    assert tried["ran_as"] == "MiniMax-M3"
    assert "muse-spark-1.3" in tried["detail"] and "MiniMax-M3" in tried["detail"]
    nxt = row["result"]["doctor_next"]
    assert nxt["reason"] == "strong_review_failed" and "substituted" in nxt["action"]


@pytest.mark.parametrize(
    "result,status,how",
    [
        ({"failure_reason": "review_prose_only"}, "needs-review", "prose_only"),
        ({"error": "HTTP 503 Service Unavailable from provider"}, "failed", "provider_unavailable"),
        ({"error": "429 Token Plan usage limit reached"}, "failed", "rate_limited"),
        (
            {"review_overreach": "review_unprovable: the author branch could not be resolved"},
            "failed",
            "branch_unresolvable",
        ),
        ({}, "cancelled", "review_cancelled"),
    ],
)
def test_failure_classes(result, status, how):
    child = {"id": "x", "status": status, "claimed_model": "muse-spark-1.3", "result": result}
    assert dc.failure_class(child, requested="muse-spark-1.3")[0] == how


def test_a_timeout_and_a_missing_child_are_classified():
    assert dc.failure_class(None, requested="m")[0] == "review_missing"
    running = {"id": "x", "status": "running", "claimed_model": "muse-spark-1.3", "result": {}}
    assert dc.failure_class(running, requested="muse-spark-1.3", timed_out=True)[0] == "timeout"


def test_the_ladder_cools_down_once_then_parks_for_the_operator(state, monkeypatch):
    monkeypatch.setattr(dc, "CLOSURE_COOLDOWN_AFTER", 2)
    monkeypatch.setattr(dc, "CLOSURE_MAX_ATTEMPTS", 3)
    bus = Bus()
    bus.state = state
    row = work_row()
    now = NOW
    bus.sweep([row], state, now=now)
    families = [bus.submitted[-1][1]]
    # attempt 1 fails -> ordinary backoff
    now += 600
    fail_pending(bus, row, now)
    sr = row["result"]["review_state"]["strong_review"]
    assert sr["next_attempt_at"] - now == pytest.approx(dc.backoff(1))
    now = sr["next_attempt_at"] + 1
    bus.kids[PARENT] = []
    bus.sweep([row], state, now=now)
    families.append(bus.submitted[-1][1])
    assert families[0] != families[1]  # the next family
    # attempt 2 fails -> the one long cooldown
    now += 600
    fail_pending(bus, row, now)
    sr = row["result"]["review_state"]["strong_review"]
    assert sr["next_attempt_at"] - now == pytest.approx(dc.CLOSURE_COOLDOWN_SEC)
    assert row["result"]["doctor_next"]["reason"] == "strong_review_cooldown"
    now = sr["next_attempt_at"] + 1
    bus.kids[PARENT] = []
    bus.sweep([row], state, now=now)
    assert len(bus.submitted) == 3
    # attempt 3 fails -> the cap: parked for the operator, with every failure named
    now += 600
    fail_pending(bus, row, now)
    now = row["result"]["review_state"]["strong_review"]["next_attempt_at"] + 1
    bus.kids[PARENT] = []
    bus.sweep([row], state, now=now)
    assert len(bus.submitted) == 3  # never an infinite retry
    nxt = row["result"]["doctor_next"]
    assert nxt["owner"] == dc.OWNER_OPERATOR and nxt["reason"] == "strong_review_exhausted"
    assert nxt["action"].count("substituted") == 3
    assert "muse-spark-1.3" in nxt["action"]


def test_no_strong_reviewer_for_hours_parks_for_the_operator(state, monkeypatch):
    bus = Bus()
    row = work_row()
    sweep = lambda now: dc.closure_sweep(  # noqa: E731
        [row],
        state=state,
        children=bus.children,
        pick=lambda r: [],
        submit=bus.submit,
        patch_result=bus.patch,
        publish=lambda t, p: None,
        agents=lambda: [],
        now=now,
    )
    sweep(NOW)
    assert row["result"]["doctor_next"]["owner"] == dc.OWNER_DOCTOR
    sweep(NOW + dc.NO_STRONG_REVIEWER_PARK_SEC + 1)
    nxt = row["result"]["doctor_next"]
    assert nxt["reason"] == "no_strong_reviewer" and nxt["owner"] == dc.OWNER_OPERATOR


def test_a_zeroclaw_row_goes_to_the_upstream_pr_queue_not_a_review_loop(state):
    bus = Bus()
    row = work_row(
        id="01a198b3-2b65-7c1d-a653-7ec3257d8201",
        repo="zeroclaw",
        project="zeroclaw",
        head_branch="hv/cf-zc-cancel-reply-20261031",
        base_branch="master",
    )
    bus.sweep([row], state, now=NOW)
    assert bus.submitted == []
    nxt = row["result"]["doctor_next"]
    assert nxt["owner"] == dc.OWNER_ORCHESTRATOR and nxt["reason"] == "upstream_pr_queue"


def test_an_orchestrator_owned_row_does_not_age_the_slo(state):
    row = work_row(repo="zeroclaw", project="zeroclaw")
    row["id"] = "01a00000-0000-7000-8000-000000000001"  # very old
    bus = Bus()
    summary = bus.sweep([row], state, now=NOW)
    assert summary["backlog"]["oldest_age_sec"] == 0.0
