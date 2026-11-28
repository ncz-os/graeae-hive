"""Gaps 1, 3 and 6 (doctor autonomy round 2), against real git repositories.

Gap 1, STALE BASE (live 2026-11-02): gh-codex-per-job-model (01a19960) is 213
commits ahead of deploy/integrate-20261017 with 194 patch-ids not in it, and
merge-tree conflicts in agent_bus.py; zoder zf-d8-cooldown (01a19872) conflicts
with master in crates/zoder-core/src/lib.rs. A review of such a head can never
lead to a merge. The doctor submits NO review and opens ONE rebase
continuation of the same task (cap 2), doctor_next {owner: author, reason:
stale_base}.

Gap 3, NOT PUSHED (live): k74s-sky1-port-plan 5651fe83, gh-doctor-workdir-exec-r2
50e05b7b, mn-fed-features 28f6d1b9 waited for the operator. Automated: a newer
row of the same task whose delivery is merged supersedes it (cancel with the
evidence; live: workdir-exec-r3 301800d is in deploy/integrate); else ONE
lost-work continuation (cap 2); else the operator, with the workspace path.

Gap 6, SELF-WATCHDOG: a stuck or silent sweep posts ONE alert to
orchestrator.coordination, one recovery after, and a rate-limited heartbeat.
"""

from __future__ import annotations

import os
import subprocess
import sys

import pytest

from hive import review_queue as rq
from hive.workers import doctor_autonomy as da
from hive.workers import doctor_closure as dc
from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

TARGET = "deploy/integrate-20261017"
NOW = 1793644000.0
ROW_ID = "01a19960-5829-76a5-b412-caf8f97563a4"


def git(repo, *args):
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    return subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=T", "-c", "user.email=t@example.com", *args],
        capture_output=True,
        text=True,
        check=True,
        env=env,
        timeout=60,
    ).stdout.strip()


def commit(repo, name, text, message):
    (repo / name).write_text(text)
    git(repo, "add", "--", name)
    git(repo, "commit", "-q", "-m", message)
    return git(repo, "rev-parse", "HEAD")


@pytest.fixture(autouse=True)
def enabled(monkeypatch):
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


@pytest.fixture
def repo(tmp_path):
    r = tmp_path / "graeae-hive"
    r.mkdir()
    git(r, "init", "-q", "-b", TARGET)
    commit(r, "agent_bus.py", "v1\n", "root")
    return r


def branch_with(repo, branch, files, start=TARGET):
    git(repo, "checkout", "-q", "-b", branch, start)
    shas = [commit(repo, name, text, f"work on {name}") for name, text in files]
    git(repo, "checkout", "-q", TARGET)
    return shas


def work_row(head, commits, **over):
    row = {
        "id": ROW_ID,
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "graeae-hive",
        "project": "graeae-hive",
        "head_branch": "hv/gh-codex-per-job-model-20261031",
        "base_branch": TARGET,
        "preferred_models": ["deepseek-flash"],
        "claimed_model": "deepseek-flash",
        "max_cost_tier": "B",
        "description": "TASK: add per-job codex model selection.",
        "result": {"head_sha": head, "commits": list(commits), "files_changed": ["x"], "remote_verified": True},
    }
    result = over.pop("result", None)
    row.update(over)
    if result:
        row["result"] = {**row["result"], **result}
    return row


class Bus:
    def __init__(self, rows=()):
        self.rows = {r["id"]: r for r in rows}
        self.submitted = []
        self.cancelled = []

    def submit(self, spec):
        jid = f"01a1a000-0000-7000-8000-{len(self.submitted) + 1:012d}"
        self.submitted.append(spec)
        self.rows[jid] = {"id": jid, "status": "queued", **spec}
        return 200, {"id": jid}

    def cancel(self, jid, fields, reason, expected):
        self.cancelled.append((jid, fields, reason, expected))
        self.rows[jid] = {**self.rows[jid], "status": "cancelled"}
        return 200, {"ok": [jid]}

    def lookup(self, jid):
        return self.rows.get(jid)


def decide(row, state, bus, repo, *, budget=3, dry_run=False, open_heads=(), now=NOW):
    return da.decide(
        row,
        state=state,
        mirror=lambda r: str(repo) if repo else None,
        all_rows=lambda: list(bus.rows.values()),
        job_lookup=bus.lookup,
        submit=bus.submit,
        cancel=bus.cancel,
        open_heads=set(open_heads),
        budget=da.Budget(budget),
        now=now,
        dry_run=dry_run,
    )


def conflicting(repo):
    """A head that edits agent_bus.py while the target changed the same line."""
    shas = branch_with(repo, "hv/gh-codex-per-job-model-20261031", [("agent_bus.py", "branch\n")])
    commit(repo, "agent_bus.py", "target moved\n", "target edit")
    return shas


# ── Gap 1: stale base ───────────────────────────────────────────────────────


def test_a_conflicting_head_is_stale(repo):
    shas = conflicting(repo)
    check = da.stale_base(str(repo), work_row(shas[-1], shas))
    assert check["stale"] is True and check["conflicts"] == ["agent_bus.py"], check


def test_a_clean_recent_head_is_not_stale(repo):
    shas = branch_with(repo, "hv/gh-codex-per-job-model-20261031", [("new.py", "x\n")])
    commit(repo, "other.py", "y\n", "unrelated target work")
    assert da.stale_base(str(repo), work_row(shas[-1], shas))["stale"] is False


def test_another_lines_history_is_stale(repo, monkeypatch):
    monkeypatch.setattr(da, "STALE_MAX_FOREIGN", 2)
    foreign = branch_with(repo, "sonnet/opghw3-20261101", [(f"f{i}.py", f"{i}\n") for i in range(3)])
    git(repo, "checkout", "-q", "-b", "hv/gh-codex-per-job-model-20261031", foreign[-1])
    own = commit(repo, "mine.py", "m\n", "the task's own commit")
    git(repo, "checkout", "-q", TARGET)
    row = work_row(own, [own], base_branch="sonnet/opghw3-20261101")
    check = da.stale_base(str(repo), row)
    assert check["target"] == TARGET  # a work-branch base retargets to the integration target
    assert check["foreign"] == 3 and check["stale"] is True


def test_far_behind_is_stale(repo, monkeypatch):
    monkeypatch.setattr(da, "STALE_MAX_BEHIND", 3)
    shas = branch_with(repo, "hv/gh-codex-per-job-model-20261031", [("new.py", "x\n")])
    for i in range(4):
        commit(repo, f"t{i}.py", f"{i}\n", f"target {i}")
    assert da.stale_base(str(repo), work_row(shas[-1], shas))["behind"] == 4
    assert da.stale_base(str(repo), work_row(shas[-1], shas))["stale"] is True


def test_an_unknown_head_or_target_decides_nothing(repo):
    assert da.stale_base(str(repo), work_row("f" * 40, ["f" * 40])) is None
    shas = conflicting(repo)
    assert (
        da.stale_base(
            str(repo), work_row(shas[-1], shas, repo="nowhere", project="nowhere", base_branch="hv/x-20261031")
        )
        is None
    )


def test_a_stale_head_gets_one_rebase_continuation_and_no_review(repo, state, monkeypatch):
    # The legacy -rN rebase (rollback switch); the same-branch default is in
    # test_doctor_same_branch_hcp03_20261107.py.
    monkeypatch.setenv("HIVE_DOCTOR_SIBLING_BRANCHES", "1")
    shas = conflicting(repo)
    row = work_row(shas[-1], shas)
    bus = Bus([row])
    out = decide(row, state, bus, repo)
    assert out["closure"] == "opened_stale_base", out
    (spec,) = bus.submitted
    assert spec["base_branch"] == TARGET
    assert spec["head_branch"] == "hv/gh-codex-per-job-model-20261031-r1"
    assert spec["parent_job_id"] == ROW_ID
    assert spec["idempotency_key"].endswith(":stale_base")
    assert "cherry-pick" in spec["description"] and "TASK: add per-job codex model selection." in spec["description"]
    assert out["next"]["owner"] == dc.OWNER_AUTHOR and out["next"]["reason"] == da.STALE_BASE
    # the next sweep: the continuation is in flight -- nothing new
    again = decide(row, state, bus, repo, now=NOW + 60)
    assert again["closure"] == "continuation_open" and len(bus.submitted) == 1


def test_the_rebase_cap_hands_the_row_to_the_operator(repo, state):
    shas = conflicting(repo)
    row = work_row(shas[-1], shas)
    bus = Bus([row])
    for n in range(da.CONTINUATION_MAX):
        decide(row, state, bus, repo, now=NOW + n * 4000)
        last = list(bus.rows)[-1]
        bus.rows[last]["status"] = "failed"
    out = decide(row, state, bus, repo, now=NOW + 99000)
    assert len(bus.submitted) == da.CONTINUATION_MAX  # never a third
    assert out["closure"] == "continuation_exhausted"
    assert out["next"]["owner"] == dc.OWNER_OPERATOR


def test_a_delivered_continuation_supersedes_the_original(repo, state):
    shas = conflicting(repo)
    row = work_row(shas[-1], shas)
    bus = Bus([row])
    decide(row, state, bus, repo)
    cont_id = list(bus.rows)[-1]
    rebased = "c" * 40
    bus.rows[cont_id].update(
        status="needs-review",
        result={"head_sha": rebased, "commits": [rebased], "files_changed": ["x"], "remote_verified": True},
    )
    out = decide(row, state, bus, repo, now=NOW + 3600)
    assert out == {"closure": "superseded", "next": None, "settled": True}
    jid, fields, reason, expected = bus.cancelled[0]
    assert jid == ROW_ID and cont_id in reason
    assert fields[da.EVIDENCE_KEY]["continuation"] == cont_id
    assert expected["head_sha"] == shas[-1]  # compare-and-set on the proven delivery


def test_an_empty_continuation_does_not_supersede(repo, state):
    shas = conflicting(repo)
    row = work_row(shas[-1], shas)
    bus = Bus([row])
    decide(row, state, bus, repo)
    cont_id = list(bus.rows)[-1]
    base = git(repo, "rev-parse", TARGET)
    bus.rows[cont_id].update(
        status="needs-review",
        result={"head_sha": base, "base_sha": base, "commits": [], "files_changed": [], "remote_verified": True},
    )
    out = decide(row, state, bus, repo, now=NOW + 3600)
    assert bus.cancelled == [] and out["closure"] == "continuation_open"


def test_a_row_that_changed_since_the_listing_is_not_cancelled(repo, state):
    shas = conflicting(repo)
    row = work_row(shas[-1], shas)
    bus = Bus([row])
    decide(row, state, bus, repo)
    cont_id = list(bus.rows)[-1]
    bus.rows[cont_id].update(
        status="done", result={"head_sha": "c" * 40, "commits": ["c" * 40], "remote_verified": True}
    )
    bus.rows[ROW_ID] = {**row, "result": {**row["result"], "head_sha": "d" * 40}}  # the author pushed again
    out = decide(row, state, bus, repo, now=NOW + 3600)
    assert bus.cancelled == [] and out["closure"] == "row_changed"


def test_a_dry_run_writes_nothing(repo, state):
    shas = conflicting(repo)
    row = work_row(shas[-1], shas)
    bus = Bus([row])
    out = decide(row, state, bus, repo, dry_run=True)
    assert out["closure"] == "would_open_stale_base" and bus.submitted == []
    assert da.continuation_record(state, ROW_ID)["jobs"] == []


def test_a_row_stacked_on_an_open_row_waits_for_it(repo, state):
    shas = conflicting(repo)
    row = work_row(shas[-1], shas, base_branch="hv/gh-triage-scenarios-20261031")
    bus = Bus([row])
    out = decide(row, state, bus, repo, open_heads={"hv/gh-triage-scenarios-20261031"})
    assert bus.submitted == [] and out["next"]["owner"] == dc.OWNER_DOCTOR


def test_a_newer_open_row_of_the_same_task_is_not_duplicated(repo, state):
    """Live: 01a19d43 gh-codex-per-job-model-rebase already redoes 01a19960."""
    shas = conflicting(repo)
    row = work_row(shas[-1], shas)
    sibling = {
        "id": "01a19d43-0e2d-7968-bf13-ad158baa857b",
        "kind": "build:zeroclaw",
        "status": "queued",
        "repo": "graeae-hive",
        "head_branch": "hv/gh-codex-per-job-model-rebase-20261031",
        "result": {},
    }
    bus = Bus([row, sibling])
    out = decide(row, state, bus, repo)
    assert bus.submitted == [] and sibling["id"] in out["next"]["action"]


def test_a_row_stacked_on_this_one_is_not_a_redo(repo, state):
    """Live dry run 2026-11-02: r1 waited on r2 (a 'newer row of the task') while
    r2 waited on r1 (stacked) -- a deadlock. r2 builds on r1; r1 is rebased."""
    shas = conflicting(repo)
    row = work_row(shas[-1], shas, head_branch="hv/gh-triage-scenarios-20261031")
    stacked = {
        "id": "01a19d70-0000-7000-8000-000000000001",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/gh-triage-scenarios-r2-20261031",
        "base_branch": "hv/gh-triage-scenarios-20261031",
        "result": {},
    }
    bus = Bus([row, stacked])
    out = decide(row, state, bus, repo)
    assert out["closure"] == "opened_stale_base" and len(bus.submitted) == 1


def test_the_per_sweep_budget_bounds_the_writes(repo, state):
    shas = conflicting(repo)
    row = work_row(shas[-1], shas)
    bus = Bus([row])
    out = decide(row, state, bus, repo, budget=0)
    assert out["closure"] == "deferred_stale_base" and bus.submitted == []


def test_a_lane_b_row_is_never_touched(repo, state):
    shas = conflicting(repo)
    row = work_row(shas[-1], shas, project="riskyeats", repo="riskyeats")
    assert decide(row, state, Bus([row]), repo) is None


def test_no_mirror_decides_nothing(repo, state):
    shas = conflicting(repo)
    row = work_row(shas[-1], shas)
    assert decide(row, state, Bus([row]), None) is None


# ── Gap 3: not pushed ──────────────────────────────────────────────────────


def not_pushed_row(repo, **over):
    """The live 01a19c59 shape: the branch exists on the host, the delivered commit does not."""
    pushed = branch_with(repo, "hv/gh-doctor-workdir-exec-r2-20261031", [("w.py", "pushed\n")])
    lost = "50e05b7b9613ffb59688cfa4190287627d09136a"
    row = work_row(
        lost,
        [lost],
        id="01a19c59-2ca2-7ac4-9d5c-cf24d07d95a1",
        head_branch="hv/gh-doctor-workdir-exec-r2-20261031",
        result={
            "remote_verified": False,
            "pushed": False,
            "remote_sha": pushed[-1],
            "base_sha": git(repo, "rev-parse", TARGET),
            "finalizer": {"status": "committed_local_stopped", "pushed": False},
            "workspace_preserved": "/home/jasonperlow/hive-workspaces/01a19c59-2ca2-7ac4-9d5c-cf24d07d95a1",
        },
    )
    row.update(over)
    return row


def test_a_newer_merged_row_of_the_same_task_supersedes_a_never_pushed_head(repo, state):
    row = not_pushed_row(repo)
    r3 = branch_with(repo, "hv/gh-doctor-workdir-exec-r3-20261031", [("w3.py", "r3\n")])
    git(repo, "merge", "-q", "--no-ff", "-m", "merge r3", "hv/gh-doctor-workdir-exec-r3-20261031")
    sibling = {
        "id": "01a19c86-9bf3-7682-a84e-b1217f2af941",
        "kind": "build:zeroclaw",
        "status": "cancelled",
        "repo": "graeae-hive",
        "head_branch": "hv/gh-doctor-workdir-exec-r3-20261031",
        # live: r3 was cut FROM the r2 branch (stacked) and then merged
        "base_branch": "hv/gh-doctor-workdir-exec-r2-20261031",
        "result": {"head_sha": r3[-1], "commits": r3, "files_changed": ["w3.py"], "remote_verified": True},
    }
    bus = Bus([row, sibling])
    out = decide(row, state, bus, repo)
    assert out["settled"] is True and bus.submitted == []
    jid, fields, reason, _expected = bus.cancelled[0]
    assert jid == row["id"] and sibling["id"] in reason
    assert fields[da.EVIDENCE_KEY]["sibling_head"] == r3[-1]


def test_an_older_or_unmerged_sibling_does_not_supersede(repo, state):
    row = not_pushed_row(repo)
    branch_with(repo, "hv/gh-doctor-workdir-exec-r3-20261031", [("w3.py", "r3\n")])  # not merged
    older = {
        "id": "01a19c11-3373-7d01-be2c-d4e138a21910",  # OLDER than the row
        "kind": "build:zeroclaw",
        "status": "done",
        "repo": "graeae-hive",
        "head_branch": "hv/gh-doctor-workdir-exec-20261031",
        "result": {"head_sha": git(repo, "rev-parse", TARGET), "commits": ["1" * 40], "remote_verified": True},
    }
    bus = Bus([row, older])
    out = decide(row, state, bus, repo)
    assert bus.cancelled == []
    assert out["closure"] == "opened_not_pushed"


def test_a_never_pushed_head_gets_a_lost_work_continuation(repo, state, monkeypatch):
    monkeypatch.setenv("HIVE_DOCTOR_SIBLING_BRANCHES", "1")  # legacy -rN; same-branch default: hcp03 tests
    row = not_pushed_row(repo)
    bus = Bus([row])
    out = decide(row, state, bus, repo)
    (spec,) = bus.submitted
    assert spec["base_branch"] == "hv/gh-doctor-workdir-exec-r2-20261031"  # continue from what the host holds
    assert spec["head_branch"] == "hv/gh-doctor-workdir-exec-r2-20261031-r1"
    assert "never reached" in out["next"]["action"] or "continuation" in out["next"]["action"]
    assert "lost to the fleet" in spec["description"] and "committed_local_stopped" in spec["description"]
    assert out["next"]["owner"] == dc.OWNER_AUTHOR


def test_after_the_cap_the_operator_gets_the_workspace_path(repo, state):
    row = not_pushed_row(repo)
    bus = Bus([row])
    for n in range(da.CONTINUATION_MAX):
        decide(row, state, bus, repo, now=NOW + n * 4000)
        bus.rows[list(bus.rows)[-1]]["status"] = "failed"
    out = decide(row, state, bus, repo, now=NOW + 99000)
    assert out["next"]["owner"] == dc.OWNER_OPERATOR
    assert "/home/jasonperlow/hive-workspaces/01a19c59" in out["next"]["action"]


def test_the_closure_sweep_submits_no_review_for_a_stale_head(repo, state):
    shas = conflicting(repo)
    row = work_row(shas[-1], shas)
    bus = Bus([row])
    reviews = []
    summary = dc.closure_sweep(
        [row],
        state=state,
        children=lambda r: [],
        pick=lambda r: [{"id": "meta-muse", "model_id": "muse-spark-1.3", "family": "meta"}],
        submit=lambda r, route, attempt: reviews.append(route) or "01a1b000-0000-7000-8000-000000000001",
        patch_result=lambda r, u: r.setdefault("result", {}).update(u) or True,
        publish=lambda t, p: None,
        agents=lambda: [],
        now=NOW,
        autonomy=lambda r: decide(r, state, bus, repo),
    )
    assert reviews == []
    assert summary["outcomes"].get("opened_stale_base") == 1
    assert row["result"]["doctor_next"]["reason"] == da.STALE_BASE
    assert row["result"]["doctor_next"]["owner"] == dc.OWNER_AUTHOR


def test_a_failing_autonomy_hook_leaves_round_one_running(state):
    row = work_row("a" * 40, ["a" * 40])
    reviews = []

    def boom(r):
        raise RuntimeError("mirror exploded")

    summary = dc.closure_sweep(
        [row],
        state=state,
        children=lambda r: [],
        pick=lambda r: [{"id": "meta-muse", "model_id": "muse-spark-1.3", "family": "meta"}],
        submit=lambda r, route, attempt: reviews.append(route) or "01a1b000-0000-7000-8000-000000000001",
        patch_result=lambda r, u: True,
        publish=lambda t, p: None,
        agents=lambda: [],
        now=NOW,
        autonomy=boom,
    )
    assert len(reviews) == 1 and summary["errors"] == 1


@pytest.mark.parametrize(
    "branch,slug",
    [
        ("hv/gh-doctor-workdir-exec-r2-20261031", "hv/gh-doctor-workdir-exec"),
        ("hv/gh-doctor-workdir-exec-20261031", "hv/gh-doctor-workdir-exec"),
        ("hv/gh-codex-per-job-model-rebase-20261031", "hv/gh-codex-per-job-model"),
        ("hv/gh-codex-per-job-model-20261031-r1", "hv/gh-codex-per-job-model"),
        ("hv/x", ""),
        ("", ""),
    ],
)
def test_task_slug(branch, slug):
    assert da.task_slug(branch) == slug


# ── Gap 6: self-watchdog ────────────────────────────────────────────────────


def test_a_stuck_sweep_alerts_once_then_recovers_once():
    sent = []
    wd = da.SweepWatchdog(started=NOW, silent_sec=300)
    wd.begin("remediation", now=NOW)
    assert wd.check(lambda t, p: sent.append((t, p)), now=NOW + 100) is None
    assert wd.check(lambda t, p: sent.append((t, p)), now=NOW + da.SWEEP_MAX_SEC + 1) == "sweep_stuck"
    assert wd.check(lambda t, p: sent.append((t, p)), now=NOW + da.SWEEP_MAX_SEC + 60) is None  # deduplicated
    wd.end(now=NOW + da.SWEEP_MAX_SEC + 90)
    assert wd.check(lambda t, p: sent.append((t, p)), now=NOW + da.SWEEP_MAX_SEC + 95) == "recovered"
    assert [p["state"] for _t, p in sent] == ["alarm", "recovered"]
    assert all(t == "orchestrator.coordination" for t, _p in sent)
    assert sent[0][1]["sweep"] == "remediation"


def test_a_silent_doctor_alerts():
    sent = []
    wd = da.SweepWatchdog(started=NOW, silent_sec=300)
    wd.begin("remediation", now=NOW)
    wd.end(now=NOW + 10)
    assert wd.check(lambda t, p: sent.append(p), now=NOW + 200) is None
    assert wd.check(lambda t, p: sent.append(p), now=NOW + 400) == "sweep_silent"
    assert sent[0]["problem"] == "sweep_silent"


def test_the_heartbeat_is_rate_limited():
    sent = []
    wd = da.SweepWatchdog(started=NOW)
    assert wd.heartbeat(lambda t, p: sent.append(t), "backlog=3", now=NOW) is True
    assert wd.heartbeat(lambda t, p: sent.append(t), "backlog=3", now=NOW + 10) is False
    assert wd.heartbeat(lambda t, p: sent.append(t), "backlog=3", now=NOW + da.HEARTBEAT_EVERY_SEC + 1) is True
    assert sent == [da.HEARTBEAT_TOPIC, da.HEARTBEAT_TOPIC]


def test_the_doctor_loop_stamps_the_watchdog(monkeypatch):
    from hive.workers import doctor

    stamps = []
    wd = da.SweepWatchdog(started=NOW)
    monkeypatch.setattr(wd, "begin", lambda name, now=None: stamps.append(("begin", name)))
    monkeypatch.setattr(wd, "end", lambda now=None: stamps.append(("end",)))
    monkeypatch.setattr(doctor, "WATCHDOG", wd)
    for name in ("run_needs_review_sweep", "sweep_orphan_failures", "sweep_unclaimable_queued"):
        monkeypatch.setattr(doctor, name, lambda: {})
    monkeypatch.setattr(doctor, "run_remediation_sweep", lambda: {"closure": {"stats_line": "backlog=1"}})
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda t, p: None)
    last = {"last_hb": 9e18, "last_scan": 9e18, "last_dlq": 9e18, "last_needs_review": 0.0, "last_retention": 9e18}
    doctor.doctor_loop_body(last)
    assert stamps[0] == ("begin", "remediation") and ("end",) in stamps


def test_a_rebase_continuation_is_cut_from_the_checked_target_not_the_stale_work_base(repo, state):
    """Codex round 1 (disproved): a row whose base is a closed WORK branch is rebased onto
    the integration target the check used, never onto that work branch."""
    foreign = branch_with(repo, "sonnet/opghw3-20261101", [("agent_bus.py", "other line\n")])
    git(repo, "checkout", "-q", "-b", "hv/gh-codex-per-job-model-20261031", foreign[-1])
    own = commit(repo, "mine.py", "m\n", "the task's own commit")
    git(repo, "checkout", "-q", TARGET)
    commit(repo, "agent_bus.py", "target moved\n", "target edit")
    row = work_row(own, [own], base_branch="sonnet/opghw3-20261101")
    bus = Bus([row])
    out = decide(row, state, bus, repo, open_heads=set())
    assert out["closure"] == "opened_stale_base", out
    assert bus.submitted[0]["base_branch"] == TARGET


def test_a_truncated_board_makes_no_sibling_decision(monkeypatch):
    """Codex round 2: a sibling outside a truncated page would be missed -> duplicate continuation."""
    from hive.workers import doctor

    monkeypatch.setattr(doctor, "_http", lambda *a, **k: (200, {"jobs": [{"id": "a"}], "total": 1500}))
    with pytest.raises(RuntimeError, match="truncated"):
        doctor._list_all_jobs()
    monkeypatch.setattr(doctor, "_http", lambda *a, **k: (200, {"jobs": [{"id": "a"}], "total": 1}))
    assert doctor._list_all_jobs() == [{"id": "a"}]


def test_an_unreadable_listing_opens_nothing(repo, state):
    shas = conflicting(repo)
    row = work_row(shas[-1], shas)
    bus = Bus([row])

    def boom():
        raise RuntimeError("job listing truncated (1000 of 1500)")

    out = da.decide(
        row,
        state=state,
        mirror=lambda r: str(repo),
        all_rows=boom,
        job_lookup=bus.lookup,
        submit=bus.submit,
        cancel=bus.cancel,
        open_heads=set(),
        budget=da.Budget(3),
        now=NOW,
        dry_run=False,
    )
    assert out is None and bus.submitted == []
    nprow = not_pushed_row(repo)
    out = da.decide(
        nprow,
        state=state,
        mirror=lambda r: str(repo),
        all_rows=boom,
        job_lookup=bus.lookup,
        submit=bus.submit,
        cancel=bus.cancel,
        open_heads=set(),
        budget=da.Budget(3),
        now=NOW,
        dry_run=False,
    )
    assert out is None and bus.submitted == []
