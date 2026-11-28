"""ORDER D1 item 2 (2026-11-19): a blocked delivery whose worker pushed a held
ref is NOT lost work, and triage must say so.

Live evidence (jobs 01a1f594-c169, 01a1f54e-8eb1, 01a1f5b2-b17b): the delivery
review returned request_changes, the worker committed the edits and pushed
``refs/hive-held/<job-id>`` to ARGONAS (codex_delivery.held_ref_push.pushed=true,
refs verified at the delivered heads), and the row stayed needs-review. But
doctor_next still said "rescue the worker workspace or rerun the author" and the
autonomy loop's lost-work brief still said "Those unpushed commits are lost to
the fleet" -- sending the operator to hunt a host-local workspace for work that
was already safe on the git host.

The fix: a CONFIRMED held-ref push (held_ref_push.pushed is true and a ref is
named) makes doctor_next name the ref, and stops the lost-work continuation.
An unconfirmed push (failed, absent, malformed) changes nothing: fail safe.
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
NOW = 1795123175.0
ROW_ID = "01a1f594-c169-78c9-b6e2-153ae1c101fc"
HELD_REF = f"refs/hive-held/{ROW_ID}"
LOST_HEAD = "7a154fdf5501d73febc66642d9930056ddd41757"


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
    r = tmp_path / "ncz-screensavers"
    r.mkdir()
    git(r, "init", "-q", "-b", TARGET)
    commit(r, "readback.h", "v1\n", "root")
    return r


def branch_with(repo, branch, files, start=TARGET):
    git(repo, "checkout", "-q", "-b", branch, start)
    shas = [commit(repo, name, text, f"work on {name}") for name, text in files]
    git(repo, "checkout", "-q", TARGET)
    return shas


def blocked_row(repo, *, held="confirmed", **over):
    """The live D1 shape: delivery review blocked, worker committed, head branch
    never advanced, and (held='confirmed') the held ref push succeeded."""
    pushed = branch_with(repo, "hv/lane-a-blackhole-physics-r2-20261119", [("w.py", "pushed\n")])
    delivery = {
        "delivered": False,
        "failure_reason": "review_not_approved",
        "head": LOST_HEAD,
        "error": "codex delivery not approved: review request_changes",
    }
    if held == "confirmed":
        delivery["held_ref"] = HELD_REF
        delivery["held_ref_push"] = {"status": "pushed", "pushed": True, "held_ref": HELD_REF}
    elif held == "failed":
        delivery["held_ref_push"] = {"status": "push_failed", "pushed": False, "error": "push failed"}
    elif held == "ref_only":
        delivery["held_ref"] = HELD_REF  # no push confirmation at all
    row = {
        "id": ROW_ID,
        "kind": "build:codex",
        "status": "needs-review",
        "repo": "ncz-screensavers",
        "project": "ncz-screensavers",
        "head_branch": "hv/lane-a-blackhole-physics-r2-20261119",
        "base_branch": TARGET,
        "preferred_models": ["deepseek-flash"],
        "claimed_model": "gpt-5.3-codex",
        "max_cost_tier": "B",
        "description": "TASK: blackhole round 2.",
        "result": {
            "head_sha": LOST_HEAD,
            "commits": [LOST_HEAD],
            "files_changed": ["w.py"],
            "remote_verified": False,
            "pushed": False,
            "remote_sha": pushed[-1],
            "base_sha": git(repo, "rev-parse", TARGET),
            "finalizer": {"status": "skipped_codex_delivery", "pushed": False},
            "workspace_preserved": f"/home/jasonperlow/hive-workspaces/{ROW_ID}",
            "codex_delivery": delivery,
        },
    }
    row.update(over)
    return row


class Bus:
    def __init__(self, rows=()):
        self.rows = {r["id"]: r for r in rows}
        self.submitted = []
        self.cancelled = []

    def submit(self, spec):
        jid = f"01a1f600-0000-7000-8000-{len(self.submitted) + 1:012d}"
        self.submitted.append(spec)
        self.rows[jid] = {"id": jid, "status": "queued", **spec}
        return 200, {"id": jid}

    def cancel(self, jid, fields, reason, expected):
        self.cancelled.append((jid, fields, reason, expected))
        self.rows[jid] = {**self.rows[jid], "status": "cancelled"}
        return 200, {"ok": [jid]}

    def lookup(self, jid):
        return self.rows.get(jid)


def decide(row, state, bus, repo, *, budget=3, dry_run=False, now=NOW):
    return da.decide(
        row,
        state=state,
        mirror=lambda r: str(repo) if repo else None,
        all_rows=lambda: list(bus.rows.values()),
        job_lookup=bus.lookup,
        submit=bus.submit,
        cancel=bus.cancel,
        open_heads=set(),
        budget=da.Budget(budget),
        now=now,
        dry_run=dry_run,
    )


# ── The helper: only a CONFIRMED push counts ─────────────────────────────────


def test_preserved_held_ref_reads_a_confirmed_push():
    delivery = {
        "held_ref": HELD_REF,
        "held_ref_push": {"status": "pushed", "pushed": True, "held_ref": HELD_REF},
    }
    assert dr.preserved_held_ref({"result": {"codex_delivery": delivery}}) == HELD_REF


def test_preserved_held_ref_refuses_an_unconfirmed_push():
    for delivery in (
        {},  # nothing recorded
        {"held_ref": HELD_REF},  # ref without a push record
        {"held_ref": HELD_REF, "held_ref_push": {"pushed": False}},
        {"held_ref": HELD_REF, "held_ref_push": {"pushed": "true"}},  # not the boolean
        {"held_ref": "  ", "held_ref_push": {"pushed": True}},
        {"held_ref": None, "held_ref_push": {"pushed": True}},
        {"held_ref_push": {"pushed": True}},  # push confirmed but no ref named
        "not-a-dict",
    ):
        assert dr.preserved_held_ref({"result": {"codex_delivery": delivery}}) == ""
    assert dr.preserved_held_ref({"result": {}}) == ""
    assert dr.preserved_held_ref({}) == ""


def test_preserved_held_ref_survives_a_json_result_column():
    import json

    delivery = {
        "held_ref": HELD_REF,
        "held_ref_push": {"status": "pushed", "pushed": True, "held_ref": HELD_REF},
    }
    row = {"result": json.dumps({"codex_delivery": delivery})}
    assert dr.preserved_held_ref(row) == HELD_REF


# ── doctor_next: name the ref instead of sending the operator to the host ────


def test_not_pushed_next_step_names_the_held_ref(repo):
    row = blocked_row(repo)
    nxt = dc.doctor_next_for(row)
    assert nxt is not None
    assert nxt["reason"] == "not_pushed" and nxt["owner"] == dc.OWNER_OPERATOR
    assert HELD_REF in nxt["action"]
    assert LOST_HEAD[:12] in nxt["action"]
    assert "rescue the worker workspace" not in nxt["action"]


def test_not_pushed_next_step_without_a_held_ref_is_unchanged(repo):
    row = blocked_row(repo, held="none")
    nxt = dc.doctor_next_for(row)
    assert nxt is not None and nxt["reason"] == "not_pushed"
    assert "rescue the worker workspace or rerun the author" in nxt["action"]
    assert HELD_REF not in nxt["action"]


def test_not_pushed_next_step_with_a_failed_held_push_is_unchanged(repo):
    row = blocked_row(repo, held="failed")
    nxt = dc.doctor_next_for(row)
    assert nxt is not None and nxt["reason"] == "not_pushed"
    assert "rescue the worker workspace or rerun the author" in nxt["action"]


def test_not_pushed_next_step_with_an_unconfirmed_ref_is_unchanged(repo):
    row = blocked_row(repo, held="ref_only")
    nxt = dc.doctor_next_for(row)
    assert nxt is not None and nxt["reason"] == "not_pushed"
    assert "rescue the worker workspace or rerun the author" in nxt["action"]


# ── autonomy: no lost-work continuation for work that is not lost ────────────


def test_a_preserved_head_gets_no_lost_work_continuation(repo, state):
    row = blocked_row(repo)
    bus = Bus([row])
    out = decide(row, state, bus, repo)
    assert bus.submitted == [] and bus.cancelled == []
    assert out["settled"] is False
    assert out["closure"] == "not_pushed"
    assert out["next"]["owner"] == dc.OWNER_OPERATOR
    assert HELD_REF in out["next"]["action"]
    assert "lost to the fleet" not in out["next"]["action"]


def test_an_unpreserved_head_still_gets_a_lost_work_continuation(repo, state, monkeypatch):
    monkeypatch.setenv("HIVE_DOCTOR_SIBLING_BRANCHES", "1")
    row = blocked_row(repo, held="none")
    bus = Bus([row])
    out = decide(row, state, bus, repo)
    (spec,) = bus.submitted
    assert "lost to the fleet" in spec["description"]
    assert out["next"]["owner"] == dc.OWNER_AUTHOR


def test_a_failed_held_push_still_gets_a_lost_work_continuation(repo, state, monkeypatch):
    monkeypatch.setenv("HIVE_DOCTOR_SIBLING_BRANCHES", "1")
    row = blocked_row(repo, held="failed")
    bus = Bus([row])
    decide(row, state, bus, repo)
    assert len(bus.submitted) == 1


def test_a_newer_merged_sibling_still_supersedes_a_preserved_head(repo, state):
    row = blocked_row(repo)
    r3 = branch_with(repo, "hv/lane-a-blackhole-physics-r3-20261119", [("w3.py", "r3\n")])
    git(repo, "merge", "-q", "--no-ff", "-m", "merge r3", "hv/lane-a-blackhole-physics-r3-20261119")
    sibling = {
        "id": "01a1f600-aaaa-7000-8000-000000000001",
        "kind": "build:codex",
        "status": "cancelled",
        "repo": "ncz-screensavers",
        "head_branch": "hv/lane-a-blackhole-physics-r3-20261119",
        "base_branch": "hv/lane-a-blackhole-physics-r2-20261119",
        "result": {"head_sha": r3[-1], "commits": r3, "files_changed": ["w3.py"], "remote_verified": True},
    }
    bus = Bus([row, sibling])
    out = decide(row, state, bus, repo)
    assert out["settled"] is True and bus.submitted == []
    jid, _fields, reason, _expected = bus.cancelled[0]
    assert jid == row["id"] and sibling["id"] in reason
