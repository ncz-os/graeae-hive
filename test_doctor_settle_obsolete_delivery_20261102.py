"""settle_obsolete_delivery (operator 2026-11-02: keep the triage queue empty).

Production 2026-11-02: approved_mergeable rows sat in needs-review forever
because (1) their head was already in the repo's REAL target (cix-installer
cx-m12-runbook 52e19948 in release/preview4 while the row's base was an
intermediate branch, or the feature branch had been deleted after the merge),
(2) their only delivered commit was "WIP: preserve uncommitted work from an
unfinished run" (graeae-hive verify-settle and verify-settle-r2), (3) the
feature ref was gone while the commit object still existed, or (4) the branch
was superseded by a merged rebase of the same work (cx-m10-m11 versus the
merged cx-m10m11-rebase). An orchestrator cancelled each by hand.

Every test builds real git repositories (no network, no bus). A cancel needs
git to prove the target already holds everything the row would bring.
"""

from __future__ import annotations

import subprocess

import pytest

from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

TARGET = "deploy/integrate-20261017"
WIP = "WIP: preserve uncommitted work from an unfinished run"


def git(repo, *args):
    return subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=T", "-c", "user.email=t@example.com", *args],
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    ).stdout.strip()


def commit(repo, message, name="file.txt", body=None):
    path = repo / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text((body if body is not None else message) + "\n")
    git(repo, "add", "--", name)
    git(repo, "commit", "-q", "-m", message)
    return git(repo, "rev-parse", "HEAD")


@pytest.fixture
def repo(tmp_path):
    r = tmp_path / "graeae-hive.git-mirror"
    r.mkdir()
    git(r, "init", "-q", "-b", TARGET)
    commit(r, "root", name="root.txt", body="root")
    return r


@pytest.fixture
def state():
    s = DurableStateStore(MemoryBackend())
    assert s.loaded_ok and s.persist_ok
    return s


def row(head, *, commits=None, branch="hv/gh-work-20261102", base=TARGET, **over):
    commits = commits if commits is not None else [head]
    r = {
        "id": "01a19d3a-ec20-7000-8000-000000000001",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "project": "graeae-hive",
        "repo": "graeae-hive",
        "head_branch": branch,
        "base_branch": base,
        "result": {
            "head_sha": head,
            "commits": [{"sha": c, "message": "work"} for c in commits],
            "files_changed": ["x.py"],
            "review_state": {
                "state": "approved_mergeable",
                "approved_mergeable": {"head_sha": head, "reviewers": ["m"]},
            },
        },
    }
    r.update(over)
    return r


class Bus:
    def __init__(self):
        self.fields = []
        self.moves = []

    def apply_fields(self, jid, changes, reason):
        self.fields.append((jid, changes, reason))
        return 200, {"ok": [jid]}

    def reclassify(self, jid, status, reason, override, override_reason):
        self.moves.append((jid, status, reason, override))
        return 200, {"ok": [jid]}


def run(job, state, repo, bus=None, **kw):
    bus = bus or Bus()
    kw.setdefault("now", 1_000_000.0)
    kw.setdefault("dry_run", False)
    out = dr.settle_obsolete_delivery(
        job,
        state=state,
        apply_fields=bus.apply_fields,
        reclassify=bus.reclassify,
        mirror_probe=lambda _row, _head: str(repo),
        **kw,
    )
    return out, bus


# ── (a) MERGED ──────────────────────────────────────────────────────────────


def test_a_head_already_in_the_integration_target_is_cancelled_with_the_reason(repo, state):
    git(repo, "checkout", "-q", "-b", "hv/gh-work-20261102")
    head = commit(repo, "work", name="w.py")
    git(repo, "checkout", "-q", TARGET)
    git(repo, "merge", "-q", "--no-ff", "-m", "merge", "hv/gh-work-20261102")
    out, bus = run(row(head, base="hv/some-intermediate-20261031"), state, repo)
    assert out.status == dr.APPLIED and out.detail == dr.OBSOLETE_MERGED
    assert bus.moves[0][1] == "cancelled"
    assert f"head {head[:12]} is an ancestor of {TARGET}" in bus.moves[0][2]
    # evidence first, and only ADDED (the review evidence on the row is kept)
    jid, changes, _ = bus.fields[0]
    ev = changes[dr.OBSOLETE_EVIDENCE_KEY]
    assert ev["outcome"] == "merged" and ev["target"] == TARGET and ev["head"] == head
    assert set(changes) == {dr.OBSOLETE_EVIDENCE_KEY}


def test_a_merged_row_whose_feature_branch_was_deleted_is_cancelled_too(repo, state):
    git(repo, "checkout", "-q", "-b", "hv/gh-gone-20261102")
    head = commit(repo, "work", name="w.py")
    git(repo, "checkout", "-q", TARGET)
    git(repo, "merge", "-q", "--ff-only", "hv/gh-gone-20261102")
    git(repo, "branch", "-D", "hv/gh-gone-20261102")
    out, bus = run(row(head, branch="hv/gh-gone-20261102"), state, repo)
    assert out.status == dr.APPLIED and out.detail == dr.OBSOLETE_MERGED
    assert "feature branch deleted" in bus.moves[0][2]


# ── (b) EMPTY ───────────────────────────────────────────────────────────────


def test_a_wip_only_delivery_is_nothing_delivered_and_requeued_never_cancelled(repo, state):
    git(repo, "checkout", "-q", "-b", "hv/gh-verify-settle-20261031")
    head = commit(repo, WIP, name="scratch.py")
    git(repo, "checkout", "-q", TARGET)
    out, bus = run(row(head, branch="hv/gh-verify-settle-20261031"), state, repo)
    assert out.status == dr.APPLIED and out.detail == dr.OBSOLETE_EMPTY
    assert [m[1] for m in bus.moves] == ["queued"]
    assert "nothing_delivered" in bus.moves[0][2]


def test_the_wip_only_requeue_is_capped_per_row(repo, state):
    git(repo, "checkout", "-q", "-b", "hv/gh-verify-settle-r2-20261031")
    statuses = []
    for i in range(dr.OBSOLETE_EMPTY_MAX_REQUEUES + 1):
        # each rerun delivered another WIP-only head
        head = commit(repo, WIP, name="scratch.py", body=f"round {i}")
        out, _ = run(row(head, branch="hv/gh-verify-settle-r2-20261031"), state, repo, now=1_000_000.0 + i)
        statuses.append(out.status)
    assert statuses[:-1] == [dr.APPLIED] * dr.OBSOLETE_EMPTY_MAX_REQUEUES
    assert statuses[-1] == dr.CAPPED


def test_a_wip_commit_plus_a_real_commit_stays(repo, state):
    git(repo, "checkout", "-q", "-b", "hv/gh-mixed-20261102")
    commit(repo, "real work", name="real.py")
    head = commit(repo, WIP, name="scratch.py")
    git(repo, "checkout", "-q", TARGET)
    out, bus = run(row(head, branch="hv/gh-mixed-20261102"), state, repo)
    assert out.status == dr.NO_CHANGE and out.reason.startswith("stays:")
    assert bus.moves == [] and bus.fields == []


# ── (c) SUPERSEDED ──────────────────────────────────────────────────────────


def test_a_branch_whose_rebase_was_merged_is_superseded(repo, state):
    base = git(repo, "rev-parse", TARGET)
    git(repo, "checkout", "-q", "-b", "hv/cx-m10-m11-20261031")
    old = commit(repo, "m10 m11 work", name="m10.py", body="the work")
    # the target moves on, then the REBASED copy of the same patch is merged
    git(repo, "checkout", "-q", TARGET)
    commit(repo, "unrelated", name="other.py")
    git(repo, "checkout", "-q", "-b", "hv/cx-m10m11-rebase-20261031")
    git(repo, "cherry-pick", old)
    git(repo, "checkout", "-q", TARGET)
    git(repo, "merge", "-q", "--ff-only", "hv/cx-m10m11-rebase-20261031")
    assert base
    out, bus = run(row(old, branch="hv/cx-m10-m11-20261031"), state, repo)
    assert out.status == dr.APPLIED and out.detail == dr.OBSOLETE_SUPERSEDED
    assert bus.moves[0][1] == "cancelled" and TARGET in bus.moves[0][2]


def test_a_patch_equivalent_commit_plus_a_wip_commit_with_new_content_stays(repo, state):
    git(repo, "checkout", "-q", "-b", "hv/old-20261031")
    old = commit(repo, "work", name="m.py", body="the work")
    head = commit(repo, WIP, name="new-content.py", body="not in target")
    git(repo, "checkout", "-q", TARGET)
    commit(repo, "target moved on", name="other.py")
    git(repo, "cherry-pick", old)
    out, bus = run(row(head, commits=[old, head], branch="hv/old-20261031"), state, repo)
    # the WIP commit carries content the target lacks: never cancelled
    assert out.status == dr.NO_CHANGE and bus.moves == []
    assert out.reason.startswith("stays:")


# ── (d) STAYS ───────────────────────────────────────────────────────────────


def test_real_unmerged_work_stays_with_the_exact_reason(repo, state):
    git(repo, "checkout", "-q", "-b", "hv/gh-real-20261102")
    head = commit(repo, "real feature", name="feature.py")
    git(repo, "checkout", "-q", TARGET)
    out, bus = run(row(head, branch="hv/gh-real-20261102"), state, repo)
    assert out.status == dr.NO_CHANGE
    assert f"1 commit(s) not in {TARGET}: {head[:12]} real feature" in out.reason
    assert bus.moves == [] and bus.fields == []


def test_a_deleted_ref_whose_commit_still_has_unmerged_content_stays(repo, state):
    git(repo, "checkout", "-q", "-b", "hv/gh-deleted-20261102")
    head = commit(repo, "unmerged work", name="u.py")
    git(repo, "checkout", "-q", TARGET)
    git(repo, "branch", "-D", "hv/gh-deleted-20261102")
    out, bus = run(row(head, branch="hv/gh-deleted-20261102"), state, repo)
    assert out.status == dr.NO_CHANGE and "feature branch deleted" in out.reason
    assert bus.moves == []


# ── fail closed ─────────────────────────────────────────────────────────────


def test_no_mirror_changes_nothing(repo, state):
    bus = Bus()
    out = dr.settle_obsolete_delivery(
        row("a" * 40),
        state=state,
        apply_fields=bus.apply_fields,
        reclassify=bus.reclassify,
        mirror_probe=lambda _r, _h: None,
        now=1.0,
        dry_run=False,
    )
    assert out.status == dr.NO_CHANGE and bus.moves == []


def test_an_unknown_target_changes_nothing(repo, state):
    head = git(repo, "rev-parse", TARGET)
    job = row(head, repo="unknown-repo", project="unknown-repo", base="hv/x-20261102")
    out, bus = run(job, state, repo)
    assert out is None and bus.moves == []


def test_a_target_the_mirror_does_not_hold_changes_nothing(repo, state, monkeypatch):
    head = git(repo, "rev-parse", TARGET)
    monkeypatch.setenv("HIVE_DOCTOR_INTEGRATION_TARGETS", '{"graeae-hive": "deploy/does-not-exist"}')
    out, bus = run(row(head, base="hv/x-20261102"), state, repo)
    assert out.status == dr.NO_CHANGE and out.reason == "obsolete_unproven:git_unreadable"
    assert bus.moves == []


def test_unreadable_git_changes_nothing(tmp_path, state):
    out, bus = run(row("b" * 40), state, tmp_path / "not-a-repo")
    assert out.status == dr.NO_CHANGE and bus.moves == []


def test_a_head_the_mirror_does_not_hold_changes_nothing(repo, state):
    out, bus = run(row("c" * 40), state, repo)
    assert out.status == dr.NO_CHANGE and bus.moves == []


def test_a_lane_b_row_is_never_touched(repo, state):
    head = git(repo, "rev-parse", TARGET)
    out, bus = run(row(head, project="riskyeats", repo="riskyeats"), state, repo)
    assert out.status == dr.SKIPPED and bus.moves == []


@pytest.mark.parametrize("chain", ["01a18ab8-0a4f-7000-8000-000000000009", "01a18a8d-9ffa-7000-8000-000000000009"])
def test_a_lane_b_owner_wait_chain_is_never_touched(repo, state, chain):
    head = git(repo, "rev-parse", TARGET)
    out, bus = run(row(head, id=chain), state, repo)
    assert out.status == dr.SKIPPED and bus.moves == []


@pytest.mark.parametrize("kind", ["review:build:zeroclaw-20261102", "verify:build:zeroclaw", "triage:build:zeroclaw"])
def test_report_rows_are_not_this_rules_business(repo, state, kind):
    head = git(repo, "rev-parse", TARGET)
    out, _ = run(row(head, kind=kind), state, repo)
    assert out is None


# ── idempotence, dry run, sweep ─────────────────────────────────────────────


def test_a_settled_row_is_not_settled_twice(repo, state):
    head = git(repo, "rev-parse", TARGET)
    first, bus = run(row(head), state, repo)
    again, bus2 = run(row(head), state, repo)
    assert first.status == dr.APPLIED
    assert again.status == dr.NO_CHANGE and bus2.moves == []


def test_a_refused_cancel_is_not_marked(repo, state):
    head = git(repo, "rev-parse", TARGET)

    class Refusing(Bus):
        def reclassify(self, jid, status, reason, override, override_reason):
            self.moves.append((jid, status))
            return 200, {"ok": [], "skipped_conflict": [jid]}

    out, _ = run(row(head), state, repo, bus=Refusing())
    assert out.status == dr.FAILED
    again, bus = run(row(head), state, repo)
    assert again.status == dr.APPLIED


def test_a_dry_run_moves_nothing(repo, state):
    head = git(repo, "rev-parse", TARGET)
    out, bus = run(row(head), state, repo, dry_run=True)
    assert out.status == dr.DRY_WOULD_APPLY and bus.moves == [] and bus.fields == []


def test_the_sweep_is_capped_and_reports_each_verdict(repo, state):
    head = git(repo, "rev-parse", TARGET)
    rows = [row(head, id=f"01a19d3a-ec20-7000-8000-00000000000{i}") for i in range(4)]
    bus = Bus()
    summary = dr.settle_obsolete_sweep(
        rows,
        state=state,
        apply_fields=bus.apply_fields,
        reclassify=bus.reclassify,
        mirror_probe=lambda _r, _h: str(repo),
        now=5.0,
        max_per_sweep=2,
    )
    assert summary[dr.APPLIED] == 2 and summary.get(dr.DEFERRED) == 2
    assert len([m for m in bus.moves if m[1] == "cancelled"]) == 2
    assert set(summary["verdicts"]) == {r["id"] for r in rows}


def test_the_sweep_obeys_the_kill_switch(repo, state, monkeypatch):
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", False)
    summary = dr.settle_obsolete_sweep(
        [row("a" * 40)], state=state, apply_fields=None, reclassify=None, mirror_probe=lambda *_: str(repo)
    )
    assert summary["refused"] == "HIVE_DOCTOR_REMEDIATE=0"


def test_integration_targets_are_configurable(monkeypatch):
    monkeypatch.setenv("HIVE_DOCTOR_KERNEL_RELEASE_BRANCHES", '{"meta-cix": "feat/sky1-7.3.2-r296-20261110"}')
    monkeypatch.setenv("HIVE_DOCTOR_INTEGRATION_TARGETS", '{"newrepo": "main"}')
    table = dr.integration_targets()
    assert table["meta-cix"] == "feat/sky1-7.3.2-r296-20261110"
    assert table["newrepo"] == "main" and table["graeae-hive"] == TARGET
    assert table["cix-installer"] == "release/preview4-20261025"


def test_the_doctor_cancels_and_saves_the_evidence_in_one_call(repo, state):
    """Never "move to needs-review to write the evidence, then cancel": the bus
    dispatches an automatic review on every move INTO needs-review."""
    head = git(repo, "rev-parse", TARGET)
    calls = []
    bus = Bus()
    out = dr.settle_obsolete_delivery(
        row(head, status="failed"),
        state=state,
        apply_fields=lambda *a: pytest.fail("no separate field write"),
        reclassify=lambda *a: pytest.fail("no separate status move"),
        cancel_with_fields=lambda jid, fields, reason, expected: (
            calls.append((jid, fields, reason, expected)) or (200, {"ok": [jid]})
        ),
        mirror_probe=lambda _r, _h: str(repo),
        now=1.0,
        dry_run=False,
    )
    assert out.status == dr.APPLIED and bus.moves == []
    jid, fields, reason, expected = calls[0]
    assert expected["head_sha"] == head and expected["commits"] == [{"sha": head, "message": "work"}]
    assert set(fields) == {dr.OBSOLETE_EVIDENCE_KEY} and "ancestor of" in reason


def test_an_approval_signed_on_a_verdict_only_descendant_does_not_block_merged(repo, state):
    git(repo, "checkout", "-q", "-b", "hv/gh-work-20261102")
    head = commit(repo, "work", name="w.py")
    git(repo, "checkout", "-q", "-b", "review/hv-gh-work-20261102-01a1")
    verdict = commit(repo, "review verdict", name="REVIEW_VERDICT_hv-gh-work.json")
    git(repo, "checkout", "-q", TARGET)
    git(repo, "merge", "-q", "--ff-only", "hv/gh-work-20261102")
    job = row(head)
    job["result"]["review_state"]["approved_mergeable"]["approved_sha"] = verdict
    out, bus = run(job, state, repo)
    assert out.status == dr.APPLIED and out.detail == dr.OBSOLETE_MERGED


def test_an_empty_delivery_is_never_settled_as_merged(repo, state):
    """Live 2026-11-02 (01a19d43, 01a19d03): no commits, head == base. The head
    IS an ancestor of the target, but nothing was delivered: the author is
    rerun by the EMPTY_DELIVERY path, never cancelled as merged."""
    head = git(repo, "rev-parse", TARGET)
    job = row(head, commits=[])
    job["result"].update({"base_sha": head, "files_changed": []})
    out, bus = run(job, state, repo)
    assert out is None and bus.moves == []


# ── round-2 review: the cancel is about the delivery that was proven ────────


def _settle_with_lookup(job, state, repo, lookup):
    moves = []
    out = dr.settle_obsolete_delivery(
        job,
        state=state,
        apply_fields=lambda *a: pytest.fail("no separate field write"),
        reclassify=lambda *a: moves.append(a) or (200, {"ok": [a[0]]}),
        cancel_with_fields=lambda jid, fields, reason, expected: (
            moves.append((jid, "cancelled")) or (200, {"ok": [jid]})
        ),
        mirror_probe=lambda _r, _h: str(repo),
        job_lookup=lookup,
        now=1.0,
        dry_run=False,
    )
    return out, moves


def test_a_row_redelivered_since_the_listing_is_not_cancelled(repo, state):
    head = git(repo, "rev-parse", TARGET)
    listed = row(head)
    now = row("e" * 40)  # the worker delivered a new head after the listing
    out, moves = _settle_with_lookup(listed, state, repo, lambda _j: now)
    assert out.status == dr.NO_CHANGE and out.reason == "obsolete_unproven:row_changed" and moves == []


def test_a_row_whose_status_moved_since_the_listing_is_not_cancelled(repo, state):
    head = git(repo, "rev-parse", TARGET)
    out, moves = _settle_with_lookup(row(head), state, repo, lambda _j: row(head, status="claimed"))
    assert out.status == dr.NO_CHANGE and moves == []


def test_an_unreadable_re_read_is_not_cancelled(repo, state):
    head = git(repo, "rev-parse", TARGET)

    def boom(_j):
        raise RuntimeError("bus down")

    out, moves = _settle_with_lookup(row(head), state, repo, boom)
    assert out.status == dr.NO_CHANGE and moves == []
    out, moves = _settle_with_lookup(row(head), state, repo, lambda _j: None)
    assert out.status == dr.NO_CHANGE and moves == []


def test_an_unchanged_row_is_cancelled_after_the_re_read(repo, state):
    head = git(repo, "rev-parse", TARGET)
    out, moves = _settle_with_lookup(row(head), state, repo, lambda _j: row(head))
    assert out.status == dr.APPLIED and moves == [(row(head)["id"], "cancelled")]


def test_a_wip_only_row_redelivered_since_the_listing_is_not_requeued(repo, state):
    git(repo, "checkout", "-q", "-b", "hv/gh-verify-settle-20261031")
    head = commit(repo, WIP, name="scratch.py")
    git(repo, "checkout", "-q", TARGET)
    listed = row(head, branch="hv/gh-verify-settle-20261031")
    out, moves = _settle_with_lookup(listed, state, repo, lambda _j: row("f" * 40))
    assert out.status == dr.NO_CHANGE and moves == []


@pytest.mark.parametrize("bad", [{"message": "no sha"}, {"sha": None}, {"sha": "not-a-sha"}, 42])
def test_a_malformed_commit_entry_makes_the_delivery_unprovable(repo, state, bad):
    """Round-4 review: never cancel on the readable entries alone."""
    head = git(repo, "rev-parse", TARGET)
    job = row(head)
    job["result"]["commits"].append(bad)
    out, bus = run(job, state, repo)
    assert out is None and bus.moves == []


@pytest.mark.parametrize("field,value", [("base_branch", "release/other"), ("repo", "zoder"), ("head_branch", "hv/x")])
def test_a_row_whose_target_defining_fields_changed_is_not_cancelled(repo, state, field, value):
    """Round-5 review: the proof's targets come from the repo and the base."""
    head = git(repo, "rev-parse", TARGET)
    out, moves = _settle_with_lookup(row(head), state, repo, lambda _j: row(head, **{field: value}))
    assert out.status == dr.NO_CHANGE and moves == []


def test_a_re_read_that_gained_a_malformed_commit_entry_is_not_cancelled(repo, state):
    """Round-9 review: the re-read compares the RAW commit record and requires it clean."""
    head = git(repo, "rev-parse", TARGET)
    current = row(head)
    current["result"]["commits"].append({"message": "unreadable"})
    out, moves = _settle_with_lookup(row(head), state, repo, lambda _j: current)
    assert out.status == dr.NO_CHANGE and moves == []


def test_a_recorded_commit_off_the_head_and_off_the_target_stays(repo, state):
    """Round-10 review: a rewritten branch whose old commit carries content not in the target."""
    base = git(repo, "rev-parse", TARGET)
    git(repo, "checkout", "-q", "-b", "hv/old-20261031")
    old = commit(repo, "old version", name="m.py", body="old content only here")
    git(repo, "checkout", "-q", "-B", "hv/new-20261031", base)
    new = commit(repo, "rebased work", name="m.py", body="the work")
    git(repo, "checkout", "-q", TARGET)
    commit(repo, "target moved", name="other.py")
    git(repo, "cherry-pick", new)
    out, bus = run(row(new, commits=[old, new], branch="hv/new-20261031"), state, repo)
    assert out.status == dr.NO_CHANGE and "on neither the head nor" in out.reason and bus.moves == []


def test_accepted_risk_the_wip_only_requeue_proceeds_after_the_same_delivery_re_read(repo, state):
    """docs/DOCTOR_CLOSURE.md "Not defended": after the re-read the requeue is one plain
    reclassify (no result CAS); the bus archives the result it clears."""
    git(repo, "checkout", "-q", "-b", "hv/gh-verify-settle-20261031")
    head = commit(repo, WIP, name="scratch.py")
    git(repo, "checkout", "-q", TARGET)
    listed = row(head, branch="hv/gh-verify-settle-20261031")
    out, moves = _settle_with_lookup(listed, state, repo, lambda _j: row(head, branch="hv/gh-verify-settle-20261031"))
    assert out.status == dr.APPLIED and out.detail == dr.OBSOLETE_EMPTY
    assert [m[1] for m in moves] == ["queued"] and len(moves[0]) == 5  # (jid, status, reason, override, why): no CAS
